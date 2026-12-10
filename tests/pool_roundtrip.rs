use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use scruple::chain::ChainState;
use scruple::crypto::format_address_bech32m;
use scruple::p2p::{NodeContext, NodeContextConfig};
use scruple::params::{Network, NetworkParams};
use scruple::pool::{run_pool_miner, PoolMineConfig};
use scruple::pow::RandomXEngine;
use scruple::rpc::{call_rpc, start_rpc};
use scruple::wallet::Wallet;
use scruple_pool::config::PoolConfig;
use scruple_pool::coordinator::PoolCoordinator;
use scruple_pool::http::build_router;
use scruple_pool::payouts::run_settlement_cycle;

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    p.push(format!("scruple_pool_{tag}_{}_{nanos}", std::process::id()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

#[tokio::test]
async fn end_to_end_pool_mining_maturity_and_fee_batch_payout() {
    let dir = temp_dir("e2e");
    let node_dir = dir.join("node");
    let pool_dir = dir.join("pool");
    std::fs::create_dir_all(&node_dir).unwrap();
    std::fs::create_dir_all(&pool_dir).unwrap();

    let params = NetworkParams::for_network(Network::Devnet);
    let chain = ChainState::new_in_memory(params);
    let ctx = NodeContext::new_with_config(
        chain,
        NodeContextConfig {
            listen_addr: "127.0.0.1:0".into(),
            initial_peers: Vec::new(),
            external_addr: None,
            dns_seeds: Vec::new(),
            peers_file: None,
            max_inbound: None,
            no_announce: true,
            seed_mode: false,
        },
    );

    let rpc_addr = free_addr();
    let cookie = start_rpc(Arc::clone(&ctx), rpc_addr.clone(), &node_dir).unwrap();
    let cookie_path = node_dir.join(".cookie");

    let (miner_wallet, _) = Wallet::create_new();
    let miner_h = miner_wallet.keys[0].addr_hash().unwrap();
    let miner_addr = format_address_bech32m(Network::Devnet, 1, &miner_h);

    let (faucet_wallet, _) = Wallet::create_new();
    let faucet_h = faucet_wallet.keys[0].addr_hash().unwrap();
    let faucet_addr = format_address_bech32m(Network::Devnet, 1, &faucet_h);

    let cfg = PoolConfig {
        network: Network::Devnet,
        listen: "127.0.0.1:0".into(),
        data_dir: pool_dir.clone(),
        node_rpc: rpc_addr.clone(),
        rpc_cookie: Some(cookie_path),
        pool_name: "Test Devnet Pool".into(),
        fee_bps: 100, // 1% -> faucet_addr
        fee_address: Some(faucet_addr.clone()),
        fee_address_file: None,
        min_payout_grains: 10_000_000,
        pplns_shares: 100,
        pplns_window_factor: 2,
        initial_share_diff: 8,
        min_share_diff: 1,
        target_share_secs: 5,
        max_conns_per_ip: 16,
        template_poll_ms: 250,
        payout_interval_secs: 1,
        worker_idle_secs: 90,
        wallet_passphrase: None,
        expose_public_miners: false,
    };

    let coord = PoolCoordinator::open(cfg).unwrap();
    coord.refresh_template(true).await.unwrap();

    let poll_coord = Arc::clone(&coord);
    let poll_task = tokio::spawn(async move {
        let mut t = tokio::time::interval(Duration::from_millis(250));
        loop {
            t.tick().await;
            let _ = poll_coord.refresh_template(false).await;
        }
    });

    let router = build_router(Arc::clone(&coord));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pool_addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    // Run real scruple WS pool miner on OS thread until >= 3 blocks are found on Devnet.
    let stop = Arc::new(AtomicBool::new(false));
    let stop_m = Arc::clone(&stop);
    let ws_url = format!("ws://{pool_addr}/ws");
    let m_addr = miner_addr.clone();
    let miner_thread = std::thread::spawn(move || {
        let mcfg = PoolMineConfig::new(ws_url, m_addr, "test-rig", 1, false);
        run_pool_miner(&mcfg, stop_m)
    });

    let mut saw_leaderboard_hashrate = false;
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        let stats = coord.stats_snapshot();
        if !stats.leaderboard.by_hashrate.is_empty() {
            saw_leaderboard_hashrate = true;
        }
        if stats.blocks_found >= 3 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for pool miner to solve 3 devnet blocks (got {})",
            stats.blocks_found
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(saw_leaderboard_hashrate, "expected a hashrate leaderboard entry while mining");

    stop.store(true, Ordering::SeqCst);
    let mine_stats = miner_thread.join().unwrap().unwrap();
    assert!(mine_stats.accepted_shares >= 3);
    let miner_acct = coord.ledger.get_miner(&miner_addr).unwrap().unwrap();
    assert!(
        miner_acct.rejected_shares <= 2,
        "unexpected startup rejections: {}",
        miner_acct.rejected_shares
    );

    // Run settlement cycle -> should mature at least block #1 (`height >= 1 + 2`) and broadcast payout!
    run_settlement_cycle(&coord).await.unwrap();
    let payouts = coord.recent_payouts(10);
    assert!(
        !payouts.is_empty(),
        "expected batch payout transaction after Devnet coinbase maturity"
    );
    assert!(payouts[0].recipient_count >= 1);
    assert!(
        payouts[0].recipients.is_empty(),
        "public payout recipients must be redacted by default"
    );

    let snap = coord.stats_snapshot();
    assert!(
        snap.top_miners.is_empty() && snap.active_worker_list.is_empty(),
        "public stats should redact miner addresses/worker names by default"
    );
    assert!(!snap.leaderboard.by_best_share.is_empty());
    assert!(snap.network_difficulty_hashes > 0.0);

    let pub_blocks = coord.recent_blocks(10);
    assert!(!pub_blocks.is_empty());
    assert!(pub_blocks.iter().all(|b| b.finder_address.is_empty() && b.finder_worker.is_empty()));

    let full_lookup = coord.lookup_miner(&miner_addr);
    assert!(full_lookup.found);
    let rig = full_lookup
        .worker_totals
        .iter()
        .find(|w| w.worker_name == "test-rig")
        .expect("per worker totals for the mining rig");
    assert!(rig.accepted_shares >= 3);
    assert_eq!(rig.accepted_shares, miner_acct.accepted_shares);
    assert_eq!(rig.rejected_shares, miner_acct.rejected_shares);
    assert!(!rig.online);
    let hist = coord
        .miner_history(&miner_addr, 3600, 12)
        .expect("history for a valid address");
    assert!(coord.miner_history("not-an-address", 3600, 12).is_none());
    let rig_series = hist
        .workers
        .iter()
        .find(|w| w.worker_name == "test-rig")
        .expect("worker series");
    assert_eq!(
        rig_series.points.iter().map(|p| p.accepted).sum::<u64>(),
        rig.accepted_shares
    );
    assert_eq!(
        hist.miner.iter().map(|p| p.accepted).sum::<u64>(),
        miner_acct.accepted_shares
    );
    assert!(hist.miner.iter().any(|p| p.hps > 0));
    let prefix_lookup = coord.lookup_miner(&miner_addr[..10]);
    assert!(!prefix_lookup.found);

    // Confirm the mempool payout transaction by mining 1 extra block directly on the node.
    let mut pow = RandomXEngine::new();
    {
        let mut c = ctx.chain.lock().unwrap();
        c.mine_one_block([0x99; 32], &mut pow).unwrap();
    }

    // Verify both miner and 1% fee recipient now hold real confirmed on-chain UTXOs!
    let miner_utxos = call_rpc(
        &rpc_addr,
        "utxos",
        serde_json::json!({ "addr_hashes": [hex::encode(miner_h)] }),
        Some(&cookie),
    )
    .unwrap();
    let faucet_utxos = call_rpc(
        &rpc_addr,
        "utxos",
        serde_json::json!({ "addr_hashes": [hex::encode(faucet_h)] }),
        Some(&cookie),
    )
    .unwrap();

    let miner_sum: u64 = miner_utxos
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["utxo"]["output"]["amount"].as_u64().unwrap_or(0))
        .sum();
    let faucet_sum: u64 = faucet_utxos
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["utxo"]["output"]["amount"].as_u64().unwrap_or(0))
        .sum();

    assert!(
        miner_sum > 90_000_000,
        "miner expected ~99% of block reward, got {miner_sum}"
    );
    assert!(
        (990_000..=1_000_000).contains(&faucet_sum),
        "fee address expected ~1% (1,000,000 gr minus tiny proportional fee), got {faucet_sum}"
    );

    poll_task.abort();
    server_task.abort();
    ctx.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
