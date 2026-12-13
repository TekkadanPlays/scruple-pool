use std::sync::Arc;

use scruple::chain::ChainState;
use scruple::crypto::{format_address_bech32m, parse_address_for_network, Hash32};
use scruple::p2p::{NodeContext, NodeContextConfig};
use scruple::params::{Network, NetworkParams, BLOCK_REWARD, MIN_RELAY_FEE_PER_BYTE};
use scruple::pow::RandomXEngine;
use scruple::rpc::{call_rpc, start_rpc, SpendableUtxo};
use scruple::types::OutPoint;
use scruple::wallet::Wallet;
use scruple_pool::config::PoolConfig;
use scruple_pool::coordinator::PoolCoordinator;
use scruple_pool::ledger::{BlockStatus, PendingPayout};
use scruple_pool::payouts::{reconcile_pending_payouts, run_settlement_cycle};

struct Harness {
    dir: std::path::PathBuf,
    ctx: Arc<NodeContext>,
    coord: Arc<PoolCoordinator>,
    rpc_addr: String,
    cookie: String,
    pool_hash: Hash32,
    mined: Vec<(u64, String)>,
}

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

fn devnet_address() -> (String, Hash32) {
    let (w, _) = Wallet::create_new();
    let h = w.keys[0].addr_hash().unwrap();
    (format_address_bech32m(Network::Devnet, 1, &h), h)
}

fn on_chain_sum(h: &Harness, hash: Hash32) -> u64 {
    let v = call_rpc(
        &h.rpc_addr,
        "utxos",
        serde_json::json!({ "addr_hashes": [hex::encode(hash)] }),
        Some(&h.cookie),
    )
    .unwrap();
    v.as_array()
        .unwrap()
        .iter()
        .map(|u| u["utxo"]["output"]["amount"].as_u64().unwrap_or(0))
        .sum()
}

impl Harness {
    fn new(tag: &str, fee_address: Option<String>, fee_bps: u16) -> Self {
        let dir = temp_dir(tag);
        let node_dir = dir.join("node");
        let pool_dir = dir.join("pool");
        std::fs::create_dir_all(&node_dir).unwrap();
        std::fs::create_dir_all(&pool_dir).unwrap();
        let chain = ChainState::new_in_memory(NetworkParams::for_network(Network::Devnet));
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
        let cfg = PoolConfig {
            network: Network::Devnet,
            listen: "127.0.0.1:0".into(),
            data_dir: pool_dir,
            node_rpc: rpc_addr.clone(),
            rpc_cookie: Some(node_dir.join(".cookie")),
            pool_name: "settlement".into(),
            fee_bps,
            fee_address,
            fee_address_file: None,
            min_payout_grains: 10_000_000,
            pplns_shares: 1000,
            pplns_window_factor: 2,
            initial_share_diff: 8,
            min_share_diff: 1,
            target_share_secs: 5,
            max_conns_per_ip: 16,
            max_workers: 256,
            trust_proxy_headers: false,
            template_poll_ms: 250,
            payout_interval_secs: 1,
            worker_idle_secs: 90,
            wallet_passphrase: None,
            expose_public_miners: false,
            stratum_listen: None,
        };
        let coord = PoolCoordinator::open(cfg).unwrap();
        let (_, pool_hash, _) =
            parse_address_for_network(&coord.current_mining_address(), Network::Devnet).unwrap();
        Self {
            dir,
            ctx,
            coord,
            rpc_addr,
            cookie,
            pool_hash,
            mined: Vec::new(),
        }
    }

    fn mine_to_pool(&mut self, blocks: usize) {
        let mut pow = RandomXEngine::new();
        for _ in 0..blocks {
            let mut c = self.ctx.chain.lock().unwrap();
            let (block, height, _) = c.mine_one_block(self.pool_hash, &mut pow).unwrap();
            self.mined
                .push((height, hex::encode(block.header.block_hash())));
        }
    }

    async fn spendable(&self) -> Vec<SpendableUtxo> {
        let hashes: Vec<String> = {
            let g = self.coord.pool_wallet.lock().unwrap();
            g.wallet
                .keys
                .iter()
                .filter_map(|k| k.addr_hash().ok().map(hex::encode))
                .collect()
        };
        let val = self
            .coord
            .node_rpc_call("utxos", serde_json::json!({ "addr_hashes": hashes }))
            .await
            .unwrap();
        serde_json::from_value(val).unwrap()
    }

    fn finish(self) {
        self.ctx.shutdown();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn credit_shares(h: &Harness, shares: &[(&str, u64)]) {
    for (addr, diff) in shares {
        h.coord
            .ledger
            .record_accepted_share(addr, "rig", "test", *diff, *diff, 1, 1000, 1000)
            .unwrap();
    }
}

#[tokio::test]
async fn multi_miner_block_settles_and_pays_exact_proportions_on_chain() {
    let (fee_addr, fee_hash) = devnet_address();
    let (a_addr, a_hash) = devnet_address();
    let (b_addr, b_hash) = devnet_address();
    let (c_addr, c_hash) = devnet_address();
    let mut h = Harness::new("multi", Some(fee_addr.clone()), 100);
    h.mine_to_pool(4);
    let (height, hash) = h.mined[0].clone();

    credit_shares(
        &h,
        &[
            (a_addr.as_str(), 1_000),
            (b_addr.as_str(), 3_000),
            (c_addr.as_str(), 6_000),
        ],
    );
    h.coord
        .ledger
        .record_found_block(
            height,
            &hash,
            BLOCK_REWARD,
            &a_addr,
            "rig",
            2000,
            1000,
            0,
            10_000,
            10_000,
            100,
        )
        .unwrap();

    run_settlement_cycle(&h.coord).await.unwrap();

    let blk = &h.coord.ledger.list_blocks().unwrap()[0];
    assert_eq!(blk.status, BlockStatus::Confirmed);
    assert!(blk.settled);

    let fee = BLOCK_REWARD / 100;
    let distributable = BLOCK_REWARD - fee;
    let share_a = distributable / 10;
    let share_b = distributable * 3 / 10;
    let share_c = distributable * 6 / 10;
    let credited = |addr: &str| {
        let m = h.coord.ledger.get_miner(addr).unwrap().unwrap();
        m.pending_grains + m.paid_grains
    };
    let charged = h.coord.ledger.list_payouts(10).unwrap()[0].fee_charged_grains;
    assert!(charged > 0);
    assert!(credited(&a_addr).abs_diff(share_a) <= 2);
    assert!(credited(&b_addr).abs_diff(share_b) <= 2 + charged);
    assert!(credited(&c_addr).abs_diff(share_c) <= 2 + charged);
    assert_eq!(
        credited(&a_addr) + credited(&b_addr) + credited(&c_addr) + credited(&fee_addr) + charged,
        BLOCK_REWARD
    );

    let payouts = h.coord.ledger.list_payouts(10).unwrap();
    assert_eq!(payouts.len(), 1);
    assert!(h.coord.ledger.list_pending_payouts().unwrap().is_empty());
    assert!(payouts[0].fee_paid_grains > 0);
    assert_eq!(payouts[0].fee_charged_grains, payouts[0].fee_paid_grains);

    h.mine_to_pool(1);
    let a_acct = h.coord.ledger.get_miner(&a_addr).unwrap().unwrap();
    assert_eq!(a_acct.paid_grains, 0, "below min payout, must stay pending");
    assert!(a_acct.pending_grains.abs_diff(share_a) <= 2);
    assert_eq!(on_chain_sum(&h, a_hash), 0);
    for (addr, hash) in [(&b_addr, b_hash), (&c_addr, c_hash), (&fee_addr, fee_hash)] {
        let paid = h.coord.ledger.get_miner(addr).unwrap().unwrap().paid_grains;
        assert!(paid > 0, "{addr} was not paid");
        assert_eq!(on_chain_sum(&h, hash), paid, "on-chain amount for {addr}");
    }

    let miners = h.coord.ledger.list_miners().unwrap();
    let liabilities: u64 = miners.iter().map(|m| m.pending_grains).sum();
    let paid_out: u64 = miners.iter().map(|m| m.paid_grains).sum();
    assert_eq!(liabilities + paid_out + charged, BLOCK_REWARD);
    let pool_spendable: u64 = h
        .spendable()
        .await
        .iter()
        .filter(|s| s.mature)
        .map(|s| s.utxo.output.amount)
        .sum();
    assert!(
        pool_spendable >= liabilities,
        "wallet must cover pending balances"
    );
    run_settlement_cycle(&h.coord).await.unwrap();
    assert_eq!(h.coord.ledger.list_payouts(10).unwrap().len(), 1);
    h.finish();
}

#[tokio::test]
async fn orphaned_block_is_never_paid() {
    let (a_addr, a_hash) = devnet_address();
    let mut h = Harness::new("orphan", None, 0);
    h.mine_to_pool(4);
    let (height, _) = h.mined[0].clone();
    credit_shares(&h, &[(a_addr.as_str(), 1_000)]);
    h.coord
        .ledger
        .record_found_block(
            height,
            &"ab".repeat(32),
            BLOCK_REWARD,
            &a_addr,
            "rig",
            2000,
            1000,
            0,
            1,
            1,
            0,
        )
        .unwrap();

    run_settlement_cycle(&h.coord).await.unwrap();

    let blk = &h.coord.ledger.list_blocks().unwrap()[0];
    assert_eq!(blk.status, BlockStatus::Orphaned);
    assert_eq!(
        h.coord
            .ledger
            .get_miner(&a_addr)
            .unwrap()
            .unwrap()
            .pending_grains,
        0
    );
    assert!(h.coord.ledger.list_payouts(10).unwrap().is_empty());
    assert_eq!(on_chain_sum(&h, a_hash), 0);
    h.finish();
}

async fn seeded_pending_payout(
    h: &Harness,
    miner_addr: &str,
    miner_hash: Hash32,
    broadcast_first: bool,
) -> PendingPayout {
    credit_shares(h, &[(miner_addr, 1_000)]);
    let (height, hash) = h.mined[0].clone();
    h.coord
        .ledger
        .record_found_block(
            height,
            &hash,
            BLOCK_REWARD,
            miner_addr,
            "rig",
            2000,
            1000,
            0,
            1,
            1,
            0,
        )
        .unwrap();
    h.coord
        .ledger
        .settle_confirmed_block(height, &hash, 0, None)
        .unwrap();
    let pending_before = h
        .coord
        .ledger
        .get_miner(miner_addr)
        .unwrap()
        .unwrap()
        .pending_grains;
    assert_eq!(pending_before, BLOCK_REWARD);

    let usable: Vec<_> = h
        .spendable()
        .await
        .into_iter()
        .filter(|s| s.mature)
        .map(|s| (s.outpoint, s.utxo))
        .collect();
    let net = pending_before - 5_000;
    let (tx, preview) = {
        let mut g = h.coord.pool_wallet.lock().unwrap();
        g.wallet
            .build_and_sign_multi_recipient_tx(
                &usable,
                None,
                &[(1u8, miner_hash, net)],
                MIN_RELAY_FEE_PER_BYTE,
                None,
                |_| false,
            )
            .unwrap()
    };
    if broadcast_first {
        call_rpc(
            &h.rpc_addr,
            "submit_tx",
            serde_json::json!({ "tx_hex": hex::encode(tx.to_bytes()), "fast_fluff": true }),
            Some(&h.cookie),
        )
        .unwrap();
    }
    let pending = PendingPayout {
        txid_hex: hex::encode(tx.txid()),
        raw_hex: hex::encode(tx.to_bytes()),
        debits_and_payouts: vec![(miner_addr.to_owned(), pending_before, net)],
        spent_outpoints: tx.inputs.clone(),
        fee_paid_grains: preview.fee,
        fee_charged_grains: 5_000,
        created_at: 1,
    };
    h.coord.ledger.prepare_payout(&pending).unwrap();
    pending
}

#[tokio::test]
async fn crash_after_broadcast_completes_payout_without_paying_twice() {
    let (a_addr, a_hash) = devnet_address();
    let mut h = Harness::new("crash_after", None, 0);
    h.mine_to_pool(4);
    let p = seeded_pending_payout(&h, &a_addr, a_hash, true).await;

    reconcile_pending_payouts(&h.coord).await.unwrap();
    assert!(h.coord.ledger.list_pending_payouts().unwrap().is_empty());
    let m = h.coord.ledger.get_miner(&a_addr).unwrap().unwrap();
    assert_eq!(m.pending_grains, 0);
    assert_eq!(m.paid_grains, p.debits_and_payouts[0].2);
    assert_eq!(h.coord.ledger.list_payouts(10).unwrap().len(), 1);

    run_settlement_cycle(&h.coord).await.unwrap();
    assert_eq!(h.coord.ledger.list_payouts(10).unwrap().len(), 1);
    h.mine_to_pool(1);
    assert_eq!(on_chain_sum(&h, a_hash), p.debits_and_payouts[0].2);
    h.finish();
}

#[tokio::test]
async fn crash_before_broadcast_resubmits_the_signed_payout() {
    let (a_addr, a_hash) = devnet_address();
    let mut h = Harness::new("crash_before", None, 0);
    h.mine_to_pool(4);
    let p = seeded_pending_payout(&h, &a_addr, a_hash, false).await;
    assert_eq!(on_chain_sum(&h, a_hash), 0);

    reconcile_pending_payouts(&h.coord).await.unwrap();
    assert!(h.coord.ledger.list_pending_payouts().unwrap().is_empty());
    assert_eq!(
        h.coord
            .ledger
            .get_miner(&a_addr)
            .unwrap()
            .unwrap()
            .paid_grains,
        p.debits_and_payouts[0].2
    );
    h.mine_to_pool(1);
    assert_eq!(on_chain_sum(&h, a_hash), p.debits_and_payouts[0].2);
    h.finish();
}

#[tokio::test]
async fn rejected_unbroadcast_payout_is_refunded_and_not_lost() {
    let (a_addr, _) = devnet_address();
    let mut h = Harness::new("refund", None, 0);
    h.mine_to_pool(4);
    credit_shares(&h, &[(a_addr.as_str(), 1_000)]);
    let (height, hash) = h.mined[0].clone();
    h.coord
        .ledger
        .record_found_block(
            height, &hash, 50_000_000, &a_addr, "rig", 2000, 1000, 0, 1, 1, 0,
        )
        .unwrap();
    h.coord
        .ledger
        .settle_confirmed_block(height, &hash, 0, None)
        .unwrap();

    let live: OutPoint = h.spendable().await[0].outpoint;
    let bogus = PendingPayout {
        txid_hex: "00".repeat(32),
        raw_hex: "00".into(),
        debits_and_payouts: vec![(a_addr.clone(), 50_000_000, 49_000_000)],
        spent_outpoints: vec![live],
        fee_paid_grains: 0,
        fee_charged_grains: 1_000_000,
        created_at: 1,
    };
    h.coord.ledger.prepare_payout(&bogus).unwrap();
    assert_eq!(
        h.coord
            .ledger
            .get_miner(&a_addr)
            .unwrap()
            .unwrap()
            .pending_grains,
        0
    );

    reconcile_pending_payouts(&h.coord).await.unwrap();
    let m = h.coord.ledger.get_miner(&a_addr).unwrap().unwrap();
    assert_eq!(m.pending_grains, 50_000_000);
    assert_eq!(m.paid_grains, 0);
    assert!(h.coord.ledger.list_pending_payouts().unwrap().is_empty());
    assert!(h.coord.ledger.list_payouts(10).unwrap().is_empty());
    h.finish();
}
