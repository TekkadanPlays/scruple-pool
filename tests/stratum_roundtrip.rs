use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use scruple::chain::ChainState;
use scruple::crypto::format_address_bech32m;
use scruple::p2p::{NodeContext, NodeContextConfig};
use scruple::params::{Network, NetworkParams};
use scruple::pow::RandomXEngine;
use scruple::rpc::start_rpc;
use scruple::wallet::Wallet;
use scruple_pool::config::PoolConfig;
use scruple_pool::coordinator::PoolCoordinator;
use scruple_pool::http::build_router;
use scruple_pool::stratum::{run_stratum_bridge, serve_stratum, BridgeConfig};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let mut p = std::env::temp_dir();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    p.push(format!(
        "scruple_stratum_{tag}_{}_{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

async fn setup_devnet_pool(
    tag: &str,
    initial_share_diff: u64,
) -> (
    std::path::PathBuf,
    Arc<PoolCoordinator>,
    SocketAddr,
    SocketAddr,
) {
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
    let _cookie = start_rpc(Arc::clone(&ctx), rpc_addr.clone(), &node_dir).unwrap();

    let cfg = PoolConfig {
        network: Network::Devnet,
        listen: "127.0.0.1:0".into(),
        data_dir: pool_dir,
        node_rpc: rpc_addr,
        rpc_cookie: Some(node_dir.join(".cookie")),
        pool_name: "Stratum Devnet Pool".into(),
        fee_bps: 100,
        fee_address: None,
        fee_address_file: None,
        min_payout_grains: 10_000_000,
        pplns_shares: 200,
        pplns_window_factor: 2,
        initial_share_diff,
        min_share_diff: 1,
        target_share_secs: 5,
        max_conns_per_ip: 32,
        max_workers: 256,
        trust_proxy_headers: false,
        template_poll_ms: 200,
        payout_interval_secs: 5,
        worker_idle_secs: 90,
        wallet_passphrase: None,
        expose_public_miners: false,
        stratum_listen: None,
    };

    let coord = PoolCoordinator::open(cfg).unwrap();
    coord.refresh_template(true).await.unwrap();

    let poll_coord = Arc::clone(&coord);
    tokio::spawn(async move {
        let mut t = tokio::time::interval(Duration::from_millis(200));
        loop {
            t.tick().await;
            let _ = poll_coord.refresh_template(false).await;
        }
    });

    let router = build_router(Arc::clone(&coord));
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            http_listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let stratum_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stratum_addr = stratum_listener.local_addr().unwrap();
    let s_coord = Arc::clone(&coord);
    tokio::spawn(async move {
        let _ = serve_stratum(stratum_listener, s_coord).await;
    });

    (dir, coord, http_addr, stratum_addr)
}

async fn solve_and_submit_via_stratum(
    addr: SocketAddr,
    login: &str,
    coord: &PoolCoordinator,
    target_total_blocks: usize,
) -> u64 {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (rh, mut wh) = stream.into_split();
    let mut reader = BufReader::new(rh);

    let login_req = json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "login",
        "params": {
            "login": login,
            "pass": "x",
            "agent": "xmrig-scruple/6.24.0-test",
            "algo": ["rx/scruple", "rx/0"],
        }
    });
    let mut line = serde_json::to_string(&login_req).unwrap();
    line.push('\n');
    wh.write_all(line.as_bytes()).await.unwrap();
    wh.flush().await.unwrap();

    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).await.unwrap();
    let resp: Value = serde_json::from_str(&resp_line).unwrap();
    assert!(resp["error"].is_null(), "unexpected login error: {resp}");
    assert_eq!(resp["result"]["status"], "OK");

    let mut cur_job = resp["result"]["job"].clone();
    let mut pow = RandomXEngine::new();
    let mut next_id: u64 = 2;
    let mut accepted_count: u64 = 0;
    let mut last_blob = String::new();
    let mut nonce32: u32 = 0;

    let deadline = Instant::now() + Duration::from_secs(45);
    while coord.stats_snapshot().blocks_found < target_total_blocks {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for Stratum blocks"
        );

        // Drain any pending job notifications before scanning nonces.
        loop {
            let mut peek = String::new();
            match tokio::time::timeout(Duration::from_millis(2), reader.read_line(&mut peek)).await
            {
                Ok(Ok(n)) if n > 0 => {
                    if let Ok(v) = serde_json::from_str::<Value>(&peek) {
                        if v["method"] == "job" {
                            cur_job = v["params"].clone();
                        }
                    }
                }
                _ => break,
            }
        }

        let job_id = cur_job["job_id"].as_str().unwrap().to_string();
        let blob_hex = cur_job["blob"].as_str().unwrap().to_string();
        if blob_hex != last_blob {
            last_blob = blob_hex.clone();
            nonce32 = 0;
        }
        assert_eq!(cur_job["algo"], "rx/scruple");
        let mut blob: [u8; 85] = hex::decode(&blob_hex).unwrap().try_into().unwrap();
        let seed: [u8; 32] = hex::decode(cur_job["seed_hash"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let target_raw: [u8; 8] = hex::decode(cur_job["target"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let target64 = u64::from_le_bytes(target_raw);

        // Scan 4-byte nonce at offset 77 using big-endian leading 64 bits comparison.
        let mut found = None;
        for _ in 0..256 {
            let candidate = nonce32;
            nonce32 = nonce32.wrapping_add(1);
            blob[77..81].copy_from_slice(&candidate.to_le_bytes());
            let mut hdr_dec = scruple::codec::Decoder::new(&blob);
            let hdr = scruple::types::BlockHeader::decode(&mut hdr_dec).unwrap();
            let h = pow.hash_header(seed, &hdr).unwrap();
            let hi = u64::from_be_bytes(h[0..8].try_into().unwrap());
            if hi < target64 {
                found = Some((hex::encode(&blob[77..81]), hex::encode(h)));
                break;
            }
        }

        let Some((nonce4_hex, res_hex)) = found else {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        };

        let req_id = next_id;
        next_id += 1;
        let submit = json!({
            "id": req_id,
            "jsonrpc": "2.0",
            "method": "submit",
            "params": {
                "id": resp["result"]["id"],
                "job_id": job_id,
                "nonce": nonce4_hex,
                "result": res_hex,
            }
        });
        let mut s_line = serde_json::to_string(&submit).unwrap();
        s_line.push('\n');
        wh.write_all(s_line.as_bytes()).await.unwrap();
        wh.flush().await.unwrap();

        loop {
            let mut ack_line = String::new();
            let n = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut ack_line))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "unexpected EOF waiting for submit ack");
            let v: Value = serde_json::from_str(&ack_line).unwrap();
            if v["method"] == "job" {
                cur_job = v["params"].clone();
                continue;
            }
            if v["id"] == req_id {
                assert!(v["error"].is_null(), "share rejected: {v}");
                assert_eq!(v["result"]["status"], "OK");
                accepted_count += 1;
                break;
            }
        }
    }

    accepted_count
}

#[tokio::test]
async fn stratum_rejects_stock_rx0_and_mines_via_bridge_and_native_listener() {
    let (dir, coord, http_addr, native_stratum_addr) = setup_devnet_pool("e2e", 2).await;

    let bridge_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bridge_addr = bridge_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = run_stratum_bridge(
            bridge_listener,
            BridgeConfig {
                listen_addr: bridge_addr,
                pool_url: format!("ws://{http_addr}/ws"),
                default_address: None,
                max_clients: 32,
                max_conns_per_ip: 16,
                allow_insecure_ws: false,
            },
        )
        .await;
    });

    let (wallet, _) = Wallet::create_new();
    let h = wallet.keys[0].addr_hash().unwrap();
    let miner_addr = format_address_bech32m(Network::Devnet, 1, &h);

    // 1. Stock rx/0-only client must be rejected cleanly with actionable guidance.
    {
        let stream = TcpStream::connect(bridge_addr).await.unwrap();
        let (rh, mut wh) = stream.into_split();
        let mut reader = BufReader::new(rh);
        let bad_login = json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": "login",
            "params": {
                "login": format!("{miner_addr}.stock"),
                "pass": "x",
                "agent": "XMRig/6.24.0",
                "algo": ["rx/0", "rx/wow"],
            }
        });
        let mut line = serde_json::to_string(&bad_login).unwrap();
        line.push('\n');
        wh.write_all(line.as_bytes()).await.unwrap();
        wh.flush().await.unwrap();

        let mut resp_line = String::new();
        reader.read_line(&mut resp_line).await.unwrap();
        let resp: Value = serde_json::from_str(&resp_line).unwrap();
        let err_msg = resp["error"]["message"].as_str().unwrap_or("");
        assert!(
            err_msg.contains("Unsupported miner") && err_msg.contains("xmrig-scruple"),
            "unexpected error response: {resp}"
        );
    }

    // 2. Mine 2 devnet blocks through scruple-stratum-bridge -> WebSocket -> scruple-pool.
    let bridge_shares =
        solve_and_submit_via_stratum(bridge_addr, &format!("{miner_addr}.bridge-rig"), &coord, 2)
            .await;
    assert!(bridge_shares >= 2);

    // 3. Mine 2 more devnet blocks directly against --stratum-listen native TCP listener.
    let native_shares = solve_and_submit_via_stratum(
        native_stratum_addr,
        &format!("{miner_addr}.native-rig"),
        &coord,
        4,
    )
    .await;
    assert!(native_shares >= 2);

    let acct = coord.ledger.get_miner(&miner_addr).unwrap().unwrap();
    assert_eq!(acct.rejected_shares, 0);
    assert_eq!(acct.accepted_shares, bridge_shares + native_shares);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "requires local compiled xmrig-scruple binary"]
async fn live_xmrig_binary_mines_devnet_blocks_via_bridge() {
    let xmrig_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("xmrig-scruple")
        .join("build")
        .join(if cfg!(windows) { "xmrig.exe" } else { "xmrig" });
    assert!(
        xmrig_path.exists(),
        "compiled xmrig-scruple binary not found at {}",
        xmrig_path.display()
    );

    let (dir, coord, http_addr, _) = setup_devnet_pool("xmrig_live", 64).await;

    let bridge_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bridge_addr = bridge_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = run_stratum_bridge(
            bridge_listener,
            BridgeConfig {
                listen_addr: bridge_addr,
                pool_url: format!("ws://{http_addr}/ws"),
                default_address: None,
                max_clients: 32,
                max_conns_per_ip: 16,
                allow_insecure_ws: false,
            },
        )
        .await;
    });

    let (wallet, _) = Wallet::create_new();
    let h = wallet.keys[0].addr_hash().unwrap();
    let miner_addr = format_address_bech32m(Network::Devnet, 1, &h);

    struct ChildGuard(Option<std::process::Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(ref mut c) = self.0 {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    let child = std::process::Command::new(&xmrig_path)
        .args([
            "--algo=rx/scruple",
            "-o",
            &bridge_addr.to_string(),
            "-u",
            &format!("{miner_addr}.xmrig-live"),
            "-p",
            "x",
            "--donate-level=0",
            "--no-color",
            "--randomx-mode=light",
            "-t",
            "1",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn xmrig-scruple binary");
    let mut guard = ChildGuard(Some(child));

    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if coord.stats_snapshot().blocks_found >= 2 {
            break;
        }
        if let Some(status) = guard.0.as_mut().unwrap().try_wait().unwrap() {
            let _ = std::fs::remove_dir_all(&dir);
            panic!("xmrig exited prematurely with {status}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for xmrig.exe to mine 2 devnet blocks"
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let mut c = guard.0.take().unwrap();
    let _ = c.kill();
    let out = c.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    println!("=== xmrig stdout ===\n{stdout}");

    let stats = coord.stats_snapshot();
    let acct = coord.ledger.get_miner(&miner_addr).unwrap().unwrap();
    assert!(acct.accepted_shares >= 2);
    assert!(stats.blocks_found >= 2);
    assert!(
        !stdout.contains("low difficulty share"),
        "unexpected low diff share rejection:\n{stdout}"
    );
    assert!(
        !stdout.contains("duplicate share"),
        "unexpected duplicate share rejection:\n{stdout}"
    );
    assert!(
        stats
            .client_agents
            .iter()
            .any(|a| a.agent.to_ascii_lowercase().contains("xmrig")),
        "expected XMRig client agent telemetry, got {:?}",
        stats.client_agents
    );

    let _ = std::fs::remove_dir_all(&dir);
}
