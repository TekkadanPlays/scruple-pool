use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use axum::extract::{ConnectInfo, Path, Query, State, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use scruple::pool::{PoolClientMsg, PoolServerMsg, PROTOCOL_VERSION};
use scruple::pow::{difficulty_to_target, effective_share_target};
use serde::Deserialize;

use crate::coordinator::{
    canonicalize_pool_address, now_unix_secs, BlockTemplateJob, PoolCoordinator,
};

const MAX_WS_MSG_BYTES: usize = 16 * 1024;

pub fn build_router(coord: Arc<PoolCoordinator>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/ws", get(ws_handler))
        .route("/ws/pool", get(ws_handler))
        .route("/api/v1/stats", get(stats_handler))
        .route("/api/v1/history", get(history_handler))
        .route("/api/v1/blocks", get(blocks_handler))
        .route("/api/v1/payouts", get(payouts_handler))
        .route("/api/v1/miner/{address}", get(miner_handler))
        .with_state(coord)
}

#[derive(Debug, Default, Deserialize)]
struct LimitQuery {
    limit: Option<usize>,
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok\n")
}

async fn stats_handler(State(coord): State<Arc<PoolCoordinator>>) -> impl IntoResponse {
    Json(coord.stats_snapshot())
}

async fn history_handler(State(coord): State<Arc<PoolCoordinator>>) -> impl IntoResponse {
    Json(coord.history_snapshot())
}

async fn blocks_handler(
    State(coord): State<Arc<PoolCoordinator>>,
    Query(q): Query<LimitQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    Json(coord.recent_blocks(limit))
}

async fn payouts_handler(
    State(coord): State<Arc<PoolCoordinator>>,
    Query(q): Query<LimitQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    Json(coord.recent_payouts(limit))
}

async fn miner_handler(
    State(coord): State<Arc<PoolCoordinator>>,
    Path(address): Path<String>,
) -> impl IntoResponse {
    Json(coord.lookup_miner(address.trim()))
}

fn is_internal_proxy_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0xC0) == 64)
                || v4.is_unspecified()
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_internal_proxy_ip(IpAddr::V4(mapped));
            }
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || v6.is_unspecified()
                || (seg0 & 0xfe00) == 0xfc00
                || (seg0 & 0xffc0) == 0xfe80
        }
    }
}

/// Resolve the effective client IP and whether the per-IP connection limit should apply.
///
/// Only trusts forwarding headers when `trust_proxy_headers` is enabled AND the direct TCP peer
/// is an internal/loopback proxy address (so direct attackers cannot spoof `X-Forwarded-For`).
/// When an internal proxy (e.g. K3s ServiceLB SNAT) supplies only internal addresses in forwarding
/// headers, returns `(peer_ip, false)` so all miners behind that SNAT hop aren't locked out by a
/// single-IP limit while the global `--max-workers` cap remains enforced.
pub fn resolve_client_ip(
    peer_ip: IpAddr,
    headers: &HeaderMap,
    trust_proxy_headers: bool,
) -> (String, bool) {
    if !trust_proxy_headers || !is_internal_proxy_ip(peer_ip) {
        return (peer_ip.to_string(), true);
    }

    for val in headers.get_all("x-forwarded-for") {
        if let Ok(s) = val.to_str() {
            for part in s.rsplit(',') {
                if let Ok(cand) = part.trim().parse::<IpAddr>() {
                    if !is_internal_proxy_ip(cand) {
                        return (cand.to_string(), true);
                    }
                }
            }
        }
    }

    for hdr_name in ["x-real-ip", "cf-connecting-ip"] {
        if let Some(s) = headers.get(hdr_name).and_then(|v| v.to_str().ok()) {
            if let Ok(cand) = s.trim().parse::<IpAddr>() {
                if !is_internal_proxy_ip(cand) {
                    return (cand.to_string(), true);
                }
            }
        }
    }

    (peer_ip.to_string(), false)
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    State(coord): State<Arc<PoolCoordinator>>,
) -> impl IntoResponse {
    let (ip, enforce_per_ip) =
        resolve_client_ip(addr.ip(), &headers, coord.config.trust_proxy_headers);
    if let Err(reason) = coord.try_acquire_conn_slot(&ip, enforce_per_ip) {
        return (StatusCode::TOO_MANY_REQUESTS, reason).into_response();
    }
    ws.max_message_size(MAX_WS_MSG_BYTES)
        .max_frame_size(MAX_WS_MSG_BYTES)
        .on_upgrade(move |socket| handle_worker_socket(socket, coord, ip, enforce_per_ip))
}

fn job_to_server_msg(
    job: &BlockTemplateJob,
    share_difficulty: u64,
    nonce_start: u64,
    nonce_end: u64,
    clean_jobs: bool,
) -> PoolServerMsg {
    let share_target =
        effective_share_target(share_difficulty.max(1), job.block.header.target_bits)
            .unwrap_or_else(|_| difficulty_to_target(share_difficulty.max(1)));
    PoolServerMsg::Job {
        job_id: job.job_id.clone(),
        height: job.height,
        header_hex: hex::encode(job.block.header.to_bytes()),
        seed_hash: hex::encode(job.seed),
        network_target_bits: Some(job.block.header.target_bits),
        share_target_hex: hex::encode(share_target.to_be_bytes()),
        share_difficulty: share_difficulty.max(1),
        nonce_start,
        nonce_end,
        clean_jobs,
    }
}

async fn send_json(ws: &mut WebSocket, msg: &PoolServerMsg) -> bool {
    let Ok(txt) = serde_json::to_string(msg) else {
        return false;
    };
    ws.send(Message::Text(txt.into())).await.is_ok()
}

async fn handle_worker_socket(
    mut ws: WebSocket,
    coord: Arc<PoolCoordinator>,
    ip: String,
    enforce_per_ip: bool,
) {
    struct IpGuard(Arc<PoolCoordinator>, String, bool);
    impl Drop for IpGuard {
        fn drop(&mut self) {
            self.0.release_conn_slot(&self.1, self.2);
        }
    }
    let _ip_guard = IpGuard(Arc::clone(&coord), ip, enforce_per_ip);

    // Wait up to 10s for initial `Hello`.
    let hello = match tokio::time::timeout(Duration::from_secs(10), ws.recv()).await {
        Ok(Some(Ok(Message::Text(txt)))) => serde_json::from_str::<PoolClientMsg>(&txt).ok(),
        _ => None,
    };

    let Some(PoolClientMsg::Hello {
        protocol,
        address,
        worker,
        agent,
        reported_hps,
    }) = hello
    else {
        let _ = send_json(
            &mut ws,
            &PoolServerMsg::Error {
                code: "invalid_hello".into(),
                message: "first frame must be scruple-pool-v1 `hello`".into(),
            },
        )
        .await;
        return;
    };

    if protocol != PROTOCOL_VERSION {
        let _ = send_json(
            &mut ws,
            &PoolServerMsg::Error {
                code: "unsupported_protocol".into(),
                message: format!("expected `{PROTOCOL_VERSION}`, got `{protocol}`"),
            },
        )
        .await;
        return;
    }

    let canon_addr = match canonicalize_pool_address(&address, coord.config.network) {
        Ok(c) => c,
        Err(e) => {
            let _ = send_json(
                &mut ws,
                &PoolServerMsg::Error {
                    code: "invalid_address".into(),
                    message: format!("invalid reward address for {:?}: {e}", coord.config.network),
                },
            )
            .await;
            return;
        }
    };

    let worker_state = coord.register_worker(
        canon_addr.clone(),
        crate::ledger::sanitize_worker_name(&worker),
        agent,
        reported_hps,
    );
    let worker_id = worker_state.worker_id.clone();

    struct WorkerGuard(Arc<PoolCoordinator>, String);
    impl Drop for WorkerGuard {
        fn drop(&mut self) {
            self.0.unregister_worker(&self.1);
        }
    }
    let _w_guard = WorkerGuard(Arc::clone(&coord), worker_id.clone());

    let welcome = PoolServerMsg::Welcome {
        protocol: PROTOCOL_VERSION.to_string(),
        pool_name: coord.config.pool_name.clone(),
        network: format!("{:?}", coord.params.network).to_lowercase(),
        fee_bps: coord.config.fee_bps,
        maturity: coord.params.coinbase_maturity,
        min_payout_grains: coord.config.min_payout_grains,
        worker_id: worker_id.clone(),
        share_difficulty: worker_state.share_difficulty,
    };
    if !send_json(&mut ws, &welcome).await {
        return;
    }

    if let Some(job) = coord.current_job() {
        let (ns, ne) = worker_state.nonce_range();
        let jmsg = job_to_server_msg(&job, worker_state.share_difficulty, ns, ne, true);
        if !send_json(&mut ws, &jmsg).await {
            return;
        }
    }

    let mut job_rx = coord.job_tx.subscribe();
    let keepalive_period = coord.config.keepalive_interval();
    let mut keepalive = tokio::time::interval_at(
        tokio::time::Instant::now() + keepalive_period,
        keepalive_period,
    );
    let idle_limit = coord.config.worker_idle_timeout();
    let mut last_rx = tokio::time::Instant::now();

    loop {
        tokio::select! {
            _ = keepalive.tick() => {
                if last_rx.elapsed() > idle_limit {
                    break;
                }
                if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                    break;
                }
            }
            ev = job_rx.recv() => {
                match ev {
                    Ok(bw) => {
                        if let Some(job) = coord.current_job() {
                            if let Some(cur_w) = coord.worker_state(&worker_id) {
                                let (ns, ne) = cur_w.nonce_range();
                                let msg = job_to_server_msg(&job, cur_w.share_difficulty, ns, ne, bw.clean_jobs);
                                if !send_json(&mut ws, &msg).await {
                                    break;
                                }
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => break,
                }
            }
            incoming = ws.recv() => {
                match incoming {
                    Some(Ok(Message::Text(txt))) => {
                        last_rx = tokio::time::Instant::now();
                        let Ok(cmsg) = serde_json::from_str::<PoolClientMsg>(&txt) else {
                            continue;
                        };
                        match cmsg {
                            PoolClientMsg::Hello { .. } => {}
                            PoolClientMsg::Ping { ts, reported_hps } => {
                                let adjusted_diff = coord.update_worker_hps(&worker_id, reported_hps);
                                let stats = coord.stats_snapshot();
                                let acct = coord.ledger.get_miner(&canon_addr).ok().flatten().unwrap_or_default();
                                let pong = PoolServerMsg::Pong {
                                    ts: if ts == 0 { now_unix_secs() } else { ts },
                                    pool_hps: Some(stats.pool_hashrate_hps),
                                    workers: Some(stats.active_workers),
                                    pending_grains: Some(acct.pending_grains),
                                };
                                if !send_json(&mut ws, &pong).await {
                                    break;
                                }
                                if let Some(new_diff) = adjusted_diff {
                                    if let (Some(job), Some(cur_w)) = (coord.current_job(), coord.worker_state(&worker_id)) {
                                        let (ns, ne) = cur_w.nonce_range();
                                        let jmsg = job_to_server_msg(&job, new_diff, ns, ne, false);
                                        if !send_json(&mut ws, &jmsg).await {
                                            break;
                                        }
                                    }
                                }
                            }
                            PoolClientMsg::Submit { req_id, job_id, nonce, hash_hex: _, reported_hps } => {
                                let out = coord.handle_submit_share(&worker_id, &job_id, nonce, reported_hps).await;
                                let ack = PoolServerMsg::ShareAck {
                                    req_id,
                                    accepted: out.accepted,
                                    block_found: out.block_found,
                                    share_difficulty: Some(out.share_difficulty),
                                    pending_grains: Some(out.account.pending_grains),
                                    paid_grains: Some(out.account.paid_grains),
                                    accepted_shares: Some(out.account.accepted_shares),
                                    rejected_shares: Some(out.account.rejected_shares),
                                    reason: out.reason,
                                };
                                if !send_json(&mut ws, &ack).await {
                                    break;
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        last_rx = tokio::time::Instant::now();
                        if ws.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {
                        last_rx = tokio::time::Instant::now();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use clap::Parser;
    use std::net::Ipv4Addr;

    use crate::config::PoolConfig;

    #[test]
    fn resolve_client_ip_handles_proxy_headers_spoofing_and_internal_snat() {
        let proxy_peer = IpAddr::V4(Ipv4Addr::new(10, 42, 0, 15));
        let public_peer = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9));

        // 1. Trusted proxy with X-Forwarded-For picks rightmost non-internal public IP.
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.2.3.4, 203.0.113.7, 10.42.0.1"),
        );
        assert_eq!(
            resolve_client_ip(proxy_peer, &hdrs, true),
            ("203.0.113.7".to_string(), true)
        );

        // 2. Spoofed X-Forwarded-For from a public peer is ignored.
        assert_eq!(
            resolve_client_ip(public_peer, &hdrs, true),
            ("198.51.100.9".to_string(), true)
        );

        // 3. K3s ServiceLB SNAT (only internal IP visible): falls back without per-IP lockout.
        let mut internal_only = HeaderMap::new();
        internal_only.insert("x-forwarded-for", HeaderValue::from_static("10.42.1.9"));
        assert_eq!(
            resolve_client_ip(proxy_peer, &internal_only, true),
            ("10.42.0.15".to_string(), false)
        );
    }

    #[test]
    fn connection_slots_allow_snat_above_per_ip_cap_while_enforcing_max_workers() {
        let dir = std::env::temp_dir().join(format!(
            "scruple_http_slots_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut cfg = PoolConfig::try_parse_from(["scruple-pool", "--network", "mainnet"]).unwrap();
        cfg.data_dir = dir.clone();
        cfg.max_conns_per_ip = 2;
        cfg.max_workers = 5;

        let coord = PoolCoordinator::open(cfg).unwrap();

        // Direct external IP is capped at 2.
        assert!(coord.try_acquire_conn_slot("203.0.113.10", true).is_ok());
        assert!(coord.try_acquire_conn_slot("203.0.113.10", true).is_ok());
        assert_eq!(
            coord.try_acquire_conn_slot("203.0.113.10", true),
            Err("too many pool connections from IP")
        );

        // SNAT proxy fallback (`enforce_per_ip = false`) can still add 3 more up to `max_workers = 5`.
        assert!(coord.try_acquire_conn_slot("10.42.0.15", false).is_ok());
        assert!(coord.try_acquire_conn_slot("10.42.0.15", false).is_ok());
        assert!(coord.try_acquire_conn_slot("10.42.0.15", false).is_ok());
        assert_eq!(
            coord.try_acquire_conn_slot("198.51.100.1", true),
            Err("pool at maximum worker capacity")
        );

        coord.release_conn_slot("203.0.113.10", true);
        assert!(coord.try_acquire_conn_slot("203.0.113.10", true).is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn build_masked_ws_text_frame(payload: &[u8]) -> Vec<u8> {
        let mask = [0x12u8, 0x34, 0x56, 0x78];
        let mut frame = Vec::with_capacity(payload.len() + 8);
        frame.push(0x81); // FIN + Text
        if payload.len() < 126 {
            frame.push(0x80 | (payload.len() as u8));
        } else {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        }
        frame.extend_from_slice(&mask);
        for (i, &b) in payload.iter().enumerate() {
            frame.push(b ^ mask[i % 4]);
        }
        frame
    }

    #[tokio::test]
    async fn idle_worker_without_frames_is_disconnected_after_timeout() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = std::env::temp_dir().join(format!(
            "scruple_http_idle_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut cfg = PoolConfig::try_parse_from([
            "scruple-pool",
            "--network",
            "devnet",
            "--worker-idle-secs",
            "1",
        ])
        .unwrap();
        cfg.data_dir = dir.clone();

        let coord = PoolCoordinator::open(cfg).unwrap();
        let router = build_router(Arc::clone(&coord));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });

        let (wallet, _) = scruple::wallet::Wallet::create_new();
        let h = wallet.keys[0].addr_hash().unwrap();
        let miner_addr =
            scruple::crypto::format_address_bech32m(scruple::params::Network::Devnet, 1, &h);

        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!(
            "GET /ws HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();

        let mut hdr_buf = Vec::new();
        let mut byte = [0u8; 1];
        while !hdr_buf.ends_with(b"\r\n\r\n") {
            let n = stream.read(&mut byte).await.unwrap();
            assert!(n > 0, "unexpected EOF waiting for WS upgrade");
            hdr_buf.push(byte[0]);
        }
        let hdr_str = String::from_utf8_lossy(&hdr_buf);
        assert!(hdr_str.contains("101 Switching Protocols"), "got {hdr_str}");

        let hello = serde_json::to_vec(&PoolClientMsg::Hello {
            protocol: PROTOCOL_VERSION.to_string(),
            address: miner_addr,
            worker: "idle-rig".into(),
            agent: "test".into(),
            reported_hps: 100,
        })
        .unwrap();
        stream
            .write_all(&build_masked_ws_text_frame(&hello))
            .await
            .unwrap();

        let registered_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < registered_deadline {
            if coord.stats_snapshot().active_workers == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(coord.stats_snapshot().active_workers, 1);

        // Do not send any frames or Pong responses; keepalive ticks every 500ms and reaps > 1s.
        let reaped_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        while tokio::time::Instant::now() < reaped_deadline {
            if coord.stats_snapshot().active_workers == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(coord.stats_snapshot().active_workers, 0);

        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
