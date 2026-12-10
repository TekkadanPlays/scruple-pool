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

use crate::coordinator::{
    canonicalize_pool_address, now_unix_secs, BlockTemplateJob, PoolCoordinator,
};

const MAX_WS_MSG_BYTES: usize = 16 * 1024;

pub fn client_ip(peer: IpAddr, forwarded_for: Option<&str>) -> IpAddr {
    if !peer.is_loopback() {
        return peer;
    }
    forwarded_for
        .and_then(|v| v.rsplit(',').next())
        .and_then(|v| v.trim().parse::<IpAddr>().ok())
        .unwrap_or(peer)
}

pub fn build_router(coord: Arc<PoolCoordinator>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/ws", get(ws_handler))
        .route("/ws/pool", get(ws_handler))
        .route("/api/v1/stats", get(stats_handler))
        .route("/api/v1/blocks", get(blocks_handler))
        .route("/api/v1/payouts", get(payouts_handler))
        .route("/api/v1/history", get(history_handler))
        .route("/api/v1/miner/{address}", get(miner_handler))
        .route("/api/v1/miner/{address}/history", get(miner_history_handler))
        .with_state(coord)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok\n")
}

async fn stats_handler(State(coord): State<Arc<PoolCoordinator>>) -> impl IntoResponse {
    Json(coord.stats_snapshot())
}

const HISTORY_MAX_RANGE_SECS: u64 = 365 * 24 * 3600;
const HISTORY_DEFAULT_RANGE_SECS: u64 = 24 * 3600;
const HISTORY_DEFAULT_POINTS: usize = 288;
const HISTORY_MAX_POINTS: usize = 2000;

#[derive(serde::Deserialize)]
struct HistoryQuery {
    range: Option<String>,
    points: Option<usize>,
}

pub fn parse_history_range(raw: &str) -> Option<u64> {
    let (num, unit) = raw.split_at(raw.len().checked_sub(1)?);
    let n: u64 = num.parse().ok()?;
    let secs = match unit {
        "h" => n.checked_mul(3600)?,
        "d" => n.checked_mul(86_400)?,
        "w" => n.checked_mul(7 * 86_400)?,
        _ => return None,
    };
    (secs > 0).then_some(secs.min(HISTORY_MAX_RANGE_SECS))
}

async fn history_handler(
    State(coord): State<Arc<PoolCoordinator>>,
    Query(q): Query<HistoryQuery>,
) -> impl IntoResponse {
    let range = q
        .range
        .as_deref()
        .and_then(parse_history_range)
        .unwrap_or(HISTORY_DEFAULT_RANGE_SECS);
    let points = q
        .points
        .unwrap_or(HISTORY_DEFAULT_POINTS)
        .clamp(2, HISTORY_MAX_POINTS);
    Json(coord.history(range, points))
}

async fn blocks_handler(State(coord): State<Arc<PoolCoordinator>>) -> impl IntoResponse {
    Json(coord.recent_blocks(50))
}

async fn payouts_handler(State(coord): State<Arc<PoolCoordinator>>) -> impl IntoResponse {
    Json(coord.recent_payouts(50))
}

async fn miner_history_handler(
    State(coord): State<Arc<PoolCoordinator>>,
    Path(address): Path<String>,
    Query(q): Query<HistoryQuery>,
) -> impl IntoResponse {
    let range = q
        .range
        .as_deref()
        .and_then(parse_history_range)
        .unwrap_or(HISTORY_DEFAULT_RANGE_SECS);
    let points = q
        .points
        .unwrap_or(HISTORY_DEFAULT_POINTS)
        .clamp(2, HISTORY_MAX_POINTS);
    match coord.miner_history(address.trim(), range, points) {
        Some(h) => Json(h).into_response(),
        None => (StatusCode::BAD_REQUEST, "invalid address").into_response(),
    }
}

async fn miner_handler(
    State(coord): State<Arc<PoolCoordinator>>,
    Path(address): Path<String>,
) -> impl IntoResponse {
    Json(coord.lookup_miner(address.trim()))
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    State(coord): State<Arc<PoolCoordinator>>,
) -> impl IntoResponse {
    let forwarded = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok());
    let ip = client_ip(addr.ip(), forwarded).to_string();
    if !coord.try_acquire_ip_slot(&ip) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            "too many pool connections from IP",
        )
            .into_response();
    }
    ws.max_message_size(MAX_WS_MSG_BYTES)
        .max_frame_size(MAX_WS_MSG_BYTES)
        .on_upgrade(move |socket| handle_worker_socket(socket, coord, ip))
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

async fn handle_worker_socket(mut ws: WebSocket, coord: Arc<PoolCoordinator>, ip: String) {
    struct IpGuard(Arc<PoolCoordinator>, String);
    impl Drop for IpGuard {
        fn drop(&mut self) {
            self.0.release_ip_slot(&self.1);
        }
    }
    let _ip_guard = IpGuard(Arc::clone(&coord), ip);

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
        if worker.trim().is_empty() {
            "default".into()
        } else {
            worker.trim().to_owned()
        },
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
    let mut keepalive = tokio::time::interval(coord.config.keepalive_interval());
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
                last_rx = tokio::time::Instant::now();
                match incoming {
                    Some(Ok(Message::Text(txt))) => {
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
                        if ws.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn history_range_parses_units_and_caps() {
        assert_eq!(parse_history_range("24h"), Some(86_400));
        assert_eq!(parse_history_range("7d"), Some(604_800));
        assert_eq!(parse_history_range("2w"), Some(1_209_600));
        assert_eq!(parse_history_range("9999d"), Some(HISTORY_MAX_RANGE_SECS));
        assert_eq!(parse_history_range("0d"), None);
        assert_eq!(parse_history_range("d"), None);
        assert_eq!(parse_history_range(""), None);
        assert_eq!(parse_history_range("5x"), None);
    }

    #[test]
    fn forwarded_for_from_loopback_proxy_is_used() {
        assert_eq!(client_ip(ip("127.0.0.1"), Some("203.0.113.9")), ip("203.0.113.9"));
        assert_eq!(client_ip(ip("::1"), Some("2001:db8::7")), ip("2001:db8::7"));
    }

    #[test]
    fn client_supplied_forwarded_entries_cannot_spoof_the_address() {
        assert_eq!(
            client_ip(ip("127.0.0.1"), Some("1.2.3.4, 5.6.7.8, 203.0.113.9")),
            ip("203.0.113.9")
        );
    }

    #[test]
    fn forwarded_for_is_ignored_when_peer_is_not_loopback() {
        assert_eq!(client_ip(ip("198.51.100.4"), Some("203.0.113.9")), ip("198.51.100.4"));
    }

    #[test]
    fn missing_or_garbage_header_falls_back_to_the_peer() {
        assert_eq!(client_ip(ip("127.0.0.1"), None), ip("127.0.0.1"));
        assert_eq!(client_ip(ip("127.0.0.1"), Some("not-an-ip")), ip("127.0.0.1"));
        assert_eq!(client_ip(ip("127.0.0.1"), Some("")), ip("127.0.0.1"));
    }
}
