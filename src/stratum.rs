use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use scruple::codec::Decoder;
use scruple::crypto::{parse_address, parse_address_with_network, Hash32};
use scruple::params::Network;
use scruple::pool::{
    is_unencrypted_remote_pool_url, validate_pool_url, PoolClientMsg, PoolServerMsg,
    PROTOCOL_VERSION,
};
use scruple::pow::{bits_to_target, difficulty_to_target, effective_share_target, U256};
use scruple::types::BlockHeader;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::coordinator::{canonicalize_pool_address, PoolCoordinator};
use crate::ledger::sanitize_worker_name;

pub const STRATUM_ALGO: &str = "rx/scruple";
pub const MAX_STRATUM_LINE_BYTES: usize = 16 * 1024;
pub const MAX_UPSTREAM_WS_BYTES: usize = 64 * 1024;
pub const MAX_PENDING_SUBMITS: usize = 256;
pub const SAVED_JOBS_CAP: usize = 32;

const MAX_RPC_ID_LEN: usize = 64;
const LOGIN_TIMEOUT: Duration = Duration::from_secs(15);
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const TCP_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const BRIDGE_PING_INTERVAL: Duration = Duration::from_secs(20);
const HASHRATE_WINDOW_SECS: f64 = 300.0;

#[derive(Debug, Clone)]
pub struct BridgeConfig {
    pub listen_addr: SocketAddr,
    pub pool_url: String,
    pub default_address: Option<String>,
    pub max_clients: usize,
    pub max_conns_per_ip: usize,
    pub allow_insecure_ws: bool,
}

#[derive(Debug, Deserialize)]
struct RpcRequest {
    #[serde(default)]
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct LoginParams {
    login: String,
    pass: Option<String>,
    rigid: Option<String>,
    agent: Option<String>,
    algo: Option<Vec<String>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct SubmitParams {
    job_id: String,
    nonce: String,
    #[allow(dead_code)]
    result: String,
}

#[derive(Debug, Clone, Serialize)]
struct StratumJobPayload {
    blob: String,
    job_id: String,
    target: String,
    algo: &'static str,
    height: u64,
    seed_hash: String,
}

#[derive(Debug, Clone)]
struct SavedStratumJob {
    stratum_job_id: String,
    pool_job_id: String,
    nonce_base: u64,
    share_difficulty: u64,
}

struct StratumJobTracker {
    seq: u64,
    jobs: VecDeque<SavedStratumJob>,
}

struct StratumIssueInput<'a> {
    pool_job_id: &'a str,
    header_bytes: &'a [u8; BlockHeader::BYTE_LEN],
    seed_hex: &'a str,
    height: u64,
    share_target: &'a U256,
    share_difficulty: u64,
    nonce_start: u64,
    nonce_end: u64,
    extra_nonce_seq: u8,
}

impl StratumJobTracker {
    fn new() -> Self {
        Self {
            seq: 0,
            jobs: VecDeque::with_capacity(SAVED_JOBS_CAP),
        }
    }

    fn issue(&mut self, input: StratumIssueInput<'_>) -> StratumJobPayload {
        self.seq = self.seq.saturating_add(1);
        let stratum_job_id = format!("s-{}", self.seq);
        let (blob, nonce_base) = build_stratum_blob_and_nonce_base(
            input.header_bytes,
            input.nonce_start,
            input.nonce_end,
            input.extra_nonce_seq,
        );
        if self.jobs.len() >= SAVED_JOBS_CAP {
            self.jobs.pop_front();
        }
        self.jobs.push_back(SavedStratumJob {
            stratum_job_id: stratum_job_id.clone(),
            pool_job_id: input.pool_job_id.to_owned(),
            nonce_base,
            share_difficulty: input.share_difficulty,
        });
        StratumJobPayload {
            blob: hex::encode(blob),
            job_id: stratum_job_id,
            target: share_target_to_stratum_hex(input.share_target),
            algo: STRATUM_ALGO,
            height: input.height,
            seed_hash: input.seed_hex.to_owned(),
        }
    }

    fn lookup(&self, stratum_job_id: &str) -> Option<&SavedStratumJob> {
        self.jobs
            .iter()
            .rev()
            .find(|j| j.stratum_job_id == stratum_job_id)
    }
}

struct SlidingHashrateEstimator {
    connected_at: Instant,
    samples: VecDeque<(Instant, u64)>,
}

impl SlidingHashrateEstimator {
    fn new() -> Self {
        Self {
            connected_at: Instant::now(),
            samples: VecDeque::new(),
        }
    }

    fn record_share(&mut self, difficulty: u64) {
        let now = Instant::now();
        self.samples.push_back((now, difficulty.max(1)));
        self.prune(now);
    }

    fn prune(&mut self, now: Instant) {
        while let Some((ts, _)) = self.samples.front() {
            if now.duration_since(*ts).as_secs_f64() > HASHRATE_WINDOW_SECS {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }

    fn estimated_hps(&mut self) -> u64 {
        let now = Instant::now();
        self.prune(now);
        let total_diff: u128 = self.samples.iter().map(|(_, d)| u128::from(*d)).sum();
        if total_diff == 0 {
            return 0;
        }
        let elapsed = now
            .duration_since(self.connected_at)
            .as_secs_f64()
            .clamp(1.0, HASHRATE_WINDOW_SECS);
        ((total_diff as f64) / elapsed).round().min(u64::MAX as f64) as u64
    }
}

pub fn check_client_algos(algos: Option<&[String]>) -> Result<(), String> {
    if let Some(list) = algos {
        if !list.is_empty()
            && !list
                .iter()
                .any(|a| a.trim().eq_ignore_ascii_case(STRATUM_ALGO))
        {
            return Err(
                "Unsupported miner: stock rx/0 XMRig mutates header byte 39 (merkle_root) and checks little-endian trailing hash bytes. Use xmrig-scruple (--algo=rx/scruple or --coin=scruple).".into(),
            );
        }
    }
    Ok(())
}

pub fn parse_stratum_login(
    login: &str,
    pass: Option<&str>,
    rigid: Option<&str>,
    default_address: Option<&str>,
) -> Result<(String, String), String> {
    let trimmed = login.trim();
    // Split on the first `.`, `+`, or `/`. Never split on `:` because legacy Scruple
    // addresses take the form `xsl1:<64-hex>`.
    let (raw_addr, login_worker) = match trimmed.find(['.', '+', '/']) {
        Some(idx) => (&trimmed[..idx], trimmed[idx + 1..].trim()),
        None => (trimmed, ""),
    };

    let default_clean = default_address.map(str::trim).filter(|s| !s.is_empty());
    let (addr, inferred_worker) = if let Some(def) = default_clean {
        let raw_is_placeholder = raw_addr.is_empty() || raw_addr.eq_ignore_ascii_case("x");
        if (raw_is_placeholder || parse_address(raw_addr).is_err()) && parse_address(def).is_ok() {
            let w = if !login_worker.is_empty() {
                login_worker
            } else if !raw_is_placeholder {
                raw_addr
            } else {
                ""
            };
            (def.to_owned(), w)
        } else {
            (raw_addr.to_owned(), login_worker)
        }
    } else {
        (raw_addr.to_owned(), login_worker)
    };

    if addr.is_empty() || addr.eq_ignore_ascii_case("x") {
        return Err("missing Scruple payout address in Stratum login".into());
    }

    let raw_worker = if !inferred_worker.is_empty() {
        inferred_worker
    } else if let Some(r) = rigid.map(str::trim).filter(|s| !s.is_empty()) {
        r
    } else {
        pass.map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("x"))
            .unwrap_or("stratum")
    };

    Ok((addr, sanitize_worker_name(raw_worker)))
}

pub fn share_target_to_stratum_hex(share_target: &U256) -> String {
    let be = share_target.to_be_bytes();
    let top64 = u64::from_be_bytes(be[0..8].try_into().expect("8-byte prefix"));
    hex::encode(top64.to_le_bytes())
}

pub fn build_stratum_blob_and_nonce_base(
    header_bytes: &[u8; BlockHeader::BYTE_LEN],
    nonce_start: u64,
    nonce_end: u64,
    extra_nonce_seq: u8,
) -> ([u8; BlockHeader::BYTE_LEN], u64) {
    let nonce_base = if (nonce_start & 0xFFFF_FFFF) == 0
        && nonce_end.saturating_sub(nonce_start) >= 0xFFFF_FFFF
    {
        let sub_slots = (((nonce_end - nonce_start) >> 32) + 1).min(256);
        let extra = (u64::from(extra_nonce_seq) % sub_slots) << 32;
        nonce_start | extra
    } else {
        nonce_start
    };
    let mut blob = *header_bytes;
    blob[BlockHeader::NONCE_OFFSET..BlockHeader::BYTE_LEN]
        .copy_from_slice(&nonce_base.to_le_bytes());
    (blob, nonce_base)
}

pub fn reconstruct_full_nonce(nonce_base: u64, nonce4_hex: &str) -> Result<u64, String> {
    let trimmed = nonce4_hex.trim();
    if trimmed.len() != 8 {
        return Err(format!(
            "expected 8-character hex nonce, got {} characters",
            trimmed.len()
        ));
    }
    let raw = hex::decode(trimmed).map_err(|e| format!("invalid hex nonce: {e}"))?;
    let mut bytes = nonce_base.to_le_bytes();
    bytes[0..4].copy_from_slice(&raw);
    Ok(u64::from_le_bytes(bytes))
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn sanitize_untrusted_text(raw: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let filtered: String = raw
        .chars()
        .filter(|c| {
            !c.is_control() && !matches!(*c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
        })
        .collect();
    let trimmed = filtered.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_owned()
    } else if max_chars == 1 {
        trimmed.chars().take(1).collect()
    } else {
        let mut out: String = trimmed.chars().take(max_chars - 1).collect();
        out.push('…');
        out
    }
}

pub fn validate_bridge_pool_url(raw: &str, allow_insecure_ws: bool) -> Result<String, String> {
    let url = validate_pool_url(raw)?;
    if is_unencrypted_remote_pool_url(&url) && !allow_insecure_ws {
        return Err(format!(
            "refusing unencrypted ws:// connection to remote pool {url:?} (use wss:// or pass --allow-insecure-ws)"
        ));
    }
    Ok(url)
}

fn parse_network_name(raw: &str) -> Option<Network> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "mainnet" => Some(Network::Mainnet),
        "testnet" => Some(Network::Testnet),
        "devnet" => Some(Network::Devnet),
        _ => None,
    }
}

fn validate_rpc_id(id: &Value) -> Result<(), &'static str> {
    match id {
        Value::Null | Value::Number(_) => Ok(()),
        Value::String(s) if s.len() <= MAX_RPC_ID_LEN => Ok(()),
        _ => Err("JSON-RPC id must be null, number, or string <= 64 bytes"),
    }
}

fn validate_submit_result_hex(raw: &str) -> Result<(), &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.len() != 64 || hex::decode(trimmed).is_err() {
        return Err("submit `result` must be 64-char hex");
    }
    Ok(())
}

fn sanitize_agent_str(raw: Option<&str>, fallback: &str) -> String {
    let cleaned = sanitize_untrusted_text(raw.unwrap_or(fallback), 48);
    if cleaned.is_empty() {
        fallback.to_owned()
    } else {
        cleaned
    }
}

async fn read_stratum_line<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    max_bytes: usize,
) -> Result<Option<String>, String> {
    let mut buf = Vec::with_capacity(256);
    loop {
        let avail = reader
            .fill_buf()
            .await
            .map_err(|e| format!("tcp read error: {e}"))?;
        if avail.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            let s = String::from_utf8(buf).map_err(|e| format!("invalid utf8 line: {e}"))?;
            return Ok(Some(s));
        }
        if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(pos) > max_bytes {
                return Err(format!("stratum line exceeds {max_bytes} bytes"));
            }
            buf.extend_from_slice(&avail[..pos]);
            reader.consume(pos + 1);
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            let s = String::from_utf8(buf).map_err(|e| format!("invalid utf8 line: {e}"))?;
            return Ok(Some(s));
        }
        let n = avail.len();
        if buf.len().saturating_add(n) > max_bytes {
            return Err(format!("stratum line exceeds {max_bytes} bytes"));
        }
        buf.extend_from_slice(avail);
        reader.consume(n);
    }
}

async fn write_json_line<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    val: &Value,
) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(val)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await
}

async fn send_rpc_result<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    id: Value,
    result: Value,
) -> std::io::Result<()> {
    write_json_line(
        writer,
        &json!({
            "id": id,
            "jsonrpc": "2.0",
            "result": result,
            "error": Value::Null,
        }),
    )
    .await
}

async fn send_rpc_error<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    id: Value,
    code: i64,
    message: &str,
) -> std::io::Result<()> {
    write_json_line(
        writer,
        &json!({
            "id": id,
            "jsonrpc": "2.0",
            "result": Value::Null,
            "error": {
                "code": code,
                "message": message,
            },
        }),
    )
    .await
}

async fn send_job_notification<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    job: &StratumJobPayload,
) -> std::io::Result<()> {
    write_json_line(
        writer,
        &json!({
            "jsonrpc": "2.0",
            "method": "job",
            "params": job,
        }),
    )
    .await
}

struct StratumHandshake {
    rpc_id: Value,
    address: String,
    worker: String,
    agent: String,
}

async fn read_stratum_login<R: tokio::io::AsyncRead + Unpin, W: tokio::io::AsyncWrite + Unpin>(
    reader: &mut BufReader<R>,
    writer: &mut W,
    default_address: Option<&str>,
) -> Result<StratumHandshake, String> {
    let line = tokio::time::timeout(
        LOGIN_TIMEOUT,
        read_stratum_line(reader, MAX_STRATUM_LINE_BYTES),
    )
    .await
    .map_err(|_| "login timed out".to_string())??
    .ok_or_else(|| "client closed connection before login".to_string())?;

    let req: RpcRequest =
        serde_json::from_str(line.trim()).map_err(|e| format!("invalid JSON-RPC login: {e}"))?;
    if req.method != "login" {
        let _ = send_rpc_error(writer, req.id, -32600, "first request must be `login`").await;
        return Err("first request was not `login`".into());
    }

    let params: LoginParams =
        serde_json::from_value(req.params).map_err(|e| format!("invalid login params: {e}"))?;

    if let Err(msg) = check_client_algos(params.algo.as_deref()) {
        let _ = send_rpc_error(writer, req.id, -1, &msg).await;
        return Err(msg);
    }

    let (address, worker) = match parse_stratum_login(
        &params.login,
        params.pass.as_deref(),
        params.rigid.as_deref(),
        default_address,
    ) {
        Ok(pair) => pair,
        Err(msg) => {
            let _ = send_rpc_error(writer, req.id, -1, &msg).await;
            return Err(msg);
        }
    };

    let agent = sanitize_agent_str(params.agent.as_deref(), "xmrig-scruple");
    Ok(StratumHandshake {
        rpc_id: req.id,
        address,
        worker,
        agent,
    })
}

pub async fn serve_stratum(
    listener: TcpListener,
    coord: Arc<PoolCoordinator>,
) -> std::io::Result<()> {
    loop {
        let (stream, peer) = listener.accept().await?;
        let coord_c = Arc::clone(&coord);
        tokio::spawn(async move {
            handle_native_stratum_client(stream, peer, coord_c).await;
        });
    }
}

async fn handle_native_stratum_client(
    stream: TcpStream,
    peer: SocketAddr,
    coord: Arc<PoolCoordinator>,
) {
    let ip = peer.ip().to_string();
    if let Err(reason) = coord.try_acquire_conn_slot(&ip, true) {
        let (_, mut w) = stream.into_split();
        let _ = send_rpc_error(&mut w, Value::Null, -1, reason).await;
        return;
    }
    struct SlotGuard(Arc<PoolCoordinator>, String);
    impl Drop for SlotGuard {
        fn drop(&mut self) {
            self.0.release_conn_slot(&self.1, true);
        }
    }
    let _slot_guard = SlotGuard(Arc::clone(&coord), ip);

    let (read_half, mut writer) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let Ok(handshake) = read_stratum_login(&mut reader, &mut writer, None).await else {
        return;
    };

    let canon_addr = match canonicalize_pool_address(&handshake.address, coord.config.network) {
        Ok(c) => c,
        Err(e) => {
            let msg = format!("invalid reward address for {:?}: {e}", coord.config.network);
            let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &msg).await;
            return;
        }
    };

    // Wait briefly if node template is still initializing.
    let mut initial_job = coord.current_job();
    if initial_job.is_none() {
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            initial_job = coord.current_job();
            if initial_job.is_some() {
                break;
            }
        }
    }
    let Some(first_job) = initial_job else {
        let _ = send_rpc_error(
            &mut writer,
            handshake.rpc_id,
            -1,
            "pool waiting for initial block template",
        )
        .await;
        return;
    };

    let worker_state = coord.register_worker(canon_addr, handshake.worker, handshake.agent, 0);
    let worker_id = worker_state.worker_id.clone();
    struct WorkerGuard(Arc<PoolCoordinator>, String);
    impl Drop for WorkerGuard {
        fn drop(&mut self) {
            self.0.unregister_worker(&self.1);
        }
    }
    let _worker_guard = WorkerGuard(Arc::clone(&coord), worker_id.clone());

    let mut tracker = StratumJobTracker::new();
    let mut estimator = SlidingHashrateEstimator::new();
    let mut current_diff = worker_state.share_difficulty.max(1);
    let mut extra_nonce_seq: u8 = 0;

    let (ns, ne) = worker_state.nonce_range();
    let first_target = effective_share_target(current_diff, first_job.block.header.target_bits)
        .unwrap_or_else(|_| difficulty_to_target(current_diff));
    let first_payload = tracker.issue(StratumIssueInput {
        pool_job_id: &first_job.job_id,
        header_bytes: &first_job.block.header.to_bytes(),
        seed_hex: &hex::encode(first_job.seed),
        height: first_job.height,
        share_target: &first_target,
        share_difficulty: current_diff,
        nonce_start: ns,
        nonce_end: ne,
        extra_nonce_seq,
    });

    if send_rpc_result(
        &mut writer,
        handshake.rpc_id,
        json!({
            "id": worker_id,
            "job": first_payload,
            "extensions": ["algo", "keepalive"],
            "status": "OK",
        }),
    )
    .await
    .is_err()
    {
        return;
    }

    let mut job_rx = coord.job_tx.subscribe();
    let mut idle_tick = tokio::time::interval(Duration::from_secs(30));
    let mut last_rx = Instant::now();

    loop {
        tokio::select! {
            _ = idle_tick.tick() => {
                if last_rx.elapsed() > TCP_IDLE_TIMEOUT {
                    break;
                }
            }
            ev = job_rx.recv() => {
                match ev {
                    Ok(_) => {
                        if let (Some(job), Some(cur_w)) = (coord.current_job(), coord.worker_state(&worker_id)) {
                            current_diff = cur_w.share_difficulty.max(1);
                            extra_nonce_seq = 0;
                            let (ns, ne) = cur_w.nonce_range();
                            let target = effective_share_target(current_diff, job.block.header.target_bits)
                                .unwrap_or_else(|_| difficulty_to_target(current_diff));
                            let payload = tracker.issue(StratumIssueInput {
                                pool_job_id: &job.job_id,
                                header_bytes: &job.block.header.to_bytes(),
                                seed_hex: &hex::encode(job.seed),
                                height: job.height,
                                share_target: &target,
                                share_difficulty: current_diff,
                                nonce_start: ns,
                                nonce_end: ne,
                                extra_nonce_seq,
                            });
                            if send_job_notification(&mut writer, &payload).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => break,
                }
            }
            line_res = read_stratum_line(&mut reader, MAX_STRATUM_LINE_BYTES) => {
                let Ok(Some(line)) = line_res else {
                    break;
                };
                if line.trim().is_empty() {
                    continue;
                }
                last_rx = Instant::now();
                let Ok(req) = serde_json::from_str::<RpcRequest>(&line) else {
                    let _ = send_rpc_error(&mut writer, Value::Null, -32700, "Parse error").await;
                    continue;
                };
                if let Err(msg) = validate_rpc_id(&req.id) {
                    let _ = send_rpc_error(&mut writer, Value::Null, -32600, msg).await;
                    continue;
                }
                match req.method.as_str() {
                    "submit" => {
                        let Ok(params) = serde_json::from_value::<SubmitParams>(req.params) else {
                            if send_rpc_error(&mut writer, req.id, -32602, "Invalid params").await.is_err() {
                                break;
                            }
                            continue;
                        };
                        if let Err(msg) = validate_submit_result_hex(&params.result) {
                            if send_rpc_error(&mut writer, req.id, -32602, msg).await.is_err() {
                                break;
                            }
                            continue;
                        }
                        let Some(saved) = tracker.lookup(&params.job_id).cloned() else {
                            if send_rpc_error(&mut writer, req.id, -1, "stale or unknown job_id").await.is_err() {
                                break;
                            }
                            continue;
                        };
                        let full_nonce = match reconstruct_full_nonce(saved.nonce_base, &params.nonce) {
                            Ok(n) => n,
                            Err(msg) => {
                                if send_rpc_error(&mut writer, req.id, -1, &msg).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                        };
                        let out = coord
                            .handle_submit_share(
                                &worker_id,
                                &saved.pool_job_id,
                                full_nonce,
                                estimator.estimated_hps(),
                            )
                            .await;
                        if out.accepted {
                            estimator.record_share(out.share_difficulty);
                            let _ = coord.update_worker_hps(&worker_id, estimator.estimated_hps());
                            if send_rpc_result(&mut writer, req.id, json!({ "status": "OK" })).await.is_err() {
                                break;
                            }
                        } else {
                            let reason = out.reason.unwrap_or_else(|| "share rejected".into());
                            if send_rpc_error(&mut writer, req.id, -1, &reason).await.is_err() {
                                break;
                            }
                        }
                        if out.share_difficulty != current_diff {
                            current_diff = out.share_difficulty.max(1);
                            extra_nonce_seq = extra_nonce_seq.wrapping_add(1);
                            if let (Some(job), Some(cur_w)) = (coord.current_job(), coord.worker_state(&worker_id)) {
                                let (ns, ne) = cur_w.nonce_range();
                                let target = effective_share_target(current_diff, job.block.header.target_bits)
                                    .unwrap_or_else(|_| difficulty_to_target(current_diff));
                                let payload = tracker.issue(StratumIssueInput {
                                    pool_job_id: &job.job_id,
                                    header_bytes: &job.block.header.to_bytes(),
                                    seed_hex: &hex::encode(job.seed),
                                    height: job.height,
                                    share_target: &target,
                                    share_difficulty: current_diff,
                                    nonce_start: ns,
                                    nonce_end: ne,
                                    extra_nonce_seq,
                                });
                                if send_job_notification(&mut writer, &payload).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    "keepalived" => {
                        if send_rpc_result(&mut writer, req.id, json!({ "status": "KEEPALIVED" })).await.is_err() {
                            break;
                        }
                    }
                    "login" => {
                        let _ = send_rpc_error(&mut writer, req.id, -1, "already logged in").await;
                    }
                    _ => {
                        if send_rpc_error(&mut writer, req.id, -32601, "Method not found").await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
struct UpstreamJobCache {
    pool_job_id: String,
    height: u64,
    header_bytes: [u8; BlockHeader::BYTE_LEN],
    target_bits: u32,
    seed_hex: String,
    share_target_fallback: U256,
    share_difficulty: u64,
    nonce_start: u64,
    nonce_end: u64,
}

impl UpstreamJobCache {
    fn from_ws_msg(msg: &PoolServerMsg) -> Result<Option<Self>, String> {
        let PoolServerMsg::Job {
            job_id,
            height,
            header_hex,
            seed_hash,
            network_target_bits,
            share_target_hex,
            share_difficulty,
            nonce_start,
            nonce_end,
            ..
        } = msg
        else {
            return Ok(None);
        };
        if job_id.is_empty()
            || job_id.len() > 128
            || !job_id.bytes().all(|b| (0x21..=0x7e).contains(&b))
        {
            return Err("upstream invalid job_id".into());
        }
        if *nonce_start > *nonce_end {
            return Err(format!(
                "upstream invalid nonce range {nonce_start}..={nonce_end}"
            ));
        }
        if *share_difficulty == 0 {
            return Err("upstream share_difficulty must be >= 1".into());
        }
        let hdr_raw = hex::decode(header_hex.trim())
            .map_err(|e| format!("upstream invalid header_hex: {e}"))?;
        let header_bytes: [u8; BlockHeader::BYTE_LEN] = hdr_raw
            .try_into()
            .map_err(|_| "upstream header_hex must be 85 bytes".to_string())?;
        let mut hdr_dec = Decoder::new(&header_bytes);
        let header = BlockHeader::decode(&mut hdr_dec)
            .map_err(|e| format!("upstream invalid header bytes: {e}"))?;
        if let Some(bits) = *network_target_bits {
            if bits != header.target_bits {
                return Err(format!(
                    "upstream network_target_bits 0x{bits:08x} mismatches header target_bits 0x{:08x}",
                    header.target_bits
                ));
            }
        }
        let net_target = bits_to_target(header.target_bits)
            .map_err(|e| format!("upstream invalid header target_bits: {e}"))?;
        let seed_raw = hex::decode(seed_hash.trim())
            .map_err(|e| format!("upstream invalid seed_hash: {e}"))?;
        let seed_arr: Hash32 = seed_raw
            .try_into()
            .map_err(|_| "upstream seed_hash must be 32 bytes".to_string())?;
        let seed_hex = hex::encode(seed_arr);

        let eff_diff = *share_difficulty;
        let normative = effective_share_target(eff_diff, header.target_bits)
            .unwrap_or_else(|_| difficulty_to_target(eff_diff));
        if !share_target_hex.trim().is_empty() {
            let t_raw = hex::decode(share_target_hex.trim())
                .map_err(|e| format!("upstream invalid share_target_hex: {e}"))?;
            let arr: Hash32 = t_raw
                .try_into()
                .map_err(|_| "upstream share_target_hex must be 32 bytes".to_string())?;
            let declared = U256::from_be_bytes(&arr).max(net_target);
            if declared != normative {
                return Err("upstream share_target_hex mismatches effective_share_target".into());
            }
        }
        Ok(Some(Self {
            pool_job_id: job_id.clone(),
            height: *height,
            header_bytes,
            target_bits: header.target_bits,
            seed_hex,
            share_target_fallback: normative,
            share_difficulty: eff_diff,
            nonce_start: *nonce_start,
            nonce_end: *nonce_end,
        }))
    }

    fn effective_target(&self, diff: u64) -> U256 {
        effective_share_target(diff.max(1), self.target_bits).unwrap_or(self.share_target_fallback)
    }

    fn issue_payload(
        &self,
        tracker: &mut StratumJobTracker,
        diff: u64,
        extra_nonce_seq: u8,
    ) -> StratumJobPayload {
        let eff = self.effective_target(diff);
        tracker.issue(StratumIssueInput {
            pool_job_id: &self.pool_job_id,
            header_bytes: &self.header_bytes,
            seed_hex: &self.seed_hex,
            height: self.height,
            share_target: &eff,
            share_difficulty: diff,
            nonce_start: self.nonce_start,
            nonce_end: self.nonce_end,
            extra_nonce_seq,
        })
    }
}

struct BridgeIpLimiter {
    counts: Mutex<HashMap<IpAddr, usize>>,
    max_per_ip: usize,
}

impl BridgeIpLimiter {
    fn new(max_per_ip: usize) -> Self {
        Self {
            counts: Mutex::new(HashMap::new()),
            max_per_ip: max_per_ip.max(1),
        }
    }

    fn try_acquire(&self, ip: IpAddr) -> bool {
        let mut guard = self.counts.lock().unwrap();
        let cur = guard.get(&ip).copied().unwrap_or(0);
        if cur >= self.max_per_ip {
            return false;
        }
        guard.insert(ip, cur + 1);
        true
    }

    fn release(&self, ip: IpAddr) {
        let mut guard = self.counts.lock().unwrap();
        if let Some(c) = guard.get_mut(&ip) {
            if *c <= 1 {
                guard.remove(&ip);
            } else {
                *c -= 1;
            }
        }
    }
}

pub async fn run_stratum_bridge(listener: TcpListener, cfg: BridgeConfig) -> std::io::Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let pool_url = validate_bridge_pool_url(&cfg.pool_url, cfg.allow_insecure_ws)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    if is_unencrypted_remote_pool_url(&pool_url) {
        eprintln!(
            "[scruple-stratum-bridge] WARN: connecting to remote pool over unencrypted ws:// ({pool_url}); a network attacker could swap templates or hijack payouts — prefer wss://"
        );
    }
    let cfg = Arc::new(BridgeConfig { pool_url, ..cfg });
    let sem = Arc::new(Semaphore::new(cfg.max_clients.max(1)));
    let ip_limiter = Arc::new(BridgeIpLimiter::new(cfg.max_conns_per_ip));

    loop {
        let (stream, peer) = listener.accept().await?;
        let peer_ip = peer.ip();
        if !ip_limiter.try_acquire(peer_ip) {
            let (_, mut w) = stream.into_split();
            let _ = send_rpc_error(
                &mut w,
                Value::Null,
                -1,
                "too many bridge connections from IP",
            )
            .await;
            continue;
        }
        let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
            ip_limiter.release(peer_ip);
            let (_, mut w) = stream.into_split();
            let _ =
                send_rpc_error(&mut w, Value::Null, -1, "bridge at maximum client capacity").await;
            continue;
        };
        let cfg_c = Arc::clone(&cfg);
        let lim_c = Arc::clone(&ip_limiter);
        tokio::spawn(async move {
            struct IpGuard(Arc<BridgeIpLimiter>, IpAddr);
            impl Drop for IpGuard {
                fn drop(&mut self) {
                    self.0.release(self.1);
                }
            }
            let _ip_guard = IpGuard(lim_c, peer_ip);
            let _permit = permit;
            handle_bridge_client(stream, cfg_c).await;
        });
    }
}

async fn send_ws_json<S>(ws_sink: &mut S, msg: &PoolClientMsg) -> Result<(), ()>
where
    S: SinkExt<WsMessage> + Unpin,
{
    let txt = serde_json::to_string(msg).map_err(|_| ())?;
    ws_sink
        .send(WsMessage::Text(txt.into()))
        .await
        .map_err(|_| ())
}

async fn handle_bridge_client(stream: TcpStream, cfg: Arc<BridgeConfig>) {
    let (read_half, mut writer) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let Ok(handshake) =
        read_stratum_login(&mut reader, &mut writer, cfg.default_address.as_deref()).await
    else {
        return;
    };

    let (expected_net, _, _) = match parse_address_with_network(&handshake.address) {
        Ok(parsed) => parsed,
        Err(e) => {
            let msg = format!("invalid Scruple payout address: {e}");
            let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &msg).await;
            return;
        }
    };

    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_UPSTREAM_WS_BYTES))
        .max_frame_size(Some(MAX_UPSTREAM_WS_BYTES));
    let ws_conn = tokio::time::timeout(
        UPSTREAM_CONNECT_TIMEOUT,
        tokio_tungstenite::connect_async_with_config(&cfg.pool_url, Some(ws_cfg), true),
    )
    .await;
    let ws_stream = match ws_conn {
        Ok(Ok((ws, _))) => ws,
        Ok(Err(e)) => {
            let msg = format!("upstream pool connect failed: {e}");
            let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &msg).await;
            return;
        }
        Err(_) => {
            let _ = send_rpc_error(
                &mut writer,
                handshake.rpc_id,
                -1,
                "upstream pool connect timed out",
            )
            .await;
            return;
        }
    };

    let (mut ws_sink, mut ws_rx) = ws_stream.split();
    let hello = PoolClientMsg::Hello {
        protocol: PROTOCOL_VERSION.to_owned(),
        address: handshake.address,
        worker: handshake.worker,
        agent: handshake.agent,
        reported_hps: 0,
    };
    if send_ws_json(&mut ws_sink, &hello).await.is_err() {
        let _ = send_rpc_error(
            &mut writer,
            handshake.rpc_id,
            -1,
            "upstream hello send failed",
        )
        .await;
        return;
    }

    // Wait up to 10s for Welcome + initial Job from upstream pool.
    let mut session_id = String::from("bridge");
    let mut cached_job: Option<UpstreamJobCache> = None;
    let wait_deadline = tokio::time::Instant::now() + UPSTREAM_CONNECT_TIMEOUT;
    while cached_job.is_none() {
        let now = tokio::time::Instant::now();
        if now >= wait_deadline {
            let _ = send_rpc_error(
                &mut writer,
                handshake.rpc_id,
                -1,
                "upstream pool timed out sending initial job",
            )
            .await;
            return;
        }
        let Ok(next_msg) = tokio::time::timeout(wait_deadline - now, ws_rx.next()).await else {
            let _ = send_rpc_error(
                &mut writer,
                handshake.rpc_id,
                -1,
                "upstream pool timed out sending initial job",
            )
            .await;
            return;
        };
        let Some(Ok(frame)) = next_msg else {
            let _ = send_rpc_error(
                &mut writer,
                handshake.rpc_id,
                -1,
                "upstream pool disconnected",
            )
            .await;
            return;
        };
        match frame {
            WsMessage::Text(txt) => {
                let Ok(smsg) = serde_json::from_str::<PoolServerMsg>(&txt) else {
                    continue;
                };
                match smsg {
                    PoolServerMsg::Welcome {
                        protocol,
                        network,
                        worker_id,
                        ..
                    } => {
                        if protocol != PROTOCOL_VERSION {
                            let msg = format!(
                                "upstream unsupported protocol: {}",
                                sanitize_untrusted_text(&protocol, 32)
                            );
                            let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &msg).await;
                            return;
                        }
                        if !network.trim().is_empty() {
                            match parse_network_name(&network) {
                                Some(pool_net) => {
                                    if let Some(exp) = expected_net {
                                        if pool_net != exp {
                                            let msg = format!(
                                                "network mismatch: pool is on {:?}, payout address is for {:?}",
                                                pool_net, exp
                                            );
                                            let _ = send_rpc_error(
                                                &mut writer,
                                                handshake.rpc_id,
                                                -1,
                                                &msg,
                                            )
                                            .await;
                                            return;
                                        }
                                    }
                                }
                                None => {
                                    let msg = format!(
                                        "upstream reported unrecognized network `{}`",
                                        sanitize_untrusted_text(&network, 24)
                                    );
                                    let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &msg)
                                        .await;
                                    return;
                                }
                            }
                        }
                        let wid = sanitize_untrusted_text(&worker_id, 48);
                        if !wid.is_empty() {
                            session_id = wid;
                        }
                    }
                    msg @ PoolServerMsg::Job { .. } => match UpstreamJobCache::from_ws_msg(&msg) {
                        Ok(Some(j)) => cached_job = Some(j),
                        Ok(None) => {}
                        Err(e) => {
                            let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &e).await;
                            return;
                        }
                    },
                    PoolServerMsg::Error { message, .. } => {
                        let clean = sanitize_untrusted_text(&message, 160);
                        let _ = send_rpc_error(&mut writer, handshake.rpc_id, -1, &clean).await;
                        return;
                    }
                    _ => {}
                }
            }
            WsMessage::Ping(p) => {
                if ws_sink.send(WsMessage::Pong(p)).await.is_err() {
                    return;
                }
            }
            WsMessage::Close(_) => {
                let _ =
                    send_rpc_error(&mut writer, handshake.rpc_id, -1, "upstream pool closed").await;
                return;
            }
            _ => {}
        }
    }

    let first_job = cached_job.clone().expect("loop exited with Some");
    let mut tracker = StratumJobTracker::new();
    let mut estimator = SlidingHashrateEstimator::new();
    let mut current_diff = first_job.share_difficulty;
    let mut extra_nonce_seq: u8 = 0;

    let first_payload = first_job.issue_payload(&mut tracker, current_diff, extra_nonce_seq);

    if send_rpc_result(
        &mut writer,
        handshake.rpc_id,
        json!({
            "id": session_id,
            "job": first_payload,
            "extensions": ["algo", "keepalive"],
            "status": "OK",
        }),
    )
    .await
    .is_err()
    {
        return;
    }

    let mut ws_req_seq: u64 = 0;
    let mut pending_submits: HashMap<u64, (Value, u64)> = HashMap::new();
    let mut ping_ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + BRIDGE_PING_INTERVAL,
        BRIDGE_PING_INTERVAL,
    );
    let mut last_rx = Instant::now();

    loop {
        tokio::select! {
            _ = ping_ticker.tick() => {
                if last_rx.elapsed() > TCP_IDLE_TIMEOUT {
                    break;
                }
                let ping = PoolClientMsg::Ping {
                    ts: now_unix_secs(),
                    reported_hps: estimator.estimated_hps(),
                };
                if send_ws_json(&mut ws_sink, &ping).await.is_err() {
                    break;
                }
            }
            ws_item = ws_rx.next() => {
                let Some(Ok(frame)) = ws_item else {
                    break;
                };
                match frame {
                    WsMessage::Text(txt) => {
                        let Ok(smsg) = serde_json::from_str::<PoolServerMsg>(&txt) else {
                            continue;
                        };
                        match smsg {
                            msg @ PoolServerMsg::Job { .. } => {
                                let Ok(Some(j)) = UpstreamJobCache::from_ws_msg(&msg) else {
                                    continue;
                                };
                                current_diff = j.share_difficulty;
                                extra_nonce_seq = 0;
                                let payload = j.issue_payload(&mut tracker, current_diff, extra_nonce_seq);
                                cached_job = Some(j);
                                if send_job_notification(&mut writer, &payload).await.is_err() {
                                    break;
                                }
                            }
                            PoolServerMsg::SetDifficulty { share_difficulty } => {
                                let nd = share_difficulty.max(1);
                                if nd != current_diff {
                                    current_diff = nd;
                                    extra_nonce_seq = extra_nonce_seq.wrapping_add(1);
                                    if let Some(ref mut j) = cached_job {
                                        j.share_difficulty = current_diff;
                                        let payload = j.issue_payload(&mut tracker, current_diff, extra_nonce_seq);
                                        if send_job_notification(&mut writer, &payload).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            PoolServerMsg::ShareAck {
                                req_id,
                                accepted,
                                share_difficulty,
                                reason,
                                ..
                            } => {
                                if let Some((rpc_id, submitted_diff)) = pending_submits.remove(&req_id) {
                                    if accepted {
                                        estimator.record_share(share_difficulty.unwrap_or(submitted_diff));
                                        if send_rpc_result(&mut writer, rpc_id, json!({ "status": "OK" })).await.is_err() {
                                            break;
                                        }
                                    } else {
                                        let msg = reason
                                            .as_deref()
                                            .map(|r| sanitize_untrusted_text(r, 120))
                                            .filter(|r| !r.is_empty())
                                            .unwrap_or_else(|| "share rejected".into());
                                        if send_rpc_error(&mut writer, rpc_id, -1, &msg).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                if let Some(nd) = share_difficulty.filter(|&d| d.max(1) != current_diff) {
                                    current_diff = nd.max(1);
                                    extra_nonce_seq = extra_nonce_seq.wrapping_add(1);
                                    if let Some(ref mut j) = cached_job {
                                        j.share_difficulty = current_diff;
                                        let payload = j.issue_payload(&mut tracker, current_diff, extra_nonce_seq);
                                        if send_job_notification(&mut writer, &payload).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            PoolServerMsg::Error { code, message } => {
                                eprintln!(
                                    "[scruple-stratum-bridge] upstream error ({}): {}",
                                    sanitize_untrusted_text(&code, 32),
                                    sanitize_untrusted_text(&message, 160)
                                );
                                break;
                            }
                            PoolServerMsg::Welcome { .. } | PoolServerMsg::Pong { .. } => {}
                        }
                    }
                    WsMessage::Ping(p) => {
                        if ws_sink.send(WsMessage::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    WsMessage::Close(_) => break,
                    _ => {}
                }
            }
            line_res = read_stratum_line(&mut reader, MAX_STRATUM_LINE_BYTES) => {
                let Ok(Some(line)) = line_res else {
                    break;
                };
                if line.trim().is_empty() {
                    continue;
                }
                last_rx = Instant::now();
                let Ok(req) = serde_json::from_str::<RpcRequest>(&line) else {
                    let _ = send_rpc_error(&mut writer, Value::Null, -32700, "Parse error").await;
                    continue;
                };
                if let Err(msg) = validate_rpc_id(&req.id) {
                    let _ = send_rpc_error(&mut writer, Value::Null, -32600, msg).await;
                    continue;
                }
                match req.method.as_str() {
                    "submit" => {
                        let Ok(params) = serde_json::from_value::<SubmitParams>(req.params) else {
                            if send_rpc_error(&mut writer, req.id, -32602, "Invalid params").await.is_err() {
                                break;
                            }
                            continue;
                        };
                        if let Err(msg) = validate_submit_result_hex(&params.result) {
                            if send_rpc_error(&mut writer, req.id, -32602, msg).await.is_err() {
                                break;
                            }
                            continue;
                        }
                        if pending_submits.len() >= MAX_PENDING_SUBMITS {
                            if send_rpc_error(
                                &mut writer,
                                req.id,
                                -1,
                                "upstream share queue full; retry shortly",
                            )
                            .await
                            .is_err()
                            {
                                break;
                            }
                            continue;
                        }
                        let Some(saved) = tracker.lookup(&params.job_id).cloned() else {
                            if send_rpc_error(&mut writer, req.id, -1, "stale or unknown job_id").await.is_err() {
                                break;
                            }
                            continue;
                        };
                        let full_nonce = match reconstruct_full_nonce(saved.nonce_base, &params.nonce) {
                            Ok(n) => n,
                            Err(msg) => {
                                if send_rpc_error(&mut writer, req.id, -1, &msg).await.is_err() {
                                    break;
                                }
                                continue;
                            }
                        };
                        ws_req_seq = ws_req_seq.saturating_add(1);
                        let ws_id = ws_req_seq;
                        pending_submits.insert(ws_id, (req.id, saved.share_difficulty));
                        let msg = PoolClientMsg::Submit {
                            req_id: ws_id,
                            job_id: saved.pool_job_id,
                            nonce: full_nonce,
                            hash_hex: params.result,
                            reported_hps: estimator.estimated_hps(),
                        };
                        if send_ws_json(&mut ws_sink, &msg).await.is_err() {
                            break;
                        }
                    }
                    "keepalived" => {
                        if send_rpc_result(&mut writer, req.id, json!({ "status": "KEEPALIVED" })).await.is_err() {
                            break;
                        }
                    }
                    "login" => {
                        let _ = send_rpc_error(&mut writer, req.id, -1, "already logged in").await;
                    }
                    _ => {
                        if send_rpc_error(&mut writer, req.id, -32601, "Method not found").await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scruple::crypto::format_address_bech32m;
    use scruple::params::Network;
    use scruple::pow::difficulty_to_target;
    use scruple::wallet::Wallet;

    fn sample_bech32_addr() -> String {
        let (w, _) = Wallet::create_new();
        let h = w.keys[0].addr_hash().unwrap();
        format_address_bech32m(Network::Mainnet, 1, &h)
    }

    #[test]
    fn parse_stratum_login_supports_separators_legacy_and_default_fallback() {
        let addr = sample_bech32_addr();

        // Dot, plus, slash separators
        assert_eq!(
            parse_stratum_login(&format!("{addr}.rig-01"), None, None, None).unwrap(),
            (addr.clone(), "rig-01".to_string())
        );
        assert_eq!(
            parse_stratum_login(&format!("{addr}+rig-02"), None, None, None).unwrap(),
            (addr.clone(), "rig-02".to_string())
        );
        assert_eq!(
            parse_stratum_login(&format!("{addr}/rig-03"), None, None, None).unwrap(),
            (addr.clone(), "rig-03".to_string())
        );

        // Legacy `xsl1:<64-hex>` contains colon which must NOT be split.
        let legacy = "xsl1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert_eq!(
            parse_stratum_login(&format!("{legacy}.farm7"), None, None, None).unwrap(),
            (legacy.to_string(), "farm7".to_string())
        );

        // `rigid` fallback when login has bare address
        assert_eq!(
            parse_stratum_login(&addr, Some("x"), Some("rig-id"), None).unwrap(),
            (addr.clone(), "rig-id".to_string())
        );

        // `default_address` fallback when miner puts only worker name or `x`
        assert_eq!(
            parse_stratum_login("my-worker", Some("x"), None, Some(&addr)).unwrap(),
            (addr.clone(), "my-worker".to_string())
        );
        assert_eq!(
            parse_stratum_login("x", Some("x"), Some("rigid-name"), Some(&addr)).unwrap(),
            (addr, "rigid-name".to_string())
        );

        // Missing address without fallback is rejected
        assert!(parse_stratum_login("x", None, None, None).is_err());
    }

    #[test]
    fn check_client_algos_rejects_stock_rx0_and_accepts_rx_scruple() {
        let stock = vec!["rx/0".to_string(), "rx/wow".to_string()];
        assert!(check_client_algos(Some(&stock)).is_err());

        let scruple_client = vec!["rx/scruple".to_string(), "rx/0".to_string()];
        assert!(check_client_algos(Some(&scruple_client)).is_ok());

        let upper = vec!["RX/SCRUPLE".to_string()];
        assert!(check_client_algos(Some(&upper)).is_ok());
        assert!(check_client_algos(None).is_ok());
    }

    #[test]
    fn nonce_splicing_and_target_encoding_roundtrip_exactly_with_header() {
        let mut hdr = BlockHeader {
            version: 1,
            prev_hash: [0x11; 32],
            merkle_root: [0x22; 32],
            timestamp: 1_700_000_000,
            target_bits: 0x1d00ffff,
            nonce: 0,
        };
        let slot: u64 = 42;
        let nonce_start = slot << 40;
        let nonce_end = nonce_start | ((1u64 << 40) - 1);

        let xmrig_nonce_bytes = [0x78u8, 0x56, 0x34, 0x12];
        let xmrig_nonce_hex = hex::encode(xmrig_nonce_bytes);

        for seq in [0u8, 1, 7, 255] {
            let (mut blob, nonce_base) =
                build_stratum_blob_and_nonce_base(&hdr.to_bytes(), nonce_start, nonce_end, seq);
            // Simulate XMRig writing its 4-byte nonce at byte offset 77.
            blob[BlockHeader::NONCE_OFFSET..BlockHeader::NONCE_OFFSET + 4]
                .copy_from_slice(&xmrig_nonce_bytes);

            let full_nonce = reconstruct_full_nonce(nonce_base, &xmrig_nonce_hex).unwrap();
            assert!(
                (nonce_start..=nonce_end).contains(&full_nonce),
                "full_nonce {full_nonce:#x} outside {nonce_start:#x}..={nonce_end:#x}"
            );

            hdr.nonce = full_nonce;
            assert_eq!(hdr.to_bytes(), blob);
        }

        // Verify share_target_to_stratum_hex preserves top 64 big-endian bits as 8-byte LE hex.
        let target = difficulty_to_target(1000);
        let target_hex = share_target_to_stratum_hex(&target);
        assert_eq!(target_hex.len(), 16);
        let decoded: [u8; 8] = hex::decode(&target_hex).unwrap().try_into().unwrap();
        let recovered_top64 = u64::from_le_bytes(decoded);
        let expected_top64 = u64::from_be_bytes(target.to_be_bytes()[0..8].try_into().unwrap());
        assert_eq!(recovered_top64, expected_top64);
    }

    #[test]
    fn bridge_url_tls_policy_and_untrusted_text_sanitization() {
        assert!(validate_bridge_pool_url("ws://pool.example.com/ws", false).is_err());
        assert!(validate_bridge_pool_url("ws://pool.example.com/ws", true).is_ok());
        assert!(validate_bridge_pool_url("ws://127.0.0.1:8334/ws", false).is_ok());
        assert!(validate_bridge_pool_url("wss://pool.example.com/ws", false).is_ok());

        let dirty = "\x1b[31mbad\u{202E}pool\x07\nname";
        assert_eq!(sanitize_untrusted_text(dirty, 32), "[31mbadpoolname");
    }

    #[test]
    fn upstream_job_cache_rejects_malformed_jobs() {
        let hdr = BlockHeader {
            version: 1,
            prev_hash: [0x11; 32],
            merkle_root: [0x22; 32],
            timestamp: 1_700_000_000,
            target_bits: 0x200f_ffff,
            nonce: 0,
        };
        let valid_header_hex = hex::encode(hdr.to_bytes());
        let valid_seed = hex::encode([0xAAu8; 32]);

        let bad_seed = PoolServerMsg::Job {
            job_id: "j1".into(),
            height: 1,
            header_hex: valid_header_hex.clone(),
            seed_hash: "deadbeef".into(),
            network_target_bits: Some(hdr.target_bits),
            share_target_hex: String::new(),
            share_difficulty: 4,
            nonce_start: 1 << 40,
            nonce_end: (1 << 40) | 0xFFFF_FFFF,
            clean_jobs: true,
        };
        assert!(UpstreamJobCache::from_ws_msg(&bad_seed).is_err());

        let bad_bits = PoolServerMsg::Job {
            job_id: "j1".into(),
            height: 1,
            header_hex: valid_header_hex.clone(),
            seed_hash: valid_seed.clone(),
            network_target_bits: Some(hdr.target_bits ^ 1),
            share_target_hex: String::new(),
            share_difficulty: 4,
            nonce_start: 1 << 40,
            nonce_end: (1 << 40) | 0xFFFF_FFFF,
            clean_jobs: true,
        };
        assert!(UpstreamJobCache::from_ws_msg(&bad_bits).is_err());

        let bad_nonce_slice = PoolServerMsg::Job {
            job_id: "j1".into(),
            height: 1,
            header_hex: valid_header_hex.clone(),
            seed_hash: valid_seed.clone(),
            network_target_bits: Some(hdr.target_bits),
            share_target_hex: String::new(),
            share_difficulty: 4,
            nonce_start: 20,
            nonce_end: 10,
            clean_jobs: true,
        };
        assert!(UpstreamJobCache::from_ws_msg(&bad_nonce_slice).is_err());

        let bad_job_id = PoolServerMsg::Job {
            job_id: "bad\njob".into(),
            height: 1,
            header_hex: valid_header_hex,
            seed_hash: valid_seed,
            network_target_bits: Some(hdr.target_bits),
            share_target_hex: String::new(),
            share_difficulty: 4,
            nonce_start: 1 << 40,
            nonce_end: (1 << 40) | 0xFFFF_FFFF,
            clean_jobs: true,
        };
        assert!(UpstreamJobCache::from_ws_msg(&bad_job_id).is_err());
    }
}
