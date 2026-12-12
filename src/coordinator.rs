use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::rngs::OsRng;
use rand::RngCore;
use scruple::crypto::{format_address_bech32m, parse_address_for_network, Hash32};
use scruple::params::{
    Network, NetworkParams, BLOCK_REWARD, RANDOMX_EPOCH_LAG, RANDOMX_EPOCH_LENGTH,
};
use scruple::pool::PROTOCOL_VERSION;
use scruple::pow::{
    effective_share_target, hash_difficulty_approx, hash_meets_target, work_from_bits,
    RandomXEngine, U256,
};
use scruple::rpc::{call_rpc, read_rpc_cookie, ChainInfo, MAX_ADDR_HASH_FILTER};
use scruple::types::{Block, OutPoint};
use scruple::wallet::Wallet;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, Semaphore};

use crate::config::PoolConfig;
use crate::ledger::{
    BlockStatus, HistoryPointRecord, MinerAccount, PayoutRecord, PoolBlockRecord, PoolLedger,
};

#[derive(Debug, Clone)]
pub struct BlockTemplateJob {
    pub job_id: String,
    pub height: u64,
    pub prev_hash: Hash32,
    pub seed: Hash32,
    pub block: Block,
    pub seen_nonces: HashSet<u64>,
    pub created_at: Instant,
    pub superseded_at: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct BroadcastWork {
    pub clean_jobs: bool,
}

#[derive(Debug, Clone)]
pub struct ConnectedWorker {
    pub worker_id: String,
    pub slot: u32,
    pub address: String,
    pub worker_name: String,
    pub agent: String,
    pub reported_hps: u64,
    pub share_difficulty: u64,
    pub prev_share_difficulty: u64,
    pub diff_changed_at: Instant,
    pub round_best_diff: u64,
    pub connected_at: Instant,
    pub last_share_at: Instant,
    pub window_shares: u64,
    pub window_started: Instant,
}

impl ConnectedWorker {
    pub fn nonce_range(&self) -> (u64, u64) {
        let s = (u64::from(self.slot) << 40).max(1u64 << 40);
        let e = s | ((1u64 << 40) - 1);
        (s, e)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSummaryDto {
    pub worker_id: String,
    pub address_short: String,
    pub worker_name: String,
    #[serde(default)]
    pub agent: String,
    pub reported_hps: u64,
    pub share_difficulty: u64,
    pub best_difficulty: u64,
    #[serde(default)]
    pub connected_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientAgentSummaryDto {
    pub agent: String,
    pub workers: usize,
    pub hashrate_hps: u64,
    pub best_difficulty: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HighScoreDto {
    pub rank: usize,
    pub best_difficulty: u64,
    pub agent: String,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HashratePointDto {
    pub timestamp: u64,
    pub hashrate_hps: u64,
    pub active_workers: usize,
    #[serde(default)]
    pub network_hashrate_hps: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DailyPoolRollupDto {
    pub day_unix: u64,
    pub blocks_found: usize,
    pub blocks_confirmed: usize,
    pub paid_grains: u64,
    pub avg_pool_hps: u64,
    pub avg_net_hps: u64,
    pub avg_effort_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolHistoryResponse {
    pub pool_started_at: u64,
    pub uptime_secs: u64,
    pub session_uptime_secs: u64,
    pub total_blocks_found: usize,
    pub total_blocks_confirmed: usize,
    pub total_paid_grains: u64,
    pub avg_effort_pct: f64,
    pub history_24h: Vec<HashratePointDto>,
    pub history_7d: Vec<HashratePointDto>,
    pub history_all: Vec<HashratePointDto>,
    pub daily: Vec<DailyPoolRollupDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolStatsResponse {
    pub protocol: String,
    pub pool_name: String,
    pub network: String,
    pub fee_bps: u16,
    pub fee_address: Option<String>,
    pub coinbase_maturity: u64,
    pub min_payout_grains: u64,
    pub height: u64,
    pub network_target_bits: String,
    pub active_workers: usize,
    pub unique_miners_connected: usize,
    pub pool_hashrate_hps: u64,
    #[serde(default)]
    pub pool_hashrate_1h_hps: u64,
    #[serde(default)]
    pub uptime_secs: u64,
    #[serde(default)]
    pub session_uptime_secs: u64,
    #[serde(default)]
    pub pool_started_at: u64,
    pub round_shares: u64,
    #[serde(default)]
    pub pool_round_shares: u64,
    #[serde(default)]
    pub pool_round_work: u64,
    #[serde(default)]
    pub current_effort_pct: f64,
    #[serde(default)]
    pub network_difficulty_hashes: f64,
    #[serde(default)]
    pub network_hashrate_hps: u64,
    #[serde(default)]
    pub pool_network_share_pct: f64,
    #[serde(default)]
    pub expected_block_eta_secs: u64,
    #[serde(default)]
    pub avg_block_time_secs: f64,
    #[serde(default)]
    pub target_block_time_secs: u64,
    #[serde(default)]
    pub last_block_timestamp: u64,
    #[serde(default)]
    pub block_reward_grains: u64,
    #[serde(default)]
    pub circulating_supply_grains: u64,
    #[serde(default)]
    pub connected_peers: usize,
    #[serde(default)]
    pub mempool_txs: usize,
    #[serde(default)]
    pub mempool_bytes: usize,
    #[serde(default)]
    pub mempool_median_fee_per_byte: f64,
    #[serde(default)]
    pub randomx_epoch: u64,
    #[serde(default)]
    pub randomx_blocks_until_rotation: u64,
    #[serde(default)]
    pub randomx_epoch_progress_pct: f64,
    pub blocks_found: usize,
    pub blocks_confirmed: usize,
    #[serde(default)]
    pub immature_blocks: usize,
    #[serde(default)]
    pub immature_grains: u64,
    pub total_paid_grains: u64,
    #[serde(default)]
    pub total_pending_grains: u64,
    #[serde(default)]
    pub pending_miners_count: usize,
    pub top_miners: Vec<MinerAccount>,
    pub active_worker_list: Vec<WorkerSummaryDto>,
    #[serde(default)]
    pub client_agents: Vec<ClientAgentSummaryDto>,
    #[serde(default)]
    pub high_scores: Vec<HighScoreDto>,
    #[serde(default)]
    pub hashrate_history: Vec<HashratePointDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTotalsDto {
    pub worker_name: String,
    pub accepted_shares: u64,
    pub rejected_shares: u64,
    pub accepted_work: u64,
    pub last_share_at: u64,
    pub online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MinerLookupResponse {
    pub found: bool,
    pub account: MinerAccount,
    pub active_workers: Vec<WorkerSummaryDto>,
    #[serde(default)]
    pub worker_totals: Vec<WorkerTotalsDto>,
    #[serde(default)]
    pub estimated_pplns_share_pct: f64,
    #[serde(default)]
    pub estimated_next_block_grains: u64,
}

#[derive(Debug, Clone)]
pub struct ShareSubmitOutcome {
    pub accepted: bool,
    pub block_found: bool,
    pub share_difficulty: u64,
    pub account: MinerAccount,
    pub reason: Option<String>,
}

pub struct PoolCoordinator {
    pub config: PoolConfig,
    pub params: NetworkParams,
    pub ledger: PoolLedger,
    pub pool_wallet: Arc<Mutex<PoolWalletState>>,
    pub in_flight_outpoints: Arc<Mutex<HashSet<OutPoint>>>,
    pub job_tx: broadcast::Sender<BroadcastWork>,
    pub started_at_unix: u64,
    rpc_cookie_cache: Mutex<Option<String>>,
    inner: Mutex<CoordinatorInner>,
    verify_sem: Arc<Semaphore>,
    rx_engine: Arc<Mutex<RandomXEngine>>,
    next_slot: AtomicU64,
    next_job_seq: AtomicU64,
}

pub struct PoolWalletState {
    pub path: PathBuf,
    pub wallet: Wallet,
    pub passphrase: Option<String>,
    pub current_mining_address: String,
}

struct NetworkPulseState {
    connected_peers: usize,
    mempool_txs: usize,
    mempool_bytes: usize,
    mempool_median_fee_per_byte: f64,
    last_mempool_poll: Option<Instant>,
    block_reward_grains: u64,
    circulating_supply_grains: u64,
    avg_block_time_secs: f64,
    network_hashrate_hps: u64,
    last_block_timestamp: u64,
}

impl Default for NetworkPulseState {
    fn default() -> Self {
        Self {
            connected_peers: 0,
            mempool_txs: 0,
            mempool_bytes: 0,
            mempool_median_fee_per_byte: 0.0,
            last_mempool_poll: None,
            block_reward_grains: BLOCK_REWARD,
            circulating_supply_grains: 0,
            avg_block_time_secs: 0.0,
            network_hashrate_hps: 0,
            last_block_timestamp: 0,
        }
    }
}

struct CoordinatorInner {
    current_job: Option<BlockTemplateJob>,
    recent_jobs: VecDeque<BlockTemplateJob>,
    chain_height: u64,
    chain_target_bits: u32,
    round_shares: u64,
    pool_round_shares: u64,
    pool_round_work: u64,
    workers: HashMap<String, ConnectedWorker>,
    ip_counts: HashMap<String, usize>,
    total_ws_conns: usize,
    recent_shares: VecDeque<(u64, u64)>, // (timestamp_secs, difficulty)
    hashrate_history: VecDeque<HashratePointDto>,
    last_history_sample_secs: u64,
    pool_created_at_unix: u64,
    base_cumulative_uptime_secs: u64,
    last_uptime_sync_unix: u64,
    network: NetworkPulseState,
}

impl CoordinatorInner {
    fn compute_hashrates(&self, now_secs: u64) -> (u64, u64) {
        let cutoff_10m = now_secs.saturating_sub(600);
        let cutoff_1h = now_secs.saturating_sub(3600);

        let mut sum_10m: u64 = 0;
        let mut count_10m: usize = 0;
        let mut first_10m: Option<u64> = None;

        let mut sum_1h: u64 = 0;
        let mut count_1h: usize = 0;
        let mut first_1h: Option<u64> = None;

        for &(ts, diff) in &self.recent_shares {
            if ts >= cutoff_1h {
                sum_1h = sum_1h.saturating_add(diff);
                count_1h += 1;
                if first_1h.is_none() {
                    first_1h = Some(ts);
                }
            }
            if ts >= cutoff_10m {
                sum_10m = sum_10m.saturating_add(diff);
                count_10m += 1;
                if first_10m.is_none() {
                    first_10m = Some(ts);
                }
            }
        }

        let reported_sum: u64 = self.workers.values().map(|w| w.reported_hps).sum();
        let hps_10m = if count_10m >= 2 {
            let win = first_10m
                .map(|t| now_secs.saturating_sub(t).clamp(20, 600))
                .unwrap_or(600);
            let s = sum_10m / win;
            if s > 0 {
                s
            } else {
                reported_sum
            }
        } else {
            reported_sum
        };
        let hps_1h = if count_1h >= 2 {
            let win = first_1h
                .map(|t| now_secs.saturating_sub(t).clamp(20, 3600))
                .unwrap_or(3600);
            let s = sum_1h / win;
            if s > 0 {
                s
            } else {
                hps_10m
            }
        } else {
            hps_10m
        };
        (hps_10m, hps_1h)
    }

    fn record_history_sample_if_due(
        &mut self,
        now_secs: u64,
        target_block_time_secs: u64,
    ) -> Option<HistoryPointRecord> {
        if self.last_history_sample_secs != 0
            && now_secs < self.last_history_sample_secs.saturating_add(60)
        {
            return None;
        }
        let bucket_ts = (now_secs / 60) * 60;
        let (hps_10m, _) = self.compute_hashrates(now_secs);
        let net_diff_hashes = work_from_bits(self.chain_target_bits)
            .map(|w| u256_to_f64(&w))
            .unwrap_or(0.0);
        let eff_net_hps = effective_network_hps(
            self.network.network_hashrate_hps,
            net_diff_hashes,
            target_block_time_secs,
        );
        let workers = self.workers.len();
        let dto = HashratePointDto {
            timestamp: bucket_ts,
            hashrate_hps: hps_10m,
            active_workers: workers,
            network_hashrate_hps: eff_net_hps,
        };
        if self
            .hashrate_history
            .back()
            .is_some_and(|b| b.timestamp == bucket_ts)
        {
            *self.hashrate_history.back_mut().unwrap() = dto;
        } else {
            self.hashrate_history.push_back(dto);
        }
        while self.hashrate_history.len() > 1_440 {
            self.hashrate_history.pop_front();
        }
        self.last_history_sample_secs = now_secs;
        Some(HistoryPointRecord {
            timestamp: bucket_ts,
            hashrate_hps: hps_10m,
            active_workers: workers,
            network_hashrate_hps: eff_net_hps,
        })
    }

    fn effective_uptime_secs(&self, now_secs: u64) -> u64 {
        self.base_cumulative_uptime_secs
            .saturating_add(now_secs.saturating_sub(self.last_uptime_sync_unix))
    }
}

fn effective_network_hps(net_hps: u64, net_diff_hashes: f64, target_block_time_secs: u64) -> u64 {
    if net_hps > 0 {
        net_hps
    } else if net_diff_hashes > 0.0 && target_block_time_secs > 0 {
        (net_diff_hashes / (target_block_time_secs as f64))
            .round()
            .max(0.0) as u64
    } else {
        0
    }
}

fn downsample_history_points(pts: Vec<HashratePointDto>, max_pts: usize) -> Vec<HashratePointDto> {
    if max_pts == 0 || pts.len() <= max_pts {
        return pts;
    }
    let n = pts.len();
    let mut out = Vec::with_capacity(max_pts);
    for i in 0..max_pts {
        let start = (i * n) / max_pts;
        let end = (((i + 1) * n) / max_pts).max(start + 1).min(n);
        let slice = &pts[start..end];
        let count = u128::from(slice.len() as u64);
        let sum_ts: u128 = slice.iter().map(|p| u128::from(p.timestamp)).sum();
        let sum_hps: u128 = slice.iter().map(|p| u128::from(p.hashrate_hps)).sum();
        let sum_net: u128 = slice
            .iter()
            .map(|p| u128::from(p.network_hashrate_hps))
            .sum();
        let max_w = slice.iter().map(|p| p.active_workers).max().unwrap_or(0);
        out.push(HashratePointDto {
            timestamp: (sum_ts / count) as u64,
            hashrate_hps: (sum_hps / count) as u64,
            active_workers: max_w,
            network_hashrate_hps: (sum_net / count) as u64,
        });
    }
    out
}

fn parse_seed_history_file(raw: &str) -> (Vec<HistoryPointRecord>, Option<u64>) {
    #[derive(Deserialize)]
    struct SeedStatsWrapper {
        #[serde(default)]
        uptime_secs: Option<u64>,
        #[serde(default)]
        network_hashrate_hps: Option<u64>,
        #[serde(default)]
        hashrate_history: Vec<HashratePointDto>,
    }

    if let Ok(arr) = serde_json::from_str::<Vec<HashratePointDto>>(raw) {
        let recs = arr
            .into_iter()
            .filter(|p| p.timestamp > 0)
            .map(|p| HistoryPointRecord {
                timestamp: p.timestamp,
                hashrate_hps: p.hashrate_hps,
                active_workers: p.active_workers,
                network_hashrate_hps: p.network_hashrate_hps,
            })
            .collect();
        return (recs, None);
    }

    if let Ok(stats) = serde_json::from_str::<SeedStatsWrapper>(raw) {
        let default_net = stats.network_hashrate_hps.unwrap_or(0);
        let recs = stats
            .hashrate_history
            .into_iter()
            .filter(|p| p.timestamp > 0)
            .map(|p| HistoryPointRecord {
                timestamp: p.timestamp,
                hashrate_hps: p.hashrate_hps,
                active_workers: p.active_workers,
                network_hashrate_hps: if p.network_hashrate_hps > 0 {
                    p.network_hashrate_hps
                } else {
                    default_net
                },
            })
            .collect();
        return (recs, stats.uptime_secs.filter(|&u| u > 0));
    }

    (Vec::new(), None)
}

fn u256_to_f64(v: &U256) -> f64 {
    let mut acc = 0.0f64;
    for &b in &v.to_be_bytes() {
        acc = acc * 256.0 + (b as f64);
    }
    acc
}

fn sanitize_agent(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "scruple".to_owned();
    }
    trimmed.chars().take(48).collect()
}

fn compute_randomx_epoch(height: u64) -> (u64, u64, f64) {
    let first_rot = RANDOMX_EPOCH_LENGTH + RANDOMX_EPOCH_LAG;
    if height < first_rot {
        let until = first_rot.saturating_sub(height);
        let pct = ((height as f64 / first_rot.max(1) as f64) * 100.0).clamp(0.0, 100.0);
        (0, until, pct)
    } else {
        let epoch = (height - RANDOMX_EPOCH_LAG) / RANDOMX_EPOCH_LENGTH;
        let start = epoch * RANDOMX_EPOCH_LENGTH + RANDOMX_EPOCH_LAG;
        let next_rot = (epoch + 1) * RANDOMX_EPOCH_LENGTH + RANDOMX_EPOCH_LAG;
        let into = height.saturating_sub(start);
        let until = next_rot.saturating_sub(height);
        let pct = ((into as f64 / RANDOMX_EPOCH_LENGTH.max(1) as f64) * 100.0).clamp(0.0, 100.0);
        (epoch, until, pct)
    }
}

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn write_mnemonic_0600(path: &Path, mnemonic: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create dir failed: {e}"))?;
    }
    #[cfg(unix)]
    let f = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
    };
    #[cfg(not(unix))]
    let f = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path);
    use std::io::Write;
    let mut file = f.map_err(|e| format!("open mnemonic {} failed: {e}", path.display()))?;
    file.write_all(mnemonic.as_bytes())
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("write mnemonic {} failed: {e}", path.display()))?;
    Ok(())
}

pub fn format_network_address(ver: u8, hash: &Hash32, network: Network) -> String {
    format_address_bech32m(network, ver, hash)
}

/// Parse an address (legacy `xsl1:<64-hex>` or Bech32m `xsl1p...`) for `network` and return its
/// canonical Bech32m encoding.
pub fn canonicalize_pool_address(raw: &str, network: Network) -> Result<String, String> {
    let trimmed = raw.trim();
    let (ver, hash, _) = parse_address_for_network(trimmed, network).map_err(|e| e.to_string())?;
    Ok(format_address_bech32m(network, ver, &hash))
}

fn short_addr(addr: &str) -> String {
    if addr.len() <= 20 {
        addr.to_owned()
    } else {
        format!("{}...{}", &addr[..10], &addr[addr.len() - 6..])
    }
}

pub fn load_or_create_wallet(
    wallet_path: &Path,
    mnemonic_path: &Path,
    passphrase: Option<&str>,
    network: Network,
) -> Result<PoolWalletState, String> {
    if wallet_path.exists() {
        let wallet = Wallet::load(wallet_path, passphrase)
            .map_err(|e| format!("load wallet {}: {e}", wallet_path.display()))?;
        let first = wallet
            .keys
            .iter()
            .find(|k| !k.is_change())
            .or_else(|| wallet.keys.first())
            .ok_or("wallet contains zero keys")?;
        let h = first.addr_hash().map_err(|e| e.to_string())?;
        let addr = format_network_address(1, &h, network);
        Ok(PoolWalletState {
            path: wallet_path.to_path_buf(),
            wallet,
            passphrase: passphrase.map(str::to_owned),
            current_mining_address: addr,
        })
    } else {
        let (wallet, mnemonic) = Wallet::create_new();
        wallet
            .save_with_passphrase(wallet_path, passphrase)
            .map_err(|e| format!("save wallet {}: {e}", wallet_path.display()))?;
        write_mnemonic_0600(mnemonic_path, &mnemonic)?;
        let first = wallet.keys.first().ok_or("new wallet has zero keys")?;
        let h = first.addr_hash().map_err(|e| e.to_string())?;
        let addr = format_network_address(1, &h, network);
        Ok(PoolWalletState {
            path: wallet_path.to_path_buf(),
            wallet,
            passphrase: passphrase.map(str::to_owned),
            current_mining_address: addr,
        })
    }
}

impl PoolCoordinator {
    pub fn open(config: PoolConfig) -> Result<Arc<Self>, String> {
        fs::create_dir_all(&config.data_dir)
            .map_err(|e| format!("create data dir {}: {e}", config.data_dir.display()))?;
        let params = NetworkParams::for_network(config.network);
        let ledger = PoolLedger::open(&config.data_dir.join("pool.redb"))
            .map_err(|e| format!("open pool ledger: {e}"))?;
        let migrated = ledger
            .migrate_legacy_addresses(config.network)
            .map_err(|e| format!("migrate legacy addresses: {e}"))?;
        if migrated > 0 {
            eprintln!("[pool] canonicalized {migrated} legacy ledger record(s) to Bech32m");
        }
        let wallet_path = config.data_dir.join("pool-wallet.json");
        let mnem_path = config.data_dir.join("pool-wallet.mnemonic");
        let wallet_state = load_or_create_wallet(
            &wallet_path,
            &mnem_path,
            config.wallet_passphrase.as_deref(),
            config.network,
        )?;

        if let Some(ref faddr) = config.fee_address {
            parse_address_for_network(faddr, config.network)
                .map_err(|e| format!("invalid --fee-address {faddr:?}: {e}"))?;
        }

        let last_block_ts = ledger
            .list_blocks()
            .ok()
            .and_then(|bs| bs.first().map(|b| b.timestamp))
            .unwrap_or(0);
        let (pool_round_shares, pool_round_work) =
            ledger.work_since_timestamp(last_block_ts).unwrap_or((0, 0));

        let now_secs = now_unix_secs();
        let mut seed_uptime = None;
        let seed_path = config.data_dir.join("seed-history.json");
        if seed_path.is_file() {
            if let Ok(raw) = fs::read_to_string(&seed_path) {
                let (pts, up) = parse_seed_history_file(&raw);
                seed_uptime = up;
                if let Ok(cnt) = ledger.import_seed_history(&pts) {
                    if cnt > 0 {
                        eprintln!(
                            "[pool] imported {cnt} historical point(s) from seed-history.json"
                        );
                    }
                }
            }
            let imported_path = config.data_dir.join("seed-history.imported.json");
            if fs::rename(&seed_path, &imported_path).is_err() {
                let _ = fs::remove_file(&seed_path);
            }
        }

        let uptime_snap = ledger
            .backfill_and_recover_uptime(now_secs, params.target_block_time_secs, seed_uptime)
            .unwrap_or(crate::ledger::UptimeSnapshot {
                pool_created_at: now_secs,
                cumulative_uptime_secs: seed_uptime.unwrap_or(0),
            });

        let mut preloaded = ledger
            .load_history_1m_since(now_secs.saturating_sub(86_400))
            .unwrap_or_default();
        if preloaded.len() < 2 {
            let h1_fallback = ledger
                .load_history_1h_since(now_secs.saturating_sub(86_400))
                .unwrap_or_default();
            if h1_fallback.len() > preloaded.len() {
                preloaded = h1_fallback;
            }
        }
        let mut init_history: VecDeque<HashratePointDto> = preloaded
            .into_iter()
            .map(|p| HashratePointDto {
                timestamp: p.timestamp,
                hashrate_hps: p.hashrate_hps,
                active_workers: p.active_workers,
                network_hashrate_hps: p.network_hashrate_hps,
            })
            .collect();
        while init_history.len() > 1_440 {
            init_history.pop_front();
        }
        let last_sample_ts = init_history.back().map(|p| p.timestamp).unwrap_or(0);

        let (job_tx, _) = broadcast::channel(64);
        Ok(Arc::new(Self {
            config,
            params,
            ledger,
            pool_wallet: Arc::new(Mutex::new(wallet_state)),
            in_flight_outpoints: Arc::new(Mutex::new(HashSet::new())),
            job_tx,
            started_at_unix: now_secs,
            rpc_cookie_cache: Mutex::new(None),
            inner: Mutex::new(CoordinatorInner {
                current_job: None,
                recent_jobs: VecDeque::with_capacity(8),
                chain_height: 0,
                chain_target_bits: params.initial_target_bits,
                round_shares: 0,
                pool_round_shares,
                pool_round_work,
                workers: HashMap::new(),
                ip_counts: HashMap::new(),
                total_ws_conns: 0,
                recent_shares: VecDeque::with_capacity(2048),
                hashrate_history: init_history,
                last_history_sample_secs: last_sample_ts,
                pool_created_at_unix: uptime_snap.pool_created_at,
                base_cumulative_uptime_secs: uptime_snap.cumulative_uptime_secs,
                last_uptime_sync_unix: now_secs,
                network: NetworkPulseState::default(),
            }),
            verify_sem: Arc::new(Semaphore::new(4)),
            rx_engine: Arc::new(Mutex::new(RandomXEngine::new())),
            next_slot: AtomicU64::new(1),
            next_job_seq: AtomicU64::new(1),
        }))
    }

    pub fn resolve_rpc_cookie(&self) -> Result<String, String> {
        if let Some(ref p) = self.config.rpc_cookie {
            let s = p.to_string_lossy();
            if p.exists() {
                let raw = fs::read_to_string(p).map_err(|e| format!("read cookie {s}: {e}"))?;
                return Ok(raw.trim().to_owned());
            }
            return Ok(s.trim().to_owned());
        }
        if let Some(cached) = self.rpc_cookie_cache.lock().unwrap().clone() {
            return Ok(cached);
        }
        if let Ok(tok) = read_rpc_cookie(&self.config.data_dir) {
            *self.rpc_cookie_cache.lock().unwrap() = Some(tok.clone());
            return Ok(tok);
        }
        Err("missing --rpc-cookie path to scruple node .cookie file".into())
    }

    pub fn reload_cookie_fresh(&self) -> Result<String, String> {
        *self.rpc_cookie_cache.lock().unwrap() = None;
        self.resolve_rpc_cookie()
    }

    pub async fn node_rpc_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let addr = self.config.node_rpc.clone();
        let method = method.to_owned();
        let cookie = self.resolve_rpc_cookie()?;
        let res =
            tokio::task::spawn_blocking(move || call_rpc(&addr, &method, params, Some(&cookie)))
                .await
                .map_err(|e| format!("rpc join error: {e}"))?;
        res
    }

    pub fn active_fee_address(&self) -> Option<String> {
        if let Some(ref raw) = self.config.fee_address {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                if let Ok(canon) = canonicalize_pool_address(trimmed, self.config.network) {
                    return Some(canon);
                }
            }
        }
        if let Some(ref path) = self.config.fee_address_file {
            if let Ok(raw) = fs::read_to_string(path) {
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    if let Ok(canon) = canonicalize_pool_address(trimmed, self.config.network) {
                        return Some(canon);
                    }
                }
            }
        }
        None
    }

    pub fn current_mining_address(&self) -> String {
        self.pool_wallet
            .lock()
            .unwrap()
            .current_mining_address
            .clone()
    }

    pub fn try_acquire_conn_slot(
        &self,
        ip: &str,
        enforce_per_ip: bool,
    ) -> Result<(), &'static str> {
        let mut guard = self.inner.lock().unwrap();
        if guard.total_ws_conns >= self.config.max_workers.max(1) {
            return Err("pool at maximum worker capacity");
        }
        if enforce_per_ip {
            let cur = guard.ip_counts.get(ip).copied().unwrap_or(0);
            if cur >= self.config.max_conns_per_ip.max(1) {
                return Err("too many pool connections from IP");
            }
            guard.ip_counts.insert(ip.to_owned(), cur + 1);
        }
        guard.total_ws_conns = guard.total_ws_conns.saturating_add(1);
        Ok(())
    }

    pub fn release_conn_slot(&self, ip: &str, enforce_per_ip: bool) {
        let mut guard = self.inner.lock().unwrap();
        guard.total_ws_conns = guard.total_ws_conns.saturating_sub(1);
        if enforce_per_ip {
            if let Some(c) = guard.ip_counts.get_mut(ip) {
                if *c <= 1 {
                    guard.ip_counts.remove(ip);
                } else {
                    *c -= 1;
                }
            }
        }
    }

    pub fn try_acquire_ip_slot(&self, ip: &str) -> bool {
        self.try_acquire_conn_slot(ip, true).is_ok()
    }

    pub fn release_ip_slot(&self, ip: &str) {
        self.release_conn_slot(ip, true);
    }

    fn persist_history_sample_outside_lock(
        &self,
        sample: Option<HistoryPointRecord>,
        now_secs: u64,
    ) {
        let Some(rec) = sample else {
            return;
        };
        if let Ok(up) = self
            .ledger
            .record_history_sample_and_heartbeat(&rec, now_secs)
        {
            let mut guard = self.inner.lock().unwrap();
            guard.pool_created_at_unix = up.pool_created_at;
            guard.base_cumulative_uptime_secs = up.cumulative_uptime_secs;
            guard.last_uptime_sync_unix = now_secs;
        }
    }

    pub fn register_worker(
        &self,
        address: String,
        worker_name: String,
        agent: String,
        reported_hps: u64,
    ) -> ConnectedWorker {
        let mut slot = (self.next_slot.fetch_add(1, Ordering::Relaxed) % ((1u64 << 23) - 1)) + 1;
        if slot == 0 {
            slot = 1;
        }
        let mut rnd = [0u8; 4];
        OsRng.fill_bytes(&mut rnd);
        let worker_id = format!("w-{}-{}", slot, hex::encode(rnd));
        let base_diff = self
            .config
            .initial_share_diff
            .max(self.config.min_share_diff)
            .max(1);
        let start_diff = if reported_hps > 0 {
            reported_hps
                .saturating_mul(self.config.target_share_secs.max(5))
                .max(self.config.min_share_diff.max(1))
        } else {
            base_diff
        };
        let address = canonicalize_pool_address(&address, self.config.network)
            .unwrap_or_else(|_| address.trim().to_owned());
        let worker_name = crate::ledger::sanitize_worker_name(&worker_name);
        let now = Instant::now();
        let w = ConnectedWorker {
            worker_id: worker_id.clone(),
            slot: slot as u32,
            address,
            worker_name,
            agent,
            reported_hps,
            share_difficulty: start_diff,
            prev_share_difficulty: start_diff,
            diff_changed_at: now,
            round_best_diff: 0,
            connected_at: now,
            last_share_at: now,
            window_shares: 0,
            window_started: now,
        };
        self.inner
            .lock()
            .unwrap()
            .workers
            .insert(worker_id, w.clone());
        w
    }

    pub fn unregister_worker(&self, worker_id: &str) {
        self.inner.lock().unwrap().workers.remove(worker_id);
    }

    pub fn update_worker_hps(&self, worker_id: &str, reported_hps: u64) -> Option<u64> {
        let target_secs = self.config.target_share_secs.max(5);
        let min_d = self.config.min_share_diff.max(1);
        if let Some(w) = self.inner.lock().unwrap().workers.get_mut(worker_id) {
            w.reported_hps = reported_hps;
            if reported_hps > 0 && w.round_best_diff == 0 && w.window_shares == 0 {
                let ideal = reported_hps.saturating_mul(target_secs).max(min_d);
                if ideal.saturating_mul(2) < w.share_difficulty
                    || ideal > w.share_difficulty.saturating_mul(2)
                {
                    w.prev_share_difficulty = w.share_difficulty;
                    w.share_difficulty = ideal;
                    w.diff_changed_at = Instant::now();
                    w.window_started = Instant::now();
                    return Some(ideal);
                }
            }
        }
        None
    }

    pub fn current_job(&self) -> Option<BlockTemplateJob> {
        self.inner.lock().unwrap().current_job.clone()
    }

    pub fn worker_state(&self, worker_id: &str) -> Option<ConnectedWorker> {
        self.inner.lock().unwrap().workers.get(worker_id).cloned()
    }

    pub async fn refresh_template(&self, force: bool) -> Result<(), String> {
        let info_val = self.node_rpc_call("info", serde_json::json!({})).await?;
        let info: ChainInfo =
            serde_json::from_value(info_val).map_err(|e| format!("bad ChainInfo: {e}"))?;

        let now_secs = now_unix_secs();
        let (prev_changed, stale_age, need_headers, need_mempool, sample_to_persist) = {
            let mut guard = self.inner.lock().unwrap();
            let reward_gr = if info.block_reward > 0 {
                info.block_reward
            } else {
                BLOCK_REWARD
            };
            guard.network.connected_peers = info.connected_peers;
            guard.network.mempool_txs = info.mempool_len;
            guard.network.mempool_bytes = info.mempool_bytes;
            guard.network.block_reward_grains = reward_gr;
            guard.network.circulating_supply_grains = info.height.saturating_mul(reward_gr);
            if info.mempool_len == 0 {
                guard.network.mempool_median_fee_per_byte = 0.0;
            }
            let sample =
                guard.record_history_sample_if_due(now_secs, self.params.target_block_time_secs);

            let (pc, sa) = match &guard.current_job {
                None => (true, true),
                Some(j) => {
                    let tip_hex = hex::encode(j.prev_hash);
                    (
                        tip_hex != info.tip_hash,
                        j.created_at.elapsed() >= Duration::from_secs(30),
                    )
                }
            };
            let need_hdr = pc || guard.network.last_block_timestamp == 0;
            let need_mp = info.mempool_len > 0
                && (pc
                    || guard
                        .network
                        .last_mempool_poll
                        .is_none_or(|t| t.elapsed() >= Duration::from_secs(15)));
            (pc, sa, need_hdr, need_mp, sample)
        };
        self.persist_history_sample_outside_lock(sample_to_persist, now_secs);

        if need_headers {
            if let Ok(hdr_val) = self
                .node_rpc_call("get_headers", serde_json::json!({ "count": 61 }))
                .await
            {
                if let Some(arr) = hdr_val["headers"].as_array() {
                    let mut parsed: Vec<(u64, u64, f64)> = arr
                        .iter()
                        .filter_map(|h| {
                            let height = h["height"].as_u64()?;
                            let ts = h["timestamp"].as_u64()?;
                            let w = h["work"]
                                .as_str()
                                .and_then(|s| hex::decode(s).ok())
                                .and_then(|raw| <[u8; 32]>::try_from(raw.as_slice()).ok())
                                .map(|b| u256_to_f64(&U256::from_be_bytes(&b)))
                                .unwrap_or(0.0);
                            Some((height, ts, w))
                        })
                        .collect();
                    parsed.sort_by_key(|(h, _, _)| *h);
                    if let Some((_, last_ts, _)) = parsed.last().copied() {
                        let mut avg_time = 0.0;
                        let mut net_hps = 0u64;
                        if parsed.len() >= 2 {
                            let first_ts = parsed.first().map(|x| x.1).unwrap_or(last_ts);
                            let span = last_ts.saturating_sub(first_ts);
                            if span > 0 {
                                avg_time = span as f64 / ((parsed.len() - 1) as f64);
                                let sum_work: f64 = parsed.iter().skip(1).map(|x| x.2).sum();
                                net_hps = (sum_work / (span as f64)).round().max(0.0) as u64;
                            }
                        }
                        let mut guard = self.inner.lock().unwrap();
                        guard.network.last_block_timestamp = last_ts;
                        if avg_time > 0.0 {
                            guard.network.avg_block_time_secs = avg_time;
                        }
                        if net_hps > 0 {
                            guard.network.network_hashrate_hps = net_hps;
                        }
                    }
                }
            }
        }

        if need_mempool {
            if let Ok(mp_val) = self.node_rpc_call("mempool", serde_json::json!({})).await {
                let mut rates: Vec<f64> = mp_val["txs"]
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|t| t["fee_per_byte"].as_f64())
                            .filter(|r| r.is_finite() && *r >= 0.0)
                            .collect()
                    })
                    .unwrap_or_default();
                rates.sort_by(|a, b| a.total_cmp(b));
                let median = if rates.is_empty() {
                    0.0
                } else {
                    rates[rates.len() / 2]
                };
                let mut guard = self.inner.lock().unwrap();
                guard.network.mempool_median_fee_per_byte = median;
                guard.network.last_mempool_poll = Some(Instant::now());
            }
        }

        if !force && !prev_changed && !stale_age {
            return Ok(());
        }

        let pay_addr = self.current_mining_address();
        let tpl = self
            .node_rpc_call(
                "get_block_template",
                serde_json::json!({ "address": pay_addr }),
            )
            .await?;

        let height = tpl["height"].as_u64().ok_or("template missing height")?;
        let target_bits = tpl["target_bits_u32"]
            .as_u64()
            .ok_or("template missing target_bits_u32")? as u32;
        let seed_hex = tpl["seed_hash"]
            .as_str()
            .ok_or("template missing seed_hash")?;
        let block_hex = tpl["block_hex"]
            .as_str()
            .ok_or("template missing block_hex")?;

        let seed_vec = hex::decode(seed_hex).map_err(|e| format!("bad seed_hash: {e}"))?;
        let seed: Hash32 = seed_vec.try_into().map_err(|_| "seed_hash not 32B")?;
        let blk_bytes = hex::decode(block_hex).map_err(|e| format!("bad block_hex: {e}"))?;
        let block = Block::from_bytes(&blk_bytes).map_err(|e| format!("bad block: {e}"))?;
        let seq = self.next_job_seq.fetch_add(1, Ordering::Relaxed);
        let job_id = format!("j{height}-{seq}");

        let new_job = BlockTemplateJob {
            job_id,
            height,
            prev_hash: block.header.prev_hash,
            seed,
            block,
            seen_nonces: HashSet::new(),
            created_at: Instant::now(),
            superseded_at: None,
        };

        let mut clean_jobs = force;
        {
            let mut guard = self.inner.lock().unwrap();
            let tip_changed = guard
                .current_job
                .as_ref()
                .is_none_or(|prev| prev.prev_hash != new_job.prev_hash);
            let now_inst = Instant::now();
            if tip_changed {
                clean_jobs = true;
                guard.round_shares = 0;
                for j in &mut guard.recent_jobs {
                    if j.superseded_at.is_none() {
                        j.superseded_at = Some(now_inst);
                    }
                }
            }
            guard.recent_jobs.retain(|j| {
                j.superseded_at
                    .is_none_or(|t| t.elapsed() <= Duration::from_secs(2))
            });
            guard.chain_height = height.saturating_sub(1);
            guard.chain_target_bits = target_bits;
            guard.current_job = Some(new_job.clone());
            guard.recent_jobs.push_back(new_job);
            while guard.recent_jobs.len() > 16 {
                guard.recent_jobs.pop_front();
            }
        }

        let _ = self.job_tx.send(BroadcastWork { clean_jobs });
        Ok(())
    }

    pub async fn handle_submit_share(
        &self,
        worker_id: &str,
        job_id: &str,
        nonce: u64,
        reported_hps: u64,
    ) -> ShareSubmitOutcome {
        let now_secs = now_unix_secs();

        // 1. Validate worker, nonce slice, and duplicate nonce against matching job.
        let (worker, header, seed, block_snapshot, is_superseded) = {
            let mut guard = self.inner.lock().unwrap();
            let Some(w) = guard.workers.get_mut(worker_id) else {
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: self.config.min_share_diff,
                    account: MinerAccount::default(),
                    reason: Some("unknown worker session".into()),
                };
            };
            w.reported_hps = reported_hps;
            let (ns, ne) = w.nonce_range();
            let worker_snap = w.clone();

            if nonce < ns || nonce > ne {
                let addr = worker_snap.address.clone();
                drop(guard);
                let acct = self
                    .ledger
                    .record_rejected_share(&addr, &worker_snap.worker_name, now_secs)
                    .unwrap_or_default();
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker_snap.share_difficulty,
                    account: acct,
                    reason: Some("nonce outside assigned worker slice".into()),
                };
            }

            let Some(job) = guard.recent_jobs.iter_mut().find(|j| {
                j.job_id == job_id
                    && j.superseded_at
                        .is_none_or(|t| t.elapsed() <= Duration::from_secs(2))
            }) else {
                let addr = worker_snap.address.clone();
                drop(guard);
                let acct = self
                    .ledger
                    .record_rejected_share(&addr, &worker_snap.worker_name, now_secs)
                    .unwrap_or_default();
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker_snap.share_difficulty,
                    account: acct,
                    reason: Some("stale or unknown job_id".into()),
                };
            };

            let is_superseded = job.superseded_at.is_some();

            if !job.seen_nonces.insert(nonce) {
                let addr = worker_snap.address.clone();
                drop(guard);
                let acct = self
                    .ledger
                    .record_rejected_share(&addr, &worker_snap.worker_name, now_secs)
                    .unwrap_or_default();
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker_snap.share_difficulty,
                    account: acct,
                    reason: Some("duplicate share".into()),
                };
            }

            let mut hdr = job.block.header.clone();
            hdr.nonce = nonce;
            (worker_snap, hdr, job.seed, job.block.clone(), is_superseded)
        };

        // 2. Verify RandomX PoW hash in Light mode behind bounded semaphore.
        let _permit = self.verify_sem.acquire().await.unwrap();
        let eng = Arc::clone(&self.rx_engine);
        let hdr_check = header.clone();
        let hash_res = tokio::task::spawn_blocking(move || {
            let mut rx = eng.lock().unwrap();
            rx.hash_header(seed, &hdr_check)
        })
        .await;
        drop(_permit);

        let hash = match hash_res {
            Ok(Ok(h)) => h,
            Ok(Err(e)) => {
                let acct = self
                    .ledger
                    .record_rejected_share(&worker.address, &worker.worker_name, now_secs)
                    .unwrap_or_default();
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker.share_difficulty,
                    account: acct,
                    reason: Some(format!("RandomX verify error: {e}")),
                };
            }
            Err(e) => {
                let acct = self
                    .ledger
                    .record_rejected_share(&worker.address, &worker.worker_name, now_secs)
                    .unwrap_or_default();
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker.share_difficulty,
                    account: acct,
                    reason: Some(format!("verify task panicked: {e}")),
                };
            }
        };

        let cur_target = match effective_share_target(worker.share_difficulty, header.target_bits) {
            Ok(t) => t,
            Err(e) => {
                let acct = self
                    .ledger
                    .record_rejected_share(&worker.address, &worker.worker_name, now_secs)
                    .unwrap_or_default();
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker.share_difficulty,
                    account: acct,
                    reason: Some(e.to_string()),
                };
            }
        };

        let hash_val = U256::from_be_bytes(&hash);
        let credited_diff = if hash_val <= cur_target {
            worker.share_difficulty
        } else if worker.diff_changed_at.elapsed() <= Duration::from_secs(10)
            && worker.prev_share_difficulty < worker.share_difficulty
        {
            match effective_share_target(worker.prev_share_difficulty, header.target_bits) {
                Ok(grace_target) if hash_val <= grace_target => worker.prev_share_difficulty,
                _ => {
                    let acct = self
                        .ledger
                        .record_rejected_share(&worker.address, &worker.worker_name, now_secs)
                        .unwrap_or_default();
                    return ShareSubmitOutcome {
                        accepted: false,
                        block_found: false,
                        share_difficulty: worker.share_difficulty,
                        account: acct,
                        reason: Some("low difficulty share (above target)".into()),
                    };
                }
            }
        } else {
            let acct = self
                .ledger
                .record_rejected_share(&worker.address, &worker.worker_name, now_secs)
                .unwrap_or_default();
            return ShareSubmitOutcome {
                accepted: false,
                block_found: false,
                share_difficulty: worker.share_difficulty,
                account: acct,
                reason: Some("low difficulty share (above target)".into()),
            };
        };

        let roll_diff = hash_difficulty_approx(&hash);
        let block_height = block_snapshot
            .transactions
            .first()
            .and_then(|t| t.coinbase_height)
            .unwrap_or(0);

        // 3. Persist valid share & adapt worker VarDiff (retry once; fail closed if persistence fails).
        let record_share = || {
            self.ledger.record_accepted_share(
                &worker.address,
                &worker.worker_name,
                &worker.agent,
                credited_diff,
                roll_diff,
                block_height,
                now_secs,
                self.config.pplns_shares,
            )
        };
        let acct = match record_share().or_else(|_| record_share()) {
            Ok(acct) => acct,
            Err(e) => {
                eprintln!(
                    "[pool] failed to record accepted share for {}: {e}",
                    worker.address
                );
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker.share_difficulty,
                    account: MinerAccount::default(),
                    reason: Some("share could not be recorded, retry".into()),
                };
            }
        };

        let (next_diff, round_work_snap, sample_to_persist) = {
            let mut guard = self.inner.lock().unwrap();
            guard.round_shares = guard.round_shares.saturating_add(1);
            guard.pool_round_shares = guard.pool_round_shares.saturating_add(1);
            guard.pool_round_work = guard.pool_round_work.saturating_add(credited_diff.max(1));
            guard.recent_shares.push_back((now_secs, credited_diff));
            let cutoff = now_secs.saturating_sub(3_600);
            while guard.recent_shares.len() > 16_384
                || guard
                    .recent_shares
                    .front()
                    .is_some_and(|(ts, _)| *ts < cutoff)
            {
                guard.recent_shares.pop_front();
            }

            let target_secs = self.config.target_share_secs.max(5) as f64;
            let min_d = self.config.min_share_diff.max(1);
            let nd = if let Some(w) = guard.workers.get_mut(worker_id) {
                w.last_share_at = Instant::now();
                w.round_best_diff = w.round_best_diff.max(roll_diff);
                w.window_shares += 1;
                let elapsed = w.window_started.elapsed().as_secs_f64();
                let avg_secs = elapsed / (w.window_shares as f64);
                let fast_flood =
                    w.window_shares >= 4 && elapsed >= 2.0 && avg_secs < target_secs * 0.35;
                let normal_retarget = (w.window_shares >= 4 && elapsed >= 12.0)
                    || (w.window_shares >= 1 && elapsed >= target_secs * 2.0);
                if fast_flood || normal_retarget {
                    let max_step = if fast_flood { 8.0 } else { 2.0 };
                    let ratio = (target_secs / avg_secs.max(0.05)).clamp(0.5, max_step);
                    let updated = ((w.share_difficulty as f64) * ratio).round() as u64;
                    let new_diff = updated.max(min_d);
                    if new_diff != w.share_difficulty {
                        w.prev_share_difficulty = w.share_difficulty;
                        w.share_difficulty = new_diff;
                        w.diff_changed_at = Instant::now();
                    }
                    w.window_shares = 0;
                    w.window_started = Instant::now();
                }
                w.share_difficulty
            } else {
                worker.share_difficulty
            };
            let sample =
                guard.record_history_sample_if_due(now_secs, self.params.target_block_time_secs);
            (nd, guard.pool_round_work, sample)
        };
        self.persist_history_sample_outside_lock(sample_to_persist, now_secs);

        // 4. Did this share ALSO beat the full network block target? Submit immediately!
        let mut block_found = false;
        if !is_superseded && hash_meets_target(&hash, header.target_bits).unwrap_or(false) {
            let mut full_block = block_snapshot;
            full_block.header.nonce = nonce;
            let raw_hex = hex::encode(full_block.to_bytes());
            let expected_work = work_from_bits(header.target_bits)
                .map(|u| u256_to_f64(&u).round().clamp(1.0, u64::MAX as f64) as u64)
                .unwrap_or(0);
            match self
                .node_rpc_call("submit_block", serde_json::json!({ "block_hex": raw_hex }))
                .await
            {
                Ok(resp) => {
                    let h_accepted = resp["height"].as_u64().unwrap_or(block_height);
                    let bhash = resp["hash"]
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| hex::encode(full_block.header.block_hash()));
                    let reward = full_block
                        .transactions
                        .first()
                        .and_then(|tx| tx.outputs.first())
                        .map(|o| o.amount)
                        .unwrap_or(BLOCK_REWARD);

                    let window_work = self.config.pplns_window_work(expected_work);
                    let mut recorded = false;
                    for _ in 0..3 {
                        match self.ledger.record_found_block(
                            h_accepted,
                            &bhash,
                            reward,
                            &worker.address,
                            &worker.worker_name,
                            now_secs,
                            self.config.pplns_shares,
                            window_work,
                            round_work_snap,
                            expected_work,
                            self.config.fee_bps,
                        ) {
                            Ok(_) => {
                                recorded = true;
                                break;
                            }
                            Err(e) => eprintln!(
                                "[pool] CRITICAL failed to record found block {bhash} at {h_accepted}: {e}"
                            ),
                        }
                    }
                    if !recorded {
                        eprintln!(
                            "[pool] CRITICAL block {bhash} at height {h_accepted} was accepted by the node but is NOT in the ledger; credit it manually"
                        );
                    }
                    {
                        let mut guard = self.inner.lock().unwrap();
                        guard.pool_round_shares = 0;
                        guard.pool_round_work = 0;
                    }
                    block_found = true;

                    // Rotate pool wallet receive address after accepted block.
                    let _ = self.rotate_pool_address().await;
                    let _ = self.refresh_template(true).await;
                }
                Err(e) => {
                    eprintln!("[pool] block candidate rejected at height {block_height}: {e}");
                }
            }
        }

        ShareSubmitOutcome {
            accepted: true,
            block_found,
            share_difficulty: next_diff,
            account: acct,
            reason: None,
        }
    }

    async fn rotate_pool_address(&self) -> Result<(), String> {
        let used = self.fetch_wallet_used_addresses().await.unwrap_or_default();
        let mut guard = self.pool_wallet.lock().unwrap();
        let pass = guard.passphrase.clone();
        let path = guard.path.clone();
        let next_rec = guard
            .wallet
            .try_next_unused_receive_address(|h| used.contains(h))
            .map_err(|e| e.to_string())?;
        let h = next_rec.addr_hash().map_err(|e| e.to_string())?;
        let addr = format_network_address(1, &h, self.config.network);
        guard
            .wallet
            .save_with_passphrase(&path, pass.as_deref())
            .map_err(|e| e.to_string())?;
        guard.current_mining_address = addr;
        Ok(())
    }

    async fn fetch_wallet_used_addresses(&self) -> Result<HashSet<Hash32>, String> {
        let hashes_hex: Vec<String> = {
            let guard = self.pool_wallet.lock().unwrap();
            guard
                .wallet
                .keys
                .iter()
                .filter_map(|k| k.addr_hash().ok().map(hex::encode))
                .collect()
        };
        let mut used = HashSet::new();
        for chunk in hashes_hex.chunks(MAX_ADDR_HASH_FILTER) {
            if let Ok(val) = self
                .node_rpc_call(
                    "seen_addresses",
                    serde_json::json!({ "addr_hashes": chunk }),
                )
                .await
            {
                if let Ok(list) = serde_json::from_value::<Vec<String>>(val) {
                    for s in list {
                        if let Ok(raw) = hex::decode(&s) {
                            if let Ok(arr) = <[u8; 32]>::try_from(raw.as_slice()) {
                                used.insert(arr);
                            }
                        }
                    }
                }
            }
        }
        Ok(used)
    }

    pub fn stats_snapshot(&self) -> PoolStatsResponse {
        let now_secs = now_unix_secs();

        let (
            height,
            bits,
            round_shares,
            pool_round_shares,
            pool_round_work,
            workers,
            hps_10m,
            hps_1h,
            history,
            uptime_secs,
            pool_started_at,
            net_peers,
            net_mempool_txs,
            net_mempool_bytes,
            net_mempool_med_fee,
            net_reward_gr,
            net_supply_gr,
            net_avg_blk_time,
            net_hps,
            net_last_blk_ts,
        ) = {
            let guard = self.inner.lock().unwrap();
            let (h10, h1h) = guard.compute_hashrates(now_secs);
            let workers_list: Vec<ConnectedWorker> = guard.workers.values().cloned().collect();
            (
                guard.chain_height,
                guard.chain_target_bits,
                guard.round_shares,
                guard.pool_round_shares,
                guard.pool_round_work,
                workers_list,
                h10,
                h1h,
                guard.hashrate_history.iter().cloned().collect::<Vec<_>>(),
                guard.effective_uptime_secs(now_secs),
                guard.pool_created_at_unix,
                guard.network.connected_peers,
                guard.network.mempool_txs,
                guard.network.mempool_bytes,
                guard.network.mempool_median_fee_per_byte,
                guard.network.block_reward_grains,
                guard.network.circulating_supply_grains,
                guard.network.avg_block_time_secs,
                guard.network.network_hashrate_hps,
                guard.network.last_block_timestamp,
            )
        };

        let unique_miners: HashSet<&str> = workers.iter().map(|w| w.address.as_str()).collect();
        let active_workers_count = workers.len();

        // Group active fleet by client agent (`scruple-gui`, `scruple-cli`, `scruple-android`, ...).
        let mut agent_map: BTreeMap<String, ClientAgentSummaryDto> = BTreeMap::new();
        for w in &workers {
            let agent = sanitize_agent(&w.agent);
            let entry = agent_map
                .entry(agent.clone())
                .or_insert(ClientAgentSummaryDto {
                    agent,
                    workers: 0,
                    hashrate_hps: 0,
                    best_difficulty: 0,
                });
            entry.workers = entry.workers.saturating_add(1);
            entry.hashrate_hps = entry.hashrate_hps.saturating_add(w.reported_hps);
            entry.best_difficulty = entry.best_difficulty.max(w.round_best_diff);
        }
        let mut client_agents: Vec<ClientAgentSummaryDto> = agent_map.into_values().collect();
        client_agents.sort_by(|a, b| {
            b.workers
                .cmp(&a.workers)
                .then_with(|| b.hashrate_hps.cmp(&a.hashrate_hps))
                .then_with(|| a.agent.cmp(&b.agent))
        });

        let active_worker_list: Vec<WorkerSummaryDto> = if self.config.expose_public_miners {
            workers
                .iter()
                .map(|w| WorkerSummaryDto {
                    worker_id: w.worker_id.clone(),
                    address_short: short_addr(&w.address),
                    worker_name: w.worker_name.clone(),
                    agent: sanitize_agent(&w.agent),
                    reported_hps: w.reported_hps,
                    share_difficulty: w.share_difficulty,
                    best_difficulty: w.round_best_diff,
                    connected_secs: w.connected_at.elapsed().as_secs(),
                })
                .collect()
        } else {
            Vec::new()
        };

        let blocks = self.ledger.list_blocks().unwrap_or_default();
        let blocks_confirmed = blocks
            .iter()
            .filter(|b| b.status == BlockStatus::Confirmed)
            .count();
        let immature_blocks = blocks
            .iter()
            .filter(|b| b.status == BlockStatus::Immature && !b.settled)
            .count();
        let immature_grains: u64 = blocks
            .iter()
            .filter(|b| b.status == BlockStatus::Immature && !b.settled)
            .map(|b| b.reward_grains)
            .fold(0u64, u64::saturating_add);

        let mut miners = self.ledger.list_miners().unwrap_or_default();
        let total_paid_grains: u64 = miners
            .iter()
            .map(|m| m.paid_grains)
            .fold(0u64, u64::saturating_add);
        let in_flight_pending_grains: u64 = self
            .ledger
            .list_pending_payouts()
            .unwrap_or_default()
            .into_iter()
            .flat_map(|p| {
                p.debits_and_payouts
                    .into_iter()
                    .map(|(_, _, paid_net)| paid_net)
            })
            .fold(0u64, u64::saturating_add);
        let total_pending_grains: u64 = miners
            .iter()
            .map(|m| m.pending_grains)
            .fold(0u64, u64::saturating_add)
            .saturating_add(in_flight_pending_grains);
        let pending_miners_count = miners.iter().filter(|m| m.pending_grains > 0).count();
        miners.sort_by(|a, b| {
            b.best_difficulty
                .cmp(&a.best_difficulty)
                .then_with(|| b.accepted_shares.cmp(&a.accepted_shares))
        });

        let high_scores: Vec<HighScoreDto> = miners
            .iter()
            .filter(|m| m.best_difficulty > 0)
            .take(20)
            .enumerate()
            .map(|(idx, m)| HighScoreDto {
                rank: idx + 1,
                best_difficulty: m.best_difficulty,
                agent: if m.best_difficulty_agent.trim().is_empty() {
                    "scruple".to_owned()
                } else {
                    m.best_difficulty_agent.clone()
                },
                timestamp: if m.best_difficulty_at > 0 {
                    m.best_difficulty_at
                } else {
                    m.last_seen
                },
            })
            .collect();

        let top_miners = if self.config.expose_public_miners {
            let mut pub_miners = miners;
            for m in &mut pub_miners {
                m.address = short_addr(&m.address);
            }
            pub_miners.truncate(20);
            pub_miners
        } else {
            Vec::new()
        };

        let net_diff_hashes = work_from_bits(bits).map(|w| u256_to_f64(&w)).unwrap_or(0.0);
        let current_effort_pct = if net_diff_hashes > 0.0 {
            (pool_round_work as f64 / net_diff_hashes) * 100.0
        } else {
            0.0
        };
        let eff_net_hps = if net_hps > 0 {
            net_hps
        } else if net_diff_hashes > 0.0 && self.params.target_block_time_secs > 0 {
            (net_diff_hashes / (self.params.target_block_time_secs as f64))
                .round()
                .max(0.0) as u64
        } else {
            0
        };
        let pool_network_share_pct = if eff_net_hps > 0 && hps_10m > 0 {
            ((hps_10m as f64 / eff_net_hps as f64) * 100.0).min(100.0)
        } else {
            0.0
        };
        let expected_block_eta_secs = if hps_10m > 0 && net_diff_hashes > 0.0 {
            (net_diff_hashes / (hps_10m as f64))
                .round()
                .min(u64::MAX as f64) as u64
        } else {
            0
        };
        let (randomx_epoch, randomx_blocks_until_rotation, randomx_epoch_progress_pct) =
            compute_randomx_epoch(height);

        PoolStatsResponse {
            protocol: PROTOCOL_VERSION.to_string(),
            pool_name: self.config.pool_name.clone(),
            network: format!("{:?}", self.params.network).to_lowercase(),
            fee_bps: self.config.fee_bps,
            fee_address: if self.config.expose_public_miners {
                self.active_fee_address()
            } else {
                None
            },
            coinbase_maturity: self.params.coinbase_maturity,
            min_payout_grains: self.config.min_payout_grains,
            height,
            network_target_bits: format!("0x{bits:08x}"),
            active_workers: active_workers_count,
            unique_miners_connected: unique_miners.len(),
            pool_hashrate_hps: hps_10m,
            pool_hashrate_1h_hps: hps_1h,
            uptime_secs,
            session_uptime_secs: now_secs.saturating_sub(self.started_at_unix),
            pool_started_at,
            round_shares,
            pool_round_shares,
            pool_round_work,
            current_effort_pct,
            network_difficulty_hashes: net_diff_hashes,
            network_hashrate_hps: eff_net_hps,
            pool_network_share_pct,
            expected_block_eta_secs,
            avg_block_time_secs: net_avg_blk_time,
            target_block_time_secs: self.params.target_block_time_secs,
            last_block_timestamp: net_last_blk_ts,
            block_reward_grains: net_reward_gr,
            circulating_supply_grains: net_supply_gr,
            connected_peers: net_peers,
            mempool_txs: net_mempool_txs,
            mempool_bytes: net_mempool_bytes,
            mempool_median_fee_per_byte: net_mempool_med_fee,
            randomx_epoch,
            randomx_blocks_until_rotation,
            randomx_epoch_progress_pct,
            blocks_found: blocks.len(),
            blocks_confirmed,
            immature_blocks,
            immature_grains,
            total_paid_grains,
            total_pending_grains,
            pending_miners_count,
            top_miners,
            active_worker_list,
            client_agents,
            high_scores,
            hashrate_history: history,
        }
    }

    pub fn lookup_miner(&self, address: &str) -> MinerLookupResponse {
        let Ok(canon) = canonicalize_pool_address(address, self.config.network) else {
            return MinerLookupResponse {
                found: false,
                account: MinerAccount::default(),
                active_workers: Vec::new(),
                worker_totals: Vec::new(),
                estimated_pplns_share_pct: 0.0,
                estimated_next_block_grains: 0,
            };
        };

        let acct = self
            .ledger
            .get_miner(&canon)
            .ok()
            .flatten()
            .unwrap_or_else(|| MinerAccount {
                address: canon.clone(),
                ..MinerAccount::default()
            });
        let found = acct.accepted_shares > 0
            || acct.pending_grains > 0
            || acct.paid_grains > 0
            || acct.blocks_found > 0;

        let (active_workers, miner_hps, pool_hps): (Vec<WorkerSummaryDto>, u64, u64) = {
            let guard = self.inner.lock().unwrap();
            let list: Vec<WorkerSummaryDto> = guard
                .workers
                .values()
                .filter(|w| w.address == canon)
                .map(|w| WorkerSummaryDto {
                    worker_id: w.worker_id.clone(),
                    address_short: short_addr(&w.address),
                    worker_name: w.worker_name.clone(),
                    agent: sanitize_agent(&w.agent),
                    reported_hps: w.reported_hps,
                    share_difficulty: w.share_difficulty,
                    best_difficulty: w.round_best_diff,
                    connected_secs: w.connected_at.elapsed().as_secs(),
                })
                .collect();
            let mh: u64 = list.iter().map(|w| w.reported_hps).sum();
            let ph: u64 = guard.workers.values().map(|w| w.reported_hps).sum();
            (list, mh, ph)
        };

        let window_work = {
            let bits = self.inner.lock().unwrap().chain_target_bits;
            let expected = work_from_bits(bits)
                .map(|u| u256_to_f64(&u).round().clamp(1.0, u64::MAX as f64) as u64)
                .unwrap_or(0);
            self.config.pplns_window_work(expected)
        };
        let (miner_w, total_w) = self
            .ledger
            .current_pplns_share_for_address(&canon, self.config.pplns_shares, window_work)
            .unwrap_or((0, 0));
        let share_frac = if total_w > 0 {
            (miner_w as f64) / (total_w as f64)
        } else if pool_hps > 0 && miner_hps > 0 {
            (miner_hps as f64) / (pool_hps as f64)
        } else {
            0.0
        };
        let eff_fee_bps = if self.active_fee_address().is_some() {
            u64::from(self.config.fee_bps.min(5_000))
        } else {
            0
        };
        let distributable =
            BLOCK_REWARD.saturating_sub(BLOCK_REWARD.saturating_mul(eff_fee_bps) / 10_000);
        let estimated_pplns_share_pct = (share_frac * 100.0).clamp(0.0, 100.0);
        let estimated_next_block_grains = ((distributable as f64) * share_frac)
            .round()
            .clamp(0.0, distributable as f64) as u64;

        let online_names: HashSet<String> = active_workers
            .iter()
            .map(|w| crate::ledger::sanitize_worker_name(&w.worker_name))
            .collect();
        let mut worker_totals: Vec<WorkerTotalsDto> = self
            .ledger
            .worker_stats_for(&canon)
            .unwrap_or_default()
            .into_iter()
            .map(|(name, s)| WorkerTotalsDto {
                online: online_names.contains(&name),
                worker_name: name,
                accepted_shares: s.accepted_shares,
                rejected_shares: s.rejected_shares,
                accepted_work: s.accepted_work,
                last_share_at: s.last_share_at,
            })
            .collect();
        worker_totals.sort_by(|a, b| {
            b.online
                .cmp(&a.online)
                .then(b.accepted_shares.cmp(&a.accepted_shares))
                .then(a.worker_name.cmp(&b.worker_name))
        });

        MinerLookupResponse {
            found: found || !active_workers.is_empty() || !worker_totals.is_empty(),
            account: acct,
            active_workers,
            worker_totals,
            estimated_pplns_share_pct,
            estimated_next_block_grains,
        }
    }

    pub fn recent_blocks(&self, limit: usize) -> Vec<PoolBlockRecord> {
        let mut out = self.ledger.list_blocks().unwrap_or_default();
        out.truncate(limit);
        for b in &mut out {
            if self.config.expose_public_miners {
                b.finder_address = short_addr(&b.finder_address);
            } else {
                b.finder_address = String::new();
                b.finder_worker = String::new();
            }
            b.pplns_weights = BTreeMap::new();
        }
        out
    }

    pub fn recent_payouts(&self, limit: usize) -> Vec<PayoutRecord> {
        let mut out = self.ledger.list_payouts(limit).unwrap_or_default();
        for p in &mut out {
            if p.recipient_count == 0 {
                p.recipient_count = p.recipients.len();
            }
            if self.config.expose_public_miners {
                for (addr, _) in &mut p.recipients {
                    *addr = short_addr(addr);
                }
            } else {
                p.recipients.clear();
            }
        }
        out
    }

    pub fn history_snapshot(&self) -> PoolHistoryResponse {
        let now_secs = now_unix_secs();
        let cutoff_24h = now_secs.saturating_sub(86_400);
        let cutoff_7d = now_secs.saturating_sub(7 * 86_400);

        let (pool_started_at, uptime_secs, mem_history) = {
            let guard = self.inner.lock().unwrap();
            (
                guard.pool_created_at_unix,
                guard.effective_uptime_secs(now_secs),
                guard.hashrate_history.iter().cloned().collect::<Vec<_>>(),
            )
        };

        let disk_1m: Vec<HashratePointDto> = self
            .ledger
            .load_history_1m_since(cutoff_7d)
            .unwrap_or_default()
            .into_iter()
            .map(|p| HashratePointDto {
                timestamp: p.timestamp,
                hashrate_hps: p.hashrate_hps,
                active_workers: p.active_workers,
                network_hashrate_hps: p.network_hashrate_hps,
            })
            .collect();

        let raw_1h: Vec<HashratePointDto> = self
            .ledger
            .load_history_1h_since(0)
            .unwrap_or_default()
            .into_iter()
            .map(|p| HashratePointDto {
                timestamp: p.timestamp,
                hashrate_hps: p.hashrate_hps,
                active_workers: p.active_workers,
                network_hashrate_hps: p.network_hashrate_hps,
            })
            .collect();

        // Merge disk 1m + in-memory 1m tail for freshest window.
        let mut merged_1m = disk_1m;
        if let Some(last_ts) = merged_1m.last().map(|p| p.timestamp) {
            for p in mem_history {
                if p.timestamp > last_ts {
                    merged_1m.push(p);
                }
            }
        } else {
            merged_1m = mem_history;
        }

        let mut h_24h: Vec<HashratePointDto> = merged_1m
            .iter()
            .filter(|p| p.timestamp >= cutoff_24h)
            .cloned()
            .collect();
        if h_24h.len() < 2 {
            let h1_24h: Vec<HashratePointDto> = raw_1h
                .iter()
                .filter(|p| p.timestamp >= cutoff_24h)
                .cloned()
                .collect();
            if h1_24h.len() > h_24h.len() {
                h_24h = h1_24h;
            }
        }

        let earliest_1m = merged_1m.first().map(|p| p.timestamp).unwrap_or(u64::MAX);
        let mut h_7d: Vec<HashratePointDto> = raw_1h
            .iter()
            .filter(|p| p.timestamp >= cutoff_7d && p.timestamp < earliest_1m)
            .cloned()
            .collect();
        h_7d.extend(merged_1m.iter().cloned());

        let mut h_all: Vec<HashratePointDto> = raw_1h
            .iter()
            .filter(|p| p.timestamp < earliest_1m)
            .cloned()
            .collect();
        h_all.extend(merged_1m.iter().cloned());

        let blocks = self.ledger.list_blocks().unwrap_or_default();
        let total_blocks_found = blocks.len();
        let total_blocks_confirmed = blocks
            .iter()
            .filter(|b| b.status == BlockStatus::Confirmed)
            .count();

        let payouts = self.ledger.list_all_payouts().unwrap_or_default();
        let total_paid_grains: u64 = self
            .ledger
            .list_miners()
            .unwrap_or_default()
            .into_iter()
            .map(|m| m.paid_grains)
            .sum();

        let effort_vals: Vec<f64> = blocks
            .iter()
            .filter(|b| b.effort_pct.is_finite() && b.effort_pct > 0.0)
            .map(|b| b.effort_pct)
            .collect();
        let avg_effort_pct = if effort_vals.is_empty() {
            0.0
        } else {
            effort_vals.iter().sum::<f64>() / (effort_vals.len() as f64)
        };

        #[derive(Default)]
        struct DayAcc {
            blocks_found: usize,
            blocks_confirmed: usize,
            paid_grains: u64,
            sum_pool_hps: u128,
            sum_net_hps: u128,
            hps_samples: u64,
            sum_effort: f64,
            effort_samples: usize,
        }
        let mut by_day: BTreeMap<u64, DayAcc> = BTreeMap::new();
        for b in &blocks {
            if b.timestamp == 0 {
                continue;
            }
            let day = (b.timestamp / 86_400) * 86_400;
            let acc = by_day.entry(day).or_default();
            acc.blocks_found = acc.blocks_found.saturating_add(1);
            if b.status == BlockStatus::Confirmed {
                acc.blocks_confirmed = acc.blocks_confirmed.saturating_add(1);
            }
            if b.effort_pct.is_finite() && b.effort_pct > 0.0 {
                acc.sum_effort += b.effort_pct;
                acc.effort_samples = acc.effort_samples.saturating_add(1);
            }
        }
        for py in &payouts {
            if py.timestamp == 0 {
                continue;
            }
            let day = (py.timestamp / 86_400) * 86_400;
            let acc = by_day.entry(day).or_default();
            acc.paid_grains = acc.paid_grains.saturating_add(py.total_grains);
        }
        for pt in &raw_1h {
            if pt.timestamp == 0 {
                continue;
            }
            let day = (pt.timestamp / 86_400) * 86_400;
            let acc = by_day.entry(day).or_default();
            acc.sum_pool_hps = acc.sum_pool_hps.saturating_add(u128::from(pt.hashrate_hps));
            acc.sum_net_hps = acc
                .sum_net_hps
                .saturating_add(u128::from(pt.network_hashrate_hps));
            acc.hps_samples = acc.hps_samples.saturating_add(1);
        }

        let daily: Vec<DailyPoolRollupDto> = by_day
            .into_iter()
            .map(|(day_unix, acc)| DailyPoolRollupDto {
                day_unix,
                blocks_found: acc.blocks_found,
                blocks_confirmed: acc.blocks_confirmed,
                paid_grains: acc.paid_grains,
                avg_pool_hps: if acc.hps_samples > 0 {
                    (acc.sum_pool_hps / u128::from(acc.hps_samples)).min(u128::from(u64::MAX))
                        as u64
                } else {
                    0
                },
                avg_net_hps: if acc.hps_samples > 0 {
                    (acc.sum_net_hps / u128::from(acc.hps_samples)).min(u128::from(u64::MAX)) as u64
                } else {
                    0
                },
                avg_effort_pct: if acc.effort_samples > 0 {
                    acc.sum_effort / (acc.effort_samples as f64)
                } else {
                    0.0
                },
            })
            .collect();

        PoolHistoryResponse {
            pool_started_at,
            uptime_secs,
            session_uptime_secs: now_secs.saturating_sub(self.started_at_unix),
            total_blocks_found,
            total_blocks_confirmed,
            total_paid_grains,
            avg_effort_pct,
            history_24h: downsample_history_points(h_24h, 360),
            history_7d: downsample_history_points(h_7d, 360),
            history_all: downsample_history_points(h_all, 360),
            daily,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn canonicalize_and_lookup_miner_resolves_legacy_and_bech32m_equally() {
        let dir = std::env::temp_dir().join(format!(
            "scruple_coord_canon_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let hash = [0x22u8; 32];
        let legacy = format!("xsl1:{}", hex::encode(hash));
        let bech = format_address_bech32m(Network::Mainnet, 1, &hash);

        assert_eq!(
            canonicalize_pool_address(&format!("  {legacy}  "), Network::Mainnet).unwrap(),
            bech
        );
        assert_eq!(
            canonicalize_pool_address(&bech, Network::Mainnet).unwrap(),
            bech
        );

        let mut cfg = PoolConfig::try_parse_from(["scruple-pool", "--network", "mainnet"]).unwrap();
        cfg.data_dir = dir.clone();
        cfg.fee_address = Some(legacy.clone());

        let coord = PoolCoordinator::open(cfg).unwrap();
        assert_eq!(coord.active_fee_address().as_deref(), Some(bech.as_str()));

        let w = coord.register_worker(legacy.clone(), "rig1".into(), "scruple-cli".into(), 1200);
        assert_eq!(w.address, bech);
        coord
            .ledger
            .record_accepted_share(&bech, "rig1", "scruple-cli", 500, 500, 1, 2000, 100)
            .unwrap();

        let from_legacy = coord.lookup_miner(&legacy);
        let from_bech = coord.lookup_miner(&bech);
        assert!(from_legacy.found);
        assert_eq!(from_legacy.account.address, bech);
        assert_eq!(from_legacy.account.accepted_shares, 1);
        assert_eq!(from_bech.account.address, bech);
        assert_eq!(from_bech.account.accepted_shares, 1);
        assert_eq!(from_legacy.active_workers.len(), 1);
        assert_eq!(from_bech.active_workers.len(), 1);
        assert_eq!(from_bech.worker_totals.len(), 1);
        assert_eq!(from_bech.worker_totals[0].worker_name, "rig1");
        assert_eq!(from_bech.worker_totals[0].accepted_shares, 1);
        assert!(from_bech.worker_totals[0].online);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn seed_history_import_and_history_snapshot_daily_rollups() {
        let dir = std::env::temp_dir().join(format!(
            "scruple_coord_seed_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let now = now_unix_secs();
        let t1 = ((now - 7200) / 60) * 60;
        let t2 = ((now - 3600) / 60) * 60;
        let seed_json = serde_json::json!({
            "uptime_secs": 273_973,
            "network_hashrate_hps": 5_000_000,
            "hashrate_history": [
                { "timestamp": t1, "hashrate_hps": 200_000, "active_workers": 20 },
                { "timestamp": t2, "hashrate_hps": 240_000, "active_workers": 25 }
            ]
        });
        std::fs::write(
            dir.join("seed-history.json"),
            serde_json::to_vec(&seed_json).unwrap(),
        )
        .unwrap();

        let mut cfg = PoolConfig::try_parse_from(["scruple-pool", "--network", "mainnet"]).unwrap();
        cfg.data_dir = dir.clone();

        let coord = PoolCoordinator::open(cfg.clone()).unwrap();
        assert!(!dir.join("seed-history.json").exists());
        assert!(dir.join("seed-history.imported.json").exists());

        let st = coord.stats_snapshot();
        assert!(st.uptime_secs >= 273_973);
        assert_eq!(st.hashrate_history.len(), 2);
        assert_eq!(st.hashrate_history[0].hashrate_hps, 200_000);
        assert_eq!(st.hashrate_history[1].network_hashrate_hps, 5_000_000);

        let hist = coord.history_snapshot();
        assert_eq!(hist.history_24h.len(), 2);
        assert!(!hist.daily.is_empty());

        drop(coord);
        // Re-opening preserves uptime + history from pool.redb without seed-history.json.
        let coord2 = PoolCoordinator::open(cfg).unwrap();
        let st2 = coord2.stats_snapshot();
        assert!(st2.uptime_secs >= st.uptime_secs);
        assert_eq!(st2.hashrate_history.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stats_snapshot_reports_waiting_and_immature_balances() {
        let dir = std::env::temp_dir().join(format!(
            "scruple_coord_pending_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut cfg = PoolConfig::try_parse_from(["scruple-pool", "--network", "mainnet"]).unwrap();
        cfg.data_dir = dir.clone();
        assert_eq!(cfg.min_payout_grains, 10_000_000);

        let coord = PoolCoordinator::open(cfg).unwrap();
        let addr_a = format_address_bech32m(Network::Mainnet, 1, &[0x11u8; 32]);
        let addr_b = format_address_bech32m(Network::Mainnet, 1, &[0x22u8; 32]);

        coord
            .ledger
            .record_accepted_share(&addr_a, "r1", "scruple", 300, 300, 1, 1000, 100)
            .unwrap();
        coord
            .ledger
            .record_accepted_share(&addr_b, "r2", "scruple", 700, 700, 1, 1001, 100)
            .unwrap();
        coord
            .ledger
            .record_found_block(
                10,
                "abcd10",
                100_000_000,
                &addr_a,
                "r1",
                1005,
                100,
                0,
                1000,
                1000,
                0,
            )
            .unwrap();

        let before = coord.stats_snapshot();
        assert_eq!(before.immature_blocks, 1);
        assert_eq!(before.immature_grains, 100_000_000);
        assert_eq!(before.total_pending_grains, 0);
        assert_eq!(before.pending_miners_count, 0);

        coord
            .ledger
            .settle_confirmed_block(10, "abcd10", 0, None)
            .unwrap();
        let after = coord.stats_snapshot();
        assert_eq!(after.immature_blocks, 0);
        assert_eq!(after.immature_grains, 0);
        assert_eq!(after.blocks_confirmed, 1);
        assert_eq!(after.total_pending_grains, 100_000_000);
        assert_eq!(after.pending_miners_count, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
