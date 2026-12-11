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
    aggregate_rates, aligned_window, downsample_history, history_bucket, series_start, sum_buckets,
    BlockStatus, HistorySample, MinerAccount, PayoutRecord, PoolBlockRecord, PoolLedger, RatePoint,
    WorkBucket, WORKER_WORK_RETENTION_SECS,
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
pub struct LeaderboardEntryDto {
    pub id: String,
    pub blocks_found: u64,
    pub hashrate_hps: u64,
    pub workers: usize,
    pub peak_hashrate_hps: u64,
    pub best_difficulty: u64,
    pub paid_grains: u64,
    pub hashrate_7d: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HashratePointDto {
    pub timestamp: u64,
    pub hashrate_hps: u64,
    pub active_workers: usize,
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
    pub total_paid_grains: u64,
    pub top_miners: Vec<MinerAccount>,
    pub active_worker_list: Vec<WorkerSummaryDto>,
    #[serde(default)]
    pub leaderboard: Vec<LeaderboardEntryDto>,
    #[serde(default)]
    pub hashrate_history: Vec<HashratePointDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHistoryDto {
    pub worker_name: String,
    pub points: Vec<RatePoint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MinerHistoryResponse {
    pub address: String,
    pub window_secs: u64,
    pub miner: Vec<RatePoint>,
    pub workers: Vec<WorkerHistoryDto>,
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
    sparkline_cache: Mutex<Option<(u64, HashMap<String, MinerSeries>)>>,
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
    recent_shares: VecDeque<(u64, u64)>, // (timestamp_secs, difficulty)
    hashrate_history: VecDeque<HashratePointDto>,
    last_history_sample_secs: u64,
    last_persisted_bucket: u64,
    network: NetworkPulseState,
}

impl CoordinatorInner {
    fn history_sample(&self, now_secs: u64) -> HistorySample {
        let (hps_10m, _) = self.compute_hashrates(now_secs);
        let miners: HashSet<&str> = self.workers.values().map(|w| w.address.as_str()).collect();
        HistorySample {
            timestamp: now_secs,
            pool_hps: hps_10m,
            network_hps: self.network.network_hashrate_hps,
            workers: self.workers.len() as u32,
            miners: miners.len() as u32,
        }
    }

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

    fn record_history_sample_if_due(&mut self, now_secs: u64) {
        if self.last_history_sample_secs != 0
            && now_secs < self.last_history_sample_secs.saturating_add(60)
        {
            return;
        }
        let (hps_10m, _) = self.compute_hashrates(now_secs);
        self.hashrate_history.push_back(HashratePointDto {
            timestamp: now_secs,
            hashrate_hps: hps_10m,
            active_workers: self.workers.len(),
        });
        while self.hashrate_history.len() > 1_440 {
            self.hashrate_history.pop_front();
        }
        self.last_history_sample_secs = now_secs;
    }
}

fn u256_to_f64(v: &U256) -> f64 {
    let mut acc = 0.0f64;
    for &b in &v.to_be_bytes() {
        acc = acc * 256.0 + (b as f64);
    }
    acc
}

const LEADERBOARD_SIZE: usize = 100;
const MINER_ID_CHARS: usize = 8;
const SPARKLINE_RANGE_SECS: u64 = 7 * 86_400;
const SPARKLINE_POINTS: usize = 56;
const SPARKLINE_CACHE_SECS: u64 = 300;
const PEAK_WINDOW_SECS: u64 = 600;

#[derive(Debug, Clone, Default)]
struct MinerSeries {
    points: Vec<u64>,
    peak: u64,
}

fn peak_rate(buckets: &[(u64, WorkBucket)], start: u64, now: u64) -> u64 {
    aggregate_rates(buckets, start, now, PEAK_WINDOW_SECS)
        .into_iter()
        .map(|p| p.hps)
        .max()
        .unwrap_or(0)
}

fn sparkline_points(buckets: &[(u64, WorkBucket)], start: u64, now: u64) -> Vec<u64> {
    let window = aligned_window(now.saturating_sub(start), SPARKLINE_POINTS);
    aggregate_rates(buckets, start, now, window)
        .into_iter()
        .map(|p| p.hps)
        .collect()
}

pub fn miner_public_id(address: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"scruple-pool-miner-id-v1\0");
    hasher.update(address.as_bytes());
    hex::encode(hasher.finalize().as_bytes())[..MINER_ID_CHARS].to_owned()
}

fn build_leaderboard(
    miners: &[MinerAccount],
    live_hps: &HashMap<&str, u64>,
    live_workers: &HashMap<&str, usize>,
    sparklines: &HashMap<String, MinerSeries>,
    size: usize,
) -> Vec<LeaderboardEntryDto> {
    let mut rows: Vec<LeaderboardEntryDto> = miners
        .iter()
        .map(|m| {
            let series = sparklines.get(&m.address).cloned().unwrap_or_default();
            let live = live_hps.get(m.address.as_str()).copied().unwrap_or(0);
            LeaderboardEntryDto {
                id: miner_public_id(&m.address),
                blocks_found: m.blocks_found,
                hashrate_hps: live,
                workers: live_workers.get(m.address.as_str()).copied().unwrap_or(0),
                peak_hashrate_hps: series.peak.max(live),
                best_difficulty: m.best_difficulty,
                paid_grains: m.paid_grains,
                hashrate_7d: series.points,
            }
        })
        .filter(|e| e.blocks_found > 0 || e.hashrate_hps > 0 || e.best_difficulty > 0)
        .collect();
    rows.sort_by(|a, b| {
        b.blocks_found
            .cmp(&a.blocks_found)
            .then(b.hashrate_hps.cmp(&a.hashrate_hps))
            .then(b.best_difficulty.cmp(&a.best_difficulty))
            .then_with(|| a.id.cmp(&b.id))
    });
    rows.truncate(size);
    rows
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
        let _ = ledger.prune_worker_work(
            now_unix_secs().saturating_sub(WORKER_WORK_RETENTION_SECS),
        );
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

        let (job_tx, _) = broadcast::channel(64);
        Ok(Arc::new(Self {
            config,
            params,
            ledger,
            pool_wallet: Arc::new(Mutex::new(wallet_state)),
            in_flight_outpoints: Arc::new(Mutex::new(HashSet::new())),
            job_tx,
            started_at_unix: now_unix_secs(),
            rpc_cookie_cache: Mutex::new(None),
            sparkline_cache: Mutex::new(None),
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
                recent_shares: VecDeque::with_capacity(2048),
                hashrate_history: VecDeque::with_capacity(256),
                last_history_sample_secs: 0,
                last_persisted_bucket: 0,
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

    pub fn try_acquire_ip_slot(&self, ip: &str) -> bool {
        let mut guard = self.inner.lock().unwrap();
        let cur = guard.ip_counts.get(ip).copied().unwrap_or(0);
        if cur >= self.config.max_conns_per_ip.max(1) {
            return false;
        }
        guard.ip_counts.insert(ip.to_owned(), cur + 1);
        true
    }

    pub fn release_ip_slot(&self, ip: &str) {
        let mut guard = self.inner.lock().unwrap();
        if let Some(c) = guard.ip_counts.get_mut(ip) {
            if *c <= 1 {
                guard.ip_counts.remove(ip);
            } else {
                *c -= 1;
            }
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

        let (prev_changed, stale_age, need_headers, need_mempool, due_sample) = {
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
            guard.record_history_sample_if_due(now_unix_secs());
            let now = now_unix_secs();
            let bucket = history_bucket(now);
            let due_sample = (bucket != guard.last_persisted_bucket
                && guard.network.network_hashrate_hps > 0)
                .then(|| guard.history_sample(now));
            if due_sample.is_some() {
                guard.last_persisted_bucket = bucket;
            }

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
            (pc, sa, need_hdr, need_mp, due_sample)
        };

        if let Some(sample) = due_sample {
            if let Err(e) = self.ledger.record_history_sample(sample) {
                eprintln!("[pool] failed to persist hashrate history: {e}");
            }
        }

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

        // 3. Persist valid share & adapt worker VarDiff.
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
                eprintln!("[pool] failed to record accepted share for {}: {e}", worker.address);
                return ShareSubmitOutcome {
                    accepted: false,
                    block_found: false,
                    share_difficulty: worker.share_difficulty,
                    account: MinerAccount::default(),
                    reason: Some("share could not be recorded, retry".into()),
                };
            }
        };

        let (next_diff, round_work_snap) = {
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
            guard.record_history_sample_if_due(now_secs);
            (nd, guard.pool_round_work)
        };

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

    fn miner_sparklines(&self, miners: &[MinerAccount]) -> HashMap<String, MinerSeries> {
        let now = now_unix_secs();
        {
            let cache = self.sparkline_cache.lock().unwrap();
            if let Some((at, map)) = cache.as_ref() {
                if now.saturating_sub(*at) < SPARKLINE_CACHE_SECS {
                    return map.clone();
                }
            }
        }
        let start = now.saturating_sub(SPARKLINE_RANGE_SECS);
        let map: HashMap<String, MinerSeries> = miners
            .iter()
            .map(|m| {
                let per_worker = self.ledger.worker_work_since(&m.address, start).unwrap_or_default();
                let all: Vec<Vec<(u64, WorkBucket)>> = per_worker.values().cloned().collect();
                let merged = sum_buckets(&all);
                let series = MinerSeries {
                    points: sparkline_points(&merged, start, now),
                    peak: peak_rate(&merged, start, now),
                };
                (m.address.clone(), series)
            })
            .collect();
        *self.sparkline_cache.lock().unwrap() = Some((now, map.clone()));
        map
    }

    pub fn miner_history(
        &self,
        address: &str,
        range_secs: u64,
        max_points: usize,
    ) -> Option<MinerHistoryResponse> {
        let canon = canonicalize_pool_address(address, self.config.network).ok()?;
        let now = now_unix_secs();
        let per_worker = self
            .ledger
            .worker_work_since(&canon, now.saturating_sub(range_secs))
            .unwrap_or_default();
        let start = series_start(&per_worker, now.saturating_sub(range_secs), now);
        let window = aligned_window(now.saturating_sub(start), max_points);
        let all: Vec<Vec<(u64, WorkBucket)>> = per_worker.values().cloned().collect();
        let miner = aggregate_rates(&sum_buckets(&all), start, now, window);
        let workers = per_worker
            .iter()
            .map(|(name, buckets)| WorkerHistoryDto {
                worker_name: name.clone(),
                points: aggregate_rates(buckets, start, now, window),
            })
            .collect();
        Some(MinerHistoryResponse {
            address: canon,
            window_secs: window,
            miner,
            workers,
        })
    }

    pub fn history(&self, range_secs: u64, max_points: usize) -> Vec<HistorySample> {
        let since = now_unix_secs().saturating_sub(range_secs);
        let samples = self.ledger.list_history(since).unwrap_or_default();
        downsample_history(&samples, max_points)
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

        let mut miners = self.ledger.list_miners().unwrap_or_default();
        let total_paid_grains: u64 = miners.iter().map(|m| m.paid_grains).sum();
        miners.sort_by(|a, b| {
            b.best_difficulty
                .cmp(&a.best_difficulty)
                .then_with(|| b.accepted_shares.cmp(&a.accepted_shares))
        });

        let mut live_hps: HashMap<&str, u64> = HashMap::new();
        let mut live_names: HashMap<&str, HashSet<&str>> = HashMap::new();
        for w in &workers {
            let e = live_hps.entry(w.address.as_str()).or_insert(0);
            *e = e.saturating_add(w.reported_hps);
            live_names
                .entry(w.address.as_str())
                .or_default()
                .insert(w.worker_name.trim());
        }
        let live_workers: HashMap<&str, usize> =
            live_names.into_iter().map(|(a, n)| (a, n.len())).collect();
        let sparklines = self.miner_sparklines(&miners);
        let leaderboard = build_leaderboard(
            &miners,
            &live_hps,
            &live_workers,
            &sparklines,
            LEADERBOARD_SIZE,
        );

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
            uptime_secs: now_secs.saturating_sub(self.started_at_unix),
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
            total_paid_grains,
            top_miners,
            active_worker_list,
            leaderboard,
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
            .map(|w| w.worker_name.trim().to_owned())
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
            found: found || !active_workers.is_empty(),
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn leaderboard_lists_active_miners_by_stable_hashed_id() {
        let acct = |a: &str, blocks: u64, best: u64| MinerAccount {
            address: a.to_owned(),
            blocks_found: blocks,
            best_difficulty: best,
            paid_grains: blocks * 100,
            ..MinerAccount::default()
        };
        let miners = vec![acct("a", 5, 10), acct("b", 1, 900), acct("c", 0, 0), acct("d", 0, 0)];
        let mut live = HashMap::new();
        live.insert("c", 777u64);
        let mut sparks = HashMap::new();
        sparks.insert(
            "a".to_owned(),
            MinerSeries { points: vec![1, 2, 3], peak: 3 },
        );
        let mut live_workers = HashMap::new();
        live_workers.insert("a", 2usize);
        let board = build_leaderboard(&miners, &live, &live_workers, &sparks, 10);
        assert_eq!(board[0].workers, 2);
        assert_eq!(board[1].workers, 0);
        assert_eq!(board.len(), 3);
        assert_eq!(board[0].hashrate_7d, vec![1, 2, 3]);
        assert_eq!(board[0].peak_hashrate_hps, 3);
        assert_eq!(board[0].paid_grains, 500);
        assert_eq!(board[2].peak_hashrate_hps, 777);
        assert!(board[1].hashrate_7d.is_empty());
        assert_eq!(board[0].id, miner_public_id("a"));
        assert_eq!(board[2].hashrate_hps, 777);
        assert_eq!(board[0].id.len(), MINER_ID_CHARS);
        assert_eq!(miner_public_id("a"), miner_public_id("a"));
        assert_ne!(miner_public_id("a"), miner_public_id("b"));
        assert!(board.iter().all(|e| e.id != "a"));
        assert_eq!(build_leaderboard(&miners, &live, &live_workers, &sparks, 1).len(), 1);
    }

    #[test]
    fn sparkline_covers_the_whole_week_with_zeros_before_first_data() {
        let now = 1_000_000_000u64;
        let start = now - SPARKLINE_RANGE_SECS;
        let recent = vec![(history_bucket(now - 600), WorkBucket { work: 3_000_000, accepted: 1, rejected: 0 })];
        let points = sparkline_points(&recent, start, now);
        assert!(points.len() >= SPARKLINE_POINTS - 1);
        assert!(points[..points.len() - 3].iter().all(|p| *p == 0));
        assert!(points.iter().any(|p| *p > 0));
    }

    #[test]
    fn peak_uses_short_windows_not_the_coarse_sparkline_windows() {
        let now = 1_000_000_000u64;
        let start = now - SPARKLINE_RANGE_SECS;
        let hour = history_bucket(now - 7200) / 600 * 600;
        let buckets: Vec<(u64, WorkBucket)> = (0..2)
            .map(|i| (hour + i * 300, WorkBucket { work: 300 * 50_000, accepted: 1, rejected: 0 }))
            .collect();
        assert_eq!(peak_rate(&buckets, start, now), 50_000);
        let coarse = sparkline_points(&buckets, start, now);
        assert!(coarse.iter().copied().max().unwrap() < 50_000);
    }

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

        let _ = std::fs::remove_dir_all(&dir);
    }
}
