use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::rngs::OsRng;
use rand::RngCore;
use scruple::crypto::{format_address_bech32m, parse_address_for_network, Hash32};
use scruple::params::{Network, NetworkParams, BLOCK_REWARD};
use scruple::pool::PROTOCOL_VERSION;
use scruple::pow::{
    effective_share_target, hash_difficulty_approx, hash_meets_target, RandomXEngine, U256,
};
use scruple::rpc::{call_rpc, read_rpc_cookie, ChainInfo, MAX_ADDR_HASH_FILTER};
use scruple::types::{Block, OutPoint};
use scruple::wallet::Wallet;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, Semaphore};

use crate::config::PoolConfig;
use crate::ledger::{BlockStatus, MinerAccount, PayoutRecord, PoolBlockRecord, PoolLedger};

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
    pub reported_hps: u64,
    pub share_difficulty: u64,
    pub best_difficulty: u64,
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
    pub round_shares: u64,
    pub blocks_found: usize,
    pub blocks_confirmed: usize,
    pub total_paid_grains: u64,
    pub top_miners: Vec<MinerAccount>,
    pub active_worker_list: Vec<WorkerSummaryDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MinerLookupResponse {
    pub found: bool,
    pub account: MinerAccount,
    pub active_workers: Vec<WorkerSummaryDto>,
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

struct CoordinatorInner {
    current_job: Option<BlockTemplateJob>,
    recent_jobs: VecDeque<BlockTemplateJob>,
    chain_height: u64,
    chain_target_bits: u32,
    round_shares: u64,
    workers: HashMap<String, ConnectedWorker>,
    ip_counts: HashMap<String, usize>,
    recent_shares: VecDeque<(u64, u64)>, // (timestamp_secs, difficulty)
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

        let (job_tx, _) = broadcast::channel(64);
        Ok(Arc::new(Self {
            config,
            params,
            ledger,
            pool_wallet: Arc::new(Mutex::new(wallet_state)),
            in_flight_outpoints: Arc::new(Mutex::new(HashSet::new())),
            job_tx,
            rpc_cookie_cache: Mutex::new(None),
            inner: Mutex::new(CoordinatorInner {
                current_job: None,
                recent_jobs: VecDeque::with_capacity(8),
                chain_height: 0,
                chain_target_bits: params.initial_target_bits,
                round_shares: 0,
                workers: HashMap::new(),
                ip_counts: HashMap::new(),
                recent_shares: VecDeque::with_capacity(2048),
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
            if !trimmed.is_empty()
                && parse_address_for_network(trimmed, self.config.network).is_ok()
            {
                return Some(trimmed.to_owned());
            }
        }
        if let Some(ref path) = self.config.fee_address_file {
            if let Ok(raw) = fs::read_to_string(path) {
                let trimmed = raw.trim();
                if !trimmed.is_empty()
                    && parse_address_for_network(trimmed, self.config.network).is_ok()
                {
                    return Some(trimmed.to_owned());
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

        let (prev_changed, stale_age) = {
            let guard = self.inner.lock().unwrap();
            match &guard.current_job {
                None => (true, true),
                Some(j) => {
                    let tip_hex = hex::encode(j.prev_hash);
                    (
                        tip_hex != info.tip_hash,
                        j.created_at.elapsed() >= Duration::from_secs(30),
                    )
                }
            }
        };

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
                    .record_rejected_share(&addr, now_secs)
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
                    .record_rejected_share(&addr, now_secs)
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
                    .record_rejected_share(&addr, now_secs)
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
                    .record_rejected_share(&worker.address, now_secs)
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
                    .record_rejected_share(&worker.address, now_secs)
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
                    .record_rejected_share(&worker.address, now_secs)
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
                        .record_rejected_share(&worker.address, now_secs)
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
                .record_rejected_share(&worker.address, now_secs)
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
        let acct = self
            .ledger
            .record_accepted_share(
                &worker.address,
                &worker.worker_name,
                credited_diff,
                roll_diff,
                block_height,
                now_secs,
                self.config.pplns_shares,
            )
            .unwrap_or_default();

        let next_diff = {
            let mut guard = self.inner.lock().unwrap();
            guard.round_shares = guard.round_shares.saturating_add(1);
            guard.recent_shares.push_back((now_secs, credited_diff));
            let cutoff = now_secs.saturating_sub(600);
            while guard
                .recent_shares
                .front()
                .is_some_and(|(ts, _)| *ts < cutoff)
            {
                guard.recent_shares.pop_front();
            }

            let target_secs = self.config.target_share_secs.max(5) as f64;
            let min_d = self.config.min_share_diff.max(1);
            if let Some(w) = guard.workers.get_mut(worker_id) {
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
            }
        };

        // 4. Did this share ALSO beat the full network block target? Submit immediately!
        let mut block_found = false;
        if !is_superseded && hash_meets_target(&hash, header.target_bits).unwrap_or(false) {
            let mut full_block = block_snapshot;
            full_block.header.nonce = nonce;
            let raw_hex = hex::encode(full_block.to_bytes());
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

                    let _ = self.ledger.record_found_block(
                        h_accepted,
                        &bhash,
                        reward,
                        &worker.address,
                        &worker.worker_name,
                        now_secs,
                        self.config.pplns_shares,
                    );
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
        let cutoff = now_secs.saturating_sub(600);

        let (height, bits, round_shares, workers, estimated_hps) = {
            let guard = self.inner.lock().unwrap();
            let sum_diff: u64 = guard
                .recent_shares
                .iter()
                .filter(|(ts, _)| *ts >= cutoff)
                .map(|(_, d)| *d)
                .sum();
            let workers_list: Vec<ConnectedWorker> = guard.workers.values().cloned().collect();
            let reported_sum: u64 = workers_list.iter().map(|w| w.reported_hps).sum();
            let window_secs = guard
                .recent_shares
                .front()
                .map(|(first_ts, _)| now_secs.saturating_sub(*first_ts).clamp(20, 600))
                .unwrap_or(600);
            let share_hps = if guard.recent_shares.len() >= 2 {
                sum_diff / window_secs
            } else {
                0
            };
            let hps = if share_hps > 0 {
                share_hps
            } else {
                reported_sum
            };
            (
                guard.chain_height,
                guard.chain_target_bits,
                guard.round_shares,
                workers_list,
                hps,
            )
        };

        let unique_miners: HashSet<&str> = workers.iter().map(|w| w.address.as_str()).collect();
        let active_worker_list: Vec<WorkerSummaryDto> = workers
            .iter()
            .map(|w| WorkerSummaryDto {
                worker_id: w.worker_id.clone(),
                address_short: short_addr(&w.address),
                worker_name: w.worker_name.clone(),
                reported_hps: w.reported_hps,
                share_difficulty: w.share_difficulty,
                best_difficulty: w.round_best_diff,
            })
            .collect();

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
        for m in &mut miners {
            m.address = short_addr(&m.address);
        }
        miners.truncate(20);

        PoolStatsResponse {
            protocol: PROTOCOL_VERSION.to_string(),
            pool_name: self.config.pool_name.clone(),
            network: format!("{:?}", self.params.network).to_lowercase(),
            fee_bps: self.config.fee_bps,
            fee_address: self.active_fee_address(),
            coinbase_maturity: self.params.coinbase_maturity,
            min_payout_grains: self.config.min_payout_grains,
            height,
            network_target_bits: format!("0x{bits:08x}"),
            active_workers: workers.len(),
            unique_miners_connected: unique_miners.len(),
            pool_hashrate_hps: estimated_hps,
            round_shares,
            blocks_found: blocks.len(),
            blocks_confirmed,
            total_paid_grains,
            top_miners: miners,
            active_worker_list,
        }
    }

    pub fn lookup_miner(&self, address: &str) -> MinerLookupResponse {
        let acct = self
            .ledger
            .get_miner(address)
            .ok()
            .flatten()
            .unwrap_or_else(|| MinerAccount {
                address: address.to_owned(),
                ..MinerAccount::default()
            });
        let found = acct.accepted_shares > 0
            || acct.pending_grains > 0
            || acct.paid_grains > 0
            || acct.blocks_found > 0;

        let active_workers: Vec<WorkerSummaryDto> = self
            .inner
            .lock()
            .unwrap()
            .workers
            .values()
            .filter(|w| w.address == address)
            .map(|w| WorkerSummaryDto {
                worker_id: w.worker_id.clone(),
                address_short: short_addr(&w.address),
                worker_name: w.worker_name.clone(),
                reported_hps: w.reported_hps,
                share_difficulty: w.share_difficulty,
                best_difficulty: w.round_best_diff,
            })
            .collect();

        MinerLookupResponse {
            found,
            account: acct,
            active_workers,
        }
    }

    pub fn recent_blocks(&self, limit: usize) -> Vec<PoolBlockRecord> {
        let mut out = self.ledger.list_blocks().unwrap_or_default();
        out.truncate(limit);
        for b in &mut out {
            b.finder_address = short_addr(&b.finder_address);
            b.pplns_weights = BTreeMap::new();
        }
        out
    }

    pub fn recent_payouts(&self, limit: usize) -> Vec<PayoutRecord> {
        let mut out = self.ledger.list_payouts(limit).unwrap_or_default();
        for p in &mut out {
            for (addr, _) in &mut p.recipients {
                *addr = short_addr(addr);
            }
        }
        out
    }
}
