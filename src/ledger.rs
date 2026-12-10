use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use scruple::types::OutPoint;
use thiserror::Error;

const SHARES_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("shares");
const LEGACY_BLOCKS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("blocks");
const BLOCKS_TABLE: TableDefinition<(u64, &str), &[u8]> = TableDefinition::new("blocks_v2");
const PENDING_PAYOUTS_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("pending_payouts");
const MINERS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("miners");
const PAYOUTS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("payouts");
const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("meta");

const META_NEXT_SHARE_SEQ: &str = "next_share_seq";
const META_NEXT_PAYOUT_SEQ: &str = "next_payout_seq";
const HISTORY_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("hashrate_history");
const WORKER_STATS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("worker_stats");
const WORKER_WORK_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("worker_work");
pub const WORKER_WORK_RETENTION_SECS: u64 = 400 * 86_400;
pub const HISTORY_STEP_SECS: u64 = 300;

#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("redb storage error: {0}")]
    Db(String),
    #[error("serialization error: {0}")]
    Codec(#[from] serde_json::Error),
    #[error("invalid ledger operation: {0}")]
    Invalid(String),
}

impl From<redb::Error> for LedgerError {
    fn from(e: redb::Error) -> Self {
        Self::Db(e.to_string())
    }
}
impl From<redb::DatabaseError> for LedgerError {
    fn from(e: redb::DatabaseError) -> Self {
        Self::Db(e.to_string())
    }
}
impl From<redb::TransactionError> for LedgerError {
    fn from(e: redb::TransactionError) -> Self {
        Self::Db(e.to_string())
    }
}
impl From<redb::TableError> for LedgerError {
    fn from(e: redb::TableError) -> Self {
        Self::Db(e.to_string())
    }
}
impl From<redb::StorageError> for LedgerError {
    fn from(e: redb::StorageError) -> Self {
        Self::Db(e.to_string())
    }
}
impl From<redb::CommitError> for LedgerError {
    fn from(e: redb::CommitError) -> Self {
        Self::Db(e.to_string())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareRecord {
    pub seq: u64,
    pub address: String,
    pub worker: String,
    pub difficulty: u64,
    pub height: u64,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockStatus {
    Immature,
    Confirmed,
    Orphaned,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolBlockRecord {
    pub height: u64,
    pub hash_hex: String,
    pub reward_grains: u64,
    pub fee_grains: u64,
    pub finder_address: String,
    pub finder_worker: String,
    pub timestamp: u64,
    pub status: BlockStatus,
    pub settled: bool,
    pub pplns_weights: BTreeMap<String, u128>,
    #[serde(default)]
    pub round_work: u64,
    #[serde(default)]
    pub expected_work: u64,
    #[serde(default)]
    pub effort_pct: f64,
    #[serde(default)]
    pub fee_bps: Option<u16>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MinerAccount {
    pub address: String,
    pub pending_grains: u64,
    pub paid_grains: u64,
    pub accepted_shares: u64,
    pub rejected_shares: u64,
    pub best_difficulty: u64,
    #[serde(default)]
    pub best_difficulty_agent: String,
    #[serde(default)]
    pub best_difficulty_at: u64,
    pub blocks_found: u64,
    pub last_seen: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayoutRecord {
    pub id: u64,
    pub txid_hex: String,
    pub total_grains: u64,
    pub fee_paid_grains: u64,
    #[serde(default)]
    pub fee_charged_grains: u64,
    pub recipients: Vec<(String, u64)>,
    #[serde(default)]
    pub recipient_count: usize,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingPayout {
    pub txid_hex: String,
    pub raw_hex: String,
    pub debits_and_payouts: Vec<(String, u64, u64)>,
    pub spent_outpoints: Vec<OutPoint>,
    pub fee_paid_grains: u64,
    pub fee_charged_grains: u64,
    pub created_at: u64,
}

fn pplns_weights_from<T: ReadableTable<u64, &'static [u8]>>(
    shares: &T,
    max_shares: usize,
    window_work: u64,
) -> Result<BTreeMap<String, u128>, LedgerError> {
    let mut weights: BTreeMap<String, u128> = BTreeMap::new();
    let mut remaining: u128 = if window_work == 0 {
        u128::MAX
    } else {
        u128::from(window_work)
    };
    for item in shares.iter()?.rev().take(max_shares.max(1)) {
        if remaining == 0 {
            break;
        }
        let (_, val) = item?;
        let rec: ShareRecord = serde_json::from_slice(val.value())?;
        let w = u128::from(rec.difficulty.max(1)).min(remaining);
        remaining -= w;
        *weights.entry(rec.address).or_insert(0) += w;
    }
    Ok(weights)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerStats {
    pub accepted_shares: u64,
    pub rejected_shares: u64,
    pub accepted_work: u64,
    pub last_share_at: u64,
}

pub fn worker_key(address: &str, worker: &str) -> String {
    format!("{address}\u{1f}{}", worker.trim())
}

fn update_worker_stats(
    table: &mut redb::Table<&str, &[u8]>,
    address: &str,
    worker: &str,
    timestamp: u64,
    apply: impl FnOnce(&mut WorkerStats),
) -> Result<(), LedgerError> {
    let key = worker_key(address, worker);
    let mut stats: WorkerStats = match table.get(key.as_str())? {
        Some(v) => serde_json::from_slice(v.value())?,
        None => WorkerStats::default(),
    };
    apply(&mut stats);
    stats.last_share_at = timestamp;
    let bytes = serde_json::to_vec(&stats)?;
    table.insert(key.as_str(), bytes.as_slice())?;
    Ok(())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkBucket {
    pub work: u64,
    pub accepted: u32,
    pub rejected: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RatePoint {
    pub timestamp: u64,
    pub hps: u64,
    pub accepted: u64,
    pub rejected: u64,
}

fn work_key(address: &str, worker: &str, bucket: u64) -> String {
    format!("{address}\u{1f}{}\u{1f}{bucket:012}", worker.trim())
}

fn update_work_bucket(
    table: &mut redb::Table<&str, &[u8]>,
    address: &str,
    worker: &str,
    timestamp: u64,
    apply: impl FnOnce(&mut WorkBucket),
) -> Result<(), LedgerError> {
    let key = work_key(address, worker, history_bucket(timestamp));
    let mut bucket: WorkBucket = match table.get(key.as_str())? {
        Some(v) => serde_json::from_slice(v.value())?,
        None => WorkBucket::default(),
    };
    apply(&mut bucket);
    let bytes = serde_json::to_vec(&bucket)?;
    table.insert(key.as_str(), bytes.as_slice())?;
    Ok(())
}

pub fn series_start(
    per_worker: &BTreeMap<String, Vec<(u64, WorkBucket)>>,
    requested_start: u64,
    now: u64,
) -> u64 {
    let earliest = per_worker
        .values()
        .filter_map(|series| series.iter().map(|(t, _)| *t).min())
        .min();
    match earliest {
        Some(first) => first.max(requested_start).min(now),
        None => requested_start,
    }
}

pub fn aligned_window(span_secs: u64, max_points: usize) -> u64 {
    let raw = (span_secs / max_points.max(1) as u64).max(HISTORY_STEP_SECS);
    raw.div_ceil(HISTORY_STEP_SECS) * HISTORY_STEP_SECS
}

pub fn aggregate_rates(
    buckets: &[(u64, WorkBucket)],
    start: u64,
    now: u64,
    window_secs: u64,
) -> Vec<RatePoint> {
    let window = window_secs.max(HISTORY_STEP_SECS);
    let first = start - start % window;
    let last = now - now % window;
    let count = ((last - first) / window + 1) as usize;
    let mut sums = vec![WorkBucket::default(); count];
    for (bucket_ts, b) in buckets {
        if *bucket_ts < first || *bucket_ts > now {
            continue;
        }
        let i = ((*bucket_ts - first) / window) as usize;
        if let Some(slot) = sums.get_mut(i) {
            slot.work = slot.work.saturating_add(b.work);
            slot.accepted = slot.accepted.saturating_add(b.accepted);
            slot.rejected = slot.rejected.saturating_add(b.rejected);
        }
    }
    sums.into_iter()
        .enumerate()
        .filter_map(|(i, s)| {
            let window_start = first + i as u64 * window;
            let elapsed = now.saturating_sub(window_start).min(window);
            if elapsed < window.min(HISTORY_STEP_SECS) {
                return None;
            }
            Some(RatePoint {
                timestamp: window_start,
                hps: s.work / elapsed,
                accepted: u64::from(s.accepted),
                rejected: u64::from(s.rejected),
            })
        })
        .collect()
}

pub fn sum_buckets(series: &[Vec<(u64, WorkBucket)>]) -> Vec<(u64, WorkBucket)> {
    let mut merged: BTreeMap<u64, WorkBucket> = BTreeMap::new();
    for s in series {
        for (ts, b) in s {
            let slot = merged.entry(*ts).or_default();
            slot.work = slot.work.saturating_add(b.work);
            slot.accepted = slot.accepted.saturating_add(b.accepted);
            slot.rejected = slot.rejected.saturating_add(b.rejected);
        }
    }
    merged.into_iter().collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HistorySample {
    pub timestamp: u64,
    pub pool_hps: u64,
    pub network_hps: u64,
    pub workers: u32,
    pub miners: u32,
}

pub fn history_bucket(timestamp: u64) -> u64 {
    timestamp - timestamp % HISTORY_STEP_SECS
}

pub fn downsample_history(samples: &[HistorySample], max_points: usize) -> Vec<HistorySample> {
    if max_points == 0 || samples.len() <= max_points {
        return samples.to_vec();
    }
    let chunk = samples.len().div_ceil(max_points);
    samples
        .chunks(chunk)
        .map(|group| {
            let n = group.len() as u64;
            let sum = |f: fn(&HistorySample) -> u64| group.iter().map(f).sum::<u64>() / n;
            HistorySample {
                timestamp: group[group.len() / 2].timestamp,
                pool_hps: sum(|s| s.pool_hps),
                network_hps: sum(|s| s.network_hps),
                workers: group.iter().map(|s| s.workers).max().unwrap_or(0),
                miners: group.iter().map(|s| s.miners).max().unwrap_or(0),
            }
        })
        .collect()
}

/// Crash-safe ACID `redb` accounting ledger for shares, found blocks, balances, and batch payouts.
#[derive(Clone)]
pub struct PoolLedger {
    db: Arc<Database>,
    write_lock: Arc<Mutex<()>>,
}

impl PoolLedger {
    pub fn open(path: &Path) -> Result<Self, LedgerError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| LedgerError::Db(e.to_string()))?;
        }
        let db = Database::create(path)?;
        let tx = db.begin_write()?;
        {
            let _ = tx.open_table(SHARES_TABLE)?;
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let mut legacy = tx.open_table(LEGACY_BLOCKS_TABLE)?;
            let mut moved: Vec<(u64, Vec<u8>)> = Vec::new();
            for item in legacy.iter()? {
                let (k, v) = item?;
                moved.push((k.value(), v.value().to_vec()));
            }
            for (height, bytes) in moved {
                let rec: PoolBlockRecord = serde_json::from_slice(&bytes)?;
                blocks.insert((height, rec.hash_hex.as_str()), bytes.as_slice())?;
                legacy.remove(height)?;
            }
            let _ = tx.open_table(PENDING_PAYOUTS_TABLE)?;
            let _ = tx.open_table(HISTORY_TABLE)?;
            let _ = tx.open_table(WORKER_STATS_TABLE)?;
            let _ = tx.open_table(WORKER_WORK_TABLE)?;
            let _ = tx.open_table(MINERS_TABLE)?;
            let _ = tx.open_table(PAYOUTS_TABLE)?;
            let _ = tx.open_table(META_TABLE)?;
        }
        tx.commit()?;
        Ok(Self {
            db: Arc::new(db),
            write_lock: Arc::new(Mutex::new(())),
        })
    }

    /// Record an accepted share and update miner counters + bounded PPLNS history window.
    #[allow(clippy::too_many_arguments)]
    pub fn record_accepted_share(
        &self,
        address: &str,
        worker: &str,
        agent: &str,
        difficulty: u64,
        roll_diff: u64,
        height: u64,
        timestamp: u64,
        keep_max_shares: usize,
    ) -> Result<MinerAccount, LedgerError> {
        let clean_agent: String = {
            let trimmed = agent.trim();
            if trimmed.is_empty() {
                "scruple".to_owned()
            } else {
                trimmed.chars().take(48).collect()
            }
        };
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let mut miner;
        {
            let mut meta = tx.open_table(META_TABLE)?;
            let seq = meta
                .get(META_NEXT_SHARE_SEQ)?
                .map(|v| v.value())
                .unwrap_or(1);
            meta.insert(META_NEXT_SHARE_SEQ, seq + 1)?;

            let mut shares = tx.open_table(SHARES_TABLE)?;
            let rec = ShareRecord {
                seq,
                address: address.to_owned(),
                worker: worker.to_owned(),
                difficulty,
                height,
                timestamp,
            };
            let bytes = serde_json::to_vec(&rec)?;
            shares.insert(seq, bytes.as_slice())?;

            let prune_keep = (keep_max_shares.max(256) as u64).saturating_mul(2);
            if seq > prune_keep {
                let cutoff = seq - prune_keep;
                let stale_keys: Vec<u64> = shares
                    .range(..cutoff)?
                    .filter_map(|res| res.ok().map(|(k, _)| k.value()))
                    .collect();
                for k in stale_keys {
                    let _ = shares.remove(k)?;
                }
            }

            let mut miners = tx.open_table(MINERS_TABLE)?;
            miner = match miners.get(address)? {
                Some(v) => serde_json::from_slice(v.value())?,
                None => MinerAccount {
                    address: address.to_owned(),
                    ..MinerAccount::default()
                },
            };
            miner.accepted_shares = miner.accepted_shares.saturating_add(1);
            let mut worker_stats = tx.open_table(WORKER_STATS_TABLE)?;
            update_worker_stats(&mut worker_stats, address, worker, timestamp, |s| {
                s.accepted_shares = s.accepted_shares.saturating_add(1);
                s.accepted_work = s.accepted_work.saturating_add(difficulty.max(1));
            })?;
            let mut work_table = tx.open_table(WORKER_WORK_TABLE)?;
            update_work_bucket(&mut work_table, address, worker, timestamp, |b| {
                b.work = b.work.saturating_add(difficulty.max(1));
                b.accepted = b.accepted.saturating_add(1);
            })?;
            if roll_diff > miner.best_difficulty || (miner.best_difficulty == 0 && roll_diff > 0) {
                miner.best_difficulty = roll_diff;
                miner.best_difficulty_agent = clean_agent;
                miner.best_difficulty_at = timestamp;
            } else if miner.best_difficulty_agent.is_empty() {
                miner.best_difficulty_agent = clean_agent;
                if miner.best_difficulty_at == 0 {
                    miner.best_difficulty_at = timestamp;
                }
            }
            miner.last_seen = timestamp;
            let mbytes = serde_json::to_vec(&miner)?;
            miners.insert(address, mbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(miner)
    }

    pub fn record_rejected_share(
        &self,
        address: &str,
        worker: &str,
        timestamp: u64,
    ) -> Result<MinerAccount, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let mut miner;
        {
            let mut worker_stats = tx.open_table(WORKER_STATS_TABLE)?;
            update_worker_stats(&mut worker_stats, address, worker, timestamp, |s| {
                s.rejected_shares = s.rejected_shares.saturating_add(1);
            })?;
            let mut work_table = tx.open_table(WORKER_WORK_TABLE)?;
            update_work_bucket(&mut work_table, address, worker, timestamp, |b| {
                b.rejected = b.rejected.saturating_add(1);
            })?;
            let mut miners = tx.open_table(MINERS_TABLE)?;
            miner = match miners.get(address)? {
                Some(v) => serde_json::from_slice(v.value())?,
                None => MinerAccount {
                    address: address.to_owned(),
                    ..MinerAccount::default()
                },
            };
            miner.rejected_shares = miner.rejected_shares.saturating_add(1);
            miner.last_seen = timestamp;
            let mbytes = serde_json::to_vec(&miner)?;
            miners.insert(address, mbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(miner)
    }

    /// Snapshot the PPLNS window (by work, bounded by share count) and persist an immature pool
    /// block record keyed by height and hash. Recording the same block twice is a no-op.
    #[allow(clippy::too_many_arguments)]
    pub fn record_found_block(
        &self,
        height: u64,
        hash_hex: &str,
        reward_grains: u64,
        finder_address: &str,
        finder_worker: &str,
        timestamp: u64,
        pplns_max_shares: usize,
        pplns_window_work: u64,
        round_work: u64,
        expected_work: u64,
        fee_bps: u16,
    ) -> Result<PoolBlockRecord, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let rec;
        {
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let existing: Option<PoolBlockRecord> = blocks
                .get((height, hash_hex))?
                .map(|raw| serde_json::from_slice(raw.value()))
                .transpose()?;
            if let Some(existing) = existing {
                return Ok(existing);
            }

            let shares = tx.open_table(SHARES_TABLE)?;
            let mut weights = pplns_weights_from(&shares, pplns_max_shares, pplns_window_work)?;
            if weights.is_empty() {
                weights.insert(finder_address.to_owned(), 1);
            }

            let effort_pct = if expected_work > 0 {
                (round_work as f64 / expected_work as f64) * 100.0
            } else {
                0.0
            };

            rec = PoolBlockRecord {
                height,
                hash_hex: hash_hex.to_owned(),
                reward_grains,
                fee_grains: 0,
                finder_address: finder_address.to_owned(),
                finder_worker: finder_worker.to_owned(),
                timestamp,
                status: BlockStatus::Immature,
                settled: false,
                pplns_weights: weights,
                round_work,
                expected_work,
                effort_pct,
                fee_bps: Some(fee_bps),
            };
            let bbytes = serde_json::to_vec(&rec)?;
            blocks.insert((height, hash_hex), bbytes.as_slice())?;

            let mut miners = tx.open_table(MINERS_TABLE)?;
            let mut miner = match miners.get(finder_address)? {
                Some(v) => serde_json::from_slice(v.value())?,
                None => MinerAccount {
                    address: finder_address.to_owned(),
                    ..MinerAccount::default()
                },
            };
            miner.blocks_found = miner.blocks_found.saturating_add(1);
            miner.last_seen = timestamp;
            let mbytes = serde_json::to_vec(&miner)?;
            miners.insert(finder_address, mbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(rec)
    }

    pub fn list_blocks(&self) -> Result<Vec<PoolBlockRecord>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(BLOCKS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()?.rev() {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn get_miner(&self, address: &str) -> Result<Option<MinerAccount>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(MINERS_TABLE)?;
        match table.get(address)? {
            Some(v) => Ok(Some(serde_json::from_slice(v.value())?)),
            None => Ok(None),
        }
    }

    pub fn list_miners(&self) -> Result<Vec<MinerAccount>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(MINERS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()? {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn list_payouts(&self, limit: usize) -> Result<Vec<PayoutRecord>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(PAYOUTS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()?.rev().take(limit) {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn current_pplns_share_for_address(
        &self,
        address: &str,
        pplns_max_shares: usize,
        pplns_window_work: u64,
    ) -> Result<(u128, u128), LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SHARES_TABLE)?;
        let weights = pplns_weights_from(&table, pplns_max_shares, pplns_window_work)?;
        let total: u128 = weights.values().copied().sum();
        Ok((weights.get(address).copied().unwrap_or(0), total))
    }

    pub fn worker_work_since(
        &self,
        address: &str,
        since_ts: u64,
    ) -> Result<BTreeMap<String, Vec<(u64, WorkBucket)>>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(WORKER_WORK_TABLE)?;
        let prefix = format!("{address}\u{1f}");
        let since_bucket = history_bucket(since_ts);
        let mut out: BTreeMap<String, Vec<(u64, WorkBucket)>> = BTreeMap::new();
        for item in table.range(prefix.as_str()..)? {
            let (k, v) = item?;
            let Some(rest) = k.value().strip_prefix(prefix.as_str()) else {
                break;
            };
            let Some((name, bucket_str)) = rest.rsplit_once('\u{1f}') else {
                continue;
            };
            let Ok(bucket) = bucket_str.parse::<u64>() else {
                continue;
            };
            if bucket < since_bucket {
                continue;
            }
            out.entry(name.to_owned())
                .or_default()
                .push((bucket, serde_json::from_slice(v.value())?));
        }
        Ok(out)
    }

    pub fn prune_worker_work(&self, before_ts: u64) -> Result<usize, LedgerError> {
        let cutoff = history_bucket(before_ts);
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let removed;
        {
            let mut table = tx.open_table(WORKER_WORK_TABLE)?;
            let mut stale: Vec<String> = Vec::new();
            for item in table.iter()? {
                let (k, _) = item?;
                let bucket = k
                    .value()
                    .rsplit_once('\u{1f}')
                    .and_then(|(_, b)| b.parse::<u64>().ok());
                if bucket.is_some_and(|b| b < cutoff) {
                    stale.push(k.value().to_owned());
                }
            }
            removed = stale.len();
            for key in stale {
                table.remove(key.as_str())?;
            }
        }
        tx.commit()?;
        Ok(removed)
    }

    pub fn worker_stats_for(&self, address: &str) -> Result<BTreeMap<String, WorkerStats>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(WORKER_STATS_TABLE)?;
        let prefix = format!("{address}\u{1f}");
        let mut out = BTreeMap::new();
        for item in table.range(prefix.as_str()..)? {
            let (k, v) = item?;
            let Some(name) = k.value().strip_prefix(prefix.as_str()) else {
                break;
            };
            out.insert(name.to_owned(), serde_json::from_slice(v.value())?);
        }
        Ok(out)
    }

    pub fn record_history_sample(&self, sample: HistorySample) -> Result<bool, LedgerError> {
        let bucket = history_bucket(sample.timestamp);
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let inserted;
        {
            let mut table = tx.open_table(HISTORY_TABLE)?;
            inserted = table.get(bucket)?.is_none();
            if inserted {
                let stored = HistorySample {
                    timestamp: bucket,
                    ..sample
                };
                let bytes = serde_json::to_vec(&stored)?;
                table.insert(bucket, bytes.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(inserted)
    }

    pub fn list_history(&self, since_ts: u64) -> Result<Vec<HistorySample>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(HISTORY_TABLE)?;
        let mut out = Vec::new();
        for item in table.range(since_ts..)? {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn work_since_timestamp(&self, since_ts: u64) -> Result<(u64, u64), LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SHARES_TABLE)?;
        let mut count: u64 = 0;
        let mut sum_work: u64 = 0;
        for item in table.iter()?.rev() {
            let (_, val) = item?;
            let rec: ShareRecord = serde_json::from_slice(val.value())?;
            if rec.timestamp <= since_ts {
                break;
            }
            count = count.saturating_add(1);
            sum_work = sum_work.saturating_add(rec.difficulty.max(1));
        }
        Ok((count, sum_work))
    }

    pub fn mark_block_orphaned(&self, height: u64, hash_hex: &str) -> Result<(), LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        {
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let rec_opt: Option<PoolBlockRecord> = blocks
                .get((height, hash_hex))?
                .map(|raw| serde_json::from_slice(raw.value()))
                .transpose()?;
            if let Some(mut rec) = rec_opt {
                if rec.settled {
                    return Ok(());
                }
                rec.status = BlockStatus::Orphaned;
                rec.settled = true;
                let bytes = serde_json::to_vec(&rec)?;
                blocks.insert((height, hash_hex), bytes.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Confirm a matured pool block and credit fee + proportional PPLNS rewards to miner balances.
    pub fn settle_confirmed_block(
        &self,
        height: u64,
        hash_hex: &str,
        fallback_fee_bps: u16,
        fee_address: Option<&str>,
    ) -> Result<(), LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        {
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let mut miners = tx.open_table(MINERS_TABLE)?;
            let blk_opt: Option<PoolBlockRecord> = blocks
                .get((height, hash_hex))?
                .map(|raw| serde_json::from_slice(raw.value()))
                .transpose()?;
            let Some(mut blk) = blk_opt else {
                return Ok(());
            };
            if blk.settled {
                return Ok(());
            }

            let eff_fee_bps = u64::from(blk.fee_bps.unwrap_or(fallback_fee_bps).min(5_000));
            let mut fee_grains = if fee_address.is_some() && eff_fee_bps > 0 {
                blk.reward_grains.saturating_mul(eff_fee_bps) / 10_000
            } else {
                0
            };
            let distributable = blk.reward_grains.saturating_sub(fee_grains);
            let total_weight: u128 = blk.pplns_weights.values().copied().sum();

            let mut credits: BTreeMap<String, u64> = BTreeMap::new();
            let mut distributed_sum: u64 = 0;
            if total_weight > 0 && distributable > 0 {
                let mut sorted_weights: Vec<(&String, &u128)> = blk.pplns_weights.iter().collect();
                sorted_weights.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
                for (addr, weight) in &sorted_weights {
                    let share_amt = ((u128::from(distributable) * **weight) / total_weight) as u64;
                    if share_amt > 0 {
                        *credits.entry((*addr).clone()).or_insert(0) += share_amt;
                        distributed_sum = distributed_sum.saturating_add(share_amt);
                    }
                }
                let rem = distributable.saturating_sub(distributed_sum);
                if rem > 0 {
                    if let Some((top_addr, _)) = sorted_weights.first() {
                        *credits.entry((*top_addr).clone()).or_insert(0) += rem;
                    }
                }
            }

            if let Some(faddr) = fee_address {
                if fee_grains > 0 {
                    *credits.entry(faddr.to_owned()).or_insert(0) += fee_grains;
                }
            } else {
                fee_grains = 0;
            }

            for (addr, add_grains) in credits {
                let mut acct = match miners.get(addr.as_str())? {
                    Some(v) => serde_json::from_slice(v.value())?,
                    None => MinerAccount {
                        address: addr.clone(),
                        ..MinerAccount::default()
                    },
                };
                acct.pending_grains = acct.pending_grains.saturating_add(add_grains);
                let mbytes = serde_json::to_vec(&acct)?;
                miners.insert(addr.as_str(), mbytes.as_slice())?;
            }

            blk.fee_grains = fee_grains;
            blk.status = BlockStatus::Confirmed;
            blk.settled = true;
            let bbytes = serde_json::to_vec(&blk)?;
            blocks.insert((height, hash_hex), bbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Debit miner balances and persist the signed transaction before it is broadcast, so a crash
    /// between broadcast and bookkeeping can be reconciled instead of paying twice.
    pub fn prepare_payout(&self, pending: &PendingPayout) -> Result<(), LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        {
            let mut table = tx.open_table(PENDING_PAYOUTS_TABLE)?;
            if table.get(pending.txid_hex.as_str())?.is_some() {
                return Err(LedgerError::Invalid(format!(
                    "payout {} already prepared",
                    pending.txid_hex
                )));
            }
            let mut miners = tx.open_table(MINERS_TABLE)?;
            for (addr, debit, paid_net) in &pending.debits_and_payouts {
                if paid_net > debit {
                    return Err(LedgerError::Invalid(format!(
                        "payout to {addr} exceeds its debit"
                    )));
                }
                let mut acct: MinerAccount = match miners.get(addr.as_str())? {
                    Some(v) => serde_json::from_slice(v.value())?,
                    None => {
                        return Err(LedgerError::Invalid(format!("unknown miner {addr}")));
                    }
                };
                if acct.pending_grains < *debit {
                    return Err(LedgerError::Invalid(format!(
                        "{addr} pending {} below debit {debit}",
                        acct.pending_grains
                    )));
                }
                acct.pending_grains -= debit;
                let bytes = serde_json::to_vec(&acct)?;
                miners.insert(addr.as_str(), bytes.as_slice())?;
            }
            let bytes = serde_json::to_vec(pending)?;
            table.insert(pending.txid_hex.as_str(), bytes.as_slice())?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_pending_payouts(&self) -> Result<Vec<PendingPayout>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(PENDING_PAYOUTS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()? {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn complete_payout(
        &self,
        txid_hex: &str,
        timestamp: u64,
    ) -> Result<Option<PayoutRecord>, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let payout_rec;
        {
            let mut pending_table = tx.open_table(PENDING_PAYOUTS_TABLE)?;
            let removed = pending_table.remove(txid_hex)?;
            let pending: PendingPayout = match removed {
                Some(v) => serde_json::from_slice(v.value())?,
                None => return Ok(None),
            };

            let mut meta = tx.open_table(META_TABLE)?;
            let id = meta
                .get(META_NEXT_PAYOUT_SEQ)?
                .map(|v| v.value())
                .unwrap_or(1);
            meta.insert(META_NEXT_PAYOUT_SEQ, id + 1)?;

            let mut miners = tx.open_table(MINERS_TABLE)?;
            let mut recipients = Vec::with_capacity(pending.debits_and_payouts.len());
            let mut total_sent = 0u64;
            for (addr, _, paid_net) in &pending.debits_and_payouts {
                let existing: Option<MinerAccount> = miners
                    .get(addr.as_str())?
                    .map(|raw| serde_json::from_slice(raw.value()))
                    .transpose()?;
                if let Some(mut acct) = existing {
                    acct.paid_grains = acct.paid_grains.saturating_add(*paid_net);
                    let bytes = serde_json::to_vec(&acct)?;
                    miners.insert(addr.as_str(), bytes.as_slice())?;
                }
                recipients.push((addr.clone(), *paid_net));
                total_sent = total_sent.saturating_add(*paid_net);
            }

            payout_rec = PayoutRecord {
                id,
                txid_hex: pending.txid_hex.clone(),
                total_grains: total_sent,
                fee_paid_grains: pending.fee_paid_grains,
                fee_charged_grains: pending.fee_charged_grains,
                recipient_count: recipients.len(),
                recipients,
                timestamp,
            };
            let mut payouts = tx.open_table(PAYOUTS_TABLE)?;
            let pbytes = serde_json::to_vec(&payout_rec)?;
            payouts.insert(id, pbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(Some(payout_rec))
    }

    pub fn abort_payout(&self, txid_hex: &str) -> Result<bool, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        {
            let mut pending_table = tx.open_table(PENDING_PAYOUTS_TABLE)?;
            let removed = pending_table.remove(txid_hex)?;
            let pending: PendingPayout = match removed {
                Some(v) => serde_json::from_slice(v.value())?,
                None => return Ok(false),
            };
            let mut miners = tx.open_table(MINERS_TABLE)?;
            for (addr, debit, _) in &pending.debits_and_payouts {
                let existing: Option<MinerAccount> = miners
                    .get(addr.as_str())?
                    .map(|raw| serde_json::from_slice(raw.value()))
                    .transpose()?;
                let mut acct = existing.unwrap_or_else(|| MinerAccount {
                    address: addr.clone(),
                    ..MinerAccount::default()
                });
                acct.pending_grains = acct.pending_grains.saturating_add(*debit);
                let bytes = serde_json::to_vec(&acct)?;
                miners.insert(addr.as_str(), bytes.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(true)
    }

    /// Migrate any legacy `xsl1:<64-hex>` keys/records to canonical Bech32m (`xsl1p...`) inside a
    /// single ACID transaction, merging split miner balances and unsettled PPLNS weights safely.
    pub fn migrate_legacy_addresses(
        &self,
        network: scruple::params::Network,
    ) -> Result<usize, LedgerError> {
        fn canonicalize(raw: &str, network: scruple::params::Network) -> Option<String> {
            let trimmed = raw.trim();
            scruple::crypto::parse_address_for_network(trimmed, network)
                .ok()
                .map(|(ver, hash, _)| scruple::crypto::format_address_bech32m(network, ver, &hash))
        }

        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let mut migrated: usize = 0;
        {
            // 1. Merge split/legacy MinerAccount rows into canonical Bech32m keys.
            let mut miners = tx.open_table(MINERS_TABLE)?;
            let mut groups: BTreeMap<String, Vec<(String, MinerAccount)>> = BTreeMap::new();
            {
                for item in miners.iter()? {
                    let (k, v) = item?;
                    let key_str = k.value().to_owned();
                    let acct: MinerAccount = serde_json::from_slice(v.value())?;
                    let canon = canonicalize(&key_str, network).unwrap_or_else(|| key_str.clone());
                    groups.entry(canon).or_default().push((key_str, acct));
                }
            }
            for (canon, entries) in groups {
                let already_clean =
                    entries.len() == 1 && entries[0].0 == canon && entries[0].1.address == canon;
                if already_clean {
                    continue;
                }
                let mut merged = MinerAccount {
                    address: canon.clone(),
                    ..MinerAccount::default()
                };
                for (orig_key, acct) in &entries {
                    miners.remove(orig_key.as_str())?;
                    merged.pending_grains =
                        merged.pending_grains.saturating_add(acct.pending_grains);
                    merged.paid_grains = merged.paid_grains.saturating_add(acct.paid_grains);
                    merged.accepted_shares =
                        merged.accepted_shares.saturating_add(acct.accepted_shares);
                    merged.rejected_shares =
                        merged.rejected_shares.saturating_add(acct.rejected_shares);
                    merged.blocks_found = merged.blocks_found.saturating_add(acct.blocks_found);
                    if acct.best_difficulty > merged.best_difficulty {
                        merged.best_difficulty = acct.best_difficulty;
                        merged.best_difficulty_agent = acct.best_difficulty_agent.clone();
                        merged.best_difficulty_at = acct.best_difficulty_at;
                    }
                    merged.last_seen = merged.last_seen.max(acct.last_seen);
                }
                let mbytes = serde_json::to_vec(&merged)?;
                miners.insert(canon.as_str(), mbytes.as_slice())?;
                migrated = migrated.saturating_add(entries.len());
            }

            // 2. Rewrite legacy ShareRecord addresses so PPLNS snapshots group by canonical address.
            let mut shares = tx.open_table(SHARES_TABLE)?;
            let mut share_updates: Vec<(u64, ShareRecord)> = Vec::new();
            {
                for item in shares.iter()? {
                    let (seq, v) = item?;
                    let mut rec: ShareRecord = serde_json::from_slice(v.value())?;
                    if let Some(canon) = canonicalize(&rec.address, network) {
                        if canon != rec.address {
                            rec.address = canon;
                            share_updates.push((seq.value(), rec));
                        }
                    }
                }
            }
            for (seq, rec) in share_updates {
                let sbytes = serde_json::to_vec(&rec)?;
                shares.insert(seq, sbytes.as_slice())?;
                migrated = migrated.saturating_add(1);
            }

            // 3. Rewrite PoolBlockRecord finder_address and collapse legacy PPLNS weight keys.
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let mut block_updates: Vec<((u64, String), PoolBlockRecord)> = Vec::new();
            {
                for item in blocks.iter()? {
                    let (k, v) = item?;
                    let (h, hash_key) = k.value();
                    let mut blk: PoolBlockRecord = serde_json::from_slice(v.value())?;
                    let mut changed = false;
                    if !blk.finder_address.is_empty() {
                        if let Some(canon) = canonicalize(&blk.finder_address, network) {
                            if canon != blk.finder_address {
                                blk.finder_address = canon;
                                changed = true;
                            }
                        }
                    }
                    let mut new_weights: BTreeMap<String, u128> = BTreeMap::new();
                    for (addr, weight) in &blk.pplns_weights {
                        let key = canonicalize(addr, network).unwrap_or_else(|| addr.clone());
                        let entry = new_weights.entry(key).or_insert(0);
                        *entry = entry.saturating_add(*weight);
                    }
                    if new_weights != blk.pplns_weights {
                        blk.pplns_weights = new_weights;
                        changed = true;
                    }
                    if changed {
                        block_updates.push(((h, hash_key.to_owned()), blk));
                    }
                }
            }
            for ((h, hash_key), blk) in block_updates {
                let bbytes = serde_json::to_vec(&blk)?;
                blocks.insert((h, hash_key.as_str()), bbytes.as_slice())?;
                migrated = migrated.saturating_add(1);
            }
        }
        tx.commit()?;
        Ok(migrated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scruple::crypto::format_address_bech32m;
    use scruple::params::Network;

    fn open_ledger(tag: &str) -> (PoolLedger, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "scruple_pool_{tag}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        (PoolLedger::open(&dir.join("pool.redb")).unwrap(), dir)
    }

    fn share(l: &PoolLedger, addr: &str, diff: u64) {
        l.record_accepted_share(addr, "w", "a", diff, diff, 1, 1000, 10_000)
            .unwrap();
    }

    fn found(l: &PoolLedger, height: u64, hash: &str, reward: u64, fee_bps: u16, window: u64) {
        l.record_found_block(height, hash, reward, "finder", "w", 2000, 10_000, window, 0, 0, fee_bps)
            .unwrap();
    }

    fn pending(l: &PoolLedger, addr: &str) -> u64 {
        l.get_miner(addr).unwrap().map(|m| m.pending_grains).unwrap_or(0)
    }

    #[test]
    fn series_start_skips_the_period_before_any_data() {
        let mut per_worker = BTreeMap::new();
        per_worker.insert("a".to_owned(), vec![(9000, WorkBucket::default()), (9300, WorkBucket::default())]);
        per_worker.insert("b".to_owned(), vec![(8700, WorkBucket::default())]);
        assert_eq!(series_start(&per_worker, 0, 10_000), 8700);
        assert_eq!(series_start(&per_worker, 9100, 10_000), 9100);
        assert_eq!(series_start(&BTreeMap::new(), 500, 10_000), 500);
        assert_eq!(series_start(&per_worker, 0, 8000), 8000);
    }

    #[test]
    fn aligned_window_is_a_multiple_of_the_sample_step() {
        assert_eq!(aligned_window(86_400, 200), 600);
        assert_eq!(aligned_window(7 * 86_400, 200), 3_300);
        assert_eq!(aligned_window(900, 200), HISTORY_STEP_SECS);
        assert_eq!(aligned_window(0, 0), HISTORY_STEP_SECS);
        for span in [1, 299, 301, 5_000, 123_456, 31_536_000] {
            assert_eq!(aligned_window(span, 200) % HISTORY_STEP_SECS, 0);
        }
    }

    #[test]
    fn aggregate_rates_turns_work_into_hashrate_per_window() {
        let b = |work, accepted| WorkBucket { work, accepted, rejected: 0 };
        let buckets = vec![(0, b(3000, 3)), (300, b(6000, 6)), (900, b(3000, 1))];
        let points = aggregate_rates(&buckets, 0, 1199, 600);
        assert_eq!(points.len(), 2);
        assert_eq!(points[0].timestamp, 0);
        assert_eq!(points[0].hps, 9000 / 600);
        assert_eq!(points[0].accepted, 9);
        assert_eq!(points[1].timestamp, 600);
        assert_eq!(points[1].hps, 3000 / 599);
    }

    #[test]
    fn aggregate_rates_skips_a_window_that_has_barely_started() {
        let b = WorkBucket { work: 9000, accepted: 3, rejected: 0 };
        let points = aggregate_rates(&[(0, b), (300, b)], 0, 340, 300);
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].timestamp, 0);
        let later = aggregate_rates(&[(0, b), (300, b)], 0, 640, 300);
        assert_eq!(later.len(), 2);
        assert_eq!(later[1].hps, 9000 / 300);
    }

    #[test]
    fn aggregate_rates_fills_idle_windows_with_zero() {
        let buckets = vec![(0, WorkBucket { work: 600, accepted: 1, rejected: 0 })];
        let points = aggregate_rates(&buckets, 0, 1800, 300);
        assert_eq!(points.len(), 6);
        assert_eq!(points[0].hps, 2);
        assert!(points[1..].iter().all(|p| p.hps == 0 && p.accepted == 0));
    }

    #[test]
    fn aggregate_rates_ignores_buckets_outside_the_range() {
        let b = WorkBucket { work: 3000, accepted: 1, rejected: 0 };
        let points = aggregate_rates(&[(0, b), (10_000, b)], 3000, 3599, 300);
        assert!(points.iter().all(|p| p.hps == 0));
    }

    #[test]
    fn worker_work_is_bucketed_per_worker_and_survives_reopen() {
        let (l, dir) = open_ledger("workerwork");
        l.record_accepted_share("addr", "a", "x", 100, 100, 1, 1000, 1000).unwrap();
        l.record_accepted_share("addr", "a", "x", 200, 200, 1, 1100, 1000).unwrap();
        l.record_accepted_share("addr", "a", "x", 50, 50, 1, 1000 + HISTORY_STEP_SECS, 1000).unwrap();
        l.record_accepted_share("addr", "b", "x", 70, 70, 1, 1000, 1000).unwrap();
        l.record_rejected_share("addr", "a", 1050).unwrap();
        l.record_accepted_share("other", "a", "x", 999, 999, 1, 1000, 1000).unwrap();
        drop(l);
        let l = PoolLedger::open(&dir.join("pool.redb")).unwrap();
        let work = l.worker_work_since("addr", 0).unwrap();
        assert_eq!(work.len(), 2);
        let a = &work["a"];
        assert_eq!(a.len(), 2);
        assert_eq!(a[0], (history_bucket(1000), WorkBucket { work: 300, accepted: 2, rejected: 1 }));
        assert_eq!(a[1].1, WorkBucket { work: 50, accepted: 1, rejected: 0 });
        assert_eq!(work["b"][0].1.work, 70);
        assert_eq!(l.worker_work_since("addr", history_bucket(1000) + HISTORY_STEP_SECS).unwrap()["a"].len(), 1);
        assert!(l.worker_work_since("nobody", 0).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn miner_series_is_the_sum_of_its_workers() {
        let a = vec![(0, WorkBucket { work: 100, accepted: 1, rejected: 0 }), (300, WorkBucket { work: 50, accepted: 1, rejected: 1 })];
        let b = vec![(0, WorkBucket { work: 20, accepted: 2, rejected: 0 }), (600, WorkBucket { work: 5, accepted: 1, rejected: 0 })];
        let merged = sum_buckets(&[a, b]);
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0], (0, WorkBucket { work: 120, accepted: 3, rejected: 0 }));
        assert_eq!(merged[1].1.rejected, 1);
        assert_eq!(merged[2], (600, WorkBucket { work: 5, accepted: 1, rejected: 0 }));
    }

    #[test]
    fn prune_removes_only_old_worker_work() {
        let (l, dir) = open_ledger("prunework");
        l.record_accepted_share("addr", "a", "x", 10, 10, 1, 1000, 1000).unwrap();
        l.record_accepted_share("addr", "a", "x", 10, 10, 1, 100_000, 1000).unwrap();
        assert_eq!(l.prune_worker_work(50_000).unwrap(), 1);
        let work = l.worker_work_since("addr", 0).unwrap();
        assert_eq!(work["a"].len(), 1);
        assert_eq!(work["a"][0].0, history_bucket(100_000));
        assert_eq!(l.worker_stats_for("addr").unwrap()["a"].accepted_shares, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn worker_stats_split_by_worker_and_survive_reopen() {
        let (l, dir) = open_ledger("workerstats");
        l.record_accepted_share("addr", "rig-a", "a", 100, 100, 1, 10, 1000).unwrap();
        l.record_accepted_share("addr", "rig-a", "a", 300, 300, 1, 20, 1000).unwrap();
        l.record_accepted_share("addr", "rig-b", "a", 50, 50, 1, 30, 1000).unwrap();
        l.record_rejected_share("addr", "rig-a", 40).unwrap();
        l.record_rejected_share("addr", "rig-c", 50).unwrap();
        l.record_accepted_share("addr2", "rig-a", "a", 7, 7, 1, 60, 1000).unwrap();
        drop(l);
        let l = PoolLedger::open(&dir.join("pool.redb")).unwrap();
        let stats = l.worker_stats_for("addr").unwrap();
        assert_eq!(stats.len(), 3);
        let a = &stats["rig-a"];
        assert_eq!((a.accepted_shares, a.rejected_shares, a.accepted_work, a.last_share_at), (2, 1, 400, 40));
        assert_eq!((stats["rig-b"].accepted_shares, stats["rig-b"].rejected_shares), (1, 0));
        assert_eq!((stats["rig-c"].accepted_shares, stats["rig-c"].rejected_shares), (0, 1));
        assert_eq!(l.worker_stats_for("addr2").unwrap().len(), 1);
        assert!(l.worker_stats_for("nobody").unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn worker_stats_add_up_to_the_miner_totals() {
        let (l, dir) = open_ledger("workertotals");
        for w in ["a", "b", "a", "c"] {
            l.record_accepted_share("addr", w, "x", 10, 10, 1, 5, 1000).unwrap();
        }
        l.record_rejected_share("addr", "b", 6).unwrap();
        l.record_rejected_share("addr", "d", 7).unwrap();
        let miner = l.get_miner("addr").unwrap().unwrap();
        let stats = l.worker_stats_for("addr").unwrap();
        assert_eq!(stats.values().map(|s| s.accepted_shares).sum::<u64>(), miner.accepted_shares);
        assert_eq!(stats.values().map(|s| s.rejected_shares).sum::<u64>(), miner.rejected_shares);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn worker_names_with_padding_share_one_counter() {
        let (l, dir) = open_ledger("workertrim");
        l.record_accepted_share("addr", "rig", "x", 10, 10, 1, 5, 1000).unwrap();
        l.record_rejected_share("addr", " rig ", 6).unwrap();
        let stats = l.worker_stats_for("addr").unwrap();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats["rig"].rejected_shares, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn history_keeps_one_sample_per_bucket_and_survives_reopen() {
        let (l, dir) = open_ledger("history");
        let s = |t: u64, hps: u64| HistorySample {
            timestamp: t,
            pool_hps: hps,
            network_hps: 1000,
            workers: 2,
            miners: 1,
        };
        assert!(l.record_history_sample(s(1_000_100, 10)).unwrap());
        assert!(!l.record_history_sample(s(1_000_150, 99)).unwrap());
        assert!(l.record_history_sample(s(1_000_100 + HISTORY_STEP_SECS, 20)).unwrap());
        drop(l);
        let l = PoolLedger::open(&dir.join("pool.redb")).unwrap();
        let all = l.list_history(0).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].pool_hps, 10);
        assert_eq!(all[0].timestamp, history_bucket(1_000_100));
        assert_eq!(l.list_history(all[1].timestamp).unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn downsample_averages_rates_and_keeps_peak_counts() {
        let samples: Vec<HistorySample> = (0..10)
            .map(|i| HistorySample {
                timestamp: i * 300,
                pool_hps: if i % 2 == 0 { 100 } else { 300 },
                network_hps: 5000,
                workers: i as u32,
                miners: 1,
            })
            .collect();
        assert_eq!(downsample_history(&samples, 20).len(), 10);
        let small = downsample_history(&samples, 5);
        assert_eq!(small.len(), 5);
        assert!(small.iter().all(|p| p.pool_hps == 200));
        assert_eq!(small[4].workers, 9);
        assert!(small.windows(2).all(|w| w[0].timestamp < w[1].timestamp));
    }

    #[test]
    fn settle_splits_proportionally_and_conserves_reward() {
        let (l, dir) = open_ledger("split");
        share(&l, "a", 100);
        share(&l, "b", 200);
        share(&l, "c", 300);
        found(&l, 5, "h5", 1_000_000_007, 0, 0);
        l.settle_confirmed_block(5, "h5", 0, None).unwrap();
        let total = pending(&l, "a") + pending(&l, "b") + pending(&l, "c");
        assert_eq!(total, 1_000_000_007);
        assert_eq!(pending(&l, "a"), 166_666_667);
        assert_eq!(pending(&l, "b"), 333_333_335);
        assert_eq!(pending(&l, "c"), 500_000_005);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn settle_with_fee_credits_fee_address_and_conserves_reward() {
        let (l, dir) = open_ledger("fee");
        share(&l, "a", 1);
        share(&l, "b", 1);
        found(&l, 5, "h5", 100_000_001, 250, 0);
        l.settle_confirmed_block(5, "h5", 250, Some("fee")).unwrap();
        assert_eq!(pending(&l, "fee"), 2_500_000);
        assert_eq!(
            pending(&l, "a") + pending(&l, "b") + pending(&l, "fee"),
            100_000_001
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn settle_without_fee_address_charges_no_fee() {
        let (l, dir) = open_ledger("nofee");
        share(&l, "a", 1);
        found(&l, 5, "h5", 1_000, 500, 0);
        l.settle_confirmed_block(5, "h5", 500, None).unwrap();
        assert_eq!(pending(&l, "a"), 1_000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn settle_fee_is_capped_at_fifty_percent() {
        let (l, dir) = open_ledger("feecap");
        share(&l, "a", 1);
        found(&l, 5, "h5", 1_000, 10_000, 0);
        l.settle_confirmed_block(5, "h5", 10_000, Some("fee")).unwrap();
        assert_eq!(pending(&l, "fee"), 500);
        assert_eq!(pending(&l, "a"), 500);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn settle_uses_fee_bps_recorded_when_block_was_found() {
        let (l, dir) = open_ledger("feesnap");
        share(&l, "a", 1);
        found(&l, 5, "h5", 10_000, 100, 0);
        l.settle_confirmed_block(5, "h5", 400, Some("fee")).unwrap();
        assert_eq!(pending(&l, "fee"), 100);
        assert_eq!(pending(&l, "a"), 9_900);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn settle_twice_credits_once() {
        let (l, dir) = open_ledger("twice");
        share(&l, "a", 1);
        found(&l, 5, "h5", 1_000, 0, 0);
        l.settle_confirmed_block(5, "h5", 0, None).unwrap();
        l.settle_confirmed_block(5, "h5", 0, None).unwrap();
        assert_eq!(pending(&l, "a"), 1_000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn orphaned_block_credits_nothing_and_cannot_be_settled() {
        let (l, dir) = open_ledger("orphan");
        share(&l, "a", 1);
        found(&l, 5, "h5", 1_000, 0, 0);
        l.mark_block_orphaned(5, "h5").unwrap();
        l.settle_confirmed_block(5, "h5", 0, None).unwrap();
        assert_eq!(pending(&l, "a"), 0);
        let blk = &l.list_blocks().unwrap()[0];
        assert_eq!(blk.status, BlockStatus::Orphaned);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_blocks_at_the_same_height_are_kept_apart() {
        let (l, dir) = open_ledger("sameheight");
        share(&l, "a", 1);
        found(&l, 5, "h5a", 1_000, 0, 0);
        found(&l, 5, "h5b", 2_000, 0, 0);
        assert_eq!(l.list_blocks().unwrap().len(), 2);
        l.mark_block_orphaned(5, "h5a").unwrap();
        l.settle_confirmed_block(5, "h5b", 0, None).unwrap();
        assert_eq!(pending(&l, "a"), 2_000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recording_the_same_block_twice_is_a_no_op() {
        let (l, dir) = open_ledger("dupblock");
        share(&l, "a", 1);
        found(&l, 5, "h5", 1_000, 0, 0);
        found(&l, 5, "h5", 1_000, 0, 0);
        assert_eq!(l.list_blocks().unwrap().len(), 1);
        assert_eq!(l.get_miner("finder").unwrap().unwrap().blocks_found, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pplns_window_is_bounded_by_work_not_share_count() {
        let (l, dir) = open_ledger("window");
        share(&l, "old", 1_000);
        share(&l, "mid", 400);
        share(&l, "new", 300);
        found(&l, 5, "h5", 1_000, 0, 500);
        let blk = &l.list_blocks().unwrap()[0];
        assert_eq!(blk.pplns_weights.get("new"), Some(&300));
        assert_eq!(blk.pplns_weights.get("mid"), Some(&200));
        assert_eq!(blk.pplns_weights.get("old"), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pplns_window_respects_share_count_cap() {
        let (l, dir) = open_ledger("windowcap");
        for _ in 0..5 {
            share(&l, "a", 10);
        }
        l.record_found_block(5, "h5", 1_000, "f", "w", 1, 2, 0, 0, 0, 0)
            .unwrap();
        let blk = &l.list_blocks().unwrap()[0];
        assert_eq!(blk.pplns_weights.get("a"), Some(&20));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn block_without_shares_goes_to_the_finder() {
        let (l, dir) = open_ledger("finder");
        found(&l, 5, "h5", 1_000, 0, 0);
        l.settle_confirmed_block(5, "h5", 0, None).unwrap();
        assert_eq!(pending(&l, "finder"), 1_000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn payout_for(l: &PoolLedger, txid: &str, rows: &[(&str, u64, u64)]) -> PendingPayout {
        let _ = l;
        PendingPayout {
            txid_hex: txid.into(),
            raw_hex: "00".into(),
            debits_and_payouts: rows.iter().map(|(a, d, p)| ((*a).into(), *d, *p)).collect(),
            spent_outpoints: Vec::new(),
            fee_paid_grains: 0,
            fee_charged_grains: rows.iter().map(|(_, d, p)| d - p).sum(),
            created_at: 1,
        }
    }

    fn settled_miners(l: &PoolLedger) {
        share(l, "a", 1);
        share(l, "b", 1);
        found(l, 5, "h5", 20_000_000, 0, 0);
        l.settle_confirmed_block(5, "h5", 0, None).unwrap();
    }

    #[test]
    fn prepare_payout_debits_before_broadcast_and_complete_records_it() {
        let (l, dir) = open_ledger("prep");
        settled_miners(&l);
        let p = payout_for(&l, "tx1", &[("a", 10_000_000, 9_990_000), ("b", 10_000_000, 9_990_000)]);
        l.prepare_payout(&p).unwrap();
        assert_eq!(pending(&l, "a"), 0);
        assert_eq!(l.list_pending_payouts().unwrap().len(), 1);
        assert!(l.list_payouts(10).unwrap().is_empty());

        let rec = l.complete_payout("tx1", 9).unwrap().unwrap();
        assert_eq!(rec.total_grains, 19_980_000);
        assert_eq!(rec.fee_charged_grains, 20_000);
        assert_eq!(l.get_miner("a").unwrap().unwrap().paid_grains, 9_990_000);
        assert!(l.list_pending_payouts().unwrap().is_empty());
        assert!(l.complete_payout("tx1", 9).unwrap().is_none());
        assert_eq!(l.list_payouts(10).unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn abort_payout_restores_balances_exactly_once() {
        let (l, dir) = open_ledger("abort");
        settled_miners(&l);
        let before = pending(&l, "a");
        let p = payout_for(&l, "tx1", &[("a", before, before - 1_000)]);
        l.prepare_payout(&p).unwrap();
        assert_eq!(pending(&l, "a"), 0);
        assert!(l.abort_payout("tx1").unwrap());
        assert!(!l.abort_payout("tx1").unwrap());
        assert_eq!(pending(&l, "a"), before);
        assert_eq!(l.get_miner("a").unwrap().unwrap().paid_grains, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prepare_payout_rejects_overdraft_and_double_prepare() {
        let (l, dir) = open_ledger("overdraft");
        settled_miners(&l);
        let too_much = payout_for(&l, "tx1", &[("a", 999_999_999, 999_999_000)]);
        assert!(l.prepare_payout(&too_much).is_err());
        assert_eq!(pending(&l, "a"), 10_000_000);

        let ok = payout_for(&l, "tx2", &[("a", 10_000_000, 9_999_000)]);
        l.prepare_payout(&ok).unwrap();
        assert!(l.prepare_payout(&ok).is_err());
        let unknown = payout_for(&l, "tx3", &[("nobody", 1, 1)]);
        assert!(l.prepare_payout(&unknown).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prepared_payout_survives_reopen_and_is_not_paid_twice() {
        let (l, dir) = open_ledger("reopen");
        settled_miners(&l);
        let p = payout_for(&l, "tx1", &[("a", 10_000_000, 9_999_000)]);
        l.prepare_payout(&p).unwrap();
        drop(l);
        let l = PoolLedger::open(&dir.join("pool.redb")).unwrap();
        assert_eq!(pending(&l, "a"), 0);
        let leftovers = l.list_pending_payouts().unwrap();
        assert_eq!(leftovers.len(), 1);
        assert_eq!(leftovers[0].txid_hex, "tx1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pool_liabilities_equal_credits_minus_payouts() {
        let (l, dir) = open_ledger("conserve");
        settled_miners(&l);
        let p = payout_for(&l, "tx1", &[("a", 10_000_000, 9_999_000)]);
        l.prepare_payout(&p).unwrap();
        l.complete_payout("tx1", 1).unwrap();
        let miners = l.list_miners().unwrap();
        let pending_sum: u64 = miners.iter().map(|m| m.pending_grains).sum();
        let paid_sum: u64 = miners.iter().map(|m| m.paid_grains).sum();
        let fee_charged: u64 = l.list_payouts(10).unwrap().iter().map(|r| r.fee_charged_grains).sum();
        assert_eq!(pending_sum + paid_sum + fee_charged, 20_000_000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn migrate_legacy_addresses_merges_balances_shares_and_weights_idempotently() {
        let dir = std::env::temp_dir().join(format!(
            "scruple_pool_mig_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ledger = PoolLedger::open(&dir.join("pool.redb")).unwrap();
        let hash = [0x11u8; 32];
        let legacy = format!("xsl1:{}", hex::encode(hash));
        let bech = format_address_bech32m(Network::Mainnet, 1, &hash);
        assert_ne!(legacy, bech);

        // Record shares, accepted work, rejected work, and blocks split across legacy and bech32m.
        ledger
            .record_accepted_share(&legacy, "rig1", "scruple-cli", 100, 100, 10, 1000, 100)
            .unwrap();
        ledger
            .record_accepted_share(&bech, "rig2", "scruple-gui", 250, 250, 11, 1005, 100)
            .unwrap();
        ledger.record_rejected_share(&legacy, "rig1", 1006).unwrap();

        let blk = ledger
            .record_found_block(
                12,
                "deadbeef",
                1_000_000_000,
                &legacy,
                "rig1",
                1010,
                100,
                0,
                350,
                500,
                0,
            )
            .unwrap();
        assert_eq!(blk.finder_address, legacy);
        assert_eq!(blk.pplns_weights.get(&legacy).copied(), Some(100));
        assert_eq!(blk.pplns_weights.get(&bech).copied(), Some(250));

        // Seed differing balances & best difficulty under both keys directly in MINERS_TABLE.
        {
            let _g = ledger.write_lock.lock().unwrap();
            let tx = ledger.db.begin_write().unwrap();
            {
                let mut miners = tx.open_table(MINERS_TABLE).unwrap();
                let m_legacy = MinerAccount {
                    address: legacy.clone(),
                    pending_grains: 400_000,
                    paid_grains: 100_000,
                    accepted_shares: 1,
                    rejected_shares: 1,
                    best_difficulty: 999,
                    best_difficulty_agent: "scruple-cli".into(),
                    best_difficulty_at: 1001,
                    blocks_found: 1,
                    last_seen: 1010,
                };
                let m_bech = MinerAccount {
                    address: bech.clone(),
                    pending_grains: 600_000,
                    paid_grains: 250_000,
                    accepted_shares: 1,
                    rejected_shares: 0,
                    best_difficulty: 250,
                    best_difficulty_agent: "scruple-gui".into(),
                    best_difficulty_at: 1005,
                    blocks_found: 0,
                    last_seen: 1015,
                };
                miners
                    .insert(
                        legacy.as_str(),
                        serde_json::to_vec(&m_legacy).unwrap().as_slice(),
                    )
                    .unwrap();
                miners
                    .insert(
                        bech.as_str(),
                        serde_json::to_vec(&m_bech).unwrap().as_slice(),
                    )
                    .unwrap();
            }
            tx.commit().unwrap();
        }

        let moved = ledger.migrate_legacy_addresses(Network::Mainnet).unwrap();
        assert!(moved >= 4);

        // Old legacy key removed; Bech32m holds merged totals and highest difficulty metadata.
        assert!(ledger.get_miner(&legacy).unwrap().is_none());
        let merged = ledger.get_miner(&bech).unwrap().expect("canonical miner");
        assert_eq!(merged.address, bech);
        assert_eq!(merged.pending_grains, 1_000_000);
        assert_eq!(merged.paid_grains, 350_000);
        assert_eq!(merged.accepted_shares, 2);
        assert_eq!(merged.rejected_shares, 1);
        assert_eq!(merged.blocks_found, 1);
        assert_eq!(merged.best_difficulty, 999);
        assert_eq!(merged.best_difficulty_agent, "scruple-cli");
        assert_eq!(merged.last_seen, 1015);

        let blks = ledger.list_blocks().unwrap();
        assert_eq!(blks.len(), 1);
        assert_eq!(blks[0].finder_address, bech);
        assert_eq!(blks[0].pplns_weights.len(), 1);
        assert_eq!(blks[0].pplns_weights.get(&bech).copied(), Some(350));

        // Second pass must be a clean no-op.
        assert_eq!(
            ledger.migrate_legacy_addresses(Network::Mainnet).unwrap(),
            0
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
