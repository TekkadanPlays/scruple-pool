use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const SHARES_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("shares");
const BLOCKS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("blocks");
const MINERS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("miners");
const PAYOUTS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("payouts");
const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("meta");
const HISTORY_1M_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("history_1m");
const HISTORY_1H_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("history_1h");

const META_NEXT_SHARE_SEQ: &str = "next_share_seq";
const META_NEXT_PAYOUT_SEQ: &str = "next_payout_seq";
const META_POOL_CREATED_AT: &str = "pool_created_at_unix";
const META_CUMULATIVE_UPTIME_SECS: &str = "cumulative_uptime_secs";
const META_LAST_HEARTBEAT_UNIX: &str = "last_heartbeat_unix";

const HISTORY_1M_RETENTION_SECS: u64 = 7 * 86_400;
const HISTORY_1M_MAX_POINTS: usize = 10_080;
const HISTORY_1H_RETENTION_SECS: u64 = 365 * 86_400;
const HISTORY_1H_MAX_POINTS: usize = 8_760;
const BRIEF_RESTART_GAP_SECS: u64 = 900;
const MAX_BACKFILL_GAP_HOURS: u64 = 720;

#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("redb storage error: {0}")]
    Db(String),
    #[error("serialization error: {0}")]
    Codec(#[from] serde_json::Error),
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
    pub recipients: Vec<(String, u64)>,
    #[serde(default)]
    pub recipient_count: usize,
    pub timestamp: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryPointRecord {
    pub timestamp: u64,
    pub hashrate_hps: u64,
    pub active_workers: usize,
    #[serde(default)]
    pub network_hashrate_hps: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HourlyRollupRecord {
    pub timestamp: u64,
    pub sum_pool_hps: u128,
    pub sum_net_hps: u128,
    pub max_workers: usize,
    pub samples: u64,
}

impl HourlyRollupRecord {
    pub fn avg_pool_hps(&self) -> u64 {
        let denom = u128::from(self.samples.max(1));
        (self.sum_pool_hps / denom).min(u128::from(u64::MAX)) as u64
    }

    pub fn avg_net_hps(&self) -> u64 {
        let denom = u128::from(self.samples.max(1));
        (self.sum_net_hps / denom).min(u128::from(u64::MAX)) as u64
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UptimeSnapshot {
    pub pool_created_at: u64,
    pub cumulative_uptime_secs: u64,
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
            let _ = tx.open_table(BLOCKS_TABLE)?;
            let _ = tx.open_table(MINERS_TABLE)?;
            let _ = tx.open_table(PAYOUTS_TABLE)?;
            let _ = tx.open_table(META_TABLE)?;
            let _ = tx.open_table(HISTORY_1M_TABLE)?;
            let _ = tx.open_table(HISTORY_1H_TABLE)?;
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
        timestamp: u64,
    ) -> Result<MinerAccount, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let mut miner;
        {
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

    /// Snapshot recent PPLNS share weights and persist an immature pool block record.
    #[allow(clippy::too_many_arguments)]
    pub fn record_found_block(
        &self,
        height: u64,
        hash_hex: &str,
        reward_grains: u64,
        finder_address: &str,
        finder_worker: &str,
        timestamp: u64,
        pplns_window: usize,
        round_work: u64,
        expected_work: u64,
    ) -> Result<PoolBlockRecord, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let rec;
        {
            let shares = tx.open_table(SHARES_TABLE)?;
            let mut all_recent: Vec<ShareRecord> = Vec::new();
            for item in shares.iter()?.rev().take(pplns_window.max(1)) {
                let (_, val) = item?;
                all_recent.push(serde_json::from_slice(val.value())?);
            }
            let mut weights: BTreeMap<String, u128> = BTreeMap::new();
            for s in all_recent {
                *weights.entry(s.address).or_insert(0) += u128::from(s.difficulty.max(1));
            }
            if weights.is_empty() {
                weights.insert(finder_address.to_owned(), 1);
            }

            let effort_pct = if expected_work > 0 {
                (round_work as f64 / expected_work as f64) * 100.0
            } else {
                0.0
            };

            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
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
            };
            let bbytes = serde_json::to_vec(&rec)?;
            blocks.insert(height, bbytes.as_slice())?;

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

    pub fn list_all_payouts(&self) -> Result<Vec<PayoutRecord>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(PAYOUTS_TABLE)?;
        let mut out = Vec::new();
        for item in table.iter()? {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn import_seed_history(&self, points: &[HistoryPointRecord]) -> Result<usize, LedgerError> {
        if points.is_empty() {
            return Ok(0);
        }
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let mut imported = 0usize;
        {
            let mut h1m = tx.open_table(HISTORY_1M_TABLE)?;
            let mut h1h = tx.open_table(HISTORY_1H_TABLE)?;
            let mut new_hourly: BTreeMap<u64, HourlyRollupRecord> = BTreeMap::new();

            for pt in points {
                if pt.timestamp == 0 {
                    continue;
                }
                let bucket_1m = (pt.timestamp / 60) * 60;
                if h1m.get(bucket_1m)?.is_none() {
                    let norm = HistoryPointRecord {
                        timestamp: bucket_1m,
                        hashrate_hps: pt.hashrate_hps,
                        active_workers: pt.active_workers,
                        network_hashrate_hps: pt.network_hashrate_hps,
                    };
                    let bytes = serde_json::to_vec(&norm)?;
                    h1m.insert(bucket_1m, bytes.as_slice())?;
                    imported = imported.saturating_add(1);
                }

                let bucket_1h = (bucket_1m / 3600) * 3600;
                if h1h.get(bucket_1h)?.is_none() {
                    let entry = new_hourly.entry(bucket_1h).or_insert(HourlyRollupRecord {
                        timestamp: bucket_1h,
                        sum_pool_hps: 0,
                        sum_net_hps: 0,
                        max_workers: 0,
                        samples: 0,
                    });
                    entry.sum_pool_hps = entry
                        .sum_pool_hps
                        .saturating_add(u128::from(pt.hashrate_hps));
                    entry.sum_net_hps = entry
                        .sum_net_hps
                        .saturating_add(u128::from(pt.network_hashrate_hps));
                    entry.max_workers = entry.max_workers.max(pt.active_workers);
                    entry.samples = entry.samples.saturating_add(1);
                }
            }

            for (bucket_1h, rollup) in new_hourly {
                let bytes = serde_json::to_vec(&rollup)?;
                h1h.insert(bucket_1h, bytes.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(imported)
    }

    pub fn backfill_and_recover_uptime(
        &self,
        now_secs: u64,
        target_block_time_secs: u64,
        seed_uptime_secs: Option<u64>,
    ) -> Result<UptimeSnapshot, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let snap;
        {
            let blocks_tbl = tx.open_table(BLOCKS_TABLE)?;
            let payouts_tbl = tx.open_table(PAYOUTS_TABLE)?;
            let shares_tbl = tx.open_table(SHARES_TABLE)?;
            let h1m_tbl = tx.open_table(HISTORY_1M_TABLE)?;
            let mut h1h_tbl = tx.open_table(HISTORY_1H_TABLE)?;
            let mut meta = tx.open_table(META_TABLE)?;

            let mut blocks = Vec::new();
            for item in blocks_tbl.iter()? {
                let (_, val) = item?;
                let rec: PoolBlockRecord = serde_json::from_slice(val.value())?;
                if rec.timestamp > 0 {
                    blocks.push(rec);
                }
            }
            blocks.sort_by_key(|b| (b.timestamp, b.height));

            let mut candidates: Vec<u64> = Vec::new();
            let b0_start = if let Some(b0) = blocks.first() {
                let dt0 = if let Some(b1) = blocks.get(1) {
                    if b1.timestamp > b0.timestamp && b1.round_work > 0 {
                        let span = (b1.timestamp - b0.timestamp).max(60);
                        let hps1 = (b1.round_work / span).max(1);
                        (b0.round_work / hps1).clamp(300, 86_400)
                    } else {
                        3_600
                    }
                } else {
                    3_600
                };
                let start = b0.timestamp.saturating_sub(dt0);
                if start > 1_700_000_000 {
                    candidates.push(start);
                }
                Some(start)
            } else {
                None
            };

            if let Some(res) = payouts_tbl.iter()?.next() {
                let (_, val) = res?;
                let p: PayoutRecord = serde_json::from_slice(val.value())?;
                if p.timestamp > 1_700_000_000 {
                    candidates.push(p.timestamp);
                }
            }
            if let Some(res) = shares_tbl.iter()?.next() {
                let (_, val) = res?;
                let s: ShareRecord = serde_json::from_slice(val.value())?;
                if s.timestamp > 1_700_000_000 {
                    candidates.push(s.timestamp);
                }
            }
            if let Some(res) = h1m_tbl.iter()?.next() {
                let (k, _) = res?;
                let ts = k.value();
                if ts > 1_700_000_000 {
                    candidates.push(ts);
                }
            }
            if let Some(res) = h1h_tbl.iter()?.next() {
                let (k, _) = res?;
                let ts = k.value();
                if ts > 1_700_000_000 {
                    candidates.push(ts);
                }
            }

            let discovered_birth = candidates.into_iter().min().unwrap_or(now_secs);
            let existing_birth = meta.get(META_POOL_CREATED_AT)?.map(|v| v.value());
            let pool_created_at = match existing_birth {
                Some(eb) if eb > 0 && eb <= discovered_birth => eb,
                _ => {
                    meta.insert(META_POOL_CREATED_AT, discovered_birth)?;
                    discovered_birth
                }
            };

            // Backfill hourly pool & network hashrate rollups from consecutive found blocks.
            if let Some(first_start) = b0_start {
                for (idx, b) in blocks.iter().enumerate() {
                    let prev_ts = if idx == 0 {
                        first_start
                    } else {
                        blocks[idx - 1].timestamp
                    };
                    let dt = b.timestamp.saturating_sub(prev_ts).max(60);
                    let work = if b.round_work > 0 {
                        b.round_work
                    } else {
                        b.pplns_weights
                            .values()
                            .copied()
                            .sum::<u128>()
                            .min(u128::from(u64::MAX)) as u64
                    };
                    let pool_hps = work / dt;
                    let net_hps = if b.expected_work > 0 {
                        b.expected_work / target_block_time_secs.max(1)
                    } else {
                        0
                    };
                    let workers = b.pplns_weights.len().max(1);
                    let end_h = (b.timestamp / 3600) * 3600;
                    let start_h = ((prev_ts / 3600) * 3600)
                        .max(end_h.saturating_sub((MAX_BACKFILL_GAP_HOURS - 1) * 3600));
                    let mut h = start_h;
                    while h <= end_h {
                        if h1h_tbl.get(h)?.is_none() {
                            let rec = HourlyRollupRecord {
                                timestamp: h,
                                sum_pool_hps: u128::from(pool_hps),
                                sum_net_hps: u128::from(net_hps),
                                max_workers: workers,
                                samples: 1,
                            };
                            let bytes = serde_json::to_vec(&rec)?;
                            h1h_tbl.insert(h, bytes.as_slice())?;
                        }
                        match h.checked_add(3600) {
                            Some(next) => h = next,
                            None => break,
                        }
                    }
                }
            }

            let existing_cum = meta.get(META_CUMULATIVE_UPTIME_SECS)?.map(|v| v.value());
            let last_hb = meta
                .get(META_LAST_HEARTBEAT_UNIX)?
                .map(|v| v.value())
                .unwrap_or(0);
            let cum = match existing_cum {
                None => now_secs
                    .saturating_sub(pool_created_at)
                    .max(seed_uptime_secs.unwrap_or(0)),
                Some(prev) => {
                    if last_hb > 0
                        && now_secs > last_hb
                        && (now_secs - last_hb) <= BRIEF_RESTART_GAP_SECS
                    {
                        prev.saturating_add(now_secs - last_hb)
                    } else {
                        prev
                    }
                }
            };
            meta.insert(META_CUMULATIVE_UPTIME_SECS, cum)?;
            meta.insert(META_LAST_HEARTBEAT_UNIX, now_secs)?;

            snap = UptimeSnapshot {
                pool_created_at,
                cumulative_uptime_secs: cum,
            };
        }
        tx.commit()?;
        Ok(snap)
    }

    pub fn record_history_sample_and_heartbeat(
        &self,
        pt: &HistoryPointRecord,
        now_secs: u64,
    ) -> Result<UptimeSnapshot, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let snap;
        {
            let mut h1m = tx.open_table(HISTORY_1M_TABLE)?;
            let mut h1h = tx.open_table(HISTORY_1H_TABLE)?;
            let mut meta = tx.open_table(META_TABLE)?;

            let ts_1m = (pt.timestamp.max(1) / 60) * 60;
            let norm = HistoryPointRecord {
                timestamp: ts_1m,
                hashrate_hps: pt.hashrate_hps,
                active_workers: pt.active_workers,
                network_hashrate_hps: pt.network_hashrate_hps,
            };
            h1m.insert(ts_1m, serde_json::to_vec(&norm)?.as_slice())?;

            let cutoff_1m = now_secs.saturating_sub(HISTORY_1M_RETENTION_SECS);
            let stale_1m: Vec<u64> = h1m
                .range(..cutoff_1m)?
                .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                .collect();
            for k in stale_1m {
                let _ = h1m.remove(k)?;
            }
            let len_1m = h1m.len()? as usize;
            if len_1m > HISTORY_1M_MAX_POINTS {
                let excess = len_1m - HISTORY_1M_MAX_POINTS;
                let extra: Vec<u64> = h1m
                    .iter()?
                    .take(excess)
                    .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                    .collect();
                for k in extra {
                    let _ = h1m.remove(k)?;
                }
            }

            let ts_1h = (pt.timestamp.max(1) / 3600) * 3600;
            let mut hourly = match h1h.get(ts_1h)? {
                Some(v) => serde_json::from_slice::<HourlyRollupRecord>(v.value())?,
                None => HourlyRollupRecord {
                    timestamp: ts_1h,
                    sum_pool_hps: 0,
                    sum_net_hps: 0,
                    max_workers: 0,
                    samples: 0,
                },
            };
            hourly.sum_pool_hps = hourly
                .sum_pool_hps
                .saturating_add(u128::from(pt.hashrate_hps));
            hourly.sum_net_hps = hourly
                .sum_net_hps
                .saturating_add(u128::from(pt.network_hashrate_hps));
            hourly.max_workers = hourly.max_workers.max(pt.active_workers);
            hourly.samples = hourly.samples.saturating_add(1);
            h1h.insert(ts_1h, serde_json::to_vec(&hourly)?.as_slice())?;

            let cutoff_1h = now_secs.saturating_sub(HISTORY_1H_RETENTION_SECS);
            let stale_1h: Vec<u64> = h1h
                .range(..cutoff_1h)?
                .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                .collect();
            for k in stale_1h {
                let _ = h1h.remove(k)?;
            }
            let len_1h = h1h.len()? as usize;
            if len_1h > HISTORY_1H_MAX_POINTS {
                let excess = len_1h - HISTORY_1H_MAX_POINTS;
                let extra: Vec<u64> = h1h
                    .iter()?
                    .take(excess)
                    .filter_map(|r| r.ok().map(|(k, _)| k.value()))
                    .collect();
                for k in extra {
                    let _ = h1h.remove(k)?;
                }
            }

            let pool_created_at = meta
                .get(META_POOL_CREATED_AT)?
                .map(|v| v.value())
                .unwrap_or(now_secs);
            let prev_cum = meta
                .get(META_CUMULATIVE_UPTIME_SECS)?
                .map(|v| v.value())
                .unwrap_or(0);
            let last_hb = meta
                .get(META_LAST_HEARTBEAT_UNIX)?
                .map(|v| v.value())
                .unwrap_or(0);
            let cum = if now_secs > last_hb {
                let delta = if last_hb > 0 && (now_secs - last_hb) <= BRIEF_RESTART_GAP_SECS {
                    now_secs - last_hb
                } else {
                    60
                };
                prev_cum.saturating_add(delta)
            } else {
                prev_cum
            };
            meta.insert(META_CUMULATIVE_UPTIME_SECS, cum)?;
            meta.insert(META_LAST_HEARTBEAT_UNIX, now_secs)?;

            snap = UptimeSnapshot {
                pool_created_at,
                cumulative_uptime_secs: cum,
            };
        }
        tx.commit()?;
        Ok(snap)
    }

    pub fn load_history_1m_since(
        &self,
        cutoff_unix: u64,
    ) -> Result<Vec<HistoryPointRecord>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(HISTORY_1M_TABLE)?;
        let mut out = Vec::new();
        for item in table.range(cutoff_unix..)? {
            let (_, val) = item?;
            out.push(serde_json::from_slice(val.value())?);
        }
        Ok(out)
    }

    pub fn load_history_1h_since(
        &self,
        cutoff_unix: u64,
    ) -> Result<Vec<HistoryPointRecord>, LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(HISTORY_1H_TABLE)?;
        let mut out = Vec::new();
        for item in table.range(cutoff_unix..)? {
            let (_, val) = item?;
            let rec: HourlyRollupRecord = serde_json::from_slice(val.value())?;
            out.push(HistoryPointRecord {
                timestamp: rec.timestamp,
                hashrate_hps: rec.avg_pool_hps(),
                active_workers: rec.max_workers,
                network_hashrate_hps: rec.avg_net_hps(),
            });
        }
        Ok(out)
    }

    pub fn current_pplns_share_for_address(
        &self,
        address: &str,
        pplns_window: usize,
    ) -> Result<(u128, u128), LedgerError> {
        let tx = self.db.begin_read()?;
        let table = tx.open_table(SHARES_TABLE)?;
        let mut miner_weight: u128 = 0;
        let mut total_weight: u128 = 0;
        for item in table.iter()?.rev().take(pplns_window.max(1)) {
            let (_, val) = item?;
            let rec: ShareRecord = serde_json::from_slice(val.value())?;
            let w = u128::from(rec.difficulty.max(1));
            total_weight = total_weight.saturating_add(w);
            if rec.address == address {
                miner_weight = miner_weight.saturating_add(w);
            }
        }
        Ok((miner_weight, total_weight))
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

    pub fn mark_block_orphaned(&self, height: u64) -> Result<(), LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        {
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let rec_opt: Option<PoolBlockRecord> = blocks
                .get(height)?
                .map(|raw| serde_json::from_slice(raw.value()))
                .transpose()?;
            if let Some(mut rec) = rec_opt {
                rec.status = BlockStatus::Orphaned;
                rec.settled = true;
                let bytes = serde_json::to_vec(&rec)?;
                blocks.insert(height, bytes.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Confirm a matured pool block and credit fee + proportional PPLNS rewards to miner balances.
    pub fn settle_confirmed_block(
        &self,
        height: u64,
        fee_bps: u16,
        fee_address: Option<&str>,
    ) -> Result<(), LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        {
            let mut blocks = tx.open_table(BLOCKS_TABLE)?;
            let mut miners = tx.open_table(MINERS_TABLE)?;
            let blk_opt: Option<PoolBlockRecord> = blocks
                .get(height)?
                .map(|raw| serde_json::from_slice(raw.value()))
                .transpose()?;
            let Some(mut blk) = blk_opt else {
                return Ok(());
            };
            if blk.settled {
                return Ok(());
            }

            let eff_fee_bps = u64::from(fee_bps.min(5_000));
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
            blocks.insert(height, bbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Deduct paid/fee grains from miner pending balances and append a confirmed PayoutRecord.
    pub fn record_payout(
        &self,
        txid_hex: &str,
        debits_and_payouts: &[(String, u64, u64)],
        tx_fee_grains: u64,
        timestamp: u64,
    ) -> Result<PayoutRecord, LedgerError> {
        let _guard = self.write_lock.lock().unwrap();
        let tx = self.db.begin_write()?;
        let payout_rec;
        {
            let mut meta = tx.open_table(META_TABLE)?;
            let id = meta
                .get(META_NEXT_PAYOUT_SEQ)?
                .map(|v| v.value())
                .unwrap_or(1);
            meta.insert(META_NEXT_PAYOUT_SEQ, id + 1)?;

            let mut miners = tx.open_table(MINERS_TABLE)?;
            let mut recipients = Vec::with_capacity(debits_and_payouts.len());
            let mut total_sent = 0u64;

            for (addr, debit_pending, paid_net) in debits_and_payouts {
                let acct_opt: Option<MinerAccount> = miners
                    .get(addr.as_str())?
                    .map(|raw| serde_json::from_slice(raw.value()))
                    .transpose()?;
                if let Some(mut acct) = acct_opt {
                    acct.pending_grains = acct.pending_grains.saturating_sub(*debit_pending);
                    acct.paid_grains = acct.paid_grains.saturating_add(*paid_net);
                    let mbytes = serde_json::to_vec(&acct)?;
                    miners.insert(addr.as_str(), mbytes.as_slice())?;
                }
                recipients.push((addr.clone(), *paid_net));
                total_sent = total_sent.saturating_add(*paid_net);
            }

            payout_rec = PayoutRecord {
                id,
                txid_hex: txid_hex.to_owned(),
                total_grains: total_sent,
                fee_paid_grains: tx_fee_grains,
                recipient_count: recipients.len(),
                recipients,
                timestamp,
            };
            let mut payouts = tx.open_table(PAYOUTS_TABLE)?;
            let pbytes = serde_json::to_vec(&payout_rec)?;
            payouts.insert(id, pbytes.as_slice())?;
        }
        tx.commit()?;
        Ok(payout_rec)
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
            let mut block_updates: Vec<(u64, PoolBlockRecord)> = Vec::new();
            {
                for item in blocks.iter()? {
                    let (h, v) = item?;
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
                        block_updates.push((h.value(), blk));
                    }
                }
            }
            for (h, blk) in block_updates {
                let bbytes = serde_json::to_vec(&blk)?;
                blocks.insert(h, bbytes.as_slice())?;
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
        ledger.record_rejected_share(&legacy, 1006).unwrap();

        let blk = ledger
            .record_found_block(
                12,
                "deadbeef",
                1_000_000_000,
                &legacy,
                "rig1",
                1010,
                100,
                350,
                500,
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

    #[test]
    fn backfill_history_and_uptime_survives_restarts() {
        let dir = std::env::temp_dir().join(format!(
            "scruple_pool_hist_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ledger = PoolLedger::open(&dir.join("pool.redb")).unwrap();
        let addr = "xsl1p0000000000000000000000000000000000000000000000000000";

        let t0 = 1_796_780_000u64;
        ledger
            .record_accepted_share(addr, "r1", "scruple", 1000, 1000, 10, t0 + 100, 100)
            .unwrap();
        ledger
            .record_found_block(
                100,
                "aa",
                100_000_000,
                addr,
                "r1",
                t0 + 7_200,
                100,
                720_000,
                1_500_000,
            )
            .unwrap();
        ledger
            .record_found_block(
                105,
                "bb",
                100_000_000,
                addr,
                "r1",
                t0 + 14_400,
                100,
                1_440_000,
                1_500_000,
            )
            .unwrap();

        let snap1 = ledger
            .backfill_and_recover_uptime(t0 + 21_600, 300, Some(1_000))
            .unwrap();
        assert!(snap1.pool_created_at <= t0 + 100);
        assert!(snap1.cumulative_uptime_secs >= 21_500);

        let h1h = ledger.load_history_1h_since(0).unwrap();
        assert!(h1h.len() >= 2, "expected backfilled hourly points");
        assert!(h1h
            .iter()
            .any(|p| p.hashrate_hps > 0 && p.network_hashrate_hps > 0));

        // Simulate a heartbeat + brief 90s restart gap.
        let snap2 = ledger
            .record_history_sample_and_heartbeat(
                &HistoryPointRecord {
                    timestamp: t0 + 21_660,
                    hashrate_hps: 123_456,
                    active_workers: 5,
                    network_hashrate_hps: 2_000_000,
                },
                t0 + 21_660,
            )
            .unwrap();
        let snap3 = ledger
            .backfill_and_recover_uptime(t0 + 21_750, 300, None)
            .unwrap();
        assert_eq!(
            snap3.cumulative_uptime_secs,
            snap2.cumulative_uptime_secs + 90
        );

        let h1m = ledger.load_history_1m_since(t0).unwrap();
        assert_eq!(h1m.len(), 1);
        assert_eq!(h1m[0].hashrate_hps, 123_456);
        assert_eq!(h1m[0].network_hashrate_hps, 2_000_000);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
