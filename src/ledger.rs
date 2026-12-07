use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const SHARES_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("shares");
const BLOCKS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("blocks");
const MINERS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("miners");
const PAYOUTS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("payouts");
const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("meta");

const META_NEXT_SHARE_SEQ: &str = "next_share_seq";
const META_NEXT_PAYOUT_SEQ: &str = "next_payout_seq";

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
}
