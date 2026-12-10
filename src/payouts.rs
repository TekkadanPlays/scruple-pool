use std::collections::HashSet;
use std::sync::Arc;

use scruple::crypto::{parse_address_for_network, Hash32};
use scruple::params::{DUST_FLOOR, MIN_RELAY_FEE_PER_BYTE};
use scruple::rpc::{ChainInfo, SpendableUtxo, MAX_ADDR_HASH_FILTER};
use scruple::types::{OutPoint, Transaction, Utxo};
use scruple::wallet::TxBuildPreview;

use crate::coordinator::{now_unix_secs, PoolCoordinator};
use crate::ledger::{BlockStatus, PendingPayout};

pub const MAX_RECIPIENTS_PER_TX: usize = 64;
pub const MAX_FEE_SHARE_DIVISOR: u64 = 20;

/// Spread `fee` over the miners pro-rata to their pending balance. Nobody pays more than
/// `pending / MAX_FEE_SHARE_DIVISOR`; whatever the caps leave uncovered stays with the pool.
pub fn allocate_fee(fee: u64, pendings: &[u64]) -> Vec<u64> {
    let total: u128 = pendings.iter().map(|p| u128::from(*p)).sum();
    if total == 0 || fee == 0 {
        return vec![0; pendings.len()];
    }
    let caps: Vec<u64> = pendings
        .iter()
        .map(|p| p / MAX_FEE_SHARE_DIVISOR)
        .collect();
    let mut shares: Vec<u64> = pendings
        .iter()
        .zip(&caps)
        .map(|(p, cap)| (((u128::from(fee) * u128::from(*p)) / total) as u64).min(*cap))
        .collect();
    let mut remainder = fee.saturating_sub(shares.iter().sum());
    let mut order: Vec<usize> = (0..pendings.len()).collect();
    order.sort_by(|a, b| pendings[*b].cmp(&pendings[*a]).then(a.cmp(b)));
    while remainder > 0 {
        let mut progressed = false;
        for i in &order {
            if remainder == 0 {
                break;
            }
            if shares[*i] < caps[*i] {
                shares[*i] += 1;
                remainder -= 1;
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    shares
}

async fn wallet_address_hashes(coord: &Arc<PoolCoordinator>) -> Vec<String> {
    let guard = coord.pool_wallet.lock().unwrap();
    guard
        .wallet
        .keys
        .iter()
        .filter_map(|k| k.addr_hash().ok().map(hex::encode))
        .collect()
}

async fn fetch_spendable(
    coord: &Arc<PoolCoordinator>,
    addr_hashes_hex: &[String],
) -> Result<Vec<SpendableUtxo>, String> {
    let mut spendable: Vec<SpendableUtxo> = Vec::new();
    for chunk in addr_hashes_hex.chunks(MAX_ADDR_HASH_FILTER) {
        let val = coord
            .node_rpc_call("utxos", serde_json::json!({ "addr_hashes": chunk }))
            .await?;
        let part: Vec<SpendableUtxo> =
            serde_json::from_value(val).map_err(|e| format!("bad SpendableUtxo list: {e}"))?;
        spendable.extend(part);
    }
    Ok(spendable)
}

async fn fetch_seen_addresses(
    coord: &Arc<PoolCoordinator>,
    addr_hashes_hex: &[String],
) -> HashSet<Hash32> {
    let mut seen: HashSet<Hash32> = HashSet::new();
    for chunk in addr_hashes_hex.chunks(MAX_ADDR_HASH_FILTER) {
        let Ok(val) = coord
            .node_rpc_call(
                "seen_addresses",
                serde_json::json!({ "addr_hashes": chunk }),
            )
            .await
        else {
            continue;
        };
        let Ok(list) = serde_json::from_value::<Vec<String>>(val) else {
            continue;
        };
        for h in list {
            if let Ok(raw) = hex::decode(&h) {
                if let Ok(arr) = <[u8; 32]>::try_from(raw.as_slice()) {
                    seen.insert(arr);
                }
            }
        }
    }
    seen
}

async fn node_knows_tx(coord: &Arc<PoolCoordinator>, txid_hex: &str) -> bool {
    coord
        .node_rpc_call("get_tx", serde_json::json!({ "txid": txid_hex }))
        .await
        .is_ok()
}

fn mark_in_flight(coord: &Arc<PoolCoordinator>, ops: &[OutPoint]) {
    let mut inf = coord.in_flight_outpoints.lock().unwrap();
    for op in ops {
        inf.insert(*op);
    }
}

/// Finish payouts that were prepared (miners debited, tx signed) but never marked complete, for
/// example because the pool crashed around the broadcast. A payout is completed when the node
/// has the transaction or accepts it again, and refunded only when it was rejected and its inputs
/// are all still unspent.
pub async fn reconcile_pending_payouts(coord: &Arc<PoolCoordinator>) -> Result<(), String> {
    let pending = coord.ledger.list_pending_payouts().map_err(|e| e.to_string())?;
    if pending.is_empty() {
        return Ok(());
    }
    let hashes = wallet_address_hashes(coord).await;
    let live_ops: HashSet<OutPoint> = fetch_spendable(coord, &hashes)
        .await?
        .into_iter()
        .map(|s| s.outpoint)
        .collect();

    for p in pending {
        let known = node_knows_tx(coord, &p.txid_hex).await
            || coord
                .node_rpc_call(
                    "submit_tx",
                    serde_json::json!({ "tx_hex": p.raw_hex, "fast_fluff": true }),
                )
                .await
                .is_ok();
        let all_inputs_unspent = p.spent_outpoints.iter().all(|op| live_ops.contains(op));
        if known || !all_inputs_unspent {
            coord
                .ledger
                .complete_payout(&p.txid_hex, now_unix_secs())
                .map_err(|e| e.to_string())?;
            mark_in_flight(coord, &p.spent_outpoints);
            eprintln!("[payouts] reconciled payout {} as sent", p.txid_hex);
        } else {
            coord
                .ledger
                .abort_payout(&p.txid_hex)
                .map_err(|e| e.to_string())?;
            eprintln!(
                "[payouts] payout {} was never accepted, balances restored",
                p.txid_hex
            );
        }
    }
    Ok(())
}

fn build_payout_tx(
    coord: &Arc<PoolCoordinator>,
    usable: &[(OutPoint, Utxo)],
    recipients: &[(u8, Hash32, u64)],
    seen_addrs: &HashSet<Hash32>,
    persist: bool,
) -> Result<(Transaction, TxBuildPreview), String> {
    let mut guard = coord.pool_wallet.lock().unwrap();
    let res = guard
        .wallet
        .build_and_sign_multi_recipient_tx(
            usable,
            None,
            recipients,
            MIN_RELAY_FEE_PER_BYTE,
            None,
            |h| seen_addrs.contains(h),
        )
        .map_err(|e| format!("build pool payout tx: {e}"))?;
    if persist {
        let pass = guard.passphrase.clone();
        let path = guard.path.clone();
        guard
            .wallet
            .save_with_passphrase(&path, pass.as_deref())
            .map_err(|e| format!("save pool wallet: {e}"))?;
    }
    Ok(res)
}

/// Settle matured blocks (confirming on-chain hash vs orphan) and broadcast multi-output payouts
/// to miners exceeding `min_payout_grains`.
pub async fn run_settlement_cycle(coord: &Arc<PoolCoordinator>) -> Result<(), String> {
    reconcile_pending_payouts(coord).await?;

    let info_val = coord.node_rpc_call("info", serde_json::json!({})).await?;
    let info: ChainInfo =
        serde_json::from_value(info_val).map_err(|e| format!("bad ChainInfo: {e}"))?;

    let fee_addr = coord.active_fee_address();
    let immature = coord
        .ledger
        .list_blocks()
        .map_err(|e| e.to_string())?
        .into_iter()
        .filter(|b| b.status == BlockStatus::Immature && !b.settled)
        .collect::<Vec<_>>();

    for blk in immature {
        if info.height < blk.height.saturating_add(coord.params.coinbase_maturity) {
            continue;
        }
        let hdr_resp = coord
            .node_rpc_call(
                "get_headers",
                serde_json::json!({ "from_height": blk.height, "count": 1 }),
            )
            .await?;
        let on_chain_hash = hdr_resp["headers"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|h| h["hash"].as_str());

        match on_chain_hash {
            Some(ch) if ch.eq_ignore_ascii_case(&blk.hash_hex) => {
                coord
                    .ledger
                    .settle_confirmed_block(
                        blk.height,
                        &blk.hash_hex,
                        coord.config.fee_bps,
                        fee_addr.as_deref(),
                    )
                    .map_err(|e| e.to_string())?;
                eprintln!(
                    "[payouts] block #{} matured & settled (fee_bps={}, fee_addr={})",
                    blk.height,
                    blk.fee_bps.unwrap_or(coord.config.fee_bps),
                    fee_addr.as_deref().unwrap_or("none")
                );
            }
            Some(other) => {
                eprintln!(
                    "[payouts] block #{} orphaned ({} != {other})",
                    blk.height, blk.hash_hex
                );
                coord
                    .ledger
                    .mark_block_orphaned(blk.height, &blk.hash_hex)
                    .map_err(|e| e.to_string())?;
            }
            None => {}
        }
    }

    let min_payout = coord.config.min_payout_grains.max(DUST_FLOOR);
    let all_miners = coord.ledger.list_miners().map_err(|e| e.to_string())?;
    let mut eligible = all_miners
        .iter()
        .filter(|m| m.pending_grains >= min_payout)
        .cloned()
        .collect::<Vec<_>>();

    if eligible.is_empty() {
        return Ok(());
    }
    eligible.sort_by_key(|b| std::cmp::Reverse(b.pending_grains));
    let fee_piggyback = fee_addr.as_deref().and_then(|fa| {
        if eligible.iter().any(|m| m.address == fa) {
            return None;
        }
        all_miners
            .into_iter()
            .find(|m| m.address == fa && m.pending_grains >= DUST_FLOOR.saturating_add(2_000))
    });
    if let Some(fee_acct) = fee_piggyback {
        eligible.truncate(MAX_RECIPIENTS_PER_TX.saturating_sub(1));
        eligible.push(fee_acct);
    } else {
        eligible.truncate(MAX_RECIPIENTS_PER_TX);
    }

    let addr_hashes_hex = wallet_address_hashes(coord).await;
    let spendable = fetch_spendable(coord, &addr_hashes_hex).await?;
    let seen_addrs = fetch_seen_addresses(coord, &addr_hashes_hex).await;

    let live_ops: HashSet<OutPoint> = spendable.iter().map(|s| s.outpoint).collect();
    let usable_mature: Vec<(OutPoint, Utxo)> = {
        let mut inf = coord.in_flight_outpoints.lock().unwrap();
        inf.retain(|op| live_ops.contains(op));
        spendable
            .into_iter()
            .filter(|s| s.mature && !inf.contains(&s.outpoint))
            .map(|s| (s.outpoint, s.utxo))
            .collect()
    };

    let available_grains: u64 = usable_mature.iter().map(|(_, u)| u.output.amount).sum();
    if available_grains <= DUST_FLOOR {
        return Ok(());
    }

    let est_fee_reserve =
        800u64 + (eligible.len() as u64) * 45 + (usable_mature.len() as u64) * 320;
    let max_send_budget = available_grains.saturating_sub(est_fee_reserve);

    struct Candidate {
        address: String,
        ver: u8,
        hash: Hash32,
        pending: u64,
    }
    let mut candidates: Vec<Candidate> = Vec::new();
    let mut budget_used = 0u64;
    for m in eligible {
        let Ok((ver, hash, _)) = parse_address_for_network(&m.address, coord.config.network)
        else {
            continue;
        };
        if budget_used.saturating_add(m.pending_grains) > max_send_budget {
            continue;
        }
        budget_used = budget_used.saturating_add(m.pending_grains);
        candidates.push(Candidate {
            address: m.address,
            ver,
            hash,
            pending: m.pending_grains,
        });
    }
    if candidates.is_empty() {
        return Ok(());
    }

    let pendings: Vec<u64> = candidates.iter().map(|c| c.pending).collect();
    let mut fee_target = est_fee_reserve;
    let mut built: Option<(Transaction, TxBuildPreview, Vec<u64>)> = None;
    for attempt in 0..3 {
        let deductions = allocate_fee(fee_target, &pendings);
        let recipients: Vec<(u8, Hash32, u64)> = candidates
            .iter()
            .zip(&deductions)
            .map(|(c, d)| (c.ver, c.hash, c.pending - d))
            .collect();
        if recipients.iter().any(|(_, _, amt)| *amt < DUST_FLOOR) {
            return Ok(());
        }
        let (tx, preview) = build_payout_tx(coord, &usable_mature, &recipients, &seen_addrs, false)?;
        let charged: u64 = deductions.iter().sum();
        let settled = preview.fee == charged || attempt == 2 || charged < fee_target;
        let fee = preview.fee;
        built = Some((tx, preview, deductions));
        if settled {
            break;
        }
        fee_target = fee;
    }
    let (_, _, deductions) = built.take().ok_or("payout build produced nothing")?;
    let recipients: Vec<(u8, Hash32, u64)> = candidates
        .iter()
        .zip(&deductions)
        .map(|(c, d)| (c.ver, c.hash, c.pending - d))
        .collect();
    let (tx, preview) = build_payout_tx(coord, &usable_mature, &recipients, &seen_addrs, true)?;

    let debits_and_payouts: Vec<(String, u64, u64)> = candidates
        .iter()
        .zip(&recipients)
        .map(|(c, (_, _, net))| (c.address.clone(), c.pending, *net))
        .collect();
    let spent_ops: Vec<OutPoint> = tx.inputs.clone();
    let txid_hex = hex::encode(tx.txid());
    let pending = PendingPayout {
        txid_hex: txid_hex.clone(),
        raw_hex: hex::encode(tx.to_bytes()),
        debits_and_payouts,
        spent_outpoints: spent_ops.clone(),
        fee_paid_grains: preview.fee,
        fee_charged_grains: deductions.iter().sum(),
        created_at: now_unix_secs(),
    };

    coord
        .ledger
        .prepare_payout(&pending)
        .map_err(|e| format!("prepare payout: {e}"))?;
    mark_in_flight(coord, &spent_ops);

    let resp = coord
        .node_rpc_call(
            "submit_tx",
            serde_json::json!({ "tx_hex": pending.raw_hex, "fast_fluff": true }),
        )
        .await;
    if let Err(e) = resp {
        if !node_knows_tx(coord, &txid_hex).await {
            coord
                .ledger
                .abort_payout(&txid_hex)
                .map_err(|e| e.to_string())?;
            let mut inf = coord.in_flight_outpoints.lock().unwrap();
            for op in &spent_ops {
                inf.remove(op);
            }
            return Err(format!("submit payout tx: {e}"));
        }
    }

    coord
        .ledger
        .complete_payout(&txid_hex, now_unix_secs())
        .map_err(|e| e.to_string())?;

    eprintln!(
        "[payouts] broadcast batch payout txid={} recipients={} fee={} gr charged={} gr",
        txid_hex,
        pending.debits_and_payouts.len(),
        pending.fee_paid_grains,
        pending.fee_charged_grains
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocate_fee_sums_to_fee_when_uncapped() {
        let shares = allocate_fee(1_000, &[10_000_000, 30_000_000, 20_000_000]);
        assert_eq!(shares.iter().sum::<u64>(), 1_000);
        assert!(shares[1] > shares[2] && shares[2] > shares[0]);
    }

    #[test]
    fn allocate_fee_never_exceeds_per_miner_cap() {
        let pendings = [100_000u64, 100_000];
        let shares = allocate_fee(1_000_000, &pendings);
        assert_eq!(shares, vec![5_000, 5_000]);
    }

    #[test]
    fn allocate_fee_zero_cases() {
        assert_eq!(allocate_fee(0, &[10, 20]), vec![0, 0]);
        assert_eq!(allocate_fee(50, &[]), Vec::<u64>::new());
        assert_eq!(allocate_fee(50, &[0, 0]), vec![0, 0]);
    }

    #[test]
    fn allocate_fee_rounding_remainder_is_distributed() {
        let shares = allocate_fee(10, &[1_000_000, 1_000_000, 1_000_000]);
        assert_eq!(shares.iter().sum::<u64>(), 10);
    }
}
