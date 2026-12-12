use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use scruple::codec::Encoder;
use scruple::crypto::{parse_address_for_network, Hash32};
use scruple::params::{
    is_supported_addr_version, ADDR_VERSION_SQISIGN_L1, DUST_FLOOR, MAX_STANDARD_TX_OUTPUTS,
    MAX_TX_IO, MAX_TX_SIZE, MIN_RELAY_FEE_PER_BYTE,
};
use scruple::rpc::{ChainInfo, SpendableUtxo, MAX_ADDR_HASH_FILTER};
use scruple::types::{OutPoint, Output, Transaction, Utxo, MIN_TX_AUTH_BYTES};
use scruple::wallet::{TxBuildPreview, Wallet};

use crate::coordinator::{now_unix_secs, PoolCoordinator};
use crate::ledger::{BlockStatus, PendingPayout};

pub const MAX_RECIPIENTS_PER_TX: usize = MAX_STANDARD_TX_OUTPUTS - 1;
pub const MAX_FEE_SHARE_DIVISOR: u64 = 20;

/// Spread `fee` over the miners pro-rata to their pending balance. Nobody pays more than
/// `pending / MAX_FEE_SHARE_DIVISOR`; whatever the caps leave uncovered stays with the pool.
pub fn allocate_fee(fee: u64, pendings: &[u64]) -> Vec<u64> {
    let total: u128 = pendings.iter().map(|p| u128::from(*p)).sum();
    if total == 0 || fee == 0 {
        return vec![0; pendings.len()];
    }
    let caps: Vec<u64> = pendings.iter().map(|p| p / MAX_FEE_SHARE_DIVISOR).collect();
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

#[derive(Debug, Clone)]
pub struct WalletFeeSnapshot {
    pub owned_key_hashes: HashSet<Hash32>,
    pub pending_spent: HashSet<OutPoint>,
    pub frozen_outpoints: HashSet<OutPoint>,
}

impl WalletFeeSnapshot {
    pub fn from_wallet(wallet: &Wallet) -> Result<Self, String> {
        let mut owned_key_hashes = HashSet::with_capacity(wallet.keys.len());
        for k in &wallet.keys {
            let h = k.addr_hash().map_err(|e| format!("bad wallet key: {e}"))?;
            owned_key_hashes.insert(h);
        }
        Ok(Self {
            owned_key_hashes,
            pending_spent: wallet.pending_spent.clone(),
            frozen_outpoints: wallet.frozen_outpoints.clone(),
        })
    }
}

fn exact_v1_tx_bytes_with_outputs(
    sorted_inputs: &[OutPoint],
    outputs: &[Output],
    unique_signer_count: usize,
) -> usize {
    let mut enc = Encoder::with_capacity(256);
    enc.write_u8(0);
    enc.write_varint(sorted_inputs.len() as u64);
    for inp in sorted_inputs {
        inp.encode(&mut enc);
    }
    enc.write_varint(outputs.len() as u64);
    for out in outputs {
        out.encode(&mut enc);
    }
    enc.write_varint(unique_signer_count as u64);
    enc.as_slice().len() + unique_signer_count * MIN_TX_AUTH_BYTES
}

/// Pure unsigned fee calculation mirroring `Wallet::build_and_sign_multi_recipient_tx` coin
/// selection and canonical byte sizing without running SQIsign signing or advancing HD change keys.
pub fn preview_payout_fee(
    snap: &WalletFeeSnapshot,
    spendable: &[(OutPoint, Utxo)],
    recipients: &[(u8, Hash32, u64)],
    fee_rate_grains_per_byte: u64,
) -> Result<u64, String> {
    if recipients.is_empty() || recipients.len() > MAX_STANDARD_TX_OUTPUTS {
        return Err(format!(
            "recipient count {} out of range 1..={MAX_STANDARD_TX_OUTPUTS}",
            recipients.len()
        ));
    }
    let mut total_send: u64 = 0;
    let mut base_outputs: Vec<Output> = Vec::with_capacity(recipients.len());
    for &(ver, hash, amt) in recipients {
        if !is_supported_addr_version(ver) {
            return Err(format!("unsupported recipient address version {ver}"));
        }
        if amt < DUST_FLOOR {
            return Err(format!(
                "recipient amount {amt} is below dust floor {DUST_FLOOR}"
            ));
        }
        total_send = total_send
            .checked_add(amt)
            .ok_or_else(|| "recipient output sum overflow".to_owned())?;
        base_outputs.push(Output::new(ver, hash, amt));
    }

    let eff_rate = fee_rate_grains_per_byte.max(MIN_RELAY_FEE_PER_BYTE);

    let plan_fee = |sel: &[(OutPoint, Utxo)]| -> Result<u64, String> {
        if sel.is_empty() {
            return Err("no UTXOs selected".into());
        }
        if sel.len() > MAX_TX_IO {
            return Err(format!(
                "transaction requires {} inputs, exceeding MAX_TX_IO ({MAX_TX_IO})",
                sel.len()
            ));
        }
        let mut sorted = sel.to_vec();
        sorted.sort_by_key(|(op, _)| *op);
        let inputs: Vec<OutPoint> = sorted.iter().map(|(op, _)| *op).collect();
        let mut total_in: u64 = 0;
        let mut unique_signers: BTreeSet<Hash32> = BTreeSet::new();
        for (_, u) in &sorted {
            total_in = total_in
                .checked_add(u.output.amount)
                .ok_or_else(|| "input sum overflow".to_owned())?;
            if !snap.owned_key_hashes.contains(&u.output.addr_hash) {
                return Err("missing key for selected UTXO".into());
            }
            unique_signers.insert(u.output.addr_hash);
        }
        let signer_count = unique_signers.len();

        let mut best_with_change: Option<u64> = None;
        let mut change_blocked_by_limit: Option<&'static str> = None;
        if total_in > total_send {
            if base_outputs.len() >= MAX_STANDARD_TX_OUTPUTS {
                change_blocked_by_limit = Some("MAX_STANDARD_TX_OUTPUTS");
            } else {
                let mut change_est = total_in - total_send;
                for _ in 0..4 {
                    let mut outs = base_outputs.clone();
                    outs.push(Output::new_v1([0u8; 32], change_est));
                    let b = exact_v1_tx_bytes_with_outputs(&inputs, &outs, signer_count);
                    if b > MAX_TX_SIZE {
                        change_blocked_by_limit = Some("MAX_TX_SIZE");
                        break;
                    }
                    let fee = (b as u64)
                        .checked_mul(eff_rate)
                        .ok_or_else(|| "fee overflow".to_owned())?;
                    let target = total_send
                        .checked_add(fee)
                        .ok_or_else(|| "amount + fee overflow".to_owned())?;
                    if total_in < target {
                        break;
                    }
                    let rem = total_in - target;
                    if rem < DUST_FLOOR {
                        break;
                    }
                    let mut actual_outs = base_outputs.clone();
                    actual_outs.push(Output::new_v1([0u8; 32], rem));
                    let actual_b =
                        exact_v1_tx_bytes_with_outputs(&inputs, &actual_outs, signer_count);
                    if actual_b <= b {
                        best_with_change = Some(fee);
                        if actual_b == b {
                            break;
                        }
                        change_est = rem;
                    } else {
                        break;
                    }
                }
            }
        }

        if let Some(fee) = best_with_change {
            return Ok(fee);
        }

        let bytes_no_chg = exact_v1_tx_bytes_with_outputs(&inputs, &base_outputs, signer_count);
        if bytes_no_chg > MAX_TX_SIZE {
            return Err(format!(
                "transaction size {bytes_no_chg} bytes exceeds MAX_TX_SIZE ({MAX_TX_SIZE})"
            ));
        }
        let req_fee = (bytes_no_chg as u64)
            .checked_mul(eff_rate)
            .ok_or_else(|| "fee overflow".to_owned())?;
        let target = total_send
            .checked_add(req_fee)
            .ok_or_else(|| "amount + fee overflow".to_owned())?;
        if total_in < target {
            return Err(format!(
                "insufficient selected funds: have {total_in}, need {target}"
            ));
        }
        let total_fee = total_in - total_send;
        let absorbed = total_fee - req_fee;
        if let Some(limit) = change_blocked_by_limit {
            if absorbed >= DUST_FLOOR {
                return Err(format!(
                    "adding a change output exceeds {limit}; refusing to burn {absorbed} grains as excess fee (use fewer recipients or exact-match inputs)"
                ));
            }
        }
        Ok(total_fee)
    };

    let mut seen = HashSet::new();
    let mut owned = Vec::new();
    for (op, u) in spendable {
        if !seen.insert(*op) {
            continue;
        }
        if u.output.addr_version == ADDR_VERSION_SQISIGN_L1
            && u.output.amount > 0
            && snap.owned_key_hashes.contains(&u.output.addr_hash)
            && !snap.pending_spent.contains(op)
            && !snap.frozen_outpoints.contains(op)
        {
            owned.push((*op, u.clone()));
        }
    }
    if owned.is_empty() {
        return Err(format!(
            "insufficient spendable mature funds: have 0, need {total_send} plus fee"
        ));
    }

    let new_addr_cost = ((MIN_TX_AUTH_BYTES + 5) as u64).saturating_mul(eff_rate);
    let same_addr_cost = 5u64.saturating_mul(eff_rate);

    let mut by_addr: HashMap<Hash32, Vec<(OutPoint, Utxo)>> = HashMap::new();
    for item in owned {
        by_addr
            .entry(item.1.output.addr_hash)
            .or_default()
            .push(item);
    }
    let mut economical: Vec<(OutPoint, Utxo)> = Vec::new();
    let mut uneconomical_count: usize = 0;
    for (_addr, mut grp) in by_addr {
        grp.sort_by(|(op_a, ua), (op_b, ub)| {
            ub.output
                .amount
                .cmp(&ua.output.amount)
                .then_with(|| op_a.cmp(op_b))
        });
        let mut positive_grp: Vec<(OutPoint, Utxo)> = Vec::new();
        let mut grp_sum: u64 = 0;
        for item in grp {
            if item.1.output.amount > same_addr_cost {
                grp_sum = grp_sum.saturating_add(item.1.output.amount);
                positive_grp.push(item);
            } else {
                uneconomical_count += 1;
            }
        }
        let grp_cost = (MIN_TX_AUTH_BYTES as u64)
            .saturating_mul(eff_rate)
            .saturating_add((positive_grp.len() as u64).saturating_mul(same_addr_cost));
        if !positive_grp.is_empty() && grp_sum > grp_cost {
            economical.extend(positive_grp);
        } else {
            uneconomical_count += positive_grp.len();
        }
    }
    if economical.is_empty() {
        return Err(format!(
            "no economical UTXOs at {eff_rate} gr/B ({uneconomical_count} dust UTXO(s) cost more in fee than their value)"
        ));
    }

    let mut selected_addrs: HashSet<Hash32> = HashSet::new();
    let mut picked = Vec::new();
    let mut total_in: u64 = 0;
    let mut resolved = None;
    while !economical.is_empty() {
        let best_idx = economical
            .iter()
            .enumerate()
            .max_by(|(_, (op_a, ua)), (_, (op_b, ub))| {
                let ca = if selected_addrs.contains(&ua.output.addr_hash) {
                    same_addr_cost
                } else {
                    new_addr_cost
                };
                let cb = if selected_addrs.contains(&ub.output.addr_hash) {
                    same_addr_cost
                } else {
                    new_addr_cost
                };
                ((ua.output.amount as i128) - (ca as i128))
                    .cmp(&((ub.output.amount as i128) - (cb as i128)))
                    .then_with(|| ua.output.amount.cmp(&ub.output.amount))
                    .then_with(|| op_b.cmp(op_a))
            })
            .map(|(i, _)| i)
            .unwrap();
        let item = economical.swap_remove(best_idx);
        selected_addrs.insert(item.1.output.addr_hash);
        total_in = total_in
            .checked_add(item.1.output.amount)
            .ok_or_else(|| "input sum overflow".to_owned())?;
        picked.push(item);
        if picked.len() > MAX_TX_IO {
            return Err(format!(
                "transaction requires {} inputs, exceeding MAX_TX_IO ({MAX_TX_IO})",
                picked.len()
            ));
        }
        if total_in >= total_send {
            match plan_fee(&picked) {
                Ok(fee) => {
                    resolved = Some(fee);
                    break;
                }
                Err(e) if e.contains("insufficient") => continue,
                Err(e) => return Err(e),
            }
        }
    }
    resolved.ok_or_else(|| {
        format!("insufficient spendable mature funds: have {total_in}, need {total_send} plus fee")
    })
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

async fn fetch_mempool_txids(coord: &Arc<PoolCoordinator>) -> Result<HashSet<String>, String> {
    let mp_val = coord
        .node_rpc_call("mempool", serde_json::json!({}))
        .await?;
    let ids = mp_val["txs"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v["txid"].as_str().map(str::to_ascii_lowercase))
                .collect()
        })
        .unwrap_or_default();
    Ok(ids)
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

fn mark_in_flight(coord: &Arc<PoolCoordinator>, ops: &[OutPoint]) {
    let mut inf = coord.in_flight_outpoints.lock().unwrap();
    for op in ops {
        inf.insert(*op);
    }
}

fn unmark_in_flight(coord: &Arc<PoolCoordinator>, ops: &[OutPoint]) {
    let mut inf = coord.in_flight_outpoints.lock().unwrap();
    for op in ops {
        inf.remove(op);
    }
}

/// Finish payouts that were prepared (miners debited, tx signed) but never marked complete, for
/// example because the pool crashed around the broadcast. Uses `mempool` + spent-input checks
/// against `utxos` so reconciliation works reliably even on `--prune` nodes without `--txindex`,
/// and propagates RPC outages via `?` so unreachable nodes never trigger false refunds.
pub async fn reconcile_pending_payouts(coord: &Arc<PoolCoordinator>) -> Result<(), String> {
    let pending = coord
        .ledger
        .list_pending_payouts()
        .map_err(|e| e.to_string())?;
    if pending.is_empty() {
        return Ok(());
    }
    let hashes = wallet_address_hashes(coord).await;
    let live_ops: HashSet<OutPoint> = fetch_spendable(coord, &hashes)
        .await?
        .into_iter()
        .map(|s| s.outpoint)
        .collect();
    let mempool_txids = fetch_mempool_txids(coord).await?;

    for p in pending {
        let txid_lower = p.txid_hex.to_ascii_lowercase();
        let all_inputs_unspent = p.spent_outpoints.iter().all(|op| live_ops.contains(op));
        if mempool_txids.contains(&txid_lower) || !all_inputs_unspent {
            coord
                .ledger
                .complete_payout(&p.txid_hex, now_unix_secs())
                .map_err(|e| e.to_string())?;
            mark_in_flight(coord, &p.spent_outpoints);
            eprintln!("[payouts] reconciled payout {} as sent", p.txid_hex);
            continue;
        }

        if coord
            .node_rpc_call(
                "submit_tx",
                serde_json::json!({ "tx_hex": p.raw_hex, "fast_fluff": true }),
            )
            .await
            .is_ok()
        {
            coord
                .ledger
                .complete_payout(&p.txid_hex, now_unix_secs())
                .map_err(|e| e.to_string())?;
            mark_in_flight(coord, &p.spent_outpoints);
            eprintln!("[payouts] reconciled payout {} via resubmit", p.txid_hex);
            continue;
        }

        // Re-check node reachability + UTXO/mempool state before ever refunding so an RPC
        // disconnect right after broadcast never aborts a live payout.
        let live_after: HashSet<OutPoint> = fetch_spendable(coord, &hashes)
            .await?
            .into_iter()
            .map(|s| s.outpoint)
            .collect();
        let mempool_after = fetch_mempool_txids(coord).await?;
        let still_unspent_after = p.spent_outpoints.iter().all(|op| live_after.contains(op));
        if mempool_after.contains(&txid_lower) || !still_unspent_after {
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
            unmark_in_flight(coord, &p.spent_outpoints);
            eprintln!(
                "[payouts] payout {} was never accepted, balances restored",
                p.txid_hex
            );
        }
    }
    Ok(())
}

async fn sign_and_persist_payout_tx(
    coord: &Arc<PoolCoordinator>,
    usable: Vec<(OutPoint, Utxo)>,
    recipients: Vec<(u8, Hash32, u64)>,
    seen_addrs: HashSet<Hash32>,
) -> Result<(Transaction, TxBuildPreview), String> {
    let coord_cl = Arc::clone(coord);
    tokio::task::spawn_blocking(move || {
        let mut guard = coord_cl.pool_wallet.lock().unwrap();
        let res = guard
            .wallet
            .build_and_sign_multi_recipient_tx(
                &usable,
                None,
                &recipients,
                MIN_RELAY_FEE_PER_BYTE,
                None,
                |h| seen_addrs.contains(h),
            )
            .map_err(|e| format!("build pool payout tx: {e}"))?;
        let pass = guard.passphrase.clone();
        let path = guard.path.clone();
        guard
            .wallet
            .save_with_passphrase(&path, pass.as_deref())
            .map_err(|e| format!("save pool wallet: {e}"))?;
        Ok(res)
    })
    .await
    .map_err(|e| format!("payout sign task panicked: {e}"))?
}

/// Settle matured blocks (confirming on-chain hash vs orphan) and broadcast multi-output payouts
/// to miners exceeding `min_payout_grains`.
pub async fn run_settlement_cycle(coord: &Arc<PoolCoordinator>) -> Result<(), String> {
    reconcile_pending_payouts(coord).await?;

    let info_val = coord.node_rpc_call("info", serde_json::json!({})).await?;
    let info: ChainInfo =
        serde_json::from_value(info_val).map_err(|e| format!("bad ChainInfo: {e}"))?;

    // 1. Settle matured immature blocks.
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

    // 2. Collect miners eligible for batch payout, piggybacking accumulated pool fees when broadcasting.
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
        let Ok((ver, hash, _)) = parse_address_for_network(&m.address, coord.config.network) else {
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

    let wallet_snap = {
        let guard = coord.pool_wallet.lock().unwrap();
        WalletFeeSnapshot::from_wallet(&guard.wallet)?
    };

    let pendings: Vec<u64> = candidates.iter().map(|c| c.pending).collect();
    let mut fee_target = est_fee_reserve;
    let mut settled_deductions: Option<Vec<u64>> = None;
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
        let preview_fee = preview_payout_fee(
            &wallet_snap,
            &usable_mature,
            &recipients,
            MIN_RELAY_FEE_PER_BYTE,
        )?;
        let charged: u64 = deductions.iter().sum();
        let converged = preview_fee == charged || attempt == 2 || charged < fee_target;
        settled_deductions = Some(deductions);
        if converged {
            break;
        }
        fee_target = preview_fee;
    }

    let deductions = settled_deductions.ok_or("payout fee convergence produced nothing")?;
    let recipients: Vec<(u8, Hash32, u64)> = candidates
        .iter()
        .zip(&deductions)
        .map(|(c, d)| (c.ver, c.hash, c.pending - d))
        .collect();

    let (tx, preview) =
        sign_and_persist_payout_tx(coord, usable_mature, recipients.clone(), seen_addrs).await?;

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
        reconcile_pending_payouts(coord).await?;
        let was_completed = coord
            .ledger
            .list_payouts(32)
            .map_err(|le| le.to_string())?
            .iter()
            .any(|p| p.txid_hex == txid_hex);
        if !was_completed {
            return Err(format!("submit payout tx: {e}"));
        }
    } else {
        coord
            .ledger
            .complete_payout(&txid_hex, now_unix_secs())
            .map_err(|e| e.to_string())?;
    }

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
    use scruple::types::Output;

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

    #[test]
    fn preview_payout_fee_matches_signed_tx_and_preserves_change_index() {
        let (mut wallet, _) = Wallet::create_new();
        let recv_h = wallet.keys[0].addr_hash().unwrap();
        let initial_change_idx = wallet.next_change_index;

        let usable: Vec<(OutPoint, Utxo)> = (1..=3)
            .map(|h| {
                (
                    OutPoint {
                        height: h,
                        tx_index: 0,
                        out_index: 0,
                    },
                    Utxo {
                        txid: [h as u8; 32],
                        output: Output::new_v1(recv_h, 100_000_000),
                        is_coinbase: true,
                    },
                )
            })
            .collect();

        let snap = WalletFeeSnapshot::from_wallet(&wallet).unwrap();
        let recipients_single = vec![(ADDR_VERSION_SQISIGN_L1, [0x11u8; 32], 50_000_000)];
        let recipients_multi = vec![
            (ADDR_VERSION_SQISIGN_L1, [0x11u8; 32], 40_000_000),
            (ADDR_VERSION_SQISIGN_L1, [0x22u8; 32], 95_000_000),
            (ADDR_VERSION_SQISIGN_L1, [0x33u8; 32], 120_000_000),
        ];

        for recs in [&recipients_single, &recipients_multi] {
            let idx_before_preview = wallet.next_change_index;
            let est_fee = preview_payout_fee(&snap, &usable, recs, MIN_RELAY_FEE_PER_BYTE).unwrap();
            assert_eq!(
                wallet.next_change_index, idx_before_preview,
                "fee preview must not advance HD change key index"
            );
            let (_, preview) = wallet
                .build_and_sign_multi_recipient_tx(
                    &usable,
                    None,
                    recs,
                    MIN_RELAY_FEE_PER_BYTE,
                    None,
                    |_| false,
                )
                .unwrap();
            assert_eq!(est_fee, preview.fee);
        }
        // Only the 2 actual `build_and_sign_multi_recipient_tx` calls should advance the change index.
        assert_eq!(wallet.next_change_index, initial_change_idx + 4);
    }

    #[test]
    fn preview_payout_fee_handles_full_max_recipients_batch_with_change() {
        let (mut wallet, _) = Wallet::create_new();
        let recv_h = wallet.keys[0].addr_hash().unwrap();
        let usable = vec![(
            OutPoint {
                height: 1,
                tx_index: 0,
                out_index: 0,
            },
            Utxo {
                txid: [0x55u8; 32],
                output: Output::new_v1(recv_h, 200_000_000),
                is_coinbase: true,
            },
        )];
        let snap = WalletFeeSnapshot::from_wallet(&wallet).unwrap();
        let recipients: Vec<(u8, Hash32, u64)> = (0..MAX_RECIPIENTS_PER_TX)
            .map(|i| {
                let mut h = [0x10u8; 32];
                h[0] = (i as u8).wrapping_add(1);
                h[1] = 0xAA;
                (ADDR_VERSION_SQISIGN_L1, h, 1_000_000)
            })
            .collect();
        assert_eq!(recipients.len(), 63);
        let est_fee =
            preview_payout_fee(&snap, &usable, &recipients, MIN_RELAY_FEE_PER_BYTE).unwrap();
        let (tx, preview) = wallet
            .build_and_sign_multi_recipient_tx(
                &usable,
                None,
                &recipients,
                MIN_RELAY_FEE_PER_BYTE,
                None,
                |_| false,
            )
            .unwrap();
        assert_eq!(est_fee, preview.fee);
        assert_eq!(tx.outputs.len(), MAX_STANDARD_TX_OUTPUTS);
        assert!(preview.change_amount > DUST_FLOOR);
    }
}
