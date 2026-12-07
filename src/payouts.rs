use std::collections::HashSet;
use std::sync::Arc;

use scruple::crypto::{parse_address_for_network, Hash32};
use scruple::params::{DUST_FLOOR, MIN_RELAY_FEE_PER_BYTE};
use scruple::rpc::{ChainInfo, SpendableUtxo, MAX_ADDR_HASH_FILTER};
use scruple::types::OutPoint;

use crate::coordinator::{format_network_address, now_unix_secs, PoolCoordinator};
use crate::ledger::BlockStatus;

const MAX_RECIPIENTS_PER_TX: usize = 64;

/// Settle matured blocks (confirming on-chain hash vs orphan) and broadcast multi-output payouts
/// to miners exceeding `min_payout_grains`.
pub async fn run_settlement_cycle(coord: &Arc<PoolCoordinator>) -> Result<(), String> {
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
                    .settle_confirmed_block(blk.height, coord.config.fee_bps, fee_addr.as_deref())
                    .map_err(|e| e.to_string())?;
                eprintln!(
                    "[payouts] block #{} matured & settled (fee_bps={}, fee_addr={})",
                    blk.height,
                    coord.config.fee_bps,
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
                    .mark_block_orphaned(blk.height)
                    .map_err(|e| e.to_string())?;
            }
            None => {}
        }
    }

    // 2. Collect miners eligible for batch payout, piggybacking accumulated pool fees
    //    (e.g. a 1% community grain faucet or operator fee address) when a payout batch is already broadcasting.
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

    // 3. Query node for pool wallet UTXOs + mempool state (for pruning confirmed in-flight tracking).
    let (addr_hashes_hex, mempool_txids): (Vec<String>, HashSet<String>) = {
        let mp_val = coord
            .node_rpc_call("mempool", serde_json::json!({}))
            .await
            .unwrap_or_default();
        let mp_ids = mp_val["txs"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v["txid"].as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();

        let guard = coord.pool_wallet.lock().unwrap();
        let list = guard
            .wallet
            .keys
            .iter()
            .filter_map(|k| k.addr_hash().ok().map(hex::encode))
            .collect();
        (list, mp_ids)
    };
    let _ = mempool_txids;

    let mut spendable: Vec<SpendableUtxo> = Vec::new();
    for chunk in addr_hashes_hex.chunks(MAX_ADDR_HASH_FILTER) {
        let val = coord
            .node_rpc_call("utxos", serde_json::json!({ "addr_hashes": chunk }))
            .await?;
        let part: Vec<SpendableUtxo> =
            serde_json::from_value(val).map_err(|e| format!("bad SpendableUtxo list: {e}"))?;
        spendable.extend(part);
    }

    let seen_addrs = {
        let mut seen: HashSet<Hash32> = HashSet::new();
        for chunk in addr_hashes_hex.chunks(MAX_ADDR_HASH_FILTER) {
            if let Ok(val) = coord
                .node_rpc_call(
                    "seen_addresses",
                    serde_json::json!({ "addr_hashes": chunk }),
                )
                .await
            {
                if let Ok(list) = serde_json::from_value::<Vec<String>>(val) {
                    for h in list {
                        if let Ok(raw) = hex::decode(&h) {
                            if let Ok(arr) = <[u8; 32]>::try_from(raw.as_slice()) {
                                seen.insert(arr);
                            }
                        }
                    }
                }
            }
        }
        seen
    };

    // Prune `in_flight_outpoints` that are no longer present in the confirmed UTXO set.
    let live_ops: HashSet<OutPoint> = spendable.iter().map(|s| s.outpoint).collect();
    let usable_mature: Vec<(OutPoint, scruple::types::Utxo)> = {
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

    // Build greedy batch capped by `available_grains` minus estimated tx byte fee.
    let est_fee_reserve =
        800u64 + (eligible.len() as u64) * 45 + (usable_mature.len() as u64) * 320;
    let max_send_budget = available_grains.saturating_sub(est_fee_reserve);

    let mut recipients: Vec<(u8, Hash32, u64)> = Vec::new();
    let mut debits_and_payouts: Vec<(String, u64, u64)> = Vec::new();
    let mut running_sum = 0u64;

    let per_recipient_fee = est_fee_reserve.div_ceil(eligible.len().max(1) as u64);

    for m in eligible {
        let Ok((ver, hash, _)) = parse_address_for_network(&m.address, coord.config.network) else {
            continue;
        };
        let fee_deduct = per_recipient_fee.min(m.pending_grains / 20);
        let net_amt = m.pending_grains.saturating_sub(fee_deduct);
        if net_amt < DUST_FLOOR {
            continue;
        }
        if running_sum.saturating_add(net_amt) > max_send_budget {
            continue;
        }
        running_sum = running_sum.saturating_add(net_amt);
        recipients.push((ver, hash, net_amt));
        debits_and_payouts.push((m.address, m.pending_grains, net_amt));
    }

    if recipients.is_empty() {
        return Ok(());
    }

    // Sign batch transaction under wallet lock, then release before RPC broadcast.
    let (tx, preview, spent_ops, used_change_hash) = {
        let mut guard = coord.pool_wallet.lock().unwrap();
        let pass = guard.passphrase.clone();
        let path = guard.path.clone();
        let res = guard
            .wallet
            .build_and_sign_multi_recipient_tx(
                &usable_mature,
                None,
                &recipients,
                MIN_RELAY_FEE_PER_BYTE,
                None,
                |h| seen_addrs.contains(h),
            )
            .map_err(|e| format!("build pool payout tx: {e}"))?;
        guard
            .wallet
            .save_with_passphrase(&path, pass.as_deref())
            .map_err(|e| format!("save pool wallet: {e}"))?;
        let change_hash = res.0.outputs.last().and_then(|o| {
            let is_recipient = recipients.iter().any(|(_, rh, _)| *rh == o.addr_hash);
            (!is_recipient).then_some(o.addr_hash)
        });
        let spent: Vec<OutPoint> = res.0.inputs.clone();
        (res.0, res.1, spent, change_hash)
    };
    let _ = used_change_hash;

    let raw_hex = hex::encode(tx.to_bytes());
    let resp = coord
        .node_rpc_call(
            "submit_tx",
            serde_json::json!({ "tx_hex": raw_hex, "fast_fluff": true }),
        )
        .await?;

    let txid_hex = resp["txid"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| hex::encode(tx.txid()));

    {
        let mut inf = coord.in_flight_outpoints.lock().unwrap();
        for op in spent_ops {
            inf.insert(op);
        }
    }

    coord
        .ledger
        .record_payout(&txid_hex, &debits_and_payouts, preview.fee, now_unix_secs())
        .map_err(|e| e.to_string())?;

    eprintln!(
        "[payouts] broadcast batch payout txid={} recipients={} fee={} gr",
        txid_hex,
        debits_and_payouts.len(),
        preview.fee
    );

    let _ = format_network_address(1, &[0; 32], coord.config.network);
    Ok(())
}
