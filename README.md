# scruple-pool

Headless pure-Rust PPLNS mining pool coordinator for [Scruple (`XSL` / `℈`)](https://scruple.money), implementing the open `scruple-pool-v1` JSON-over-WebSocket protocol.

> [!WARNING]
> **Experimental Software & Operational Security (Use a VPN)**
> - **`scruple-pool`**, **`scruple-stratum-bridge`**, and **[`xmrig-scruple`](https://github.com/TekkadanPlays/xmrig-scruple)** are **experimental, unaudited community software** provided as-is without warranty. Expect rapid iteration; bugs or protocol changes may cause rejected shares, disconnects, or service interruptions.
> - **Use a VPN:** Both miners and operators should route mining traffic through a reputable **VPN** (or encrypted tunnel) to protect IP/location privacy.
> - **Prefer TLS `wss://` over public networks:** Keep `scruple-stratum-bridge` bound to `127.0.0.1` (or a private VPN interface) forwarding to TLS `wss://.../ws` endpoints rather than exposing unencrypted TCP Stratum ports (`:3333`) to the public internet.
> - **Isolate hot keys:** Store long-term Scruple holdings in separate cold/desktop wallets rather than on active pool servers or mining rigs.

Any Scruple operator can run this standalone service alongside a local `scruple node` to host a public or private mining pool with zero web-framework lock-in.

## Features

- **Zero duplicate work:** Every connected worker receives a disjoint 40-bit nonce slice (`slot << 40`) on each `get_block_template` job.
- **Light-mode RandomX verification (~256 MB RAM):** Shares are verified out-of-band before credit, and full-target solutions immediately call `submit_block` on your node.
- **PPLNS & automatic batch payouts:** Once a block hits coinbase maturity (`24` blocks on Mainnet), rewards distribute pro-rata across recent shares minus optional `--fee-bps` (e.g. for an operator or community Grain Faucet), paying out automatically in multi-output SQIsign transactions.
- **Private-by-default public REST endpoints + Stratum-lite WebSocket (`ws://` / `wss://`):**
  - `GET /ws` and `GET /ws/pool` — `scruple-pool-v1` WebSocket endpoint
  - `GET /api/v1/stats` — pool + network telemetry, `client_agents` breakdown, anonymous `high_scores`, persistent `uptime_secs`, and 24h `hashrate_history` (miner addresses, worker names, and pending balances are omitted unless opted in with `--expose-public-miners`)
  - `GET /api/v1/history` — persistent 24h/7d/all-time hashrate series and daily rollups across restarts
  - `GET /api/v1/blocks`, `/api/v1/payouts` — block maturity/effort and payout batch summaries (`finder_address` and `recipients` redacted by default)
  - `GET /api/v1/miner/<address>` — full-address capability lookup returning that miner's own active workers, per-worker lifetime totals (`worker_totals`), share stats, pending/paid balance, and estimated next-block PPLNS share
  - `GET /healthz`

## Building

```bash
git clone https://github.com/TekkadanPlays/scruple-pool
cd scruple-pool
cargo build --release
```

*(Depends on `scruple` implementing `scruple-pool-v1` and is compatible with `scruple mine --pool` and `scruple-gui`.)*

## Running with `scruple node`

```bash
# 1. Start a local Scruple node (cookie auth enabled automatically)
scruple node --network mainnet --data-dir ./node-data --prune 2000

# 2. Start scruple-pool
scruple-pool \
  --network mainnet \
  --listen 0.0.0.0:8334 \
  --data-dir ./pool-data \
  --node-rpc 127.0.0.1:18332 \
  --rpc-cookie ./node-data/.cookie \
  --pool-name "Community Scruple Pool" \
  --fee-bps 100 \
  --fee-address xsl1...
```

## Connecting Miners

CLI:

```bash
scruple mine --pool wss://your-pool.example/ws --to xsl1... --threads 8 --full-mem
```

GUI (`scruple-gui`): switch the Overview Miner toggle to **Pool Mining**, click **+ Add Pool**, and paste your `wss://.../ws` endpoint.

## Stratum TCP (`rx/scruple`) & `xmrig-scruple` Bridge

Stock Monero/RandomX `rx/0` XMRig and rental marketplaces cannot mine Scruple directly because Scruple's 85-byte header places its 8-byte nonce at byte offset `77` (not byte `39`) and evaluates PoW big-endian (`hash[0..8]`) instead of Monero's trailing little-endian `u64` (`hash[24..32]`).

Using [`xmrig-scruple`](https://github.com/TekkadanPlays/xmrig-scruple) (`--algo=rx/scruple` or `--coin=scruple`):

1. **Local TCP-to-WSS bridge** (connects `xmrig-scruple` to public `wss://.../ws` pools such as Mycelium Pool over your VPN):

   ```bash
   cargo build --release --bin scruple-stratum-bridge
   ./target/release/scruple-stratum-bridge \
     --pool wss://pool.mycelium.social/ws \
     --listen 127.0.0.1:3333

   # Then point xmrig-scruple (https://github.com/TekkadanPlays/xmrig-scruple) at the local bridge:
   xmrig --algo=rx/scruple -o 127.0.0.1:3333 -u xsl1...rig1 -p x --donate-level=0
   ```

2. **Optional native TCP Stratum port** directly on `scruple-pool`:

   Pass `--stratum-listen 0.0.0.0:3333` (or `SCRUPLE_POOL_STRATUM_LISTEN`) when running `scruple-pool` to accept `xmrig-scruple` workers directly without an intermediate WebSocket hop.
