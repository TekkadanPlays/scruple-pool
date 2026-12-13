use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use scruple::params::Network;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "scruple-pool",
    version,
    about = "Headless pure-Rust PPLNS mining pool coordinator for Scruple (XSL / ℈)"
)]
pub struct PoolConfig {
    /// Network preset (`mainnet`, `testnet`, or `devnet`)
    #[arg(long, env = "SCRUPLE_POOL_NETWORK", default_value = "mainnet")]
    pub network: Network,

    /// HTTP + WebSocket bind address (`GET /ws`, `GET /ws/pool`, `GET /api/v1/*`)
    #[arg(long, env = "SCRUPLE_POOL_LISTEN", default_value = "0.0.0.0:8334")]
    pub listen: String,

    /// Pool state directory (`pool.redb`, `pool-wallet.json`, `pool-wallet.mnemonic`)
    #[arg(long, env = "SCRUPLE_POOL_DATA_DIR", default_value = "./pool-data")]
    pub data_dir: PathBuf,

    /// Scruple node JSON-RPC host:port
    #[arg(long, env = "SCRUPLE_POOL_NODE_RPC", default_value = "127.0.0.1:18332")]
    pub node_rpc: String,

    /// Path to Scruple node `.cookie` file (or raw 64-hex cookie token)
    #[arg(long, env = "SCRUPLE_POOL_RPC_COOKIE")]
    pub rpc_cookie: Option<PathBuf>,

    /// Human-readable pool name advertised in `Welcome` and `/api/v1/stats`
    #[arg(long, env = "SCRUPLE_POOL_NAME", default_value = "Scruple Pool")]
    pub pool_name: String,

    /// Pool fee in basis points (`100` = 1.00%, max `5000` = 50%)
    #[arg(long, env = "SCRUPLE_POOL_FEE_BPS", default_value_t = 0)]
    pub fee_bps: u16,

    /// Optional payout address receiving `--fee-bps` when blocks mature
    #[arg(long, env = "SCRUPLE_POOL_FEE_ADDRESS")]
    pub fee_address: Option<String>,

    /// Optional file containing a payout address for `--fee-bps` (checked dynamically before each block settles)
    #[arg(long, env = "SCRUPLE_POOL_FEE_ADDRESS_FILE")]
    pub fee_address_file: Option<PathBuf>,

    /// Minimum pending balance in grains before batch payout (`10_000_000` = 0.10 XSL)
    #[arg(
        long,
        env = "SCRUPLE_POOL_MIN_PAYOUT_GRAINS",
        default_value_t = 10_000_000
    )]
    pub min_payout_grains: u64,

    /// PPLNS hard cap on the number of recent shares examined when snapshotting a block
    #[arg(long, env = "SCRUPLE_POOL_PPLNS_SHARES", default_value_t = 200_000)]
    pub pplns_shares: usize,

    /// PPLNS window length as a multiple of the expected work of one network block (0 = share cap only)
    #[arg(long, env = "SCRUPLE_POOL_PPLNS_WINDOW_FACTOR", default_value_t = 2)]
    pub pplns_window_factor: u64,

    /// Starting share difficulty assigned to newly connected workers (also seeded from reported_hps when higher)
    #[arg(long, env = "SCRUPLE_POOL_INITIAL_SHARE_DIFF", default_value_t = 8_192)]
    pub initial_share_diff: u64,

    /// Minimum allowed VarDiff share difficulty
    #[arg(long, env = "SCRUPLE_POOL_MIN_SHARE_DIFF", default_value_t = 4)]
    pub min_share_diff: u64,

    /// Target interval between shares per worker for VarDiff retargeting (seconds)
    #[arg(long, env = "SCRUPLE_POOL_TARGET_SHARE_SECS", default_value_t = 20)]
    pub target_share_secs: u64,

    /// Maximum concurrent WebSocket connections allowed from a single client IP
    #[arg(long, env = "SCRUPLE_POOL_MAX_CONNS_PER_IP", default_value_t = 64)]
    pub max_conns_per_ip: usize,

    /// Global maximum concurrent WebSocket worker sessions across the entire pool
    #[arg(long, env = "SCRUPLE_POOL_MAX_WORKERS", default_value_t = 2_048)]
    pub max_workers: usize,

    /// Trust `X-Forwarded-For` / `X-Real-IP` headers when the TCP peer is loopback or private cluster space
    #[arg(
        long,
        env = "SCRUPLE_POOL_TRUST_PROXY_HEADERS",
        default_value_t = false
    )]
    pub trust_proxy_headers: bool,

    /// Template polling interval in milliseconds
    #[arg(long, env = "SCRUPLE_POOL_TEMPLATE_POLL_MS", default_value_t = 1500)]
    pub template_poll_ms: u64,

    /// Payout & maturity check interval in seconds
    #[arg(long, env = "SCRUPLE_POOL_PAYOUT_INTERVAL_SECS", default_value_t = 15)]
    pub payout_interval_secs: u64,

    /// Disconnect WebSocket worker sessions after this many seconds without any received frame
    #[arg(long, env = "SCRUPLE_POOL_WORKER_IDLE_SECS", default_value_t = 90)]
    pub worker_idle_secs: u64,

    /// Wallet passphrase for `<data-dir>/pool-wallet.json` (prefer env `SCRUPLE_POOL_WALLET_PASSPHRASE` or unencrypted 0600 key inside private volume)
    #[arg(long, env = "SCRUPLE_POOL_WALLET_PASSPHRASE")]
    pub wallet_passphrase: Option<String>,

    /// Expose truncated miner addresses, worker names, and public address leaderboards on unauthenticated `/api/v1/*` endpoints (disabled by default for miner privacy)
    #[arg(
        long,
        env = "SCRUPLE_POOL_EXPOSE_PUBLIC_MINERS",
        default_value_t = false
    )]
    pub expose_public_miners: bool,

    /// Optional TCP Stratum bind address for `rx/scruple` miners (e.g. `0.0.0.0:3333`)
    #[arg(long, env = "SCRUPLE_POOL_STRATUM_LISTEN")]
    pub stratum_listen: Option<String>,
}

impl PoolConfig {
    pub fn pplns_window_work(&self, expected_block_work: u64) -> u64 {
        expected_block_work.saturating_mul(self.pplns_window_factor)
    }

    pub fn worker_idle_timeout(&self) -> Duration {
        Duration::from_secs(self.worker_idle_secs.max(1))
    }

    pub fn keepalive_interval(&self) -> Duration {
        let idle = self.worker_idle_timeout();
        (idle / 3).clamp(Duration::from_millis(500), Duration::from_secs(15))
    }

    pub fn template_poll_interval(&self) -> Duration {
        Duration::from_millis(self.template_poll_ms.clamp(200, 10_000))
    }

    pub fn payout_interval(&self) -> Duration {
        Duration::from_secs(self.payout_interval_secs.clamp(1, 300))
    }
}
