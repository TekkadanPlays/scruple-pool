use std::net::SocketAddr;

use clap::Parser;
use scruple_pool::stratum::{run_stratum_bridge, BridgeConfig};

#[derive(Debug, Parser)]
#[command(
    name = "scruple-stratum-bridge",
    version,
    about = "Local TCP Stratum (`rx/scruple`) to WebSocket (`scruple-pool-v1`) bridge"
)]
struct BridgeCli {
    /// Local TCP Stratum bind address for miners (prefer loopback `127.0.0.1:3333` or a private VPN IP)
    #[arg(long, env = "SCRUPLE_STRATUM_LISTEN", default_value = "127.0.0.1:3333")]
    listen: String,

    /// Upstream `scruple-pool-v1` WebSocket endpoint (e.g. `wss://your-pool.example/ws`)
    #[arg(long, env = "SCRUPLE_STRATUM_POOL_URL")]
    pool: String,

    /// Fallback Scruple payout address if the Stratum login supplies only a worker name
    #[arg(long, env = "SCRUPLE_STRATUM_DEFAULT_ADDRESS")]
    default_address: Option<String>,

    /// Maximum concurrent local Stratum TCP client connections
    #[arg(long, env = "SCRUPLE_STRATUM_MAX_CLIENTS", default_value_t = 256)]
    max_clients: usize,

    /// Maximum concurrent Stratum TCP connections allowed per client IP
    #[arg(long, env = "SCRUPLE_STRATUM_MAX_CONNS_PER_IP", default_value_t = 64)]
    max_conns_per_ip: usize,

    /// Allow plaintext `ws://` connections to non-loopback remote pools (INSECURE; off by default)
    #[arg(
        long,
        env = "SCRUPLE_STRATUM_ALLOW_INSECURE_WS",
        default_value_t = false
    )]
    allow_insecure_ws: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = BridgeCli::parse();
    let listen_addr: SocketAddr = cli.listen.parse()?;
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    let bound = listener.local_addr()?;
    if !bound.ip().is_loopback() {
        eprintln!(
            "[scruple-stratum-bridge] WARN: listening on non-loopback {bound}; Stratum TCP is unencrypted — use only behind a VPN or private LAN"
        );
    }
    eprintln!(
        "[scruple-stratum-bridge] listening on {bound} (rx/scruple) -> upstream {}",
        cli.pool
    );

    run_stratum_bridge(
        listener,
        BridgeConfig {
            listen_addr: bound,
            pool_url: cli.pool,
            default_address: cli.default_address,
            max_clients: cli.max_clients,
            max_conns_per_ip: cli.max_conns_per_ip,
            allow_insecure_ws: cli.allow_insecure_ws,
        },
    )
    .await?;

    Ok(())
}
