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
    /// Local TCP Stratum bind address for miners (e.g. `127.0.0.1:3333`)
    #[arg(long, env = "SCRUPLE_STRATUM_LISTEN", default_value = "127.0.0.1:3333")]
    listen: String,

    /// Upstream `scruple-pool-v1` WebSocket endpoint (`wss://` or `ws://`)
    #[arg(
        long,
        env = "SCRUPLE_STRATUM_POOL_URL",
        default_value = "wss://pool.mycelium.social/ws"
    )]
    pool: String,

    /// Fallback Scruple payout address if the Stratum login supplies only a worker name
    #[arg(long, env = "SCRUPLE_STRATUM_DEFAULT_ADDRESS")]
    default_address: Option<String>,

    /// Maximum concurrent local Stratum TCP client connections
    #[arg(long, env = "SCRUPLE_STRATUM_MAX_CLIENTS", default_value_t = 256)]
    max_clients: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = BridgeCli::parse();
    let listen_addr: SocketAddr = cli.listen.parse()?;
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    let bound = listener.local_addr()?;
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
        },
    )
    .await?;

    Ok(())
}
