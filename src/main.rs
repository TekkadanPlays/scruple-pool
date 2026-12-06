use std::net::SocketAddr;
use std::sync::Arc;

use clap::Parser;
use scruple_pool::config::PoolConfig;
use scruple_pool::coordinator::PoolCoordinator;
use scruple_pool::http::build_router;
use scruple_pool::payouts::run_settlement_cycle;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = PoolConfig::parse();
    let listen_addr: SocketAddr = config.listen.parse()?;
    let poll_interval = config.template_poll_interval();
    let payout_interval = config.payout_interval();

    let coord = PoolCoordinator::open(config.clone())?;
    eprintln!(
        "[scruple-pool] listening on {} network={:?} rpc={} wallet_addr={} fee_bps={}",
        listen_addr,
        config.network,
        config.node_rpc,
        coord.current_mining_address(),
        config.fee_bps
    );

    // Wait briefly or do best-effort initial template pull so workers get work immediately on start.
    if let Err(e) = coord.refresh_template(true).await {
        eprintln!("[scruple-pool] initial template wait ({e}); background poller will retry");
    }

    // Template & cookie poller loop.
    {
        let c = Arc::clone(&coord);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(poll_interval);
            loop {
                ticker.tick().await;
                if let Err(e) = c.refresh_template(false).await {
                    if e.contains("unauthorized") || e.contains("missing --rpc-cookie") {
                        let _ = c.reload_cookie_fresh();
                    }
                    eprintln!("[scruple-pool] template poll: {e}");
                }
            }
        });
    }

    // Maturity + PPLNS batch payout loop.
    {
        let c = Arc::clone(&coord);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(payout_interval);
            loop {
                ticker.tick().await;
                if let Err(e) = run_settlement_cycle(&c).await {
                    eprintln!("[scruple-pool] payout cycle: {e}");
                }
            }
        });
    }

    let router = build_router(coord);
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;

    Ok(())
}
