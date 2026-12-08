//! `nexus-gateway`: run the HTTP gateway (same as `nexus serve`).
//!
//! Configuration: `--config <path>` or `NEXUS_CONFIG`, else `./nexus.toml`
//! if present, else the built-in mock-only defaults.

use std::path::PathBuf;

use anyhow::Context;
use nexus_gateway::{AppState, auth, bind, init_tracing, load_config, serve, shutdown_signal};

fn flag(args: &[String], name: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("usage: nexus-gateway [--config <path>] [--bind <addr>]");
        return Ok(());
    }
    init_tracing();
    let config_path = flag(&args, "--config").map(PathBuf::from);
    let config = load_config(config_path.as_deref()).context("loading configuration")?;
    let bind_addr = flag(&args, "--bind").unwrap_or_else(|| config.server.bind.clone());
    let state = AppState::from_config(&config, auth::keys_from_env()).await?;
    let (listener, addr) = bind(&bind_addr).await?;
    tracing::info!(%addr, auth = !state.api_keys.is_empty(), "nexus gateway listening");
    serve(listener, state, shutdown_signal()).await?;
    Ok(())
}
