//! `nexus`: command-line interface for the NEXUS harness.

mod bench;
mod remote;

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use futures::StreamExt;
use nexus_core::Kernel;
use nexus_core::types::{Budget, Event, Message, Request, Role, SCHEMA_VERSION};
use nexus_gateway::{AppState, auth, bind, init_tracing, load_config, serve, shutdown_signal};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(name = "nexus", version, about = "NEXUS universal AI harness (alpha)")]
struct Cli {
    /// Path to nexus.toml (default: $NEXUS_CONFIG, ./nexus.toml, built-in mock config).
    #[arg(long, global = true, env = "NEXUS_CONFIG")]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP gateway.
    Serve {
        /// Bind address (overrides [server].bind).
        #[arg(long)]
        bind: Option<String>,
    },
    /// Send one prompt and stream the answer to the terminal.
    Chat(ChatArgs),
    /// List routable models.
    Models {
        #[command(flatten)]
        remote: RemoteArgs,
    },
    /// Probe a running gateway's /healthz (exit code 0 when healthy).
    Health {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        url: String,
    },
    /// Measure gateway overhead against the mock provider.
    Bench(bench::BenchArgs),
}

#[derive(Args, Clone)]
struct RemoteArgs {
    /// Talk to a running gateway at this base URL instead of running in-process.
    #[arg(long)]
    url: Option<String>,
    /// Gateway API key (sent as a Bearer token).
    #[arg(long, env = "NEXUS_API_KEY", hide_env_values = true)]
    api_key: Option<String>,
}

#[derive(Args)]
struct ChatArgs {
    /// Model alias, provider/model, or model id.
    #[arg(long, short, default_value = "mock")]
    model: String,
    /// Optional system prompt.
    #[arg(long)]
    system: Option<String>,
    #[arg(long)]
    max_tokens: Option<u32>,
    #[arg(long)]
    temperature: Option<f32>,
    /// Deadline for the whole run in milliseconds.
    #[arg(long)]
    deadline_ms: Option<u64>,
    /// Reject the request if the cost estimate exceeds this many USD.
    #[arg(long)]
    max_cost_usd: Option<f64>,
    /// Print normalized events as JSON lines instead of text (in-process only).
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    remote: RemoteArgs,
    /// The prompt. Use "-" to read it from stdin.
    #[arg(required = true, num_args = 1..)]
    prompt: Vec<String>,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(cli).await {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Serve { bind: bind_addr } => {
            init_tracing();
            let config = load_config(cli.config.as_deref()).context("loading configuration")?;
            let addr = bind_addr.unwrap_or_else(|| config.server.bind.clone());
            let state = AppState::from_config(&config, auth::keys_from_env()).await?;
            let (listener, local) = bind(&addr).await?;
            tracing::info!(addr = %local, auth = !state.api_keys.is_empty(), "nexus gateway listening");
            serve(listener, state, shutdown_signal()).await?;
            Ok(())
        }
        Command::Chat(args) => chat(cli.config, args).await,
        Command::Models { remote } => match remote.url {
            Some(url) => remote::models(&url, remote.api_key.as_deref()).await,
            None => {
                let kernel = local_kernel(cli.config).await?;
                for m in kernel.models() {
                    println!("{:<24} {:<12} {}", m.id, m.provider, m.upstream_model);
                }
                Ok(())
            }
        },
        Command::Health { url } => remote::health(&url).await,
        Command::Bench(args) => bench::run(args).await,
    }
}

async fn local_kernel(config: Option<PathBuf>) -> Result<Arc<Kernel>> {
    let config = load_config(config.as_deref()).context("loading configuration")?;
    let state = AppState::from_config(&config, Vec::new()).await?;
    Ok(state.kernel)
}

fn read_prompt(parts: &[String]) -> Result<String> {
    if parts.len() == 1 && parts[0] == "-" {
        let mut s = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut s).context("reading stdin")?;
        return Ok(s);
    }
    Ok(parts.join(" "))
}

async fn chat(config: Option<PathBuf>, args: ChatArgs) -> Result<()> {
    let prompt = read_prompt(&args.prompt)?;
    if let Some(url) = &args.remote.url {
        let opts = remote::ChatOptions {
            model: &args.model,
            system: args.system.as_deref(),
            prompt: &prompt,
            max_tokens: args.max_tokens,
            temperature: args.temperature,
            deadline_ms: args.deadline_ms,
            max_cost_usd: args.max_cost_usd,
        };
        return remote::chat(url, args.remote.api_key.as_deref(), opts).await;
    }

    let kernel = local_kernel(config).await?;
    let mut messages = Vec::new();
    if let Some(s) = &args.system {
        messages.push(Message::text(Role::System, s));
    }
    messages.push(Message::text(Role::User, prompt));
    let request = Request {
        schema_version: SCHEMA_VERSION.into(),
        id: format!("cli-{}", std::process::id()),
        model: args.model.clone(),
        messages,
        tools: Vec::new(),
        deadline_ms: args.deadline_ms,
        max_output_tokens: args.max_tokens,
        temperature: args.temperature,
        budget: args.max_cost_usd.map(|c| Budget {
            max_cost_usd: Some(c),
        }),
    };
    let cancel = CancellationToken::new();
    let ctrl_c = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            ctrl_c.cancel();
        }
    });
    let mut run = kernel.submit(request, cancel)?;
    let provider = run.route.provider.clone();
    let mut stdout = std::io::stdout().lock();
    let mut usage = None;
    while let Some(ev) = run.next().await {
        if args.json {
            writeln!(stdout, "{}", serde_json::to_string(&ev)?)?;
            stdout.flush()?;
        }
        match ev {
            Event::TextDelta { text } if !args.json => {
                write!(stdout, "{text}")?;
                stdout.flush()?;
            }
            Event::Usage(u) => usage = Some(u),
            Event::Completed {
                finish_reason,
                attempts,
                ..
            } => {
                if !args.json {
                    writeln!(stdout)?;
                }
                let (i, o, cost) = usage
                    .as_ref()
                    .map(|u| (u.input_tokens, u.output_tokens, u.cost_usd))
                    .unwrap_or_default();
                let cost = cost.map(|c| format!(" cost=${c:.6}")).unwrap_or_default();
                eprintln!(
                    "[provider={provider} finish={} attempts={attempts} input_tokens={i} output_tokens={o}{cost}]",
                    finish_reason.as_str()
                );
                return Ok(());
            }
            Event::Failed { error, attempts } => {
                if !args.json {
                    writeln!(stdout)?;
                }
                bail!(
                    "{} (kind={}, attempts={attempts})",
                    error.message,
                    error.kind.as_str()
                );
            }
            _ => {}
        }
    }
    bail!("run ended without a terminal event")
}
