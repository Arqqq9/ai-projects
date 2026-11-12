use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use cs2_arb::{
    config::{self, Config, Trade},
    engine::{self, Mode},
    pari::ProxyPool,
};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(
    version,
    about = "Async PARI → Polymarket spike engine; dry-run unless --live"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Run {
        #[arg(
            long,
            required_unless_present = "manifest",
            conflicts_with = "manifest"
        )]
        config: Option<PathBuf>,
        #[arg(long)]
        manifest: Option<PathBuf>,
        #[arg(long,conflicts_with_all=["dry_run","watch"])]
        live: bool,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        watch: bool,
    },
    Validate {
        #[arg(long)]
        config: PathBuf,
    },
    Replay {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    Newmap {
        #[arg(long)]
        id: String,
        #[arg(long)]
        map: u32,
        #[arg(long, default_value = "data/control")]
        control_dir: PathBuf,
    },
}
#[tokio::main]
async fn main() -> Result<()> {
    // Loads local secrets only at runtime; no credential files are committed.
    let _ = dotenvy::dotenv();
    let (writer, _guard) = tracing_appender::non_blocking(std::io::stderr());
    tracing_subscriber::fmt()
        .with_writer(writer)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .json()
        .init();
    match Cli::parse().command {
        Command::Validate { config } => {
            let c = Config::load(&config)?;
            println!(
                "OK: {} (map {}); default execution is dry-run",
                c.match_info.id, c.pari.map_number
            );
        }
        Command::Replay { input, config } => {
            let c = match config {
                Some(path) => Config::load(&path)?.trade,
                None => Trade::default(),
            };
            for d in engine::replay(&std::fs::read_to_string(input)?, &c)? {
                println!("{}", serde_json::to_string(&d)?);
            }
        }
        Command::Newmap {
            id,
            map,
            control_dir,
        } => engine::newmap(control_dir, &id, map).await?,
        Command::Run {
            config,
            manifest,
            live,
            watch,
            dry_run: _,
        } => {
            let configs = if let Some(path) = manifest {
                config::load_many(&path)?
            } else {
                vec![Config::load(
                    &config.expect("clap requires config or manifest"),
                )?]
            };
            ensure!(!configs.is_empty(), "no matches configured");
            let mode = Mode {
                live,
                watch_only: watch,
            };
            let stop = CancellationToken::new();
            let signals = stop.clone();
            tokio::spawn(async move {
                #[cfg(unix)]
                {
                    let mut term =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                            .expect("SIGTERM registration failed");
                    tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
                }
                #[cfg(not(unix))]
                {
                    let _ = tokio::signal::ctrl_c().await;
                }
                signals.cancel();
            });
            let mut pools = HashMap::new();
            let mut jobs = tokio::task::JoinSet::new();
            let mut prepared = Vec::new();
            for c in configs {
                let key = (
                    c.pari.proxy_file.clone(),
                    c.pari.proxy_min_interval_sec.to_bits(),
                    c.pari.timeout_ms,
                );
                let pool = if let Some(p) = pools.get(&key) {
                    Arc::clone(p)
                } else {
                    let p = ProxyPool::load(&c)?;
                    pools.insert(key, Arc::clone(&p));
                    p
                };
                prepared.push((c, pool));
            }
            for (c, pool) in prepared {
                jobs.spawn(engine::run(c, mode, pool, stop.clone()));
            }
            let mut failure = None;
            while let Some(result) = jobs.join_next().await {
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        stop.cancel();
                        if failure.is_none() {
                            failure = Some(e);
                        }
                    }
                    Err(e) => {
                        stop.cancel();
                        if failure.is_none() {
                            failure = Some(e.into());
                        }
                    }
                }
            }
            if let Some(e) = failure {
                return Err(e);
            }
        }
    }
    Ok(())
}
