use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use cs2_arb::{
    bookmakers, chexx,
    config::{self, Config, Trade},
    engine::{self, Mode},
    pari::ProxyPool,
    winline,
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
    /// Inspect the public Winline guest snapshot, with sport and market labels.
    Winline {
        #[arg(long, default_value_t = 10)]
        duration_secs: u64,
    },
    /// Read-only multi-bookmaker collection; no trading API is invoked.
    Collect {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        duration_secs: Option<u64>,
    },
    #[command(name = "check", alias = "chexx")]
    Check {
        #[command(subcommand)]
        command: CheckCommand,
    },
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
#[derive(Subcommand)]
enum CheckCommand {
    /// List CS2 events from the public snapshot (no login).
    List {
        #[arg(long)]
        live_only: bool,
        #[arg(long, default_value_t = 1)]
        map: u32,
    },
    /// Stream a selected event; emits the latest state once a second.
    Watch {
        #[arg(long)]
        event_id: u64,
        #[arg(long, default_value_t = 1)]
        map: u32,
        #[arg(long, num_args = 2, required = true)]
        teams: Vec<String>,
        #[arg(long)]
        market_id: Option<u64>,
        /// Set only after confirming this market and outcome mapping in the UI.
        #[arg(long)]
        mapping_verified: bool,
        #[arg(long,default_value="ws",value_parser=["ws","http"])]
        mode: String,
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        duration_secs: Option<u64>,
    },
}
fn shutdown_token() -> CancellationToken {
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
    stop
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
        Command::Winline { duration_secs } => {
            ensure!(
                (1..=30).contains(&duration_secs),
                "discovery duration must be 1..30 seconds"
            );
            let s = winline::discover(
                std::time::Duration::from_secs(duration_secs),
                shutdown_token(),
            )
            .await?;
            println!("{}", serde_json::to_string(&s)?);
        }
        Command::Collect {
            config,
            duration_secs,
        } => {
            bookmakers::collect(
                bookmakers::Settings::load(&config)?,
                duration_secs.map(std::time::Duration::from_secs),
                shutdown_token(),
            )
            .await?
        }
        Command::Check { command } => match command {
            CheckCommand::List { live_only, map } => {
                ensure!(
                    map <= 3,
                    "--map must be 0..3 for the default market mapping"
                );
                let c = chexx::Settings {
                    map_number: map,
                    ..Default::default()
                };
                let http = cs2_arb::http::client(c.timeout_ms, None)?;
                for event in chexx::fetch(&http, &c, None).await? {
                    if live_only && (event.status != 1 || event.state != 1) {
                        continue;
                    }
                    let mut available_maps = event
                        .markets
                        .iter()
                        .filter(|m| m.status == 1 && m.state == 1 && m.outcomes.len() == 2)
                        .filter_map(|m| {
                            if m.specifiers.is_empty() && m.id == 186 {
                                Some(0u32)
                            } else if let Some(n) = m.specifiers.strip_prefix("mapnr=") {
                                n.parse::<u32>()
                                    .ok()
                                    .filter(|n| *n <= 3 && m.id == 310857 + *n as u64)
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>();
                    available_maps.sort_unstable();
                    available_maps.dedup();
                    let mut c = c.clone();
                    c.event_id = event.id;
                    let mut state = chexx::State::new(c);
                    state.replace(vec![event]);
                    let mut value = serde_json::to_value(state.snapshot())?;
                    value["available_maps"] = serde_json::to_value(available_maps)?;
                    println!("{}", serde_json::to_string(&value)?);
                }
            }
            CheckCommand::Watch {
                event_id,
                map,
                teams,
                market_id,
                mapping_verified,
                mode,
                output,
                duration_secs,
            } => {
                let cfg = chexx::Settings {
                    event_id,
                    map_number: map,
                    market_id,
                    mapping_verified,
                    mode: if mode == "ws" {
                        chexx::Mode::Ws
                    } else {
                        chexx::Mode::Http
                    },
                    ..Default::default()
                };
                let teams: [String; 2] = teams.try_into().expect("clap requires two teams");
                bookmakers::watch_check(
                    cfg,
                    teams,
                    output,
                    duration_secs.map(std::time::Duration::from_secs),
                    shutdown_token(),
                )
                .await?;
            }
        },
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
            let stop = shutdown_token();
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
