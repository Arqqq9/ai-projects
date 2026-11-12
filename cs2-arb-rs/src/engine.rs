use crate::{
    config::Config,
    execution::{self, Broker, Clob, Signal},
    http::now_ms,
    pari::{self, PariSnapshot, ProxyPool},
    poly::{self, PolySnapshot},
    strategy::{Strategy, fair},
};
use anyhow::{Context, Result, ensure};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug)]
pub struct Mode {
    pub live: bool,
    pub watch_only: bool,
}
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MapCommand {
    pub action: String,
    pub map_number: u32,
}
pub async fn newmap(dir: PathBuf, id: &str, map: u32) -> Result<()> {
    ensure!(
        !id.is_empty()
            && id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_".contains(c)),
        "invalid match ID"
    );
    ensure!(map > 0, "map must be >=1");
    tokio::fs::create_dir_all(&dir).await?;
    let path = dir.join(format!("{id}.json"));
    let tmp = dir.join(format!("{id}.tmp"));
    tokio::fs::write(
        &tmp,
        serde_json::to_vec(&MapCommand {
            action: "newmap".into(),
            map_number: map,
        })?,
    )
    .await?;
    tokio::fs::rename(tmp, path).await?;
    Ok(())
}
fn control_path(cfg: &Config) -> PathBuf {
    cfg.trade
        .state_dir
        .parent()
        .unwrap_or(std::path::Path::new("data"))
        .join("control")
        .join(format!("{}.json", cfg.match_info.id))
}
async fn take_map(cfg: &Config) -> Result<Option<u32>> {
    let path = control_path(cfg);
    let bytes = match tokio::fs::read(&path).await {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let cmd: MapCommand = serde_json::from_slice(&bytes)?;
    ensure!(
        cmd.action == "newmap" && cmd.map_number > 0 && cfg.pari.map_number > 0,
        "invalid map command or BO1 map switch"
    );
    tokio::fs::remove_file(path).await?;
    Ok(Some(cmd.map_number))
}
fn quoted(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
async fn csv_writer(
    path: PathBuf,
    sep: String,
    mut rows: mpsc::Receiver<Vec<String>>,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let f = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    let empty = f.metadata().await?.len() == 0;
    let mut f = tokio::io::BufWriter::new(f);
    if empty {
        f.write_all(
            format!(
                "{}\n",
                [
                    "timestamp_ms",
                    "match",
                    "team1",
                    "team2",
                    "pari_k1",
                    "pari_k2",
                    "poly_ask1",
                    "poly_ask2",
                    "tradable"
                ]
                .join(&sep)
            )
            .as_bytes(),
        )
        .await?;
    }
    let mut flush = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            row=rows.recv()=>match row {Some(row)=>f.write_all(format!("{}\n",row.join(&sep)).as_bytes()).await?,None=>{f.flush().await?;return Ok(())}},
            _=flush.tick()=>f.flush().await?,
        }
    }
}
async fn generation(
    cfg: &Config,
    mode: Mode,
    pool: Arc<ProxyPool>,
    parent: &CancellationToken,
) -> Result<Option<u32>> {
    let stop = parent.child_token();
    let mut jobs = JoinSet::<Result<()>>::new();
    let (pari_tx, mut pari_rx) = watch::channel(PariSnapshot::default());
    jobs.spawn(pari::run(cfg.clone(), pool, pari_tx, stop.clone()));
    let result=async {
        // The feed keeps retrying; Ctrl-C can cancel startup or market discovery.
        loop {
            if pari_rx.borrow().teams.iter().all(|s|!s.is_empty()){break;}
            tokio::select!{_=stop.cancelled()=>return Ok(None),r=pari_rx.changed()=>{if r.is_err(){if stop.is_cancelled(){return Ok(None);}return Err(anyhow::anyhow!("PARI channel closed during startup"));}},r=jobs.join_next()=>{if stop.is_cancelled(){return Ok(None);}r.context("PARI task disappeared")?? ?;anyhow::bail!("PARI feed stopped during startup");}}
        }
        let market=loop {
            let teams=pari_rx.borrow().teams.clone();
            let result=tokio::select!{_=stop.cancelled()=>return Ok(None),r=poly::resolve(cfg,&teams)=>r};
            match result {Ok(m)=>break m,Err(_) if cfg.poly.wait_for_market=>{
                tracing::warn!(match_id=%cfg.match_info.id,"market unavailable or team mapping failed; retrying");
                tokio::select!{_=stop.cancelled()=>return Ok(None),_=tokio::time::sleep(Duration::from_secs_f64(cfg.poly.market_retry_sec))=>{}}
            },Err(e)=>return Err(e.context("market discovery failed"))}
        };
        let (poly_tx,poly_rx)=watch::channel(PolySnapshot::default());
        jobs.spawn(poly::run(cfg.clone(),market.clone(),poly_tx,stop.clone()));
        let (signals_tx,signals_rx)=mpsc::channel(1);let (busy_tx,busy_rx)=watch::channel(mode.live && !mode.watch_only);
        if mode.live && !mode.watch_only {
            let broker:Arc<dyn Broker>=Arc::new(tokio::select!{_=stop.cancelled()=>return Ok(None),r=Clob::from_env(&cfg.poly.clob_url)=>r?});
            jobs.spawn(execution::worker(broker,cfg.trade.clone(),market.clone(),cfg.match_info.id.clone(),execution::WorkerChannels{signals:signals_rx,quotes:poly_rx.clone(),busy:busy_tx.clone(),stop:stop.clone()}));
        }else{drop(signals_rx);}
        let (rows_tx,rows_rx)=mpsc::channel(1024);
        let writer=if mode.watch_only {Some(tokio::spawn(csv_writer(cfg.watch.history_csv.clone(),cfg.watch.csv_sep.clone(),rows_rx)))}else{drop(rows_rx);None};
        let mut strategy=Strategy::default();let mut control=tokio::time::interval(Duration::from_millis(500));
        let mut dropped=0u64;
        let outcome=loop {tokio::select! {
            _=stop.cancelled()=>break Ok(None),
            r=jobs.join_next()=>{match r {Some(Ok(Ok(()))) if stop.is_cancelled()=>break Ok(None),Some(Ok(Err(e)))=>break Err(e),Some(Err(e))=>break Err(e.into()),_=>break Err(anyhow::anyhow!("background task stopped unexpectedly"))}},
            _=control.tick()=>{
                if !*busy_rx.borrow() {match take_map(cfg).await {Ok(Some(map)) if map!=cfg.pari.map_number=>break Ok(Some(map)),Ok(_)=>{},Err(e)=>{tracing::warn!(match_id=%cfg.match_info.id,error=%e,"map command rejected");}}}
                if writer.as_ref().is_some_and(|w|w.is_finished()) {break Err(anyhow::anyhow!("CSV writer stopped; inspect output permissions"));}
            },
            changed=pari_rx.changed()=>{
                if changed.is_err() {if stop.is_cancelled(){break Ok(None);}break Err(anyhow::anyhow!("PARI channel closed unexpectedly"));}
                let pari=pari_rx.borrow_and_update().clone();
                let asks=poly_rx.borrow().asks(Duration::from_millis(cfg.trade.max_quote_age_ms));
                let current=pari.received.elapsed()<=Duration::from_millis(cfg.trade.max_pari_age_ms);
                let started=std::time::Instant::now();
                let decision=strategy.observe(if current{pari.odds}else{None},asks,&cfg.trade);
                if mode.watch_only {
                    let odds=pari.odds;let row=vec![now_ms().to_string(),quoted(&cfg.match_info.id),quoted(&pari.teams[0]),quoted(&pari.teams[1]),odds.map(|k|k[0].to_string()).unwrap_or_default(),odds.map(|k|k[1].to_string()).unwrap_or_default(),asks.map(|p|p[0].to_string()).unwrap_or_default(),asks.map(|p|p[1].to_string()).unwrap_or_default(),(current&&odds.is_some()&&asks.is_some()).to_string()];
                    if rows_tx.try_send(row).is_err(){dropped+=1;if dropped.is_power_of_two(){tracing::warn!(match_id=%cfg.match_info.id,dropped,"CSV queue full; samples dropped");}}
                }else if let Some(d)=decision {
                    tracing::info!(match_id=%cfg.match_info.id,side=d.side,spike_pct=d.spike_pct,edge=d.edge,decision_us=started.elapsed().as_micros() as u64,live=mode.live,"strategy signal");
                    if mode.live && !*busy_rx.borrow() && signals_tx.try_send(Signal{decision:d,pari_received:pari.received}).is_ok() {busy_tx.send_replace(true);}
                }
            }
        }};
        drop(rows_tx);
        if let Some(writer)=writer {writer.await??;}
        outcome
    }.await;
    stop.cancel();
    // Do not abort execution mid-request: its durable intent must be reconciled.
    while let Some(job) = jobs.join_next().await {
        if let Ok(Err(e)) = job
            && result.is_ok()
        {
            return Err(e);
        }
    }
    result
}
pub async fn run(
    mut cfg: Config,
    mode: Mode,
    pool: Arc<ProxyPool>,
    stop: CancellationToken,
) -> Result<()> {
    loop {
        tracing::info!(match_id=%cfg.match_info.id,map=cfg.pari.map_number,live=mode.live,watch=mode.watch_only,"starting match");
        match generation(&cfg, mode, Arc::clone(&pool), &stop).await? {
            None => return Ok(()),
            Some(map) => {
                cfg.pari.map_number = map;
                cfg.poly.map_number = map;
                cfg.poly.market_slug.clear();
            }
        }
    }
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayEvent {
    pub odds: Option<[f64; 2]>,
    pub asks: Option<[f64; 2]>,
}
pub fn replay(text: &str, cfg: &crate::config::Trade) -> Result<Vec<crate::strategy::Decision>> {
    let mut s = Strategy::default();
    let mut out = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let event: ReplayEvent = serde_json::from_str(line)?;
        if let Some(d) = s.observe(event.odds, event.asks, cfg) {
            out.push(d);
        }
    }
    Ok(out)
}
/// Fair probability calculation is exposed for offline validation/reporting.
pub fn fair_probs(odds: [f64; 2]) -> Option<[f64; 2]> {
    fair(odds)
}
