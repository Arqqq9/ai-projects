//! Read-only, multi-bookmaker collection. There is no execution path in this module.
//! Each adapter keeps its own identifiers, timestamps and health. Fair prices from
//! a shared upstream count as one source group, not independent confirmation.
use crate::{chexx, config::Config, fonbet, http::now_ms, pari, strategy::fair, winline};
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum QuoteStatus {
    Live,
    Blocked,
    Disconnected,
    Unverified,
    WrongTeams,
    Stale,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Quote {
    pub source: String,
    pub group: String,
    pub event_id: String,
    pub map_number: u32,
    pub teams: [String; 2],
    pub odds: Option<[f64; 2]>,
    pub fair: Option<[f64; 2]>,
    pub source_updated_ms: Option<u64>,
    pub observed_ms: u64,
    pub status: QuoteStatus,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Pari,
    Chexx,
    Winline,
    Fonbet,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    pub id: String,
    pub kind: Kind,
    pub group: Option<String>,
    pub team_labels: Option<[String; 2]>,
    pub config: Option<PathBuf>,
    pub chexx: Option<chexx::Settings>,
    pub winline: Option<winline::Settings>,
    pub fonbet: Option<fonbet::Settings>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub match_id: String,
    pub teams: [String; 2],
    pub map_number: u32,
    pub publish_ms: u64,
    pub max_age_ms: u64,
    pub min_groups: usize,
    pub output: Option<PathBuf>,
    pub sources: Vec<SourceConfig>,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            match_id: "match".into(),
            teams: Default::default(),
            map_number: 1,
            publish_ms: 1000,
            max_age_ms: 45000,
            min_groups: 2,
            output: None,
            sources: vec![],
        }
    }
}
impl Settings {
    pub fn load(path: &Path) -> Result<Self> {
        let mut s: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        let base = path.parent().unwrap_or(Path::new("."));
        s.output = s.output.map(|p| base.join(p));
        for source in &mut s.sources {
            source.config = source.config.as_ref().map(|p| base.join(p));
        }
        s.validate()?;
        Ok(s)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.match_id.is_empty()
                && self
                    .match_id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_".contains(c)),
            "invalid match_id"
        );
        ensure!(
            self.teams.iter().all(|s| !normalize(s).is_empty())
                && normalize(&self.teams[0]) != normalize(&self.teams[1]),
            "two distinct canonical teams required"
        );
        ensure!(
            (100..=60000).contains(&self.publish_ms) && (1000..=3600000).contains(&self.max_age_ms),
            "invalid publishing/TTL interval"
        );
        ensure!(
            !self.sources.is_empty() && self.min_groups > 0,
            "sources and min_groups must be nonzero"
        );
        let mut ids = HashSet::new();
        for source in &self.sources {
            ensure!(
                !source.id.is_empty() && ids.insert(&source.id),
                "empty or duplicate source ID"
            );
            ensure!(
                source.group.as_ref().is_none_or(|s| !s.is_empty()),
                "empty source group"
            );
            if let Some(labels) = &source.team_labels {
                ensure!(
                    labels.iter().all(|s| !normalize(s).is_empty())
                        && normalize(&labels[0]) != normalize(&labels[1]),
                    "invalid source team_labels"
                );
            }
            if !matches!(source.kind, Kind::Fonbet) {
                ensure!(source.fonbet.is_none(), "unexpected Fonbet settings");
            }
            if !matches!(source.kind, Kind::Winline) {
                ensure!(source.winline.is_none(), "unexpected Winline settings");
            }
            match source.kind {
                Kind::Fonbet => {
                    ensure!(
                        source.config.is_none() && source.chexx.is_none(),
                        "Fonbet uses [sources.fonbet]"
                    );
                    let cfg = source.fonbet.as_ref().context("missing Fonbet settings")?;
                    cfg.validate()?;
                    ensure!(
                        cfg.map_number == self.map_number,
                        "Fonbet map differs from common map"
                    );
                }
                Kind::Winline => {
                    ensure!(
                        source.config.is_none() && source.chexx.is_none(),
                        "Winline uses [sources.winline]"
                    );
                    let cfg = source
                        .winline
                        .as_ref()
                        .context("missing Winline settings")?;
                    cfg.validate()?;
                    ensure!(
                        cfg.map_number == self.map_number,
                        "Winline map differs from common map"
                    );
                }
                Kind::Pari => {
                    ensure!(
                        source.chexx.is_none(),
                        "PARI source cannot contain chexx settings"
                    );
                    let path = source
                        .config
                        .as_ref()
                        .context("PARI source needs config path")?;
                    let cfg = Config::load(path)?;
                    ensure!(
                        cfg.pari.map_number == self.map_number,
                        "PARI map differs from common map"
                    );
                }
                Kind::Chexx => {
                    ensure!(
                        source.config.is_none(),
                        "Chexx source uses [sources.chexx], not config path"
                    );
                    let cfg = source.chexx.as_ref().context("missing Chexx settings")?;
                    cfg.validate()?;
                    ensure!(
                        cfg.map_number == self.map_number,
                        "Chexx map differs from common map"
                    );
                }
            }
        }
        Ok(())
    }
}
pub fn normalize(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .filter(|c| c.is_alphanumeric())
        .collect()
}
pub fn align(mut q: Quote, canonical: &[String; 2], labels: Option<&[String; 2]>) -> Quote {
    if q.odds.is_none() {
        q.fair = None;
        q.teams = canonical.clone();
        return q;
    }
    let expected = labels.unwrap_or(canonical).each_ref().map(|s| normalize(s));
    let observed = q.teams.each_ref().map(|s| normalize(s));
    if observed == expected {
    } else if observed == [expected[1].clone(), expected[0].clone()] {
        q.odds = q.odds.map(|p| [p[1], p[0]]);
    } else {
        q.odds = None;
        q.fair = None;
        q.status = QuoteStatus::WrongTeams;
        return q;
    }
    q.teams = canonical.clone();
    q.fair = q.odds.and_then(fair);
    if q.fair.is_none() {
        q.status = QuoteStatus::Blocked;
    }
    q
}
#[derive(Clone, Debug, Serialize)]
pub struct Consensus {
    pub method: &'static str,
    pub fair: [f64; 2],
    pub source_groups: Vec<String>,
    pub spread_probability: f64,
}
#[derive(Clone, Debug, Serialize)]
pub struct Frame {
    pub timestamp_ms: u64,
    pub match_id: String,
    pub teams: [String; 2],
    pub map_number: u32,
    pub sources: Vec<Quote>,
    pub consensus: Option<Consensus>,
    pub updates_since_publish: u64,
}
pub fn frame(c: &Settings, quotes: &BTreeMap<String, Quote>, now: u64, updates: u64) -> Frame {
    let mut sources = vec![];
    let mut groups: BTreeMap<String, Quote> = BTreeMap::new();
    for quote in quotes.values() {
        let mut q = quote.clone();
        if matches!(q.status, QuoteStatus::Live | QuoteStatus::Unverified)
            && (now.saturating_sub(q.observed_ms) > c.max_age_ms || q.observed_ms > now + 1000)
        {
            q.status = QuoteStatus::Stale;
        }
        if q.status == QuoteStatus::Live && q.fair.is_some() {
            let insert = groups
                .get(&q.group)
                .is_none_or(|old| old.observed_ms < q.observed_ms);
            if insert {
                groups.insert(q.group.clone(), q.clone());
            }
        }
        sources.push(q);
    }
    let consensus = if groups.len() >= c.min_groups {
        let mut p = groups
            .values()
            .filter_map(|q| q.fair.map(|p| p[0]))
            .collect::<Vec<_>>();
        p.sort_by(f64::total_cmp);
        let median = if p.len().is_multiple_of(2) {
            (p[p.len() / 2 - 1] + p[p.len() / 2]) / 2.
        } else {
            p[p.len() / 2]
        };
        Some(Consensus {
            method: "median_by_source_group",
            fair: [median, 1. - median],
            source_groups: groups.keys().cloned().collect(),
            spread_probability: p[p.len() - 1] - p[0],
        })
    } else {
        None
    };
    Frame {
        timestamp_ms: now,
        match_id: c.match_id.clone(),
        teams: c.teams.clone(),
        map_number: c.map_number,
        sources,
        consensus,
        updates_since_publish: updates,
    }
}
#[async_trait]
pub trait BookmakerSource: Send {
    async fn run(
        self: Box<Self>,
        updates: mpsc::Sender<Quote>,
        stop: CancellationToken,
    ) -> Result<()>;
}
struct PariSource {
    id: String,
    group: String,
    cfg: Config,
}
#[async_trait]
impl BookmakerSource for PariSource {
    async fn run(
        self: Box<Self>,
        updates: mpsc::Sender<Quote>,
        stop: CancellationToken,
    ) -> Result<()> {
        let pool = pari::ProxyPool::load(&self.cfg)?;
        let (out, mut rx) = watch::channel(pari::PariSnapshot::default());
        let child = stop.child_token();
        let _guard = child.clone().drop_guard();
        let mut task = tokio::spawn(pari::run(self.cfg.clone(), pool, out, child.clone()));
        let result = loop {
            tokio::select! {
                _=stop.cancelled()=>break Ok(()),
                r=&mut task=>break match r{Ok(r)=>r,Err(e)=>Err(e.into())},
                r=rx.changed()=>{
                    if r.is_err(){if stop.is_cancelled(){break Ok(());}break Err(anyhow::anyhow!("PARI source closed"));}
                    let snap=rx.borrow_and_update().clone();
                    let q=Quote{source:self.id.clone(),group:self.group.clone(),event_id:self.cfg.pari.event_id.to_string(),map_number:self.cfg.pari.map_number,teams:snap.teams,odds:snap.odds,fair:snap.odds.and_then(fair),source_updated_ms:None,observed_ms:now_ms(),status:if snap.odds.is_some(){QuoteStatus::Live}else{QuoteStatus::Blocked}};
                    tokio::select!{_=stop.cancelled()=>break Ok(()),r=updates.send(q)=>if r.is_err(){break Ok(());}}
                }
            }
        };
        child.cancel();
        if !task.is_finished() {
            task.await??;
        }
        result
    }
}
struct CheckSource {
    id: String,
    group: String,
    cfg: chexx::Settings,
}
#[async_trait]
impl BookmakerSource for CheckSource {
    async fn run(
        self: Box<Self>,
        updates: mpsc::Sender<Quote>,
        stop: CancellationToken,
    ) -> Result<()> {
        let (out, mut rx) = watch::channel(chexx::Snapshot::disconnected(&self.cfg));
        let child = stop.child_token();
        let _guard = child.clone().drop_guard();
        let mut task = tokio::spawn(chexx::run(self.cfg.clone(), out, child.clone()));
        let result = loop {
            tokio::select! {
                _=stop.cancelled()=>break Ok(()),
                r=&mut task=>break match r{Ok(r)=>r,Err(e)=>Err(e.into())},
                r=rx.changed()=>{
                    if r.is_err(){if stop.is_cancelled(){break Ok(());}break Err(anyhow::anyhow!("Chexx source closed"));}
                    let snap=rx.borrow_and_update().clone();
                    let status=if !snap.connected{QuoteStatus::Disconnected}else if snap.odds.is_none(){QuoteStatus::Blocked}else if !snap.mapping_verified{QuoteStatus::Unverified}else{QuoteStatus::Live};
                    let q=Quote{source:self.id.clone(),group:self.group.clone(),event_id:snap.event_id.to_string(),map_number:snap.map_number,teams:snap.teams,odds:snap.odds,fair:snap.odds.and_then(fair),source_updated_ms:snap.source_updated_ms,observed_ms:snap.observed_ms,status};
                    tokio::select!{_=stop.cancelled()=>break Ok(()),r=updates.send(q)=>if r.is_err(){break Ok(());}}
                }
            }
        };
        child.cancel();
        if !task.is_finished() {
            task.await??;
        }
        result
    }
}
struct WinlineSource {
    id: String,
    group: String,
    cfg: winline::Settings,
}
#[async_trait]
impl BookmakerSource for WinlineSource {
    async fn run(
        self: Box<Self>,
        updates: mpsc::Sender<Quote>,
        stop: CancellationToken,
    ) -> Result<()> {
        winline::run(self.cfg, self.id, self.group, updates, stop).await
    }
}
struct FonbetSource {
    id: String,
    group: String,
    cfg: fonbet::Settings,
}
#[async_trait]
impl BookmakerSource for FonbetSource {
    async fn run(
        self: Box<Self>,
        updates: mpsc::Sender<Quote>,
        stop: CancellationToken,
    ) -> Result<()> {
        fonbet::run(self.cfg, self.id, self.group, updates, stop).await
    }
}
async fn writer(path: Option<PathBuf>, mut frames: mpsc::Receiver<Frame>) -> Result<()> {
    let mut out: Box<dyn tokio::io::AsyncWrite + Unpin + Send> = if let Some(path) = path {
        if let Some(p) = path.parent() {
            tokio::fs::create_dir_all(p).await?;
        }
        Box::new(tokio::io::BufWriter::new(
            tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .await?,
        ))
    } else {
        Box::new(tokio::io::BufWriter::new(tokio::io::stdout()))
    };
    while let Some(f) = frames.recv().await {
        let mut data = serde_json::to_vec(&f)?;
        data.push(b'\n');
        out.write_all(&data).await?;
        out.flush().await?;
    }
    out.flush().await?;
    Ok(())
}
pub async fn collect(
    c: Settings,
    duration: Option<Duration>,
    stop: CancellationToken,
) -> Result<()> {
    c.validate()?;
    let child = stop.child_token();
    let mut jobs = JoinSet::new();
    let (updates, mut rx) = mpsc::channel(256);
    let mut quotes = BTreeMap::new();
    for source in &c.sources {
        let group = source.group.clone().unwrap_or_else(|| match source.kind {
            Kind::Pari => "fonbet-line".into(),
            Kind::Chexx => "chexx".into(),
            Kind::Winline => "winline".into(),
            Kind::Fonbet => "fonbet-line".into(),
        });
        let adapter: Box<dyn BookmakerSource> = match source.kind {
            Kind::Fonbet => Box::new(FonbetSource {
                id: source.id.clone(),
                group: group.clone(),
                cfg: source.fonbet.clone().context("Fonbet settings missing")?,
            }),
            Kind::Winline => Box::new(WinlineSource {
                id: source.id.clone(),
                group: group.clone(),
                cfg: source.winline.clone().context("Winline settings missing")?,
            }),
            Kind::Pari => Box::new(PariSource {
                id: source.id.clone(),
                group: group.clone(),
                cfg: Config::load(source.config.as_ref().context("PARI config missing")?)?,
            }),
            Kind::Chexx => Box::new(CheckSource {
                id: source.id.clone(),
                group: group.clone(),
                cfg: source.chexx.clone().context("Chexx settings missing")?,
            }),
        };
        quotes.insert(
            source.id.clone(),
            Quote {
                source: source.id.clone(),
                group,
                event_id: String::new(),
                map_number: c.map_number,
                teams: c.teams.clone(),
                odds: None,
                fair: None,
                source_updated_ms: None,
                observed_ms: now_ms(),
                status: QuoteStatus::Disconnected,
            },
        );
        jobs.spawn(adapter.run(updates.clone(), child.clone()));
    }
    drop(updates);
    let (frames, frames_rx) = mpsc::channel(64);
    let mut writer = tokio::spawn(writer(c.output.clone(), frames_rx));
    let mut publish = tokio::time::interval(Duration::from_millis(c.publish_ms));
    publish.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep(duration.unwrap_or(Duration::from_secs(365 * 86400)));
    tokio::pin!(deadline);
    let mut changes = 0;
    let result = loop {
        tokio::select! {
            _=child.cancelled()=>break Ok(()),_= &mut deadline=>break Ok(()),
            job=jobs.join_next()=>{if child.is_cancelled(){break Ok(());}break match job{Some(Ok(Err(e)))=>Err(e),Some(Err(e))=>Err(e.into()),_=>Err(anyhow::anyhow!("bookmaker source stopped"))}},
            r=&mut writer=>break match r{Ok(Err(e))=>Err(e),Err(e)=>Err(e.into()),_=>Err(anyhow::anyhow!("output writer stopped"))},
            update=rx.recv()=>if let Some(q)=update {
                let Some(spec)=c.sources.iter().find(|s|s.id==q.source)else{break Err(anyhow::anyhow!("unknown source"));};
                if q.map_number!=c.map_number{break Err(anyhow::anyhow!("source map mismatch"));}
                let q=align(q,&c.teams,spec.team_labels.as_ref());quotes.insert(q.source.clone(),q);changes+=1;
            }else{break Err(anyhow::anyhow!("all sources closed"));},
            _=publish.tick()=>{let f=frame(&c,&quotes,now_ms(),changes);changes=0;if frames.try_send(f).is_err(){break Err(anyhow::anyhow!("output cannot keep up with publish interval"));}}
        }
    };
    child.cancel();
    while let Some(job) = jobs.join_next().await {
        if let Ok(Err(e)) = job {
            tracing::warn!(error=%e,"source shutdown failed");
        }
    }
    // A final invalidation makes file consumers aware that collection has stopped.
    for q in quotes.values_mut() {
        q.status = QuoteStatus::Disconnected;
        q.odds = None;
        q.fair = None;
    }
    let _ = frames.send(frame(&c, &quotes, now_ms(), 0)).await;
    drop(frames);
    if !writer.is_finished() {
        writer.await??;
    }
    result
}
/// Thin single-source convenience for `check watch`, using the same collector.
pub async fn watch_check(
    cfg: chexx::Settings,
    teams: [String; 2],
    output: Option<PathBuf>,
    duration: Option<Duration>,
    stop: CancellationToken,
) -> Result<()> {
    if teams.iter().any(|s| s.is_empty()) {
        bail!("--teams must supply the two names in the Chexx event");
    }
    let c = Settings {
        teams,
        map_number: cfg.map_number,
        min_groups: 1,
        output,
        sources: vec![SourceConfig {
            id: "check".into(),
            kind: Kind::Chexx,
            group: None,
            team_labels: None,
            config: None,
            chexx: Some(cfg),
            winline: None,
            fonbet: None,
        }],
        ..Default::default()
    };
    collect(c, duration, stop).await
}
