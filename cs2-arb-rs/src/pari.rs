use crate::{
    config::Config,
    http::{client, json, number},
};
use anyhow::{Result, ensure};
use reqwest::Client;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, watch};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct PariSnapshot {
    pub teams: [String; 2],
    pub odds: Option<[f64; 2]>,
    pub version: u64,
    pub received: Instant,
}
impl Default for PariSnapshot {
    fn default() -> Self {
        Self {
            teams: Default::default(),
            odds: None,
            version: 0,
            received: Instant::now(),
        }
    }
}

struct ProxySlot {
    client: Client,
    next: tokio::time::Instant,
}
pub struct ProxyPool {
    slots: Mutex<Vec<ProxySlot>>,
    interval: Duration,
}
impl ProxyPool {
    pub fn load(cfg: &Config) -> Result<Arc<Self>> {
        let mut clients = Vec::new();
        if !cfg.pari.proxy_file.is_empty() {
            // An explicitly configured missing proxy file is an error; never silently bypass it.
            let text = std::fs::read_to_string(&cfg.pari.proxy_file)?;
            let mut seen = std::collections::HashSet::new();
            for line in text
                .lines()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.starts_with('#'))
            {
                let url = normalize_proxy(line)?;
                if seen.insert(url.clone()) {
                    clients.push(client(cfg.pari.timeout_ms, Some(&url))?);
                }
            }
            ensure!(!clients.is_empty(), "configured proxy file is empty");
        } else {
            clients.push(client(cfg.pari.timeout_ms, None)?);
        }
        Ok(Arc::new(Self {
            slots: Mutex::new(
                clients
                    .into_iter()
                    .map(|client| ProxySlot {
                        client,
                        next: tokio::time::Instant::now(),
                    })
                    .collect(),
            ),
            interval: if cfg.pari.proxy_file.is_empty() {
                Duration::ZERO
            } else {
                Duration::from_secs_f64(cfg.pari.proxy_min_interval_sec)
            },
        }))
    }
    pub async fn acquire(&self) -> Client {
        loop {
            let delay = {
                let mut slots = self.slots.lock().await;
                let slot = slots
                    .iter_mut()
                    .min_by_key(|s| s.next)
                    .expect("nonempty pool");
                let now = tokio::time::Instant::now();
                if slot.next <= now {
                    slot.next = now + self.interval;
                    return slot.client.clone();
                }
                slot.next - now
            };
            // Release mutex before waiting so another match can inspect availability.
            tokio::time::sleep(delay).await;
        }
    }
}
pub fn normalize_proxy(s: &str) -> Result<String> {
    let url = if s.contains("://") {
        s.into()
    } else {
        let p: Vec<_> = s.split(':').collect();
        match p.as_slice() {
            [host, port] => format!("http://{host}:{port}"),
            [host, port, user, pass] => {
                let mut u = reqwest::Url::parse(&format!("http://{host}:{port}"))?;
                u.set_username(user)
                    .map_err(|_| anyhow::anyhow!("invalid proxy username"))?;
                u.set_password(Some(pass))
                    .map_err(|_| anyhow::anyhow!("invalid proxy password"))?;
                u.into()
            }
            _ => anyhow::bail!("proxy requires scheme or host:port[:user:password]"),
        }
    };
    let parsed = reqwest::Url::parse(&url)?;
    ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "only HTTP(S) PARI proxies are supported"
    );
    Ok(url)
}
#[derive(Default)]
pub struct PariState {
    pub teams: [String; 2],
    map_id: u64,
    place: String,
    version: u64,
    factors: HashMap<u64, f64>,
    known: bool,
}
impl PariState {
    pub fn apply(
        &mut self,
        v: &Value,
        event_id: u64,
        map_number: u32,
        full: bool,
    ) -> Result<PariSnapshot> {
        let events = v["events"].as_array();
        if let Some(events) = events {
            if let Some(root) = events.iter().find(|e| e["id"].as_u64() == Some(event_id)) {
                for (i, key) in ["team1", "team2"].into_iter().enumerate() {
                    if let Some(name) = root[key].as_str().filter(|s| !s.is_empty()) {
                        self.teams[i] = name.into();
                    }
                }
            }
            let ev = events.iter().find(|e| {
                if !full && self.map_id > 0 && e["id"].as_u64() == Some(self.map_id) {
                    true
                } else if map_number == 0 {
                    e["id"].as_u64() == Some(event_id)
                } else {
                    e["parentId"].as_u64() == Some(event_id)
                        && e["kind"].as_u64() == Some(102000 + map_number as u64)
                }
            });
            if let Some(ev) = ev {
                let new_id = ev["id"].as_u64().unwrap_or(0);
                if new_id != self.map_id {
                    self.factors.clear();
                    self.known = false;
                }
                self.map_id = new_id;
                if let Some(place) = ev["place"].as_str() {
                    self.place = place.into();
                }
            } else if full {
                self.map_id = 0;
                self.known = false;
                self.factors.clear();
            }
        } else if full {
            self.map_id = 0;
            self.known = false;
            self.factors.clear();
        }
        ensure!(self.map_id > 0, "PARI event/map not available");
        let mut found = false;
        if let Some(blocks) = v["customFactors"].as_array() {
            for b in blocks
                .iter()
                .filter(|b| b["e"].as_u64() == Some(self.map_id))
            {
                found = true;
                self.factors.clear();
                self.known = true;
                if let Some(factors) = b["factors"].as_array() {
                    for f in factors {
                        if let (Some(id), Some(value)) = (f["f"].as_u64(), number(&f["v"]))
                            && value > 1.
                        {
                            self.factors.insert(id, value);
                        }
                    }
                }
            }
        }
        if full && !found {
            self.known = false;
            self.factors.clear();
        }
        self.version = v["packetVersion"].as_u64().unwrap_or(self.version);
        let odds = if self.known && matches!(self.place.as_str(), "live" | "line") {
            self.factors
                .get(&921)
                .zip(self.factors.get(&923))
                .map(|(a, b)| [*a, *b])
        } else {
            None
        };
        Ok(PariSnapshot {
            teams: self.teams.clone(),
            odds,
            version: self.version,
            received: Instant::now(),
        })
    }
}
pub async fn run(
    cfg: Config,
    pool: Arc<ProxyPool>,
    out: watch::Sender<PariSnapshot>,
    stop: CancellationToken,
) -> Result<()> {
    let mut state = PariState::default();
    let mut last_full = Instant::now() - Duration::from_secs(cfg.pari.full_refresh_sec);
    let mut host = 0;
    let mut errors = 0u32;
    loop {
        let full = state.map_id == 0
            || last_full.elapsed() >= Duration::from_secs(cfg.pari.full_refresh_sec);
        let request = async {
            let http = pool.acquire().await;
            let resp = http
                .get(format!(
                    "{}/events/event",
                    cfg.pari.hosts[host].trim_end_matches('/')
                ))
                .query(&[
                    ("lang", "ru".to_owned()),
                    (
                        "version",
                        if full {
                            "0".into()
                        } else {
                            state.version.to_string()
                        },
                    ),
                    ("eventId", cfg.pari.event_id.to_string()),
                    ("scopeMarket", "2300".into()),
                ])
                .send()
                .await?;
            state.apply(
                &json(resp).await?,
                cfg.pari.event_id,
                cfg.pari.map_number,
                full,
            )
        };
        let res = tokio::select! {_ = stop.cancelled()=>return Ok(()),res=request=>res};
        match res {
            Ok(snapshot) => {
                errors = 0;
                if full {
                    last_full = Instant::now();
                }
                out.send_replace(snapshot);
            }
            Err(_) => {
                errors = errors.saturating_add(1);
                host = (host + 1) % cfg.pari.hosts.len();
                state = PariState::default();
                out.send_replace(PariSnapshot::default());
                tracing::warn!(match_id=%cfg.match_info.id,errors,"PARI poll failed; quotes invalidated");
            }
        }
        let jitter = rand::random::<f64>() * cfg.watch.poll_jitter_sec;
        let delay =
            Duration::from_secs_f64(cfg.watch.poll_interval_sec + jitter).max(if errors > 0 {
                Duration::from_millis(250 * 2u64.pow(errors.min(5)))
            } else {
                Duration::ZERO
            });
        tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(delay)=>{}}
    }
}
