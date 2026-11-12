//! Chexx ("чек"): guest HTTP snapshot + Engine.IO 4 / Socket.IO 4 stream.
//! No account, private key, login endpoint or betting endpoint is used here.
pub mod binary;
use crate::http::{client, now_ms};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::VecDeque, time::Duration};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Outcome {
    pub id: u64,
    pub odds: f64,
    #[serde(default = "one")]
    pub state: i8,
    #[serde(default = "yes")]
    pub active: bool,
}
fn one() -> i8 {
    1
}
fn yes() -> bool {
    true
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Market {
    pub id: u64,
    #[serde(default)]
    pub specifiers: String,
    #[serde(default = "one")]
    pub status: i8,
    #[serde(default = "one")]
    pub state: i8,
    #[serde(default)]
    pub timestamp: u64,
    #[serde(default)]
    pub outcomes: Vec<Outcome>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Event {
    pub id: u64,
    pub teams: [String; 2],
    pub state: i8,
    pub status: i8,
    pub timestamp: u64,
    pub markets: Vec<Market>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub base_url: String,
    pub platform: String,
    pub ws_url: String,
    pub event_id: u64,
    pub map_number: u32,
    pub market_id: Option<u64>,
    pub outcome_ids: [u64; 2],
    pub mapping_verified: bool,
    pub mode: Mode,
    pub timeout_ms: u64,
    pub resync_ms: u64,
    pub poll_ms: u64,
}
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Ws,
    Http,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            base_url: "https://chexx.bet".into(),
            platform: "desktop".into(),
            ws_url: "wss://chexx.bet/ws/?EIO=4&transport=websocket&app=site".into(),
            event_id: 0,
            map_number: 1,
            market_id: None,
            outcome_ids: [4, 5],
            mapping_verified: false,
            mode: Mode::Ws,
            timeout_ms: 10000,
            resync_ms: 30000,
            poll_ms: 1000,
        }
    }
}
impl Settings {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.event_id > 0, "chexx.event_id is required");
        ensure!(
            matches!(self.platform.as_str(), "desktop" | "mobile"),
            "unsupported snapshot platform"
        );
        ensure!(
            self.market_id.is_some() || self.map_number <= 3,
            "map >3 requires an explicit market_id"
        );
        ensure!(
            self.outcome_ids[0] != self.outcome_ids[1],
            "duplicate outcome IDs"
        );
        ensure!(
            self.timeout_ms > 0
                && self.timeout_ms <= 60000
                && self.resync_ms >= 1000
                && self.resync_ms <= 3600000
                && self.poll_ms >= 1000
                && self.poll_ms <= 3600000,
            "invalid intervals (HTTP polling supported from 1000 ms)"
        );
        Ok(())
    }
    pub fn selected_market(&self) -> u64 {
        self.market_id.unwrap_or(match self.map_number {
            0 => 186,
            1 => 310858,
            2 => 310859,
            _ => 310860,
        })
    }
    pub fn snapshot_url(&self) -> String {
        format!("{}/cormache/sb-actual", self.base_url.trim_end_matches('/'))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub event_id: u64,
    pub map_number: u32,
    pub teams: [String; 2],
    pub odds: Option<[f64; 2]>,
    pub source_updated_ms: Option<u64>,
    pub observed_ms: u64,
    pub connected: bool,
    pub live: bool,
    pub mapping_verified: bool,
}
impl Snapshot {
    pub fn disconnected(c: &Settings) -> Self {
        Self {
            event_id: c.event_id,
            map_number: c.map_number,
            teams: Default::default(),
            odds: None,
            source_updated_ms: None,
            observed_ms: now_ms(),
            connected: false,
            live: false,
            mapping_verified: c.mapping_verified,
        }
    }
}
#[derive(Clone, Debug)]
pub struct State {
    pub event: Option<Event>,
    cfg: Settings,
    pub last_observed_ms: u64,
}
impl State {
    pub fn new(cfg: Settings) -> Self {
        Self {
            event: None,
            cfg,
            last_observed_ms: 0,
        }
    }
    pub fn replace(&mut self, events: Vec<Event>) {
        self.event = events.into_iter().find(|e| e.id == self.cfg.event_id);
        self.last_observed_ms = now_ms();
    }
    pub fn snapshot(&self) -> Snapshot {
        let mut s = Snapshot::disconnected(&self.cfg);
        s.connected = true;
        s.observed_ms = self.last_observed_ms;
        let Some(e) = &self.event else { return s };
        s.teams = e.teams.clone();
        s.live = e.state == 1 && e.status == 1;
        let Some(m) = e.markets.iter().find(|m| {
            m.id == self.cfg.selected_market()
                && spec_map(&m.specifiers) == Some(self.cfg.map_number)
        }) else {
            return s;
        };
        s.source_updated_ms = (m.timestamp > 0).then_some(m.timestamp);
        if !s.live || m.status != 1 || m.state != 1 || m.outcomes.len() != 2 {
            return s;
        }
        let prices = self.cfg.outcome_ids.map(|id| {
            m.outcomes
                .iter()
                .find(|o| o.id == id)
                .filter(|o| o.active && o.state == 1 && o.odds.is_finite() && o.odds > 1.)
                .map(|o| o.odds)
        });
        if let [Some(a), Some(b)] = prices {
            s.odds = Some([a, b]);
        }
        s
    }
    /// Deltas replace the complete named market, leaving unrelated markets alone.
    /// Older per-market timestamps cannot overwrite newer prices/suspensions.
    pub fn apply(&mut self, event: &str, p: &Value) -> Result<bool> {
        if p["id"].as_u64() != Some(self.cfg.event_id) {
            return Ok(false);
        }
        let Some(e) = self.event.as_mut() else {
            return Ok(false);
        };
        let ts = timestamp(&p["timestamp"])?;
        if ts == 0 {
            bail!("missing event timestamp");
        }
        if ts >= e.timestamp {
            if let Some(v) = p.get("state") {
                e.state = v.as_i64().context("invalid state")?.try_into()?;
            }
            if let Some(v) = p.get("status") {
                e.status = v.as_i64().context("invalid status")?.try_into()?;
            }
            e.timestamp = ts;
        }
        if event == "sb_fixture_change" && p.get("competitors").is_some() {
            let names = p["competitors"].as_array().context("invalid competitors")?;
            if names.len() == 2 {
                let a = names[0]["name"]
                    .as_str()
                    .context("invalid competitor name")?;
                let b = names[1]["name"]
                    .as_str()
                    .context("invalid competitor name")?;
                ensure!(
                    [a, b] == [e.teams[0].as_str(), e.teams[1].as_str()],
                    "fixture teams changed; full resync required"
                );
            }
        }
        let markets = p.get("markets").and_then(Value::as_array);
        if let Some(markets) = markets {
            for raw in markets {
                if event == "sb_bet_stop" && raw.get("specifiers").is_none() {
                    let id = raw["id"].as_u64().context("stop market ID missing")?;
                    let status = raw["status"]
                        .as_i64()
                        .or_else(|| p["market_status"].as_i64())
                        .unwrap_or(0);
                    for m in e.markets.iter_mut().filter(|m| m.id == id) {
                        if ts >= m.timestamp {
                            m.status = status.try_into()?;
                            m.timestamp = ts;
                        }
                    }
                    continue;
                }
                let mut m: Market = serde_json::from_value(raw.clone())?;
                if event == "sb_bet_stop" {
                    m.status = raw["status"]
                        .as_i64()
                        .or_else(|| p["market_status"].as_i64())
                        .unwrap_or(0)
                        .try_into()?;
                }
                if m.timestamp == 0 {
                    m.timestamp = ts;
                }
                if let Some(old) = e
                    .markets
                    .iter_mut()
                    .find(|v| v.id == m.id && v.specifiers == m.specifiers)
                {
                    if m.timestamp >= old.timestamp {
                        *old = m;
                    }
                } else {
                    e.markets.push(m);
                }
            }
        }
        if event == "sb_bet_stop" && markets.is_none_or(Vec::is_empty) {
            let status = p["market_status"].as_i64().unwrap_or(0);
            for m in &mut e.markets {
                if ts >= m.timestamp {
                    m.status = status.try_into()?;
                    m.timestamp = ts;
                }
            }
        }
        self.last_observed_ms = now_ms();
        Ok(true)
    }
}
fn timestamp(v: &Value) -> Result<u64> {
    if v.is_null() {
        return Ok(0);
    };
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .context("invalid timestamp")
}
fn spec_map(s: &str) -> Option<u32> {
    if s.is_empty() {
        return Some(0);
    };
    let mut parts = s.split('|');
    let first = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    first.strip_prefix("mapnr=")?.parse().ok()
}
pub enum Packet {
    Open { heartbeat_ms: u64 },
    Connected,
    Ping,
    Event(String, Value),
    Other,
}
pub fn packet(text: &str) -> Result<Packet> {
    if let Some(s) = text.strip_prefix('0') {
        let v: Value = serde_json::from_str(s)?;
        let interval = v["pingInterval"]
            .as_u64()
            .context("missing ping interval")?;
        let timeout = v["pingTimeout"].as_u64().context("missing ping timeout")?;
        let heartbeat_ms = interval
            .checked_add(timeout)
            .context("heartbeat overflow")?;
        ensure!(
            (1000..=120000).contains(&heartbeat_ms),
            "unsupported heartbeat interval"
        );
        return Ok(Packet::Open { heartbeat_ms });
    }
    if text.starts_with("40") {
        return Ok(Packet::Connected);
    }
    if text == "2" {
        return Ok(Packet::Ping);
    }
    if text.starts_with("41") || text.starts_with("44") {
        bail!("Socket.IO connection rejected or closed");
    }
    if let Some(s) = text.strip_prefix("42") {
        let v: Value = serde_json::from_str(s)?;
        let arr = v.as_array().context("invalid Socket.IO event")?;
        let name = arr
            .first()
            .and_then(Value::as_str)
            .context("event name missing")?;
        if !matches!(name, "sb_odds_change" | "sb_fixture_change" | "sb_bet_stop") {
            return Ok(Packet::Other);
        }
        let payload = arr.get(1).context("event payload missing")?;
        let payload = if let Some(s) = payload.as_str() {
            serde_json::from_str(s)?
        } else {
            payload.clone()
        };
        return Ok(Packet::Event(name.into(), payload));
    }
    Ok(Packet::Other)
}
#[derive(Debug)]
pub struct RateLimited {
    pub retry_ms: u64,
}
impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Chexx HTTP 429; retry after {} ms", self.retry_ms)
    }
}
impl std::error::Error for RateLimited {}
pub async fn fetch(
    http: &reqwest::Client,
    c: &Settings,
    event_id: Option<u64>,
) -> Result<Vec<Event>> {
    let mut response = http
        .get(c.snapshot_url())
        .query(&[
            ("version", "3"),
            ("platform", c.platform.as_str()),
            ("language", "en"),
        ])
        .send()
        .await?;
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        let retry_ms = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .and_then(|s| s.checked_mul(1000))
            .unwrap_or(30000)
            .max(1000);
        return Err(RateLimited { retry_ms }.into());
    }
    ensure!(
        response.status().is_success(),
        "Chexx snapshot HTTP {}",
        response.status().as_u16()
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            bytes.len() + chunk.len() <= 32 * 1024 * 1024,
            "Chexx snapshot too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    binary::decode(&bytes, event_id)
}
async fn ws_once(
    c: &Settings,
    http: &reqwest::Client,
    out: &watch::Sender<Snapshot>,
    stop: &CancellationToken,
) -> Result<()> {
    let mut ws = tokio::time::timeout(
        Duration::from_millis(c.timeout_ms),
        crate::transport::connect_ws(&c.ws_url),
    )
    .await??;
    let mut state = State::new(c.clone());
    let mut ready = false;
    let mut engine_ready = false;
    let mut heartbeat_ms = c.timeout_ms;
    let mut last_packet = tokio::time::Instant::now();
    let mut resync = tokio::time::interval(Duration::from_millis(c.resync_ms));
    resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    resync.tick().await;
    let mut loading = false;
    let mut snapshot: std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<Event>>> + Send + '_>,
    > = Box::pin(std::future::pending());
    let mut queue: VecDeque<(String, Value)> = VecDeque::new();
    loop {
        tokio::select! {
            _=stop.cancelled()=>return Ok(()),
            _=resync.tick(),if ready && !loading=>{snapshot=Box::pin(fetch(http,c,Some(c.event_id)));loading=true;},
            result=&mut snapshot,if loading=>{
                state.replace(result?);while let Some((name,payload))=queue.pop_front(){state.apply(&name,&payload)?;}
                out.send_replace(state.snapshot());loading=false;
            },
            _=tokio::time::sleep_until(last_packet+Duration::from_millis(heartbeat_ms+1000))=>bail!("Chexx heartbeat expired"),
            message=ws.next()=>{
                ensure!(last_packet.elapsed()<Duration::from_millis(heartbeat_ms+1000),"Chexx heartbeat expired");
                let message=message.context("Chexx WS ended")??;last_packet=tokio::time::Instant::now();
                match message {
                    Message::Text(text)=>match packet(&text)? {
                        Packet::Open{heartbeat_ms:ms}=>{ensure!(!engine_ready,"duplicate engine handshake");engine_ready=true;heartbeat_ms=ms;ws.send(Message::Text("40".into())).await?;},
                        Packet::Connected=>{ensure!(engine_ready,"namespace before engine handshake");ready=true;if !loading{snapshot=Box::pin(fetch(http,c,Some(c.event_id)));loading=true;}},
                        Packet::Ping=>ws.send(Message::Text("3".into())).await?,
                        Packet::Event(name,payload)=>{
                            ensure!(ready,"event before namespace handshake");
                            if payload["id"].as_u64()==Some(c.event_id){
                                if loading{ensure!(queue.len()<4096,"snapshot delta buffer full");queue.push_back((name,payload));}
                                else if state.apply(&name,&payload)?{out.send_replace(state.snapshot());}
                            }
                        },Packet::Other=>{}
                    },
                    Message::Close(_)=>bail!("Chexx WS closed"),
                    Message::Ping(payload)=>ws.send(Message::Pong(payload)).await?,_=>{}
                }
            }
        }
    }
}
pub async fn run(c: Settings, out: watch::Sender<Snapshot>, stop: CancellationToken) -> Result<()> {
    c.validate()?;
    let http = client(c.timeout_ms, None)?;
    let mut backoff = 500;
    loop {
        out.send_replace(Snapshot::disconnected(&c));
        let once = async {
            if c.mode == Mode::Ws {
                return ws_once(&c, &http, &out, &stop).await;
            }
            let mut state = State::new(c.clone());
            loop {
                let start = tokio::time::Instant::now();
                state.replace(fetch(&http, &c, Some(c.event_id)).await?);
                out.send_replace(state.snapshot());
                tokio::time::sleep_until(start + Duration::from_millis(c.poll_ms)).await;
            }
        };
        let started = tokio::time::Instant::now();
        let result = tokio::select! {_=stop.cancelled()=>{out.send_replace(Snapshot::disconnected(&c));return Ok(())},r=once=>r};
        out.send_replace(Snapshot::disconnected(&c));
        if started.elapsed() > Duration::from_millis(c.resync_ms) {
            backoff = 500;
        }
        let mut delay = backoff;
        if let Err(e) = result {
            if let Some(limited) = e.downcast_ref::<RateLimited>() {
                if limited.retry_ms > 3600000 {
                    return Err(e.context("Retry-After exceeds one hour; source stopped"));
                }
                delay = delay.max(limited.retry_ms);
            }
            tracing::warn!(error=%e,backoff_ms=delay,"check disconnected; quotes cleared");
        }
        tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_millis(delay))=>{}}
        backoff = (backoff * 2).min(30000);
    }
}
