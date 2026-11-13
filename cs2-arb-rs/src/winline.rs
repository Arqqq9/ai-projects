//! Public guest feed, using the binary protocol published by Winline's web client.
//! Market identity is explicit: no guesses based on the number of outcomes.
use crate::{
    bookmakers::{Quote, QuoteStatus},
    http::now_ms,
    strategy::fair,
    transport::connect_ws,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, io::Read, time::Duration};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

const MAX_FRAME: usize = 16 * 1024 * 1024;
pub const URL: &str = "wss://wss.winline.ru/data_ng?client=newsite&nb=true";
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub ws_url: String,
    pub event_id: u32,
    pub map_number: u32,
    pub market_id: u16,
    /// Exact parameter string in the feed, e.g. the map number. Empty for some match markets.
    pub parameter: String,
    pub mapping_verified: bool,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            ws_url: URL.into(),
            event_id: 0,
            map_number: 1,
            market_id: 0,
            parameter: String::new(),
            mapping_verified: false,
        }
    }
}
impl Settings {
    pub fn validate(&self) -> Result<()> {
        let u = reqwest::Url::parse(&self.ws_url)?;
        ensure!(
            u.scheme() == "wss"
                || u.scheme() == "ws"
                    && matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "::1")),
            "Winline requires TLS outside local tests"
        );
        ensure!(
            self.event_id > 0 && self.market_id > 0,
            "Winline needs event_id and market_id from discovery"
        );
        Ok(())
    }
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct Event {
    pub teams: [String; 2],
    pub championship: u32,
    pub state: u32,
    pub time: String,
    pub score: String,
}
#[derive(Clone, Debug, Serialize)]
pub struct Line {
    pub event_id: u32,
    pub state: u8,
    pub odds: Vec<f64>,
    pub market_id: u16,
    pub parameter: String,
    pub favorite: u8,
    pub observed_ms: u64,
}
#[derive(Clone, Debug, Serialize)]
pub struct Championship {
    pub sport_id: u32,
    pub name: String,
}
#[derive(Clone, Debug, Serialize)]
pub struct Market {
    pub sports: String,
    pub outcomes: u32,
    pub kind: u32,
    pub labels: Vec<String>,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct State {
    pub initialized: bool,
    pub sports: BTreeMap<u32, String>,
    pub markets: BTreeMap<u32, Market>,
    pub championships: BTreeMap<u32, Championship>,
    pub events: BTreeMap<u32, Event>,
    pub lines: BTreeMap<u32, Line>,
}
struct Reader<'a> {
    b: &'a [u8],
    p: usize,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.p.checked_add(n).context("length overflow")?;
        let b = self.b.get(self.p..end).context("truncated Winline frame")?;
        self.p = end;
        Ok(b)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn short(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into()?))
    }
    fn int(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into()?))
    }
    fn text(&mut self) -> Result<String> {
        let n = self.short()? as usize;
        let b = self.take(n)?;
        Ok(std::str::from_utf8(b.split(|c| *c == 27).next().unwrap_or_default())?.into())
    }
    fn widgets(&mut self) -> Result<()> {
        let n = self.short()? as usize;
        self.take(n)?;
        Ok(())
    }
    fn tail(&mut self, e: &mut Event) -> Result<()> {
        e.time = self.text()?;
        self.take(5)?;
        e.score = self.text()?;
        self.text()?;
        self.text()?;
        self.byte()?;
        Ok(())
    }
}
impl State {
    pub fn apply(&mut self, bytes: &[u8], observed_ms: u64) -> Result<()> {
        self.apply_depth(bytes, observed_ms, 0)
    }
    fn apply_depth(&mut self, bytes: &[u8], now: u64, depth: usize) -> Result<()> {
        ensure!(
            depth < 8 && bytes.len() <= MAX_FRAME,
            "Winline frame size/nesting limit"
        );
        let decoded;
        let bytes = if bytes.starts_with(&[31, 139]) {
            let mut b = Vec::new();
            flate2::read::GzDecoder::new(bytes)
                .take(MAX_FRAME as u64 + 1)
                .read_to_end(&mut b)?;
            ensure!(b.len() <= MAX_FRAME, "inflated frame too large");
            decoded = b;
            decoded.as_slice()
        } else {
            bytes
        };
        let mut r = Reader { b: bytes, p: 0 };
        let step = r.short()?;
        match step {
            20000 => {
                while r.p < bytes.len() {
                    let n = r.int()? as usize;
                    self.apply_depth(r.take(n)?, now, depth + 1)?;
                }
            }
            51 => self.initialized = true,
            16 => {
                let n = r.int()?;
                ensure!(n <= 10000, "too many sports");
                for _ in 0..n {
                    let id = r.int()?;
                    r.int()?;
                    let name = r.text()?;
                    for _ in 0..9 {
                        r.text()?;
                    }
                    self.sports.insert(id, name);
                }
                let n = r.int()?;
                ensure!(n <= 100000, "too many markets");
                for _ in 0..n {
                    let id = r.int()?;
                    let sports = r.text()?;
                    r.int()?;
                    let outcomes = r.int()?;
                    let kind = r.int()?;
                    r.text()?;
                    let mut labels = Vec::new();
                    for _ in 0..30 {
                        labels.push(r.text()?);
                    }
                    self.markets.insert(
                        id,
                        Market {
                            sports,
                            outcomes,
                            kind,
                            labels,
                        },
                    );
                }
                // The remaining menu contains TV channels and UI variables, not quotes.
            }
            4 => {
                r.take(12)?;
                while r.p < bytes.len() {
                    match r.byte()? {
                        2 => {
                            let id = r.int()?;
                            let sport_id = r.int()?;
                            r.take(9)?;
                            let name = r.text()?;
                            r.take(9)?;
                            self.championships
                                .insert(id, Championship { sport_id, name });
                        }
                        op @ (3 | 4) => {
                            let id = r.int()?;
                            let mut e = self.events.get(&id).cloned().unwrap_or_default();
                            if op == 3 {
                                r.take(10)?;
                            }
                            r.widgets()?;
                            r.take(3)?;
                            e.state = r.int()?;
                            if e.state > 3 {
                                self.events.remove(&id);
                                self.lines.retain(|_, l| l.event_id != id);
                                continue;
                            }
                            if op == 3 {
                                e.championship = r.int()?;
                                e.teams = [r.text()?, r.text()?];
                                r.int()?;
                            }
                            r.tail(&mut e)?;
                            self.events.insert(id, e);
                        }
                        5 => {
                            let id = r.int()?;
                            let state = r.byte()?;
                            if state == 5 {
                                self.lines.remove(&id);
                                continue;
                            }
                            let event_id = r.int()?;
                            let n = r.byte()?;
                            ensure!(n <= 31, "invalid outcome count");
                            let mut odds = Vec::new();
                            for _ in 0..n {
                                odds.push(r.short()? as f64 / 100.);
                            }
                            let market_id = r.short()?;
                            let parameter = r.text()?;
                            let favorite = r.byte()?;
                            self.lines.insert(
                                id,
                                Line {
                                    event_id,
                                    state,
                                    odds,
                                    market_id,
                                    parameter,
                                    favorite,
                                    observed_ms: now,
                                },
                            );
                        }
                        6 => {
                            r.take(5)?;
                        }
                        op => bail!("unknown Winline live opcode {op}"),
                    }
                }
            }
            // Prematch, outright and account/UI messages are intentionally not interpreted.
            _ => {}
        }
        ensure!(
            self.events.len() <= 100000 && self.lines.len() <= 500000,
            "Winline state size limit"
        );
        Ok(())
    }
    pub fn quote(&self, c: &Settings, id: &str, group: &str) -> Quote {
        let event = self.events.get(&c.event_id);
        let mut candidates = self.lines.values().filter(|l| {
            l.event_id == c.event_id && l.market_id == c.market_id && l.parameter == c.parameter
        });
        let line = candidates.next();
        let ambiguous = candidates.next().is_some();
        let odds = if self.initialized && event.is_some_and(|e| e.state == 1) && !ambiguous {
            line.filter(|l| l.state == 1 && l.odds.len() == 2)
                .and_then(|l| {
                    let o = [l.odds[0], l.odds[1]];
                    fair(o).map(|_| o)
                })
        } else {
            None
        };
        Quote {
            source: id.into(),
            group: group.into(),
            event_id: c.event_id.to_string(),
            map_number: c.map_number,
            teams: event.map(|e| e.teams.clone()).unwrap_or_default(),
            odds,
            fair: odds.and_then(fair),
            source_updated_ms: None,
            observed_ms: line.map(|l| l.observed_ms).unwrap_or_else(now_ms),
            status: if !self.initialized {
                QuoteStatus::Disconnected
            } else if odds.is_none() {
                QuoteStatus::Blocked
            } else if !c.mapping_verified {
                QuoteStatus::Unverified
            } else {
                QuoteStatus::Live
            },
        }
    }
}
async fn session(
    c: &Settings,
    id: &str,
    group: &str,
    updates: &mpsc::Sender<Quote>,
    stop: &CancellationToken,
) -> Result<()> {
    let mut ws = tokio::time::timeout(Duration::from_secs(15), connect_ws(&c.ws_url)).await??;
    for cmd in ["lang", "ru", "data", "WINLINE", "getdate"] {
        ws.send(Message::Text(cmd.into())).await?;
    }
    let mut state = State::default();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
    let idle = tokio::time::sleep(Duration::from_secs(40));
    tokio::pin!(idle);
    loop {
        tokio::select! {
            _=stop.cancelled()=>return Ok(()),
            _=&mut idle=>bail!("Winline feed idle for 40s"),
            _=heartbeat.tick()=>ws.send(Message::Text("getdate".into())).await?,
            msg=ws.next()=>{
                let msg=msg.context("Winline feed ended")??;idle.as_mut().reset(tokio::time::Instant::now()+Duration::from_secs(40));
                match msg {
                    Message::Binary(b)=>{state.apply(&b,now_ms())?;let q=state.quote(c,id,group);tokio::select!{_=stop.cancelled()=>return Ok(()),r=updates.send(q)=>if r.is_err(){return Ok(())}}},
                    Message::Ping(b)=>ws.send(Message::Pong(b)).await?,
                    Message::Close(code)=>bail!("Winline closed guest feed: {code:?}"),
                    _=>{},
                }
            }
        }
    }
}
pub async fn run(
    c: Settings,
    id: String,
    group: String,
    updates: mpsc::Sender<Quote>,
    stop: CancellationToken,
) -> Result<()> {
    c.validate()?;
    let mut retry = 1;
    loop {
        let result = tokio::select! {_=stop.cancelled()=>return Ok(()),r=session(&c,&id,&group,&updates,&stop)=>r};
        if stop.is_cancelled() || updates.is_closed() {
            return Ok(());
        }
        if let Err(e) = result {
            tracing::warn!(source=%id,error=%e,"Winline disconnected");
        }
        let q = State::default().quote(&c, &id, &group);
        tokio::select! {_=stop.cancelled()=>return Ok(()),r=updates.send(q)=>if r.is_err(){return Ok(())}}
        tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_secs(retry))=>{}}
        retry = (retry * 2).min(30);
    }
}
/// A bounded guest snapshot for inspecting team names, sport names and market labels.
pub async fn discover(duration: Duration, stop: CancellationToken) -> Result<State> {
    let mut ws = tokio::select! {_=stop.cancelled()=>return Ok(State::default()),r=tokio::time::timeout(Duration::from_secs(15),connect_ws(URL))=>r??};
    for cmd in ["lang", "ru", "data", "WINLINE", "getdate"] {
        ws.send(Message::Text(cmd.into())).await?;
    }
    let mut s = State::default();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(5));
    let until = tokio::time::sleep(duration);
    tokio::pin!(until);
    loop {
        tokio::select! {
            _=stop.cancelled()=>break,
            _=&mut until=>{ensure!(s.initialized,"Winline initial snapshot incomplete");break;},
            _=heartbeat.tick()=>ws.send(Message::Text("getdate".into())).await?,
            msg=ws.next()=>match msg.context("Winline ended before snapshot")??{
                Message::Binary(b)=>s.apply(&b,now_ms())?,
                Message::Ping(b)=>ws.send(Message::Pong(b)).await?,
                Message::Close(code)=>bail!("Winline closed discovery: {code:?}"),_=>{},
            }
        }
    }
    Ok(s)
}
