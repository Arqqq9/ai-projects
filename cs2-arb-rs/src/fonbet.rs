//! Read-only full snapshots from a configured Fonbet line region.
use crate::{
    bookmakers::{Quote, QuoteStatus},
    http::{client, json, now_ms},
    pari::PariState,
    strategy::fair,
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::Value;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub hosts: Vec<String>,
    pub scope_market: u32,
    pub event_id: u64,
    pub map_number: u32,
    pub poll_ms: u64,
    pub timeout_ms: u64,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            hosts: vec![
                "https://line01.fm41d5-resources.com".into(),
                "https://line11.fm41d5-resources.com".into(),
                "https://line91.fm41d5-resources.com".into(),
            ],
            scope_market: 3100,
            event_id: 0,
            map_number: 1,
            poll_ms: 1000,
            timeout_ms: 5000,
        }
    }
}
impl Settings {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.event_id > 0 && self.scope_market > 0 && !self.hosts.is_empty(),
            "Fonbet needs event_id, scope_market and hosts"
        );
        ensure!(
            (1000..=60000).contains(&self.poll_ms) && (100..=30000).contains(&self.timeout_ms),
            "invalid Fonbet polling/timeout"
        );
        for h in &self.hosts {
            let u = reqwest::Url::parse(h)?;
            ensure!(
                u.scheme() == "https"
                    || u.scheme() == "http"
                        && matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "::1")),
                "Fonbet requires TLS outside local tests"
            );
        }
        Ok(())
    }
}
pub fn parse(v: &Value, c: &Settings, id: &str, group: &str, observed_ms: u64) -> Result<Quote> {
    // Each response is a complete event snapshot; missing maps/factors cannot reuse old prices.
    ensure!(
        v["packetVersion"].as_u64().is_some() && v["fromVersion"].as_u64().is_none_or(|v| v == 0),
        "expected a full Fonbet snapshot"
    );
    let events = v["events"].as_array().context("Fonbet events missing")?;
    let root = events.iter().find(|e| e["id"].as_u64() == Some(c.event_id));
    let map = events.iter().find(|e| {
        if c.map_number == 0 {
            e["id"].as_u64() == Some(c.event_id)
        } else {
            e["parentId"].as_u64() == Some(c.event_id)
                && e["kind"].as_u64() == Some(102000 + c.map_number as u64)
        }
    });
    let map_id = map.and_then(|e| e["id"].as_u64());
    let blocked = v["eventBlocks"].as_array().is_some_and(|blocks| {
        blocks.iter().any(|b| {
            let target = b["eventId"].as_u64();
            (target == Some(c.event_id) || target == map_id)
                && b["state"].as_str() != Some("unblocked")
        })
    });
    let live =
        root.is_some_and(|e| e["place"] == "live") && map.is_some_and(|e| e["place"] == "live");
    let mut q = Quote {
        source: id.into(),
        group: group.into(),
        event_id: c.event_id.to_string(),
        map_number: c.map_number,
        teams: root
            .map(|e| {
                [
                    e["team1"].as_str().unwrap_or_default().into(),
                    e["team2"].as_str().unwrap_or_default().into(),
                ]
            })
            .unwrap_or_default(),
        odds: None,
        fair: None,
        source_updated_ms: None,
        observed_ms,
        status: QuoteStatus::Blocked,
    };
    if !blocked && live {
        let snap = PariState::default().apply(v, c.event_id, c.map_number, true)?;
        q.odds = snap.odds.filter(|o| fair(*o).is_some());
        q.fair = q.odds.and_then(fair);
        if q.odds.is_some() {
            q.status = QuoteStatus::Live;
        }
    }
    Ok(q)
}
pub async fn run(
    c: Settings,
    id: String,
    group: String,
    updates: mpsc::Sender<Quote>,
    stop: CancellationToken,
) -> Result<()> {
    c.validate()?;
    let http = client(c.timeout_ms, None)?;
    let mut host = 0;
    let mut errors = 0_u32;
    loop {
        let next = tokio::time::Instant::now() + Duration::from_millis(c.poll_ms);
        let mut retry_after = Duration::ZERO;
        let request = async {
            let response = http
                .get(format!(
                    "{}/events/event",
                    c.hosts[host].trim_end_matches('/')
                ))
                .query(&[
                    ("lang", "en".into()),
                    ("scopeMarket", c.scope_market.to_string()),
                    ("eventId", c.event_id.to_string()),
                    ("version", "0".into()),
                ])
                .send()
                .await?;
            if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                retry_after = Duration::from_secs(
                    response
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(3600)
                        .min(86400 * 365),
                );
            }
            parse(&json(response).await?, &c, &id, &group, now_ms())
        };
        let result = tokio::select! {_=stop.cancelled()=>return Ok(()),r=request=>r};
        let q = match result {
            Ok(q) => {
                errors = 0;
                q
            }
            Err(e) => {
                errors = errors.saturating_add(1);
                host = (host + 1) % c.hosts.len();
                tracing::warn!(source=%id,error=%e,"Fonbet poll failed; quotes invalidated");
                Quote {
                    source: id.clone(),
                    group: group.clone(),
                    event_id: c.event_id.to_string(),
                    map_number: c.map_number,
                    teams: Default::default(),
                    odds: None,
                    fair: None,
                    source_updated_ms: None,
                    observed_ms: now_ms(),
                    status: QuoteStatus::Disconnected,
                }
            }
        };
        tokio::select! {_=stop.cancelled()=>return Ok(()),r=updates.send(q)=>if r.is_err(){return Ok(())}}
        if errors > 0 {
            tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_secs(2_u64.pow(errors.min(5))).max(retry_after))=>{}}
        }
        tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep_until(next)=>{}}
    }
}
