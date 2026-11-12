use crate::http::number;
use anyhow::{Result, bail, ensure};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Default)]
pub struct Book {
    bids: BTreeMap<u32, f64>,
    asks: BTreeMap<u32, f64>,
    pub updated: Option<Instant>,
    pub initialized: bool,
    pub last_ts: u64,
}
fn px(v: &Value) -> Result<u32> {
    let n = number(v).ok_or_else(|| anyhow::anyhow!("invalid price"))?;
    ensure!((0.0..=1.0).contains(&n), "price out of range");
    Ok((n * 1_000_000.).round() as u32)
}
impl Book {
    pub fn snapshot(&mut self, v: &Value) -> Result<()> {
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        for (name, levels) in [("bids", &mut bids), ("asks", &mut asks)] {
            for row in v[name]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("missing levels"))?
            {
                let p = px(&row["price"])?;
                let size = number(&row["size"]).ok_or_else(|| anyhow::anyhow!("invalid size"))?;
                ensure!(size >= 0., "negative size");
                if size > 0. {
                    levels.insert(p, size);
                }
            }
        }
        self.bids = bids;
        self.asks = asks;
        self.initialized = true;
        self.touch(v);
        Ok(())
    }
    fn touch(&mut self, v: &Value) {
        self.updated = Some(Instant::now());
        self.last_ts = number(&v["timestamp"]).unwrap_or(self.last_ts as f64) as u64;
    }
    pub fn delta(&mut self, v: &Value, ts: u64) -> Result<()> {
        ensure!(self.initialized, "delta before snapshot");
        ensure!(ts == 0 || ts >= self.last_ts, "out of order book delta");
        let p = px(&v["price"])?;
        let size = number(&v["size"]).ok_or_else(|| anyhow::anyhow!("invalid size"))?;
        ensure!(size >= 0., "negative size");
        let levels = match v["side"].as_str() {
            Some("BUY") => &mut self.bids,
            Some("SELL") => &mut self.asks,
            _ => bail!("invalid book side"),
        };
        if size == 0. {
            levels.remove(&p);
        } else {
            levels.insert(p, size);
        }
        self.last_ts = self.last_ts.max(ts);
        self.updated = Some(Instant::now());
        Ok(())
    }
    pub fn ask(&self) -> Option<f64> {
        self.asks.first_key_value().map(|(p, _)| *p as f64 / 1e6)
    }
    pub fn bid(&self) -> Option<f64> {
        self.bids.last_key_value().map(|(p, _)| *p as f64 / 1e6)
    }
    pub fn fresh(&self, ttl: Duration) -> bool {
        self.initialized
            && self.updated.is_some_and(|t| t.elapsed() <= ttl)
            && self.last_ts > 0
            && crate::http::now_ms().abs_diff(self.last_ts) <= ttl.as_millis() as u64
            && self
                .bid()
                .zip(self.ask())
                .is_none_or(|(bid, ask)| bid <= ask)
    }
}
