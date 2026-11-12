use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub pari: Pari,
    pub poly: Poly,
    pub trade: Trade,
    pub watch: Watch,
    #[serde(rename = "match")]
    pub match_info: Match,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Pari {
    pub url: String,
    pub event_id: u64,
    pub map_number: u32,
    pub proxy_file: String,
    pub proxy_min_interval_sec: f64,
    pub hosts: Vec<String>,
    pub timeout_ms: u64,
    pub full_refresh_sec: u64,
}
impl Default for Pari {
    fn default() -> Self {
        Self {
            url: String::new(),
            event_id: 0,
            map_number: 1,
            proxy_file: String::new(),
            proxy_min_interval_sec: 1.5,
            hosts: vec![
                "https://line-lb51-w.pb06e2-resources.com".into(),
                "https://line-lb01-w.pb06e2-resources.com".into(),
            ],
            timeout_ms: 2000,
            full_refresh_sec: 15,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Poly {
    pub slug: String,
    pub event_slug: String,
    pub market_slug: String,
    pub url: String,
    pub map_number: u32,
    pub use_ws: bool,
    pub ws_bootstrap_timeout_sec: f64,
    pub wait_for_market: bool,
    pub market_retry_sec: f64,
    pub gamma_url: String,
    pub clob_url: String,
    pub ws_url: String,
    pub metadata_refresh_sec: u64,
    pub timeout_ms: u64,
}
impl Default for Poly {
    fn default() -> Self {
        Self {
            slug: String::new(),
            event_slug: String::new(),
            market_slug: String::new(),
            url: String::new(),
            map_number: 1,
            use_ws: true,
            ws_bootstrap_timeout_sec: 10.,
            wait_for_market: true,
            market_retry_sec: 15.,
            gamma_url: "https://gamma-api.polymarket.com".into(),
            clob_url: "https://clob.polymarket.com".into(),
            ws_url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".into(),
            metadata_refresh_sec: 15,
            timeout_ms: 2500,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Trade {
    pub stake_usd: f64,
    pub spike_min_pct: f64,
    pub min_edge: f64,
    pub dry_run: bool,
    pub min_buy_price: f64,
    pub history_len: usize,
    pub max_quote_age_ms: u64,
    pub max_pari_age_ms: u64,
    pub sell_timeout_sec: u64,
    pub settlement_timeout_sec: u64,
    pub order_poll_ms: u64,
    pub state_dir: PathBuf,
}
impl Default for Trade {
    fn default() -> Self {
        Self {
            stake_usd: 5.,
            spike_min_pct: 7.,
            min_edge: 0.,
            dry_run: true,
            min_buy_price: 0.14,
            history_len: 15,
            max_quote_age_ms: 3000,
            max_pari_age_ms: 3000,
            sell_timeout_sec: 60,
            settlement_timeout_sec: 15,
            order_poll_ms: 500,
            state_dir: PathBuf::from("data/state"),
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Watch {
    pub poll_interval_sec: f64,
    pub poll_jitter_sec: f64,
    pub history_csv: PathBuf,
    pub csv_sep: String,
}
impl Default for Watch {
    fn default() -> Self {
        Self {
            poll_interval_sec: 0.15,
            poll_jitter_sec: 0.,
            history_csv: PathBuf::from("data/odds.csv"),
            csv_sep: ";".into(),
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Match {
    pub id: String,
}
impl Default for Match {
    fn default() -> Self {
        Self { id: "match".into() }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let mut c: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        c.resolve_paths(path.parent().unwrap_or(Path::new(".")));
        c.validate()?;
        Ok(c)
    }
    fn resolve_paths(&mut self, base: &Path) {
        let c = self;
        if !c.pari.proxy_file.is_empty() {
            c.pari.proxy_file = base.join(&c.pari.proxy_file).to_string_lossy().into();
        }
        c.trade.state_dir = base.join(&c.trade.state_dir);
        c.watch.history_csv = base.join(&c.watch.history_csv);
    }
    pub fn validate(&mut self) -> Result<()> {
        ensure!(
            !self.match_info.id.is_empty()
                && self
                    .match_info
                    .id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_".contains(c)),
            "match.id must contain only letters, digits, - or _"
        );
        if self.pari.event_id == 0 {
            self.pari.event_id = self
                .pari
                .url
                .trim_end_matches('/')
                .rsplit('/')
                .next()
                .unwrap_or("")
                .parse()
                .context("pari.event_id or a valid pari.url is required")?;
        }
        ensure!(
            self.pari.event_id > 0 && !self.pari.hosts.is_empty(),
            "invalid PARI settings"
        );
        ensure!(
            self.pari.map_number == self.poly.map_number,
            "PARI and Poly map_number must agree (0 = match winner)"
        );
        if self.poly.slug.is_empty() {
            self.poly.slug = if !self.poly.event_slug.is_empty() {
                self.poly.event_slug.clone()
            } else if !self.poly.market_slug.is_empty() {
                self.poly.market_slug.clone()
            } else {
                self.poly
                    .url
                    .split("/event/")
                    .nth(1)
                    .unwrap_or("")
                    .split(['/', '?'])
                    .next()
                    .unwrap_or("")
                    .into()
            };
        }
        ensure!(!self.poly.slug.is_empty(), "poly.slug is required");
        ensure!(
            self.poly
                .slug
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-'),
            "invalid poly.slug"
        );
        for (n, v) in [
            ("stake_usd", self.trade.stake_usd),
            ("poll_interval_sec", self.watch.poll_interval_sec),
            ("market_retry_sec", self.poly.market_retry_sec),
            (
                "ws_bootstrap_timeout_sec",
                self.poly.ws_bootstrap_timeout_sec,
            ),
        ] {
            ensure!(v.is_finite() && v > 0., "{n} must be finite and positive");
        }
        ensure!(
            self.trade.stake_usd <= 1_000_000.,
            "stake_usd exceeds supported maximum"
        );
        ensure!(
            self.trade.min_edge.is_finite()
                && self.trade.min_edge >= 0.
                && self.trade.spike_min_pct.is_finite()
                && self.trade.spike_min_pct >= 0.,
            "invalid strategy thresholds"
        );
        ensure!(
            self.trade.min_buy_price.is_finite()
                && self.trade.min_buy_price > 0.
                && self.trade.min_buy_price < 0.99,
            "invalid min_buy_price"
        );
        ensure!(
            self.watch.poll_jitter_sec.is_finite()
                && self.watch.poll_jitter_sec >= 0.
                && self.pari.proxy_min_interval_sec.is_finite()
                && self.pari.proxy_min_interval_sec >= 0.,
            "invalid jitter/proxy interval"
        );
        ensure!(
            self.trade.history_len > 0
                && self.trade.history_len <= 10_000
                && self.trade.max_quote_age_ms > 0
                && self.trade.max_pari_age_ms > 0
                && self.trade.order_poll_ms > 0
                && self.trade.sell_timeout_sec > 0
                && self.trade.settlement_timeout_sec > 0,
            "invalid history, freshness or execution interval"
        );
        ensure!(
            self.pari.timeout_ms > 0
                && self.poly.timeout_ms > 0
                && self.pari.full_refresh_sec > 0
                && self.poly.metadata_refresh_sec > 0,
            "network intervals must be positive"
        );
        ensure!(
            self.watch.csv_sep == ";" || self.watch.csv_sep == ",",
            "csv_sep must be ; or ,"
        );
        Ok(())
    }
}
/// Native manifest: per-match config files keep settings explicit and reusable.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub configs: Vec<PathBuf>,
}
pub fn load_many(path: &Path) -> Result<Vec<Config>> {
    let raw: toml::Value = toml::from_str(&std::fs::read_to_string(path)?)?;
    let base = path.parent().unwrap_or(Path::new("."));
    let mut out = Vec::new();
    if raw.get("configs").is_some() {
        let m: Manifest = raw.try_into()?;
        for p in m.configs {
            out.push(Config::load(&base.join(p))?);
        }
    } else {
        // Original Python matches.toml: merge defaults with each [[match]].
        let defaults = raw
            .get("defaults")
            .and_then(toml::Value::as_table)
            .cloned()
            .unwrap_or_default();
        let rows = raw
            .get("match")
            .or_else(|| raw.get("matches"))
            .and_then(toml::Value::as_array)
            .context("expected configs or [[match]]")?;
        for row in rows {
            let mut merged = defaults.clone();
            merged.extend(row.as_table().context("invalid match entry")?.clone());
            let mut c = Config::default();
            let id = merged
                .remove("id")
                .or_else(|| merged.remove("name"))
                .context("match id missing")?;
            c.match_info.id = id.as_str().context("match id must be text")?.into();
            if merged
                .remove("format")
                .and_then(|s| s.as_str().map(str::to_lowercase))
                .as_deref()
                == Some("bo1")
            {
                c.pari.map_number = 0;
                c.poly.map_number = 0;
            }
            let mut nested: toml::Value = toml::Value::try_from(&c)?;
            for (key, val) in merged {
                let (section, name) = match key.as_str() {
                    "pari_url" => ("pari", "url"),
                    "pari_event_id" => ("pari", "event_id"),
                    "pari_map_number" => ("pari", "map_number"),
                    "pari_proxy_file" => ("pari", "proxy_file"),
                    "pari_proxy_min_interval_sec" => ("pari", "proxy_min_interval_sec"),
                    "poly_slug" => ("poly", "slug"),
                    "poly_event_slug" => ("poly", "event_slug"),
                    "poly_market_slug" => ("poly", "market_slug"),
                    "poly_map_number" => ("poly", "map_number"),
                    "poly_use_ws" => ("poly", "use_ws"),
                    "poly_ws_bootstrap_timeout_sec" => ("poly", "ws_bootstrap_timeout_sec"),
                    "poly_wait_for_market" => ("poly", "wait_for_market"),
                    "poly_market_retry_sec" => ("poly", "market_retry_sec"),
                    "poll_interval_sec" => ("watch", "poll_interval_sec"),
                    "poll_jitter_sec" => ("watch", "poll_jitter_sec"),
                    "history_csv" => ("watch", "history_csv"),
                    "stake_usd" => ("trade", "stake_usd"),
                    "spike_min_pct" => ("trade", "spike_min_pct"),
                    "min_edge" => ("trade", "min_edge"),
                    "dry_run" => ("trade", "dry_run"),
                    _ => anyhow::bail!("unsupported legacy manifest option: {key}"),
                };
                nested[section][name] = val;
            }
            let mut c: Config = nested.try_into()?;
            c.resolve_paths(base);
            c.validate()?;
            out.push(c);
        }
    }
    ensure!(!out.is_empty(), "manifest is empty");
    let mut ids = HashSet::new();
    for c in &out {
        ensure!(ids.insert(c.match_info.id.clone()), "duplicate match.id");
    }
    // Repeated event+map configurations can otherwise buy the same market twice.
    let mut markets = HashSet::new();
    for c in &out {
        ensure!(
            markets.insert((c.pari.event_id, c.pari.map_number, c.poly.slug.clone())),
            "duplicate event/map in manifest"
        );
    }
    Ok(out)
}
