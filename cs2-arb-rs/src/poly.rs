use crate::{
    book::Book,
    config::Config,
    http::{client, json, number},
    strategy::Constraints,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value, json as value};
use std::{str::FromStr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::watch,
};
use tokio_tungstenite::{
    client_async_tls_with_config,
    tungstenite::{Message, client::IntoClientRequest},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct Market {
    pub slug: String,
    pub tokens: [String; 2],
    pub constraints: [Constraints; 2],
}
#[derive(Clone, Debug, Default)]
pub struct PolySnapshot {
    pub books: [Book; 2],
    pub active: bool,
    pub resolved: bool,
}
impl PolySnapshot {
    pub fn asks(&self, ttl: Duration) -> Option<[f64; 2]> {
        if !self.active || !self.books.iter().all(|b| b.fresh(ttl)) {
            return None;
        }
        Some([self.books[0].ask()?, self.books[1].ask()?])
    }
}
fn list(v: &Value) -> Result<Vec<String>> {
    let v = if let Some(s) = v.as_str() {
        serde_json::from_str::<Value>(s)?
    } else {
        v.clone()
    };
    Ok(v.as_array()
        .context("expected outcome array")?
        .iter()
        .map(|s| s.as_str().unwrap_or("").to_owned())
        .collect())
}
pub fn align_tokens(row: &Value, teams: &[String; 2]) -> Result<[String; 2]> {
    let labels = list(&row["outcomes"])?;
    let tokens = list(&row["clobTokenIds"])?;
    ensure!(
        labels.len() == 2 && tokens.len() == 2 && tokens.iter().all(|s| !s.is_empty()),
        "expected two outcomes/tokens"
    );
    let norm = |s: &str| {
        s.to_lowercase()
            .chars()
            .filter(|c| c.is_alphanumeric())
            .collect::<String>()
    };
    let a = [norm(&labels[0]), norm(&labels[1])];
    let b = [norm(&teams[0]), norm(&teams[1])];
    ensure!(!b[0].is_empty() && b[0] != b[1], "invalid PARI team names");
    if a == b {
        Ok([tokens[0].clone(), tokens[1].clone()])
    } else if a == [b[1].clone(), b[0].clone()] {
        Ok([tokens[1].clone(), tokens[0].clone()])
    } else {
        bail!("Polymarket outcomes do not match PARI teams; set matching markets explicitly")
    }
}
pub fn base_slug(slug: &str) -> String {
    if let Some((base, n)) = slug.rsplit_once("-game")
        && n.parse::<u32>().is_ok()
    {
        return base.into();
    }
    slug.into()
}
pub async fn resolve(cfg: &Config, teams: &[String; 2]) -> Result<Market> {
    let http = client(cfg.poly.timeout_ms, None)?;
    let base = base_slug(&cfg.poly.slug);
    let candidate = if !cfg.poly.market_slug.is_empty() {
        cfg.poly.market_slug.clone()
    } else if cfg.poly.map_number == 0 {
        base.clone()
    } else {
        format!("{base}-game{}", cfg.poly.map_number)
    };
    let resp = http
        .get(format!("{}/markets/slug/{candidate}", cfg.poly.gamma_url))
        .send()
        .await?;
    let row = if resp.status() == reqwest::StatusCode::NOT_FOUND && cfg.poly.market_slug.is_empty()
    {
        let ev = json(
            http.get(format!("{}/events/slug/{base}", cfg.poly.gamma_url))
                .send()
                .await?,
        )
        .await?;
        let rows = ev["markets"].as_array().context("event has no markets")?;
        rows.iter()
            .find(|r| {
                let slug = r["slug"].as_str().unwrap_or("");
                if cfg.poly.map_number == 0 {
                    slug == base
                } else {
                    slug.ends_with(&format!("-game{}", cfg.poly.map_number))
                }
            })
            .context("map market not found")?
            .clone()
    } else {
        json(resp).await?
    };
    ensure!(market_active(&row), "market is closed/inactive");
    let tokens = align_tokens(&row, teams)?;
    let constraints = async |token: &str| -> Result<Constraints> {
        let book = json(
            http.get(format!("{}/book", cfg.poly.clob_url))
                .query(&[("token_id", token)])
                .send()
                .await?,
        )
        .await?;
        let nr = json(
            http.get(format!("{}/neg-risk", cfg.poly.clob_url))
                .query(&[("token_id", token)])
                .send()
                .await?,
        )
        .await?;
        let tick = Decimal::from_str(book["tick_size"].as_str().context("missing tick_size")?)?;
        let min = Decimal::from_str(
            &book["min_order_size"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| book["min_order_size"].to_string()),
        )?;
        ensure!(
            tick > Decimal::ZERO && min > Decimal::ZERO,
            "invalid market constraints"
        );
        Ok(Constraints {
            tick,
            min_shares: min,
            neg_risk: nr["neg_risk"].as_bool().context("missing neg_risk")?,
        })
    };
    let (a, b) = tokio::try_join!(constraints(&tokens[0]), constraints(&tokens[1]))?;
    Ok(Market {
        slug: row["slug"].as_str().unwrap_or(&candidate).into(),
        tokens,
        constraints: [a, b],
    })
}
pub fn market_active(row: &Value) -> bool {
    !row["closed"].as_bool().unwrap_or(true)
        && row["active"].as_bool().unwrap_or(false)
        && row["acceptingOrders"].as_bool().unwrap_or(false)
}
/// HTTP CONNECT honors environment proxy and system CA trust; never downgrade TLS.
async fn socket(
    url: &str,
) -> Result<tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>> {
    let u = reqwest::Url::parse(url)?;
    let host = u.host_str().context("WS host missing")?;
    let port = u.port_or_known_default().context("WS port missing")?;
    let proxy = std::env::var("HTTPS_PROXY")
        .or_else(|_| std::env::var("https_proxy"))
        .ok();
    // Local mock servers must remain local, including in the managed cloud.
    let local = matches!(host, "localhost" | "127.0.0.1" | "::1");
    let tcp = if let Some(proxy) = proxy.filter(|_| !local) {
        let p = reqwest::Url::parse(&proxy)?;
        ensure!(
            p.scheme() == "http",
            "WS CONNECT currently requires an http:// proxy"
        );
        let mut tcp = TcpStream::connect((
            p.host_str().context("proxy host missing")?,
            p.port_or_known_default().unwrap_or(80),
        ))
        .await?;
        let auth = if !p.username().is_empty() {
            use base64::Engine;
            format!(
                "Proxy-Authorization: Basic {}\r\n",
                base64::engine::general_purpose::STANDARD.encode(format!(
                    "{}:{}",
                    p.username(),
                    p.password().unwrap_or("")
                ))
            )
        } else {
            String::new()
        };
        tcp.write_all(
            format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n{auth}\r\n")
                .as_bytes(),
        )
        .await?;
        let mut header = Vec::new();
        let mut b = [0];
        while !header.ends_with(b"\r\n\r\n") {
            ensure!(header.len() < 8192, "proxy header too large");
            tcp.read_exact(&mut b).await?;
            header.push(b[0]);
        }
        let status = String::from_utf8(header)?;
        ensure!(
            status
                .lines()
                .next()
                .is_some_and(|s| s.split_whitespace().nth(1) == Some("200")),
            "WS proxy CONNECT refused"
        );
        tcp
    } else {
        TcpStream::connect((host, port)).await?
    };
    tcp.set_nodelay(true)?;
    let (ws, _) = client_async_tls_with_config(url.into_client_request()?, tcp, None, None).await?;
    Ok(ws)
}
pub fn apply_event(snapshot: &mut PolySnapshot, tokens: &[String; 2], v: &Value) -> Result<bool> {
    if let Some(list) = v.as_array() {
        let mut changed = false;
        for e in list {
            changed |= apply_event(snapshot, tokens, e)?;
        }
        return Ok(changed);
    }
    let typ = v["event_type"].as_str().unwrap_or("");
    if typ == "market_resolved" {
        snapshot.active = false;
        snapshot.resolved = true;
        return Ok(true);
    }
    if typ == "tick_size_change" {
        return Err(MarketChanged.into());
    }
    if typ == "book" {
        if let Some(i) = tokens
            .iter()
            .position(|t| Some(t.as_str()) == v["asset_id"].as_str())
        {
            snapshot.books[i].snapshot(v)?;
            return Ok(true);
        }
    } else if typ == "price_change" {
        let ts = number(&v["timestamp"]).unwrap_or(0.) as u64;
        let mut changed = false;
        for c in v["price_changes"]
            .as_array()
            .context("missing price changes")?
        {
            if let Some(i) = tokens
                .iter()
                .position(|t| Some(t.as_str()) == c["asset_id"].as_str())
            {
                snapshot.books[i].delta(c, ts)?;
                changed = true;
            }
        }
        return Ok(changed);
    }
    Ok(false)
}
#[derive(Debug)]
struct MarketChanged;
impl std::fmt::Display for MarketChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("market tick changed; restart to refresh constraints")
    }
}
impl std::error::Error for MarketChanged {}
pub async fn run(
    cfg: Config,
    market: Market,
    out: watch::Sender<PolySnapshot>,
    stop: CancellationToken,
) -> Result<()> {
    let http = client(cfg.poly.timeout_ms, None)?;
    let mut backoff = 250u64;
    loop {
        out.send_replace(PolySnapshot::default());
        let once = async {
            let mut snapshot = PolySnapshot {
                active: true,
                ..Default::default()
            };
            // Connect first and use the WS's authoritative full snapshot, avoiding
            // REST/bootstrap races where queued deltas predate the HTTP snapshot.
            if !cfg.poly.use_ws {
                let mut poll =
                    tokio::time::interval(Duration::from_secs_f64(cfg.watch.poll_interval_sec));
                loop {
                    poll.tick().await;
                    let read = async |token: &str| {
                        json(
                            http.get(format!("{}/book", cfg.poly.clob_url))
                                .query(&[("token_id", token)])
                                .send()
                                .await?,
                        )
                        .await
                    };
                    let (a, b) =
                        tokio::try_join!(read(&market.tokens[0]), read(&market.tokens[1]))?;
                    snapshot.books[0].snapshot(&a)?;
                    snapshot.books[1].snapshot(&b)?;
                    let row = json(
                        http.get(format!(
                            "{}/markets/slug/{}",
                            cfg.poly.gamma_url, market.slug
                        ))
                        .send()
                        .await?,
                    )
                    .await?;
                    snapshot.active = market_active(&row);
                    out.send_replace(snapshot.clone());
                }
            }
            let mut ws = tokio::time::timeout(
                Duration::from_millis(cfg.poly.timeout_ms),
                socket(&cfg.poly.ws_url),
            )
            .await??;
            ws.send(Message::Text(
                value!({"assets_ids":market.tokens,"type":"market","custom_feature_enabled":true})
                    .to_string()
                    .into(),
            ))
            .await?;
            let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
            let mut refresh =
                tokio::time::interval(Duration::from_secs(cfg.poly.metadata_refresh_sec));
            let mut metadata: std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Option<Value>>> + Send>,
            > = Box::pin(async { Ok(None) });
            let mut refreshing = false;
            let mut last_message = tokio::time::Instant::now();
            let bootstrap_deadline =
                tokio::time::sleep(Duration::from_secs_f64(cfg.poly.ws_bootstrap_timeout_sec));
            tokio::pin!(bootstrap_deadline);
            loop {
                tokio::select! {
                    _=&mut bootstrap_deadline,if !snapshot.books.iter().all(|b|b.initialized)=>bail!("WS snapshot bootstrap deadline reached"),
                    _=heartbeat.tick()=>{ensure!(last_message.elapsed()<Duration::from_secs(30),"WS heartbeat expired");ws.send(Message::Text("PING".into())).await?;},
                    _=refresh.tick(),if !refreshing=>{
                        // Request runs alongside the reader, never blocks WS processing.
                        let h=http.clone();let url=format!("{}/markets/slug/{}",cfg.poly.gamma_url,market.slug);
                        metadata=Box::pin(async move {Ok(Some(json(h.get(url).send().await?).await?))});refreshing=true;
                    },
                    row=&mut metadata,if refreshing=>{snapshot.active=!snapshot.resolved && market_active(&row?.context("metadata missing")?);out.send_replace(snapshot.clone());refreshing=false;},
                    msg=tokio::time::timeout(Duration::from_secs(30),ws.next())=>{
                        let msg=msg?.context("WS stream ended")??;last_message=tokio::time::Instant::now();
                        if let Message::Text(text)=msg {
                            if text=="PONG" || text=="PING" {if text=="PING"{ws.send(Message::Text("PONG".into())).await?;}continue;}
                            let v:Value=serde_json::from_str(&text)?;
                            if apply_event(&mut snapshot,&market.tokens,&v)? {out.send_replace(snapshot.clone());backoff=250;}
                        }else if matches!(msg,Message::Close(_)){bail!("WS closed");}
                    }
                }
            }
        };
        let result: Result<()> = tokio::select! {_=stop.cancelled()=>return Ok(()),r=once=>r};
        out.send_replace(PolySnapshot::default());
        if result.as_ref().is_err_and(|e| e.is::<MarketChanged>()) {
            return result;
        }
        if result.is_err() {
            tracing::warn!(match_id=%cfg.match_info.id,backoff_ms=backoff,"Poly disconnected; quotes invalidated");
        }
        tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_millis(backoff))=>{}}
        backoff = (backoff * 2).min(10_000);
    }
}
