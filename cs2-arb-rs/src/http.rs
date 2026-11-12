use anyhow::{Result, ensure};
use reqwest::Client;
use std::time::Duration;

pub fn client(timeout_ms: u64, proxy: Option<&str>) -> Result<Client> {
    let mut b = Client::builder()
        .connect_timeout(Duration::from_millis(timeout_ms.min(1500)))
        .timeout(Duration::from_millis(timeout_ms))
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
        .user_agent("cs2-arb-rs/0.1");
    if let Some(p) = proxy {
        b = b.proxy(reqwest::Proxy::all(p)?);
    }
    Ok(b.build()?)
}
pub async fn json(mut resp: reqwest::Response) -> Result<serde_json::Value> {
    let status = resp.status();
    // Do not include response bodies/URLs in errors: proxies can embed credentials.
    ensure!(status.is_success(), "HTTP {}", status.as_u16());
    ensure!(
        resp.content_length().is_none_or(|s| s <= 8 * 1024 * 1024),
        "response too large"
    );
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        ensure!(
            body.len() + chunk.len() <= 8 * 1024 * 1024,
            "response too large"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&body)?)
}
pub fn number(v: &serde_json::Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str()?.parse().ok())
        .filter(|n| n.is_finite())
}
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
