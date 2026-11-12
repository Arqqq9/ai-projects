use anyhow::{Context, Result, ensure};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_tungstenite::{client_async_tls_with_config, tungstenite::client::IntoClientRequest};
/// HTTP CONNECT honors environment proxy and system CA trust; never downgrade TLS.
pub async fn connect_ws(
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
