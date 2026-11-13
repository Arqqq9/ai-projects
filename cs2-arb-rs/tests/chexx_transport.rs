use cs2_arb::{
    bookmakers,
    chexx::{self, Settings, Snapshot},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Notify, watch},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
const FIXTURE: &[u8] = include_bytes!("fixtures/chexx-snapshot.bin");

#[tokio::test]
async fn delta_and_ping_are_processed_while_http_snapshot_is_loading() {
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = Settings {
        event_id: 123,
        base_url: format!("http://{}", http.local_addr().unwrap()),
        ws_url: format!("ws://{}", ws.local_addr().unwrap()),
        ..Default::default()
    };
    let pong = Arc::new(Notify::new());
    let close = Arc::new(Notify::new());
    let hp = Arc::clone(&pong);
    let http_job = tokio::spawn(async move {
        let (mut tcp, _) = http.accept().await.unwrap();
        let mut header = vec![];
        let mut b = [0];
        while !header.ends_with(b"\r\n\r\n") {
            tcp.read_exact(&mut b).await.unwrap();
            header.push(b[0]);
        }
        assert!(
            String::from_utf8(header)
                .unwrap()
                .starts_with("GET /cormache/sb-actual?")
        );
        hp.notified().await;
        tcp.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",FIXTURE.len()).as_bytes()).await.unwrap();
        tcp.write_all(FIXTURE).await.unwrap();
    });
    let wc = Arc::clone(&close);
    let ws_job = tokio::spawn(async move {
        let (tcp, _) = ws.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        ws.send(Message::Text(
            "0{\"sid\":\"local\",\"pingInterval\":10000,\"pingTimeout\":5000}".into(),
        ))
        .await
        .unwrap();
        assert_eq!(ws.next().await.unwrap().unwrap().into_text().unwrap(), "40");
        ws.send(Message::Text("40{\"sid\":\"namespace\"}".into()))
            .await
            .unwrap();
        let payload = json!({"id":123,"timestamp":200,"markets":[{"id":310858,"specifiers":"mapnr=1","status":1,"state":1,"timestamp":200,"outcomes":[{"id":4,"odds":1.5},{"id":5,"odds":3.0}]}]});
        ws.send(Message::Text(
            format!("42{}", json!(["sb_odds_change", payload.to_string()])).into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text("2".into())).await.unwrap();
        assert_eq!(ws.next().await.unwrap().unwrap().into_text().unwrap(), "3");
        pong.notify_one();
        wc.notified().await;
        let _ = ws.close(None).await;
    });
    let (tx, mut rx) = watch::channel(Snapshot::disconnected(&cfg));
    let stop = CancellationToken::new();
    let job = tokio::spawn(chexx::run(cfg, tx, stop.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            rx.changed().await.unwrap();
            if rx.borrow_and_update().odds == Some([1.5, 3.]) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(rx.borrow().source_updated_ms, Some(200));
    close.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            rx.changed().await.unwrap();
            if !rx.borrow_and_update().connected {
                break;
            }
        }
    })
    .await
    .unwrap();
    stop.cancel();
    job.await.unwrap().unwrap();
    ws_job.await.unwrap();
    http_job.await.unwrap();
}

#[tokio::test]
async fn pari_and_check_collect_together_at_one_hz_without_trading() {
    let dir = tempfile::tempdir().unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let server_stop = CancellationToken::new();
    let st = server_stop.clone();
    let server = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {_=st.cancelled()=>break,v=http.accept()=>v.unwrap()};
            tokio::spawn(async move {
                let (mut tcp, _) = accepted;
                let mut header = vec![];
                let mut b = [0];
                while !header.ends_with(b"\r\n\r\n") {
                    if tcp.read_exact(&mut b).await.is_err() {
                        return;
                    }
                    header.push(b[0]);
                }
                let request = String::from_utf8(header).unwrap();
                let (body, content_type) = if request.starts_with("GET /events/event?") {
                    (json!({"packetVersion":1,"events":[{"id":321,"team1":"Alpha","team2":"Beta"},{"id":322,"parentId":321,"kind":102001,"place":"live"}],"customFactors":[{"e":322,"factors":[{"f":921,"v":1.8},{"f":923,"v":2.2}]}]}).to_string().into_bytes(),"application/json")
                } else {
                    assert!(
                        request.starts_with("GET /cormache/sb-actual?"),
                        "only read-only feed routes allowed"
                    );
                    (FIXTURE.to_vec(), "application/octet-stream")
                };
                tcp.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await.unwrap();
                let _ = tcp.write_all(&body).await;
            });
        }
    });
    let mut pari_config = cs2_arb::config::Config::default();
    pari_config.pari.event_id = 321;
    pari_config.pari.hosts = vec![format!("http://{address}")];
    pari_config.poly.slug = "local".into();
    let pari_path = dir.path().join("pari.toml");
    std::fs::write(&pari_path, toml::to_string(&pari_config).unwrap()).unwrap();
    let output = dir.path().join("frames.jsonl");
    let mut c = bookmakers::Settings {
        teams: ["Alpha".into(), "Beta".into()],
        min_groups: 2,
        output: Some(output.clone()),
        sources: vec![bookmakers::SourceConfig {
            id: "check".into(),
            kind: bookmakers::Kind::Chexx,
            group: None,
            team_labels: None,
            config: None,
            winline: None,
            fonbet: None,
            chexx: Some(Settings {
                event_id: 123,
                base_url: format!("http://{address}"),
                mode: chexx::Mode::Http,
                mapping_verified: true,
                ..Default::default()
            }),
        }],
        ..Default::default()
    };
    c.sources.push(bookmakers::SourceConfig {
        id: "pari".into(),
        kind: bookmakers::Kind::Pari,
        group: None,
        team_labels: None,
        config: Some(pari_path),
        chexx: None,
        winline: None,
        fonbet: None,
    });
    bookmakers::collect(
        c,
        Some(Duration::from_millis(2300)),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    server_stop.cancel();
    server.await.unwrap();
    let text = tokio::fs::read_to_string(output).await.unwrap();
    let rows = text
        .lines()
        .map(|s| serde_json::from_str::<serde_json::Value>(s).unwrap())
        .collect::<Vec<_>>();
    assert!(rows.len() >= 4);
    let valid = rows
        .iter()
        .filter(|r| r["consensus"].is_object())
        .collect::<Vec<_>>();
    assert!(valid.len() >= 2);
    assert_eq!(
        valid[0]["consensus"]["source_groups"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(valid[0]["sources"].as_array().unwrap().len(), 2);
    let gap =
        valid[1]["timestamp_ms"].as_u64().unwrap() - valid[0]["timestamp_ms"].as_u64().unwrap();
    assert!((800..=1400).contains(&gap), "publish gap={gap}");
    let last = rows.last().unwrap();
    assert!(last["consensus"].is_null());
    assert_eq!(last["sources"][0]["status"], "disconnected");
}
#[tokio::test]
async fn rate_limit_retry_after_is_observed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&count);
    let notify = Arc::new(Notify::new());
    let first = Arc::clone(&notify);
    let server_stop = CancellationToken::new();
    let st = server_stop.clone();
    let cfg = Settings {
        event_id: 123,
        base_url: format!("http://{}", http.local_addr().unwrap()),
        mode: chexx::Mode::Http,
        ..Default::default()
    };
    let server = tokio::spawn(async move {
        loop {
            let (mut tcp, _) = tokio::select! {_=st.cancelled()=>break,v=http.accept()=>v.unwrap()};
            let mut b = [0; 4096];
            let _ = tcp.read(&mut b).await;
            seen.fetch_add(1, Ordering::SeqCst);
            tcp.write_all(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            first.notify_one();
        }
    });
    let (out, _) = watch::channel(Snapshot::disconnected(&cfg));
    let stop = CancellationToken::new();
    let job = tokio::spawn(chexx::run(cfg, out, stop.clone()));
    tokio::time::timeout(Duration::from_secs(3), notify.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    stop.cancel();
    job.await.unwrap().unwrap();
    server_stop.cancel();
    server.await.unwrap();
}
