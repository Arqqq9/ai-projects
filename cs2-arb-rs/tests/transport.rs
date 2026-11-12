use cs2_arb::{
    config::Config,
    http::now_ms,
    pari::{self, PariSnapshot, ProxyPool},
    poly::{self, Market, PolySnapshot},
    strategy::Constraints,
};
use futures_util::SinkExt;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Notify, watch},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn real_websocket_array_is_received_then_disconnect_invalidates_quotes() {
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = Config::default();
    cfg.poly.ws_url = format!("ws://{}", ws.local_addr().unwrap());
    cfg.poly.gamma_url = format!("http://{}", http.local_addr().unwrap());
    let notify = Arc::new(Notify::new());
    let notify_server = Arc::clone(&notify);
    let server = tokio::spawn(async move {
        let (tcp, _) = ws.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let events=serde_json::Value::Array(["1","2"].into_iter().map(|id|json!({"event_type":"book","asset_id":id,"timestamp":now_ms().to_string(),"bids":[{"price":"0.4","size":"10"}],"asks":[{"price":"0.5","size":"10"}]})).collect());
        ws.send(Message::Text(events.to_string().into()))
            .await
            .unwrap();
        notify_server.notified().await;
        let _ = ws.close(None).await;
    });
    let http_server = tokio::spawn(async move {
        loop {
            let (mut tcp, _) = http.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = [0; 4096];
                let _ = tcp.read(&mut buf).await;
                let body = json!({"closed":false,"active":true,"acceptingOrders":true}).to_string();
                tcp.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
            });
        }
    });
    let c = Constraints {
        tick: "0.01".parse().unwrap(),
        min_shares: "5".parse().unwrap(),
        neg_risk: false,
    };
    let market = Market {
        slug: "test".into(),
        tokens: ["1".into(), "2".into()],
        constraints: [c.clone(), c],
    };
    let (out, mut rx) = watch::channel(PolySnapshot::default());
    let stop = CancellationToken::new();
    let job = tokio::spawn(poly::run(cfg, market, out, stop.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            rx.changed().await.unwrap();
            if rx
                .borrow_and_update()
                .asks(Duration::from_secs(3))
                .is_some()
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    notify.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            rx.changed().await.unwrap();
            if !rx.borrow_and_update().active {
                break;
            }
        }
    })
    .await
    .unwrap();
    stop.cancel();
    job.await.unwrap().unwrap();
    server.await.unwrap();
    http_server.abort();
}
#[tokio::test]
async fn pari_uses_version_delta_without_extra_full_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = Config::default();
    cfg.pari.event_id = 1;
    cfg.pari.hosts = vec![format!("http://{}", listener.local_addr().unwrap())];
    cfg.watch.poll_interval_sec = 0.01;
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        for i in 0..2 {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut header = Vec::new();
            let mut b = [0];
            while !header.ends_with(b"\r\n\r\n") {
                tcp.read_exact(&mut b).await.unwrap();
                header.push(b[0]);
            }
            requests.push(String::from_utf8(header).unwrap());
            let body=if i==0{json!({"packetVersion":42,"events":[{"id":1,"team1":"Alpha","team2":"Beta"},{"id":2,"parentId":1,"kind":102001,"place":"live"}],"customFactors":[{"e":2,"factors":[{"f":921,"v":2.0},{"f":923,"v":2.0}]}]})}else{json!({"packetVersion":43})}.to_string();
            tcp.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
        }
        requests
    });
    let pool = ProxyPool::load(&cfg).unwrap();
    let (out, mut rx) = watch::channel(PariSnapshot::default());
    let stop = CancellationToken::new();
    let job = tokio::spawn(pari::run(cfg, pool, out, stop.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            rx.changed().await.unwrap();
            if rx.borrow_and_update().version == 43 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(rx.borrow().odds, Some([2., 2.]));
    stop.cancel();
    job.await.unwrap().unwrap();
    let req = server.await.unwrap();
    assert!(req[0].contains("version=0"));
    assert!(req[1].contains("version=42"));
}
#[tokio::test]
async fn proxy_pool_wait_does_not_hold_mutex() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("proxies.txt");
    std::fs::write(&path, "http://127.0.0.1:9999\n").unwrap();
    let mut cfg = Config::default();
    cfg.pari.proxy_file = path.to_string_lossy().into();
    cfg.pari.proxy_min_interval_sec = 0.05;
    let pool = ProxyPool::load(&cfg).unwrap();
    pool.acquire().await;
    let start = tokio::time::Instant::now();
    let a = Arc::clone(&pool);
    let b = Arc::clone(&pool);
    let (a, b) = tokio::join!(a.acquire(), b.acquire());
    drop((a, b));
    assert!(start.elapsed() >= Duration::from_millis(90));
    assert!(start.elapsed() < Duration::from_secs(3));
}
#[tokio::test]
async fn full_watch_pipeline_keeps_polling_and_flushes_without_order_routes() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", http.local_addr().unwrap());
    let mut cfg = Config::default();
    cfg.pari.event_id = 1;
    cfg.pari.hosts = vec![base.clone()];
    cfg.poly.gamma_url = base.clone();
    cfg.poly.clob_url = base;
    cfg.poly.ws_url = format!("ws://{}", ws.local_addr().unwrap());
    cfg.poly.slug = "test".into();
    cfg.poly.wait_for_market = false;
    cfg.watch.poll_interval_sec = 0.01;
    cfg.watch.history_csv = dir.path().join("odds.csv");
    cfg.trade.state_dir = dir.path().join("state");
    let pari_polls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&pari_polls);
    let server_stop = CancellationToken::new();
    let server_token = server_stop.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut tcp, _) =
                tokio::select! {_=server_token.cancelled()=>break,r=http.accept()=>r.unwrap()};
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let mut header = Vec::new();
                let mut b = [0];
                while !header.ends_with(b"\r\n\r\n") {
                    tcp.read_exact(&mut b).await.unwrap();
                    header.push(b[0]);
                }
                let header = String::from_utf8(header).unwrap();
                let request = header.lines().next().unwrap();
                assert!(
                    request.starts_with("GET "),
                    "watch must never submit/cancel orders"
                );
                let body=if request.contains("/events/event?"){let n=seen.fetch_add(1,Ordering::SeqCst);json!({"packetVersion":n+1,"events":[{"id":1,"team1":"Alpha","team2":"Beta"},{"id":2,"parentId":1,"kind":102001,"place":"live"}],"customFactors":[{"e":2,"factors":[{"f":921,"v":2.0},{"f":923,"v":2.0}]}]})}else if request.contains("/markets/slug/"){json!({"slug":"test-game1","outcomes":["Alpha","Beta"],"clobTokenIds":["1","2"],"closed":false,"active":true,"acceptingOrders":true})}else if request.contains("/neg-risk?"){json!({"neg_risk":false})}else{assert!(request.contains("/book?"),"unexpected route {request}");json!({"tick_size":"0.01","min_order_size":"5","timestamp":now_ms().to_string(),"bids":[],"asks":[]})}.to_string();
                let _=tcp.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await;
            });
        }
    });
    let ws_token = server_stop.clone();
    let ws_server = tokio::spawn(async move {
        let (tcp, _) = ws.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let events=serde_json::Value::Array(["1","2"].into_iter().map(|id|json!({"event_type":"book","asset_id":id,"timestamp":now_ms().to_string(),"bids":[{"price":"0.4","size":"10"}],"asks":[{"price":"0.5","size":"10"}]})).collect());
        ws.send(Message::Text(events.to_string().into()))
            .await
            .unwrap();
        ws_token.cancelled().await;
    });
    let pool = ProxyPool::load(&cfg).unwrap();
    let csv = cfg.watch.history_csv.clone();
    let stop = CancellationToken::new();
    let job = tokio::spawn(cs2_arb::engine::run(
        cfg,
        cs2_arb::engine::Mode {
            live: false,
            watch_only: true,
        },
        pool,
        stop.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while pari_polls.load(Ordering::SeqCst) < 8 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), job)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server_stop.cancel();
    server.await.unwrap();
    ws_server.await.unwrap();
    let text = tokio::fs::read_to_string(csv).await.unwrap();
    assert!(
        text.lines().count() >= 4,
        "CSV must flush at shutdown: {text}"
    );
    assert!(
        text.lines().skip(1).any(|l| l.ends_with("true")),
        "expected tradable monitoring samples: {text}"
    );
}
