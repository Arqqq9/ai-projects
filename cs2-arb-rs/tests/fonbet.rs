use cs2_arb::{
    bookmakers::QuoteStatus,
    fonbet::{self, Settings},
};
use serde_json::{Value, json};
fn sample() -> Value {
    serde_json::from_str(include_str!("fixtures/fonbet-event.json")).unwrap()
}
fn config() -> Settings {
    Settings {
        event_id: 69848372,
        map_number: 0,
        ..Default::default()
    }
}
#[test]
fn real_full_guest_snapshot_produces_two_way_live_quote() {
    let q = fonbet::parse(&sample(), &config(), "f", "fonbet-line", 100).unwrap();
    assert_eq!(q.teams, ["Acid Raccoons", "Steel Panthers"]);
    assert_eq!(q.odds, Some([1.9, 1.8]));
    assert_eq!(q.status, QuoteStatus::Live);
}
#[test]
fn block_partial_block_missing_outcome_and_prematch_invalidate() {
    for block in ["blocked", "partial", "unknown"] {
        let mut v = sample();
        v["eventBlocks"] = json!([{"eventId":69848372,"state":block}]);
        assert!(
            fonbet::parse(&v, &config(), "f", "g", 0)
                .unwrap()
                .odds
                .is_none()
        );
    }
    let mut v = sample();
    v["events"][0]["place"] = json!("line");
    assert!(
        fonbet::parse(&v, &config(), "f", "g", 0)
            .unwrap()
            .odds
            .is_none()
    );
    let mut v = sample();
    v["customFactors"] = json!([]);
    assert!(
        fonbet::parse(&v, &config(), "f", "g", 0)
            .unwrap()
            .odds
            .is_none()
    );
    let mut v = sample();
    v["fromVersion"] = json!(10);
    assert!(fonbet::parse(&v, &config(), "f", "g", 0).is_err());
}
#[test]
fn map_selection_never_falls_back_to_match_odds() {
    let mut c = config();
    c.map_number = 2;
    assert!(
        fonbet::parse(&sample(), &c, "f", "g", 0)
            .unwrap()
            .odds
            .is_none()
    );
    let mut v = sample();
    v["events"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":123,"parentId":69848372,"kind":102002,"place":"live"}));
    v["customFactors"]
        .as_array_mut()
        .unwrap()
        .push(json!({"e":123,"factors":[{"f":921,"v":1.6},{"f":923,"v":2.4}]}));
    assert_eq!(
        fonbet::parse(&v, &c, "f", "g", 0).unwrap().odds,
        Some([1.6, 2.4])
    );
    v["eventBlocks"] = json!([{"eventId":123,"state":"blocked"}]);
    assert!(fonbet::parse(&v, &c, "f", "g", 0).unwrap().odds.is_none());
}
#[tokio::test]
async fn polling_uses_explicit_region_and_invalidates_http_failure() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_util::sync::CancellationToken;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for i in 0..2 {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut b = vec![];
            let mut c = [0];
            while !b.ends_with(b"\r\n\r\n") {
                tcp.read_exact(&mut c).await.unwrap();
                b.push(c[0]);
            }
            let request = String::from_utf8(b).unwrap();
            assert!(request.contains("scopeMarket=3100"));
            assert!(request.contains("version=0"));
            assert!(request.contains("eventId=69848372"));
            let body = if i == 0 {
                include_str!("fixtures/fonbet-event.json")
            } else {
                "unavailable"
            };
            let status = if i == 0 {
                "200 OK"
            } else {
                "503 Service Unavailable"
            };
            tcp.write_all(
                format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        }
    });
    let c = Settings {
        hosts: vec![format!("http://{addr}")],
        ..config()
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let stop = CancellationToken::new();
    let job = tokio::spawn(fonbet::run(c, "f".into(), "g".into(), tx, stop.clone()));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        assert_eq!(rx.recv().await.unwrap().status, QuoteStatus::Live);
        let q = rx.recv().await.unwrap();
        assert_eq!(q.status, QuoteStatus::Disconnected);
        assert!(q.odds.is_none());
    })
    .await
    .unwrap();
    stop.cancel();
    job.await.unwrap().unwrap();
    server.await.unwrap();
}
