use cs2_arb::{
    bookmakers::QuoteStatus,
    winline::{Event, Line, Settings, State},
};
use std::collections::BTreeMap;
fn config() -> Settings {
    Settings {
        event_id: 12,
        market_id: 34,
        parameter: "2".into(),
        map_number: 2,
        mapping_verified: true,
        ..Default::default()
    }
}
fn state() -> State {
    State {
        initialized: true,
        events: BTreeMap::from([(
            12,
            Event {
                teams: ["Alpha".into(), "Beta".into()],
                state: 1,
                ..Default::default()
            },
        )]),
        lines: BTreeMap::from([(
            56,
            Line {
                event_id: 12,
                state: 1,
                odds: vec![1.8, 2.1],
                market_id: 34,
                parameter: "2".into(),
                favorite: 0,
                observed_ms: 100,
            },
        )]),
        ..Default::default()
    }
}
#[test]
fn real_guest_frame_decodes_without_using_ui_runtime() {
    let mut s = State::default();
    s.apply(include_bytes!("fixtures/winline-live.gz"), 100)
        .unwrap();
    assert_eq!(s.championships.len(), 29);
    assert_eq!(s.events.len(), 60);
    assert_eq!(s.lines.len(), 935);
    assert!(
        s.events
            .values()
            .any(|e| e.teams == ["TEAM LIQUID", "DARKZERO ESPORTS"])
    );
    assert!(s.lines.values().all(|l| l.observed_ms == 100));
    assert!(!s.initialized); // Initial live chunks alone are not an initialized snapshot.
    s.apply(&[51, 0], 101).unwrap();
    assert!(s.initialized);
}
#[test]
fn closed_deleted_ambiguous_and_wrong_map_markets_are_excluded() {
    let c = config();
    let mut s = state();
    assert_eq!(s.quote(&c, "w", "w").status, QuoteStatus::Live);
    s.events.get_mut(&12).unwrap().state = 2;
    assert!(s.quote(&c, "w", "w").odds.is_none());
    s.events.get_mut(&12).unwrap().state = 1;
    s.lines.get_mut(&56).unwrap().state = 2;
    assert!(s.quote(&c, "w", "w").odds.is_none());
    s.lines.get_mut(&56).unwrap().state = 1;
    s.lines.insert(57, s.lines[&56].clone());
    assert!(s.quote(&c, "w", "w").odds.is_none());
    s.lines.remove(&57);
    let mut wrong = c.clone();
    wrong.parameter = "1".into();
    assert!(s.quote(&wrong, "w", "w").odds.is_none());
    let mut deletion = vec![4, 0];
    deletion.extend([0; 12]);
    deletion.push(5);
    deletion.extend(56_u32.to_le_bytes());
    deletion.push(5);
    s.apply(&deletion, 200).unwrap();
    assert!(s.quote(&c, "w", "w").odds.is_none());
}
#[test]
fn unverified_mapping_and_old_line_timestamp_survive_unrelated_frames() {
    let mut c = config();
    c.mapping_verified = false;
    let mut s = state();
    assert_eq!(s.quote(&c, "w", "w").status, QuoteStatus::Unverified);
    s.apply(&[38, 0, 0, 0, 0, 0], 1000).unwrap();
    assert_eq!(s.quote(&c, "w", "w").observed_ms, 100);
    assert_eq!(
        State::default().quote(&c, "w", "w").status,
        QuoteStatus::Disconnected
    );
}
#[test]
fn truncated_corrupt_and_nested_packets_fail_without_panics() {
    let b = include_bytes!("fixtures/winline-live.gz");
    for n in [0, 1, 5, 20, b.len() - 1] {
        assert!(State::default().apply(&b[..n], 0).is_err());
    }
    let mut packed = vec![51, 0];
    for _ in 0..10 {
        let mut b = vec![32, 78];
        b.extend((packed.len() as u32).to_le_bytes());
        b.extend(packed);
        packed = b;
    }
    assert!(State::default().apply(&packed, 0).is_err());
    let mut malformed = vec![4, 0];
    malformed.extend([0; 12]);
    malformed.push(255);
    assert!(State::default().apply(&malformed, 0).is_err());
}
#[tokio::test]
async fn guest_handshake_stream_and_disconnect_are_read_only() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    use tokio_util::sync::CancellationToken;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        for cmd in ["lang", "ru", "data", "WINLINE", "getdate"] {
            assert_eq!(ws.next().await.unwrap().unwrap().into_text().unwrap(), cmd);
        }
        ws.send(Message::Binary(
            include_bytes!("fixtures/winline-live.gz").to_vec().into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Binary(vec![51, 0].into())).await.unwrap();
        ws.close(None).await.unwrap();
    });
    let c = Settings {
        ws_url: format!("ws://{addr}"),
        ..config()
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let stop = CancellationToken::new();
    let job = tokio::spawn(cs2_arb::winline::run(
        c,
        "w".into(),
        "w".into(),
        tx,
        stop.clone(),
    ));
    let mut saw_snapshot = false;
    let mut saw_disconnect = false;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while let Some(q) = rx.recv().await {
            if q.status == QuoteStatus::Blocked {
                saw_snapshot = true;
            }
            if saw_snapshot && q.status == QuoteStatus::Disconnected {
                saw_disconnect = true;
                break;
            }
        }
    })
    .await
    .unwrap();
    stop.cancel();
    job.await.unwrap().unwrap();
    server.await.unwrap();
    assert!(saw_snapshot && saw_disconnect);
}
