use cs2_arb::chexx::{self, Event, Market, Outcome, Packet, Settings, State};
use serde_json::json;
const FIXTURE: &[u8] = include_bytes!("fixtures/chexx-snapshot.bin");
fn settings() -> Settings {
    Settings {
        event_id: 123,
        ..Default::default()
    }
}
fn state() -> State {
    let mut s = State::new(settings());
    s.replace(chexx::binary::decode(FIXTURE, Some(123)).unwrap());
    s
}
#[test]
fn binary_snapshot_extracts_two_outcomes_in_configured_order() {
    let s = state().snapshot();
    assert_eq!(s.teams, ["Alpha", "Beta"]);
    assert_eq!(s.odds, Some([1.8, 2.2]));
    assert!(s.connected && s.live);
    assert!(!s.mapping_verified);
}
#[test]
fn binary_filter_does_not_substitute_another_match() {
    assert!(
        chexx::binary::decode(FIXTURE, Some(999))
            .unwrap()
            .is_empty()
    );
}
#[test]
fn truncated_and_mutated_flatbuffers_never_panic() {
    for n in 0..FIXTURE.len() {
        assert!(
            std::panic::catch_unwind(|| chexx::binary::decode(&FIXTURE[..n], Some(123))).is_ok()
        );
    }
    for i in 0..FIXTURE.len() {
        let mut b = FIXTURE.to_vec();
        b[i] = 255;
        assert!(std::panic::catch_unwind(|| chexx::binary::decode(&b, Some(123))).is_ok());
    }
}
#[test]
fn binary_out_of_bounds_root_is_rejected() {
    let mut b = FIXTURE.to_vec();
    b[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(chexx::binary::decode(&b, None).is_err());
}
#[test]
fn engineio_handshake_and_ping_are_decoded() {
    assert!(matches!(
        chexx::packet("0{\"pingInterval\":25000,\"pingTimeout\":20000}").unwrap(),
        Packet::Open {
            heartbeat_ms: 45000
        }
    ));
    assert!(matches!(chexx::packet("2").unwrap(), Packet::Ping));
    assert!(matches!(
        chexx::packet("40{\"sid\":\"local\"}").unwrap(),
        Packet::Connected
    ));
    assert!(chexx::packet("44{\"message\":\"denied\"}").is_err());
}
#[test]
fn unrelated_casino_events_are_not_parsed_or_recorded() {
    assert!(matches!(
        chexx::packet("42[\"lastBetsCasinoBetDetails\",{\"private\":\"ignored\"}]").unwrap(),
        Packet::Other
    ));
}
#[test]
fn socketio_string_and_object_payloads_work() {
    for msg in [
        "42[\"sb_odds_change\",{\"id\":123}]",
        "42[\"sb_odds_change\",\"{\\\"id\\\":123}\"]",
    ] {
        match chexx::packet(msg).unwrap() {
            Packet::Event(name, p) => {
                assert_eq!(name, "sb_odds_change");
                assert_eq!(p["id"], 123);
            }
            _ => panic!("expected quote event"),
        }
    }
}
#[test]
fn bet_stop_immediately_clears_available_odds() {
    let mut s = state();
    s.apply(
        "sb_bet_stop",
        &json!({"id":123,"timestamp":200,"market_status":0}),
    )
    .unwrap();
    assert!(s.snapshot().odds.is_none());
    assert_eq!(s.snapshot().source_updated_ms, Some(200));
}
#[test]
fn older_delta_cannot_revive_suspended_market() {
    let mut s = state();
    s.apply(
        "sb_bet_stop",
        &json!({"id":123,"timestamp":200,"market_status":0}),
    )
    .unwrap();
    s.apply("sb_odds_change", &update(150, 1.5, 3.)).unwrap();
    assert!(s.snapshot().odds.is_none());
}
fn update(ts: u64, a: f64, b: f64) -> serde_json::Value {
    json!({"id":123,"timestamp":ts,"markets":[{"id":310858,"specifiers":"mapnr=1","status":1,"state":1,"timestamp":ts,"outcomes":[{"id":4,"odds":a,"state":1,"active":true},{"id":5,"odds":b,"state":1,"active":true}]}]})
}
#[test]
fn fresh_delta_restores_market_after_bet_stop() {
    let mut s = state();
    s.apply("sb_bet_stop", &json!({"id":123,"timestamp":200}))
        .unwrap();
    s.apply("sb_odds_change", &update(201, 1.5, 3.)).unwrap();
    assert_eq!(s.snapshot().odds, Some([1.5, 3.]));
}
#[test]
fn wrong_event_and_wrong_map_are_not_used() {
    let mut s = state();
    let mut u = update(200, 1.5, 3.);
    u["id"] = json!(999);
    assert!(!s.apply("sb_odds_change", &u).unwrap());
    u["id"] = json!(123);
    u["markets"][0]["specifiers"] = json!("mapnr=2");
    s.apply("sb_odds_change", &u).unwrap();
    assert_eq!(s.snapshot().odds, Some([1.8, 2.2]));
}
#[test]
fn missing_side_and_inactive_outcome_block_entry() {
    let mut s = state();
    let mut u = update(200, 1.5, 3.);
    u["markets"][0]["outcomes"][1]["active"] = json!(false);
    s.apply("sb_odds_change", &u).unwrap();
    assert!(s.snapshot().odds.is_none());
    u["markets"][0]["outcomes"] = json!([{"id":4,"odds":1.5}]);
    s.apply("sb_odds_change", &u).unwrap();
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn ended_fixture_clears_odds_and_older_fixture_cannot_reopen() {
    let mut s = state();
    s.apply(
        "sb_fixture_change",
        &json!({"id":123,"timestamp":200,"status":10}),
    )
    .unwrap();
    s.apply(
        "sb_fixture_change",
        &json!({"id":123,"timestamp":150,"status":1}),
    )
    .unwrap();
    assert!(!s.snapshot().live);
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn match_winner_and_map_winner_do_not_mix() {
    let mut c = settings();
    c.map_number = 0;
    let mut s = State::new(c);
    s.replace(chexx::binary::decode(FIXTURE, Some(123)).unwrap());
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn polling_below_one_second_is_not_silently_enabled() {
    let mut c = settings();
    c.poll_ms = 500;
    assert!(c.validate().is_err());
    c.poll_ms = 1000;
    assert!(c.validate().is_ok());
}
#[test]
fn changed_teams_require_resync() {
    let mut s = state();
    assert!(
        s.apply(
            "sb_fixture_change",
            &json!({"id":123,"timestamp":200,"competitors":[{"name":"Wrong"},{"name":"Beta"}]})
        )
        .is_err()
    );
}
#[test]
fn new_market_status_zero_is_respected() {
    let mut s = state();
    let mut u = update(200, 1.5, 3.);
    u["markets"][0]["status"] = json!(0);
    s.apply("sb_odds_change", &u).unwrap();
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn parser_rejects_invalid_numeric_and_unknown_packet_safely() {
    assert!(chexx::packet("42[").is_err());
    assert!(chexx::packet("0{\"pingInterval\":18446744073709551615,\"pingTimeout\":1}").is_err());
    let mut s = state();
    let mut u = update(200, 1.5, 3.);
    u["markets"][0]["outcomes"][0]["odds"] = json!(-1);
    s.apply("sb_odds_change", &u).unwrap();
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn same_numeric_market_with_extra_handicap_is_not_selected() {
    let mut s = state();
    s.replace(vec![Event {
        id: 123,
        teams: ["Alpha".into(), "Beta".into()],
        state: 1,
        status: 1,
        timestamp: 1,
        markets: vec![Market {
            id: 310858,
            specifiers: "mapnr=1|hcp=1.5".into(),
            status: 1,
            state: 1,
            timestamp: 1,
            outcomes: vec![
                Outcome {
                    id: 4,
                    odds: 1.5,
                    state: 1,
                    active: true,
                },
                Outcome {
                    id: 5,
                    odds: 3.,
                    state: 1,
                    active: true,
                },
            ],
        }],
    }]);
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn scoped_bet_stop_without_specifiers_clears_matching_map_only() {
    let mut s = state();
    s.apply(
        "sb_bet_stop",
        &json!({"id":123,"timestamp":200,"markets":[{"id":310859}]}),
    )
    .unwrap();
    assert!(s.snapshot().odds.is_some());
    s.apply(
        "sb_bet_stop",
        &json!({"id":123,"timestamp":201,"markets":[{"id":310858}]}),
    )
    .unwrap();
    assert!(s.snapshot().odds.is_none());
}
#[test]
fn bet_stop_with_specifiers_and_no_status_does_not_leave_market_open() {
    let mut s = state();
    s.apply(
        "sb_bet_stop",
        &json!({"id":123,"timestamp":200,"markets":[{"id":310858,"specifiers":"mapnr=1"}]}),
    )
    .unwrap();
    assert!(s.snapshot().odds.is_none());
}
