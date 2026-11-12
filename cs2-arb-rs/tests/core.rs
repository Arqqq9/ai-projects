use alloy_primitives::{Address, B256, U256};
use alloy_signer::SignerSync;
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::SolStruct;
use cs2_arb::{
    book::Book,
    config::{Config, Trade},
    execution::{Journal, Position, State, parse_status, remaining_after_fill},
    pari::PariState,
    poly::{PolySnapshot, align_tokens, apply_event},
    signing::{self, Order},
    strategy::{self, Constraints, Strategy},
};
use rust_decimal::Decimal;
use serde_json::json;
use std::{str::FromStr, time::Duration};
fn dec(s: &str) -> Decimal {
    s.parse().unwrap()
}
fn constraints() -> Constraints {
    Constraints {
        tick: dec("0.01"),
        min_shares: dec("5"),
        neg_risk: false,
    }
}
fn full() -> serde_json::Value {
    json!({"packetVersion":42,"events":[{"id":1,"team1":"Alpha","team2":"Beta","place":"live"},{"id":2,"parentId":1,"kind":102001,"place":"live"}],"customFactors":[{"e":2,"factors":[{"f":921,"v":2.0},{"f":923,"v":2.0}]}]})
}
#[test]
fn pari_delta_without_factors_preserves_valid_line() {
    let mut s = PariState::default();
    s.apply(&full(), 1, 1, true).unwrap();
    let next = s.apply(&json!({"packetVersion":43}), 1, 1, false).unwrap();
    assert_eq!(next.odds, Some([2., 2.]));
    assert_eq!(next.version, 43);
}
#[test]
fn pari_suspension_invalidates_odds() {
    let mut s = PariState::default();
    s.apply(&full(), 1, 1, true).unwrap();
    let next = s
        .apply(
            &json!({"events":[{"id":2,"parentId":1,"kind":102001,"place":"notActive"}]}),
            1,
            1,
            false,
        )
        .unwrap();
    assert!(next.odds.is_none());
}
#[test]
fn pari_removed_factors_invalidate_odds() {
    let mut s = PariState::default();
    s.apply(&full(), 1, 1, true).unwrap();
    assert!(
        s.apply(
            &json!({"customFactors":[{"e":2,"factors":[]}]}),
            1,
            1,
            false
        )
        .unwrap()
        .odds
        .is_none()
    );
}
#[test]
fn pari_full_refresh_does_not_reuse_missing_market() {
    let mut s = PariState::default();
    s.apply(&full(), 1, 1, true).unwrap();
    assert!(s.apply(&json!({"events":[{"id":1}]}), 1, 1, true).is_err());
}
#[test]
fn fair_invalid_and_normalization() {
    assert!(strategy::fair([f64::NAN, 2.]).is_none());
    assert!(strategy::fair([1., 2.]).is_none());
    let p = strategy::fair([1.5, 3.]).unwrap();
    assert!((p[0] - 2. / 3.).abs() < 1e-14);
    assert!((p[0] + p[1] - 1.).abs() < 1e-14);
}
#[test]
fn strategy_filters_recovery_flicker() {
    let mut s = Strategy::default();
    let c = Trade::default();
    assert!(s.observe(Some([2., 2.]), Some([0.45, 0.45]), &c).is_none());
    assert!(s.observe(Some([3., 1.5]), None, &c).is_none());
    assert!(s.observe(Some([2., 2.]), Some([0.45, 0.45]), &c).is_none());
}
#[test]
fn strategy_blocks_impossible_exit_and_resets_after_block() {
    let mut s = Strategy::default();
    let c = Trade::default();
    s.observe(Some([3., 1.5]), None, &c);
    assert!(s.observe(None, None, &c).is_none());
    assert!(s.observe(Some([1.5, 3.]), Some([0.5, 0.3]), &c).is_none());
}
#[test]
fn sizing_obeys_budget_tick_and_integer_amounts() {
    for cents in 14..95 {
        let a = strategy::prepare(cents, Some(5.), None, &constraints(), true)
            .unwrap_or_else(|_| panic!("price {cents}"));
        assert!(a.price * a.shares <= dec("5"));
        assert_eq!(a.collateral_micro % 10_000, 0);
        assert!(a.shares >= dec("5"));
    }
}
#[test]
fn minimum_never_increases_stake() {
    assert!(strategy::prepare(90, Some(1.), None, &constraints(), true).is_err());
}
#[test]
fn off_tick_is_rejected() {
    let mut c = constraints();
    c.tick = dec("0.1");
    assert!(strategy::prepare(33, Some(5.), None, &c, true).is_err());
}
#[test]
fn sell_size_rounds_down_and_does_not_increase_inventory() {
    let a = strategy::prepare(50, None, Some(dec("5.009")), &constraints(), false).unwrap();
    assert_eq!(a.shares, dec("5"));
    assert_eq!(a.shares_micro, 5_000_000);
}
#[test]
fn non_decimal_ticks_are_enforced() {
    let mut c = constraints();
    c.tick = dec("0.0025");
    assert!(strategy::prepare(33, Some(5.), None, &c, true).is_ok());
    c.tick = dec("0.005");
    assert!(strategy::prepare(33, Some(5.), None, &c, true).is_ok());
}
#[test]
fn websocket_array_snapshot_delta_and_zero_delete() {
    let tokens = ["1".into(), "2".into()];
    let mut s = PolySnapshot {
        active: true,
        ..Default::default()
    };
    apply_event(&mut s,&tokens,&json!([{"event_type":"book","asset_id":"1","timestamp":"100","bids":[{"price":"0.4","size":"5"}],"asks":[{"price":"0.6","size":"5"},{"price":"0.7","size":"5"}]}])).unwrap();
    apply_event(&mut s,&tokens,&json!({"event_type":"price_change","timestamp":"101","price_changes":[{"asset_id":"1","side":"SELL","price":"0.6","size":"0"}]})).unwrap();
    assert_eq!(s.books[0].ask(), Some(0.7));
    assert_eq!(s.books[0].bid(), Some(0.4));
    assert!(s.asks(Duration::from_secs(5)).is_none());
}
#[test]
fn out_of_order_delta_is_rejected() {
    let mut b = Book::default();
    b.snapshot(&json!({"timestamp":"100","bids":[],"asks":[]}))
        .unwrap();
    assert!(
        b.delta(&json!({"side":"BUY","price":"0.3","size":"5"}), 99)
            .is_err()
    );
}
#[test]
fn delta_before_snapshot_is_rejected() {
    assert!(
        Book::default()
            .delta(&json!({"side":"BUY","price":"0.3","size":"5"}), 100)
            .is_err()
    );
}
#[test]
fn crossed_and_invalid_numeric_inputs_are_rejected() {
    let mut b = Book::default();
    assert!(
        b.snapshot(&json!({"bids":[],"asks":[{"price":"NaN","size":"5"}]}))
            .is_err()
    );
    assert!(
        b.snapshot(&json!({"bids":[],"asks":[{"price":"0.5","size":"-1"}]}))
            .is_err()
    );
}
#[test]
fn team_mapping_checks_both_teams_and_reverses_tokens() {
    let row = json!({"outcomes":"[\"Beta\",\"Alpha\"]","clobTokenIds":"[\"1\",\"2\"]"});
    assert_eq!(
        align_tokens(&row, &["Alpha".into(), "Beta".into()]).unwrap(),
        ["2", "1"]
    );
    assert!(align_tokens(&row, &["Alpha".into(), "Wrong".into()]).is_err());
}
#[test]
fn websocket_market_resolution_invalidates_quotes() {
    let mut s = PolySnapshot {
        active: true,
        ..Default::default()
    };
    assert!(
        apply_event(
            &mut s,
            &["1".into(), "2".into()],
            &json!({"event_type":"market_resolved"})
        )
        .unwrap()
    );
    assert!(!s.active);
}
#[test]
fn changed_tick_requires_restart() {
    assert!(
        apply_event(
            &mut PolySnapshot::default(),
            &["1".into(), "2".into()],
            &json!({"event_type":"tick_size_change"})
        )
        .is_err()
    );
}
#[test]
fn success_flag_is_not_fill_confirmation() {
    assert!(parse_status(&json!({"success":true,"status":"matched"})).is_err());
    assert!(
        parse_status(&json!({"status":"MATCHED","original_size":"10","size_matched":"0"})).is_err()
    );
}
#[test]
fn partial_cancel_subtracts_only_confirmed_fills() {
    let s = parse_status(&json!({"status":"CANCELED","original_size":"10","size_matched":"3.25"}))
        .unwrap();
    assert_eq!(remaining_after_fill(dec("10"), &s).unwrap(), dec("6.75"));
    assert!(remaining_after_fill(dec("11"), &s).is_err());
}
#[test]
fn status_human_integer_is_not_microshares() {
    let s =
        parse_status(&json!({"status":"MATCHED","original_size":"100000","size_matched":"100000"}))
            .unwrap();
    assert_eq!(s.matched, dec("100000"));
}
#[test]
fn config_rejects_invalid_and_unsafe_identifiers() {
    let mut c = Config::default();
    c.pari.event_id = 1;
    c.poly.slug = "example".into();
    c.match_info.id = "../../bad".into();
    assert!(c.validate().is_err());
    c.match_info.id = "ok".into();
    c.trade.min_edge = f64::NAN;
    assert!(c.validate().is_err());
}
#[tokio::test]
async fn journal_is_atomic_and_lock_excludes_duplicate_process() {
    let dir = tempfile::tempdir().unwrap();
    let j = Journal::open(dir.path(), "test").unwrap();
    assert!(Journal::open(dir.path(), "test").is_err());
    let state = State {
        position: Some(Position {
            side: 0,
            remaining: dec("5"),
            sell_cents: 60,
            token: "1".into(),
        }),
        ..Default::default()
    };
    j.save(&state).await.unwrap();
    assert_eq!(
        j.load().await.unwrap().position.unwrap().remaining,
        dec("5")
    );
    drop(j);
    assert!(Journal::open(dir.path(), "test").is_ok());
}
#[test]
fn hmac_matches_official_python_vector() {
    assert_eq!(
        signing::hmac(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            "1000000",
            "test-sign",
            "/orders",
            b"{\"hash\": \"0x123\"}"
        )
        .unwrap(),
        "ZwAdJKvoYRlEKDkNMwd5BuwNNtg93kNaR_oU2HrfVvc="
    );
}
fn vector_order(sig: u8) -> Order {
    Order {
        salt: U256::from(479249096354u64),
        maker: Address::from_str("0x1111111111111111111111111111111111111111").unwrap(),
        signer: Address::from_str("0x1111111111111111111111111111111111111111").unwrap(),
        tokenId: U256::from(1234),
        makerAmount: U256::from(100000000),
        takerAmount: U256::from(50000000),
        side: 0,
        signatureType: sig,
        timestamp: U256::from(1710000000000u64),
        metadata: B256::ZERO,
        builder: B256::ZERO,
    }
}
#[test]
fn deposit_wallet_signature_matches_official_python_vector() {
    let key: PrivateKeySigner = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
        .parse()
        .unwrap();
    let exchange = "0xE111180000d2663C0091e4f400237545B87B996B"
        .parse()
        .unwrap();
    let sig = signing::sign(&vector_order(3), &key, 80002, exchange).unwrap();
    assert_eq!(sig, include_str!("fixtures/poly1271-signature.txt").trim());
}
#[test]
fn eoa_signature_recovers_signer() {
    let key: PrivateKeySigner = "ac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
        .parse()
        .unwrap();
    let mut order = vector_order(0);
    order.signer = key.address();
    order.maker = key.address();
    let exchange = "0xE111180000d2663C0091e4f400237545B87B996B"
        .parse()
        .unwrap();
    let hash = order.eip712_signing_hash(&signing::domain(137, exchange));
    let sig = key.sign_hash_sync(&hash).unwrap();
    assert_eq!(
        sig.recover_address_from_prehash(&hash).unwrap(),
        key.address()
    );
    assert_eq!(
        signing::sign(&order, &key, 137, exchange).unwrap(),
        format!("0x{}", hex::encode(sig.as_bytes()))
    );
}
#[test]
fn python_strategy_golden_replay() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/python-strategy.json")).unwrap();
    let mut s = Strategy::default();
    let c = Trade {
        spike_min_pct: 7.,
        ..Default::default()
    };
    for row in fixture.as_array().unwrap() {
        let odds: Option<[f64; 2]> = serde_json::from_value(row["odds"].clone()).unwrap();
        let asks: Option<[f64; 2]> = serde_json::from_value(row["asks"].clone()).unwrap();
        let result = s.observe(odds, asks, &c);
        let expected: Option<strategy::Decision> =
            serde_json::from_value(row["expected"].clone()).unwrap();
        match (result, expected) {
            (None, None) => {}
            (Some(a), Some(b)) => {
                assert_eq!(
                    (a.side, a.buy_cents, a.sell_cents),
                    (b.side, b.buy_cents, b.sell_cents)
                );
                assert!((a.edge - b.edge).abs() < 1e-12);
                assert!((a.spike_pct - b.spike_pct).abs() < 1e-10);
            }
            r => panic!("parity mismatch {r:?} on {row}"),
        }
    }
}
#[test]
fn legacy_manifest_loads_defaults_and_bo1() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("matches.toml");
    std::fs::write(&path,"[defaults]\nstake_usd=5.0\npoll_interval_sec=0.15\n[[match]]\nid='alpha-beta'\npari_event_id=123\npari_url='https://pari.ru/esports/1/123'\npoly_slug='cs2-alpha-beta-2026-11-12'\nformat='bo1'\n").unwrap();
    let c = cs2_arb::config::load_many(&path).unwrap();
    assert_eq!(c.len(), 1);
    assert_eq!(c[0].pari.map_number, 0);
    assert_eq!(c[0].poly.map_number, 0);
    assert_eq!(c[0].trade.stake_usd, 5.);
}
#[test]
fn old_exchange_timestamp_is_not_fresh() {
    let mut b = Book::default();
    b.snapshot(&json!({"timestamp":"100","bids":[],"asks":[{"price":"0.5","size":"5"}]}))
        .unwrap();
    assert!(!b.fresh(Duration::from_secs(3)));
}
#[test]
fn crossed_book_is_not_tradable() {
    let mut b = Book::default();
    b.snapshot(&json!({"timestamp":cs2_arb::http::now_ms().to_string(),"bids":[{"price":"0.6","size":"5"}],"asks":[{"price":"0.5","size":"5"}]})).unwrap();
    assert!(!b.fresh(Duration::from_secs(3)));
}
#[tokio::test]
async fn invalid_state_json_is_not_silently_discarded() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("test.json"), "broken").unwrap();
    let j = Journal::open(dir.path(), "test").unwrap();
    assert!(j.load().await.is_err());
}
#[test]
fn pari_sparse_event_delta_applies_suspension_by_id() {
    let mut s = PariState::default();
    s.apply(&full(), 1, 1, true).unwrap();
    let next = s
        .apply(
            &json!({"events":[{"id":2,"place":"notActive"},{"id":1,"score":"0:0"}]}),
            1,
            1,
            false,
        )
        .unwrap();
    assert!(next.odds.is_none());
    assert_eq!(next.teams, ["Alpha", "Beta"]);
}
