use cs2_arb::{
    bookmakers::{self, Quote, QuoteStatus, Settings},
    strategy::fair,
};
use std::collections::BTreeMap;
fn quote(id: &str, group: &str, p: f64, ts: u64) -> Quote {
    let odds = [1. / p, 1. / (1. - p)];
    Quote {
        source: id.into(),
        group: group.into(),
        event_id: "123".into(),
        map_number: 1,
        teams: ["Alpha".into(), "Beta".into()],
        odds: Some(odds),
        fair: fair(odds),
        source_updated_ms: Some(ts),
        observed_ms: ts,
        status: QuoteStatus::Live,
    }
}
#[test]
fn consensus_uses_fair_probabilities_and_median() {
    let mut q = BTreeMap::new();
    for (id, p) in [("pari", 0.6), ("check", 0.65), ("third", 0.9)] {
        q.insert(id.into(), quote(id, id, p, 1000));
    }
    let f = bookmakers::frame(&Settings::default(), &q, 1001, 3);
    let p = f.consensus.unwrap().fair;
    assert!((p[0] - 0.65).abs() < 1e-12);
    assert!((p[0] + p[1] - 1.).abs() < 1e-12);
}
#[test]
fn same_upstream_does_not_count_as_two_independent_books() {
    let mut q = BTreeMap::new();
    q.insert("pari".into(), quote("pari", "fonbet-line", 0.6, 1000));
    q.insert("fonbet".into(), quote("fonbet", "fonbet-line", 0.6, 1001));
    assert!(
        bookmakers::frame(&Settings::default(), &q, 1002, 2)
            .consensus
            .is_none()
    );
}
#[test]
fn stale_disconnected_and_unverified_sources_do_not_vote() {
    for status in [
        QuoteStatus::Disconnected,
        QuoteStatus::Unverified,
        QuoteStatus::Blocked,
        QuoteStatus::WrongTeams,
    ] {
        let mut q = BTreeMap::new();
        q.insert("pari".into(), quote("pari", "pari", 0.6, 1000));
        let mut bad = quote("check", "check", 0.8, 1000);
        bad.status = status;
        q.insert("check".into(), bad);
        assert!(
            bookmakers::frame(&Settings::default(), &q, 1001, 2)
                .consensus
                .is_none()
        );
    }
    let mut q = BTreeMap::new();
    q.insert("pari".into(), quote("pari", "pari", 0.6, 1));
    assert_eq!(
        bookmakers::frame(&Settings::default(), &q, 100_000, 1).sources[0].status,
        QuoteStatus::Stale
    );
}
#[test]
fn reversed_teams_reverse_odds_before_normalization() {
    let mut q = quote("check", "check", 0.7, 1);
    q.teams = ["Beta".into(), "Alpha".into()];
    let q = bookmakers::align(q, &["Alpha".into(), "Beta".into()], None);
    assert!((q.fair.unwrap()[0] - 0.3).abs() < 1e-12);
}
#[test]
fn explicit_aliases_are_checked_and_canonicalized() {
    let mut q = quote("check", "check", 0.7, 1);
    q.teams = ["NIP".into(), "M80".into()];
    let q = bookmakers::align(
        q,
        &["Ninjas in Pyjamas".into(), "M80".into()],
        Some(&["NIP".into(), "M80".into()]),
    );
    assert_eq!(q.teams[0], "Ninjas in Pyjamas");
    assert_eq!(q.status, QuoteStatus::Live);
}
#[test]
fn wrong_teams_are_excluded() {
    let mut q = quote("check", "check", 0.7, 1);
    q.teams[0] = "Unrelated".into();
    let q = bookmakers::align(q, &["Alpha".into(), "Beta".into()], None);
    assert_eq!(q.status, QuoteStatus::WrongTeams);
    assert!(q.odds.is_none() && q.fair.is_none());
}
#[test]
fn newest_quote_is_chosen_per_source_group() {
    let mut q = BTreeMap::new();
    q.insert("a".into(), quote("a", "same", 0.9, 999));
    q.insert("b".into(), quote("b", "same", 0.6, 1001));
    q.insert("c".into(), quote("c", "other", 0.6, 1000));
    assert!(
        (bookmakers::frame(&Settings::default(), &q, 1002, 3)
            .consensus
            .unwrap()
            .fair[0]
            - 0.6)
            .abs()
            < 1e-12
    );
}
#[test]
fn collector_does_not_offer_unimplemented_books_as_working_adapters() {
    let text =
        "match_id='test'\nteams=['Alpha','Beta']\n[[sources]]\nid='betboom'\nkind='betboom'\n";
    assert!(toml::from_str::<Settings>(text).is_err());
}
