//! Offline CPU measurement, excluding network, exchange and disk latency.
use cs2_arb::{
    config::Trade,
    engine::ReplayEvent,
    strategy::{Constraints, Strategy, prepare},
};
use std::{hint::black_box, time::Instant};
fn main() {
    let events: Vec<ReplayEvent> = (0..600)
        .map(|i| ReplayEvent {
            odds: Some(if i % 16 == 0 { [1.5, 3.] } else { [2., 2.] }),
            asks: Some([0.4, 0.4]),
        })
        .collect();
    let c = Trade::default();
    let constraints = Constraints {
        tick: "0.01".parse().unwrap(),
        min_shares: "5".parse().unwrap(),
        neg_risk: false,
    };
    let mut latency = Vec::with_capacity(600_000);
    let started = Instant::now();
    let mut signals = 0;
    for _ in 0..1000 {
        let mut s = Strategy::default();
        for e in &events {
            let t = Instant::now();
            if let Some(d) = s.observe(black_box(e.odds), black_box(e.asks), &c) {
                black_box(prepare(d.buy_cents, Some(5.), None, &constraints, true).unwrap());
                signals += 1;
            }
            latency.push(t.elapsed().as_nanos() as u64);
        }
    }
    let elapsed = started.elapsed();
    latency.sort_unstable();
    let n = latency.len();
    println!(
        "events={n} signals={signals} elapsed_ms={} events_per_sec={:.0} p50_ns={} p95_ns={} p99_ns={}",
        elapsed.as_millis(),
        n as f64 / elapsed.as_secs_f64(),
        latency[n / 2],
        latency[n * 95 / 100],
        latency[n * 99 / 100]
    );
}
