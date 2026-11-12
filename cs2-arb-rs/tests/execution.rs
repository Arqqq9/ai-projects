//! Fault injection against the real execution worker. No exchange calls.
use anyhow::Result;
use async_trait::async_trait;
use cs2_arb::{
    book::Book,
    config::Trade,
    execution::{
        self, Broker, Journal, Kind, Pending, Position, Signal, Signed, State, Status, Submission,
    },
    poly::{Market, PolySnapshot},
    strategy::{Amounts, Constraints, Decision},
};
use rust_decimal::Decimal;
use serde_json::json;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
fn d(s: &str) -> Decimal {
    s.parse().unwrap()
}
struct Mock {
    statuses: Mutex<VecDeque<Status>>,
    built: Mutex<Vec<(Kind, Decimal)>>,
    submissions: Mutex<VecDeque<Submission>>,
    canceled: Mutex<Vec<String>>,
}
impl Mock {
    fn new(statuses: Vec<Status>, submissions: Vec<Submission>) -> Self {
        Self {
            statuses: Mutex::new(statuses.into()),
            built: Mutex::new(vec![]),
            submissions: Mutex::new(submissions.into()),
            canceled: Mutex::new(vec![]),
        }
    }
}
#[async_trait]
impl Broker for Mock {
    fn build(&self, _: &str, a: &Amounts, _: bool, kind: Kind) -> Result<Signed> {
        let mut log = self.built.lock().unwrap();
        log.push((kind, a.shares));
        Ok(Signed {
            id: format!("0x{:x}", log.len()),
            body: json!({}),
        })
    }
    async fn submit(&self, s: &Signed) -> Result<Submission> {
        Ok(self
            .submissions
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Submission::Accepted(s.id.clone())))
    }
    async fn status(&self, _: &str) -> Result<Option<Status>> {
        Ok(self.statuses.lock().unwrap().pop_front())
    }
    async fn cancel(&self, id: &str) -> Result<()> {
        self.canceled.lock().unwrap().push(id.into());
        Ok(())
    }
}
fn status(original: &str, matched: &str, terminal: bool) -> Status {
    Status {
        original: d(original),
        matched: d(matched),
        terminal,
        filled: terminal && original == matched,
    }
}
fn market() -> Market {
    let c = Constraints {
        tick: d("0.01"),
        min_shares: d("5"),
        neg_risk: false,
    };
    Market {
        slug: "test".into(),
        tokens: ["1".into(), "2".into()],
        constraints: [c.clone(), c],
    }
}
fn quotes() -> PolySnapshot {
    let mut a = Book::default();
    a.snapshot(&json!({"timestamp":cs2_arb::http::now_ms().to_string(),"bids":[{"price":"0.47","size":"100"}],"asks":[{"price":"0.48","size":"100"}]})).unwrap();
    PolySnapshot {
        active: true,
        books: [a.clone(), a],
        ..Default::default()
    }
}
async fn complete(mock: Arc<Mock>, timeout: u64, initial: Option<State>, signal: bool) -> State {
    let dir = tempfile::tempdir().unwrap();
    if let Some(state) = initial {
        let j = Journal::open(dir.path(), "test").unwrap();
        j.save(&state).await.unwrap();
    }
    let c = Trade {
        state_dir: dir.path().into(),
        order_poll_ms: 1,
        sell_timeout_sec: timeout,
        ..Default::default()
    };
    let (tx, rx) = mpsc::channel(1);
    let (_qt, qr) = watch::channel(quotes());
    let (busy, mut br) = watch::channel(true);
    let stop = CancellationToken::new();
    let job = tokio::spawn(execution::worker(
        mock,
        c,
        market(),
        "test".into(),
        execution::WorkerChannels {
            signals: rx,
            quotes: qr,
            busy,
            stop: stop.clone(),
        },
    ));
    if signal {
        tx.send(Signal {
            decision: Decision {
                side: 0,
                buy_cents: 50,
                sell_cents: 60,
                edge: 0.1,
                spike_pct: 20.,
            },
            pari_received: Instant::now(),
        })
        .await
        .unwrap();
    }
    // Wait for the initial recovery and, when requested, the completed trade.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            br.changed().await.unwrap();
            if !*br.borrow_and_update() {
                let path = dir.path().join("test.json");
                if let Ok(bytes) = tokio::fs::read(path).await {
                    let state: State = serde_json::from_slice(&bytes).unwrap();
                    if state.position.is_none() && state.pending.is_none() {
                        break;
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    stop.cancel();
    job.await.unwrap().unwrap();
    let journal = Journal::open(dir.path(), "test").unwrap();
    journal.load().await.unwrap()
}
#[tokio::test]
async fn confirmed_buy_then_sell_closes_position() {
    let mock = Arc::new(Mock::new(
        vec![
            status("10", "10", true),
            status("10", "0", false),
            status("10", "10", true),
        ],
        vec![],
    ));
    let state = complete(Arc::clone(&mock), 60, None, true).await;
    assert!(state.position.is_none());
    assert_eq!(
        *mock.built.lock().unwrap(),
        vec![(Kind::Buy, d("10")), (Kind::Sell, d("10"))]
    );
}
#[tokio::test]
async fn timeout_post_is_reconciled_without_duplicate_buy() {
    let mock = Arc::new(Mock::new(
        vec![
            status("10", "10", true),
            status("10", "0", false),
            status("10", "10", true),
        ],
        vec![Submission::Uncertain],
    ));
    complete(Arc::clone(&mock), 60, None, true).await;
    assert_eq!(
        mock.built
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| *k == Kind::Buy)
            .count(),
        1
    );
}
#[tokio::test]
async fn partial_sell_cancel_then_exit_only_remaining() {
    let mock = Arc::new(Mock::new(
        vec![
            status("10", "10", true),
            status("10", "0", false),
            status("10", "3", false),
            status("10", "3", true),
            status("7", "7", true),
        ],
        vec![],
    ));
    complete(Arc::clone(&mock), 0, None, true).await;
    assert_eq!(
        mock.built.lock().unwrap().last(),
        Some(&(Kind::Exit, d("7")))
    );
    assert_eq!(mock.canceled.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn recover_pending_buy_never_resubmits_it() {
    let initial = State {
        position: Some(Position {
            side: 0,
            remaining: d("10"),
            sell_cents: 60,
            token: "1".into(),
        }),
        pending: Some(Pending {
            id: "0xabc".into(),
            kind: Kind::Buy,
            submitted_size: d("10"),
        }),
        market_slug: "test".into(),
        ..Default::default()
    };
    let mock = Arc::new(Mock::new(
        vec![
            status("10", "10", true),
            status("10", "0", false),
            status("10", "10", true),
        ],
        vec![],
    ));
    complete(Arc::clone(&mock), 60, Some(initial), false).await;
    assert!(
        mock.built
            .lock()
            .unwrap()
            .iter()
            .all(|(k, _)| *k != Kind::Buy)
    );
}
#[tokio::test]
async fn rejected_buy_clears_intent_and_does_not_sell() {
    let dir = tempfile::tempdir().unwrap();
    let c = Trade {
        state_dir: dir.path().into(),
        ..Default::default()
    };
    let mock = Arc::new(Mock::new(vec![], vec![Submission::Rejected]));
    let (tx, rx) = mpsc::channel(1);
    let (_q, qr) = watch::channel(quotes());
    let (busy, mut br) = watch::channel(true);
    let stop = CancellationToken::new();
    let job = tokio::spawn(execution::worker(
        mock.clone(),
        c,
        market(),
        "test".into(),
        execution::WorkerChannels {
            signals: rx,
            quotes: qr,
            busy,
            stop: stop.clone(),
        },
    ));
    tx.send(Signal {
        decision: Decision {
            side: 0,
            buy_cents: 50,
            sell_cents: 60,
            edge: 0.1,
            spike_pct: 20.,
        },
        pari_received: Instant::now(),
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            br.changed().await.unwrap();
            let path = dir.path().join("test.json");
            if tokio::fs::try_exists(path).await.unwrap() && !*br.borrow() {
                break;
            }
        }
    })
    .await
    .unwrap();
    stop.cancel();
    job.await.unwrap().unwrap();
    let j = Journal::open(dir.path(), "test").unwrap();
    assert!(j.load().await.unwrap().position.is_none());
    assert_eq!(mock.built.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn unknown_post_keeps_intent_and_halts_instead_of_retry() {
    let dir = tempfile::tempdir().unwrap();
    let c = Trade {
        state_dir: dir.path().into(),
        ..Default::default()
    };
    let mock = Arc::new(Mock::new(vec![], vec![Submission::Uncertain]));
    let (tx, rx) = mpsc::channel(1);
    let (_q, qr) = watch::channel(quotes());
    let (busy, _) = watch::channel(true);
    let stop = CancellationToken::new();
    let job = tokio::spawn(execution::worker(
        mock.clone(),
        c,
        market(),
        "test".into(),
        execution::WorkerChannels {
            signals: rx,
            quotes: qr,
            busy,
            stop,
        },
    ));
    tx.send(Signal {
        decision: Decision {
            side: 0,
            buy_cents: 50,
            sell_cents: 60,
            edge: 0.1,
            spike_pct: 20.,
        },
        pari_received: Instant::now(),
    })
    .await
    .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(20), job)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err());
    let j = Journal::open(dir.path(), "test").unwrap();
    assert!(j.load().await.unwrap().pending.is_some());
    assert_eq!(mock.built.lock().unwrap().len(), 1);
}
