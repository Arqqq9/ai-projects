# Validation record

Validated in the managed Linux workspace on 2026-11-12 with Rust 1.99.1.
No real orders were submitted and no credentials from the uploaded archive were
loaded. Network integration tests used local HTTP/WebSocket servers.

- `cargo test --locked`: 43 tests (33 core, 6 execution faults/recovery, 4 transport
  and complete monitoring-pipeline tests).
- `cargo clippy --locked --all-targets -- -D warnings`.
- `cargo fmt --check`.
- `cargo build --locked --release`.
- CLI config validation and offline replay smoke checks. Replay produced the
  expected team-1 signal: buy 47 cents, sell 59 cents, spike 33.333333%.
- 600-event golden fixture agrees with the original Python strategy. The fixture
  can be regenerated using Python's standard library without importing account,
  transactor or network code.
- Official upstream ERC-1271 and HMAC fixtures match byte-for-byte. EOA signatures
  recover the expected signer.
- Mock scenarios cover partial GTC fills followed by cancel/FOK for only the
  remainder, uncertain POST reconciliation, no duplicate buy, explicit rejection,
  recovery of a pending buy and preservation of unresolved intent.
- The complete monitor test checks repeated PARI polling, market resolution,
  live local WS data, shutdown and CSV flush; all HTTP routes must be read-only.
  This test detected and fixed the shutdown channel-close race before publication.

One offline **CPU-only** release measurement (`bench_pipeline`):

```text
events=600000 signals=38000 elapsed_ms=66 events_per_sec=9048188 p50_ns=50 p95_ns=290 p99_ns=300
```

This synthetic strategy/sizing loop excludes network, exchange, disk, feed
parsing and signing. It is not an end-to-end speed comparison with Python and is
not a throughput guarantee. Real exchange/account compatibility and end-to-end
latency remain unmeasured; the live flag was not exercised against an exchange.

## Check/Chexx parser and multi-bookmaker collector

Added a native, bounds-checked FlatBuffer snapshot reader and Socket.IO/Engine.IO
client. The checked-in 581-byte binary fixture is synthetic; no downloaded site
JavaScript, account tokens or customer betting messages are included.

- Full suite after this addition: 75 tests (43 existing, 21 Chexx parsing/state,
  8 aggregation/mapping, 3 new transport/rate-limit/multi-source tests).
- The multi-source integration test runs PARI and Chexx together against local
  read-only feeds and verifies a two-group consensus, nominal one-second output
  and final invalidation. No trading endpoints are present in these mocks.
- Snapshot loading races are covered: streamed price changes and ping/pong are
  processed while the HTTP snapshot is blocked; the newest quote survives loading.
- 429 `Retry-After`, scoped/global bet stops, reordered markets, unavailable
  outcomes, reversed team order and malformed/truncated FlatBuffers are covered.
- Native Rust guest-source smoke test: a public CS2 event was collected for
  20 seconds; 21 frames were written, 18 with candidate odds. Inter-frame gaps
  were 999–1005 ms (median 1000 ms), including initial/final lifecycle frames.
- A second 45-second native smoke test completed successfully with 46 frames,
  42 containing candidate odds and the expected periodic resnapshot. The selected
  price did not change during these short samples, so these tests establish
  connectivity and publishing cadence, not a guaranteed rate of new bookmaker
  prices or any lead over Polymarket.
- A preceding guest WebSocket diagnostic observed actual CS2 odds-change events;
  market names from the separate metadata API returned HTTP 403 (1010). The parser
  does not bypass that response: market/outcome mapping stays unverified by
  default and cannot vote in consensus until explicitly confirmed by an operator.

HTTP test: 10 successful full desktop-snapshot requests, approximately 8 MB each,
with observed response times 0.33–1.86 seconds. No published maximum request rate
was established. The recommended mode uses push updates and a one-second local
publication timer, rather than claiming a guaranteed 1 Hz full-HTTP refresh.
`collect` remains read-only; `run` continues to use the original PARI strategy.

Final release/desktop smoke check: 22 frames in 20 seconds, 18 with
candidate odds; regular candidate-frame gaps 999–1001 ms (median
1000 ms). The final disconnected frame is an additional lifecycle
notification and is not paced by the publishing timer. No new selected price
was observed during this short check.


## Winline and Fonbet (2026-11-13)

Full suite: 84 tests passed. `cargo fmt --check`, strict Clippy for all targets
and the locked release build passed.

- Native Winline guest WebSocket smoke test completed initialization: 113 sports,
  853 market entries, 95 live events and 1,751 live lines in a 10-second sample.
  This proves transport and binary decoding, not the semantic mapping of a
  particular CS2 map market.
- Fonbet international (`fonbet.com`, scope 3100) full event request returned a
  real live two-way quote. A native read-only collector smoke test wrote 14
  lifecycle/publishing frames over 12 seconds and received 12 successful event
  snapshots, including odds 1.90 / 1.80. Requests sometimes took longer than one
  second; no guaranteed 1 Hz rate of newly fetched prices is claimed.
- 9 new tests cover actual public feed fixtures, wrong-map selection, blocked and
  partial-blocked events, missing prices, incomplete snapshots, malformed frames,
  guest WS initialization/disconnection, explicit region parameters and HTTP
  failure invalidation. These fixtures contain public sports data only.
- BetBoom HTML returned a Qrator challenge. No usable quote channel or parser
  was established, and no challenge was bypassed. BetsCSGO remains unidentified
  with certainty and has no adapter.
- No orders were sent. Neither new source is wired into the trading engine.
