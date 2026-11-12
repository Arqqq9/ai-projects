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
