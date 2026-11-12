"""Regenerate golden decisions using the original Python pure strategy."""
import json
import random
from pathlib import Path
from python_strategy import SimpleNamespace, asdict, deque, decide_buy_sell, fair_odds_no_margin
rng = random.Random(4317)
history = [deque(maxlen=15), deque(maxlen=15)]
rows = []
for _ in range(600):
    # Include asymmetric odds, large moves and missing Poly quotes. Blocked-feed
    # resets are intentional Rust fixes covered separately, not golden parity.
    odds = [round(rng.uniform(1.05, 8), 3), round(rng.uniform(1.05, 8), 3)]
    asks = None if rng.random() < 0.1 else [round(rng.uniform(0.14, 0.8), 2) for _ in range(2)]
    pari = SimpleNamespace(blocked=False, k1=odds[0], k2=odds[1])
    poly = SimpleNamespace(blocked=asks is None, p1_prob=asks[0] if asks else None, p2_prob=asks[1] if asks else None, token_id_1="1", token_id_2="2", team1="A", team2="B", market_slug="fixture")
    decision = decide_buy_sell(pari, poly, fair_hist_p1=history[0], fair_hist_p2=history[1], spike_min_pct=7)
    expected = None
    if decision:
        d = asdict(decision)
        expected = dict(side=int(d['token_id']) - 1, buy_cents=d['buy_fok_price_cents'], sell_cents=d['sell_price_cents'], edge=d['edge'], spike_pct=d['spike_pct'])
    rows.append(dict(odds=odds, asks=asks, expected=expected))
    fair = fair_odds_no_margin(*odds)
    history[0].append(fair.p1_pct)
    history[1].append(fair.p2_pct)
Path(__file__).resolve().parents[1].joinpath("fixtures/python-strategy.json").write_text(json.dumps(rows, separators=(",", ":")) + "\n")
