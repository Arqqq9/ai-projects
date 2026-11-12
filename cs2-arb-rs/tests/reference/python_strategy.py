"""Pure reference functions extracted from the supplied Python archive.
Used ONLY to generate cross-language golden tests; no network or credentials.
"""
from __future__ import annotations
from dataclasses import dataclass, asdict
from collections import deque
from types import SimpleNamespace
BUY_FOK_SLIPPAGE=0.02
SELL_SPIKE_DISCOUNT=0.01
MIN_BUY_PRICE=0.14
FAIR_HISTORY_MIN=0.5
@dataclass
class FairOdds:
    """De-vigged line: fair decimal odds + fair win % (implied probs sum to 100%)."""
    k1: float
    k2: float
    p1_pct: float
    p2_pct: float
    margin_pct: float

def fair_odds_no_margin(k1: float, k2: float) -> FairOdds:
    """
    Fair coefficients as if the book had ~0% margin.

    Method: normalize 1/k1 and 1/k2 to sum to 1, then fair_k = 1 / fair_p.
    Equivalent to fair_k1 = k1 * (1/k1 + 1/k2).
    """
    if k1 <= 1.0 or k2 <= 1.0:
        return FairOdds(0.0, 0.0, 0.0, 0.0, 0.0)
    raw1 = 1.0 / k1
    raw2 = 1.0 / k2
    total = raw1 + raw2
    if total <= 0:
        return FairOdds(0.0, 0.0, 0.0, 0.0, 0.0)
    p1 = raw1 / total
    p2 = raw2 / total
    return FairOdds(k1=1.0 / p1, k2=1.0 / p2, p1_pct=100.0 * p1, p2_pct=100.0 * p2, margin_pct=100.0 * (total - 1.0))

@dataclass(frozen=True)
class TradeDecision:
    """PARI fair spike → buy FOK at Poly ask, sell GTC at new PARI fair."""
    token_id: str
    buy_fok_price_cents: int
    sell_price_cents: int
    edge: float
    spike_pct: float
    market_slug: str
    team_label: str

def _price_cents(prob: float) -> int:
    return max(1, min(99, int(round(prob * 100))))

def _fair_spike_vs_recent_peak(current_pct: float, history: deque[float]) -> float | None:
    """
    Relative change vs max fair % in recent polls (excludes current).

    Recovery after a one-tick dip (12→9→12) won't spike vs peak already in history.
    """
    if len(history) < FAIR_HISTORY_MIN:
        return None
    peak = max(history)
    if peak <= 0:
        return None
    return (current_pct / peak - 1.0) * 100.0

def decide_buy_sell(pari: PariMap1Snapshot, poly: PolyMapSnapshot, *, fair_hist_p1: deque[float], fair_hist_p2: deque[float], spike_min_pct: float=10.0, min_edge: float=0.0, min_buy_price: float=MIN_BUY_PRICE) -> TradeDecision | None:
    """
    PARI fair spike → buy spiked team on Poly, sell at new PARI fair.

    1. Compare current de-vig fair % to recent peak (not only previous poll).
    2. If either team rose >= spike_min_pct (relative), pick the larger rise.
    3. Skip if fair or Poly ask below min_buy_price (no longshot buys).
    4. buy_fok = Poly ask + 0.02 (FOK); sell_gtc = Poly ask * (1 + spike%/100) - 0.01.
    """
    if pari.blocked or poly.blocked:
        return None
    if not pari.k1 or not pari.k2:
        return None
    if not poly.p1_prob or not poly.p2_prob:
        return None
    if not poly.token_id_1 or not poly.token_id_2:
        return None
    fair = fair_odds_no_margin(float(pari.k1), float(pari.k2))
    if fair.p1_pct <= 0 or fair.p2_pct <= 0:
        return None
    spikes: list[tuple[float, int]] = []
    s1 = _fair_spike_vs_recent_peak(fair.p1_pct, fair_hist_p1)
    s2 = _fair_spike_vs_recent_peak(fair.p2_pct, fair_hist_p2)
    if s1 is not None and s1 >= spike_min_pct:
        spikes.append((s1, 1))
    if s2 is not None and s2 >= spike_min_pct:
        spikes.append((s2, 2))
    if not spikes:
        return None
    spike_pct, team_idx = max(spikes, key=lambda x: x[0])
    if team_idx == 1:
        fair_prob = fair.p1_pct / 100.0
        ask = float(poly.p1_prob)
        token_id = poly.token_id_1
        team_label = poly.team1
    else:
        fair_prob = fair.p2_pct / 100.0
        ask = float(poly.p2_prob)
        token_id = poly.token_id_2
        team_label = poly.team2
    if fair_prob < min_buy_price or ask < min_buy_price:
        return None
    buy_prob = min(0.99, ask + BUY_FOK_SLIPPAGE)
    if buy_prob < min_buy_price:
        return None
    edge = fair_prob - buy_prob
    if edge < min_edge:
        return None
    buy_c = _price_cents(buy_prob)
    sell_prob = min(0.99, ask * (1.0 + spike_pct / 100.0) - SELL_SPIKE_DISCOUNT)
    sell_c = max(buy_c + 1, _price_cents(sell_prob))
    return TradeDecision(token_id=token_id, buy_fok_price_cents=buy_c, sell_price_cents=sell_c, edge=edge, spike_pct=spike_pct, market_slug=poly.market_slug, team_label=team_label)
