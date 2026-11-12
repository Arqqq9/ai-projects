use crate::config::Trade;
use anyhow::{Result, ensure};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, str::FromStr};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Decision {
    pub side: usize,
    pub buy_cents: u32,
    pub sell_cents: u32,
    pub edge: f64,
    pub spike_pct: f64,
}
#[derive(Default)]
pub struct Strategy {
    history: [VecDeque<f64>; 2],
}
pub fn fair(k: [f64; 2]) -> Option<[f64; 2]> {
    if k.iter().any(|v| !v.is_finite() || *v <= 1.) {
        return None;
    }
    let p = [1. / k[0], 1. / k[1]];
    let s = p[0] + p[1];
    Some([p[0] / s, p[1] / s])
}
impl Strategy {
    pub fn reset(&mut self) {
        self.history.iter_mut().for_each(VecDeque::clear);
    }
    /// Called exactly once per PARI poll. Never build history from Poly-only ticks.
    pub fn observe(
        &mut self,
        k: Option<[f64; 2]>,
        asks: Option<[f64; 2]>,
        c: &Trade,
    ) -> Option<Decision> {
        let p = match k.and_then(fair) {
            Some(p) => p,
            None => {
                self.reset();
                return None;
            }
        };
        let mut best = None;
        for i in 0..2 {
            let peak = self.history[i].iter().copied().reduce(f64::max);
            if let (Some(peak), Some(asks)) = (peak, asks) {
                let spike = (p[i] / peak - 1.) * 100.;
                let ask = asks[i];
                if ask.is_finite()
                    && ask >= c.min_buy_price
                    && ask < 0.95
                    && p[i] >= c.min_buy_price
                    && spike >= c.spike_min_pct
                {
                    let buy = (ask + 0.02).min(0.99);
                    let edge = p[i] - buy;
                    let buy_cents = cents(buy);
                    let sell_cents =
                        cents((ask * (1. + spike / 100.) - 0.01).min(0.99)).max(buy_cents + 1);
                    // Reject an impossible exit instead of constructing a 100-cent order.
                    if edge >= c.min_edge
                        && sell_cents <= 99
                        && best.as_ref().is_none_or(|b: &Decision| spike > b.spike_pct)
                    {
                        best = Some(Decision {
                            side: i,
                            buy_cents,
                            sell_cents,
                            edge,
                            spike_pct: spike,
                        });
                    }
                }
            }
            self.history[i].push_back(p[i]);
            while self.history[i].len() > c.history_len {
                self.history[i].pop_front();
            }
        }
        best
    }
}
pub fn cents(p: f64) -> u32 {
    (p * 100.).round_ties_even().clamp(1., 99.) as u32
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Constraints {
    pub tick: Decimal,
    pub min_shares: Decimal,
    pub neg_risk: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Amounts {
    pub price: Decimal,
    pub shares: Decimal,
    pub collateral_micro: u64,
    pub shares_micro: u64,
}
/// Integer divisibility replaces repeated decrement/Decimal conversion in Python.
pub fn prepare(
    price_cents: u32,
    stake: Option<f64>,
    shares: Option<Decimal>,
    c: &Constraints,
    buy: bool,
) -> Result<Amounts> {
    let price = Decimal::new(price_cents as i64, 2);
    ensure!(
        c.tick > Decimal::ZERO
            && c.tick < Decimal::ONE
            && price >= c.tick
            && price <= Decimal::ONE - c.tick
            && price % c.tick == Decimal::ZERO,
        "price is off tick or out of range"
    );
    let requested = if let Some(s) = shares {
        s
    } else {
        Decimal::from_str(&stake.unwrap_or(0.).to_string())? / price
    };
    let mut units = (requested * Decimal::from(100))
        .floor()
        .to_u64()
        .ok_or_else(|| anyhow::anyhow!("invalid size"))?;
    if buy {
        // Price is in cents, shares in hundredths. Spend must have <=2dp.
        let step = 100 / gcd(price_cents as u64, 100);
        units = units / step * step;
    }
    let shares = Decimal::new(i64::try_from(units)?, 2);
    ensure!(
        shares >= c.min_shares && shares > Decimal::ZERO,
        "size below market minimum; stake will not be increased"
    );
    let shares_micro = units
        .checked_mul(10_000)
        .ok_or_else(|| anyhow::anyhow!("size overflow"))?;
    let collateral_micro = shares_micro
        .checked_mul(price_cents as u64)
        .ok_or_else(|| anyhow::anyhow!("amount overflow"))?
        / 100;
    Ok(Amounts {
        price,
        shares,
        collateral_micro,
        shares_micro,
    })
}
fn gcd(mut a: u64, mut b: u64) -> u64 {
    while b != 0 {
        (a, b) = (b, a % b)
    }
    a
}
