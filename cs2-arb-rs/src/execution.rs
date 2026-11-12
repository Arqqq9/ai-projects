use crate::{
    config::Trade,
    http::{client, json, now_ms},
    poly::{Market, PolySnapshot},
    signing,
    strategy::{Amounts, Decision, prepare},
};
use alloy_primitives::{Address, B256, U256};
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::SolStruct;
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use fs2::FileExt;
use reqwest::Method;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json as value};
use std::{
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, watch},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Kind {
    Buy,
    Sell,
    Exit,
}
#[derive(Clone, Debug)]
pub struct Signed {
    pub id: String,
    pub body: Value,
}
#[derive(Clone, Debug)]
pub enum Submission {
    Accepted(String),
    Rejected,
    Settlement,
    Uncertain,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
    pub matched: Decimal,
    pub original: Decimal,
    pub terminal: bool,
    pub filled: bool,
}
pub fn parse_status(v: &Value) -> Result<Status> {
    let v = v.get("order").unwrap_or(v);
    let read = |key: &str| -> Result<Decimal> {
        let x = v.get(key).context("order size field missing")?;
        Decimal::from_str(
            &x.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| x.to_string()),
        )
        .context("invalid order size")
    };
    let matched = read("size_matched")?;
    let original = read("original_size")?;
    ensure!(
        matched >= Decimal::ZERO && original > Decimal::ZERO && matched <= original,
        "inconsistent filled size"
    );
    let status = v["status"]
        .as_str()
        .unwrap_or("")
        .to_ascii_uppercase()
        .replace("ORDER_STATUS_", "");
    ensure!(
        matches!(
            status.as_str(),
            "LIVE"
                | "OPEN"
                | "MATCHED"
                | "FILLED"
                | "CANCELED"
                | "CANCELLED"
                | "EXPIRED"
                | "DELAYED"
                | "UNMATCHED"
        ),
        "unknown order status"
    );
    let filled = matches!(status.as_str(), "MATCHED" | "FILLED");
    ensure!(
        !filled || matched == original,
        "filled order has inconsistent matched size"
    );
    Ok(Status {
        matched,
        original,
        terminal: filled
            || matches!(
                status.as_str(),
                "CANCELED" | "CANCELLED" | "EXPIRED" | "UNMATCHED"
            ),
        filled,
    })
}
#[async_trait]
pub trait Broker: Send + Sync {
    fn build(&self, token: &str, amounts: &Amounts, neg_risk: bool, kind: Kind) -> Result<Signed>;
    async fn submit(&self, order: &Signed) -> Result<Submission>;
    async fn status(&self, id: &str) -> Result<Option<Status>>;
    async fn cancel(&self, id: &str) -> Result<()>;
}
/// Secrets deliberately do not implement Debug or Serialize.
pub struct Clob {
    http: reqwest::Client,
    base: String,
    key: PrivateKeySigner,
    maker: Address,
    signature_type: u8,
    chain: u64,
    api_key: String,
    secret: String,
    passphrase: String,
    clock_offset: i64,
}
impl Clob {
    pub async fn from_env(base: &str) -> Result<Self> {
        let env = |name: &str| -> Result<String> {
            let value = std::env::var(name).with_context(|| format!("missing {name}"))?;
            ensure!(!value.trim().is_empty(), "empty {name}");
            Ok(value)
        };
        let key = PrivateKeySigner::from_str(env("POLYMARKET_PRIVATE_KEY")?.trim())
            .map_err(|_| anyhow::anyhow!("invalid POLYMARKET_PRIVATE_KEY"))?;
        let signature_type = std::env::var("POLYMARKET_SIGNATURE_TYPE")
            .unwrap_or_else(|_| "0".into())
            .parse::<u8>()?;
        ensure!(signature_type <= 3, "unsupported signature type");
        let maker = match std::env::var("POLYMARKET_FUNDER")
            .ok()
            .filter(|s| !s.is_empty())
        {
            Some(s) => Address::from_str(&s)?,
            None => {
                ensure!(
                    signature_type == 0,
                    "proxy/deposit wallets require POLYMARKET_FUNDER"
                );
                key.address()
            }
        };
        ensure!(
            signature_type != 0 || maker == key.address(),
            "EOA funder must match signer"
        );
        if let Some(address) = std::env::var("POLYMARKET_ADDRESS")
            .ok()
            .filter(|s| !s.trim().is_empty())
        {
            ensure!(
                Address::from_str(&address)? == key.address(),
                "POLYMARKET_ADDRESS does not match signing key"
            );
        }
        let chain = std::env::var("POLYMARKET_CHAIN_ID")
            .unwrap_or_else(|_| "137".into())
            .parse()?;
        ensure!(chain == 137 || chain == 80002, "unsupported chain");
        let proxy = std::env::var("PROXY_IP")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| crate::pari::normalize_proxy(&s))
            .transpose()?;
        let http = client(5000, proxy.as_deref())?;
        let version = json(http.get(format!("{base}/version")).send().await?).await?;
        ensure!(
            version["version"].as_u64() == Some(2),
            "server must explicitly report CLOB version 2"
        );
        let time = json(http.get(format!("{base}/time")).send().await?).await?;
        let server = crate::http::number(&time).context("invalid CLOB server time")? as i64;
        let clock_offset = server - (now_ms() / 1000) as i64;
        ensure!(
            clock_offset.abs() < 60,
            "local clock differs from server by >=60 seconds"
        );
        let secret = env("POLYMARKET_API_SECRET")?;
        signing::hmac(&secret, "0", "GET", "/", b"")?;
        Ok(Self {
            http,
            base: base.trim_end_matches('/').into(),
            key,
            maker,
            signature_type,
            chain,
            api_key: env("POLYMARKET_API_KEY")?,
            secret,
            passphrase: std::env::var("POLYMARKET_PASSPHRASE")
                .or_else(|_| env("POLYMARKET_API_PASSPHRASE"))?,
            clock_offset,
        })
    }
    fn request(&self, method: Method, path: &str, body: &[u8]) -> Result<reqwest::RequestBuilder> {
        let ts = ((now_ms() / 1000) as i64 + self.clock_offset).to_string();
        let hmac = signing::hmac(&self.secret, &ts, method.as_str(), path, body)?;
        Ok(self
            .http
            .request(method, format!("{}{path}", self.base))
            .header("POLY_ADDRESS", self.key.address().to_checksum(None))
            .header("POLY_SIGNATURE", hmac)
            .header("POLY_TIMESTAMP", ts)
            .header("POLY_API_KEY", &self.api_key)
            .header("POLY_PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body.to_vec()))
    }
}
#[async_trait]
impl Broker for Clob {
    fn build(&self, token: &str, amounts: &Amounts, neg_risk: bool, kind: Kind) -> Result<Signed> {
        let exchange = Address::from_str(if neg_risk {
            "0xe2222d279d744050d28e00520010520000310F59"
        } else {
            "0xE111180000d2663C0091e4f400237545B87B996B"
        })?;
        let buy = kind == Kind::Buy;
        let order = signing::Order {
            salt: U256::from(rand::random::<u64>() & ((1u64 << 53) - 1)),
            maker: self.maker,
            signer: if self.signature_type == 3 {
                self.maker
            } else {
                self.key.address()
            },
            tokenId: U256::from_str(token)?,
            makerAmount: U256::from(if buy {
                amounts.collateral_micro
            } else {
                amounts.shares_micro
            }),
            takerAmount: U256::from(if buy {
                amounts.shares_micro
            } else {
                amounts.collateral_micro
            }),
            side: if buy { 0 } else { 1 },
            signatureType: self.signature_type,
            timestamp: U256::from(now_ms()),
            metadata: B256::ZERO,
            builder: B256::ZERO,
        };
        let signature = signing::sign(&order, &self.key, self.chain, exchange)?;
        let id = order
            .eip712_signing_hash(&signing::domain(self.chain, exchange))
            .to_string();
        let body = value!({"order":{"salt":order.salt.to::<u64>(),"maker":order.maker.to_checksum(None),"signer":order.signer.to_checksum(None),"tokenId":order.tokenId.to_string(),"makerAmount":order.makerAmount.to_string(),"takerAmount":order.takerAmount.to_string(),"side":if buy{"BUY"}else{"SELL"},"expiration":"0","signatureType":self.signature_type,"timestamp":order.timestamp.to_string(),"metadata":B256::ZERO.to_string(),"builder":B256::ZERO.to_string(),"signature":signature},"owner":self.api_key,"orderType":if kind==Kind::Sell{"GTC"}else{"FOK"},"deferExec":false,"postOnly":false});
        Ok(Signed { id, body })
    }
    async fn submit(&self, order: &Signed) -> Result<Submission> {
        let body = serde_json::to_vec(&order.body)?;
        let resp = match self.request(Method::POST, "/order", &body)?.send().await {
            Ok(r) => r,
            Err(_) => return Ok(Submission::Uncertain),
        };
        let status = resp.status();
        if status.is_server_error() || status.as_u16() == 408 {
            return Ok(Submission::Uncertain);
        }
        let v: Value = match resp.json().await {
            Ok(v) => v,
            Err(_) => return Ok(Submission::Uncertain),
        };
        if status.is_success() && v["success"].as_bool() == Some(true) {
            return Ok(Submission::Accepted(
                v["orderID"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&order.id)
                    .into(),
            ));
        }
        let error = v["errorMsg"]
            .as_str()
            .or_else(|| v["error"].as_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if status.as_u16() == 400 || (status.is_success() && v["success"].as_bool() == Some(false))
        {
            if error.contains("balance") || error.contains("allowance") {
                return Ok(Submission::Settlement);
            }
            return Ok(Submission::Rejected);
        }
        // Unknown responses stay in the journal for reconciliation, never blind resubmission.
        Ok(Submission::Uncertain)
    }
    async fn status(&self, id: &str) -> Result<Option<Status>> {
        ensure!(
            id.chars().all(|c| c.is_ascii_hexdigit() || c == 'x'),
            "invalid order ID"
        );
        let resp = self
            .request(Method::GET, &format!("/data/order/{id}"), b"")?
            .send()
            .await?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Ok(Some(parse_status(&json(resp).await?)?))
    }
    async fn cancel(&self, id: &str) -> Result<()> {
        let body = serde_json::to_vec(&value!({"orderID":id}))?;
        let v = json(
            self.request(Method::DELETE, "/order", &body)?
                .send()
                .await?,
        )
        .await?;
        ensure!(
            v["canceled"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|i| i.as_str() == Some(id))),
            "cancellation not acknowledged; reconcile before another sell"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Position {
    pub side: usize,
    pub remaining: Decimal,
    pub sell_cents: u32,
    pub token: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pending {
    pub id: String,
    pub kind: Kind,
    pub submitted_size: Decimal,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct State {
    pub position: Option<Position>,
    pub pending: Option<Pending>,
    pub sell_id: Option<String>,
    pub sell_size: Decimal,
    pub sell_placed_ms: u64,
    pub market_slug: String,
}

pub struct Journal {
    path: PathBuf,
    _lock: std::fs::File,
}
impl Journal {
    pub fn open(dir: &Path, match_id: &str) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(format!("{match_id}.lock")))?;
        lock.try_lock_exclusive()
            .context("another process owns this match")?;
        Ok(Self {
            path: dir.join(format!("{match_id}.json")),
            _lock: lock,
        })
    }
    pub async fn load(&self) -> Result<State> {
        match tokio::fs::read(&self.path).await {
            Ok(b) => Ok(serde_json::from_slice(&b)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(State::default()),
            Err(e) => Err(e.into()),
        }
    }
    pub async fn save(&self, state: &State) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(state)?;
        let tmp = self.path.with_extension("tmp");
        let mut f = tokio::fs::File::create(&tmp).await?;
        f.write_all(&bytes).await?;
        f.sync_all().await?;
        drop(f);
        tokio::fs::rename(tmp, &self.path).await?;
        #[cfg(unix)]
        {
            let parent = self
                .path
                .parent()
                .context("journal directory missing")?
                .to_owned();
            tokio::task::spawn_blocking(move || std::fs::File::open(parent)?.sync_all()).await??;
        }
        Ok(())
    }
}
pub fn remaining_after_fill(before: Decimal, status: &Status) -> Result<Decimal> {
    ensure!(
        status.original == before && status.matched <= before,
        "order size differs from journal; manual reconciliation required"
    );
    Ok(before - status.matched)
}
async fn reconcile(broker: &dyn Broker, id: &str, deadline: Duration) -> Result<Status> {
    let start = tokio::time::Instant::now();
    loop {
        if let Ok(Some(s)) = broker.status(id).await {
            return Ok(s);
        }
        ensure!(
            start.elapsed() < deadline,
            "order status unknown; execution halted, intent retained in journal"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
async fn resolve_pending(broker: &dyn Broker, state: &mut State, journal: &Journal) -> Result<()> {
    let Some(pending) = state.pending.clone() else {
        return Ok(());
    };
    let mut status = reconcile(broker, &pending.id, Duration::from_secs(15)).await?;
    if pending.kind != Kind::Sell && !status.terminal {
        // A FOK must become terminal before any inventory assumption is safe.
        let start = tokio::time::Instant::now();
        while !status.terminal {
            ensure!(
                start.elapsed() < Duration::from_secs(15),
                "FOK not terminal; intent retained"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
            status = reconcile(broker, &pending.id, Duration::from_secs(5)).await?;
        }
    }
    ensure!(
        status.original == pending.submitted_size,
        "submitted/order size mismatch"
    );
    tracing::info!(order_id=%pending.id,kind=?pending.kind,matched=%status.matched,original=%status.original,"order reconciled");
    match pending.kind {
        Kind::Buy => {
            ensure!(
                status.matched == Decimal::ZERO || status.matched == pending.submitted_size,
                "FOK partially filled; manual reconciliation required"
            );
            if status.matched == Decimal::ZERO {
                state.position = None;
            } else {
                state
                    .position
                    .as_mut()
                    .context("buy intent lacks position")?
                    .remaining = status.matched;
            }
        }
        Kind::Sell => {
            state.sell_id = Some(pending.id);
            state.sell_size = pending.submitted_size;
            state.sell_placed_ms = now_ms();
        }
        Kind::Exit => {
            let pos = state.position.as_mut().context("exit lacks position")?;
            pos.remaining = remaining_after_fill(pending.submitted_size, &status)?;
            if pos.remaining == Decimal::ZERO {
                state.position = None;
            }
        }
    }
    state.pending = None;
    journal.save(state).await?;
    Ok(())
}
async fn submit_intent(
    broker: &dyn Broker,
    state: &mut State,
    journal: &Journal,
    order: Signed,
    kind: Kind,
    size: Decimal,
) -> Result<Submission> {
    state.pending = Some(Pending {
        id: order.id.clone(),
        kind,
        submitted_size: size,
    });
    journal.save(state).await?;
    tracing::info!(order_id=%order.id,?kind,shares=%size,"durable order intent saved");
    // A timeout or cancellation after this point leaves the intent on disk.
    let response = broker.submit(&order).await?;
    match &response {
        Submission::Accepted(id) => {
            state.pending.as_mut().context("missing intent")?.id = id.clone();
            journal.save(state).await?;
        }
        Submission::Rejected | Submission::Settlement => {
            state.pending = None;
            if kind == Kind::Buy {
                state.position = None;
            }
            journal.save(state).await?;
        }
        Submission::Uncertain => {}
    }
    Ok(response)
}
async fn manage(
    broker: &dyn Broker,
    c: &Trade,
    market: &Market,
    quotes: &watch::Receiver<PolySnapshot>,
    state: &mut State,
    journal: &Journal,
    stop: &CancellationToken,
) -> Result<()> {
    resolve_pending(broker, state, journal).await?;
    let settlement_start = tokio::time::Instant::now();
    while state.position.is_some() {
        if stop.is_cancelled() {
            journal.save(state).await?;
            return Ok(());
        }
        let pos = state.position.clone().context("position missing")?;
        if let Some(id) = state.sell_id.clone() {
            let status = reconcile(broker, &id, Duration::from_secs(10)).await?;
            ensure!(
                status.original == state.sell_size,
                "sell size differs from journal"
            );
            if status.terminal {
                let remaining = remaining_after_fill(state.sell_size, &status)?;
                state
                    .position
                    .as_mut()
                    .context("position missing")?
                    .remaining = remaining;
                state.sell_id = None;
                if remaining == Decimal::ZERO {
                    state.position = None;
                }
                journal.save(state).await?;
                continue;
            }
            if now_ms().saturating_sub(state.sell_placed_ms) >= c.sell_timeout_sec * 1000 {
                // Cancellation may race with fills. Re-read terminal state before
                // deriving remaining shares; never sell the original amount again.
                let cancel = broker.cancel(&id).await;
                let after = reconcile(broker, &id, Duration::from_secs(10)).await?;
                ensure!(
                    after.terminal,
                    "sell cancellation not terminal; no market exit submitted"
                );
                if cancel.is_err() && !after.filled {
                    bail!("cancel not acknowledged; journal retained");
                }
                let remaining = remaining_after_fill(state.sell_size, &after)?;
                state.sell_id = None;
                state
                    .position
                    .as_mut()
                    .context("position missing")?
                    .remaining = remaining;
                journal.save(state).await?;
                if remaining == Decimal::ZERO {
                    state.position = None;
                    journal.save(state).await?;
                    continue;
                }
                let bid = {
                    let q = quotes.borrow();
                    ensure!(
                        q.active
                            && q.books[pos.side].fresh(Duration::from_millis(c.max_quote_age_ms)),
                        "no fresh bid for timeout exit; position retained"
                    );
                    q.books[pos.side].bid().context("empty bid book")?
                };
                let price = crate::strategy::cents((bid - 0.01).max(0.01));
                let amounts = prepare(
                    price,
                    None,
                    Some(remaining),
                    &market.constraints[pos.side],
                    false,
                )?;
                ensure!(
                    amounts.shares == remaining,
                    "remaining position contains share dust; state retained"
                );
                let signed = broker.build(
                    &pos.token,
                    &amounts,
                    market.constraints[pos.side].neg_risk,
                    Kind::Exit,
                )?;
                submit_intent(broker, state, journal, signed, Kind::Exit, amounts.shares).await?;
                resolve_pending(broker, state, journal).await?;
                if state.position.is_some() {
                    bail!("FOK exit did not close position; state retained for operator review");
                }
                continue;
            }
        } else {
            let amounts = prepare(
                pos.sell_cents,
                None,
                Some(pos.remaining),
                &market.constraints[pos.side],
                false,
            )?;
            ensure!(
                amounts.shares == pos.remaining,
                "position has sub-cent share dust; manual reconciliation required"
            );
            let signed = broker.build(
                &pos.token,
                &amounts,
                market.constraints[pos.side].neg_risk,
                Kind::Sell,
            )?;
            let response =
                submit_intent(broker, state, journal, signed, Kind::Sell, amounts.shares).await?;
            match response {
                Submission::Settlement => ensure!(
                    settlement_start.elapsed() < Duration::from_secs(c.settlement_timeout_sec),
                    "settlement deadline reached; position retained"
                ),
                Submission::Rejected => bail!("sell rejected; position retained"),
                _ => resolve_pending(broker, state, journal).await?,
            }
        }
        tokio::select! {_=stop.cancelled()=>{journal.save(state).await?;return Ok(())},_=tokio::time::sleep(Duration::from_millis(c.order_poll_ms))=>{}}
    }
    Ok(())
}
pub struct Signal {
    pub decision: Decision,
    pub pari_received: std::time::Instant,
}
pub struct WorkerChannels {
    pub signals: mpsc::Receiver<Signal>,
    pub quotes: watch::Receiver<PolySnapshot>,
    pub busy: watch::Sender<bool>,
    pub stop: CancellationToken,
}
pub async fn worker(
    broker: Arc<dyn Broker>,
    c: Trade,
    market: Market,
    match_id: String,
    channels: WorkerChannels,
) -> Result<()> {
    let WorkerChannels {
        mut signals,
        quotes,
        busy,
        stop,
    } = channels;
    let journal = Journal::open(&c.state_dir, &match_id)?;
    let mut state = journal.load().await?;
    if state.position.is_some() || state.pending.is_some() || state.sell_id.is_some() {
        ensure!(
            state.market_slug == market.slug,
            "journal belongs to another market; recover it before switching maps"
        );
        manage(
            broker.as_ref(),
            &c,
            &market,
            &quotes,
            &mut state,
            &journal,
            &stop,
        )
        .await?;
    }
    busy.send_replace(false);
    loop {
        let signal = tokio::select! {_=stop.cancelled()=>return Ok(()),s=signals.recv()=>match s {Some(s)=>s,None=>return Ok(())}};
        if stop.is_cancelled() {
            return Ok(());
        }
        busy.send_replace(true);
        if signal.pari_received.elapsed() > Duration::from_millis(c.max_pari_age_ms) {
            busy.send_replace(false);
            continue;
        }
        let d = signal.decision;
        let current_ask = quotes
            .borrow()
            .asks(Duration::from_millis(c.max_quote_age_ms))
            .map(|a| a[d.side]);
        if current_ask.is_none_or(|ask| ask > d.buy_cents as f64 / 100.) {
            busy.send_replace(false);
            continue;
        }
        let amounts = match prepare(
            d.buy_cents,
            Some(c.stake_usd),
            None,
            &market.constraints[d.side],
            true,
        ) {
            Ok(a) => a,
            Err(_) => {
                tracing::info!(%match_id,"buy below minimum or off tick; skipped");
                busy.send_replace(false);
                continue;
            }
        };
        if prepare(
            d.sell_cents,
            None,
            Some(amounts.shares),
            &market.constraints[d.side],
            false,
        )
        .is_err()
        {
            busy.send_replace(false);
            continue;
        }
        state = State {
            position: Some(Position {
                side: d.side,
                remaining: amounts.shares,
                sell_cents: d.sell_cents,
                token: market.tokens[d.side].clone(),
            }),
            market_slug: market.slug.clone(),
            ..Default::default()
        };
        let order = broker.build(
            &market.tokens[d.side],
            &amounts,
            market.constraints[d.side].neg_risk,
            Kind::Buy,
        )?;
        let started = tokio::time::Instant::now();
        let response = submit_intent(
            broker.as_ref(),
            &mut state,
            &journal,
            order,
            Kind::Buy,
            amounts.shares,
        )
        .await?;
        if matches!(response, Submission::Rejected | Submission::Settlement) {
            busy.send_replace(false);
            continue;
        }
        tracing::info!(%match_id,submit_us=started.elapsed().as_micros() as u64,"buy submitted; reconciling fill");
        manage(
            broker.as_ref(),
            &c,
            &market,
            &quotes,
            &mut state,
            &journal,
            &stop,
        )
        .await?;
        busy.send_replace(false);
    }
}
