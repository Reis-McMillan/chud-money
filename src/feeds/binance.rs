//! The Binance part of a market's feed: one public websocket streaming a spot
//! symbol's trades, best bid and ask, and book changes into QuestDB.
//!
//! The book is stored as an event log in the Coinbase convention (a snapshot,
//! one row per level, then absolute per-level updates), but only for levels
//! near the mid: see `binance::book`. A session first buffers depth events,
//! fetches a REST snapshot, and joins the two by update id; a gap after that
//! ends the session, and the next one starts from a fresh snapshot.
//!
//! Rows go to a queue and writer of their own (`Questdb::binance_ilp`). Live
//! rows are dropped and counted when it is full; snapshot rows wait.
//! Reconnects back off exponentially. Binance closes a socket after 24 hours.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::RwLock;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::protocol::Message;

use super::{BinanceFeedStatus, FeedShared, FeedStatus};
use crate::binance::book::{Applied, BinanceBook, Stored};
use crate::binance::stream::{
    BookTicker, Combined, DepthEvent, DepthSnapshot, Peek, STREAM_BOOK_TICKER, STREAM_DEPTH, STREAM_TRADE, Trade,
    snapshot_url, stream_kind, time_ns, ws_url,
};
use crate::db::questdb::{BinanceBookRow, BinanceTickerRow, BinanceTradeRow, BookKind, Row};
use crate::state::AppState;

const PING_INTERVAL: Duration = Duration::from_secs(10);
/// The book ticker of a live symbol changes many times a second.
const STALE_AFTER: Duration = Duration::from_secs(30);
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// How often the counters below reach the shared status.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(20);
/// Depth events held while the snapshot is on its way: 10 a second.
const MAX_BUFFERED: usize = 600;
/// Snapshots older than the first buffered event are fetched again this often at most.
const SNAPSHOT_TRIES: u32 = 5;

const SOURCE_TICKER: &str = "ws_book_ticker";
const SOURCE_BOOK: &str = "ws_depth";
const SOURCE_TRADES: &str = "ws_trade";

pub async fn run_binance_feed(state: AppState, shared: Arc<FeedShared>, symbol: String) {
    let tag = shared.market.tag.as_str();
    let http = reqwest::Client::new();
    let mut backoff = BACKOFF_MIN;
    loop {
        let started = Instant::now();
        let mut counts = Counts::default();
        let outcome = run_session(&state.questdb.binance_ilp, &shared.status, tag, &symbol, &http, &mut counts).await;
        with_status(&shared.status, |s| {
            counts.flush(s);
            s.connected = false;
            s.synced = false;
            s.reconnects += 1;
            if let Err(e) = &outcome {
                s.last_error = Some(format!("{e:#}"));
            }
        })
        .await;
        match &outcome {
            Ok(()) => tracing::info!(%tag, %symbol, "binance session closed cleanly"),
            Err(e) => tracing::warn!(%tag, %symbol, error = format!("{e:#}"), "binance session failed"),
        }
        if started.elapsed() > Duration::from_secs(60) {
            backoff = BACKOFF_MIN;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

async fn with_status(status: &RwLock<FeedStatus>, f: impl FnOnce(&mut BinanceFeedStatus)) {
    if let Some(s) = status.write().await.binance.as_mut() {
        f(s);
    }
}

/// Counters kept by the session and added to the shared status once a
/// second: the book ticker alone can be thousands of frames a second, too
/// many to take the status lock for each.
#[derive(Default)]
struct Counts {
    ticker_msgs: u64,
    book_msgs: u64,
    trades: u64,
    trade_gaps: u64,
    snapshots: u64,
    book_rows: u64,
    dropped_rows: u64,
    last_mid: Option<f64>,
    any: bool,
}

impl Counts {
    fn flush(&mut self, s: &mut BinanceFeedStatus) {
        s.ticker_msgs += self.ticker_msgs;
        s.book_msgs += self.book_msgs;
        s.trades += self.trades;
        s.trade_gaps += self.trade_gaps;
        s.snapshots += self.snapshots;
        s.book_rows += self.book_rows;
        s.dropped_rows += self.dropped_rows;
        s.last_mid = self.last_mid.or(s.last_mid);
        if self.any {
            s.last_msg_at = Some(Utc::now());
        }
        *self = Counts { last_mid: self.last_mid, ..Default::default() };
    }
}

/// Where the session is in building its book.
enum Sync {
    /// No depth event yet: the snapshot is only worth fetching once the
    /// stream has started, or it could predate everything buffered.
    Waiting,
    Fetching { buffered: Vec<DepthEvent>, fetch: JoinHandle<Result<DepthSnapshot>>, tries: u32 },
    Live,
}

struct Session<'a> {
    ilp: &'a Sender<Row>,
    tag: &'a str,
    symbol: &'a str,
    http: &'a reqwest::Client,
    book: BinanceBook,
    sync: Sync,
    last_trade: Option<i64>,
}

async fn fetch_snapshot(http: reqwest::Client, symbol: String) -> Result<DepthSnapshot> {
    let resp = http.get(snapshot_url(&symbol)).timeout(SNAPSHOT_TIMEOUT).send().await.context("binance snapshot request")?;
    let resp = resp.error_for_status().context("binance snapshot")?;
    resp.json().await.context("binance snapshot body")
}

async fn run_session(
    ilp: &Sender<Row>,
    status: &RwLock<FeedStatus>,
    tag: &str,
    symbol: &str,
    http: &reqwest::Client,
    counts: &mut Counts,
) -> Result<()> {
    let url = ws_url(symbol);
    let (mut ws, _) = connect_async(&url).await.context("binance websocket handshake failed")?;
    tracing::info!(%tag, %symbol, %url, "binance feed connected");
    with_status(status, |s| {
        s.connected = true;
        s.last_error = None;
    })
    .await;

    let mut session = Session { ilp, tag, symbol, http, book: BinanceBook::default(), sync: Sync::Waiting, last_trade: None };
    let mut ping = interval(PING_INTERVAL);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut report = interval(STATUS_INTERVAL);
    report.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let stale = tokio::time::sleep(STALE_AFTER);
    tokio::pin!(stale);

    loop {
        tokio::select! {
            frame = ws.next() => {
                let Some(frame) = frame else { return Ok(()) };
                stale.as_mut().reset(Instant::now() + STALE_AFTER);
                match frame.context("binance websocket read failed")? {
                    Message::Text(text) => session.handle_text(text.as_str(), counts).await?,
                    Message::Close(reason) => {
                        tracing::info!(%tag, %symbol, ?reason, "binance websocket closed by server");
                        return Ok(());
                    }
                    // tungstenite answers the server's pings itself.
                    _ => {}
                }
            }

            snap = async {
                match &mut session.sync {
                    Sync::Fetching { fetch, .. } => fetch.await,
                    _ => std::future::pending().await,
                }
            } => {
                let snap = snap.context("binance snapshot task")??;
                session.join(snap, counts).await?;
            }

            _ = ping.tick() => ws.send(Message::Ping(Vec::new().into())).await.context("ping")?,

            _ = report.tick() => {
                let synced = matches!(session.sync, Sync::Live);
                with_status(status, |s| {
                    counts.flush(s);
                    s.synced = synced;
                })
                .await;
            }

            _ = &mut stale => anyhow::bail!("no binance frames received for {STALE_AFTER:?}"),
        }
    }
}

impl Session<'_> {
    fn start_fetch(&self) -> JoinHandle<Result<DepthSnapshot>> {
        tokio::spawn(fetch_snapshot(self.http.clone(), self.symbol.to_string()))
    }

    /// Queue a live row without waiting; a full queue drops it and is counted.
    fn try_queue(&self, row: Row, counts: &mut Counts) {
        match self.ilp.try_send(row) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                if counts.dropped_rows == 0 {
                    tracing::warn!(tag = %self.tag, "binance ilp queue full; dropping rows");
                }
                counts.dropped_rows += 1;
            }
            Err(TrySendError::Closed(_)) => tracing::error!(tag = %self.tag, "binance ilp writer gone"),
        }
    }

    /// Stores what `book.record` returned for the event ending at update `id`.
    async fn store(&self, (snapshot, levels): (bool, Vec<Stored>), id: i64, ts_ns: i64, now_ns: i64, counts: &mut Counts) -> Result<()> {
        if snapshot {
            counts.snapshots += 1;
            tracing::debug!(tag = %self.tag, symbol = %self.symbol, levels = levels.len(), "binance book snapshot");
        }
        counts.book_rows += levels.len() as u64;
        for (bid, price, size) in levels {
            let row = Row::BinanceBook(BinanceBookRow {
                product: self.symbol.to_string(),
                side: if bid { "bid" } else { "offer" },
                kind: if snapshot { BookKind::Snapshot } else { BookKind::Update },
                price,
                size,
                sequence_num: id,
                ts_ns,
                received_at_ns: now_ns,
                source: SOURCE_BOOK,
            });
            if snapshot {
                // A partial snapshot is useless: wait for queue room.
                self.ilp.send(row).await.map_err(|_| anyhow::anyhow!("binance ilp writer gone"))?;
            } else {
                self.try_queue(row, counts);
            }
        }
        Ok(())
    }

    /// Applies one depth event to a live book and stores its part of the band.
    async fn depth(&mut self, e: &DepthEvent, now_ns: i64, counts: &mut Counts) -> Result<()> {
        match self.book.apply(e) {
            Applied::Stale => Ok(()),
            Applied::Gap => anyhow::bail!(
                "binance depth gap: book at {:?}, event starts at {}",
                self.book.last_id(),
                e.first_id
            ),
            Applied::Yes => {
                let rows = self.book.record(Some(e));
                counts.last_mid = self.book.mid().or(counts.last_mid);
                self.store(rows, e.final_id, time_ns(e.event_time), now_ns, counts).await
            }
        }
    }

    /// The snapshot has arrived: join it with the buffered events.
    async fn join(&mut self, snap: DepthSnapshot, counts: &mut Counts) -> Result<()> {
        let Sync::Fetching { buffered, tries, .. } = std::mem::replace(&mut self.sync, Sync::Waiting) else {
            return Ok(());
        };
        let first = buffered.first().map_or(i64::MAX, |e| e.first_id);
        if snap.last_update_id + 1 < first {
            // Taken before the stream started; a later one will overlap it.
            anyhow::ensure!(tries < SNAPSHOT_TRIES, "binance snapshot kept predating the stream");
            self.sync = Sync::Fetching { buffered, fetch: self.start_fetch(), tries: tries + 1 };
            return Ok(());
        }
        self.book.load(&snap);
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let mut ts_ns = now_ns;
        for e in buffered.iter() {
            match self.book.apply(e) {
                Applied::Gap => anyhow::bail!("binance depth gap while joining the snapshot"),
                Applied::Yes => ts_ns = time_ns(e.event_time),
                Applied::Stale => {}
            }
        }
        let id = self.book.last_id().unwrap_or(snap.last_update_id);
        let rows = self.book.record(None);
        if let Some((lo, hi)) = self.book.span() {
            tracing::info!(
                tag = %self.tag, symbol = %self.symbol, update_id = id, levels = snap.bids.len() + snap.asks.len(),
                lowest_bid = lo, highest_ask = hi, mid = ?self.book.mid(), buffered = buffered.len(), "binance book synced"
            );
        }
        counts.last_mid = self.book.mid().or(counts.last_mid);
        self.sync = Sync::Live;
        self.store(rows, id, ts_ns, now_ns, counts).await
    }

    async fn handle_text(&mut self, text: &str, counts: &mut Counts) -> Result<()> {
        let Ok(peek) = serde_json::from_str::<Peek>(text) else {
            tracing::debug!(tag = %self.tag, %text, "unparsed binance frame");
            return Ok(());
        };
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        counts.any = true;
        match stream_kind(peek.stream) {
            STREAM_BOOK_TICKER => {
                let Ok(Combined { data: t }) = serde_json::from_str::<Combined<BookTicker>>(text) else {
                    tracing::warn!(tag = %self.tag, %text, "bad binance book ticker");
                    return Ok(());
                };
                counts.ticker_msgs += 1;
                if let Some(row) = ticker_row(&t, now_ns) {
                    self.try_queue(Row::BinanceTicker(row), counts);
                }
            }
            STREAM_TRADE => {
                let Ok(Combined { data: t }) = serde_json::from_str::<Combined<Trade>>(text) else {
                    tracing::warn!(tag = %self.tag, %text, "bad binance trade");
                    return Ok(());
                };
                let Some(row) = trade_row(&t, now_ns) else {
                    tracing::warn!(tag = %self.tag, %text, "bad binance trade");
                    return Ok(());
                };
                // Trade ids of a symbol are consecutive.
                if let Some(last) = self.last_trade.replace(row.trade_id)
                    && row.trade_id > last + 1
                {
                    counts.trade_gaps += (row.trade_id - last - 1) as u64;
                }
                counts.trades += 1;
                self.try_queue(Row::BinanceTrade(row), counts);
            }
            STREAM_DEPTH => {
                let Ok(Combined { data: e }) = serde_json::from_str::<Combined<DepthEvent>>(text) else {
                    tracing::warn!(tag = %self.tag, "bad binance depth event");
                    return Ok(());
                };
                counts.book_msgs += 1;
                match &mut self.sync {
                    Sync::Live => self.depth(&e, now_ns, counts).await?,
                    Sync::Waiting => self.sync = Sync::Fetching { buffered: vec![e], fetch: self.start_fetch(), tries: 1 },
                    Sync::Fetching { buffered, .. } => {
                        anyhow::ensure!(buffered.len() < MAX_BUFFERED, "binance snapshot did not arrive in time");
                        buffered.push(e);
                    }
                }
            }
            _ => tracing::debug!(tag = %self.tag, %text, "ignored binance frame"),
        }
        Ok(())
    }
}

/// The row for one book ticker update, or `None` if a number does not parse.
fn ticker_row(t: &BookTicker<'_>, now_ns: i64) -> Option<BinanceTickerRow> {
    let num = |s: &str| s.trim().parse::<f64>().ok().filter(|v| v.is_finite());
    Some(BinanceTickerRow {
        product: t.symbol.to_string(),
        best_bid: num(t.bid)?,
        best_ask: num(t.ask)?,
        best_bid_qty: num(t.bid_qty)?,
        best_ask_qty: num(t.ask_qty)?,
        update_id: t.update_id,
        received_at_ns: now_ns,
        source: SOURCE_TICKER,
    })
}

/// The row for one trade, or `None` if a number does not parse.
fn trade_row(t: &Trade<'_>, now_ns: i64) -> Option<BinanceTradeRow> {
    Some(BinanceTradeRow {
        product: t.symbol.to_string(),
        maker_side: if t.buyer_is_maker { "bid" } else { "offer" },
        trade_id: t.trade_id,
        price: t.price.trim().parse().ok()?,
        size: t.size.trim().parse().ok()?,
        ts_ns: time_ns(t.trade_time),
        sent_at_ns: time_ns(t.event_time),
        received_at_ns: now_ns,
        source: SOURCE_TRADES,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_from_frames() {
        let t = Trade { event_time: 1_798_309_540_966_500, symbol: "BTCUSDT", trade_id: 7, price: "49672.94000000", size: "0.00132000", trade_time: 1_798_309_540_966_123, buyer_is_maker: true };
        let row = trade_row(&t, 5).unwrap();
        assert_eq!((row.maker_side, row.trade_id, row.price, row.size), ("bid", 7, 49_672.94, 0.00132));
        assert_eq!((row.ts_ns, row.sent_at_ns, row.received_at_ns), (1_798_309_540_966_123_000, 1_798_309_540_966_500_000, 5));
        assert_eq!(trade_row(&Trade { buyer_is_maker: false, ..t }, 5).unwrap().maker_side, "offer");
        assert!(trade_row(&Trade { price: "x", symbol: "BTCUSDT", size: "1", ..t }, 5).is_none());

        let b = BookTicker { update_id: 9, symbol: "BTCUSDT", bid: "49677.41000000", bid_qty: "0.10477000", ask: "49677.42000000", ask_qty: "15.76354000" };
        let row = ticker_row(&b, 6).unwrap();
        assert_eq!((row.best_bid, row.best_ask, row.best_bid_qty, row.update_id, row.received_at_ns), (49_677.41, 49_677.42, 0.10477, 9, 6));
        assert!(ticker_row(&BookTicker { ask: "", ..b }, 6).is_none());
    }

    /// Runs a real session against Binance for `BINANCE_LIVE_SECS` (default 60) and replays what it
    /// queued: after every depth event the stored band must give the best bid and ask of the last
    /// book ticker update at or before it. `cargo test live_session -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "talks to Binance"]
    async fn live_session_stores_a_book_that_matches_the_ticker() {
        use std::collections::BTreeMap;
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let secs: u64 = std::env::var("BINANCE_LIVE_SECS").ok().and_then(|s| s.parse().ok()).unwrap_or(60);
        let (tx, mut rx) = tokio::sync::mpsc::channel(4_000_000);
        let status = RwLock::new(FeedStatus { binance: Some(BinanceFeedStatus::default()), ..Default::default() });
        let (http, mut counts) = (reqwest::Client::new(), Counts::default());
        let run = run_session(&tx, &status, "test", "BTCUSDT", &http, &mut counts);
        let outcome = tokio::time::timeout(Duration::from_secs(secs), run).await;
        assert!(outcome.is_err(), "session ended early: {outcome:?}");
        drop(tx);

        let key = |p: f64| (p * 100.0).round() as i64;
        let (mut bids, mut asks) = (BTreeMap::new(), BTreeMap::new());
        let mut tickers: Vec<(i64, i64, i64)> = vec![];
        let (mut n_ticker, mut n_trade, mut n_book, mut n_snap_rows, mut snaps) = (0u64, 0u64, 0u64, 0u64, 0u64);
        let (mut checked, mut same) = (0u64, 0u64);
        let mut group: Option<(i64, bool)> = None;
        let (mut lag_sum, mut lag_n, mut depth_lag_sum, mut depth_lag_n) = (0i64, 0i64, 0i64, 0i64);
        let mut check = |id: i64, bids: &BTreeMap<i64, f64>, asks: &BTreeMap<i64, f64>, tickers: &[(i64, i64, i64)]| {
            let at = tickers.partition_point(|t| t.0 <= id);
            let (Some(t), Some(b), Some(a)) = (at.checked_sub(1).map(|i| tickers[i]), bids.keys().next_back(), asks.keys().next()) else { return };
            checked += 1;
            same += u64::from((t.1, t.2) == (*b, *a));
        };
        while let Some(row) = rx.recv().await {
            match row {
                Row::BinanceTicker(t) => {
                    n_ticker += 1;
                    tickers.push((t.update_id, key(t.best_bid), key(t.best_ask)));
                }
                Row::BinanceTrade(t) => {
                    n_trade += 1;
                    lag_sum += (t.received_at_ns - t.ts_ns) / 1_000;
                    lag_n += 1;
                }
                Row::BinanceBook(r) => {
                    n_book += 1;
                    let snap = r.kind == BookKind::Snapshot;
                    if group != Some((r.sequence_num, snap)) {
                        if let Some((id, _)) = group {
                            check(id, &bids, &asks, &tickers);
                        }
                        group = Some((r.sequence_num, snap));
                        depth_lag_sum += (r.received_at_ns - r.ts_ns) / 1_000;
                        depth_lag_n += 1;
                        if snap {
                            snaps += 1;
                            bids.clear();
                            asks.clear();
                        }
                    }
                    n_snap_rows += u64::from(snap);
                    let side = if r.side == "bid" { &mut bids } else { &mut asks };
                    if r.size > 0.0 {
                        side.insert(key(r.price), r.size);
                    } else {
                        side.remove(&key(r.price));
                    }
                }
                _ => panic!("unexpected row"),
            }
        }
        let s = secs as f64;
        println!("ticker {:.0}/s, trades {:.0}/s, book rows {:.0}/s ({} snapshots, {} rows in them)", n_ticker as f64 / s, n_trade as f64 / s, n_book as f64 / s, snaps, n_snap_rows);
        println!("trade lag {:.1} ms, depth lag {:.1} ms (our clock against Binance's)", lag_sum as f64 / lag_n.max(1) as f64 / 1e3, depth_lag_sum as f64 / depth_lag_n.max(1) as f64 / 1e3);
        println!("book against ticker: {same} of {checked} depth events agree; dropped {}, trade gaps {}", counts.dropped_rows, counts.trade_gaps);
        assert!(n_ticker > 0 && n_trade > 0 && snaps > 0 && checked > 0);
        assert_eq!(counts.dropped_rows, 0);
        assert!(same as f64 >= 0.99 * checked as f64);
    }

    #[test]
    fn counters_reach_the_status_once() {
        let mut c = Counts { ticker_msgs: 3, trades: 2, dropped_rows: 1, last_mid: Some(5.0), any: true, ..Default::default() };
        let mut s = BinanceFeedStatus::default();
        c.flush(&mut s);
        c.flush(&mut s);
        assert_eq!((s.ticker_msgs, s.trades, s.dropped_rows, s.last_mid), (3, 2, 1, Some(5.0)));
        assert!(s.last_msg_at.is_some());
    }
}
