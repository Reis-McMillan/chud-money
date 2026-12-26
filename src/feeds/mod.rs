//! Registry of background feed tasks: one Kalshi session per market document,
//! a Coinbase session each for the spot product and the perpetual future a
//! market names, a Binance session for its spot symbol there, and a task that keeps the market's QuestDB summary cache
//! fresh.

pub mod binance;
pub mod coinbase;
pub mod summary;
pub mod task;

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::{RwLock, broadcast};
use tokio::task::JoinHandle;

use crate::db::questdb::CoinbaseMarket;
use crate::kalshi::book::OrderBook;
use crate::kalshi::client::OpenMarket;
use crate::model::market::{Market, valid_binance_symbol, valid_coinbase_perp_product, valid_coinbase_product};
use crate::state::AppState;
use summary::SummarySnapshot;

/// BRTI at 5 Hz plus Coinbase spot and perp prices on every match share it.
const TICKER_CAPACITY: usize = 256;
const ORDERBOOK_CAPACITY: usize = 1024;
/// Coinbase top-of-book frames, at most 8 Hz per product.
const COINBASE_BOOK_CAPACITY: usize = 64;

#[derive(Debug, Clone, Default, Serialize)]
pub struct FeedStatus {
    pub connected: bool,
    pub reconnects: u32,
    pub open_tickers: Vec<String>,
    /// Full Kalshi market records for `open_tickers`, refreshed every poll.
    pub open_markets: Vec<OpenMarket>,
    pub last_value: Option<f64>,
    pub last_msg_at: Option<DateTime<Utc>>,
    /// CF Benchmarks 5Hz frames.
    pub ticker_msgs: u64,
    /// Kalshi per-market `ticker` frames.
    pub contract_ticker_msgs: u64,
    pub orderbook_msgs: u64,
    /// Kalshi `trade` frames.
    pub trade_msgs: u64,
    /// Holes in the `trade` sequence numbers: trades Kalshi sent and we never got.
    pub trade_gaps: u64,
    /// Rows not written because the QuestDB queue was full.
    pub dropped_rows: u64,
    pub last_error: Option<String>,
    /// `None` for a market without a `coinbase_product`.
    pub coinbase: Option<CoinbaseFeedStatus>,
    /// `None` for a market without a `coinbase_perp_product`.
    pub coinbase_perp: Option<CoinbaseFeedStatus>,
    /// `None` for a market without a `binance_symbol`.
    pub binance: Option<BinanceFeedStatus>,
}

impl FeedStatus {
    /// The status of `market`'s Coinbase session, if the market has one.
    pub fn coinbase_mut(&mut self, market: CoinbaseMarket) -> Option<&mut CoinbaseFeedStatus> {
        match market {
            CoinbaseMarket::Spot => self.coinbase.as_mut(),
            CoinbaseMarket::Perp => self.coinbase_perp.as_mut(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CoinbaseFeedStatus {
    pub product: String,
    pub connected: bool,
    pub reconnects: u32,
    pub ticker_msgs: u64,
    pub book_msgs: u64,
    /// Trades stored, not frames: one frame holds many.
    pub trades: u64,
    pub dropped_rows: u64,
    pub last_price: Option<f64>,
    pub last_msg_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

/// Counters reach it once a second, not per frame (see `binance::Counts`).
#[derive(Debug, Clone, Default, Serialize)]
pub struct BinanceFeedStatus {
    pub symbol: String,
    pub connected: bool,
    /// The local book is built and its band is being stored.
    pub synced: bool,
    pub reconnects: u32,
    /// `bookTicker` frames.
    pub ticker_msgs: u64,
    /// Depth events, one per 100 ms.
    pub book_msgs: u64,
    pub trades: u64,
    /// Trade ids skipped: trades made while disconnected.
    pub trade_gaps: u64,
    /// Times the stored band was written whole (see `binance::book`).
    pub snapshots: u64,
    pub book_rows: u64,
    /// Rows not written because the Binance QuestDB queue was full.
    pub dropped_rows: u64,
    pub last_mid: Option<f64>,
    pub last_msg_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

/// Channels, status and the QuestDB summary cache shared between a market's
/// tasks and its readers.
pub struct FeedShared {
    pub market: Market,
    /// Raw `cfbenchmarks_value_5hz` envelopes as received from Kalshi, and
    /// `coinbase_ticker` frames (see `coinbase::ticker_frame`) with the last
    /// price of the spot product and the perpetual future.
    pub ticker_tx: broadcast::Sender<Arc<str>>,
    /// Raw `orderbook_snapshot` / `orderbook_delta` envelopes.
    pub orderbook_tx: broadcast::Sender<Arc<str>>,
    /// Current book per market ticker, rebuilt from the frames above so a
    /// proxy client that connects mid-session can be handed a snapshot.
    pub books: RwLock<HashMap<String, OrderBook>>,
    /// `coinbase_book` frames: the top levels of the spot and perp books,
    /// published at most every `coinbase::PUBLISH_INTERVAL`.
    pub coinbase_book_tx: broadcast::Sender<Arc<str>>,
    /// The last `coinbase_book` frame per product, replayed to a proxy client
    /// on connect. Removed when that product's session ends, so a client
    /// never gets a book that is no longer being maintained.
    pub coinbase_tops: RwLock<HashMap<CoinbaseMarket, Arc<str>>>,
    pub status: RwLock<FeedStatus>,
    /// Written by `summary::run_summary_refresh`, read by `GET /{tag}`.
    pub summary: RwLock<SummarySnapshot>,
}

pub struct FeedHandle {
    pub shared: Arc<FeedShared>,
    task: JoinHandle<()>,
    coinbase_task: Option<JoinHandle<()>>,
    coinbase_perp_task: Option<JoinHandle<()>>,
    binance_task: Option<JoinHandle<()>>,
    summary_task: JoinHandle<()>,
}

impl Drop for FeedHandle {
    fn drop(&mut self) {
        self.task.abort();
        for task in [&self.coinbase_task, &self.coinbase_perp_task, &self.binance_task].into_iter().flatten() {
            task.abort();
        }
        self.summary_task.abort();
    }
}

#[derive(Clone, Default)]
pub struct FeedRegistry {
    inner: Arc<RwLock<HashMap<String, FeedHandle>>>,
}

impl FeedRegistry {
    pub async fn get(&self, tag: &str) -> Option<Arc<FeedShared>> {
        self.inner.read().await.get(tag).map(|h| h.shared.clone())
    }

    pub async fn status(&self, tag: &str) -> Option<FeedStatus> {
        match self.get(tag).await {
            Some(s) => Some(s.status.read().await.clone()),
            None => None,
        }
    }

    /// The market's cached QuestDB summaries, or `None` if no feed is running.
    pub async fn summary(&self, tag: &str) -> Option<SummarySnapshot> {
        match self.get(tag).await {
            Some(s) => Some(s.summary.read().await.clone()),
            None => None,
        }
    }

    /// Start the feed(s) for `market`. Returns `false` (and does nothing) if
    /// one is already running for that tag.
    pub async fn spawn(&self, state: &AppState, market: Market) -> bool {
        let mut map = self.inner.write().await;
        if map.contains_key(&market.tag) {
            return false;
        }
        let tag = market.tag.clone();
        let checked = |field: &str, product: &Option<String>, valid: fn(&str) -> bool| match product {
            Some(p) if valid(p) => Some(p.clone()),
            Some(p) => {
                tracing::warn!(%tag, product = %p, "{field} is not a valid product id; no feed for it");
                None
            }
            None => None,
        };
        let product = checked("coinbase_product", &market.coinbase_product, valid_coinbase_product);
        let perp = checked("coinbase_perp_product", &market.coinbase_perp_product, valid_coinbase_perp_product);
        let symbol = checked("binance_symbol", &market.binance_symbol, valid_binance_symbol);
        let cb_status = |p: &String| CoinbaseFeedStatus { product: p.clone(), ..Default::default() };
        let (ticker_tx, _) = broadcast::channel(TICKER_CAPACITY);
        let (orderbook_tx, _) = broadcast::channel(ORDERBOOK_CAPACITY);
        let (coinbase_book_tx, _) = broadcast::channel(COINBASE_BOOK_CAPACITY);
        let status = FeedStatus {
            coinbase: product.as_ref().map(cb_status),
            coinbase_perp: perp.as_ref().map(cb_status),
            binance: symbol.as_ref().map(|s| BinanceFeedStatus { symbol: s.clone(), ..Default::default() }),
            ..Default::default()
        };
        let shared = Arc::new(FeedShared {
            market,
            ticker_tx,
            orderbook_tx,
            books: RwLock::new(HashMap::new()),
            coinbase_book_tx,
            coinbase_tops: RwLock::new(HashMap::new()),
            status: RwLock::new(status),
            summary: RwLock::new(SummarySnapshot::default()),
        });
        let task = tokio::spawn(task::run_feed(state.clone(), shared.clone()));
        let coinbase = |p, m| tokio::spawn(coinbase::run_coinbase_feed(state.clone(), shared.clone(), p, m));
        let coinbase_task = product.map(|p| coinbase(p, CoinbaseMarket::Spot));
        let coinbase_perp_task = perp.map(|p| coinbase(p, CoinbaseMarket::Perp));
        let binance_task = symbol.map(|s| tokio::spawn(binance::run_binance_feed(state.clone(), shared.clone(), s)));
        let summary_task = tokio::spawn(summary::run_summary_refresh(state.clone(), shared.clone()));
        map.insert(tag, FeedHandle { shared, task, coinbase_task, coinbase_perp_task, binance_task, summary_task });
        true
    }

    /// Abort and forget the feed for `tag`. Returns whether one existed.
    pub async fn stop(&self, tag: &str) -> bool {
        self.inner.write().await.remove(tag).is_some()
    }
}
