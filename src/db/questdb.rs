//! QuestDB: ILP/HTTP ingestion on a dedicated blocking thread, PGWire queries.
//!
//! Every table is a `*_live` table holding what the websocket feeds stream,
//! DEDUP'd so overlapping after a reconnect is idempotent:
//!
//! - `index_values_live`: the CF Benchmarks 5Hz index, DEDUP'd on
//!   `(ts, index_id)`.
//! - `contract_ticker_live`: Kalshi's `ticker` channel, one row per market
//!   per change (last price, best yes bid/ask and sizes, volume, open
//!   interest).
//! - `contract_book_live`: Kalshi orderbook frames as an event log. A new
//!   subscription (session start, reconnect, a market added on rotation)
//!   writes the snapshot as one `kind = 'snapshot'` row per level; every
//!   `orderbook_delta` after that is one `kind = 'delta'` row whose `size` is
//!   the signed change. Replay in `seq` order (it restarts at each snapshot),
//!   not `ts`: a snapshot carries no upstream time so its `ts` is the receive
//!   time, which can trail the first deltas' Kalshi `ts_ms` by a few ms.
//! - `contract_trades_live`: Kalshi's `trade` channel, one row per trade.
//!   `price` is the yes price and `taker_side` the outcome the aggressor
//!   bought. Trades made while disconnected, or before a new market is
//!   noticed, are missing; Kalshi's REST API has them.
//! - `coinbase_ticker_live`: Coinbase Advanced Trade `ticker` events for the
//!   market's spot product.
//! - `coinbase_book_live`: Coinbase `level2` as an event log with the same
//!   snapshot-then-updates convention; `size` is the absolute resting size
//!   at the level (`0` removes it).
//! - `coinbase_trades_live`: Coinbase `market_trades`, one row per trade.
//!   `maker_side` is the resting side: on `buy` the aggressor sold. Rows of
//!   `kind = 'snapshot'` are trades from before the subscription, so their
//!   `received_at` says nothing about delay.
//! - `coinbase_perp_ticker_live` / `coinbase_perp_book_live` /
//!   `coinbase_perp_trades_live`: the same channels for the market's perpetual-style future (e.g.
//!   `BIP-20DEC30-CDE`), same columns. Sizes are in contracts, not base
//!   currency.
//! - `binance_ticker_live` / `binance_book_live` / `binance_trades_live`:
//!   Binance spot `bookTicker`, depth and `trade` streams of the market's
//!   `binance_symbol`, from Binance's public market-data host. The book has
//!   the Coinbase convention (absolute sizes, snapshot then updates) but only
//!   the levels near the mid; see `feeds::binance`. `bookTicker` carries no
//!   exchange time, so the ticker's `ts` is the receive time. The trades'
//!   `maker_side` is `bid` or `offer`.
//!
//! `ts` is the upstream timestamp and `received_at` when this process (or,
//! for Coinbase level2, Coinbase's gateway) saw the frame. Prices are in
//! dollars and sizes in contracts / base currency.
//!
//! The earlier REST backfill tables (`index_values_hist`,
//! `contract_candles_hist`, `coinbase_candles_hist`) are no longer written or
//! created; drop them by hand if they are still around.
//!
//! Queries go over PGWire on a fresh connection per call. The only per-market
//! statistics exposed are row count and time span ([`Questdb::summaries`]):
//! filtered aggregates over the book tables are multi-second full scans, so
//! `feeds::summary` computes them on a timer and the HTTP layer only ever
//! reads its cache. Ingestion is the other side of the same CPU budget: the
//! writer thread coalesces up to `FLUSH_INTERVAL` of rows into one flush so
//! QuestDB sees a few large WAL commits per second instead of a hundred tiny
//! ones, each of which costs a dedup + O3 merge.

use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, NaiveTime, SecondsFormat, Utc};
use futures_util::{Stream, TryStreamExt};
use questdb::ingress::{Buffer, Sender, TimestampMicros, TimestampNanos};
use serde::Serialize;
use std::pin::Pin;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage, SimpleQueryRow};

/// Rows queued for the writer before producers see backpressure.
const ILP_QUEUE: usize = 50_000;
/// Rows drained per flush when the queue is busy (bulk ingest).
const ILP_BATCH: usize = 5_000;
/// How long the writer keeps collecting after the first row before flushing.
/// Each flush is a WAL commit with a dedup + O3 merge, so a hundred 1-row
/// commits a second cost far more than two 5000-row ones; the rows only go
/// to storage, so the added delay is invisible to websocket subscribers.
const FLUSH_INTERVAL: Duration = Duration::from_millis(500);
/// Poll gap while waiting out `FLUSH_INTERVAL` on a blocking thread.
const DRAIN_POLL: Duration = Duration::from_millis(5);

pub const INDEX_TABLE: &str = "index_values_live";

#[derive(Debug, Clone)]
pub struct IndexRow {
    pub index_id: String,
    pub value: f64,
    /// Designated timestamp: the upstream publication time.
    pub ts_ms: i64,
    /// When Kalshi received it (websocket only).
    pub received_at_ms: Option<i64>,
    pub source: &'static str,
}

pub const CONTRACT_TICKER_TABLE: &str = "contract_ticker_live";
pub const CONTRACT_BOOK_TABLE: &str = "contract_book_live";
pub const CONTRACT_TRADES_TABLE: &str = "contract_trades_live";
pub const COINBASE_TICKER_TABLE: &str = "coinbase_ticker_live";
pub const COINBASE_BOOK_TABLE: &str = "coinbase_book_live";
pub const COINBASE_TRADES_TABLE: &str = "coinbase_trades_live";
pub const COINBASE_PERP_TICKER_TABLE: &str = "coinbase_perp_ticker_live";
pub const COINBASE_PERP_BOOK_TABLE: &str = "coinbase_perp_book_live";
pub const COINBASE_PERP_TRADES_TABLE: &str = "coinbase_perp_trades_live";
pub const BINANCE_TICKER_TABLE: &str = "binance_ticker_live";
pub const BINANCE_BOOK_TABLE: &str = "binance_book_live";
pub const BINANCE_TRADES_TABLE: &str = "binance_trades_live";

/// Which Coinbase product of a market a row belongs to, and so which
/// tables it goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoinbaseMarket {
    /// `Market::coinbase_product`, e.g. `BTC-USD`.
    Spot,
    /// `Market::coinbase_perp_product`, e.g. `BIP-20DEC30-CDE`.
    Perp,
}

impl CoinbaseMarket {
    /// How clients tell the two apart in proxied frames.
    pub fn label(self) -> &'static str {
        match self {
            CoinbaseMarket::Spot => "spot",
            CoinbaseMarket::Perp => "perp",
        }
    }

    pub fn ticker_table(self) -> &'static str {
        match self {
            CoinbaseMarket::Spot => COINBASE_TICKER_TABLE,
            CoinbaseMarket::Perp => COINBASE_PERP_TICKER_TABLE,
        }
    }

    pub fn book_table(self) -> &'static str {
        match self {
            CoinbaseMarket::Spot => COINBASE_BOOK_TABLE,
            CoinbaseMarket::Perp => COINBASE_PERP_BOOK_TABLE,
        }
    }

    pub fn trades_table(self) -> &'static str {
        match self {
            CoinbaseMarket::Spot => COINBASE_TRADES_TABLE,
            CoinbaseMarket::Perp => COINBASE_PERP_TRADES_TABLE,
        }
    }
}

/// A table this API can export row by row, and how its rows are keyed to a
/// market (see [`DataTable::key_source`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
// Variants mirror the QuestDB table names, which all end in `_live`.
#[allow(clippy::enum_variant_names)]
pub enum DataTable {
    IndexValuesLive,
    ContractTickerLive,
    ContractBookLive,
    ContractTradesLive,
    CoinbaseTickerLive,
    CoinbaseBookLive,
    CoinbaseTradesLive,
    CoinbasePerpTickerLive,
    CoinbasePerpBookLive,
    CoinbasePerpTradesLive,
    BinanceTickerLive,
    BinanceBookLive,
    BinanceTradesLive,
}

/// Which `Market` field holds the value a table's rows are keyed by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySource {
    IndexId,
    SeriesTicker,
    CoinbaseProduct,
    CoinbasePerpProduct,
    BinanceSymbol,
}

/// How a column's text value from the simple query protocol becomes JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColKind {
    Text,
    Double,
    Long,
    Timestamp,
}

#[derive(Debug, Clone, Copy)]
pub struct Column {
    pub name: &'static str,
    pub kind: ColKind,
}

const fn col(name: &'static str, kind: ColKind) -> Column {
    Column { name, kind }
}

// Column lists in DDL order (`ts` last); a test checks them against `ddl`.
const INDEX_COLUMNS: &[Column] = &[
    col("index_id", ColKind::Text),
    col("source", ColKind::Text),
    col("value", ColKind::Double),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const CONTRACT_TICKER_COLUMNS: &[Column] = &[
    col("ticker", ColKind::Text),
    col("series_ticker", ColKind::Text),
    col("source", ColKind::Text),
    col("floor_strike", ColKind::Double),
    col("price", ColKind::Double),
    col("yes_bid", ColKind::Double),
    col("yes_ask", ColKind::Double),
    col("yes_bid_size", ColKind::Double),
    col("yes_ask_size", ColKind::Double),
    col("last_trade_size", ColKind::Double),
    col("volume", ColKind::Double),
    col("open_interest", ColKind::Double),
    col("dollar_volume", ColKind::Long),
    col("dollar_open_interest", ColKind::Long),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const CONTRACT_BOOK_COLUMNS: &[Column] = &[
    col("ticker", ColKind::Text),
    col("series_ticker", ColKind::Text),
    col("side", ColKind::Text),
    col("kind", ColKind::Text),
    col("source", ColKind::Text),
    col("price", ColKind::Double),
    col("size", ColKind::Double),
    col("seq", ColKind::Long),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const COINBASE_TICKER_COLUMNS: &[Column] = &[
    col("product", ColKind::Text),
    col("source", ColKind::Text),
    col("price", ColKind::Double),
    col("best_bid", ColKind::Double),
    col("best_ask", ColKind::Double),
    col("best_bid_qty", ColKind::Double),
    col("best_ask_qty", ColKind::Double),
    col("volume_24h", ColKind::Double),
    col("low_24h", ColKind::Double),
    col("high_24h", ColKind::Double),
    col("low_52w", ColKind::Double),
    col("high_52w", ColKind::Double),
    col("pct_chg_24h", ColKind::Double),
    col("sequence_num", ColKind::Long),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const COINBASE_BOOK_COLUMNS: &[Column] = &[
    col("product", ColKind::Text),
    col("side", ColKind::Text),
    col("kind", ColKind::Text),
    col("source", ColKind::Text),
    col("price", ColKind::Double),
    col("size", ColKind::Double),
    col("sequence_num", ColKind::Long),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const BINANCE_TICKER_COLUMNS: &[Column] = &[
    col("product", ColKind::Text),
    col("source", ColKind::Text),
    col("best_bid", ColKind::Double),
    col("best_ask", ColKind::Double),
    col("best_bid_qty", ColKind::Double),
    col("best_ask_qty", ColKind::Double),
    col("update_id", ColKind::Long),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const CONTRACT_TRADES_COLUMNS: &[Column] = &[
    col("ticker", ColKind::Text),
    col("series_ticker", ColKind::Text),
    col("taker_side", ColKind::Text),
    col("kind", ColKind::Text),
    col("source", ColKind::Text),
    col("trade_id", ColKind::Text),
    col("price", ColKind::Double),
    col("size", ColKind::Double),
    col("seq", ColKind::Long),
    col("sent_at", ColKind::Timestamp),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];
const COINBASE_TRADES_COLUMNS: &[Column] = &[
    col("product", ColKind::Text),
    col("maker_side", ColKind::Text),
    col("kind", ColKind::Text),
    col("source", ColKind::Text),
    col("trade_id", ColKind::Long),
    col("price", ColKind::Double),
    col("size", ColKind::Double),
    col("sequence_num", ColKind::Long),
    col("sent_at", ColKind::Timestamp),
    col("received_at", ColKind::Timestamp),
    col("ts", ColKind::Timestamp),
];

impl DataTable {
    pub const ALL: [DataTable; 13] = [
        DataTable::IndexValuesLive,
        DataTable::ContractTickerLive,
        DataTable::ContractBookLive,
        DataTable::ContractTradesLive,
        DataTable::CoinbaseTickerLive,
        DataTable::CoinbaseBookLive,
        DataTable::CoinbaseTradesLive,
        DataTable::CoinbasePerpTickerLive,
        DataTable::CoinbasePerpBookLive,
        DataTable::CoinbasePerpTradesLive,
        DataTable::BinanceTickerLive,
        DataTable::BinanceBookLive,
        DataTable::BinanceTradesLive,
    ];

    pub fn name(self) -> &'static str {
        match self {
            DataTable::IndexValuesLive => INDEX_TABLE,
            DataTable::ContractTickerLive => CONTRACT_TICKER_TABLE,
            DataTable::ContractBookLive => CONTRACT_BOOK_TABLE,
            DataTable::ContractTradesLive => CONTRACT_TRADES_TABLE,
            DataTable::CoinbaseTickerLive => COINBASE_TICKER_TABLE,
            DataTable::CoinbaseBookLive => COINBASE_BOOK_TABLE,
            DataTable::CoinbaseTradesLive => COINBASE_TRADES_TABLE,
            DataTable::CoinbasePerpTickerLive => COINBASE_PERP_TICKER_TABLE,
            DataTable::CoinbasePerpBookLive => COINBASE_PERP_BOOK_TABLE,
            DataTable::CoinbasePerpTradesLive => COINBASE_PERP_TRADES_TABLE,
            DataTable::BinanceTickerLive => BINANCE_TICKER_TABLE,
            DataTable::BinanceBookLive => BINANCE_BOOK_TABLE,
            DataTable::BinanceTradesLive => BINANCE_TRADES_TABLE,
        }
    }

    /// Short URL-friendly name accepted by [`DataTable::parse`].
    pub fn alias(self) -> &'static str {
        match self {
            DataTable::IndexValuesLive => "index-live",
            DataTable::ContractTickerLive => "ticker",
            DataTable::ContractBookLive => "book",
            DataTable::ContractTradesLive => "trades",
            DataTable::CoinbaseTickerLive => "coinbase-ticker",
            DataTable::CoinbaseBookLive => "coinbase-book",
            DataTable::CoinbaseTradesLive => "coinbase-trades",
            DataTable::CoinbasePerpTickerLive => "perp-ticker",
            DataTable::CoinbasePerpBookLive => "perp-book",
            DataTable::CoinbasePerpTradesLive => "perp-trades",
            DataTable::BinanceTickerLive => "binance-ticker",
            DataTable::BinanceBookLive => "binance-book",
            DataTable::BinanceTradesLive => "binance-trades",
        }
    }

    /// The table name or alias, case-insensitively and with `-` and `_`
    /// interchangeable.
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim().to_ascii_lowercase().replace('-', "_");
        Self::ALL.into_iter().find(|t| t.name() == s || t.alias().replace('-', "_") == s)
    }

    pub fn key_source(self) -> KeySource {
        match self {
            DataTable::IndexValuesLive => KeySource::IndexId,
            DataTable::ContractTickerLive | DataTable::ContractBookLive | DataTable::ContractTradesLive => {
                KeySource::SeriesTicker
            }
            DataTable::CoinbaseTickerLive | DataTable::CoinbaseBookLive | DataTable::CoinbaseTradesLive => {
                KeySource::CoinbaseProduct
            }
            DataTable::CoinbasePerpTickerLive | DataTable::CoinbasePerpBookLive | DataTable::CoinbasePerpTradesLive => {
                KeySource::CoinbasePerpProduct
            }
            DataTable::BinanceTickerLive | DataTable::BinanceBookLive | DataTable::BinanceTradesLive => {
                KeySource::BinanceSymbol
            }
        }
    }

    /// The symbol column a market's rows are selected by.
    pub fn key_column(self) -> &'static str {
        match self.key_source() {
            KeySource::IndexId => "index_id",
            KeySource::SeriesTicker => "series_ticker",
            KeySource::CoinbaseProduct | KeySource::CoinbasePerpProduct | KeySource::BinanceSymbol => "product",
        }
    }

    /// The price column a downsampled series is read from, for the tables
    /// that have one (see `Questdb::sample_series`).
    pub fn value_column(self) -> Option<&'static str> {
        match self {
            DataTable::IndexValuesLive => Some("value"),
            DataTable::CoinbaseTickerLive | DataTable::CoinbasePerpTickerLive => Some("price"),
            DataTable::ContractTickerLive
            | DataTable::ContractBookLive
            | DataTable::ContractTradesLive
            | DataTable::CoinbaseBookLive
            | DataTable::CoinbaseTradesLive
            | DataTable::CoinbasePerpBookLive
            | DataTable::CoinbasePerpTradesLive
            | DataTable::BinanceTickerLive
            | DataTable::BinanceBookLive
            | DataTable::BinanceTradesLive => None,
        }
    }

    pub fn columns(self) -> &'static [Column] {
        match self {
            DataTable::IndexValuesLive => INDEX_COLUMNS,
            DataTable::ContractTickerLive => CONTRACT_TICKER_COLUMNS,
            DataTable::ContractBookLive => CONTRACT_BOOK_COLUMNS,
            DataTable::CoinbaseTickerLive | DataTable::CoinbasePerpTickerLive => COINBASE_TICKER_COLUMNS,
            DataTable::CoinbaseBookLive | DataTable::CoinbasePerpBookLive | DataTable::BinanceBookLive => {
                COINBASE_BOOK_COLUMNS
            }
            DataTable::ContractTradesLive => CONTRACT_TRADES_COLUMNS,
            DataTable::CoinbaseTradesLive | DataTable::CoinbasePerpTradesLive | DataTable::BinanceTradesLive => {
                COINBASE_TRADES_COLUMNS
            }
            DataTable::BinanceTickerLive => BINANCE_TICKER_COLUMNS,
        }
    }

    /// The `CREATE TABLE IF NOT EXISTS` statement `ensure_tables` runs.
    fn ddl(self) -> String {
        match self {
            DataTable::IndexValuesLive => format!(
                "CREATE TABLE IF NOT EXISTS {INDEX_TABLE} (\
                    index_id SYMBOL CAPACITY 256 CACHE INDEX, \
                    source SYMBOL, \
                    value DOUBLE, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, index_id);"
            ),
            DataTable::ContractTickerLive => format!(
                "CREATE TABLE IF NOT EXISTS {CONTRACT_TICKER_TABLE} (\
                    ticker SYMBOL CAPACITY 65536 CACHE INDEX, \
                    series_ticker SYMBOL CAPACITY 256 CACHE, \
                    source SYMBOL, \
                    floor_strike DOUBLE, \
                    price DOUBLE, \
                    yes_bid DOUBLE, yes_ask DOUBLE, \
                    yes_bid_size DOUBLE, yes_ask_size DOUBLE, \
                    last_trade_size DOUBLE, \
                    volume DOUBLE, \
                    open_interest DOUBLE, \
                    dollar_volume LONG, \
                    dollar_open_interest LONG, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, ticker);"
            ),
            DataTable::ContractBookLive => format!(
                "CREATE TABLE IF NOT EXISTS {CONTRACT_BOOK_TABLE} (\
                    ticker SYMBOL CAPACITY 65536 CACHE INDEX, \
                    series_ticker SYMBOL CAPACITY 256 CACHE, \
                    side SYMBOL, \
                    kind SYMBOL, \
                    source SYMBOL, \
                    price DOUBLE, \
                    size DOUBLE, \
                    seq LONG, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, ticker, seq, side, price);"
            ),
            DataTable::CoinbaseTickerLive | DataTable::CoinbasePerpTickerLive => format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                    product SYMBOL CAPACITY 256 CACHE INDEX, \
                    source SYMBOL, \
                    price DOUBLE, \
                    best_bid DOUBLE, best_ask DOUBLE, \
                    best_bid_qty DOUBLE, best_ask_qty DOUBLE, \
                    volume_24h DOUBLE, low_24h DOUBLE, high_24h DOUBLE, \
                    low_52w DOUBLE, high_52w DOUBLE, \
                    pct_chg_24h DOUBLE, \
                    sequence_num LONG, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, product);",
                self.name()
            ),
            DataTable::BinanceTickerLive => format!(
                "CREATE TABLE IF NOT EXISTS {BINANCE_TICKER_TABLE} (\
                    product SYMBOL CAPACITY 256 CACHE INDEX, \
                    source SYMBOL, \
                    best_bid DOUBLE, best_ask DOUBLE, \
                    best_bid_qty DOUBLE, best_ask_qty DOUBLE, \
                    update_id LONG, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, product, update_id);"
            ),
            DataTable::CoinbaseBookLive | DataTable::CoinbasePerpBookLive | DataTable::BinanceBookLive => format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                    product SYMBOL CAPACITY 256 CACHE INDEX, \
                    side SYMBOL, \
                    kind SYMBOL, \
                    source SYMBOL, \
                    price DOUBLE, \
                    size DOUBLE, \
                    sequence_num LONG, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, product, side, price);",
                self.name()
            ),
            DataTable::ContractTradesLive => format!(
                "CREATE TABLE IF NOT EXISTS {CONTRACT_TRADES_TABLE} (\
                    ticker SYMBOL CAPACITY 65536 CACHE INDEX, \
                    series_ticker SYMBOL CAPACITY 256 CACHE, \
                    taker_side SYMBOL, \
                    kind SYMBOL, \
                    source SYMBOL, \
                    trade_id VARCHAR, \
                    price DOUBLE, \
                    size DOUBLE, \
                    seq LONG, \
                    sent_at TIMESTAMP, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, ticker, trade_id);"
            ),
            DataTable::CoinbaseTradesLive | DataTable::CoinbasePerpTradesLive | DataTable::BinanceTradesLive => format!(
                "CREATE TABLE IF NOT EXISTS {} (\
                    product SYMBOL CAPACITY 256 CACHE INDEX, \
                    maker_side SYMBOL, \
                    kind SYMBOL, \
                    source SYMBOL, \
                    trade_id LONG, \
                    price DOUBLE, \
                    size DOUBLE, \
                    sequence_num LONG, \
                    sent_at TIMESTAMP, \
                    received_at TIMESTAMP, \
                    ts TIMESTAMP\
                 ) TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, product, trade_id);",
                self.name()
            ),
        }
    }
}

/// One Kalshi `ticker` frame of one market. Fields Kalshi left out stay NULL.
#[derive(Debug, Clone)]
pub struct ContractTickerRow {
    pub series_ticker: String,
    pub ticker: String,
    pub floor_strike: Option<f64>,
    /// Last trade price, in dollars.
    pub price: Option<f64>,
    pub yes_bid: Option<f64>,
    pub yes_ask: Option<f64>,
    pub yes_bid_size: Option<f64>,
    pub yes_ask_size: Option<f64>,
    pub last_trade_size: Option<f64>,
    pub volume: Option<f64>,
    pub open_interest: Option<f64>,
    pub dollar_volume: Option<i64>,
    pub dollar_open_interest: Option<i64>,
    /// Designated timestamp: Kalshi's `ts_ms`.
    pub ts_ms: i64,
    pub received_at_ms: i64,
    pub source: &'static str,
}

/// Whether a book row comes from a full snapshot or a change after one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookKind {
    Snapshot,
    /// Kalshi: `size` is the signed change at the level.
    Delta,
    /// Coinbase: `size` is the new absolute size at the level.
    Update,
}

impl BookKind {
    pub fn as_str(self) -> &'static str {
        match self {
            BookKind::Snapshot => "snapshot",
            BookKind::Delta => "delta",
            BookKind::Update => "update",
        }
    }
}

/// One level of a Kalshi orderbook snapshot, or one delta.
#[derive(Debug, Clone)]
pub struct ContractBookRow {
    pub series_ticker: String,
    pub ticker: String,
    /// `yes` or `no`: both sides are resting bids, see `kalshi::book`.
    pub side: &'static str,
    pub kind: BookKind,
    /// In dollars.
    pub price: f64,
    /// Resting contracts (snapshot) or the signed change (delta).
    pub size: f64,
    /// Kalshi's per-subscription sequence number of the frame.
    pub seq: u64,
    /// Designated timestamp: the frame's `ts_ms` when present.
    pub ts_ms: i64,
    pub received_at_ms: i64,
    pub source: &'static str,
}

/// One Kalshi trade.
#[derive(Debug, Clone)]
pub struct ContractTradeRow {
    pub series_ticker: String,
    pub ticker: String,
    /// `yes` or `no`: the outcome the aggressor bought.
    pub taker_side: &'static str,
    /// Privately negotiated rather than matched against the book.
    pub block: bool,
    pub trade_id: String,
    /// Yes price, in dollars.
    pub price: f64,
    /// In contracts.
    pub size: f64,
    /// Kalshi's per-subscription sequence number of the frame.
    pub seq: u64,
    /// Designated timestamp: when the trade happened.
    pub ts_ms: i64,
    pub sent_at_ms: Option<i64>,
    pub received_at_ms: i64,
    pub source: &'static str,
}

/// One Coinbase `ticker` event of one product (e.g. `BTC-USD`).
#[derive(Debug, Clone)]
pub struct CoinbaseTickerRow {
    pub market: CoinbaseMarket,
    pub product: String,
    pub price: Option<f64>,
    pub best_bid: Option<f64>,
    pub best_ask: Option<f64>,
    pub best_bid_qty: Option<f64>,
    pub best_ask_qty: Option<f64>,
    pub volume_24h: Option<f64>,
    pub low_24h: Option<f64>,
    pub high_24h: Option<f64>,
    pub low_52w: Option<f64>,
    pub high_52w: Option<f64>,
    pub pct_chg_24h: Option<f64>,
    /// Per-connection message counter.
    pub sequence_num: u64,
    /// Designated timestamp: Coinbase's send time, in ns.
    pub ts_ns: i64,
    pub received_at_ms: i64,
    pub source: &'static str,
}

/// One level of a Coinbase level2 snapshot, or one update.
#[derive(Debug, Clone)]
pub struct CoinbaseBookRow {
    pub market: CoinbaseMarket,
    pub product: String,
    /// `bid` or `offer`.
    pub side: &'static str,
    pub kind: BookKind,
    pub price: f64,
    /// Absolute size at the level; `0` means the level is gone.
    pub size: f64,
    pub sequence_num: u64,
    /// Designated timestamp: the update's `event_time`, in ns.
    pub ts_ns: i64,
    /// Coinbase's send time for the frame, in ns.
    pub received_at_ns: i64,
    pub source: &'static str,
}

/// One Coinbase trade.
#[derive(Debug, Clone)]
pub struct CoinbaseTradeRow {
    pub market: CoinbaseMarket,
    pub product: String,
    /// `buy` or `sell`: the resting order's side, so the aggressor took the other.
    pub maker_side: &'static str,
    /// `Snapshot` for trades made before the subscription, else `Update`.
    pub kind: BookKind,
    pub trade_id: i64,
    pub price: f64,
    pub size: f64,
    pub sequence_num: u64,
    /// Designated timestamp: when the trade happened, in ns.
    pub ts_ns: i64,
    /// Coinbase's send time for the frame, in ns.
    pub sent_at_ns: i64,
    pub received_at_ns: i64,
    pub source: &'static str,
}

/// One Binance `bookTicker` update: the best bid and ask after a change.
#[derive(Debug, Clone)]
pub struct BinanceTickerRow {
    pub product: String,
    pub best_bid: f64,
    pub best_ask: f64,
    pub best_bid_qty: f64,
    pub best_ask_qty: f64,
    /// Binance's order book update id, shared with the depth stream.
    pub update_id: i64,
    /// Designated timestamp too: the stream carries no exchange time.
    pub received_at_ns: i64,
    pub source: &'static str,
}

/// One level of a Binance book snapshot, or one change (see `feeds::binance`).
#[derive(Debug, Clone)]
pub struct BinanceBookRow {
    pub product: String,
    /// `bid` or `offer`, as in the Coinbase tables.
    pub side: &'static str,
    pub kind: BookKind,
    pub price: f64,
    /// Absolute size at the level; `0` means the level is gone.
    pub size: f64,
    /// Final update id of the depth event (or of the snapshot's book).
    pub sequence_num: i64,
    /// Designated timestamp: the depth event's time, in ns.
    pub ts_ns: i64,
    pub received_at_ns: i64,
    pub source: &'static str,
}

/// One Binance trade.
#[derive(Debug, Clone)]
pub struct BinanceTradeRow {
    pub product: String,
    /// `bid` or `offer`: the resting order's side.
    pub maker_side: &'static str,
    pub trade_id: i64,
    pub price: f64,
    pub size: f64,
    /// Designated timestamp: when the trade happened, in ns.
    pub ts_ns: i64,
    /// Binance's event time, in ns.
    pub sent_at_ns: i64,
    pub received_at_ns: i64,
    pub source: &'static str,
}

/// Anything the ILP writer can persist.
#[derive(Debug, Clone)]
pub enum Row {
    Index(IndexRow),
    ContractTicker(Box<ContractTickerRow>),
    ContractBook(ContractBookRow),
    CoinbaseTicker(Box<CoinbaseTickerRow>),
    CoinbaseBook(CoinbaseBookRow),
    ContractTrade(Box<ContractTradeRow>),
    CoinbaseTrade(Box<CoinbaseTradeRow>),
    BinanceTicker(BinanceTickerRow),
    BinanceBook(BinanceBookRow),
    BinanceTrade(BinanceTradeRow),
}

impl From<IndexRow> for Row {
    fn from(row: IndexRow) -> Self {
        Row::Index(row)
    }
}

impl From<ContractTickerRow> for Row {
    fn from(row: ContractTickerRow) -> Self {
        Row::ContractTicker(Box::new(row))
    }
}

impl From<ContractBookRow> for Row {
    fn from(row: ContractBookRow) -> Self {
        Row::ContractBook(row)
    }
}

impl From<CoinbaseTickerRow> for Row {
    fn from(row: CoinbaseTickerRow) -> Self {
        Row::CoinbaseTicker(Box::new(row))
    }
}

impl From<CoinbaseBookRow> for Row {
    fn from(row: CoinbaseBookRow) -> Self {
        Row::CoinbaseBook(row)
    }
}

impl From<ContractTradeRow> for Row {
    fn from(row: ContractTradeRow) -> Self {
        Row::ContractTrade(Box::new(row))
    }
}

impl From<CoinbaseTradeRow> for Row {
    fn from(row: CoinbaseTradeRow) -> Self {
        Row::CoinbaseTrade(Box::new(row))
    }
}

/// Row count and time span of the rows one market key owns in one table.
///
/// Deliberately count + span only: `sum(CASE WHEN ts > dateadd(...))` and
/// `last/min/max(value)` forced a non-vectorized scan, and the book tables
/// hold tens of millions of rows.
#[derive(Debug, Clone, Default, Serialize)]
pub struct TableSummary {
    pub table: &'static str,
    pub rows: i64,
    pub first_ts: Option<String>,
    pub last_ts: Option<String>,
}

/// One table plus the value of its key column that selects a market's rows.
#[derive(Debug, Clone, Copy)]
pub struct SummaryKey<'a> {
    pub table: DataTable,
    pub key: &'a str,
}

/// A [`TableSummary`] under construction for one key, carried across
/// refreshes by `feeds::summary`: every row with `ts < next_us` has been
/// counted. `next_us` is `None` before the first window.
#[derive(Debug, Clone, Default)]
pub struct SummaryProgress {
    rows: i64,
    first_ts: Option<String>,
    last_ts: Option<String>,
    next_us: Option<i64>,
}

impl SummaryProgress {
    fn summary(&self, table: DataTable) -> TableSummary {
        TableSummary {
            table: table.name(),
            rows: self.rows,
            first_ts: self.first_ts.clone(),
            last_ts: self.last_ts.clone(),
        }
    }
}

/// The one statement behind [`Questdb::advance_summaries`]: the key's rows
/// with `ts` in `[start_us, end_us)`. `count()` is the cost (a filtered scan
/// of the partitions the window touches); `min`/`max` of the designated
/// timestamp ride along in the same pass, so one query beats three.
fn summary_sql(key: SummaryKey<'_>, start_us: i64, end_us: i64) -> String {
    let value = key.key.replace('\'', "''");
    format!(
        "SELECT count() AS rows, cast(min(ts) AS string) AS first_ts, cast(max(ts) AS string) AS last_ts \
         FROM {} WHERE {} = '{value}' AND ts >= '{}' AND ts < '{}'",
        key.table.name(),
        key.table.key_column(),
        ts_literal_us(start_us),
        ts_literal_us(end_us),
    )
}

/// The window starting at `cursor`: up to the next UTC day boundary, so one
/// query reads one `PARTITION BY DAY` partition, clipped to `end_us`; `None`
/// once the range is exhausted.
fn next_day_window(cursor: i64, end_us: i64) -> Option<(i64, i64)> {
    const DAY: i64 = 24 * 3_600 * 1_000_000;
    (cursor < end_us).then(|| (cursor, (cursor.div_euclid(DAY) + 1).saturating_mul(DAY).min(end_us)))
}

/// The first data row of a simple-query response, if any.
fn first_row(messages: Vec<SimpleQueryMessage>) -> Option<SimpleQueryRow> {
    messages.into_iter().find_map(|m| match m {
        SimpleQueryMessage::Row(r) => Some(r),
        _ => None,
    })
}

/// See [`Questdb::data_bounds`].
async fn bounds(client: &Client, table: DataTable) -> Result<Option<(i64, i64)>, tokio_postgres::Error> {
    let sql = format!("SELECT cast(min(ts) AS long), cast(max(ts) AS long) FROM {}", table.name());
    let row = first_row(client.simple_query(&sql).await?);
    Ok(row.and_then(|r| Some((r.get(0)?.parse().ok()?, r.get(1)?.parse().ok()?))))
}

/// A row of `wal_tables()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalStatus {
    pub suspended: bool,
    /// Last transaction applied to the table (visible to queries).
    pub writer_txn: i64,
    /// Last transaction committed to the WAL.
    pub sequencer_txn: i64,
}

#[derive(Clone)]
pub struct Questdb {
    pub ilp: mpsc::Sender<Row>,
    /// Binance rows have a queue and writer of their own, so that a burst
    /// there never fills the queue the Kalshi and Coinbase rows share.
    pub binance_ilp: mpsc::Sender<Row>,
    pg_conninfo: String,
}

impl Questdb {
    /// Creates the tables over PGWire first (so ILP never auto-creates them
    /// without DEDUP), then starts the ILP writer thread.
    pub async fn connect(ilp_conf: &str, pg_conninfo: String) -> Result<Self> {
        let (tx, rx) = mpsc::channel(ILP_QUEUE);
        let (binance_tx, binance_rx) = mpsc::channel(ILP_QUEUE);
        let db = Self { ilp: tx, binance_ilp: binance_tx, pg_conninfo };
        db.ensure_tables().await?;
        start_ilp_writer("questdb-ilp", ilp_conf.to_string(), rx)?;
        start_ilp_writer("questdb-ilp-binance", ilp_conf.to_string(), binance_rx)?;
        Ok(db)
    }

    async fn pg(&self) -> Result<Client, tokio_postgres::Error> {
        let (client, connection) = tokio_postgres::connect(&self.pg_conninfo, NoTls).await?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::debug!(error = %e, "questdb pg connection closed");
            }
        });
        Ok(client)
    }

    pub async fn ensure_tables(&self) -> Result<()> {
        let client = self.pg().await.context("connecting to questdb pgwire")?;
        for table in DataTable::ALL {
            client.batch_execute(&table.ddl()).await.with_context(|| format!("creating {}", table.name()))?;
            tracing::info!(table = table.name(), "ensured questdb table");
        }
        Ok(())
    }

    /// Microseconds since the epoch of the first and last row of `table`, or
    /// `None` when it is empty. Unfiltered on purpose: without a WHERE these
    /// come from partition metadata in well under a second, while a key
    /// filter would make them a scan of the whole table.
    pub async fn data_bounds(&self, table: DataTable) -> Result<Option<(i64, i64)>, tokio_postgres::Error> {
        bounds(&self.pg().await?, table).await
    }

    /// The UTC days `table` holds a partition for, oldest first, read from
    /// partition metadata rather than the rows. An O3 split of a day shows
    /// up as an extra partition with the same day, so the list is
    /// deduplicated.
    pub async fn partition_days(&self, table: DataTable) -> Result<Vec<NaiveDate>, tokio_postgres::Error> {
        let sql = format!(
            "SELECT cast(minTimestamp AS long) FROM table_partitions('{}') WHERE minTimestamp IS NOT NULL",
            table.name()
        );
        let mut days: Vec<NaiveDate> = self
            .pg()
            .await?
            .simple_query(&sql)
            .await?
            .into_iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => r.get(0)?.parse::<i64>().ok(),
                _ => None,
            })
            .filter_map(|us| Some(DateTime::<Utc>::from_timestamp_micros(us)?.date_naive()))
            .collect();
        days.sort_unstable();
        days.dedup();
        Ok(days)
    }

    /// Row count per hour of `day` (0..=23), ascending, empty hours left out.
    pub async fn hour_counts(
        &self,
        table: DataTable,
        day: NaiveDate,
    ) -> Result<Vec<(u32, u64)>, tokio_postgres::Error> {
        let (start_us, end_us) = day_bounds_us(day);
        let sql = format!(
            "SELECT hour(ts) h, count() c FROM {} WHERE ts >= '{}' AND ts < '{}' ORDER BY h",
            table.name(),
            ts_literal_us(start_us),
            ts_literal_us(end_us),
        );
        let rows = self.pg().await?.simple_query(&sql).await?;
        Ok(rows
            .into_iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((r.get(0)?.parse().ok()?, r.get(1)?.parse().ok()?)),
                _ => None,
            })
            .collect())
    }

    /// `table`'s WAL progress; `None` if QuestDB does not list it as a WAL
    /// table.
    pub async fn wal_status(&self, table: DataTable) -> Result<Option<WalStatus>, tokio_postgres::Error> {
        let sql =
            format!("SELECT suspended, writerTxn, sequencerTxn FROM wal_tables() WHERE name = '{}'", table.name());
        let row = first_row(self.pg().await?.simple_query(&sql).await?);
        Ok(row.and_then(|r| {
            Some(WalStatus {
                suspended: r.get(0)? == "true",
                writer_txn: r.get(1)?.parse().ok()?,
                sequencer_txn: r.get(2)?.parse().ok()?,
            })
        }))
    }

    /// Drops `table`'s partition for `day`. Irreversible.
    pub async fn drop_day(&self, table: DataTable, day: NaiveDate) -> Result<(), tokio_postgres::Error> {
        let sql = format!("ALTER TABLE {} DROP PARTITION LIST '{}'", table.name(), day.format("%Y-%m-%d"));
        self.pg().await?.batch_execute(&sql).await
    }

    /// Every row of `table` for `key` with `ts` in `[start_us, end_us)`, in
    /// `ts` order, over one PGWire connection.
    ///
    /// The range is walked as consecutive half-open time windows, one bounded
    /// query each, sized so a window holds roughly `WINDOW_TARGET_ROWS`: no
    /// single query approaches QuestDB's 60 s `query.timeout.sec`, ties on
    /// `ts` (rife in the book tables) can neither drop nor duplicate rows the
    /// way `LIMIT` paging would, and a client that goes away costs at most
    /// one window. That last point matters because dropping the query stream
    /// does not cancel the query: tokio-postgres keeps paging the rest of the
    /// response before the connection is closed.
    ///
    /// Rows are pulled only as the returned stream is polled, so a slow
    /// consumer backpressures QuestDB instead of buffering here. Connection
    /// failures surface from this call; query failures come through the
    /// stream.
    pub async fn stream_data(
        &self,
        table: DataTable,
        key: String,
        start_us: i64,
        end_us: i64,
    ) -> Result<DataStream, tokio_postgres::Error> {
        let client = self.pg().await?;
        Ok(Box::pin(async_stream::try_stream! {
            let cols = table.columns();
            let mut cursor = start_us;
            let mut size = WINDOW_START;
            while let Some((lo, hi)) = next_window(cursor, end_us, size) {
                let sql = window_sql(table, &key, lo, hi);
                // Bound first: `try_stream!` cannot rewrite a `?` hidden inside `pin!`.
                let rows = client.simple_query_raw(&sql).await?;
                let mut rows = std::pin::pin!(rows);
                let mut n = 0usize;
                let mut buf = Vec::new();
                while let Some(msg) = rows.try_next().await? {
                    if let SimpleQueryMessage::Row(r) = msg {
                        n += 1;
                        let ts = r.get(cols.len() - 1).unwrap_or_default().to_string();
                        buf.clear();
                        encode_row(cols, |i| r.get(i), &mut buf);
                        // `encode_row` only writes serde_json output, which is UTF-8.
                        let json = String::from_utf8(buf.clone()).expect("encode_row writes UTF-8");
                        yield DataRow { ts, json };
                    }
                }
                cursor = hi;
                size = next_size(size, n);
            }
        }))
    }

    /// `table`'s price for `key` over `[start_us, end_us)`, one point per
    /// `step_s` bucket (the bucket's last value), oldest first, as
    /// `(bucket start ms, value)`. Empty buckets and null or non-finite
    /// values are left out. `table` must have a `value_column`.
    pub async fn sample_series(
        &self,
        table: DataTable,
        key: &str,
        start_us: i64,
        end_us: i64,
        step_s: i64,
    ) -> Result<Vec<(i64, f64)>, tokio_postgres::Error> {
        let Some(sql) = series_sql(table, key, start_us, end_us, step_s) else { return Ok(Vec::new()) };
        let rows = self.pg().await?.simple_query(&sql).await?;
        Ok(rows
            .into_iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => {
                    let us: i64 = r.get(0)?.parse().ok()?;
                    let v: f64 = r.get(1)?.parse().ok()?;
                    v.is_finite().then_some((us.div_euclid(1_000), v))
                }
                _ => None,
            })
            .collect())
    }

    /// Counts and time spans for `keys`, one summary each, in order, brought
    /// up to each table's current last row by advancing `progress` (one entry
    /// per key, zeroed at startup and kept by the caller between calls).
    ///
    /// Only rows past the key's cursor are counted, in windows of at most one
    /// day partition each, so no single query grows with the table: a full
    /// `count()` of `contract_book_live` had passed QuestDB's 60 s query
    /// timeout. The first call walks the whole history; later ones count
    /// what arrived since. The upper bound is the table's unfiltered
    /// `max(ts)` (partition metadata, cheap) plus one microsecond, which
    /// becomes the next cursor. A row that lands later with an earlier `ts`
    /// is therefore never counted; the live feeds write in order, so that is
    /// confined to rows that land late out of order.
    ///
    /// Uses the simple query protocol with the key inlined: QuestDB's PGWire
    /// has known issues binding parameters, and every key is schema-validated
    /// (`index_id` to `[A-Z0-9_]+`, `series_ticker` to `[A-Z0-9]+`, `product`
    /// to `[A-Z0-9]+-[A-Z0-9]+`) so inlining is safe (quotes are escaped
    /// regardless).
    ///
    /// The queries run sequentially on one connection: each is a filtered
    /// scan of a table the ILP writer is also busy on, so issuing them
    /// concurrently only lengthens them all. Fails on the first error;
    /// `progress` keeps every window counted so far, so a failed or cancelled
    /// call resumes rather than restarts.
    pub async fn advance_summaries(
        &self,
        keys: &[SummaryKey<'_>],
        progress: &mut [SummaryProgress],
    ) -> Result<Vec<TableSummary>, tokio_postgres::Error> {
        assert_eq!(keys.len(), progress.len(), "one SummaryProgress per key");
        let client = self.pg().await?;
        let mut out = Vec::with_capacity(keys.len());
        for (key, p) in keys.iter().zip(progress.iter_mut()) {
            if let Some((min_us, max_us)) = bounds(&client, key.table).await? {
                let end_us = max_us + 1;
                let mut cursor = p.next_us.unwrap_or(min_us);
                while let Some((lo, hi)) = next_day_window(cursor, end_us) {
                    let row = first_row(client.simple_query(&summary_sql(*key, lo, hi)).await?);
                    let col = |i: usize| row.as_ref().and_then(|r| r.get(i)).map(str::to_string);
                    p.rows += col(0).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                    if p.first_ts.is_none() {
                        p.first_ts = col(1);
                    }
                    if let Some(last) = col(2) {
                        p.last_ts = Some(last);
                    }
                    p.next_us = Some(hi);
                    cursor = hi;
                }
            }
            out.push(p.summary(key.table));
        }
        Ok(out)
    }
}

/// One exported row: its `ts` as QuestDB prints it (RFC3339, microseconds)
/// and every column as the text of a compact JSON array in `DataTable::columns`
/// order, as `encode_row` writes it.
#[derive(Debug, Clone)]
pub struct DataRow {
    pub ts: String,
    pub json: String,
}

pub type DataStream = Pin<Box<dyn Stream<Item = Result<DataRow, tokio_postgres::Error>> + Send>>;

/// First window of a data stream, in µs.
const WINDOW_START: i64 = 60 * 1_000_000;
const WINDOW_MIN: i64 = 1_000_000;
const WINDOW_MAX: i64 = 24 * 3_600 * 1_000_000;
/// Rows a window aims for: about 2.5 minutes of `contract_book_live` at
/// today's rate.
const WINDOW_TARGET_ROWS: usize = 50_000;

/// The half-open window starting at `cursor`, clipped to `end_us`; `None`
/// once the range is exhausted.
fn next_window(cursor: i64, end_us: i64, size_us: i64) -> Option<(i64, i64)> {
    (cursor < end_us).then(|| (cursor, cursor.saturating_add(size_us).min(end_us)))
}

/// The next window size after one of `size_us` returned `rows`: doubled
/// while sparse, halved while dense, clamped to `[WINDOW_MIN, WINDOW_MAX]`.
fn next_size(size_us: i64, rows: usize) -> i64 {
    let next = if rows > WINDOW_TARGET_ROWS {
        size_us / 2
    } else if rows < WINDOW_TARGET_ROWS / 4 {
        size_us.saturating_mul(2)
    } else {
        size_us
    };
    next.clamp(WINDOW_MIN, WINDOW_MAX)
}

/// One window's query: every column by name (timestamps pre-formatted by
/// QuestDB so they arrive as RFC3339 text), ordered by the designated
/// timestamp, which is free. `key` comes from a schema-validated market
/// document, never from the client; see `advance_summaries` for the inlining.
fn window_sql(table: DataTable, key: &str, start_us: i64, end_us: i64) -> String {
    let cols = table
        .columns()
        .iter()
        .map(|c| match c.kind {
            ColKind::Timestamp => format!("cast({0} AS string) AS {0}", c.name),
            _ => c.name.to_string(),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let key = key.replace('\'', "''");
    format!(
        "SELECT {cols} FROM {} WHERE {} = '{key}' AND ts >= '{}' AND ts < '{}' ORDER BY ts",
        table.name(),
        table.key_column(),
        ts_literal_us(start_us),
        ts_literal_us(end_us),
    )
}

/// The `SAMPLE BY` query behind `Questdb::sample_series`, or `None` when
/// `table` has no price column. The bucket timestamp is cast in an outer
/// query so the inner one keeps `ts` as its sampling key.
fn series_sql(table: DataTable, key: &str, start_us: i64, end_us: i64, step_s: i64) -> Option<String> {
    let col = table.value_column()?;
    let key = key.replace('\'', "''");
    Some(format!(
        "SELECT cast(ts AS long) AS ts_us, v FROM (\
         SELECT ts, last({col}) AS v FROM {} WHERE {} = '{key}' AND ts >= '{}' AND ts < '{}' \
         SAMPLE BY {step_s}s ALIGN TO CALENDAR) ORDER BY ts_us",
        table.name(),
        table.key_column(),
        ts_literal_us(start_us),
        ts_literal_us(end_us),
    ))
}

/// Appends a simple-query row to `out` as a compact JSON array, one value per
/// column in `cols` order: `get(i)` is column `i`'s text, or `None` for SQL
/// NULL. Numbers become JSON numbers (a non-finite or unparsable one becomes
/// null), everything else a string. Written straight into the buffer rather
/// than through a `serde_json::Value`, which would allocate per column on a
/// path that runs tens of millions of times per export.
fn encode_row<'a>(cols: &[Column], get: impl Fn(usize) -> Option<&'a str>, out: &mut Vec<u8>) {
    out.push(b'[');
    for (i, c) in cols.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        // Writing to a Vec cannot fail, hence the ignored results.
        match (get(i), c.kind) {
            (None, _) => out.extend_from_slice(b"null"),
            // `to_writer` prints a non-finite f64 as null itself.
            (Some(s), ColKind::Double) => match s.parse::<f64>() {
                Ok(d) => _ = serde_json::to_writer(&mut *out, &d),
                Err(_) => out.extend_from_slice(b"null"),
            },
            (Some(s), ColKind::Long) => match s.parse::<i64>() {
                Ok(l) => _ = serde_json::to_writer(&mut *out, &l),
                Err(_) => out.extend_from_slice(b"null"),
            },
            (Some(s), ColKind::Text | ColKind::Timestamp) => _ = serde_json::to_writer(&mut *out, s),
        }
    }
    out.push(b']');
}

/// `[start, end)` of UTC `day` in microseconds.
pub fn day_bounds_us(day: NaiveDate) -> (i64, i64) {
    const DAY: i64 = 24 * 3_600 * 1_000_000;
    let start = day.and_time(NaiveTime::MIN).and_utc().timestamp_micros();
    (start, start + DAY)
}

/// `us` (microseconds, `ts`'s own precision) as a timestamp literal.
pub fn ts_literal_us(us: i64) -> String {
    DateTime::<Utc>::from_timestamp_micros(us).unwrap_or_default().to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn push(buf: &mut Buffer, row: &Row) -> questdb::Result<()> {
    match row {
        Row::Index(row) => push_index(buf, row),
        Row::ContractTicker(row) => push_contract_ticker(buf, row),
        Row::ContractBook(row) => push_contract_book(buf, row),
        Row::CoinbaseTicker(row) => push_coinbase_ticker(buf, row),
        Row::CoinbaseBook(row) => push_coinbase_book(buf, row),
        Row::ContractTrade(row) => push_contract_trade(buf, row),
        Row::CoinbaseTrade(row) => push_coinbase_trade(buf, row),
        Row::BinanceTicker(row) => push_binance_ticker(buf, row),
        Row::BinanceBook(row) => push_binance_book(buf, row),
        Row::BinanceTrade(row) => push_binance_trade(buf, row),
    }
}

fn micros(ms: i64) -> TimestampMicros {
    TimestampMicros::new(ms * 1_000)
}

fn push_contract_ticker(buf: &mut Buffer, row: &ContractTickerRow) -> questdb::Result<()> {
    buf.table(CONTRACT_TICKER_TABLE)?
        .symbol("ticker", row.ticker.as_str())?
        .symbol("series_ticker", row.series_ticker.as_str())?
        .symbol("source", row.source)?
        .column_f64_opt("floor_strike", row.floor_strike)?
        .column_f64_opt("price", row.price)?
        .column_f64_opt("yes_bid", row.yes_bid)?
        .column_f64_opt("yes_ask", row.yes_ask)?
        .column_f64_opt("yes_bid_size", row.yes_bid_size)?
        .column_f64_opt("yes_ask_size", row.yes_ask_size)?
        .column_f64_opt("last_trade_size", row.last_trade_size)?
        .column_f64_opt("volume", row.volume)?
        .column_f64_opt("open_interest", row.open_interest)?
        .column_i64_opt("dollar_volume", row.dollar_volume)?
        .column_i64_opt("dollar_open_interest", row.dollar_open_interest)?
        .column_ts("received_at", micros(row.received_at_ms))?;
    buf.at(TimestampNanos::new(row.ts_ms * 1_000_000))
}

fn push_contract_book(buf: &mut Buffer, row: &ContractBookRow) -> questdb::Result<()> {
    buf.table(CONTRACT_BOOK_TABLE)?
        .symbol("ticker", row.ticker.as_str())?
        .symbol("series_ticker", row.series_ticker.as_str())?
        .symbol("side", row.side)?
        .symbol("kind", row.kind.as_str())?
        .symbol("source", row.source)?
        .column_f64("price", row.price)?
        .column_f64("size", row.size)?
        .column_i64("seq", row.seq as i64)?
        .column_ts("received_at", micros(row.received_at_ms))?;
    buf.at(TimestampNanos::new(row.ts_ms * 1_000_000))
}

fn push_coinbase_ticker(buf: &mut Buffer, row: &CoinbaseTickerRow) -> questdb::Result<()> {
    buf.table(row.market.ticker_table())?
        .symbol("product", row.product.as_str())?
        .symbol("source", row.source)?
        .column_f64_opt("price", row.price)?
        .column_f64_opt("best_bid", row.best_bid)?
        .column_f64_opt("best_ask", row.best_ask)?
        .column_f64_opt("best_bid_qty", row.best_bid_qty)?
        .column_f64_opt("best_ask_qty", row.best_ask_qty)?
        .column_f64_opt("volume_24h", row.volume_24h)?
        .column_f64_opt("low_24h", row.low_24h)?
        .column_f64_opt("high_24h", row.high_24h)?
        .column_f64_opt("low_52w", row.low_52w)?
        .column_f64_opt("high_52w", row.high_52w)?
        .column_f64_opt("pct_chg_24h", row.pct_chg_24h)?
        .column_i64("sequence_num", row.sequence_num as i64)?
        .column_ts("received_at", micros(row.received_at_ms))?;
    buf.at(TimestampNanos::new(row.ts_ns))
}

fn push_coinbase_book(buf: &mut Buffer, row: &CoinbaseBookRow) -> questdb::Result<()> {
    buf.table(row.market.book_table())?
        .symbol("product", row.product.as_str())?
        .symbol("side", row.side)?
        .symbol("kind", row.kind.as_str())?
        .symbol("source", row.source)?
        .column_f64("price", row.price)?
        .column_f64("size", row.size)?
        .column_i64("sequence_num", row.sequence_num as i64)?
        .column_ts("received_at", TimestampMicros::new(row.received_at_ns / 1_000))?;
    buf.at(TimestampNanos::new(row.ts_ns))
}

fn push_contract_trade(buf: &mut Buffer, row: &ContractTradeRow) -> questdb::Result<()> {
    let b = buf
        .table(CONTRACT_TRADES_TABLE)?
        .symbol("ticker", row.ticker.as_str())?
        .symbol("series_ticker", row.series_ticker.as_str())?
        .symbol("taker_side", row.taker_side)?
        .symbol("kind", if row.block { "block" } else { "trade" })?
        .symbol("source", row.source)?
        .column_str("trade_id", row.trade_id.as_str())?
        .column_f64("price", row.price)?
        .column_f64("size", row.size)?
        .column_i64("seq", row.seq as i64)?
        .column_ts("received_at", micros(row.received_at_ms))?;
    if let Some(sent) = row.sent_at_ms {
        b.column_ts("sent_at", micros(sent))?;
    }
    buf.at(TimestampNanos::new(row.ts_ms * 1_000_000))
}

fn push_coinbase_trade(buf: &mut Buffer, row: &CoinbaseTradeRow) -> questdb::Result<()> {
    buf.table(row.market.trades_table())?
        .symbol("product", row.product.as_str())?
        .symbol("maker_side", row.maker_side)?
        .symbol("kind", row.kind.as_str())?
        .symbol("source", row.source)?
        .column_i64("trade_id", row.trade_id)?
        .column_f64("price", row.price)?
        .column_f64("size", row.size)?
        .column_i64("sequence_num", row.sequence_num as i64)?
        .column_ts("sent_at", TimestampMicros::new(row.sent_at_ns / 1_000))?
        .column_ts("received_at", TimestampMicros::new(row.received_at_ns / 1_000))?;
    buf.at(TimestampNanos::new(row.ts_ns))
}

fn push_binance_ticker(buf: &mut Buffer, row: &BinanceTickerRow) -> questdb::Result<()> {
    buf.table(BINANCE_TICKER_TABLE)?
        .symbol("product", row.product.as_str())?
        .symbol("source", row.source)?
        .column_f64("best_bid", row.best_bid)?
        .column_f64("best_ask", row.best_ask)?
        .column_f64("best_bid_qty", row.best_bid_qty)?
        .column_f64("best_ask_qty", row.best_ask_qty)?
        .column_i64("update_id", row.update_id)?
        .column_ts("received_at", TimestampMicros::new(row.received_at_ns / 1_000))?;
    buf.at(TimestampNanos::new(row.received_at_ns))
}

fn push_binance_book(buf: &mut Buffer, row: &BinanceBookRow) -> questdb::Result<()> {
    buf.table(BINANCE_BOOK_TABLE)?
        .symbol("product", row.product.as_str())?
        .symbol("side", row.side)?
        .symbol("kind", row.kind.as_str())?
        .symbol("source", row.source)?
        .column_f64("price", row.price)?
        .column_f64("size", row.size)?
        .column_i64("sequence_num", row.sequence_num)?
        .column_ts("received_at", TimestampMicros::new(row.received_at_ns / 1_000))?;
    buf.at(TimestampNanos::new(row.ts_ns))
}

fn push_binance_trade(buf: &mut Buffer, row: &BinanceTradeRow) -> questdb::Result<()> {
    buf.table(BINANCE_TRADES_TABLE)?
        .symbol("product", row.product.as_str())?
        .symbol("maker_side", row.maker_side)?
        .symbol("kind", "update")?
        .symbol("source", row.source)?
        .column_i64("trade_id", row.trade_id)?
        .column_f64("price", row.price)?
        .column_f64("size", row.size)?
        .column_i64("sequence_num", row.trade_id)?
        .column_ts("sent_at", TimestampMicros::new(row.sent_at_ns / 1_000))?
        .column_ts("received_at", TimestampMicros::new(row.received_at_ns / 1_000))?;
    buf.at(TimestampNanos::new(row.ts_ns))
}

fn push_index(buf: &mut Buffer, row: &IndexRow) -> questdb::Result<()> {
    // Symbols must precede regular columns in a row.
    let b = buf
        .table(INDEX_TABLE)?
        .symbol("index_id", row.index_id.as_str())?
        .symbol("source", row.source)?
        .column_f64("value", row.value)?;
    if let Some(received) = row.received_at_ms {
        b.column_ts("received_at", micros(received))?;
    }
    buf.at(TimestampNanos::new(row.ts_ms * 1_000_000))
}

/// `first` plus whatever else arrives on `rx` before `deadline`, capped at
/// `ILP_BATCH`. Returns early when the channel closes so shutdown does not
/// wait out the window. Polls rather than blocking with a timeout: the
/// writer lives on a plain OS thread (`Sender::flush` is blocking), and a
/// few-millisecond wobble is nothing against a half-second window.
fn collect_batch(rx: &mut mpsc::Receiver<Row>, first: Row, deadline: Instant) -> Vec<Row> {
    let mut batch = vec![first];
    while batch.len() < ILP_BATCH {
        match rx.try_recv() {
            Ok(row) => batch.push(row),
            Err(TryRecvError::Empty) => {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                std::thread::sleep(DRAIN_POLL.min(deadline - now));
            }
            Err(TryRecvError::Disconnected) => break,
        }
    }
    batch
}

/// Owns the sync `questdb-rs` sender on its own OS thread. Blocks on the
/// first row, then keeps collecting for `FLUSH_INTERVAL` (or until
/// `ILP_BATCH` rows are queued) and writes the lot in one flush, so live
/// traffic lands within half a second and QuestDB gets a couple of commits
/// per second rather than one per row.
fn start_ilp_writer(name: &'static str, conf: String, mut rx: mpsc::Receiver<Row>) -> Result<()> {
    let mut sender = Sender::from_conf(&conf).context("QUESTDB_ILP_CONF")?;
    let mut buf = sender.new_buffer();
    std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            while let Some(first) = rx.blocking_recv() {
                let started = Instant::now();
                let batch = collect_batch(&mut rx, first, started + FLUSH_INTERVAL);
                for row in &batch {
                    if let Err(e) = push(&mut buf, row) {
                        tracing::error!(error = %e, ?row, "ilp row rejected");
                        buf.clear();
                    }
                }
                if buf.row_count() == 0 {
                    continue;
                }
                match sender.flush(&mut buf) {
                    Ok(()) => {
                        tracing::debug!(rows = batch.len(), ms = started.elapsed().as_millis(), "ilp flush")
                    }
                    Err(e) => {
                        tracing::error!(error = %e, rows = batch.len(), "ilp flush failed; rows dropped");
                        buf.clear();
                    }
                }
            }
            tracing::info!(name, "ilp writer exiting");
        })
        .context("spawning ilp writer thread")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn row() -> Row {
        Row::Index(IndexRow { index_id: "BRTI".into(), value: 1.0, ts_ms: 0, received_at_ms: None, source: "t" })
    }

    #[test]
    fn summary_sql_escapes_and_targets_the_key_and_window() {
        let sql = summary_sql(SummaryKey { table: DataTable::ContractBookLive, key: "KXBTC15M" }, 0, 1_000_000);
        let tail = format!(
            "FROM contract_book_live WHERE series_ticker = 'KXBTC15M' AND ts >= '{}' AND ts < '{}'",
            ts_literal_us(0),
            ts_literal_us(1_000_000)
        );
        assert!(sql.ends_with(&tail), "{sql}");
        for needed in ["count()", "min(ts)", "max(ts)"] {
            assert!(sql.contains(needed), "{sql}");
        }
        for gone in ["dateadd", "now()", "value"] {
            assert!(!sql.contains(gone), "{sql}");
        }
        let sql = summary_sql(SummaryKey { table: DataTable::CoinbaseBookLive, key: "O'Brien" }, 0, 1);
        assert!(sql.contains("WHERE product = 'O''Brien' AND"), "{sql}");
    }

    #[test]
    fn day_windows_align_to_partitions() {
        const DAY: i64 = 24 * 3_600 * 1_000_000;
        assert_eq!(next_day_window(0, 3 * DAY), Some((0, DAY)));
        assert_eq!(next_day_window(DAY + 5, 3 * DAY), Some((DAY + 5, 2 * DAY)));
        assert_eq!(next_day_window(2 * DAY + 1, 2 * DAY + 7), Some((2 * DAY + 1, 2 * DAY + 7)));
        assert_eq!(next_day_window(DAY, DAY), None);
        assert_eq!(next_day_window(-5, 1), Some((-5, 0)));
    }

    #[test]
    fn batch_caps_at_ilp_batch() {
        let (tx, mut rx) = mpsc::channel(ILP_BATCH + 100);
        for _ in 0..ILP_BATCH + 10 {
            tx.try_send(row()).unwrap();
        }
        let started = Instant::now();
        let batch = collect_batch(&mut rx, row(), started + Duration::from_secs(10));
        assert_eq!(batch.len(), ILP_BATCH);
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn batch_waits_out_the_window_for_late_rows() {
        let (tx, mut rx) = mpsc::channel(8);
        tx.try_send(row()).unwrap();
        let late = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            tx.try_send(row()).unwrap();
        });
        let batch = collect_batch(&mut rx, row(), Instant::now() + Duration::from_millis(200));
        late.join().unwrap();
        assert_eq!(batch.len(), 3);
    }

    #[test]
    fn batch_stops_when_the_channel_closes() {
        let (tx, mut rx) = mpsc::channel(8);
        tx.try_send(row()).unwrap();
        tx.try_send(row()).unwrap();
        drop(tx);
        let started = Instant::now();
        let batch = collect_batch(&mut rx, row(), started + Duration::from_secs(10));
        assert_eq!(batch.len(), 3);
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn batch_returns_at_the_deadline_when_idle() {
        let (_tx, mut rx) = mpsc::channel::<Row>(8);
        let started = Instant::now();
        let batch = collect_batch(&mut rx, row(), started + Duration::from_millis(30));
        assert_eq!(batch.len(), 1);
        assert!(started.elapsed() >= Duration::from_millis(30));
    }

    /// End-to-end against a real QuestDB (`docker compose up -d questdb`):
    /// ILP rows land, `advance_summaries` counts them, and `stream_data` walks them
    /// back in order across several windows. Idempotent thanks to DEDUP.
    /// Run with `cargo test -- --ignored live_questdb`.
    #[tokio::test]
    #[ignore]
    async fn live_questdb_roundtrip() {
        let conninfo = "host=localhost port=8812 user=admin password=quest dbname=qdb".to_string();
        let db = Questdb::connect("http::addr=localhost:9000;", conninfo).await.unwrap();
        const N: i64 = 3_000;
        let base_ms: i64 = 1_700_000_000_000; // 2023-11-14T22:13:20Z
        for i in 0..N {
            let row = IndexRow {
                index_id: "ZZTEST".into(),
                value: i as f64,
                ts_ms: base_ms + i * 1_000,
                received_at_ms: (i % 2 == 0).then_some(base_ms + i * 1_000 + 5),
                source: "test",
            };
            db.ilp.send(row.into()).await.unwrap();
        }

        let key = SummaryKey { table: DataTable::IndexValuesLive, key: "ZZTEST" };
        let mut progress = vec![SummaryProgress::default()];
        let started = Instant::now();
        let summary = loop {
            let s = db.advance_summaries(&[key], &mut progress).await.unwrap().remove(0);
            if s.rows >= N {
                break s;
            }
            assert!(started.elapsed() < Duration::from_secs(30), "only {} rows after 30 s", s.rows);
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        assert_eq!(summary.rows, N);
        assert_eq!(summary.first_ts.as_deref(), Some("2023-11-14T22:13:20.000000Z"));
        assert_eq!(summary.last_ts.as_deref(), Some("2023-11-14T23:03:19.000000Z"));

        let (min_us, max_us) = db.data_bounds(DataTable::IndexValuesLive).await.unwrap().unwrap();
        let (first_us, last_us) = (base_ms * 1_000, (base_ms + (N - 1) * 1_000) * 1_000);
        assert!(min_us <= first_us && max_us >= last_us, "{min_us} {max_us}");

        // 50 minutes of one row per second from a 60 s first window: several
        // windows, growing as they come back sparse.
        let stream = db.stream_data(DataTable::IndexValuesLive, "ZZTEST".into(), first_us, last_us + 1).await.unwrap();
        let rows: Vec<DataRow> = stream.try_collect().await.unwrap();
        assert_eq!(rows.len(), N as usize);
        assert!(rows.windows(2).all(|w| w[0].ts < w[1].ts), "rows out of order");
        assert_eq!(
            rows[0].json,
            r#"["ZZTEST","test",0.0,"2023-11-14T22:13:20.005000Z","2023-11-14T22:13:20.000000Z"]"#
        );
        let row1: Value = serde_json::from_str(&rows[1].json).unwrap();
        assert_eq!(row1[3], Value::Null);
        assert_eq!(row1[2], serde_json::json!(1.0));

        // A sub-range is half-open on both ends.
        let stream = db
            .stream_data(
                DataTable::IndexValuesLive,
                "ZZTEST".into(),
                first_us + 1_000_000_000,
                first_us + 1_010_000_000,
            )
            .await
            .unwrap();
        let rows: Vec<DataRow> = stream.try_collect().await.unwrap();
        assert_eq!(rows.len(), 10);
        assert_eq!(rows[0].ts, "2023-11-14T22:30:00.000000Z");

        // Nothing for an unknown key.
        let stream = db.stream_data(DataTable::IndexValuesLive, "NOPE".into(), first_us, last_us + 1).await.unwrap();
        assert!(stream.try_collect::<Vec<_>>().await.unwrap().is_empty());
    }

    /// Trades against a real QuestDB, like `live_questdb_roundtrip`: two with
    /// one timestamp stay two, and a trade sent again is stored once.
    #[tokio::test]
    #[ignore]
    async fn live_questdb_trades() {
        let conninfo = "host=localhost port=8812 user=admin password=quest dbname=qdb".to_string();
        let db = Questdb::connect("http::addr=localhost:9000;", conninfo).await.unwrap();
        let ts_ms: i64 = 1_700_000_000_000;
        let kalshi = |id: &str, sent_at_ms| ContractTradeRow {
            series_ticker: "ZZTEST".into(),
            ticker: "ZZTEST-1".into(),
            taker_side: "no",
            block: false,
            trade_id: id.into(),
            price: 0.36,
            size: 136.0,
            seq: 2,
            ts_ms,
            sent_at_ms,
            received_at_ms: ts_ms + 9,
            source: "test",
        };
        let coinbase = |market, trade_id| CoinbaseTradeRow {
            market,
            product: "ZZ-TEST".into(),
            maker_side: "buy",
            kind: BookKind::Update,
            trade_id,
            price: 46_154.5,
            size: 0.25,
            sequence_num: 4,
            ts_ns: ts_ms * 1_000_000 + 118_388_000,
            sent_at_ns: ts_ms * 1_000_000 + 187_035_510,
            received_at_ns: ts_ms * 1_000_000 + 220_000_000,
            source: "test",
        };
        for row in [kalshi("a", Some(ts_ms + 3)), kalshi("b", None), kalshi("a", Some(ts_ms + 3))] {
            db.ilp.send(row.into()).await.unwrap();
        }
        for market in [CoinbaseMarket::Spot, CoinbaseMarket::Perp] {
            for id in [7, 8, 7] {
                db.ilp.send(coinbase(market, id).into()).await.unwrap();
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        let read = async |table, key: &str| -> Vec<Value> {
            let stream = db.stream_data(table, key.into(), ts_ms * 1_000, (ts_ms + 1_000) * 1_000).await.unwrap();
            let rows: Vec<DataRow> = stream.try_collect().await.unwrap();
            let mut rows: Vec<Value> = rows.iter().map(|r| serde_json::from_str(&r.json).unwrap()).collect();
            rows.sort_by_key(|r| r.to_string());
            rows
        };
        let (at, sent, got) =
            ("2023-11-14T22:13:20.000000Z", "2023-11-14T22:13:20.003000Z", "2023-11-14T22:13:20.009000Z");
        assert_eq!(
            read(DataTable::ContractTradesLive, "ZZTEST").await,
            vec![
                serde_json::json!(["ZZTEST-1", "ZZTEST", "no", "trade", "test", "a", 0.36, 136.0, 2, sent, got, at]),
                serde_json::json!(["ZZTEST-1", "ZZTEST", "no", "trade", "test", "b", 0.36, 136.0, 2, null, got, at]),
            ]
        );
        for table in [DataTable::CoinbaseTradesLive, DataTable::CoinbasePerpTradesLive] {
            let row = |id: i64| {
                serde_json::json!([
                    "ZZ-TEST",
                    "buy",
                    "update",
                    "test",
                    id,
                    46_154.5,
                    0.25,
                    4,
                    "2023-11-14T22:13:20.187035Z",
                    "2023-11-14T22:13:20.220000Z",
                    "2023-11-14T22:13:20.118388Z"
                ])
            };
            assert_eq!(read(table, "ZZ-TEST").await, vec![row(7), row(8)]);
        }
    }

    #[test]
    fn data_table_parses_names_and_aliases() {
        for t in DataTable::ALL {
            assert_eq!(DataTable::parse(t.name()), Some(t));
            assert_eq!(DataTable::parse(t.alias()), Some(t));
            assert_eq!(DataTable::parse(&t.name().replace('_', "-").to_uppercase()), Some(t));
        }
        assert_eq!(DataTable::parse("book"), Some(DataTable::ContractBookLive));
        assert_eq!(DataTable::parse("coinbase_book"), Some(DataTable::CoinbaseBookLive));
        assert_eq!(DataTable::parse("perp-book"), Some(DataTable::CoinbasePerpBookLive));
        assert_eq!(DataTable::parse("coinbase_perp_ticker_live"), Some(DataTable::CoinbasePerpTickerLive));
        assert_eq!(DataTable::parse("index_values_live"), Some(DataTable::IndexValuesLive));
        assert_eq!(DataTable::parse("trades"), Some(DataTable::ContractTradesLive));
        assert_eq!(DataTable::parse("perp-trades"), Some(DataTable::CoinbasePerpTradesLive));
        assert_eq!(DataTable::parse("binance-book"), Some(DataTable::BinanceBookLive));
        assert_eq!(DataTable::parse("binance_ticker_live"), Some(DataTable::BinanceTickerLive));
        assert_eq!(DataTable::BinanceTradesLive.key_source(), KeySource::BinanceSymbol);
        assert_eq!(DataTable::BinanceTradesLive.key_column(), "product");
        assert_eq!(DataTable::parse("orders"), None);
        assert_eq!(DataTable::parse(""), None);
        assert_eq!(DataTable::IndexValuesLive.key_column(), "index_id");
        assert_eq!(DataTable::ContractTickerLive.key_column(), "series_ticker");
        assert_eq!(DataTable::CoinbaseTickerLive.key_column(), "product");
        assert_eq!(DataTable::CoinbasePerpBookLive.key_source(), KeySource::CoinbasePerpProduct);
        assert_eq!(DataTable::CoinbasePerpBookLive.key_column(), "product");
    }

    /// The exported column list must be exactly what `ensure_tables` creates.
    #[test]
    fn columns_match_the_ddl() {
        for t in DataTable::ALL {
            let ddl = t.ddl();
            let open = ddl.find('(').unwrap();
            let close = ddl.find(") TIMESTAMP(ts)").unwrap();
            let in_ddl: Vec<&str> =
                ddl[open + 1..close].split(',').map(|c| c.trim().split(' ').next().unwrap()).collect();
            let listed: Vec<&str> = t.columns().iter().map(|c| c.name).collect();
            assert_eq!(listed, in_ddl, "{}", t.name());
            assert_eq!(listed.last(), Some(&"ts"));
            assert!(ddl.starts_with(&format!("CREATE TABLE IF NOT EXISTS {} (", t.name())));
        }
    }

    #[test]
    fn windows_tile_the_range_exactly() {
        let (start, end) = (1_000, 3_500);
        let mut cursor = start;
        let mut seen = Vec::new();
        while let Some((lo, hi)) = next_window(cursor, end, 1_000) {
            assert!(lo < hi && hi <= end);
            seen.push((lo, hi));
            cursor = hi;
        }
        assert_eq!(seen, vec![(1_000, 2_000), (2_000, 3_000), (3_000, 3_500)]);
        assert_eq!(next_window(end, end, 1_000), None);
        assert_eq!(next_window(i64::MAX - 5, i64::MAX, 1_000), Some((i64::MAX - 5, i64::MAX)));
    }

    #[test]
    fn window_size_adapts_and_clamps() {
        let s = WINDOW_START;
        assert_eq!(next_size(s, 0), 2 * s);
        assert_eq!(next_size(s, WINDOW_TARGET_ROWS / 4 - 1), 2 * s);
        assert_eq!(next_size(s, WINDOW_TARGET_ROWS / 4), s);
        assert_eq!(next_size(s, WINDOW_TARGET_ROWS), s);
        assert_eq!(next_size(s, WINDOW_TARGET_ROWS + 1), s / 2);
        assert_eq!(next_size(WINDOW_MIN, usize::MAX), WINDOW_MIN);
        assert_eq!(next_size(WINDOW_MAX, 0), WINDOW_MAX);
        assert_eq!(next_size(i64::MAX, 0), WINDOW_MAX);
    }

    #[test]
    fn window_sql_lists_columns_and_bounds() {
        let sql = window_sql(DataTable::CoinbaseBookLive, "BTC-USD", 0, 1_500_000);
        assert_eq!(
            sql,
            "SELECT product, side, kind, source, price, size, sequence_num, \
             cast(received_at AS string) AS received_at, cast(ts AS string) AS ts \
             FROM coinbase_book_live WHERE product = 'BTC-USD' \
             AND ts >= '1970-01-01T00:00:00.000000Z' AND ts < '1970-01-01T00:00:01.500000Z' ORDER BY ts"
        );
        assert!(window_sql(DataTable::IndexValuesLive, "O'B", 0, 1).contains("index_id = 'O''B'"));
    }

    #[test]
    fn series_sql_samples_the_price_column() {
        assert_eq!(
            series_sql(DataTable::IndexValuesLive, "BRTI", 0, 60_000_000, 5).unwrap(),
            "SELECT cast(ts AS long) AS ts_us, v FROM (\
             SELECT ts, last(value) AS v FROM index_values_live WHERE index_id = 'BRTI' \
             AND ts >= '1970-01-01T00:00:00.000000Z' AND ts < '1970-01-01T00:01:00.000000Z' \
             SAMPLE BY 5s ALIGN TO CALENDAR) ORDER BY ts_us"
        );
        let sql = series_sql(DataTable::CoinbasePerpTickerLive, "O'B", 0, 1, 60).unwrap();
        assert!(sql.contains("last(price)") && sql.contains("FROM coinbase_perp_ticker_live"), "{sql}");
        assert!(sql.contains("product = 'O''B'") && sql.contains("SAMPLE BY 60s"), "{sql}");
        assert!(series_sql(DataTable::CoinbaseBookLive, "BTC-USD", 0, 1, 1).is_none());
    }

    #[test]
    fn value_columns() {
        let with: Vec<_> = DataTable::ALL.into_iter().filter(|t| t.value_column().is_some()).collect();
        assert_eq!(
            with,
            vec![DataTable::IndexValuesLive, DataTable::CoinbaseTickerLive, DataTable::CoinbasePerpTickerLive]
        );
        // Every value column is a DOUBLE column of its table.
        for t in with {
            let col = t.value_column().unwrap();
            assert!(t.columns().iter().any(|c| c.name == col && c.kind == ColKind::Double), "{t:?}");
        }
    }

    #[test]
    fn encode_row_types_values() {
        let cols = [
            col("s", ColKind::Text),
            col("d", ColKind::Double),
            col("l", ColKind::Long),
            col("t", ColKind::Timestamp),
            col("n", ColKind::Double),
            col("nan", ColKind::Double),
            col("bad", ColKind::Long),
            col("q", ColKind::Text),
        ];
        let values = [
            Some("BTC-USD"),
            Some("0.42"),
            Some("-7"),
            Some("2026-09-24T00:00:00.000001Z"),
            None,
            Some("NaN"),
            Some("x"),
            Some("say \"hi\"\nbye"),
        ];
        let mut buf = b"junk".to_vec();
        buf.clear();
        encode_row(&cols, |i| values[i], &mut buf);
        let json = String::from_utf8(buf).unwrap();
        // Compact, one line, so it fits in a single SSE `data:` field.
        assert_eq!(json, r#"["BTC-USD",0.42,-7,"2026-09-24T00:00:00.000001Z",null,null,null,"say \"hi\"\nbye"]"#);
        assert_eq!(
            serde_json::from_str::<Value>(&json).unwrap(),
            serde_json::json!([
                "BTC-USD",
                0.42,
                -7,
                "2026-09-24T00:00:00.000001Z",
                null,
                null,
                null,
                "say \"hi\"\nbye"
            ])
        );
    }
}
