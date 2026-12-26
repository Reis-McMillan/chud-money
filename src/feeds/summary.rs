//! Per-market QuestDB summary cache.
//!
//! `GET /{tag}` used to run seven aggregates inline; against tens of millions
//! of book rows that took tens of seconds and sometimes tripped QuestDB's
//! query timeout. Instead one task per market maintains the summaries in
//! `FeedShared::summary`, refreshed every `REFRESH_INTERVAL`, and the handler
//! serves the last snapshot without touching QuestDB.
//!
//! Counting is incremental: each table's rows are counted once, in windows
//! of at most a day, and a refresh counts only what landed after the previous
//! one (see `Questdb::advance_summaries`). A full recount of the book table
//! had outgrown QuestDB's 60 s query timeout. The first pass after a start
//! walks the whole history a day at a time and may span several refreshes;
//! the snapshot stays empty until it completes. Rows written behind the
//! cursor afterwards (out-of-order feeds) are missed until the next restart.
//!
//! Refreshes are serialized process-wide (each competes with the ILP writer
//! for the same CPU), so with N markets the effective period is
//! `max(REFRESH_INTERVAL, N × refresh duration)`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::time::{MissedTickBehavior, interval, timeout};

use super::FeedShared;
use crate::db::questdb::{DataTable, SummaryKey, SummaryProgress, TableSummary};
use crate::model::market::Market;
use crate::state::AppState;

const REFRESH_INTERVAL: Duration = Duration::from_secs(60);
/// Guard against a wedged connection; QuestDB's own limit is 60 s per query.
/// Progress made before the deadline is kept, so a long first pass resumes
/// on the next tick rather than starting over.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(120);
/// One market's refresh at a time, whatever the number of markets.
static REFRESH_SLOT: Semaphore = Semaphore::const_new(1);

/// What QuestDB holds for one market. `None` fields: the market names no
/// `coinbase_product` (`coinbase_*`), no `coinbase_perp_product`
/// (`coinbase_perp_*`) or no `binance_symbol` (`binance_*`).
#[derive(Debug, Clone, Serialize)]
pub struct QuestdbSummary {
    pub live: TableSummary,
    pub contract_ticker: TableSummary,
    pub contract_book: TableSummary,
    pub contract_trades: TableSummary,
    pub coinbase_ticker: Option<TableSummary>,
    pub coinbase_book: Option<TableSummary>,
    pub coinbase_trades: Option<TableSummary>,
    pub coinbase_perp_ticker: Option<TableSummary>,
    pub coinbase_perp_book: Option<TableSummary>,
    pub coinbase_perp_trades: Option<TableSummary>,
    pub binance_ticker: Option<TableSummary>,
    pub binance_book: Option<TableSummary>,
    pub binance_trades: Option<TableSummary>,
}

/// The cached summaries plus how fresh they are.
#[derive(Debug, Clone, Default, Serialize)]
pub struct SummarySnapshot {
    /// `None` until the first refresh of this feed completes.
    pub tables: Option<QuestdbSummary>,
    /// When `tables` was computed, not when the last attempt ran.
    pub refreshed_at: Option<DateTime<Utc>>,
    /// Why the last attempt failed; `tables` is then stale but still served.
    pub error: Option<String>,
}

/// The tables and keys that make up a market's summary, in the order
/// [`QuestdbSummary`] lists them; each coinbase group only with its product.
fn summary_keys(market: &Market) -> Vec<SummaryKey<'_>> {
    let index = market.index_id.as_str();
    let series = market.series_ticker.as_str();
    let mut keys = vec![
        SummaryKey { table: DataTable::IndexValuesLive, key: index },
        SummaryKey { table: DataTable::ContractTickerLive, key: series },
        SummaryKey { table: DataTable::ContractBookLive, key: series },
        SummaryKey { table: DataTable::ContractTradesLive, key: series },
    ];
    if let Some(product) = market.coinbase_product.as_deref() {
        keys.push(SummaryKey { table: DataTable::CoinbaseTickerLive, key: product });
        keys.push(SummaryKey { table: DataTable::CoinbaseBookLive, key: product });
        keys.push(SummaryKey { table: DataTable::CoinbaseTradesLive, key: product });
    }
    if let Some(perp) = market.coinbase_perp_product.as_deref() {
        keys.push(SummaryKey { table: DataTable::CoinbasePerpTickerLive, key: perp });
        keys.push(SummaryKey { table: DataTable::CoinbasePerpBookLive, key: perp });
        keys.push(SummaryKey { table: DataTable::CoinbasePerpTradesLive, key: perp });
    }
    if let Some(symbol) = market.binance_symbol.as_deref() {
        keys.push(SummaryKey { table: DataTable::BinanceTickerLive, key: symbol });
        keys.push(SummaryKey { table: DataTable::BinanceBookLive, key: symbol });
        keys.push(SummaryKey { table: DataTable::BinanceTradesLive, key: symbol });
    }
    keys
}

/// Brings `progress` (one entry per key of `summary_keys`, kept across
/// refreshes) up to date and assembles the summary.
async fn collect(
    state: &AppState,
    market: &Market,
    progress: &mut [SummaryProgress],
) -> Result<QuestdbSummary, tokio_postgres::Error> {
    let keys = summary_keys(market);
    let mut it = state.questdb.advance_summaries(&keys, progress).await?.into_iter();
    // `summaries` returns exactly one entry per key, in order.
    let mut next = || it.next().unwrap_or_default();
    let has_product = market.coinbase_product.is_some();
    let has_perp = market.coinbase_perp_product.is_some();
    let has_binance = market.binance_symbol.is_some();
    Ok(QuestdbSummary {
        live: next(),
        contract_ticker: next(),
        contract_book: next(),
        contract_trades: next(),
        coinbase_ticker: has_product.then(&mut next),
        coinbase_book: has_product.then(&mut next),
        coinbase_trades: has_product.then(&mut next),
        coinbase_perp_ticker: has_perp.then(&mut next),
        coinbase_perp_book: has_perp.then(&mut next),
        coinbase_perp_trades: has_perp.then(&mut next),
        binance_ticker: has_binance.then(&mut next),
        binance_book: has_binance.then(&mut next),
        binance_trades: has_binance.then(&mut next),
    })
}

/// Refreshes `shared.summary` every `REFRESH_INTERVAL`, starting right away.
/// A failed attempt keeps the previous tables and records the error.
pub async fn run_summary_refresh(state: AppState, shared: Arc<FeedShared>) {
    let tag = shared.market.tag.as_str();
    let mut progress = vec![SummaryProgress::default(); summary_keys(&shared.market).len()];
    let mut tick = interval(REFRESH_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Ok(_slot) = REFRESH_SLOT.acquire().await else { return };
        let started = Instant::now();
        let result = timeout(REFRESH_TIMEOUT, collect(&state, &shared.market, &mut progress)).await;
        let elapsed_ms = started.elapsed().as_millis();
        let mut snap = shared.summary.write().await;
        match result {
            Ok(Ok(tables)) => {
                snap.tables = Some(tables);
                snap.refreshed_at = Some(Utc::now());
                snap.error = None;
                tracing::info!(%tag, elapsed_ms, "summary refreshed");
            }
            Ok(Err(e)) => {
                let error = describe(&e);
                tracing::warn!(%tag, elapsed_ms, %error, "summary refresh failed");
                snap.error = Some(error);
            }
            Err(_) => {
                tracing::warn!(%tag, elapsed_ms, "summary refresh timed out; progress kept");
                snap.error = Some(format!("timed out after {REFRESH_TIMEOUT:?}"));
            }
        }
    }
}

/// `tokio_postgres::Error` displays a server-side failure as just "db error";
/// the message QuestDB sent (a query timeout, say) is in the source.
fn describe(e: &tokio_postgres::Error) -> String {
    match std::error::Error::source(e) {
        Some(source) => format!("{e}: {source}"),
        None => e.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::KalshiEnv;
    use crate::db::questdb::{CONTRACT_BOOK_TABLE, CONTRACT_TICKER_TABLE, CONTRACT_TRADES_TABLE, INDEX_TABLE};
    use crate::model::market::{KalshiInfo, ProxyInfo};
    use serde_json::json;

    fn market(product: Option<&str>, perp: Option<&str>) -> Market {
        Market {
            tag: "btc-15m".into(),
            series_ticker: "KXBTC15M".into(),
            index_id: "BRTI".into(),
            coinbase_product: product.map(str::to_string),
            coinbase_perp_product: perp.map(str::to_string),
            binance_symbol: None,
            title: "BTC 15m".into(),
            kalshi: KalshiInfo {
                env: KalshiEnv::Prod,
                rest_base: String::new(),
                ws_url: String::new(),
                channels: vec![],
            },
            proxy: ProxyInfo { ticker_ws: String::new(), orderbook_ws: String::new() },
            created_at: String::new(),
        }
    }

    /// Literally the body of `GET /{tag}` before the first refresh lands.
    #[test]
    fn empty_snapshot_serializes_with_null_fields() {
        let v = serde_json::to_value(SummarySnapshot::default()).unwrap();
        assert_eq!(v, json!({ "tables": null, "refreshed_at": null, "error": null }));
    }

    /// Regression guard for the fields dropped from the summary.
    #[test]
    fn summary_json_shape() {
        let summary = |table| TableSummary { table, rows: 3, first_ts: Some("a".into()), last_ts: Some("b".into()) };
        let tables = QuestdbSummary {
            live: summary(INDEX_TABLE),
            contract_ticker: summary(CONTRACT_TICKER_TABLE),
            contract_book: summary(CONTRACT_BOOK_TABLE),
            contract_trades: summary(CONTRACT_TRADES_TABLE),
            coinbase_ticker: None,
            coinbase_book: None,
            coinbase_trades: None,
            coinbase_perp_ticker: None,
            coinbase_perp_book: None,
            coinbase_perp_trades: None,
            binance_ticker: None,
            binance_book: None,
            binance_trades: None,
        };
        let v = serde_json::to_value(SummarySnapshot { tables: Some(tables), ..Default::default() }).unwrap();
        let book = &v["tables"]["contract_book"];
        assert_eq!(book, &json!({ "table": "contract_book_live", "rows": 3, "first_ts": "a", "last_ts": "b" }));
        assert!(v["tables"]["coinbase_ticker"].is_null());
        for gone in ["hist", "contracts"] {
            assert!(v["tables"].get(gone).is_none(), "{gone} should be gone");
        }
        for gone in ["rows_last_hour", "last_value", "min_value", "max_value", "markets"] {
            assert!(book.get(gone).is_none(), "{gone} should be gone");
        }
    }

    #[test]
    fn coinbase_keys_only_when_the_market_names_a_product() {
        let without = market(None, None);
        let keys = summary_keys(&without);
        assert_eq!(keys.len(), 4);
        assert!(keys.iter().all(|k| k.key == "BRTI" || k.key == "KXBTC15M"));
        assert_eq!((keys[0].table.name(), keys[0].table.key_column()), ("index_values_live", "index_id"));
        assert_eq!((keys[2].table.name(), keys[2].table.key_column()), ("contract_book_live", "series_ticker"));

        let with = market(Some("BTC-USD"), None);
        let keys = summary_keys(&with);
        assert_eq!(keys.len(), 7);
        assert_eq!(
            (keys[4].table, keys[4].table.key_column(), keys[4].key),
            (DataTable::CoinbaseTickerLive, "product", "BTC-USD")
        );
        assert_eq!(
            (keys[5].table, keys[5].table.key_column(), keys[5].key),
            (DataTable::CoinbaseBookLive, "product", "BTC-USD")
        );
    }

    #[test]
    fn binance_keys_come_last() {
        let mut m = market(Some("BTC-USD"), None);
        m.binance_symbol = Some("BTCUSDT".into());
        let keys = summary_keys(&m);
        assert_eq!(keys.len(), 10);
        assert_eq!(
            (keys[7].table, keys[8].table, keys[9].table),
            (DataTable::BinanceTickerLive, DataTable::BinanceBookLive, DataTable::BinanceTradesLive)
        );
        assert!(keys[7..].iter().all(|k| k.key == "BTCUSDT" && k.table.key_column() == "product"));
    }

    #[test]
    fn perp_keys_follow_the_spot_keys() {
        let both = market(Some("BTC-USD"), Some("BIP-20DEC30-CDE"));
        let keys = summary_keys(&both);
        assert_eq!(keys.len(), 10);
        assert_eq!((keys[5].table, keys[5].key), (DataTable::CoinbaseBookLive, "BTC-USD"));
        assert_eq!(
            (keys[7].table, keys[7].table.key_column(), keys[7].key),
            (DataTable::CoinbasePerpTickerLive, "product", "BIP-20DEC30-CDE")
        );
        assert_eq!((keys[8].table, keys[8].key), (DataTable::CoinbasePerpBookLive, "BIP-20DEC30-CDE"));

        let perp_only = market(None, Some("BIP-20DEC30-CDE"));
        let keys = summary_keys(&perp_only);
        assert_eq!(keys.len(), 7);
        assert_eq!(
            (keys[4].table, keys[5].table, keys[6].table),
            (DataTable::CoinbasePerpTickerLive, DataTable::CoinbasePerpBookLive, DataTable::CoinbasePerpTradesLive)
        );
    }
}
