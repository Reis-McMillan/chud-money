//! Wire types for Binance's public spot market-data streams.
//!
//! `data-stream.binance.vision` and `data-api.binance.vision` are the hosts
//! Binance publishes for market data alone: no key, no account, and no
//! trading endpoints. One combined socket carries three streams of a symbol:
//!
//! - `<symbol>@trade`: every trade, as it happens.
//! - `<symbol>@bookTicker`: the best bid and ask after every change. It has
//!   no exchange time, only the order book update id.
//! - `<symbol>@depth@100ms`: the level changes of the whole book, collected
//!   for 100 ms. Each event covers update ids `U..=u`; a book is built from a
//!   REST snapshot plus the events after it (see `book::BinanceBook`).
//!
//! Frames on a combined socket are `{"stream": "...", "data": {...}}`.

use serde::Deserialize;

pub const WS_BASE: &str = "wss://data-stream.binance.vision";
pub const REST_BASE: &str = "https://data-api.binance.vision";
/// Levels per side in the REST snapshot; the most Binance serves.
pub const SNAPSHOT_LIMIT: u32 = 5000;

pub const STREAM_TRADE: &str = "trade";
pub const STREAM_BOOK_TICKER: &str = "bookTicker";
pub const STREAM_DEPTH: &str = "depth@100ms";

/// The combined-stream URL for `symbol` (as stored, upper case), with times
/// in microseconds.
pub fn ws_url(symbol: &str) -> String {
    let s = symbol.to_ascii_lowercase();
    format!("{WS_BASE}/stream?streams={s}@{STREAM_TRADE}/{s}@{STREAM_BOOK_TICKER}/{s}@{STREAM_DEPTH}&timeUnit=MICROSECOND")
}

pub fn snapshot_url(symbol: &str) -> String {
    format!("{REST_BASE}/api/v3/depth?symbol={symbol}&limit={SNAPSHOT_LIMIT}")
}

/// Just the stream name of a combined frame, to pick the payload type.
#[derive(Debug, Deserialize)]
pub struct Peek<'a> {
    #[serde(default)]
    pub stream: &'a str,
}

#[derive(Debug, Deserialize)]
pub struct Combined<T> {
    pub data: T,
}

/// What follows the `@` of a stream name, e.g. `depth@100ms`.
pub fn stream_kind(stream: &str) -> &str {
    stream.split_once('@').map_or("", |(_, kind)| kind)
}

#[derive(Debug, Deserialize)]
pub struct Trade<'a> {
    /// Event time.
    #[serde(rename = "E")]
    pub event_time: i64,
    #[serde(rename = "s")]
    pub symbol: &'a str,
    #[serde(rename = "t")]
    pub trade_id: i64,
    #[serde(rename = "p")]
    pub price: &'a str,
    #[serde(rename = "q")]
    pub size: &'a str,
    /// Trade time.
    #[serde(rename = "T")]
    pub trade_time: i64,
    /// The buyer was the resting order, so the aggressor sold.
    #[serde(rename = "m")]
    pub buyer_is_maker: bool,
}

#[derive(Debug, Deserialize)]
pub struct BookTicker<'a> {
    #[serde(rename = "u")]
    pub update_id: i64,
    #[serde(rename = "s")]
    pub symbol: &'a str,
    #[serde(rename = "b")]
    pub bid: &'a str,
    #[serde(rename = "B")]
    pub bid_qty: &'a str,
    #[serde(rename = "a")]
    pub ask: &'a str,
    #[serde(rename = "A")]
    pub ask_qty: &'a str,
}

/// `[price, size]` as decimal strings.
pub type Level = (String, String);

#[derive(Debug, Clone, Deserialize)]
pub struct DepthEvent {
    #[serde(rename = "E")]
    pub event_time: i64,
    #[serde(rename = "U")]
    pub first_id: i64,
    #[serde(rename = "u")]
    pub final_id: i64,
    #[serde(rename = "b")]
    pub bids: Vec<Level>,
    #[serde(rename = "a")]
    pub asks: Vec<Level>,
}

/// `GET /api/v3/depth`.
#[derive(Debug, Deserialize)]
pub struct DepthSnapshot {
    #[serde(rename = "lastUpdateId")]
    pub last_update_id: i64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

/// A Binance time as nanoseconds since the epoch. Times are requested in
/// microseconds, but a stream that ignores the request sends milliseconds;
/// the two are 1000 apart, so the size of the number tells which it is.
pub fn time_ns(t: i64) -> i64 {
    if t >= 100_000_000_000_000 { t * 1_000 } else { t * 1_000_000 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        assert_eq!(
            ws_url("BTCUSDT"),
            "wss://data-stream.binance.vision/stream?streams=btcusdt@trade/btcusdt@bookTicker/btcusdt@depth@100ms&timeUnit=MICROSECOND"
        );
        assert_eq!(snapshot_url("BTCUSDT"), "https://data-api.binance.vision/api/v3/depth?symbol=BTCUSDT&limit=5000");
    }

    #[test]
    fn times_in_either_unit() {
        assert_eq!(time_ns(1_798_309_540_966), 1_798_309_540_966_000_000);
        assert_eq!(time_ns(1_798_309_540_966_123), 1_798_309_540_966_123_000);
    }

    /// Payloads captured from `BTCUSDT` on 2026-12-26, wrapped as a combined socket sends them.
    #[test]
    fn parses_combined_frames() {
        let text = r#"{"stream":"btcusdt@trade","data":{"e":"trade","E":1798309540966,"s":"BTCUSDT","t":7082022334,"p":"49672.94000000","q":"0.00132000","T":1798309540966,"m":true,"M":true}}"#;
        let peek: Peek = serde_json::from_str(text).unwrap();
        assert_eq!(stream_kind(peek.stream), STREAM_TRADE);
        let t: Combined<Trade> = serde_json::from_str(text).unwrap();
        assert_eq!((t.data.symbol, t.data.trade_id, t.data.price, t.data.buyer_is_maker), ("BTCUSDT", 7_082_022_334, "49672.94000000", true));

        let text = r#"{"stream":"btcusdt@bookTicker","data":{"u":106103094684,"s":"BTCUSDT","b":"49677.41000000","B":"0.10477000","a":"49677.42000000","A":"15.76354000"}}"#;
        let peek: Peek = serde_json::from_str(text).unwrap();
        assert_eq!(stream_kind(peek.stream), STREAM_BOOK_TICKER);
        let t: Combined<BookTicker> = serde_json::from_str(text).unwrap();
        assert_eq!((t.data.update_id, t.data.bid, t.data.ask_qty), (106_103_094_684, "49677.41000000", "15.76354000"));

        let text = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1798309543314,"s":"BTCUSDT","U":106103093016,"u":106103093033,"b":[["49672.94000000","4.50749000"]],"a":[["49672.95000000","0.22058000"],["49676.55000000","0.00000000"]]}}"#;
        let peek: Peek = serde_json::from_str(text).unwrap();
        assert_eq!(stream_kind(peek.stream), STREAM_DEPTH);
        let d: Combined<DepthEvent> = serde_json::from_str(text).unwrap();
        assert_eq!((d.data.first_id, d.data.final_id, d.data.bids.len(), d.data.asks.len()), (106_103_093_016, 106_103_093_033, 1, 2));
        assert_eq!(d.data.asks[1].1, "0.00000000");

        // Replies to requests and anything else have no stream.
        let peek: Peek = serde_json::from_str(r#"{"result":null,"id":1}"#).unwrap();
        assert_eq!(stream_kind(peek.stream), "");

        let snap: DepthSnapshot = serde_json::from_str(r#"{"lastUpdateId":7,"bids":[["1.00","2.0"]],"asks":[]}"#).unwrap();
        assert_eq!((snap.last_update_id, snap.bids[0].0.as_str()), (7, "1.00"));
    }
}
