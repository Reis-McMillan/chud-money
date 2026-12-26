//! The `markets` model: one document per tracked Kalshi series.

use std::sync::LazyLock;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{Model, ModelSpec};
use crate::config::{Config, KalshiEnv};
use crate::kalshi::stream::{CHANNEL_CF_5HZ, CHANNEL_ORDERBOOK, CHANNEL_TICKER, CHANNEL_TRADE};

/// Path segments that would collide with fixed routes if used as a tag.
pub const RESERVED_TAGS: &[&str] = &["add", "auth", "ws"];

/// Coinbase product ids are `BASE-QUOTE`, e.g. `BTC-USD`.
pub const COINBASE_PRODUCT_PATTERN: &str = "^[A-Z0-9]+-[A-Z0-9]+$";

/// Coinbase perpetual-style futures ids have three parts, e.g.
/// `BIP-20DEC30-CDE` (US) or `BTC-PERP-INTX` (international).
pub const COINBASE_PERP_PRODUCT_PATTERN: &str = "^[A-Z0-9]+-[A-Z0-9]+-[A-Z0-9]+$";

/// Binance spot symbols are base and quote run together, e.g. `BTCUSDT`.
pub const BINANCE_SYMBOL_PATTERN: &str = "^[A-Z0-9]+$";

/// `BINANCE_SYMBOL_PATTERN`, for values that never pass through the schema.
pub fn valid_binance_symbol(symbol: &str) -> bool {
    product_parts(symbol) == Some(1)
}

/// `COINBASE_PRODUCT_PATTERN`, for values that never pass through the schema.
pub fn valid_coinbase_product(product: &str) -> bool {
    product_parts(product) == Some(2)
}

/// `COINBASE_PERP_PRODUCT_PATTERN`, for values that never pass through the schema.
pub fn valid_coinbase_perp_product(product: &str) -> bool {
    product_parts(product) == Some(3)
}

/// Number of `-`-separated parts if every one is non-empty uppercase/digits.
fn product_parts(product: &str) -> Option<usize> {
    let part = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit());
    product.split('-').try_fold(0, |n, p| part(p).then_some(n + 1))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Market {
    /// URL-safe identity, e.g. `btc-15m`.
    pub tag: String,
    /// Kalshi series ticker, e.g. `KXBTC15M`. Individual 15-minute markets in
    /// the series are discovered live and never stored.
    pub series_ticker: String,
    /// CF Benchmarks index the series settles on, e.g. `BRTI`.
    pub index_id: String,
    /// Coinbase spot product streamed alongside the market (ticker, level2
    /// book and trades), e.g. `BTC-USD`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coinbase_product: Option<String>,
    /// Coinbase perpetual-style future streamed the same way, e.g.
    /// `BIP-20DEC30-CDE`. Book sizes are in contracts, not base currency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coinbase_perp_product: Option<String>,
    /// Binance spot symbol whose public book ticker, depth and trades are
    /// recorded alongside the market, e.g. `BTCUSDT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binance_symbol: Option<String>,
    pub title: String,
    pub kalshi: KalshiInfo,
    pub proxy: ProxyInfo,
    /// RFC 3339. Kept as a string so BSON and JSON validation see one shape.
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KalshiInfo {
    pub env: KalshiEnv,
    pub rest_base: String,
    pub ws_url: String,
    pub channels: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyInfo {
    pub ticker_ws: String,
    pub orderbook_ws: String,
}

/// Body of `POST /add`.
#[derive(Debug, Deserialize)]
pub struct AddMarket {
    pub tag: String,
    pub series_ticker: String,
    pub index_id: String,
    #[serde(default)]
    pub coinbase_product: Option<String>,
    #[serde(default)]
    pub coinbase_perp_product: Option<String>,
    #[serde(default)]
    pub binance_symbol: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub kalshi_env: Option<KalshiEnv>,
}

impl Market {
    pub fn from_add(input: AddMarket, config: &Config) -> Self {
        let env = input.kalshi_env.unwrap_or(config.kalshi_env);
        let endpoints = env.endpoints();
        let base = &config.public_ws_base;
        Self {
            title: input.title.unwrap_or_else(|| format!("{} ({})", input.series_ticker, input.index_id)),
            proxy: ProxyInfo {
                ticker_ws: format!("{base}/ws/{}/ticker", input.tag),
                orderbook_ws: format!("{base}/ws/{}/orderbook", input.tag),
            },
            kalshi: KalshiInfo {
                env,
                rest_base: endpoints.rest.to_string(),
                ws_url: endpoints.ws.to_string(),
                channels: [CHANNEL_CF_5HZ, CHANNEL_ORDERBOOK, CHANNEL_TICKER, CHANNEL_TRADE].map(String::from).to_vec(),
            },
            tag: input.tag,
            series_ticker: input.series_ticker,
            index_id: input.index_id,
            coinbase_product: input.coinbase_product,
            coinbase_perp_product: input.coinbase_perp_product,
            binance_symbol: input.binance_symbol,
            created_at: Utc::now().to_rfc3339(),
        }
    }
}

pub static MARKET_SPEC: LazyLock<ModelSpec> = LazyLock::new(|| {
    ModelSpec::new(
        "markets",
        &["tag"],
        json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "market",
            "type": "object",
            "additionalProperties": false,
            "required": ["tag", "series_ticker", "index_id", "title", "kalshi", "proxy", "created_at"],
            "properties": {
                "tag": {
                    "type": "string",
                    "pattern": "^[a-z0-9][a-z0-9-]{1,63}$",
                    "not": { "enum": RESERVED_TAGS }
                },
                "series_ticker": { "type": "string", "pattern": "^[A-Z0-9]+$" },
                "index_id": { "type": "string", "pattern": "^[A-Z0-9_]+$" },
                "coinbase_product": { "type": "string", "pattern": COINBASE_PRODUCT_PATTERN },
                "coinbase_perp_product": { "type": "string", "pattern": COINBASE_PERP_PRODUCT_PATTERN },
                "binance_symbol": { "type": "string", "pattern": BINANCE_SYMBOL_PATTERN },
                "title": { "type": "string", "minLength": 1, "maxLength": 200 },
                "kalshi": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["env", "rest_base", "ws_url", "channels"],
                    "properties": {
                        "env": { "enum": ["prod", "demo"] },
                        "rest_base": { "type": "string", "pattern": "^https?://" },
                        "ws_url": { "type": "string", "pattern": "^wss?://" },
                        "channels": { "type": "array", "minItems": 1, "items": { "type": "string" } }
                    }
                },
                "proxy": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["ticker_ws", "orderbook_ws"],
                    "properties": {
                        "ticker_ws": { "type": "string", "pattern": "^wss?://" },
                        "orderbook_ws": { "type": "string", "pattern": "^wss?://" }
                    }
                },
                "created_at": { "type": "string", "minLength": 20 }
            }
        }),
    )
});

impl Model for Market {
    fn spec() -> &'static ModelSpec {
        &MARKET_SPEC
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> Config {
        Config {
            auth_url: String::new(),
            verys_issuer: String::new(),
            bind_addr: "0.0.0.0:3000".into(),
            client_id: String::new(),
            public_ws_base: "ws://localhost:3000".into(),
            mongo_uri: String::new(),
            mongo_db: String::new(),
            questdb_ilp_conf: String::new(),
            questdb_pg_conninfo: String::new(),
            kalshi_env: KalshiEnv::Prod,
            kalshi_key_id: String::new(),
            kalshi_key_path: String::new(),
            cdp_key: None,
            archive: None,
        }
    }

    fn add(tag: &str) -> AddMarket {
        AddMarket {
            tag: tag.into(),
            series_ticker: "KXBTC15M".into(),
            index_id: "BRTI".into(),
            coinbase_product: None,
            coinbase_perp_product: None,
            binance_symbol: None,
            title: None,
            kalshi_env: None,
        }
    }

    #[test]
    fn valid_market_passes() {
        let m = Market::from_add(add("btc-15m"), &test_config());
        let v = serde_json::to_value(&m).unwrap();
        MARKET_SPEC.validate(&v).unwrap();
        assert_eq!(m.proxy.ticker_ws, "ws://localhost:3000/ws/btc-15m/ticker");
        assert_eq!(MARKET_SPEC.identity_filter(&v).unwrap().get_str("tag").unwrap(), "btc-15m");
    }

    #[test]
    fn coinbase_product_is_optional_and_validated() {
        let mut input = add("btc-15m");
        input.coinbase_product = Some("BTC-USD".into());
        let v = serde_json::to_value(Market::from_add(input, &test_config())).unwrap();
        MARKET_SPEC.validate(&v).unwrap();
        assert_eq!(v["coinbase_product"], "BTC-USD");

        // Documents stored before the field existed have no key at all.
        let v = serde_json::to_value(Market::from_add(add("btc-15m"), &test_config())).unwrap();
        assert!(v.get("coinbase_product").is_none());

        assert!(valid_coinbase_product("BTC-USD"));
        assert!(!valid_coinbase_product("BTC-USD-PERP") && !valid_coinbase_product("BTCUSD"));
        assert!(!valid_coinbase_product("-USD") && !valid_coinbase_product("btc-usd"));

        let mut input = add("btc-15m");
        input.coinbase_product = Some("btc/usd".into());
        let v = serde_json::to_value(Market::from_add(input, &test_config())).unwrap();
        assert!(MARKET_SPEC.validate(&v).is_err());
    }

    #[test]
    fn coinbase_perp_product_is_optional_and_validated() {
        let mut input = add("btc-15m");
        input.coinbase_perp_product = Some("BIP-20DEC30-CDE".into());
        let v = serde_json::to_value(Market::from_add(input, &test_config())).unwrap();
        MARKET_SPEC.validate(&v).unwrap();
        assert_eq!(v["coinbase_perp_product"], "BIP-20DEC30-CDE");

        let v = serde_json::to_value(Market::from_add(add("btc-15m"), &test_config())).unwrap();
        assert!(v.get("coinbase_perp_product").is_none());

        assert!(valid_coinbase_perp_product("BIP-20DEC30-CDE") && valid_coinbase_perp_product("BTC-PERP-INTX"));
        assert!(!valid_coinbase_perp_product("BTC-USD") && !valid_coinbase_perp_product("A-B-C-D"));
        assert!(!valid_coinbase_perp_product("BIP--CDE") && !valid_coinbase_perp_product("bip-20dec30-cde"));

        // A spot id is not a perp id.
        let mut input = add("btc-15m");
        input.coinbase_perp_product = Some("BTC-USD".into());
        let v = serde_json::to_value(Market::from_add(input, &test_config())).unwrap();
        assert!(MARKET_SPEC.validate(&v).is_err());
    }

    #[test]
    fn binance_symbol_is_optional_and_validated() {
        let mut input = add("btc-15m");
        input.binance_symbol = Some("BTCUSDT".into());
        let v = serde_json::to_value(Market::from_add(input, &test_config())).unwrap();
        MARKET_SPEC.validate(&v).unwrap();
        assert_eq!(v["binance_symbol"], "BTCUSDT");

        let v = serde_json::to_value(Market::from_add(add("btc-15m"), &test_config())).unwrap();
        assert!(v.get("binance_symbol").is_none());

        assert!(valid_binance_symbol("BTCUSDT") && valid_binance_symbol("1000SATSUSDT"));
        assert!(!valid_binance_symbol("BTC-USD") && !valid_binance_symbol("btcusdt") && !valid_binance_symbol(""));

        let mut input = add("btc-15m");
        input.binance_symbol = Some("BTC-USDT".into());
        let v = serde_json::to_value(Market::from_add(input, &test_config())).unwrap();
        assert!(MARKET_SPEC.validate(&v).is_err());
    }

    #[test]
    fn bad_tag_rejected() {
        let m = Market::from_add(add("BAD TAG"), &test_config());
        let err = MARKET_SPEC.validate(&serde_json::to_value(&m).unwrap()).unwrap_err();
        assert!(matches!(err, super::super::ModelError::Validation(_)));
    }

    #[test]
    fn reserved_tag_rejected() {
        let m = Market::from_add(add("auth"), &test_config());
        assert!(MARKET_SPEC.validate(&serde_json::to_value(&m).unwrap()).is_err());
    }

    #[test]
    fn extra_field_rejected() {
        let m = Market::from_add(add("btc-15m"), &test_config());
        let mut v = serde_json::to_value(&m).unwrap();
        v["live_price"] = json!(0.5);
        assert!(MARKET_SPEC.validate(&v).is_err());
    }
}
