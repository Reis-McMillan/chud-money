//! Binance spot market data: the public stream's wire types and the local
//! order book. Read-only and unauthenticated; nothing here can trade.

pub mod book;
pub mod stream;
