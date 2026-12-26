//! The Binance spot book, kept in memory from a REST snapshot plus the depth
//! stream, and the band of it that is recorded.
//!
//! Binance's rule for a correct local book: take the events from the stream,
//! fetch a snapshot, drop every event whose final update id is not past the
//! snapshot's, and from then on each event must start one past the last
//! one's end. Anything else is a gap, and the book must be rebuilt.
//!
//! The whole book is far more than the features read, so only levels within
//! [`BAND`] of an anchor price are stored. The anchor follows the mid in
//! steps: when the mid has moved [`DRIFT`] away, the anchor jumps to it and
//! the levels inside the new band are stored again as a snapshot. So what is
//! stored always rebuilds the book exactly within `BAND - DRIFT` of the mid.

use std::collections::BTreeMap;

use super::stream::{DepthEvent, DepthSnapshot, Level};

/// Half-width of the recorded band around the anchor, as a share of it.
pub const BAND: f64 = 0.006;
/// How far the mid may move from the anchor before the band is moved.
pub const DRIFT: f64 = 0.001;

/// Price keys are `price * PRICE_SCALE`, rounded.
const PRICE_SCALE: f64 = 1e8;

fn key(price: f64) -> i64 {
    (price * PRICE_SCALE).round() as i64
}

fn price(key: i64) -> f64 {
    key as f64 / PRICE_SCALE
}

/// What became of a depth event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// At or before the book's state already; ignored.
    Stale,
    Yes,
    /// Events are missing between the book's state and this one.
    Gap,
}

/// A level to store: `bid`, price and absolute size (0 for a level that went).
pub type Stored = (bool, f64, f64);

#[derive(Debug, Default)]
pub struct BinanceBook {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    /// Final update id the book reflects; `None` before the first snapshot.
    last_id: Option<i64>,
    anchor: Option<f64>,
}

fn parse(level: &Level) -> Option<(f64, f64)> {
    let (p, q) = (level.0.trim().parse::<f64>().ok()?, level.1.trim().parse::<f64>().ok()?);
    (p.is_finite() && q.is_finite() && p > 0.0).then_some((p, q))
}

impl BinanceBook {
    pub fn last_id(&self) -> Option<i64> {
        self.last_id
    }

    /// Replaces the book with a REST snapshot. The band is forgotten, so the
    /// next [`BinanceBook::record`] stores a snapshot.
    pub fn load(&mut self, snap: &DepthSnapshot) {
        self.bids = snap.bids.iter().filter_map(parse).filter(|l| l.1 > 0.0).map(|(p, q)| (key(p), q)).collect();
        self.asks = snap.asks.iter().filter_map(parse).filter(|l| l.1 > 0.0).map(|(p, q)| (key(p), q)).collect();
        self.last_id = Some(snap.last_update_id);
        self.anchor = None;
    }

    pub fn apply(&mut self, e: &DepthEvent) -> Applied {
        let Some(last) = self.last_id else { return Applied::Stale };
        if e.final_id <= last {
            return Applied::Stale;
        }
        if e.first_id > last + 1 {
            return Applied::Gap;
        }
        for (levels, side) in [(&e.bids, &mut self.bids), (&e.asks, &mut self.asks)] {
            for (p, q) in levels.iter().filter_map(parse) {
                if q > 0.0 {
                    side.insert(key(p), q);
                } else {
                    side.remove(&key(p));
                }
            }
        }
        self.last_id = Some(e.final_id);
        Applied::Yes
    }

    pub fn best(&self) -> Option<(f64, f64)> {
        Some((price(*self.bids.keys().next_back()?), price(*self.asks.keys().next()?)))
    }

    pub fn mid(&self) -> Option<f64> {
        self.best().map(|(b, a)| (b + a) / 2.0)
    }

    /// Lowest bid and highest ask the book knows: how far a snapshot reached.
    pub fn span(&self) -> Option<(f64, f64)> {
        Some((price(*self.bids.keys().next()?), price(*self.asks.keys().next_back()?)))
    }

    fn in_band(anchor: f64, p: f64) -> bool {
        (p / anchor - 1.0).abs() <= BAND
    }

    /// What to store after `event` was applied (`None` right after
    /// [`BinanceBook::load`]): `true` and every level in a new band when the
    /// band had to move or there was none, else `false` and the event's
    /// levels inside the band. Nothing while a side is empty.
    pub fn record(&mut self, event: Option<&DepthEvent>) -> (bool, Vec<Stored>) {
        let Some(mid) = self.mid() else { return (false, vec![]) };
        if let Some(anchor) = self.anchor.filter(|a| (mid / a - 1.0).abs() < DRIFT) {
            let Some(e) = event else { return (false, vec![]) };
            let side = |levels: &[Level], bid: bool| {
                levels.iter().filter_map(parse).filter(|l| Self::in_band(anchor, l.0)).map(|(p, q)| (bid, p, q.max(0.0))).collect::<Vec<_>>()
            };
            return (false, [side(&e.bids, true), side(&e.asks, false)].concat());
        }
        self.anchor = Some(mid);
        let (lo, hi) = (key(mid * (1.0 - BAND)), key(mid * (1.0 + BAND)));
        let side = |m: &BTreeMap<i64, f64>, bid: bool| m.range(lo..=hi).map(|(k, q)| (bid, price(*k), *q)).collect::<Vec<_>>();
        (true, [side(&self.bids, true), side(&self.asks, false)].concat())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn levels(v: &[(f64, f64)]) -> Vec<Level> {
        v.iter().map(|(p, q)| (format!("{p:.2}"), format!("{q:.5}"))).collect()
    }

    fn snapshot(id: i64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> DepthSnapshot {
        DepthSnapshot { last_update_id: id, bids: levels(bids), asks: levels(asks) }
    }

    fn event(first: i64, last: i64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> DepthEvent {
        DepthEvent { event_time: 0, first_id: first, final_id: last, bids: levels(bids), asks: levels(asks) }
    }

    #[test]
    fn events_join_the_snapshot_by_update_id() {
        let mut book = BinanceBook::default();
        assert_eq!(book.apply(&event(1, 2, &[], &[])), Applied::Stale);
        book.load(&snapshot(100, &[(50_000.0, 1.0)], &[(50_001.0, 2.0)]));
        // Buffered events from before the snapshot.
        assert_eq!(book.apply(&event(90, 100, &[(50_000.0, 9.0)], &[])), Applied::Stale);
        // The first one to use straddles the snapshot.
        assert_eq!(book.apply(&event(98, 103, &[(50_000.5, 3.0)], &[(50_001.0, 0.0), (50_002.0, 1.0)])), Applied::Yes);
        assert_eq!(book.best(), Some((50_000.5, 50_002.0)));
        assert_eq!(book.apply(&event(104, 104, &[(50_000.5, 0.0)], &[])), Applied::Yes);
        assert_eq!(book.best(), Some((50_000.0, 50_002.0)));
        assert_eq!(book.apply(&event(106, 107, &[], &[])), Applied::Gap);
        assert_eq!(book.last_id(), Some(104));
    }

    #[test]
    fn a_snapshot_older_than_the_first_event_is_a_gap() {
        let mut book = BinanceBook::default();
        book.load(&snapshot(100, &[(1.0, 1.0)], &[(2.0, 1.0)]));
        assert_eq!(book.apply(&event(105, 110, &[], &[])), Applied::Gap);
    }

    #[test]
    fn only_the_band_is_stored_and_it_follows_the_mid() {
        let mut book = BinanceBook::default();
        book.load(&snapshot(
            1,
            &[(49_999.0, 1.0), (49_800.0, 2.0), (49_600.0, 3.0)],
            &[(50_001.0, 1.0), (50_250.0, 2.0), (50_400.0, 3.0)],
        ));
        // Mid 50,000: the band is 49,700 to 50,300.
        let (snap, rows) = book.record(None);
        assert!(snap);
        assert_eq!(rows, vec![(true, 49_800.0, 2.0), (true, 49_999.0, 1.0), (false, 50_001.0, 1.0), (false, 50_250.0, 2.0)]);
        assert_eq!(book.record(None), (false, vec![]));

        // A change inside the band and one outside it; a removal is stored as size 0.
        let e = event(2, 3, &[(49_900.0, 5.0), (49_000.0, 7.0)], &[(50_250.0, 0.0)]);
        assert_eq!(book.apply(&e), Applied::Yes);
        assert_eq!(book.record(Some(&e)), (false, vec![(true, 49_900.0, 5.0), (false, 50_250.0, 0.0)]));

        // The mid moves 0.1%: a new band, stored whole, now holding the 50,400 offer.
        let e = event(4, 4, &[(50_099.0, 1.0)], &[(50_001.0, 0.0), (50_101.0, 1.0)]);
        assert_eq!(book.apply(&e), Applied::Yes);
        let (snap, rows) = book.record(Some(&e));
        assert!(snap);
        assert!(rows.contains(&(false, 50_400.0, 3.0)) && rows.contains(&(true, 49_800.0, 2.0)));
        assert!(!rows.iter().any(|r| r.1 == 49_600.0 || r.1 == 49_000.0));
    }

    #[test]
    fn nothing_is_stored_while_a_side_is_empty() {
        let mut book = BinanceBook::default();
        book.load(&snapshot(1, &[(1.0, 1.0)], &[]));
        assert_eq!(book.record(None), (false, vec![]));
    }
}
