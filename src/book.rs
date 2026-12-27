use std::collections::BTreeMap;

use crate::parser::{
    PRICE_DECIMALS, ParseFixedError, PriceLevel, QTY_DECIMALS, RawDepthUpdate, parse_level,
};

#[derive(Debug, Default)]
pub struct OrderBook {
    bids: BTreeMap<i64, i64>,
    asks: BTreeMap<i64, i64>,
}

impl OrderBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update_bid(&mut self, price: i64, qty: i64) {
        if qty <= 0 {
            self.bids.remove(&price);
        } else {
            self.bids.insert(price, qty);
        }
    }

    pub fn update_ask(&mut self, price: i64, qty: i64) {
        if qty <= 0 {
            self.asks.remove(&price);
        } else {
            self.asks.insert(price, qty);
        }
    }

    pub fn apply_raw_update(&mut self, update: &RawDepthUpdate) -> Result<(), ParseFixedError> {
        let mut parsed_bids = Vec::with_capacity(update.bids.len());
        for raw in &update.bids {
            parsed_bids.push(parse_level(raw, PRICE_DECIMALS, QTY_DECIMALS)?);
        }

        let mut parsed_asks = Vec::with_capacity(update.asks.len());
        for raw in &update.asks {
            parsed_asks.push(parse_level(raw, PRICE_DECIMALS, QTY_DECIMALS)?);
        }

        for level in parsed_bids {
            self.update_bid(level.price, level.qty);
        }
        for level in parsed_asks {
            self.update_ask(level.price, level.qty);
        }

        Ok(())
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids
            .last_key_value()
            .map(|(&price, &qty)| PriceLevel { price, qty })
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks
            .first_key_value()
            .map(|(&price, &qty)| PriceLevel { price, qty })
    }

    // BTreeMap küçükten büyüğe sıralı olduğu için en iyi alışlar mutlaka tersten (.rev()) okunur.
    pub fn top_bids(&self, depth: usize) -> impl Iterator<Item = PriceLevel> + '_ {
        self.bids
            .iter()
            .rev()
            .take(depth)
            .map(|(&price, &qty)| PriceLevel { price, qty })
    }

    pub fn top_asks(&self, depth: usize) -> impl Iterator<Item = PriceLevel> + '_ {
        self.asks
            .iter()
            .take(depth)
            .map(|(&price, &qty)| PriceLevel { price, qty })
    }

    pub fn spread(&self) -> Option<i64> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        ask.price.checked_sub(bid.price)
    }

    #[cfg(test)]
    pub fn bid_depth(&self) -> usize {
        self.bids.len()
    }

    #[cfg(test)]
    pub fn ask_depth(&self) -> usize {
        self.asks.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_book_returns_none() {
        let book = OrderBook::new();
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), None);
        assert_eq!(book.spread(), None);
        assert_eq!(book.bid_depth(), 0);
        assert_eq!(book.ask_depth(), 0);
    }

    #[test]
    fn insert_and_update_levels() {
        let mut book = OrderBook::new();
        book.update_bid(4_506_250, 1_000);
        book.update_bid(4_506_260, 3_513);
        book.update_ask(4_506_270, 5_914);
        book.update_ask(4_506_300, 13);

        assert_eq!(
            book.best_bid(),
            Some(PriceLevel {
                price: 4_506_260,
                qty: 3_513
            })
        );
        assert_eq!(
            book.best_ask(),
            Some(PriceLevel {
                price: 4_506_270,
                qty: 5_914
            })
        );
        assert_eq!(book.spread(), Some(10));

        book.update_ask(4_506_270, 5_967);
        assert_eq!(
            book.best_ask(),
            Some(PriceLevel {
                price: 4_506_270,
                qty: 5_967
            })
        );
        assert_eq!(book.ask_depth(), 2);
    }

    #[test]
    fn zero_qty_removes_best_level_and_promotes_next() {
        let mut book = OrderBook::new();
        book.update_bid(4_506_250, 1_000);
        book.update_bid(4_506_260, 3_513);
        book.update_ask(4_506_270, 5_914);
        book.update_ask(4_506_300, 13);

        book.update_ask(4_506_270, 0);
        assert_eq!(
            book.best_ask(),
            Some(PriceLevel {
                price: 4_506_300,
                qty: 13
            })
        );
        assert_eq!(book.ask_depth(), 1);
        assert_eq!(book.spread(), Some(40));

        book.update_bid(4_506_260, 0);
        assert_eq!(
            book.best_bid(),
            Some(PriceLevel {
                price: 4_506_250,
                qty: 1_000
            })
        );
        assert_eq!(book.bid_depth(), 1);
    }

    #[test]
    fn corrupted_packet_does_not_partially_mutate_book() {
        let mut book = OrderBook::new();
        book.update_bid(4_506_260, 1_000);

        let bad_packet = RawDepthUpdate {
            event_type: "depthUpdate".to_string(),
            event_time: 1,
            symbol: "BTCUSDT".to_string(),
            first_update_id: 1,
            final_update_id: 2,
            prev_final_update_id: 0,
            bids: vec![["45062.60".to_string(), "9.000".to_string()]],
            asks: vec![["BOZUK_FIYAT".to_string(), "1.000".to_string()]],
        };

        let res = book.apply_raw_update(&bad_packet);
        assert_eq!(res, Err(ParseFixedError::InvalidFormat));
        assert_eq!(
            book.best_bid(),
            Some(PriceLevel {
                price: 4_506_260,
                qty: 1_000
            })
        );
    }
}
