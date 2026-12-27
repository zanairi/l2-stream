use std::collections::VecDeque;

use crate::book::OrderBook;
use crate::parser::PriceLevel;

pub const DEFAULT_LATENCY_WINDOW: usize = 1_000;

pub fn mid_price(book: &OrderBook, price_decimals: u32) -> Option<f64> {
    let bid = book.best_bid()?;
    let ask = book.best_ask()?;
    let sum = i128::from(bid.price) + i128::from(ask.price);
    let scale = 10_f64.powi(price_decimals as i32);
    Some((sum as f64) / (2.0 * scale))
}

pub fn depth_imbalance(book: &OrderBook, levels: usize) -> Option<f64> {
    let bid_vol: i128 = book.top_bids(levels).map(|l| i128::from(l.qty)).sum();
    let ask_vol: i128 = book.top_asks(levels).map(|l| i128::from(l.qty)).sum();
    let total = bid_vol + ask_vol;
    if total <= 0 {
        return None;
    }
    Some((bid_vol - ask_vol) as f64 / total as f64)
}

#[derive(Debug, Default)]
pub struct OfiTracker {
    prev_bid: Option<PriceLevel>,
    prev_ask: Option<PriceLevel>,
    window_sum: i128,
    last_ofi: Option<i128>,
}

impl OfiTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset(&mut self) {
        self.prev_bid = None;
        self.prev_ask = None;
        self.window_sum = 0;
        self.last_ofi = None;
    }

    pub fn update(&mut self, book: &OrderBook) -> Option<i128> {
        let curr_bid = book.best_bid()?;
        let curr_ask = book.best_ask()?;

        let (prev_bid, prev_ask) = match (self.prev_bid, self.prev_ask) {
            (Some(pb), Some(pa)) => (pb, pa),
            _ => {
                self.prev_bid = Some(curr_bid);
                self.prev_ask = Some(curr_ask);
                self.last_ofi = None;
                return None;
            }
        };

        let bid_flow: i128 = if curr_bid.price > prev_bid.price {
            i128::from(curr_bid.qty)
        } else if curr_bid.price == prev_bid.price {
            i128::from(curr_bid.qty) - i128::from(prev_bid.qty)
        } else {
            -i128::from(prev_bid.qty)
        };

        let ask_flow: i128 = if curr_ask.price < prev_ask.price {
            i128::from(curr_ask.qty)
        } else if curr_ask.price == prev_ask.price {
            i128::from(curr_ask.qty) - i128::from(prev_ask.qty)
        } else {
            -i128::from(prev_ask.qty)
        };

        let ofi = bid_flow - ask_flow;
        self.prev_bid = Some(curr_bid);
        self.prev_ask = Some(curr_ask);
        self.last_ofi = Some(ofi);
        self.window_sum = self.window_sum.saturating_add(ofi);
        Some(ofi)
    }

    pub fn last_ofi(&self) -> Option<i128> {
        self.last_ofi
    }

    pub fn take_window_sum(&mut self) -> i128 {
        let sum = self.window_sum;
        self.window_sum = 0;
        sum
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyStats {
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub sample_count: usize,
}

#[derive(Debug)]
pub struct LatencyTracker {
    samples: VecDeque<u64>,
    max_window: usize,
    total_recorded: u64,
}

impl LatencyTracker {
    pub fn new(max_window: usize) -> Self {
        let cap = max_window.max(1);
        Self {
            samples: VecDeque::with_capacity(cap),
            max_window: cap,
            total_recorded: 0,
        }
    }

    pub fn with_default_window() -> Self {
        Self::new(DEFAULT_LATENCY_WINDOW)
    }

    pub fn record(&mut self, micros: u64) {
        if self.samples.len() >= self.max_window {
            self.samples.pop_front();
        }
        self.samples.push_back(micros);
        self.total_recorded = self.total_recorded.saturating_add(1);
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn total_recorded(&self) -> u64 {
        self.total_recorded
    }

    fn nearest_rank(sorted: &[u64], pct: usize) -> Option<u64> {
        if sorted.is_empty() {
            return None;
        }
        let n = sorted.len();
        let rank = (n * pct).div_ceil(100);
        let idx = rank.saturating_sub(1).min(n - 1);
        sorted.get(idx).copied()
    }

    pub fn stats(&self) -> Option<LatencyStats> {
        if self.samples.is_empty() {
            return None;
        }
        let mut sorted: Vec<u64> = self.samples.iter().copied().collect();
        sorted.sort_unstable();

        Some(LatencyStats {
            p50_us: Self::nearest_rank(&sorted, 50)?,
            p95_us: Self::nearest_rank(&sorted, 95)?,
            p99_us: Self::nearest_rank(&sorted, 99)?,
            sample_count: sorted.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn depth_imbalance_edge_cases_and_reverse_bid_order() {
        let mut book = OrderBook::new();
        assert_eq!(depth_imbalance(&book, 5), None);

        book.update_bid(10_000, 500);
        assert_eq!(depth_imbalance(&book, 5), Some(1.0));

        book.update_ask(10_100, 500);
        assert_eq!(depth_imbalance(&book, 5), Some(0.0));

        book.update_bid(10_000, 0);
        assert_eq!(depth_imbalance(&book, 5), Some(-1.0));

        let mut small_book = OrderBook::new();
        small_book.update_bid(10_000, 100);
        small_book.update_bid(10_010, 200);
        small_book.update_ask(10_020, 100);
        assert_eq!(depth_imbalance(&small_book, 5), Some(0.5));

        let mut deep_book = OrderBook::new();
        deep_book.update_bid(100, 999_999);
        deep_book.update_bid(10_010, 100);
        deep_book.update_bid(10_020, 100);
        deep_book.update_bid(10_030, 100);
        deep_book.update_bid(10_040, 100);
        deep_book.update_bid(10_050, 100);
        deep_book.update_ask(10_060, 500);
        assert_eq!(depth_imbalance(&deep_book, 5), Some(0.0));
    }

    #[test]
    fn ofi_all_six_price_transition_scenarios() {
        let mut book = OrderBook::new();
        let mut tracker = OfiTracker::new();

        book.update_bid(1000, 100);
        book.update_ask(1010, 100);
        assert_eq!(tracker.update(&book), None);

        book.update_bid(1002, 40);
        assert_eq!(tracker.update(&book), Some(40));

        book.update_bid(1002, 70);
        assert_eq!(tracker.update(&book), Some(30));

        book.update_bid(1002, 0);
        assert_eq!(tracker.update(&book), Some(-70));

        book.update_ask(1008, 60);
        assert_eq!(tracker.update(&book), Some(-60));

        book.update_ask(1008, 25);
        assert_eq!(tracker.update(&book), Some(35));

        book.update_ask(1008, 0);
        assert_eq!(tracker.update(&book), Some(25));

        assert_eq!(tracker.take_window_sum(), 0);
        assert_eq!(tracker.take_window_sum(), 0);
    }

    #[test]
    fn ofi_reset_prevents_fake_spike_after_resync() {
        let mut book = OrderBook::new();
        let mut tracker = OfiTracker::new();

        book.update_bid(1000, 500);
        book.update_ask(1010, 500);
        assert_eq!(tracker.update(&book), None);

        tracker.reset();

        let mut fresh_book = OrderBook::new();
        fresh_book.update_bid(2000, 9_999);
        fresh_book.update_ask(2010, 9_999);

        assert_eq!(tracker.update(&fresh_book), None);
        assert_eq!(tracker.last_ofi(), None);
        assert_eq!(tracker.take_window_sum(), 0);

        fresh_book.update_bid(2000, 10_050);
        assert_eq!(tracker.update(&fresh_book), Some(51));
    }

    #[test]
    fn latency_tracker_exact_percentiles_on_100_samples() {
        let mut tracker = LatencyTracker::new(100);
        assert_eq!(tracker.stats(), None);

        for us in (1..=100).rev() {
            tracker.record(us);
        }

        assert_eq!(tracker.total_recorded(), 100);
        assert_eq!(
            tracker.stats(),
            Some(LatencyStats {
                p50_us: 50,
                p95_us: 95,
                p99_us: 99,
                sample_count: 100,
            })
        );
    }

    #[test]
    fn latency_tracker_ring_buffer_keeps_fixed_memory() {
        let mut tracker = LatencyTracker::new(5);

        for us in [1000, 2000, 3000, 4000, 5000] {
            tracker.record(us);
        }
        for us in [10, 20, 30, 40, 50] {
            tracker.record(us);
        }

        assert_eq!(tracker.len(), 5);
        assert_eq!(tracker.total_recorded(), 10);
        assert_eq!(
            tracker.stats(),
            Some(LatencyStats {
                p50_us: 30,
                p95_us: 50,
                p99_us: 50,
                sample_count: 5,
            })
        );
    }

    #[test]
    fn mid_price_calculates_exact_midpoint_and_handles_empty() {
        let mut book = OrderBook::new();
        assert_eq!(mid_price(&book, 2), None);

        book.update_bid(4_501_480, 1_000);
        book.update_ask(4_501_490, 1_000);
        let mid = mid_price(&book, 2);
        assert!(matches!(mid, Some(v) if (v - 45_014.85).abs() < 1e-9));
    }

    #[test]
    fn ofi_simultaneous_bbo_shift_and_nonzero_window_sum() {
        let mut book = OrderBook::new();
        let mut tracker = OfiTracker::new();

        book.update_bid(1_000, 100);
        book.update_ask(1_010, 100);
        assert_eq!(tracker.update(&book), None);

        // In one step best_bid improves (+60) and best_ask moves down (ask_flow=+25):
        // OFI = 60 - 25 = +35
        book.update_bid(1_002, 60);
        book.update_ask(1_008, 25);
        assert_eq!(tracker.update(&book), Some(35));

        // In one step best_bid grows (+30) and best_ask is used up and moves up (ask_flow=-25):
        // OFI = 30 - (-25) = +55
        book.update_bid(1_002, 90);
        book.update_ask(1_008, 0);
        assert_eq!(tracker.update(&book), Some(55));
        assert_eq!(tracker.last_ofi(), Some(55));

        // The window sum must add up to a non-zero value (35 + 55 = 90) and reset once read
        assert_eq!(tracker.take_window_sum(), 90);
        assert_eq!(tracker.take_window_sum(), 0);
    }
}
