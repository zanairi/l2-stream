use std::collections::VecDeque;
use std::fmt;

use serde::Deserialize;

use crate::book::OrderBook;
use crate::parser::{PRICE_DECIMALS, ParseFixedError, QTY_DECIMALS, RawDepthUpdate, parse_level};

pub const DEFAULT_MAX_BUFFER_SIZE: usize = 2_000;

#[derive(Debug, Deserialize)]
pub struct DepthSnapshot {
    #[serde(rename = "lastUpdateId")]
    pub last_update_id: u64,
    pub bids: Vec<[String; 2]>,
    pub asks: Vec<[String; 2]>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResyncReason {
    BufferOverflow {
        max_size: usize,
    },
    BridgeOverflow {
        snapshot_id: u64,
        max_skipped: usize,
    },
    StaleSnapshot {
        snapshot_id: u64,
        first_event_u: u64,
    },
    SequenceGap {
        expected_pu: u64,
        actual_pu: u64,
    },
    InvalidSequenceOrder {
        last_u: Option<u64>,
        first_u: u64,
        final_u: u64,
    },
    InvalidMessageMeta {
        event_type: String,
        symbol: String,
    },
    CrossedOrEmptyBook {
        best_bid: Option<i64>,
        best_ask: Option<i64>,
    },
    ParseError(ParseFixedError),
}

impl fmt::Display for ResyncReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BufferOverflow { max_size } => {
                write!(f, "Tampon üst sınırına ulaştı ({max_size} paket)")
            }
            Self::BridgeOverflow {
                snapshot_id,
                max_skipped,
            } => {
                write!(
                    f,
                    "Köprü bekleme sınırı aşıldı (snapshot lastUpdateId={snapshot_id}, atlanan={max_skipped})"
                )
            }
            Self::StaleSnapshot {
                snapshot_id,
                first_event_u,
            } => {
                write!(
                    f,
                    "Bayat snapshot: ilk delta (U={first_event_u}) snapshot lastUpdateId ({snapshot_id}) ile köprülenemedi"
                )
            }
            Self::SequenceGap {
                expected_pu,
                actual_pu,
            } => {
                write!(
                    f,
                    "Sequence Gap: beklenen pu={expected_pu}, gelen pu={actual_pu}"
                )
            }
            Self::InvalidSequenceOrder {
                last_u,
                first_u,
                final_u,
            } => {
                write!(
                    f,
                    "Geçersiz sıra numarası monotonluğu: last_u={last_u:?}, U={first_u}, u={final_u}"
                )
            }
            Self::InvalidMessageMeta { event_type, symbol } => {
                write!(
                    f,
                    "Beklenmeyen WebSocket mesaj başlığı: e={event_type}, s={symbol}"
                )
            }
            Self::CrossedOrEmptyBook { best_bid, best_ask } => {
                write!(
                    f,
                    "Çapraz veya boş defter ihlali: best_bid={best_bid:?}, best_ask={best_ask:?}"
                )
            }
            Self::ParseError(e) => write!(f, "Veri ayrıştırma hatası: {e}"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SyncState {
    Buffering,
    AwaitingBridge { snapshot_id: u64 },
    Synced { last_u: u64 },
    NeedsResync(ResyncReason),
}

pub struct OrderBookSyncer {
    book: OrderBook,
    buffer: VecDeque<RawDepthUpdate>,
    state: SyncState,
    max_buffer_size: usize,
    bridge_skipped: usize,
}

impl OrderBookSyncer {
    pub fn new(max_buffer_size: usize) -> Self {
        Self {
            book: OrderBook::new(),
            buffer: VecDeque::new(),
            state: SyncState::Buffering,
            max_buffer_size,
            bridge_skipped: 0,
        }
    }

    pub fn with_default_buffer() -> Self {
        Self::new(DEFAULT_MAX_BUFFER_SIZE)
    }

    pub fn reset(&mut self) {
        self.book = OrderBook::new();
        self.buffer.clear();
        self.state = SyncState::Buffering;
        self.bridge_skipped = 0;
    }

    pub fn state(&self) -> &SyncState {
        &self.state
    }

    pub fn book(&self) -> &OrderBook {
        &self.book
    }

    pub fn buffer_len(&self) -> usize {
        self.buffer.len()
    }

    fn check_book_invariant(book: &OrderBook) -> Result<(), ResyncReason> {
        match (book.best_bid(), book.best_ask()) {
            (Some(bid), Some(ask)) if bid.price < ask.price => Ok(()),
            (bid, ask) => Err(ResyncReason::CrossedOrEmptyBook {
                best_bid: bid.map(|b| b.price),
                best_ask: ask.map(|a| a.price),
            }),
        }
    }

    pub fn on_delta(&mut self, event: RawDepthUpdate) -> &SyncState {
        if matches!(self.state, SyncState::NeedsResync(_)) {
            return &self.state;
        }

        if !event.has_expected_header() {
            self.book = OrderBook::new();
            self.buffer.clear();
            self.bridge_skipped = 0;
            self.state = SyncState::NeedsResync(ResyncReason::InvalidMessageMeta {
                event_type: event.event_type,
                symbol: event.symbol,
            });
            return &self.state;
        }

        match self.state {
            SyncState::NeedsResync(_) => &self.state,
            SyncState::Buffering => {
                if self.buffer.len() >= self.max_buffer_size {
                    self.buffer.clear();
                    self.state = SyncState::NeedsResync(ResyncReason::BufferOverflow {
                        max_size: self.max_buffer_size,
                    });
                    return &self.state;
                }
                self.buffer.push_back(event);
                &self.state
            }
            SyncState::AwaitingBridge { snapshot_id } => {
                if event.final_update_id < snapshot_id {
                    if self.bridge_skipped >= self.max_buffer_size {
                        self.book = OrderBook::new();
                        self.bridge_skipped = 0;
                        self.state = SyncState::NeedsResync(ResyncReason::BridgeOverflow {
                            snapshot_id,
                            max_skipped: self.max_buffer_size,
                        });
                        return &self.state;
                    }
                    self.bridge_skipped += 1;
                    return &self.state;
                }
                self.bridge_skipped = 0;

                if event.first_update_id > event.final_update_id {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(ResyncReason::InvalidSequenceOrder {
                        last_u: None,
                        first_u: event.first_update_id,
                        final_u: event.final_update_id,
                    });
                    return &self.state;
                }

                if event.prev_final_update_id > snapshot_id {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(ResyncReason::StaleSnapshot {
                        snapshot_id,
                        first_event_u: event.first_update_id,
                    });
                    return &self.state;
                }

                if let Err(e) = self.book.apply_raw_update(&event) {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(ResyncReason::ParseError(e));
                    return &self.state;
                }

                if let Err(reason) = Self::check_book_invariant(&self.book) {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(reason);
                    return &self.state;
                }

                self.state = SyncState::Synced {
                    last_u: event.final_update_id,
                };
                &self.state
            }
            SyncState::Synced { last_u } => {
                if event.prev_final_update_id != last_u {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(ResyncReason::SequenceGap {
                        expected_pu: last_u,
                        actual_pu: event.prev_final_update_id,
                    });
                    return &self.state;
                }

                if event.first_update_id <= last_u || event.final_update_id < event.first_update_id
                {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(ResyncReason::InvalidSequenceOrder {
                        last_u: Some(last_u),
                        first_u: event.first_update_id,
                        final_u: event.final_update_id,
                    });
                    return &self.state;
                }

                if let Err(e) = self.book.apply_raw_update(&event) {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(ResyncReason::ParseError(e));
                    return &self.state;
                }

                if let Err(reason) = Self::check_book_invariant(&self.book) {
                    self.book = OrderBook::new();
                    self.state = SyncState::NeedsResync(reason);
                    return &self.state;
                }

                self.state = SyncState::Synced {
                    last_u: event.final_update_id,
                };
                &self.state
            }
        }
    }

    pub fn apply_snapshot(&mut self, snapshot: &DepthSnapshot) -> &SyncState {
        if !matches!(self.state, SyncState::Buffering) {
            return &self.state;
        }

        let mut new_book = OrderBook::new();
        for raw in &snapshot.bids {
            match parse_level(raw, PRICE_DECIMALS, QTY_DECIMALS) {
                Ok(level) => new_book.update_bid(level.price, level.qty),
                Err(e) => {
                    self.buffer.clear();
                    self.state = SyncState::NeedsResync(ResyncReason::ParseError(e));
                    return &self.state;
                }
            }
        }
        for raw in &snapshot.asks {
            match parse_level(raw, PRICE_DECIMALS, QTY_DECIMALS) {
                Ok(level) => new_book.update_ask(level.price, level.qty),
                Err(e) => {
                    self.buffer.clear();
                    self.state = SyncState::NeedsResync(ResyncReason::ParseError(e));
                    return &self.state;
                }
            }
        }

        // Ham snapshot tek başına geçerli olmalı: tampondaki deltalar boş veya çapraz bir
        // snapshot'ı maskeleyip eksik defteri Synced gösterebilir.
        if let Err(reason) = Self::check_book_invariant(&new_book) {
            self.buffer.clear();
            self.state = SyncState::NeedsResync(reason);
            return &self.state;
        }

        // u < lastUpdateId olan eski paketleri at
        while let Some(front) = self.buffer.front() {
            if front.final_update_id < snapshot.last_update_id {
                self.buffer.pop_front();
            } else {
                break;
            }
        }

        // Tampon boşsa snapshot daha yenidir: yoldaki köprü paketini bekle
        let first = match self.buffer.pop_front() {
            Some(ev) => ev,
            None => {
                self.book = new_book;
                self.bridge_skipped = 0;
                self.state = SyncState::AwaitingBridge {
                    snapshot_id: snapshot.last_update_id,
                };
                return &self.state;
            }
        };

        if first.first_update_id > first.final_update_id {
            self.buffer.clear();
            self.state = SyncState::NeedsResync(ResyncReason::InvalidSequenceOrder {
                last_u: None,
                first_u: first.first_update_id,
                final_u: first.final_update_id,
            });
            return &self.state;
        }

        if first.prev_final_update_id > snapshot.last_update_id
            || first.final_update_id < snapshot.last_update_id
        {
            self.buffer.clear();
            self.state = SyncState::NeedsResync(ResyncReason::StaleSnapshot {
                snapshot_id: snapshot.last_update_id,
                first_event_u: first.first_update_id,
            });
            return &self.state;
        }

        if let Err(e) = new_book.apply_raw_update(&first) {
            self.buffer.clear();
            self.state = SyncState::NeedsResync(ResyncReason::ParseError(e));
            return &self.state;
        }
        let mut last_u = first.final_update_id;

        while let Some(next_event) = self.buffer.pop_front() {
            if next_event.prev_final_update_id != last_u {
                self.buffer.clear();
                self.state = SyncState::NeedsResync(ResyncReason::SequenceGap {
                    expected_pu: last_u,
                    actual_pu: next_event.prev_final_update_id,
                });
                return &self.state;
            }

            if next_event.first_update_id <= last_u
                || next_event.final_update_id < next_event.first_update_id
            {
                self.buffer.clear();
                self.state = SyncState::NeedsResync(ResyncReason::InvalidSequenceOrder {
                    last_u: Some(last_u),
                    first_u: next_event.first_update_id,
                    final_u: next_event.final_update_id,
                });
                return &self.state;
            }

            if let Err(e) = new_book.apply_raw_update(&next_event) {
                self.buffer.clear();
                self.state = SyncState::NeedsResync(ResyncReason::ParseError(e));
                return &self.state;
            }
            last_u = next_event.final_update_id;
        }

        if let Err(reason) = Self::check_book_invariant(&new_book) {
            self.state = SyncState::NeedsResync(reason);
            return &self.state;
        }

        self.book = new_book;
        self.state = SyncState::Synced { last_u };
        &self.state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::PriceLevel;

    fn make_delta(
        first_u: u64,
        final_u: u64,
        pu: u64,
        bids: &[(&str, &str)],
        asks: &[(&str, &str)],
    ) -> RawDepthUpdate {
        RawDepthUpdate {
            event_type: "depthUpdate".to_string(),
            event_time: 1,
            symbol: "BTCUSDT".to_string(),
            first_update_id: first_u,
            final_update_id: final_u,
            prev_final_update_id: pu,
            bids: bids
                .iter()
                .map(|(p, q)| [(*p).to_string(), (*q).to_string()])
                .collect(),
            asks: asks
                .iter()
                .map(|(p, q)| [(*p).to_string(), (*q).to_string()])
                .collect(),
        }
    }

    fn make_snapshot(
        last_update_id: u64,
        bids: &[(&str, &str)],
        asks: &[(&str, &str)],
    ) -> DepthSnapshot {
        DepthSnapshot {
            last_update_id,
            bids: bids
                .iter()
                .map(|(p, q)| [(*p).to_string(), (*q).to_string()])
                .collect(),
            asks: asks
                .iter()
                .map(|(p, q)| [(*p).to_string(), (*q).to_string()])
                .collect(),
        }
    }

    #[test]
    fn drops_old_events_and_bridges_snapshot_correctly() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(90, 99, 89, &[("44999.00", "9.999")], &[]));
        syncer.on_delta(make_delta(100, 105, 99, &[("45000.10", "3.000")], &[]));
        syncer.on_delta(make_delta(106, 110, 105, &[], &[("45000.20", "1.500")]));

        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.50", "2.000")]);
        let state = syncer.apply_snapshot(&snap);

        assert_eq!(*state, SyncState::Synced { last_u: 110 });
        assert_eq!(syncer.buffer_len(), 0);
        assert_eq!(
            syncer.book().best_bid(),
            Some(PriceLevel {
                price: 4_500_010,
                qty: 3_000
            })
        );
        assert_eq!(
            syncer.book().best_ask(),
            Some(PriceLevel {
                price: 4_500_020,
                qty: 1_500
            })
        );
        assert_eq!(syncer.book().spread(), Some(10));
        assert_eq!(syncer.book().bid_depth(), 2);
    }

    #[test]
    fn detects_stale_snapshot_when_first_event_exceeds_last_update_id() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(150, 160, 149, &[("45000.00", "1.000")], &[]));

        let stale_snap = make_snapshot(100, &[("45000.00", "1.000")], &[("45000.50", "1.000")]);
        let state = syncer.apply_snapshot(&stale_snap);

        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::StaleSnapshot {
                snapshot_id: 100,
                first_event_u: 150,
            })
        );
    }

    #[test]
    fn detects_sequence_gap_in_synced_stream() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));

        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::Synced { last_u: 105 }
        );

        let state = syncer.on_delta(make_delta(106, 110, 999, &[], &[]));
        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::SequenceGap {
                expected_pu: 105,
                actual_pu: 999,
            })
        );
        assert_eq!(syncer.book().bid_depth(), 0);
    }

    #[test]
    fn detects_crossed_book_in_synced_stream() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));

        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::Synced { last_u: 105 }
        );

        let state = syncer.on_delta(make_delta(106, 110, 105, &[("45000.10", "5.000")], &[]));
        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::CrossedOrEmptyBook {
                best_bid: Some(4_500_010),
                best_ask: Some(4_500_010),
            })
        );
        assert_eq!(syncer.book().bid_depth(), 0);
    }

    #[test]
    fn reset_clears_book_and_buffer_for_clean_resync() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        syncer.apply_snapshot(&snap);

        syncer.on_delta(make_delta(106, 110, 999, &[], &[]));
        assert!(matches!(syncer.state(), SyncState::NeedsResync(_)));

        syncer.reset();
        assert_eq!(*syncer.state(), SyncState::Buffering);
        assert_eq!(syncer.buffer_len(), 0);
        assert_eq!(syncer.book().bid_depth(), 0);
        assert_eq!(syncer.book().ask_depth(), 0);

        syncer.on_delta(make_delta(200, 205, 199, &[], &[]));
        let fresh_snap = make_snapshot(202, &[("46000.00", "2.000")], &[("46000.10", "2.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&fresh_snap),
            SyncState::Synced { last_u: 205 }
        );
        assert_eq!(syncer.book().spread(), Some(10));
    }

    #[test]
    fn triggers_resync_on_buffer_overflow() {
        let mut syncer = OrderBookSyncer::new(2);
        assert_eq!(
            *syncer.on_delta(make_delta(1, 2, 0, &[], &[])),
            SyncState::Buffering
        );
        assert_eq!(
            *syncer.on_delta(make_delta(3, 4, 2, &[], &[])),
            SyncState::Buffering
        );
        assert_eq!(syncer.buffer_len(), 2);

        let state = syncer.on_delta(make_delta(5, 6, 4, &[], &[]));
        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::BufferOverflow { max_size: 2 })
        );
        assert_eq!(syncer.buffer_len(), 0);
    }

    #[test]
    fn rejects_crossed_book_on_initial_sync() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[("45001.00", "1.000")], &[]));

        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.50", "1.000")]);
        let state = syncer.apply_snapshot(&snap);

        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::CrossedOrEmptyBook {
                best_bid: Some(4_500_100),
                best_ask: Some(4_500_050),
            })
        );
        assert_eq!(syncer.book().bid_depth(), 0);
    }

    #[test]
    fn awaits_bridge_when_snapshot_is_newer_than_buffer() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        // Tamponda sadece eski paket var (u=99)
        syncer.on_delta(make_delta(90, 99, 89, &[("44999.00", "1.000")], &[]));

        // Snapshot daha yeni (105) -> tampon boşalır ve AwaitingBridge durumuna geçer
        let snap = make_snapshot(105, &[("45000.00", "1.000")], &[("45000.20", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::AwaitingBridge { snapshot_id: 105 }
        );

        // Yoldaki köprü paketi gelir (100 <= 105 <= 110) -> kopmadan Synced!
        let state = syncer.on_delta(make_delta(100, 110, 99, &[("45000.10", "2.000")], &[]));
        assert_eq!(*state, SyncState::Synced { last_u: 110 });
        assert_eq!(syncer.book().spread(), Some(10));
    }

    #[test]
    fn awaiting_bridge_detects_stale_snapshot_if_next_event_skips_id() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(90, 99, 89, &[], &[]));

        let snap = make_snapshot(105, &[("45000.00", "1.000")], &[("45000.20", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::AwaitingBridge { snapshot_id: 105 }
        );

        // Gelen sonraki paket 105'i atlamış (pu=119 > 105) -> StaleSnapshot!
        let state = syncer.on_delta(make_delta(120, 130, 119, &[], &[]));
        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::StaleSnapshot {
                snapshot_id: 105,
                first_event_u: 120,
            })
        );
        assert_eq!(syncer.book().bid_depth(), 0);
    }

    #[test]
    fn detects_sequence_gap_during_buffered_snapshot_replay() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[("45000.00", "1.000")], &[]));
        syncer.on_delta(make_delta(110, 115, 108, &[], &[("45000.20", "1.000")]));

        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        let state = syncer.apply_snapshot(&snap);

        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::SequenceGap {
                expected_pu: 105,
                actual_pu: 108,
            })
        );
        assert_eq!(syncer.buffer_len(), 0);
        assert_eq!(syncer.book().bid_depth(), 0);
    }

    #[test]
    fn detects_empty_side_in_synced_stream_as_crossed_or_empty() {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));

        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::Synced { last_u: 105 }
        );

        let state = syncer.on_delta(make_delta(106, 110, 105, &[("45000.00", "0.000")], &[]));
        assert_eq!(
            *state,
            SyncState::NeedsResync(ResyncReason::CrossedOrEmptyBook {
                best_bid: None,
                best_ask: Some(4_500_010),
            })
        );
        assert_eq!(syncer.book().ask_depth(), 0);
    }

    #[test]
    fn bridges_futures_shard_gap_when_pu_at_or_below_snapshot_id() {
        // 1) Tampon üzerinden köprüleme: pu (100) <= lastUpdateId (103) < U (108)
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(90, 100, 85, &[], &[]));
        syncer.on_delta(make_delta(108, 112, 100, &[("45000.05", "2.500")], &[]));

        let snap = make_snapshot(103, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::Synced { last_u: 112 }
        );
        assert_eq!(syncer.book().spread(), Some(5));

        // 2) AwaitingBridge üzerinden köprüleme: pu (105) == lastUpdateId (105) < U (110)
        syncer.reset();
        syncer.on_delta(make_delta(90, 99, 85, &[], &[]));
        let newer_snap = make_snapshot(105, &[("45000.00", "1.000")], &[("45000.20", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&newer_snap),
            SyncState::AwaitingBridge { snapshot_id: 105 }
        );
        let bridged = syncer.on_delta(make_delta(110, 115, 105, &[("45000.10", "3.000")], &[]));
        assert_eq!(*bridged, SyncState::Synced { last_u: 115 });
        assert_eq!(syncer.book().spread(), Some(10));
    }

    #[test]
    fn rejects_non_monotonic_sequence_and_invalid_meta_and_bridge_overflow() {
        // Synced akışta pu == last_u olsa bile U <= last_u veya u < U reddedilmeli
        let mut syncer = OrderBookSyncer::new(2);
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
        let snap = make_snapshot(102, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&snap),
            SyncState::Synced { last_u: 105 }
        );

        let regressed = syncer.on_delta(make_delta(105, 104, 105, &[], &[]));
        assert_eq!(
            *regressed,
            SyncState::NeedsResync(ResyncReason::InvalidSequenceOrder {
                last_u: Some(105),
                first_u: 105,
                final_u: 104,
            })
        );

        // AwaitingBridge girişinde bozuk/çapraz snapshot anında reddedilmeli
        syncer.reset();
        let crossed_snap = make_snapshot(200, &[("45001.00", "1.000")], &[("45000.00", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&crossed_snap),
            SyncState::NeedsResync(ResyncReason::CrossedOrEmptyBook {
                best_bid: Some(4_500_100),
                best_ask: Some(4_500_000),
            })
        );

        // AwaitingBridge içinde u < snapshot_id atlama sınırı aşılırsa BridgeOverflow tetiklenmeli
        syncer.reset();
        let valid_snap = make_snapshot(200, &[("45000.00", "1.000")], &[("45000.10", "1.000")]);
        assert_eq!(
            *syncer.apply_snapshot(&valid_snap),
            SyncState::AwaitingBridge { snapshot_id: 200 }
        );
        assert_eq!(
            *syncer.on_delta(make_delta(150, 160, 140, &[], &[])),
            SyncState::AwaitingBridge { snapshot_id: 200 }
        );
        assert_eq!(
            *syncer.on_delta(make_delta(161, 170, 160, &[], &[])),
            SyncState::AwaitingBridge { snapshot_id: 200 }
        );
        assert_eq!(
            *syncer.on_delta(make_delta(171, 180, 170, &[], &[])),
            SyncState::NeedsResync(ResyncReason::BridgeOverflow {
                snapshot_id: 200,
                max_skipped: 2,
            })
        );

        // Yanlış sembol veya olay tipi reddedilmeli
        syncer.reset();
        let mut wrong_symbol = make_delta(100, 105, 99, &[], &[]);
        wrong_symbol.symbol = "ETHUSDT".to_string();
        assert_eq!(
            *syncer.on_delta(wrong_symbol),
            SyncState::NeedsResync(ResyncReason::InvalidMessageMeta {
                event_type: "depthUpdate".to_string(),
                symbol: "ETHUSDT".to_string(),
            })
        );
    }

    const BID: &[(&str, &str)] = &[("45000.00", "1.000")];
    const ASK: &[(&str, &str)] = &[("45000.10", "1.000")];

    fn synced_at_105() -> OrderBookSyncer {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
        assert_eq!(
            *syncer.apply_snapshot(&make_snapshot(102, BID, ASK)),
            SyncState::Synced { last_u: 105 }
        );
        syncer
    }

    fn awaiting_bridge_at_105() -> OrderBookSyncer {
        let mut syncer = OrderBookSyncer::with_default_buffer();
        assert_eq!(
            *syncer.apply_snapshot(&make_snapshot(105, BID, ASK)),
            SyncState::AwaitingBridge { snapshot_id: 105 }
        );
        syncer
    }

    fn assert_rejected(syncer: &OrderBookSyncer, expected: ResyncReason) {
        assert_eq!(*syncer.state(), SyncState::NeedsResync(expected));
        assert_eq!(syncer.buffer_len(), 0);
        assert_eq!(syncer.book().bid_depth(), 0);
        assert_eq!(syncer.book().ask_depth(), 0);
    }

    #[test]
    fn rejects_empty_or_crossed_snapshot_even_if_buffered_delta_masks_it() {
        // Delta tek başına iki tarafı da doldurur; boş snapshot yine de reddedilmeli.
        for (bids, asks) in [(&[][..], &[][..]), (BID, &[]), (&[], ASK)] {
            let mut syncer = OrderBookSyncer::with_default_buffer();
            syncer.on_delta(make_delta(100, 105, 99, BID, ASK));
            syncer.apply_snapshot(&make_snapshot(102, bids, asks));
            assert_rejected(
                &syncer,
                ResyncReason::CrossedOrEmptyBook {
                    best_bid: bids.first().map(|_| 4_500_000),
                    best_ask: asks.first().map(|_| 4_500_010),
                },
            );
        }

        // Çapraz kademeyi silen delta, çapraz snapshot'ı geçerli kılmamalı.
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[("45001.00", "0.000")], &[]));
        let crossed = make_snapshot(102, &[("45000.00", "1.000"), ("45001.00", "1.000")], ASK);
        syncer.apply_snapshot(&crossed);
        assert_rejected(
            &syncer,
            ResyncReason::CrossedOrEmptyBook {
                best_bid: Some(4_500_100),
                best_ask: Some(4_500_010),
            },
        );
    }

    #[test]
    fn parse_error_on_any_path_triggers_resync_and_clears_book() {
        let bad: &[(&str, &str)] = &[("45000.001", "1.000")];
        let expected = || ResyncReason::ParseError(ParseFixedError::TooManyDecimals);

        // Snapshot satırları: tek bozuk satır sessizce atlanmamalı.
        let mixed: &[(&str, &str)] = &[("45000.00", "1.000"), ("45000.001", "1.000")];
        for (bids, asks) in [(mixed, ASK), (BID, mixed)] {
            let mut syncer = OrderBookSyncer::with_default_buffer();
            syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
            syncer.apply_snapshot(&make_snapshot(102, bids, asks));
            assert_rejected(&syncer, expected());
        }

        // Tampon tekrarı: köprü paketi ve ondan sonraki paket.
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, bad, &[]));
        syncer.on_delta(make_delta(106, 110, 105, &[], &[]));
        syncer.apply_snapshot(&make_snapshot(102, BID, ASK));
        assert_rejected(&syncer, expected());

        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
        syncer.on_delta(make_delta(106, 110, 105, &[], bad));
        syncer.on_delta(make_delta(111, 115, 110, &[], &[]));
        syncer.apply_snapshot(&make_snapshot(102, BID, ASK));
        assert_rejected(&syncer, expected());

        // Canlı akış: köprü beklerken ve Synced iken.
        let mut syncer = awaiting_bridge_at_105();
        syncer.on_delta(make_delta(106, 110, 105, bad, &[]));
        assert_rejected(&syncer, expected());

        let mut syncer = synced_at_105();
        syncer.on_delta(make_delta(106, 110, 105, bad, &[]));
        assert_rejected(&syncer, expected());
    }

    #[test]
    fn each_monotonicity_condition_is_enforced_on_its_own() {
        // (U, u): yalnızca U <= last_u ihlali, ardından yalnızca u < U ihlali. pu hep doğru.
        for (first_u, final_u) in [(105, 110), (110, 108)] {
            let expected = || ResyncReason::InvalidSequenceOrder {
                last_u: Some(105),
                first_u,
                final_u,
            };
            let mut syncer = synced_at_105();
            syncer.on_delta(make_delta(first_u, final_u, 105, &[], &[]));
            assert_rejected(&syncer, expected());

            let mut syncer = OrderBookSyncer::with_default_buffer();
            syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
            syncer.on_delta(make_delta(first_u, final_u, 105, &[], &[]));
            syncer.apply_snapshot(&make_snapshot(102, BID, ASK));
            assert_rejected(&syncer, expected());
        }

        // Köprü paketinde U > u: hem tampondan hem AwaitingBridge üzerinden.
        let expected = || ResyncReason::InvalidSequenceOrder {
            last_u: None,
            first_u: 120,
            final_u: 110,
        };
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(120, 110, 99, &[], &[]));
        syncer.apply_snapshot(&make_snapshot(105, BID, ASK));
        assert_rejected(&syncer, expected());

        let mut syncer = awaiting_bridge_at_105();
        syncer.on_delta(make_delta(120, 110, 99, &[], &[]));
        assert_rejected(&syncer, expected());
    }

    #[test]
    fn accepts_exact_boundary_update_ids() {
        // (U, u, pu), snapshot lastUpdateId = 105:
        // u == lastUpdateId | pu == lastUpdateId ve tek kimlikli paket (U == u)
        for (first_u, final_u, pu) in [(100, 105, 99), (106, 106, 105)] {
            let mut buffered = OrderBookSyncer::with_default_buffer();
            buffered.on_delta(make_delta(first_u, final_u, pu, &[], &[]));
            buffered.apply_snapshot(&make_snapshot(105, BID, ASK));

            let mut bridged = awaiting_bridge_at_105();
            bridged.on_delta(make_delta(first_u, final_u, pu, &[], &[]));

            for mut syncer in [buffered, bridged] {
                assert_eq!(*syncer.state(), SyncState::Synced { last_u: final_u });
                // Synced akışta da U == u geçerlidir.
                let next = final_u + 1;
                syncer.on_delta(make_delta(next, next, final_u, &[], &[]));
                assert_eq!(*syncer.state(), SyncState::Synced { last_u: next });
            }
        }

        // Tampon tekrarındaki ikinci pakette de U == u geçerlidir.
        let mut syncer = OrderBookSyncer::with_default_buffer();
        syncer.on_delta(make_delta(100, 105, 99, &[], &[]));
        syncer.on_delta(make_delta(106, 106, 105, &[], &[]));
        assert_eq!(
            *syncer.apply_snapshot(&make_snapshot(102, BID, ASK)),
            SyncState::Synced { last_u: 106 }
        );
    }

    #[test]
    fn bridge_packet_that_crosses_book_is_rejected() {
        let mut syncer = awaiting_bridge_at_105();
        syncer.on_delta(make_delta(106, 110, 105, &[("45000.10", "1.000")], &[]));
        assert_rejected(
            &syncer,
            ResyncReason::CrossedOrEmptyBook {
                best_bid: Some(4_500_010),
                best_ask: Some(4_500_010),
            },
        );
    }

    #[test]
    fn wrong_header_in_synced_stream_clears_book_and_late_snapshot_is_ignored() {
        let mut syncer = synced_at_105();
        syncer.apply_snapshot(&make_snapshot(
            500,
            &[("1.00", "1.000")],
            &[("2.00", "1.000")],
        ));
        assert_eq!(*syncer.state(), SyncState::Synced { last_u: 105 });
        assert_eq!(syncer.book().spread(), Some(10));

        let mut wrong_event = make_delta(106, 110, 105, &[], &[]);
        wrong_event.event_type = "bookTicker".to_string();
        syncer.on_delta(wrong_event);
        assert_rejected(
            &syncer,
            ResyncReason::InvalidMessageMeta {
                event_type: "bookTicker".to_string(),
                symbol: "BTCUSDT".to_string(),
            },
        );
    }
}
