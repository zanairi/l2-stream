mod book;
mod metrics;
mod parser;
mod sync;

use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use metrics::{depth_imbalance, mid_price, LatencyTracker, OfiTracker};
use parser::{RawDepthUpdate, PRICE_DECIMALS, QTY_DECIMALS};
use sync::{DepthSnapshot, OrderBookSyncer, SyncState};

const WS_URL: &str = "wss://fstream.binance.com/ws/btcusdt@depth@100ms";
const SNAPSHOT_URL: &str = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000";
const MAX_BACKOFF_SECS: u64 = 30;
const MIN_STABLE_SYNC_SECS: u64 = 45;
const WS_READ_TIMEOUT_SECS: u64 = 15;
const WS_PONG_TIMEOUT_SECS: u64 = 5;
const DEFAULT_429_WAIT_SECS: u64 = 60;
const DEFAULT_418_WAIT_SECS: u64 = 120;
const MAX_RETRY_AFTER_SECS: u64 = 300;
const IMBALANCE_DEPTH: usize = 5;

fn format_fixed(value: i64, decimals: u32) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let abs_val = value.unsigned_abs();
    let scale = 10_u64.pow(decimals);
    let whole = abs_val / scale;
    let frac = abs_val % scale;
    format!("{sign}{whole}.{frac:0width$}", width = decimals as usize)
}

fn format_signed_fixed(value: i128, decimals: u32) -> String {
    let sign = if value > 0 {
        "+"
    } else if value < 0 {
        "-"
    } else {
        " "
    };
    let abs_val = value.unsigned_abs();
    let scale = 10_u128.pow(decimals);
    let whole = abs_val / scale;
    let frac = abs_val % scale;
    format!("{sign}{whole}.{frac:0width$}", width = decimals as usize)
}

fn print_metrics_summary(
    syncer: &OrderBookSyncer,
    ofi: &mut OfiTracker,
    latency: &LatencyTracker,
) {
    let book = syncer.book();
    let mid_str = match mid_price(book, PRICE_DECIMALS) {
        Some(m) => format!("{m:.2}"),
        None => "YOK".to_string(),
    };
    let spread_str = match book.spread() {
        Some(s) => format_fixed(s, PRICE_DECIMALS),
        None => "YOK".to_string(),
    };
    let imb_str = match depth_imbalance(book, IMBALANCE_DEPTH) {
        Some(v) => format!("{v:+.2}"),
        None => "YOK".to_string(),
    };
    let ofi_win = format_signed_fixed(ofi.take_window_sum(), QTY_DECIMALS);
    let ofi_last = match ofi.last_ofi() {
        Some(v) => format_signed_fixed(v, QTY_DECIMALS),
        None => "  YOK".to_string(),
    };
    let lat_str = match latency.stats() {
        Some(s) => format!("{}/{}/{}µs", s.p50_us, s.p95_us, s.p99_us),
        None => "-/-/-µs".to_string(),
    };
    println!(
        "[SYNCED] Mid: {mid_str:<9} | Spr: {spread_str:<5} | Imb(5): {imb_str:<6} | OFI(1s/son): {ofi_win} / {ofi_last} | p50/95/99: {lat_str:<14} | Pkt: {}",
        latency.total_recorded()
    );
}

struct SnapshotError {
    message: String,
    retry_after_secs: Option<u64>,
}

fn rate_limit_wait_secs(status_code: u16, retry_after_header: Option<&str>) -> Option<u64> {
    let default_wait = match status_code {
        429 => DEFAULT_429_WAIT_SECS,
        418 => DEFAULT_418_WAIT_SECS,
        _ => return None,
    };
    let parsed = retry_after_header
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&secs| secs > 0);
    Some(parsed.unwrap_or(default_wait).min(MAX_RETRY_AFTER_SECS))
}

async fn fetch_snapshot(client: reqwest::Client) -> Result<DepthSnapshot, SnapshotError> {
    let resp = client.get(SNAPSHOT_URL).send().await.map_err(|e| SnapshotError {
        message: format!("HTTP istek hatası: {e}"),
        retry_after_secs: None,
    })?;
    let status = resp.status();
    if !status.is_success() {
        let retry_header = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok());
        let retry_after_secs = rate_limit_wait_secs(status.as_u16(), retry_header);
        let message = match (status.as_u16(), retry_after_secs) {
            (418, Some(wait)) => format!("HTTP 418 IP geçici yasağı (bekleme={wait}s)"),
            (429, Some(wait)) => format!("HTTP 429 Rate Limit aşıldı (bekleme={wait}s)"),
            _ => format!("HTTP hata kodu: {status}"),
        };
        return Err(SnapshotError {
            message,
            retry_after_secs,
        });
    }
    resp.json::<DepthSnapshot>()
        .await
        .map_err(|e| SnapshotError {
            message: format!("Snapshot JSON ayrıştırma hatası: {e}"),
            retry_after_secs: None,
        })
}

struct SessionOutcome {
    stable_sync: bool,
    retry_after_secs: Option<u64>,
    reason: String,
}

async fn run_session(
    client: &reqwest::Client,
    syncer: &mut OrderBookSyncer,
    ofi: &mut OfiTracker,
    latency: &mut LatencyTracker,
) -> SessionOutcome {
    syncer.reset();
    ofi.reset();
    println!("[BUFFERING] WebSocket bağlantısı açılıyor: {WS_URL}");

    let connect_result = timeout(Duration::from_secs(10), connect_async(WS_URL)).await;
    let (ws_stream, response) = match connect_result {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => {
            return SessionOutcome {
                stable_sync: false,
                retry_after_secs: None,
                reason: format!("WebSocket bağlantı hatası: {e}"),
            };
        }
        Err(_) => {
            return SessionOutcome {
                stable_sync: false,
                retry_after_secs: None,
                reason: "WebSocket 10 saniye zaman aşımına uğradı".to_string(),
            };
        }
    };

    println!(
        "[BUFFERING] WebSocket açık (HTTP {}). İlk deltalar tamponlanıyor...",
        response.status()
    );

    let (mut write, mut read) = ws_stream.split();
    let mut snapshot_task: Option<tokio::task::JoinHandle<Result<DepthSnapshot, SnapshotError>>> =
        None;
    let mut snapshot_started = false;
    let mut synced_since: Option<Instant> = None;

    let is_stable = |since: Option<Instant>| {
        since.is_some_and(|t| t.elapsed() >= Duration::from_secs(MIN_STABLE_SYNC_SECS))
    };

    let mut print_ticker = tokio::time::interval(Duration::from_secs(1));
    print_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let read_watchdog = tokio::time::sleep(Duration::from_secs(WS_READ_TIMEOUT_SECS));
    tokio::pin!(read_watchdog);

    loop {
        tokio::select! {
            () = &mut read_watchdog => {
                if let Some(h) = snapshot_task.take() {
                    h.abort();
                }
                return SessionOutcome {
                    stable_sync: is_stable(synced_since),
                    retry_after_secs: None,
                    reason: format!(
                        "WebSocket {WS_READ_TIMEOUT_SECS} saniye hareketsiz kaldı (okuma zaman aşımı)"
                    ),
                };
            }
            snap_res = async {
                match snapshot_task.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            }, if snapshot_task.is_some() => {
                snapshot_task = None;
                match snap_res {
                    Ok(Ok(snapshot)) => {
                        let snap_id = snapshot.last_update_id;
                        match syncer.apply_snapshot(&snapshot) {
                            SyncState::Synced { last_u } => {
                                let active_u = *last_u;
                                synced_since = Some(Instant::now());
                                ofi.reset();
                                ofi.update(syncer.book());
                                println!("[SYNCED] Snapshot bağlandı (snapshot lastUpdateId={snap_id}, aktif u={active_u})");
                            }
                            SyncState::AwaitingBridge { snapshot_id } => {
                                println!("[AWAITING_BRIDGE] Snapshot daha yeni geldi (lastUpdateId={snapshot_id}); köprü paketi bekleniyor...");
                            }
                            SyncState::NeedsResync(reason) => {
                                return SessionOutcome {
                                    stable_sync: is_stable(synced_since),
                                    retry_after_secs: None,
                                    reason: format!("Snapshot senkronizasyonu başarısız: {reason}"),
                                };
                            }
                            SyncState::Buffering => {}
                        }
                    }
                    Ok(Err(err)) => {
                        return SessionOutcome {
                            stable_sync: is_stable(synced_since),
                            retry_after_secs: err.retry_after_secs,
                            reason: format!("REST snapshot alınamadı: {}", err.message),
                        };
                    }
                    Err(e) => {
                        return SessionOutcome {
                            stable_sync: is_stable(synced_since),
                            retry_after_secs: None,
                            reason: format!("Snapshot görevi tamamlanamadı: {e}"),
                        };
                    }
                }
            }
            _ = print_ticker.tick() => {
                if matches!(syncer.state(), SyncState::Synced { .. }) {
                    print_metrics_summary(syncer, ofi, latency);
                }
            }
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(msg)) => {
                        read_watchdog
                            .as_mut()
                            .reset(tokio::time::Instant::now() + Duration::from_secs(WS_READ_TIMEOUT_SECS));
                        match msg {
                            Message::Text(text) => {
                                let start = Instant::now();
                                let raw: RawDepthUpdate = match serde_json::from_str(text.as_str()) {
                                    Ok(packet) => packet,
                                    Err(e) => {
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionOutcome {
                                            stable_sync: is_stable(synced_since),
                                            retry_after_secs: None,
                                            reason: format!("Bozuk WebSocket JSON paketi: {e}"),
                                        };
                                    }
                                };

                                let was_synced = matches!(syncer.state(), SyncState::Synced { .. });
                                match syncer.on_delta(raw) {
                                    SyncState::Synced { last_u } => {
                                        let active_u = *last_u;
                                        if !was_synced {
                                            synced_since = Some(Instant::now());
                                            ofi.reset();
                                            ofi.update(syncer.book());
                                            println!("[SYNCED] Köprü paketi yakalandı! (aktif u={active_u})");
                                        } else {
                                            ofi.update(syncer.book());
                                            let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                                            latency.record(elapsed_us);
                                        }
                                    }
                                    SyncState::NeedsResync(reason) => {
                                        let msg = format!("Durum makinesi Resync tetikledi: {reason}");
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionOutcome {
                                            stable_sync: is_stable(synced_since),
                                            retry_after_secs: None,
                                            reason: msg,
                                        };
                                    }
                                    _ => {}
                                }

                                if !snapshot_started && syncer.buffer_len() >= 2 {
                                    snapshot_started = true;
                                    println!("[BUFFERING] {} delta tamponda; REST snapshot çekiliyor...", syncer.buffer_len());
                                    let http_client = client.clone();
                                    snapshot_task = Some(tokio::spawn(async move { fetch_snapshot(http_client).await }));
                                }
                            }
                            Message::Ping(payload) => {
                                match timeout(
                                    Duration::from_secs(WS_PONG_TIMEOUT_SECS),
                                    write.send(Message::Pong(payload)),
                                )
                                .await
                                {
                                    Ok(Ok(())) => {}
                                    Ok(Err(e)) => {
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionOutcome {
                                            stable_sync: is_stable(synced_since),
                                            retry_after_secs: None,
                                            reason: format!("Pong gönderilemedi: {e}"),
                                        };
                                    }
                                    Err(_) => {
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionOutcome {
                                            stable_sync: is_stable(synced_since),
                                            retry_after_secs: None,
                                            reason: format!(
                                                "Pong gönderimi {WS_PONG_TIMEOUT_SECS} saniye zaman aşımına uğradı"
                                            ),
                                        };
                                    }
                                }
                            }
                            Message::Close(frame) => {
                                if let Some(h) = snapshot_task.take() { h.abort(); }
                                return SessionOutcome {
                                    stable_sync: is_stable(synced_since),
                                    retry_after_secs: None,
                                    reason: format!("Borsa bağlantıyı kapattı: {frame:?}"),
                                };
                            }
                            _ => {}
                        }
                    }
                    Some(Err(e)) => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionOutcome {
                            stable_sync: is_stable(synced_since),
                            retry_after_secs: None,
                            reason: format!("WebSocket okuma hatası: {e}"),
                        };
                    }
                    None => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionOutcome {
                            stable_sync: is_stable(synced_since),
                            retry_after_secs: None,
                            reason: "WebSocket akışı sonlandı".to_string(),
                        };
                    }
                }
            }
        }
    }
}

#[tokio::main]
async fn main() {
    if rustls::crypto::ring::default_provider().install_default().is_err() {
        eprintln!("TLS şifreleme motoru başlatılamadı.");
        return;
    }

    let http_client = match reqwest::Client::builder().timeout(Duration::from_secs(10)).build() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("HTTP istemcisi oluşturulamadı: {e}");
            return;
        }
    };

    let mut syncer = OrderBookSyncer::with_default_buffer();
    let mut ofi = OfiTracker::new();
    let mut latency = LatencyTracker::with_default_window();
    let mut backoff_secs: u64 = 1;

    println!("Canlı L2 Emir Defteri & Metrik Motoru başlatılıyor (Durdurmak için Ctrl + C)...\n");

    loop {
        let outcome = run_session(&http_client, &mut syncer, &mut ofi, &mut latency).await;
        if outcome.stable_sync {
            backoff_secs = 1;
        }
        let wait_secs = match outcome.retry_after_secs {
            Some(ra) => ra.max(backoff_secs),
            None => backoff_secs,
        };
        eprintln!(
            "[RESYNC] {} | {} saniye beklenip yeniden başlanacak...\n",
            outcome.reason, wait_secs
        );
        tokio::time::sleep(Duration::from_secs(wait_secs)).await;
        backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limit_wait_respects_and_clamps_retry_after() {
        assert_eq!(rate_limit_wait_secs(500, Some("30")), None);
        assert_eq!(rate_limit_wait_secs(429, Some("45")), Some(45));
        assert_eq!(
            rate_limit_wait_secs(429, None),
            Some(DEFAULT_429_WAIT_SECS)
        );
        assert_eq!(
            rate_limit_wait_secs(418, Some("0")),
            Some(DEFAULT_418_WAIT_SECS)
        );
        assert_eq!(
            rate_limit_wait_secs(418, Some("9999")),
            Some(MAX_RETRY_AFTER_SECS)
        );
    }
}
