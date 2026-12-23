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

async fn fetch_snapshot(client: reqwest::Client) -> Result<DepthSnapshot, String> {
    let resp = client
        .get(SNAPSHOT_URL)
        .send()
        .await
        .map_err(|e| format!("HTTP istek hatası: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("HTTP hata kodu: {status}"));
    }
    resp.json::<DepthSnapshot>()
        .await
        .map_err(|e| format!("Snapshot JSON ayrıştırma hatası: {e}"))
}

struct SessionOutcome {
    synced_once: bool,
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
                synced_once: false,
                reason: format!("WebSocket bağlantı hatası: {e}"),
            };
        }
        Err(_) => {
            return SessionOutcome {
                synced_once: false,
                reason: "WebSocket 10 saniye zaman aşımına uğradı".to_string(),
            };
        }
    };

    println!(
        "[BUFFERING] WebSocket açık (HTTP {}). İlk deltalar tamponlanıyor...",
        response.status()
    );

    let (mut write, mut read) = ws_stream.split();
    let mut snapshot_task: Option<tokio::task::JoinHandle<Result<DepthSnapshot, String>>> = None;
    let mut snapshot_started = false;
    let mut synced_once = false;

    let mut print_ticker = tokio::time::interval(Duration::from_secs(1));
    print_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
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
                                synced_once = true;
                                ofi.reset();
                                ofi.update(syncer.book());
                                println!("[SYNCED] Snapshot bağlandı (snapshot lastUpdateId={snap_id}, aktif u={active_u})");
                            }
                            SyncState::AwaitingBridge { snapshot_id } => {
                                println!("[AWAITING_BRIDGE] Snapshot daha yeni geldi (lastUpdateId={snapshot_id}); köprü paketi bekleniyor...");
                            }
                            SyncState::NeedsResync(reason) => {
                                return SessionOutcome {
                                    synced_once,
                                    reason: format!("Snapshot senkronizasyonu başarısız: {reason}"),
                                };
                            }
                            SyncState::Buffering => {}
                        }
                    }
                    Ok(Err(e)) => {
                        return SessionOutcome {
                            synced_once,
                            reason: format!("REST snapshot alınamadı: {e}"),
                        };
                    }
                    Err(e) => {
                        return SessionOutcome {
                            synced_once,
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
                    Some(Ok(Message::Text(text))) => {
                        let start = Instant::now();
                        let raw: RawDepthUpdate = match serde_json::from_str(text.as_str()) {
                            Ok(packet) => packet,
                            Err(e) => {
                                if let Some(h) = snapshot_task.take() { h.abort(); }
                                return SessionOutcome {
                                    synced_once,
                                    reason: format!("Bozuk WebSocket JSON paketi: {e}"),
                                };
                            }
                        };

                        let was_synced = matches!(syncer.state(), SyncState::Synced { .. });
                        match syncer.on_delta(raw) {
                            SyncState::Synced { last_u } => {
                                let active_u = *last_u;
                                if !was_synced {
                                    synced_once = true;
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
                                return SessionOutcome { synced_once, reason: msg };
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
                    Some(Ok(Message::Ping(payload))) => {
                        if let Err(e) = write.send(Message::Pong(payload)).await {
                            if let Some(h) = snapshot_task.take() { h.abort(); }
                            return SessionOutcome { synced_once, reason: format!("Pong gönderilemedi: {e}") };
                        }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionOutcome { synced_once, reason: format!("Borsa bağlantıyı kapattı: {frame:?}") };
                    }
                    Some(Err(e)) => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionOutcome { synced_once, reason: format!("WebSocket okuma hatası: {e}") };
                    }
                    None => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionOutcome { synced_once, reason: "WebSocket akışı sonlandı".to_string() };
                    }
                    _ => {}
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
        if outcome.synced_once {
            backoff_secs = 1;
        }
        eprintln!("[RESYNC] {} | {} saniye beklenip yeniden başlanacak...\n", outcome.reason, backoff_secs);
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(MAX_BACKOFF_SECS);
    }
}
