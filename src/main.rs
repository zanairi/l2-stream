// println!/eprintln! kapalı pipe veya dolu diskte panikler; bunun yerine log_out/log_err kullanılır.
#![deny(clippy::print_stdout, clippy::print_stderr)]

mod book;
mod metrics;
mod parser;
mod storage;
mod sync;

use std::io::Write;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::watch;
use tokio::time::{Interval, timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Error as WsError, Message},
};

use metrics::{LatencyTracker, OfiTracker, depth_imbalance, mid_price};
use parser::{PRICE_DECIMALS, QTY_DECIMALS, RawDepthUpdate};
use storage::{BookRecord, RecordMeta, StorageConfig, StorageHandle, StorageTelemetry};
use sync::{DepthSnapshot, OrderBookSyncer, SyncState};

const WS_URL: &str = "wss://fstream.binance.com/public/ws/btcusdt@depth@100ms";
const SNAPSHOT_URL: &str = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000";
const MAX_BACKOFF_SECS: u64 = 30;
const MIN_STABLE_SYNC_SECS: u64 = 45;
const WS_READ_TIMEOUT_SECS: u64 = 15;
const WS_PONG_TIMEOUT_SECS: u64 = 5;
const DEFAULT_429_WAIT_SECS: u64 = 60;
const DEFAULT_418_WAIT_SECS: u64 = 120;
const MAX_429_WAIT_SECS: u64 = 300;
// Binance IP yasakları 2 dakikadan 3 güne kadar uzar; yasak bitmeden istek atmak yasağı uzatabilir.
const MAX_418_WAIT_SECS: u64 = 3 * 24 * 60 * 60;
const IMBALANCE_DEPTH: usize = 5;
const HEALTH_LOG_INTERVAL_SECS: u64 = 60;

// Log yazılamaması motoru durdurmamalı; yazma hatası bilinçli olarak yok sayılır.
fn log_out(line: std::fmt::Arguments<'_>) {
    let _ = writeln!(std::io::stdout(), "{line}");
}

fn log_err(line: std::fmt::Arguments<'_>) {
    let _ = writeln!(std::io::stderr(), "{line}");
}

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

fn clamp_i128_to_i64(value: i128) -> i64 {
    value.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

fn now_unix_micros() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO);
    i64::try_from(dur.as_micros()).unwrap_or(i64::MAX)
}

fn print_metrics_summary(syncer: &OrderBookSyncer, ofi: &mut OfiTracker, latency: &LatencyTracker) {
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
    log_out(format_args!(
        "[SYNCED] Mid: {mid_str:<9} | Spr: {spread_str:<5} | Imb(5): {imb_str:<6} | OFI(1s/son): {ofi_win} / {ofi_last} | p50/95/99: {lat_str:<14} | Pkt: {}",
        latency.total_recorded()
    ));
}

/// `resync_epoch` sayımının başlangıcı (Unix ms); süreç yeniden başlayınca eski epoch'lar tekrarlanmaz.
/// Oturumlar arası bekleme en az 1 saniye olduğundan sayaç duvar saatini geçemez.
fn resync_epoch_base(started_at_us: i64) -> u64 {
    u64::try_from(started_at_us / 1_000).unwrap_or(0)
}

fn health_line(
    started_at: Instant,
    session_no: u64,
    resync_epoch: u64,
    processed_msgs: u64,
    telemetry: &StorageTelemetry,
    latency: &LatencyTracker,
) -> String {
    let uptime_s = started_at.elapsed().as_secs();
    let written_rows = telemetry.written_rows();
    let sealed_rows = telemetry.sealed_rows();
    let dropped_records = telemetry.dropped_records();
    let active_file = telemetry.active_file();
    let (p50, p95, p99) = match latency.stats() {
        Some(s) => (
            s.p50_us.to_string(),
            s.p95_us.to_string(),
            s.p99_us.to_string(),
        ),
        None => ("-".to_string(), "-".to_string(), "-".to_string()),
    };
    let tag = if dropped_records > 0 {
        "[HEALTH][ALERT:DROPPED_RECORDS]"
    } else {
        "[HEALTH]"
    };
    format!(
        "{tag} uptime_s={uptime_s} sessions={session_no} resync_epoch={resync_epoch} processed_msgs={processed_msgs} written_rows={written_rows} sealed_rows={sealed_rows} dropped_records={dropped_records} p50/p95/p99_us={p50}/{p95}/{p99} active_file={active_file}"
    )
}

fn spawn_shutdown_listener() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            match signal(SignalKind::terminate()) {
                Ok(mut sigterm) => {
                    tokio::select! {
                        _ = tokio::signal::ctrl_c() => {
                            log_out(format_args!("\n[SHUTDOWN] SIGINT (Ctrl+C) alındı; güvenli kapanış başlatılıyor..."));
                        }
                        _ = sigterm.recv() => {
                            log_out(format_args!("\n[SHUTDOWN] SIGTERM alındı; güvenli kapanış başlatılıyor..."));
                        }
                    }
                }
                Err(e) => {
                    log_err(format_args!(
                        "[WARN] SIGTERM dinleyicisi kurulamadı ({e}); yalnızca SIGINT dinleniyor."
                    ));
                    let _ = tokio::signal::ctrl_c().await;
                    log_out(format_args!(
                        "\n[SHUTDOWN] SIGINT (Ctrl+C) alındı; güvenli kapanış başlatılıyor..."
                    ));
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            log_out(format_args!(
                "\n[SHUTDOWN] SIGINT (Ctrl+C) alındı; güvenli kapanış başlatılıyor..."
            ));
        }
        let _ = tx.send(true);
    });
    rx
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

struct SnapshotError {
    message: String,
    retry_after_secs: Option<u64>,
}

fn rate_limit_wait_secs(status_code: u16, retry_after_header: Option<&str>) -> Option<u64> {
    let (default_wait, max_wait) = match status_code {
        429 => (DEFAULT_429_WAIT_SECS, MAX_429_WAIT_SECS),
        418 => (DEFAULT_418_WAIT_SECS, MAX_418_WAIT_SECS),
        _ => return None,
    };
    let parsed = retry_after_header
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&secs| secs > 0);
    Some(parsed.unwrap_or(default_wait).min(max_wait))
}

fn retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<&str> {
    headers.get("retry-after").and_then(|v| v.to_str().ok())
}

async fn fetch_snapshot(
    client: reqwest::Client,
    url: String,
) -> Result<DepthSnapshot, SnapshotError> {
    let resp = client.get(url).send().await.map_err(|e| SnapshotError {
        message: format!("HTTP istek hatası: {e}"),
        retry_after_secs: None,
    })?;
    let status = resp.status();
    if !status.is_success() {
        let retry_after_secs =
            rate_limit_wait_secs(status.as_u16(), retry_after_header(resp.headers()));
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

enum SessionControl {
    Resync(SessionOutcome),
    Shutdown,
    WriterDead,
}

struct SessionOutcome {
    stable_sync: bool,
    retry_after_secs: Option<u64>,
    reason: String,
}

// Kararlı süre son depth paketine kadar ölçülür; watchdog'un beklediği sessizlik sayılmaz.
fn is_stable_sync(
    synced_since: Option<Instant>,
    last_depth_at: Option<Instant>,
    min_stable_sync: Duration,
) -> bool {
    match (synced_since, last_depth_at) {
        (Some(since), Some(last)) => last.saturating_duration_since(since) >= min_stable_sync,
        _ => false,
    }
}

/// `(şimdi beklenecek süre, sonraki backoff)` döner.
fn plan_backoff(backoff_secs: u64, outcome: &SessionOutcome) -> (u64, u64) {
    let base = if outcome.stable_sync { 1 } else { backoff_secs };
    let wait = outcome.retry_after_secs.map_or(base, |ra| ra.max(base));
    (wait, (base * 2).min(MAX_BACKOFF_SECS))
}

struct RuntimeContext<'a> {
    ws_url: &'a str,
    snapshot_url: &'a str,
    read_timeout: Duration,
    min_stable_sync: Duration,
    started_at: Instant,
    session_no: u64,
    resync_epoch: u64,
    processed_msgs: &'a mut u64,
    storage: &'a StorageHandle,
    health_ticker: &'a mut Interval,
    shutdown_rx: &'a mut watch::Receiver<bool>,
}

async fn run_session(
    client: &reqwest::Client,
    syncer: &mut OrderBookSyncer,
    ofi: &mut OfiTracker,
    latency: &mut LatencyTracker,
    ctx: &mut RuntimeContext<'_>,
) -> SessionControl {
    syncer.reset();
    ofi.reset();
    log_out(format_args!(
        "[BUFFERING] (epoch={}) WebSocket bağlantısı açılıyor: {}",
        ctx.resync_epoch, ctx.ws_url
    ));

    let connect_result = tokio::select! {
        () = wait_for_shutdown(ctx.shutdown_rx) => {
            return SessionControl::Shutdown;
        }
        res = timeout(Duration::from_secs(10), connect_async(ctx.ws_url)) => res,
    };

    let (ws_stream, response) = match connect_result {
        Ok(Ok(pair)) => pair,
        Ok(Err(e)) => {
            // Borsa el sıkışmayı 429/418 ile reddederse REST'teki bekleme kuralı geçerlidir.
            let retry_after_secs = match &e {
                WsError::Http(resp) => {
                    rate_limit_wait_secs(resp.status().as_u16(), retry_after_header(resp.headers()))
                }
                _ => None,
            };
            return SessionControl::Resync(SessionOutcome {
                stable_sync: false,
                retry_after_secs,
                reason: format!("WebSocket bağlantı hatası: {e}"),
            });
        }
        Err(_) => {
            return SessionControl::Resync(SessionOutcome {
                stable_sync: false,
                retry_after_secs: None,
                reason: "WebSocket 10 saniye zaman aşımına uğradı".to_string(),
            });
        }
    };

    log_out(format_args!(
        "[BUFFERING] WebSocket açık (HTTP {}). İlk deltalar tamponlanıyor...",
        response.status()
    ));

    let (mut write, mut read) = ws_stream.split();
    let mut snapshot_task: Option<tokio::task::JoinHandle<Result<DepthSnapshot, SnapshotError>>> =
        None;
    let mut snapshot_started = false;
    let mut synced_since: Option<Instant> = None;
    let mut last_depth_at: Option<Instant> = None;

    let mut print_ticker = tokio::time::interval(Duration::from_secs(1));
    print_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let read_watchdog = tokio::time::sleep(ctx.read_timeout);
    tokio::pin!(read_watchdog);

    loop {
        tokio::select! {
            () = wait_for_shutdown(ctx.shutdown_rx) => {
                if let Some(h) = snapshot_task.take() {
                    h.abort();
                }
                let _ = timeout(Duration::from_secs(1), write.close()).await;
                return SessionControl::Shutdown;
            }
            () = &mut read_watchdog => {
                if let Some(h) = snapshot_task.take() {
                    h.abort();
                }
                return SessionControl::Resync(SessionOutcome {
                    stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                    retry_after_secs: None,
                    reason: format!(
                        "{:?} boyunca depth paketi gelmedi (okuma zaman aşımı)",
                        ctx.read_timeout
                    ),
                });
            }
            _ = ctx.health_ticker.tick() => {
                log_out(format_args!("{}", health_line(
                    ctx.started_at,
                    ctx.session_no,
                    ctx.resync_epoch,
                    *ctx.processed_msgs,
                    ctx.storage.telemetry(),
                    latency,
                )));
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
                                log_out(format_args!("[SYNCED] Snapshot bağlandı (snapshot lastUpdateId={snap_id}, aktif u={active_u})"));
                            }
                            SyncState::AwaitingBridge { snapshot_id } => {
                                log_out(format_args!("[AWAITING_BRIDGE] Snapshot daha yeni geldi (lastUpdateId={snapshot_id}); köprü paketi bekleniyor..."));
                            }
                            SyncState::NeedsResync(reason) => {
                                return SessionControl::Resync(SessionOutcome {
                                    stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                                    retry_after_secs: None,
                                    reason: format!("Snapshot senkronizasyonu başarısız: {reason}"),
                                });
                            }
                            SyncState::Buffering => {}
                        }
                    }
                    Ok(Err(err)) => {
                        return SessionControl::Resync(SessionOutcome {
                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                            retry_after_secs: err.retry_after_secs,
                            reason: format!("REST snapshot alınamadı: {}", err.message),
                        });
                    }
                    Err(e) => {
                        return SessionControl::Resync(SessionOutcome {
                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                            retry_after_secs: None,
                            reason: format!("Snapshot görevi tamamlanamadı: {e}"),
                        });
                    }
                }
            }
            _ = print_ticker.tick() => {
                ctx.storage.try_tick();
                if ctx.storage.is_writer_dead() {
                    return SessionControl::WriterDead;
                }
                if matches!(syncer.state(), SyncState::Synced { .. }) {
                    print_metrics_summary(syncer, ofi, latency);
                }
            }
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(msg)) => {
                        match msg {
                            Message::Text(text) => {
                                // Canlılık yalnızca depth verisiyle ölçülür: Ping/Pong/Binary sürerken
                                // akış durursa bayat defter canlıymış gibi basılmamalı.
                                read_watchdog
                                    .as_mut()
                                    .reset(tokio::time::Instant::now() + ctx.read_timeout);
                                last_depth_at = Some(Instant::now());
                                let local_recv_ts_us = now_unix_micros();
                                let start = Instant::now();
                                let raw: RawDepthUpdate = match serde_json::from_str(text.as_str()) {
                                    Ok(packet) => packet,
                                    Err(e) => {
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionControl::Resync(SessionOutcome {
                                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                                            retry_after_secs: None,
                                            reason: format!("Bozuk WebSocket JSON paketi: {e}"),
                                        });
                                    }
                                };

                                *ctx.processed_msgs = ctx.processed_msgs.saturating_add(1);
                                let exchange_event_ts_ms =
                                    i64::try_from(raw.event_time).unwrap_or(i64::MAX);
                                let final_update_id = raw.final_update_id;

                                let was_synced = matches!(syncer.state(), SyncState::Synced { .. });
                                match syncer.on_delta(raw) {
                                    SyncState::Synced { last_u } => {
                                        let active_u = *last_u;
                                        let ofi_raw = if !was_synced {
                                            synced_since = Some(Instant::now());
                                            ofi.reset();
                                            let seed = ofi.update(syncer.book());
                                            log_out(format_args!("[SYNCED] Köprü paketi yakalandı! (aktif u={active_u})"));
                                            seed.unwrap_or(0)
                                        } else {
                                            ofi.update(syncer.book()).unwrap_or(0)
                                        };

                                        let imb_5 = depth_imbalance(syncer.book(), IMBALANCE_DEPTH);
                                        let elapsed_us =
                                            u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
                                        if was_synced {
                                            latency.record(elapsed_us);
                                        }

                                        if let Some(record) = BookRecord::from_book(
                                            syncer.book(),
                                            RecordMeta {
                                                exchange_event_ts_ms,
                                                local_recv_ts_us,
                                                final_update_id,
                                                resync_epoch: ctx.resync_epoch,
                                                imbalance_5: imb_5,
                                                ofi: clamp_i128_to_i64(ofi_raw),
                                                internal_latency_us: elapsed_us,
                                            },
                                        ) {
                                            ctx.storage.try_record(record);
                                        }
                                    }
                                    SyncState::NeedsResync(reason) => {
                                        let msg = format!("Durum makinesi Resync tetikledi: {reason}");
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionControl::Resync(SessionOutcome {
                                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                                            retry_after_secs: None,
                                            reason: msg,
                                        });
                                    }
                                    _ => {}
                                }

                                if !snapshot_started && syncer.buffer_len() >= 2 {
                                    snapshot_started = true;
                                    log_out(format_args!(
                                        "[BUFFERING] {} delta tamponda; REST snapshot çekiliyor...",
                                        syncer.buffer_len()
                                    ));
                                    let http_client = client.clone();
                                    let url = ctx.snapshot_url.to_string();
                                    snapshot_task =
                                        Some(tokio::spawn(async move { fetch_snapshot(http_client, url).await }));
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
                                        return SessionControl::Resync(SessionOutcome {
                                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                                            retry_after_secs: None,
                                            reason: format!("Pong gönderilemedi: {e}"),
                                        });
                                    }
                                    Err(_) => {
                                        if let Some(h) = snapshot_task.take() { h.abort(); }
                                        return SessionControl::Resync(SessionOutcome {
                                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                                            retry_after_secs: None,
                                            reason: format!(
                                                "Pong gönderimi {WS_PONG_TIMEOUT_SECS} saniye zaman aşımına uğradı"
                                            ),
                                        });
                                    }
                                }
                            }
                            Message::Close(frame) => {
                                if let Some(h) = snapshot_task.take() { h.abort(); }
                                return SessionControl::Resync(SessionOutcome {
                                    stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                                    retry_after_secs: None,
                                    reason: format!("Borsa bağlantıyı kapattı: {frame:?}"),
                                });
                            }
                            _ => {}
                        }
                    }
                    Some(Err(e)) => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionControl::Resync(SessionOutcome {
                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                            retry_after_secs: None,
                            reason: format!("WebSocket okuma hatası: {e}"),
                        });
                    }
                    None => {
                        if let Some(h) = snapshot_task.take() { h.abort(); }
                        return SessionControl::Resync(SessionOutcome {
                            stable_sync: is_stable_sync(synced_since, last_depth_at, ctx.min_stable_sync),
                            retry_after_secs: None,
                            reason: "WebSocket akışı sonlandı".to_string(),
                        });
                    }
                }
            }
        }
    }
}

enum WaitEnd {
    Elapsed,
    Shutdown,
    WriterDead,
}

/// Yeniden bağlanmadan önce bekler. Yazıcı tick'i beklerken de sürer; yoksa uzun bir 418 yasağında
/// açık dosya mühürlenmez ve ölen yazıcı fark edilmezdi.
async fn wait_before_retry(
    wait: Duration,
    latency: &LatencyTracker,
    ctx: &mut RuntimeContext<'_>,
) -> WaitEnd {
    let mut storage_ticker = tokio::time::interval(Duration::from_secs(1));
    storage_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let retry_sleep = tokio::time::sleep(wait);
    tokio::pin!(retry_sleep);

    loop {
        tokio::select! {
            () = wait_for_shutdown(ctx.shutdown_rx) => return WaitEnd::Shutdown,
            () = &mut retry_sleep => return WaitEnd::Elapsed,
            _ = storage_ticker.tick() => {
                ctx.storage.try_tick();
                if ctx.storage.is_writer_dead() {
                    return WaitEnd::WriterDead;
                }
            }
            _ = ctx.health_ticker.tick() => {
                log_out(format_args!("{}", health_line(
                    ctx.started_at,
                    ctx.session_no,
                    ctx.resync_epoch,
                    *ctx.processed_msgs,
                    ctx.storage.telemetry(),
                    latency,
                )));
            }
        }
    }
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let tls_init = rustls::crypto::ring::default_provider().install_default();
    if tls_init.is_err() {
        log_err(format_args!("TLS şifreleme motoru başlatılamadı."));
        std::process::exit(1);
    }

    let http_client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            log_err(format_args!("HTTP istemcisi oluşturulamadı: {e}"));
            std::process::exit(1);
        }
    };

    let data_dir = std::env::var("L2_DATA_DIR").unwrap_or_else(|_| "data".to_string());
    let storage = match StorageHandle::spawn(StorageConfig::with_data_dir(&data_dir)) {
        Ok(h) => h,
        Err(e) => {
            log_err(format_args!("Parquet kayıt motoru başlatılamadı: {e}"));
            std::process::exit(1);
        }
    };

    if storage.orphaned_tmp_files() > 0 {
        log_err(format_args!(
            "[WARN] Önceki çalışmadan {} yarım .tmp dosyası kalmış (ani sonlanma); boş olanlar silindi, diğerleri .corrupt olarak ayrıldı.",
            storage.orphaned_tmp_files()
        ));
    }

    let started_at = Instant::now();
    let mut shutdown_rx = spawn_shutdown_listener();
    let mut health_ticker = tokio::time::interval(Duration::from_secs(HEALTH_LOG_INTERVAL_SECS));
    health_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // İlk anlık (t=0s) tetiklemeyi tüket; ilk sağlık raporu 60. saniyede basılsın.
    health_ticker.tick().await;

    let mut syncer = OrderBookSyncer::with_default_buffer();
    let mut ofi = OfiTracker::new();
    let mut latency = LatencyTracker::with_default_window();
    let mut backoff_secs: u64 = 1;
    let epoch_base = resync_epoch_base(now_unix_micros());
    let mut session_no: u64 = 0;
    let mut processed_msgs: u64 = 0;

    log_out(format_args!(
        "Canlı L2 Emir Defteri & Parquet Kayıt Motoru başlatılıyor (Kayıt dizini: {data_dir} | Durdurmak için Ctrl+C / SIGTERM)...\n"
    ));

    let writer_dead = loop {
        if *shutdown_rx.borrow() {
            break false;
        }
        session_no = session_no.saturating_add(1);

        let mut ctx = RuntimeContext {
            ws_url: WS_URL,
            snapshot_url: SNAPSHOT_URL,
            read_timeout: Duration::from_secs(WS_READ_TIMEOUT_SECS),
            min_stable_sync: Duration::from_secs(MIN_STABLE_SYNC_SECS),
            started_at,
            session_no,
            resync_epoch: epoch_base.saturating_add(session_no),
            processed_msgs: &mut processed_msgs,
            storage: &storage,
            health_ticker: &mut health_ticker,
            shutdown_rx: &mut shutdown_rx,
        };

        let outcome =
            match run_session(&http_client, &mut syncer, &mut ofi, &mut latency, &mut ctx).await {
                SessionControl::Resync(outcome) => outcome,
                SessionControl::Shutdown => break false,
                SessionControl::WriterDead => break true,
            };

        let (wait_secs, next_backoff_secs) = plan_backoff(backoff_secs, &outcome);
        log_err(format_args!(
            "[RESYNC] {} | {} saniye beklenip yeniden başlanacak...\n",
            outcome.reason, wait_secs
        ));

        match wait_before_retry(Duration::from_secs(wait_secs), &latency, &mut ctx).await {
            WaitEnd::Elapsed => {}
            WaitEnd::Shutdown => break false,
            WaitEnd::WriterDead => break true,
        }

        backoff_secs = next_backoff_secs;
    };

    if writer_dead {
        log_err(format_args!(
            "[FATAL] Parquet yazıcısı durdu; kayıt yapmadan çalışmamak için süreç kapatılıyor."
        ));
    }

    let final_telemetry = std::sync::Arc::clone(storage.telemetry());
    log_out(format_args!(
        "[SHUTDOWN] Kanal kapatılıyor, kalan kayıtlar Parquet dosyasına mühürleniyor..."
    ));
    if let Err(e) = storage.shutdown() {
        log_err(format_args!(
            "[ERROR] Parquet yazıcısı hatayla sonlandı: {e}"
        ));
        std::process::exit(1);
    }

    log_out(format_args!(
        "{}",
        health_line(
            started_at,
            session_no,
            epoch_base.saturating_add(session_no),
            processed_msgs,
            &final_telemetry,
            &latency,
        )
    ));
    log_out(format_args!(
        "[SHUTDOWN] Tüm veriler mühürlendi. Temiz çıkış (kod=0)."
    ));
}

#[cfg(test)]
mod session_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(stable_sync: bool, retry_after_secs: Option<u64>) -> SessionOutcome {
        SessionOutcome {
            stable_sync,
            retry_after_secs,
            reason: String::new(),
        }
    }

    #[test]
    fn rate_limit_wait_respects_and_clamps_retry_after() {
        assert_eq!(rate_limit_wait_secs(500, Some("30")), None);
        assert_eq!(rate_limit_wait_secs(429, Some("45")), Some(45));
        assert_eq!(rate_limit_wait_secs(429, None), Some(DEFAULT_429_WAIT_SECS));
        assert_eq!(
            rate_limit_wait_secs(418, Some("0")),
            Some(DEFAULT_418_WAIT_SECS)
        );
        assert_eq!(
            rate_limit_wait_secs(429, Some("9999")),
            Some(MAX_429_WAIT_SECS)
        );
        // 418'de yasak süresine uyulur; tavan Binance'ın belgelediği en uzun yasak olan 3 gündür.
        assert_eq!(rate_limit_wait_secs(418, Some("9999")), Some(9_999));
        assert_eq!(rate_limit_wait_secs(418, Some("259200")), Some(259_200));
        assert_eq!(
            rate_limit_wait_secs(418, Some("999999999")),
            Some(MAX_418_WAIT_SECS)
        );
        // HTTP-Date veya negatif değer sayı değildir; güvenli varsayılana düşer.
        for header in ["Wed, 30 Dec 2026 07:28:00 GMT", "-5", ""] {
            assert_eq!(
                rate_limit_wait_secs(429, Some(header)),
                Some(DEFAULT_429_WAIT_SECS)
            );
        }
    }

    #[test]
    fn backoff_doubles_caps_and_resets_only_after_stable_sync() {
        let mut backoff = 1;
        let mut waits = Vec::new();
        for _ in 0..7 {
            let (wait, next) = plan_backoff(backoff, &outcome(false, None));
            waits.push(wait);
            backoff = next;
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);

        assert_eq!(plan_backoff(30, &outcome(true, None)), (1, 2));
        // Retry-After uzunsa o, kısaysa backoff geçerlidir; backoff yine katlanır.
        assert_eq!(plan_backoff(4, &outcome(false, Some(120))), (120, 8));
        assert_eq!(plan_backoff(16, &outcome(false, Some(5))), (16, 30));
    }

    #[test]
    fn stability_ignores_silence_after_last_depth_packet() {
        let since = Instant::now();
        let at = |secs| Some(since + Duration::from_secs(secs));
        let min = Duration::from_secs(MIN_STABLE_SYNC_SECS);
        assert!(!is_stable_sync(None, at(100), min));
        assert!(!is_stable_sync(Some(since), None, min));
        // 31 sn veri + 15 sn sessizlik: son paket 31. saniyede olduğu için kararlı değildir.
        assert!(!is_stable_sync(Some(since), at(31), min));
        assert!(!is_stable_sync(
            Some(since),
            at(MIN_STABLE_SYNC_SECS - 1),
            min
        ));
        assert!(is_stable_sync(Some(since), at(MIN_STABLE_SYNC_SECS), min));
        // Son paket senkronizasyondan önce geldiyse süre sıfırdır.
        assert!(!is_stable_sync(at(100), Some(since), min));
    }

    #[test]
    fn epoch_base_is_unix_milliseconds() {
        assert_eq!(resync_epoch_base(1_798_070_400_123_456), 1_798_070_400_123);
        assert_eq!(resync_epoch_base(-1_000), 0);
    }

    #[test]
    fn wide_ofi_saturates_instead_of_wrapping() {
        assert_eq!(clamp_i128_to_i64(-42), -42);
        assert_eq!(clamp_i128_to_i64(i128::from(i64::MAX) + 1), i64::MAX);
        assert_eq!(clamp_i128_to_i64(i128::from(i64::MIN) - 1), i64::MIN);
    }

    #[test]
    fn local_timestamp_is_unix_microseconds() -> Result<(), std::time::SystemTimeError> {
        let before = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
        let now = u128::try_from(now_unix_micros()).unwrap_or(0);
        let after = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
        assert!(
            (before..=after).contains(&now),
            "{before} <= {now} <= {after}"
        );
        Ok(())
    }

    #[test]
    fn health_line_raises_alert_only_when_records_are_dropped() -> Result<(), storage::StorageError>
    {
        let data_dir =
            std::env::temp_dir().join(format!("l2_stream_health_{}", std::process::id()));
        let storage = StorageHandle::spawn(StorageConfig::with_data_dir(&data_dir))?;
        let telemetry = std::sync::Arc::clone(storage.telemetry());
        storage.shutdown()?;
        std::fs::remove_dir(&data_dir)?;
        let mut latency = LatencyTracker::with_default_window();
        latency.record(7);

        let healthy = health_line(Instant::now(), 2, 1_002, 30, &telemetry, &latency);
        assert_eq!(
            healthy,
            "[HEALTH] uptime_s=0 sessions=2 resync_epoch=1002 processed_msgs=30 written_rows=0 sealed_rows=0 dropped_records=0 p50/p95/p99_us=7/7/7 active_file=NONE"
        );
        telemetry.count_dropped();
        let alert = health_line(Instant::now(), 2, 1_002, 30, &telemetry, &latency);
        assert!(
            alert.starts_with("[HEALTH][ALERT:DROPPED_RECORDS] uptime_s="),
            "{alert}"
        );
        assert!(alert.contains(" dropped_records=1 "), "{alert}");
        Ok(())
    }

    #[test]
    fn fixed_point_formatting_keeps_sign_padding_and_extremes() {
        assert_eq!(format_fixed(4_506_270, 2), "45062.70");
        assert_eq!(format_fixed(10, 2), "0.10");
        assert_eq!(format_fixed(0, 2), "0.00");
        assert_eq!(format_fixed(-5, 2), "-0.05");
        assert_eq!(format_fixed(i64::MIN, 2), "-92233720368547758.08");

        assert_eq!(format_signed_fixed(1_005, 3), "+1.005");
        assert_eq!(format_signed_fixed(0, 3), " 0.000");
        assert_eq!(format_signed_fixed(-42, 3), "-0.042");
        assert_eq!(
            format_signed_fixed(i128::MIN, 3),
            "-170141183460469231731687303715884105.728"
        );
    }
}
