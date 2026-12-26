//! `run_session`'ı 127.0.0.1 üzerindeki sahte borsaya karşı çalıştıran testler. Dış ağa çıkmaz.

use std::error::Error;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_tungstenite::{accept_async, WebSocketStream};

use super::*;

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;
type Ws = WebSocketStream<TcpStream>;

// Watchdog'u sınamayan testlerde yavaş makinede yanlış tetiklenmeyecek kadar uzun.
const RELAXED_READ_TIMEOUT: Duration = Duration::from_secs(8);
const SHORT_READ_TIMEOUT: Duration = Duration::from_millis(400);
const HARD_LIMIT: Duration = Duration::from_secs(10);
const SNAPSHOT_ID: u64 = 105;

static ENGINE_SEQ: AtomicU64 = AtomicU64::new(1);

struct Engine {
    client: reqwest::Client,
    syncer: OrderBookSyncer,
    ofi: OfiTracker,
    latency: LatencyTracker,
    processed_msgs: u64,
    storage: Option<StorageHandle>,
    health_ticker: Interval,
    shutdown_rx: watch::Receiver<bool>,
    // Düşürülürse wait_for_shutdown kapanış sinyali almış gibi döner.
    _shutdown_tx: watch::Sender<bool>,
    read_timeout: Duration,
    min_stable_sync: Duration,
    data_dir: PathBuf,
}

impl Engine {
    fn new() -> Result<Self, Box<dyn Error + Send + Sync>> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let data_dir = std::env::temp_dir().join(format!(
            "l2_stream_session_{}_{}",
            std::process::id(),
            ENGINE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let storage = StorageHandle::spawn(StorageConfig::with_data_dir(&data_dir))?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        Ok(Self {
            client: reqwest::Client::builder().no_proxy().build()?,
            syncer: OrderBookSyncer::with_default_buffer(),
            ofi: OfiTracker::new(),
            latency: LatencyTracker::with_default_window(),
            processed_msgs: 0,
            storage: Some(storage),
            health_ticker: tokio::time::interval(Duration::from_secs(3_600)),
            shutdown_rx,
            _shutdown_tx: shutdown_tx,
            read_timeout: RELAXED_READ_TIMEOUT,
            min_stable_sync: Duration::from_secs(MIN_STABLE_SYNC_SECS),
            data_dir,
        })
    }

    async fn run(
        &mut self,
        ws_url: &str,
        snapshot_url: &str,
    ) -> Result<SessionOutcome, Box<dyn Error + Send + Sync>> {
        let storage = self.storage.as_ref().ok_or("storage kapalı")?;
        let mut ctx = RuntimeContext {
            ws_url,
            snapshot_url,
            read_timeout: self.read_timeout,
            min_stable_sync: self.min_stable_sync,
            started_at: Instant::now(),
            resync_epoch: 1,
            processed_msgs: &mut self.processed_msgs,
            storage,
            health_ticker: &mut self.health_ticker,
            shutdown_rx: &mut self.shutdown_rx,
        };
        let session = run_session(
            &self.client,
            &mut self.syncer,
            &mut self.ofi,
            &mut self.latency,
            &mut ctx,
        );
        match timeout(HARD_LIMIT, session).await {
            Ok(SessionControl::Resync(outcome)) => Ok(outcome),
            Ok(SessionControl::Shutdown) => Err("beklenmeyen Shutdown".into()),
            Err(_) => Err("oturum sonlanmadı (watchdog çalışmıyor olabilir)".into()),
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(storage) = self.storage.take() {
            let _ = storage.shutdown();
        }
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

async fn bind(scheme: &str) -> Result<(TcpListener, String), std::io::Error> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("{scheme}://{}/", listener.local_addr()?);
    Ok((listener, url))
}

fn http_response(status: &str, extra_headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\n{extra_headers}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Her bağlantıya aynı HTTP yanıtını verir; yanıt yazıldıkça `served` bildirilir.
fn spawn_http(listener: TcpListener, response: String) -> Arc<Notify> {
    let served = Arc::new(Notify::new());
    let notify = Arc::clone(&served);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut chunk = [0_u8; 1_024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                match stream.read(&mut chunk).await {
                    Ok(n) if n > 0 => request.extend_from_slice(&chunk[..n]),
                    _ => break,
                }
            }
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
            notify.notify_one();
        }
    });
    served
}

/// `n`. delta: pu = 100 + 10n, U = pu + 1, u = pu + 10. İlk paket SNAPSHOT_ID'yi köprüler.
fn delta(n: u64, bid: &str, ask: &str, qty: &str) -> Message {
    let pu = 100 + 10 * n;
    Message::text(format!(
        r#"{{"e":"depthUpdate","E":1,"T":1,"s":"BTCUSDT","U":{},"u":{},"pu":{pu},"b":[["{bid}","{qty}"]],"a":[["{ask}","{qty}"]]}}"#,
        pu + 1,
        pu + 10,
    ))
}

fn snapshot(last_update_id: u64, bid: &str, ask: &str) -> String {
    let body = format!(
        r#"{{"lastUpdateId":{last_update_id},"bids":[["{bid}","1.000"]],"asks":[["{ask}","1.000"]]}}"#
    );
    http_response("200 OK", "", &body)
}

/// Bağlantıyı kabul eder, iki delta yollar, snapshot verildikten sonra motorun onu işlemesini bekler.
async fn accept_and_prime(
    listener: &TcpListener,
    served: &Notify,
    bid: &str,
    ask: &str,
) -> Result<Ws, Box<dyn Error + Send + Sync>> {
    let (stream, _) = listener.accept().await?;
    let mut ws = accept_async(stream).await?;
    ws.send(delta(0, bid, ask, "1.000")).await?;
    ws.send(delta(1, bid, ask, "1.000")).await?;
    served.notified().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    Ok(ws)
}

#[tokio::test]
async fn watchdog_fires_when_only_control_frames_arrive() -> TestResult {
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));

    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        // Depth durdu; yalnızca kontrol ve ikili çerçeveler, zaman aşımından sık geliyor.
        loop {
            ws.send(Message::Ping(vec![1].into())).await?;
            ws.send(Message::Binary(vec![0].into())).await?;
            ws.send(Message::Pong(vec![2].into())).await?;
            tokio::time::sleep(SHORT_READ_TIMEOUT / 8).await;
        }
        #[allow(unreachable_code)]
        TestResult::Ok(())
    });

    let mut engine = Engine::new()?;
    engine.read_timeout = SHORT_READ_TIMEOUT;
    // Sessizlik (400 ms) tek başına bu eşiği aşar; yine de kararlı süreye sayılmamalı.
    engine.min_stable_sync = SHORT_READ_TIMEOUT / 2;
    let outcome = engine.run(&ws_url, &rest_url).await?;
    assert!(outcome.reason.contains("depth paketi gelmedi"), "{}", outcome.reason);
    assert!(!outcome.stable_sync);
    assert_eq!(engine.processed_msgs, 2);
    Ok(())
}

#[tokio::test]
async fn resync_starts_with_clean_ofi_and_latency_skips_unsynced_packets() -> TestResult {
    let mut engine = Engine::new()?;

    // 1. oturum: snapshot tampondaki ilk delta ile köprülenir, ardından 5 canlı paket gelir.
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        for n in 2..7 {
            ws.send(delta(n, "45000.00", "45000.10", "2.000")).await?;
        }
        ws.send(Message::Close(None)).await?;
        // Motor Close'u okumadan bağlantı düşmesin.
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });
    let outcome = engine.run(&ws_url, &rest_url).await?;
    assert!(outcome.reason.contains("Borsa bağlantıyı kapattı"), "{}", outcome.reason);
    assert_eq!(outcome.retry_after_secs, None);
    assert_eq!(engine.processed_msgs, 7);
    let first_session_samples = engine.latency.total_recorded();
    assert!((1..=5).contains(&first_session_samples), "{first_session_samples}");
    assert!(engine.ofi.last_ofi().is_some());

    // 2. oturum: fiyat 1.000 $ yukarıda ve snapshot (125) tampondaki son u'dan (120) yeni; köprü üçüncü delta.
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(125, "46000.00", "46000.10"));
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "46000.00", "46000.10").await?;
        ws.send(delta(2, "46000.00", "46000.10", "9.000")).await?;
        ws.send(Message::Close(None)).await?;
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });
    engine.run(&ws_url, &rest_url).await?;
    assert_eq!(*engine.syncer.state(), SyncState::Synced { last_u: 130 });
    // Kopma öncesi 45.000 seviyesiyle kıyaslanmış sahte bir OFI üretilmemeli.
    assert_eq!(engine.ofi.last_ofi(), None);
    assert_eq!(engine.ofi.take_window_sum(), 0);
    // Köprü paketi gecikme penceresine girmemeli.
    assert_eq!(engine.latency.total_recorded(), first_session_samples);
    Ok(())
}

#[tokio::test]
async fn sustained_depth_flow_marks_session_stable() -> TestResult {
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        for n in 2..17 {
            ws.send(delta(n, "45000.00", "45000.10", "1.000")).await?;
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        ws.send(Message::Close(None)).await?;
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });

    let mut engine = Engine::new()?;
    engine.min_stable_sync = Duration::from_millis(100);
    let outcome = engine.run(&ws_url, &rest_url).await?;
    assert!(outcome.stable_sync, "{}", outcome.reason);
    Ok(())
}

#[tokio::test]
async fn rest_ban_propagates_full_retry_after() -> TestResult {
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(
        rest_listener,
        http_response("418 I'm a teapot", "Retry-After: 259200\r\n", "{}"),
    );
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });

    let outcome = Engine::new()?.run(&ws_url, &rest_url).await?;
    assert!(outcome.reason.contains("418"), "{}", outcome.reason);
    assert_eq!(outcome.retry_after_secs, Some(259_200));
    Ok(())
}

#[tokio::test]
async fn websocket_handshake_rejection_honors_retry_after() -> TestResult {
    for (status, header, expected) in [
        ("429 Too Many Requests", "Retry-After: 120\r\n", Some(120)),
        ("418 I'm a teapot", "", Some(DEFAULT_418_WAIT_SECS)),
        ("503 Service Unavailable", "Retry-After: 120\r\n", None),
    ] {
        let (ws_listener, ws_url) = bind("ws").await?;
        spawn_http(ws_listener, http_response(status, header, ""));
        let outcome = Engine::new()?.run(&ws_url, "http://127.0.0.1:9/").await?;
        assert!(outcome.reason.contains("WebSocket bağlantı hatası"), "{}", outcome.reason);
        assert_eq!(outcome.retry_after_secs, expected, "{status}");
    }
    Ok(())
}

#[tokio::test]
async fn broken_stream_data_ends_session() -> TestResult {
    let gap = delta(9, "45000.00", "45000.10", "1.000");
    for (bad_frame, expected_reason) in [
        (Message::text(r#"{"code":-1,"msg":"x"}"#), "Bozuk WebSocket JSON paketi"),
        (gap, "Sequence Gap"),
    ] {
        let (ws_listener, ws_url) = bind("ws").await?;
        let (rest_listener, rest_url) = bind("http").await?;
        let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));
        tokio::spawn(async move {
            let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
            ws.send(bad_frame).await?;
            while let Some(Ok(_)) = ws.next().await {}
            TestResult::Ok(())
        });

        let mut engine = Engine::new()?;
        let outcome = engine.run(&ws_url, &rest_url).await?;
        assert!(outcome.reason.contains(expected_reason), "{}", outcome.reason);
        assert!(!outcome.stable_sync);
    }
    Ok(())
}
