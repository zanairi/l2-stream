//! Tests that run `run_session` against a fake exchange on 127.0.0.1. No external network access.

use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_tungstenite::{WebSocketStream, accept_async};

use super::*;

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;
type Ws = WebSocketStream<TcpStream>;

// For tests that do not check the watchdog: long enough not to fire by accident on a slow machine.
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
    // If this were dropped, wait_for_shutdown would return as if a shutdown had been requested.
    shutdown_tx: watch::Sender<bool>,
    read_timeout: Duration,
    min_stable_sync: Duration,
    data_dir: PathBuf,
}

impl Engine {
    fn new() -> Result<Self, Box<dyn Error + Send + Sync>> {
        Self::with_part_max_age(storage::DEFAULT_PART_MAX_AGE)
    }

    fn with_part_max_age(part_max_age: Duration) -> Result<Self, Box<dyn Error + Send + Sync>> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let data_dir = std::env::temp_dir().join(format!(
            "l2_stream_session_{}_{}",
            std::process::id(),
            ENGINE_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let mut storage_config = StorageConfig::with_data_dir(&data_dir);
        storage_config.part_max_age = part_max_age;
        let storage = StorageHandle::spawn(storage_config)?;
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
            shutdown_tx,
            read_timeout: RELAXED_READ_TIMEOUT,
            min_stable_sync: Duration::from_secs(MIN_STABLE_SYNC_SECS),
            data_dir,
        })
    }

    async fn run_control(
        &mut self,
        ws_url: &str,
        snapshot_url: &str,
    ) -> Result<SessionControl, Box<dyn Error + Send + Sync>> {
        let storage = self.storage.as_ref().ok_or("storage is closed")?;
        let mut ctx = RuntimeContext {
            ws_url,
            snapshot_url,
            read_timeout: self.read_timeout,
            min_stable_sync: self.min_stable_sync,
            started_at: Instant::now(),
            session_no: 1,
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
        timeout(HARD_LIMIT, session)
            .await
            .map_err(|_| "the session did not end (the watchdog may not be working)".into())
    }

    async fn run(
        &mut self,
        ws_url: &str,
        snapshot_url: &str,
    ) -> Result<SessionOutcome, Box<dyn Error + Send + Sync>> {
        match self.run_control(ws_url, snapshot_url).await? {
            SessionControl::Resync(outcome) => Ok(outcome),
            SessionControl::Shutdown => Err("unexpected Shutdown".into()),
            SessionControl::WriterDead => Err("unexpected WriterDead".into()),
        }
    }

    async fn wait(&mut self, wait: Duration) -> Result<WaitEnd, Box<dyn Error + Send + Sync>> {
        let mut ctx = RuntimeContext {
            ws_url: "",
            snapshot_url: "",
            read_timeout: self.read_timeout,
            min_stable_sync: self.min_stable_sync,
            started_at: Instant::now(),
            session_no: 1,
            resync_epoch: 1,
            processed_msgs: &mut self.processed_msgs,
            storage: self.storage.as_ref().ok_or("storage is closed")?,
            health_ticker: &mut self.health_ticker,
            shutdown_rx: &mut self.shutdown_rx,
        };
        timeout(HARD_LIMIT, wait_before_retry(wait, &self.latency, &mut ctx))
            .await
            .map_err(|_| "the wait did not end".into())
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(storage) = self.storage.take() {
            let _ = storage.shutdown();
        }
        let _ = std::fs::remove_dir_all(&self.data_dir);
        let _ = std::fs::remove_file(&self.data_dir);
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

/// Gives every connection the same HTTP response and notifies `served` after each one.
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

/// Delta number `n`: pu = 100 + 10n, U = pu + 1, u = pu + 10. The first one bridges SNAPSHOT_ID.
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

/// Accepts the connection, sends two deltas, then gives the engine time to process the snapshot.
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
        // Depth has stopped; only control and binary frames arrive, more often than the timeout.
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
    // The silence (400 ms) alone exceeds this threshold, yet must not count as stable time.
    engine.min_stable_sync = SHORT_READ_TIMEOUT / 2;
    let outcome = engine.run(&ws_url, &rest_url).await?;
    assert!(
        outcome.reason.contains("no depth packet"),
        "{}",
        outcome.reason
    );
    assert!(!outcome.stable_sync);
    assert_eq!(engine.processed_msgs, 2);
    Ok(())
}

#[tokio::test]
async fn resync_starts_with_clean_ofi_and_latency_skips_unsynced_packets() -> TestResult {
    let mut engine = Engine::new()?;

    // Session 1: the first buffered delta bridges the snapshot, then 5 live packets arrive.
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        for n in 2..7 {
            ws.send(delta(n, "45000.00", "45000.10", "2.000")).await?;
        }
        ws.send(Message::Close(None)).await?;
        // Keep the connection open until the engine has read the Close frame.
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });
    let outcome = engine.run(&ws_url, &rest_url).await?;
    assert!(
        outcome.reason.contains("Exchange closed the connection"),
        "{}",
        outcome.reason
    );
    assert_eq!(outcome.retry_after_secs, None);
    assert_eq!(engine.processed_msgs, 7);
    let first_session_samples = engine.latency.total_recorded();
    assert!(
        (1..=5).contains(&first_session_samples),
        "{first_session_samples}"
    );
    assert!(engine.ofi.last_ofi().is_some());

    // Session 2: the price is $1,000 higher and the snapshot (125) is newer than the last
    // buffered u (120); the third delta is the bridge.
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
    // There must be no false OFI from comparing with the 45,000 level before the disconnect.
    assert_eq!(engine.ofi.last_ofi(), None);
    assert_eq!(engine.ofi.take_window_sum(), 0);
    // The bridging packet must not enter the latency window.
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
    for (status, expected_wait, expected_reason) in [
        (
            "418 I'm a teapot",
            259_200,
            "HTTP 418 temporary IP ban (wait=259200s)",
        ),
        (
            "429 Too Many Requests",
            MAX_429_WAIT_SECS,
            "HTTP 429 rate limit exceeded (wait=300s)",
        ),
    ] {
        let (ws_listener, ws_url) = bind("ws").await?;
        let (rest_listener, rest_url) = bind("http").await?;
        let served = spawn_http(
            rest_listener,
            http_response(status, "Retry-After: 259200\r\n", "{}"),
        );
        tokio::spawn(async move {
            let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
            while let Some(Ok(_)) = ws.next().await {}
            TestResult::Ok(())
        });

        let outcome = Engine::new()?.run(&ws_url, &rest_url).await?;
        assert!(
            outcome.reason.contains(expected_reason),
            "{}",
            outcome.reason
        );
        assert_eq!(outcome.retry_after_secs, Some(expected_wait));
    }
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
        assert!(
            outcome.reason.contains("WebSocket connection failed"),
            "{}",
            outcome.reason
        );
        assert_eq!(outcome.retry_after_secs, expected, "{status}");
    }
    Ok(())
}

#[tokio::test]
async fn broken_stream_data_ends_session() -> TestResult {
    let gap = delta(9, "45000.00", "45000.10", "1.000");
    for (bad_frame, expected_reason) in [
        (
            Message::text(r#"{"code":-1,"msg":"x"}"#),
            "Malformed WebSocket JSON packet",
        ),
        (gap, "sequence gap"),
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
        assert!(
            outcome.reason.contains(expected_reason),
            "{}",
            outcome.reason
        );
        assert!(!outcome.stable_sync);
    }
    Ok(())
}

/// Serves the snapshot, sends `packets` live packets, then keeps the connection open.
async fn spawn_live_exchange(packets: u64) -> Result<(String, String), std::io::Error> {
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        for n in 2..2 + packets {
            ws.send(delta(n, "45000.00", "45000.10", "1.000")).await?;
        }
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });
    Ok((ws_url, rest_url))
}

fn shutdown_after(engine: &Engine, delay: Duration) {
    let tx = engine.shutdown_tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let _ = tx.send(true);
    });
}

#[tokio::test]
async fn shutdown_signal_ends_synced_session_and_seals_every_row() -> TestResult {
    let (ws_url, rest_url) = spawn_live_exchange(4).await?;
    let mut engine = Engine::new()?;
    shutdown_after(&engine, Duration::from_millis(800));
    let control = engine.run_control(&ws_url, &rest_url).await?;
    assert!(matches!(control, SessionControl::Shutdown));
    assert!(matches!(engine.syncer.state(), SyncState::Synced { .. }));

    let storage = engine.storage.take().ok_or("storage is closed")?;
    let telemetry = Arc::clone(storage.telemetry());
    storage.shutdown()?;
    assert!(telemetry.sealed_rows() > 0);
    assert_eq!(telemetry.sealed_rows(), engine.latency.total_recorded());
    Ok(())
}

/// Reads the only Parquet file in the folder after shutdown.
fn read_sealed_file(engine: &mut Engine) -> Result<RecordBatch, Box<dyn Error + Send + Sync>> {
    let storage = engine.storage.take().ok_or("storage is closed")?;
    storage.shutdown()?;
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&engine.data_dir)? {
        files.push(entry?.path());
    }
    files.retain(|path| path.extension().is_some_and(|ext| ext == "parquet"));
    assert_eq!(files.len(), 1, "{files:?}");
    let file = std::fs::File::open(&files[0])?;
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    Ok(reader.next().ok_or("the file is empty")??)
}

#[tokio::test]
async fn recorded_rows_match_the_packets_sent_by_the_exchange() -> TestResult {
    let (ws_listener, ws_url) = bind("ws").await?;
    let (rest_listener, rest_url) = bind("http").await?;
    let served = spawn_http(rest_listener, snapshot(SNAPSHOT_ID, "45000.00", "45000.10"));
    tokio::spawn(async move {
        let mut ws = accept_and_prime(&ws_listener, &served, "45000.00", "45000.10").await?;
        // Bid 1 -> 3; ask 1 -> 2.5; new best bid 45000.05 x 4
        for packet in [
            r#"{"e":"depthUpdate","E":7001,"s":"BTCUSDT","U":121,"u":130,"pu":120,"b":[["45000.00","3.000"]],"a":[]}"#,
            r#"{"e":"depthUpdate","E":7002,"s":"BTCUSDT","U":131,"u":140,"pu":130,"b":[],"a":[["45000.10","2.500"]]}"#,
            r#"{"e":"depthUpdate","E":7003,"s":"BTCUSDT","U":141,"u":150,"pu":140,"b":[["45000.05","4.000"]],"a":[]}"#,
        ] {
            ws.send(Message::text(packet)).await?;
        }
        ws.send(Message::Close(None)).await?;
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });

    let mut engine = Engine::new()?;
    let before = now_unix_micros();
    engine.run(&ws_url, &rest_url).await?;
    let after = now_unix_micros();
    let rows = read_sealed_file(&mut engine)?;

    let signed = |name: &str| rows[name].as_primitive::<Int64Type>().values().to_vec();
    let unsigned = |name: &str| rows[name].as_primitive::<UInt64Type>().values().to_vec();
    assert_eq!(signed("exchange_event_ts_ms"), [7001, 7002, 7003]);
    assert_eq!(unsigned("final_update_id"), [130, 140, 150]);
    assert_eq!(unsigned("resync_epoch"), [1, 1, 1]);
    assert_eq!(signed("best_bid"), [4_500_000, 4_500_000, 4_500_005]);
    assert_eq!(signed("best_ask"), [4_500_010, 4_500_010, 4_500_010]);
    assert_eq!(signed("spread"), [10, 10, 5]);
    assert_eq!(signed("ofi"), [2_000, -1_500, 4_000]);
    assert_eq!(signed("bid_q1"), [3_000, 3_000, 4_000]);
    assert_eq!(signed("bid_p2"), [0, 0, 4_500_000]);
    assert_eq!(signed("ask_q1"), [1_000, 2_500, 2_500]);
    assert_eq!(
        rows["imbalance_5"].as_primitive::<Float64Type>().values()[..],
        [2.0 / 4.0, 0.5 / 5.5, 4.5 / 9.5]
    );
    let received = signed("local_recv_ts_us");
    assert!(received.is_sorted());
    assert!(before <= received[0] && received[2] <= after);
    Ok(())
}

#[tokio::test]
async fn open_part_is_sealed_while_connected() -> TestResult {
    let (ws_url, rest_url) = spawn_live_exchange(3).await?;
    let mut engine = Engine::with_part_max_age(Duration::from_millis(500))?;
    shutdown_after(&engine, Duration::from_millis(2_500));
    let control = engine.run_control(&ws_url, &rest_url).await?;
    assert!(matches!(control, SessionControl::Shutdown));
    // Checked before the writer is shut down: the tick during the session must do the sealing.
    let storage = engine.storage.as_ref().ok_or("storage is closed")?;
    assert_eq!(storage.telemetry().sealed_rows(), 3);
    Ok(())
}

#[tokio::test]
async fn shutdown_signal_interrupts_pending_snapshot() -> TestResult {
    let (ws_listener, ws_url) = bind("ws").await?;
    // The connection is accepted (listen queue) but never answered.
    let (_silent_rest, rest_url) = bind("http").await?;
    tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await?;
        let mut ws = accept_async(stream).await?;
        ws.send(delta(0, "45000.00", "45000.10", "1.000")).await?;
        ws.send(delta(1, "45000.00", "45000.10", "1.000")).await?;
        while let Some(Ok(_)) = ws.next().await {}
        TestResult::Ok(())
    });
    let mut engine = Engine::new()?;
    shutdown_after(&engine, Duration::from_millis(400));
    let control = engine.run_control(&ws_url, &rest_url).await?;
    assert!(matches!(control, SessionControl::Shutdown));
    assert_eq!(engine.processed_msgs, 2);
    assert_eq!(*engine.syncer.state(), SyncState::Buffering);
    Ok(())
}

#[tokio::test]
async fn retry_wait_elapses_or_yields_to_shutdown() -> TestResult {
    let mut engine = Engine::new()?;
    let started = Instant::now();
    assert!(matches!(
        engine.wait(Duration::from_millis(150)).await?,
        WaitEnd::Elapsed
    ));
    assert!(started.elapsed() >= Duration::from_millis(150));

    // A three-day 418 wait: without the signal it would run into HARD_LIMIT.
    shutdown_after(&engine, Duration::from_millis(100));
    let ban = Duration::from_secs(MAX_418_WAIT_SECS);
    assert!(matches!(engine.wait(ban).await?, WaitEnd::Shutdown));
    Ok(())
}

#[tokio::test]
async fn open_part_is_sealed_while_waiting_to_reconnect() -> TestResult {
    let (ws_url, rest_url) = spawn_live_exchange(3).await?;
    // The part should reach its age limit during the wait, not during the session.
    let mut engine = Engine::with_part_max_age(Duration::from_millis(1_500))?;
    engine.read_timeout = SHORT_READ_TIMEOUT;
    engine.run(&ws_url, &rest_url).await?;
    let telemetry = Arc::clone(
        engine
            .storage
            .as_ref()
            .ok_or("storage is closed")?
            .telemetry(),
    );
    assert_eq!(telemetry.sealed_rows(), 0);

    assert!(matches!(
        engine.wait(Duration::from_millis(3_500)).await?,
        WaitEnd::Elapsed
    ));
    assert!(telemetry.sealed_rows() > 0);
    assert!(
        telemetry.active_file().ends_with(".parquet"),
        "{}",
        telemetry.active_file()
    );
    Ok(())
}

#[tokio::test]
async fn dead_writer_ends_session_and_retry_wait() -> TestResult {
    let (ws_url, rest_url) = spawn_live_exchange(3).await?;
    let mut engine = Engine::new()?;
    // With a file in place of the folder, the writer fails on the first record.
    std::fs::remove_dir_all(&engine.data_dir)?;
    std::fs::write(&engine.data_dir, "")?;

    let control = engine.run_control(&ws_url, &rest_url).await?;
    assert!(matches!(control, SessionControl::WriterDead));
    let ban = Duration::from_secs(MAX_418_WAIT_SECS);
    assert!(matches!(engine.wait(ban).await?, WaitEnd::WriterDead));
    let storage = engine.storage.take().ok_or("storage is closed")?;
    assert!(storage.shutdown().is_err());
    Ok(())
}
