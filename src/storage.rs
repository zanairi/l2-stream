use std::fmt;
use std::fs::{self, File};
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use tokio::sync::mpsc;

use crate::book::OrderBook;

pub const TOP_LEVELS: usize = 5;
pub const DEFAULT_CHANNEL_CAPACITY: usize = 16_384;
pub const DEFAULT_BATCH_MAX_ROWS: usize = 1_024;
pub const DEFAULT_BATCH_MAX_AGE: Duration = Duration::from_secs(5);
pub const DEFAULT_SYMBOL_PREFIX: &str = "btcusdt";

#[derive(Debug)]
pub enum StorageError {
    Io(std::io::Error),
    Arrow(ArrowError),
    Parquet(ParquetError),
    WorkerPanicked,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "Disk G/Ç hatası: {e}"),
            Self::Arrow(e) => write!(f, "Arrow sütun hatası: {e}"),
            Self::Parquet(e) => write!(f, "Parquet yazım hatası: {e}"),
            Self::WorkerPanicked => write!(f, "Parquet yazıcı iş parçacığı beklenmedik biçimde çöktü"),
        }
    }
}

impl std::error::Error for StorageError {}

impl From<std::io::Error> for StorageError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<ArrowError> for StorageError {
    fn from(value: ArrowError) -> Self {
        Self::Arrow(value)
    }
}

impl From<ParquetError> for StorageError {
    fn from(value: ParquetError) -> Self {
        Self::Parquet(value)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RecordMeta {
    pub exchange_event_ts_ms: i64,
    pub local_recv_ts_us: i64,
    pub final_update_id: u64,
    pub resync_epoch: u64,
    pub imbalance_5: Option<f64>,
    pub ofi: i64,
    pub internal_latency_us: u64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookRecord {
    pub exchange_event_ts_ms: i64,
    pub local_recv_ts_us: i64,
    pub final_update_id: u64,
    pub resync_epoch: u64,
    pub best_bid: i64,
    pub best_ask: i64,
    pub spread: i64,
    pub imbalance_5: Option<f64>,
    pub ofi: i64,
    pub internal_latency_us: u64,
    pub bid_prices: [i64; TOP_LEVELS],
    pub bid_qtys: [i64; TOP_LEVELS],
    pub ask_prices: [i64; TOP_LEVELS],
    pub ask_qtys: [i64; TOP_LEVELS],
}

impl BookRecord {
    pub fn from_book(book: &OrderBook, meta: RecordMeta) -> Option<Self> {
        let best_bid = book.best_bid()?.price;
        let best_ask = book.best_ask()?.price;
        let spread = book.spread()?;

        let mut bid_prices = [0_i64; TOP_LEVELS];
        let mut bid_qtys = [0_i64; TOP_LEVELS];
        for (idx, level) in book.top_bids(TOP_LEVELS).enumerate() {
            bid_prices[idx] = level.price;
            bid_qtys[idx] = level.qty;
        }

        let mut ask_prices = [0_i64; TOP_LEVELS];
        let mut ask_qtys = [0_i64; TOP_LEVELS];
        for (idx, level) in book.top_asks(TOP_LEVELS).enumerate() {
            ask_prices[idx] = level.price;
            ask_qtys[idx] = level.qty;
        }

        Some(Self {
            exchange_event_ts_ms: meta.exchange_event_ts_ms,
            local_recv_ts_us: meta.local_recv_ts_us,
            final_update_id: meta.final_update_id,
            resync_epoch: meta.resync_epoch,
            best_bid,
            best_ask,
            spread,
            imbalance_5: meta.imbalance_5,
            ofi: meta.ofi,
            internal_latency_us: meta.internal_latency_us,
            bid_prices,
            bid_qtys,
            ask_prices,
            ask_qtys,
        })
    }
}

pub fn book_arrow_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("exchange_event_ts_ms", DataType::Int64, false),
        Field::new("local_recv_ts_us", DataType::Int64, false),
        Field::new("final_update_id", DataType::UInt64, false),
        Field::new("resync_epoch", DataType::UInt64, false),
        Field::new("best_bid", DataType::Int64, false),
        Field::new("best_ask", DataType::Int64, false),
        Field::new("spread", DataType::Int64, false),
        Field::new("imbalance_5", DataType::Float64, true),
        Field::new("ofi", DataType::Int64, false),
        Field::new("internal_latency_us", DataType::UInt64, false),
        Field::new("bid_p1", DataType::Int64, false),
        Field::new("bid_p2", DataType::Int64, false),
        Field::new("bid_p3", DataType::Int64, false),
        Field::new("bid_p4", DataType::Int64, false),
        Field::new("bid_p5", DataType::Int64, false),
        Field::new("bid_q1", DataType::Int64, false),
        Field::new("bid_q2", DataType::Int64, false),
        Field::new("bid_q3", DataType::Int64, false),
        Field::new("bid_q4", DataType::Int64, false),
        Field::new("bid_q5", DataType::Int64, false),
        Field::new("ask_p1", DataType::Int64, false),
        Field::new("ask_p2", DataType::Int64, false),
        Field::new("ask_p3", DataType::Int64, false),
        Field::new("ask_p4", DataType::Int64, false),
        Field::new("ask_p5", DataType::Int64, false),
        Field::new("ask_q1", DataType::Int64, false),
        Field::new("ask_q2", DataType::Int64, false),
        Field::new("ask_q3", DataType::Int64, false),
        Field::new("ask_q4", DataType::Int64, false),
        Field::new("ask_q5", DataType::Int64, false),
    ]))
}

/// Howard Hinnant proleptik Gregoryen takvim dönüşümü ile mikrosaniye UTC zaman
/// damgasını `YYYY-MM-DD_HH` bölümleme anahtarına çevirir.
pub fn utc_hour_key(ts_us: i64) -> String {
    let total_secs = ts_us.div_euclid(1_000_000);
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = (secs_of_day / 3_600) as u32;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = if month <= 2 { y + 1 } else { y };

    format!("{year:04}-{month:02}-{day:02}_{hour:02}")
}

#[derive(Debug, Clone)]
pub struct StorageConfig {
    pub data_dir: PathBuf,
    pub symbol_prefix: String,
    pub channel_capacity: usize,
    pub batch_max_rows: usize,
    pub batch_max_age: Duration,
}

impl StorageConfig {
    pub fn with_data_dir(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            symbol_prefix: DEFAULT_SYMBOL_PREFIX.to_string(),
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            batch_max_rows: DEFAULT_BATCH_MAX_ROWS,
            batch_max_age: DEFAULT_BATCH_MAX_AGE,
        }
    }
}

#[derive(Debug)]
pub struct StorageTelemetry {
    written_rows: AtomicU64,
    dropped_records: AtomicU64,
    active_file: Mutex<String>,
}

impl Default for StorageTelemetry {
    fn default() -> Self {
        Self {
            written_rows: AtomicU64::new(0),
            dropped_records: AtomicU64::new(0),
            active_file: Mutex::new("NONE".to_string()),
        }
    }
}

impl StorageTelemetry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn written_rows(&self) -> u64 {
        self.written_rows.load(Ordering::Relaxed)
    }

    pub fn dropped_records(&self) -> u64 {
        self.dropped_records.load(Ordering::Relaxed)
    }

    pub fn active_file(&self) -> String {
        let guard = self
            .active_file
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    }

    fn set_active_file(&self, name: String) {
        let mut guard = self
            .active_file
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = name;
    }
}

// Sıcak yolda (hot path) kayıt başına heap tahsisi (`Box::new`) yapmamak için
// 248 baytlık `BookRecord` kanal hücresine doğrudan değer olarak kopyalanır.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub(crate) enum StorageEvent {
    Record(BookRecord),
    FlushTick,
}

pub struct StorageHandle {
    sender: Option<mpsc::Sender<StorageEvent>>,
    telemetry: Arc<StorageTelemetry>,
    worker: Option<JoinHandle<Result<(), StorageError>>>,
}

impl StorageHandle {
    pub fn spawn(config: StorageConfig) -> Result<Self, StorageError> {
        fs::create_dir_all(&config.data_dir)?;
        let cap = config.channel_capacity.max(1);
        let (tx, rx) = mpsc::channel(cap);
        let telemetry = Arc::new(StorageTelemetry::new());
        let worker_telemetry = Arc::clone(&telemetry);

        let handle = thread::Builder::new()
            .name("parquet-writer".to_string())
            .spawn(move || run_writer_loop(config, rx, worker_telemetry))?;

        Ok(Self {
            sender: Some(tx),
            telemetry,
            worker: Some(handle),
        })
    }

    pub fn telemetry(&self) -> &Arc<StorageTelemetry> {
        &self.telemetry
    }

    /// Sıcak yol tarafından çağrılır; asla bloklamaz.
    /// Kanal doluysa veya kapalıysa `dropped_records` sayacını atomik olarak artırır.
    pub fn try_record(&self, record: BookRecord) -> bool {
        let Some(tx) = &self.sender else {
            self.telemetry
                .dropped_records
                .fetch_add(1, Ordering::Relaxed);
            return false;
        };

        match tx.try_send(StorageEvent::Record(record)) {
            Ok(()) => true,
            Err(_) => {
                self.telemetry
                    .dropped_records
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Zaman eşikli toplu yazımı tetiklemek için periyodik sinyal gönderir.
    /// Kanal doluysa zaten tam kapasite yazım sürdüğünden sessizce yoksayılır.
    pub fn try_tick(&self) {
        if let Some(tx) = &self.sender {
            let _ = tx.try_send(StorageEvent::FlushTick);
        }
    }

    /// Gönderici kanalı kapatır, yazıcı OS thread'inin kuyruktaki ve tampondaki
    /// tüm kayıtları diske boşaltıp Parquet footer'ını mühürlemesini bekler.
    pub fn shutdown(mut self) -> Result<(), StorageError> {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            match worker.join() {
                Ok(res) => return res,
                Err(_) => return Err(StorageError::WorkerPanicked),
            }
        }
        Ok(())
    }
}

struct ColumnarBatchBuffer {
    exchange_event_ts_ms: Vec<i64>,
    local_recv_ts_us: Vec<i64>,
    final_update_id: Vec<u64>,
    resync_epoch: Vec<u64>,
    best_bid: Vec<i64>,
    best_ask: Vec<i64>,
    spread: Vec<i64>,
    imbalance_5: Vec<Option<f64>>,
    ofi: Vec<i64>,
    internal_latency_us: Vec<u64>,
    bid_prices: [Vec<i64>; TOP_LEVELS],
    bid_qtys: [Vec<i64>; TOP_LEVELS],
    ask_prices: [Vec<i64>; TOP_LEVELS],
    ask_qtys: [Vec<i64>; TOP_LEVELS],
}

impl ColumnarBatchBuffer {
    fn with_capacity(cap: usize) -> Self {
        Self {
            exchange_event_ts_ms: Vec::with_capacity(cap),
            local_recv_ts_us: Vec::with_capacity(cap),
            final_update_id: Vec::with_capacity(cap),
            resync_epoch: Vec::with_capacity(cap),
            best_bid: Vec::with_capacity(cap),
            best_ask: Vec::with_capacity(cap),
            spread: Vec::with_capacity(cap),
            imbalance_5: Vec::with_capacity(cap),
            ofi: Vec::with_capacity(cap),
            internal_latency_us: Vec::with_capacity(cap),
            bid_prices: std::array::from_fn(|_| Vec::with_capacity(cap)),
            bid_qtys: std::array::from_fn(|_| Vec::with_capacity(cap)),
            ask_prices: std::array::from_fn(|_| Vec::with_capacity(cap)),
            ask_qtys: std::array::from_fn(|_| Vec::with_capacity(cap)),
        }
    }

    fn len(&self) -> usize {
        self.exchange_event_ts_ms.len()
    }

    fn is_empty(&self) -> bool {
        self.exchange_event_ts_ms.is_empty()
    }

    fn push(&mut self, rec: &BookRecord) {
        self.exchange_event_ts_ms.push(rec.exchange_event_ts_ms);
        self.local_recv_ts_us.push(rec.local_recv_ts_us);
        self.final_update_id.push(rec.final_update_id);
        self.resync_epoch.push(rec.resync_epoch);
        self.best_bid.push(rec.best_bid);
        self.best_ask.push(rec.best_ask);
        self.spread.push(rec.spread);
        self.imbalance_5.push(rec.imbalance_5);
        self.ofi.push(rec.ofi);
        self.internal_latency_us.push(rec.internal_latency_us);
        for i in 0..TOP_LEVELS {
            self.bid_prices[i].push(rec.bid_prices[i]);
            self.bid_qtys[i].push(rec.bid_qtys[i]);
            self.ask_prices[i].push(rec.ask_prices[i]);
            self.ask_qtys[i].push(rec.ask_qtys[i]);
        }
    }

    fn clear(&mut self) {
        self.exchange_event_ts_ms.clear();
        self.local_recv_ts_us.clear();
        self.final_update_id.clear();
        self.resync_epoch.clear();
        self.best_bid.clear();
        self.best_ask.clear();
        self.spread.clear();
        self.imbalance_5.clear();
        self.ofi.clear();
        self.internal_latency_us.clear();
        for i in 0..TOP_LEVELS {
            self.bid_prices[i].clear();
            self.bid_qtys[i].clear();
            self.ask_prices[i].clear();
            self.ask_qtys[i].clear();
        }
    }

    fn build_and_clear(&mut self, schema: &Arc<Schema>) -> Result<RecordBatch, ArrowError> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(10 + TOP_LEVELS * 4);
        columns.push(Arc::new(Int64Array::from(self.exchange_event_ts_ms.clone())));
        columns.push(Arc::new(Int64Array::from(self.local_recv_ts_us.clone())));
        columns.push(Arc::new(UInt64Array::from(self.final_update_id.clone())));
        columns.push(Arc::new(UInt64Array::from(self.resync_epoch.clone())));
        columns.push(Arc::new(Int64Array::from(self.best_bid.clone())));
        columns.push(Arc::new(Int64Array::from(self.best_ask.clone())));
        columns.push(Arc::new(Int64Array::from(self.spread.clone())));
        columns.push(Arc::new(Float64Array::from(self.imbalance_5.clone())));
        columns.push(Arc::new(Int64Array::from(self.ofi.clone())));
        columns.push(Arc::new(UInt64Array::from(self.internal_latency_us.clone())));

        for col in &self.bid_prices {
            columns.push(Arc::new(Int64Array::from(col.clone())));
        }
        for col in &self.bid_qtys {
            columns.push(Arc::new(Int64Array::from(col.clone())));
        }
        for col in &self.ask_prices {
            columns.push(Arc::new(Int64Array::from(col.clone())));
        }
        for col in &self.ask_qtys {
            columns.push(Arc::new(Int64Array::from(col.clone())));
        }

        self.clear();
        RecordBatch::try_new(Arc::clone(schema), columns)
    }
}

struct ActiveHourlyWriter {
    hour_key: String,
    tmp_path: PathBuf,
    final_path: PathBuf,
    writer: ArrowWriter<BufWriter<File>>,
}

impl ActiveHourlyWriter {
    fn open(
        data_dir: &Path,
        symbol_prefix: &str,
        hour_key: &str,
        schema: &Arc<Schema>,
    ) -> Result<Self, StorageError> {
        fs::create_dir_all(data_dir)?;
        let (tmp_path, final_path) = resolve_target_paths(data_dir, symbol_prefix, hour_key);

        let file = File::create(&tmp_path)?;
        let buffered = BufWriter::with_capacity(64 * 1024, file);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let writer = ArrowWriter::try_new(buffered, Arc::clone(schema), Some(props))?;

        Ok(Self {
            hour_key: hour_key.to_string(),
            tmp_path,
            final_path,
            writer,
        })
    }

    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), StorageError> {
        self.writer.write(batch)?;
        Ok(())
    }

    fn close_and_seal(self) -> Result<PathBuf, StorageError> {
        self.writer.close()?;
        if let Ok(f) = File::open(&self.tmp_path) {
            let _ = f.sync_all();
        }
        fs::rename(&self.tmp_path, &self.final_path)?;
        Ok(self.final_path)
    }
}

fn resolve_target_paths(data_dir: &Path, symbol_prefix: &str, hour_key: &str) -> (PathBuf, PathBuf) {
    let quarantine_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs();

    let mut part: u32 = 1;
    loop {
        let stem = if part == 1 {
            format!("{symbol_prefix}_{hour_key}")
        } else {
            format!("{symbol_prefix}_{hour_key}_part{part}")
        };
        let final_path = data_dir.join(format!("{stem}.parquet"));
        let tmp_path = data_dir.join(format!("{stem}.parquet.tmp"));

        if !final_path.exists() {
            if tmp_path.exists() {
                let corrupt_path = data_dir.join(format!("{stem}.corrupt.{quarantine_ts}.tmp"));
                let _ = fs::rename(&tmp_path, &corrupt_path);
            }
            return (tmp_path, final_path);
        }
        part = part.saturating_add(1);
    }
}

fn flush_buffer(
    buffer: &mut ColumnarBatchBuffer,
    active: &mut Option<ActiveHourlyWriter>,
    schema: &Arc<Schema>,
    telemetry: &StorageTelemetry,
) -> Result<(), StorageError> {
    if buffer.is_empty() {
        return Ok(());
    }
    let Some(writer) = active.as_mut() else {
        buffer.clear();
        return Ok(());
    };
    let rows = buffer.len() as u64;
    let batch = buffer.build_and_clear(schema)?;
    writer.write_batch(&batch)?;
    telemetry.written_rows.fetch_add(rows, Ordering::Relaxed);
    Ok(())
}

fn run_writer_loop(
    config: StorageConfig,
    mut rx: mpsc::Receiver<StorageEvent>,
    telemetry: Arc<StorageTelemetry>,
) -> Result<(), StorageError> {
    let schema = book_arrow_schema();
    let batch_cap = config.batch_max_rows.max(1);
    let mut buffer = ColumnarBatchBuffer::with_capacity(batch_cap);
    let mut active_writer: Option<ActiveHourlyWriter> = None;
    let mut last_flush = Instant::now();

    while let Some(first_event) = rx.blocking_recv() {
        let mut pending = Some(first_event);
        while let Some(event) = pending.take() {
            match event {
                StorageEvent::Record(rec) => {
                    let rec_hour = utc_hour_key(rec.local_recv_ts_us);
                    let needs_rotate = active_writer
                        .as_ref()
                        .is_some_and(|w| w.hour_key != rec_hour);

                    if needs_rotate {
                        flush_buffer(&mut buffer, &mut active_writer, &schema, &telemetry)?;
                        if let Some(old_writer) = active_writer.take() {
                            let sealed = old_writer.close_and_seal()?;
                            telemetry.set_active_file(sealed.display().to_string());
                        }
                        last_flush = Instant::now();
                    }

                    if active_writer.is_none() {
                        let new_writer = ActiveHourlyWriter::open(
                            &config.data_dir,
                            &config.symbol_prefix,
                            &rec_hour,
                            &schema,
                        )?;
                        telemetry.set_active_file(new_writer.tmp_path.display().to_string());
                        active_writer = Some(new_writer);
                    }

                    buffer.push(&rec);

                    if buffer.len() >= batch_cap || last_flush.elapsed() >= config.batch_max_age {
                        flush_buffer(&mut buffer, &mut active_writer, &schema, &telemetry)?;
                        last_flush = Instant::now();
                    }
                }
                StorageEvent::FlushTick => {
                    if !buffer.is_empty() && last_flush.elapsed() >= config.batch_max_age {
                        flush_buffer(&mut buffer, &mut active_writer, &schema, &telemetry)?;
                        last_flush = Instant::now();
                    }
                }
            }

            if let Ok(next_ev) = rx.try_recv() {
                pending = Some(next_ev);
            }
        }
    }

    flush_buffer(&mut buffer, &mut active_writer, &schema, &telemetry)?;
    if let Some(final_writer) = active_writer.take() {
        let sealed = final_writer.close_and_seal()?;
        telemetry.set_active_file(sealed.display().to_string());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

    struct TempTestDir {
        path: PathBuf,
    }

    impl TempTestDir {
        fn new(label: &str) -> Result<Self, std::io::Error> {
            let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
            let pid = std::process::id();
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or(Duration::ZERO)
                .as_nanos();
            let path = std::env::temp_dir().join(format!("l2_stream_{label}_{pid}_{seq}_{nanos}"));
            fs::create_dir_all(&path)?;
            Ok(Self { path })
        }
    }

    impl Drop for TempTestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn make_sample_record(ts_us: i64, update_id: u64, ofi: i64, imb: Option<f64>) -> BookRecord {
        let mut book = OrderBook::new();
        book.update_bid(9_500_000, 1_250);
        book.update_bid(9_499_900, 2_500);
        book.update_bid(9_499_800, 3_750);
        book.update_ask(9_500_100, 1_100);
        book.update_ask(9_500_200, 2_200);

        BookRecord::from_book(
            &book,
            RecordMeta {
                exchange_event_ts_ms: ts_us / 1_000,
                local_recv_ts_us: ts_us,
                final_update_id: update_id,
                resync_epoch: 1,
                imbalance_5: imb,
                ofi,
                internal_latency_us: 24,
            },
        )
        .unwrap_or(BookRecord {
            exchange_event_ts_ms: 0,
            local_recv_ts_us: 0,
            final_update_id: 0,
            resync_epoch: 0,
            best_bid: 0,
            best_ask: 0,
            spread: 0,
            imbalance_5: None,
            ofi: 0,
            internal_latency_us: 0,
            bid_prices: [0; TOP_LEVELS],
            bid_qtys: [0; TOP_LEVELS],
            ask_prices: [0; TOP_LEVELS],
            ask_qtys: [0; TOP_LEVELS],
        })
    }

    fn read_parquet_batches(path: &Path) -> Result<Vec<RecordBatch>, Box<dyn std::error::Error>> {
        let file = File::open(path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
        let mut batches = Vec::new();
        for batch in reader {
            batches.push(batch?);
        }
        Ok(batches)
    }

    #[test]
    fn roundtrip_writes_and_reads_back_exact_i64_values() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("roundtrip")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        cfg.batch_max_rows = 2;

        // 2026-12-24 00:00:00 UTC = 1_798_070_400 saniye
        let base_ts_us: i64 = 1_798_070_400_000_000;
        let rec1 = make_sample_record(base_ts_us + 100_000, 500_001, 450, Some(0.25));
        let rec2 = make_sample_record(base_ts_us + 200_000, 500_002, -320, None);
        let rec3 = make_sample_record(base_ts_us + 300_000, 500_003, 0, Some(-0.5));

        let handle = StorageHandle::spawn(cfg)?;
        assert!(handle.try_record(rec1));
        assert!(handle.try_record(rec2));
        assert!(handle.try_record(rec3));

        let tel = Arc::clone(handle.telemetry());
        handle.shutdown()?;
        assert_eq!(tel.written_rows(), 3);
        assert_eq!(tel.dropped_records(), 0);

        let expected_path = tmp.path.join("btcusdt_2026-12-24_00.parquet");
        assert!(expected_path.exists());

        let batches = read_parquet_batches(&expected_path)?;
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 3);

        let first_batch = &batches[0];
        assert_eq!(first_batch.num_columns(), 30);

        let local_ts = first_batch
            .column_by_name("local_recv_ts_us")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("local_recv_ts_us sütunu bulunamadı")?;
        assert_eq!(local_ts.value(0), base_ts_us + 100_000);
        assert_eq!(local_ts.value(1), base_ts_us + 200_000);

        let best_bid = first_batch
            .column_by_name("best_bid")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("best_bid sütunu bulunamadı")?;
        let best_ask = first_batch
            .column_by_name("best_ask")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("best_ask sütunu bulunamadı")?;
        let spread = first_batch
            .column_by_name("spread")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("spread sütunu bulunamadı")?;
        let ofi_col = first_batch
            .column_by_name("ofi")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ofi sütunu bulunamadı")?;
        let bid_p3 = first_batch
            .column_by_name("bid_p3")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("bid_p3 sütunu bulunamadı")?;
        let bid_p4 = first_batch
            .column_by_name("bid_p4")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("bid_p4 sütunu bulunamadı")?;
        let ask_q2 = first_batch
            .column_by_name("ask_q2")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ask_q2 sütunu bulunamadı")?;
        let ask_q3 = first_batch
            .column_by_name("ask_q3")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ask_q3 sütunu bulunamadı")?;
        let imb_col = first_batch
            .column_by_name("imbalance_5")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or("imbalance_5 sütunu bulunamadı")?;

        assert_eq!(best_bid.value(0), 9_500_000);
        assert_eq!(best_ask.value(0), 9_500_100);
        assert_eq!(spread.value(0), 100);
        assert_eq!(ofi_col.value(0), 450);
        assert_eq!(ofi_col.value(1), -320);
        assert_eq!(bid_p3.value(0), 9_499_800);
        assert_eq!(bid_p4.value(0), 0); // Eksik 4. kademe 0 sentinel olmalı
        assert_eq!(ask_q2.value(0), 2_200);
        assert_eq!(ask_q3.value(0), 0); // Eksik 3. satış kademesi 0 sentinel olmalı
        assert!(!imb_col.is_null(0));
        assert!(imb_col.is_null(1));

        Ok(())
    }

    #[test]
    fn hourly_rotation_seals_previous_hour_and_opens_new_tmp() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("rotation")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        cfg.batch_max_rows = 4;

        // 2026-12-24 13:59:59 UTC ve 14:00:01 UTC
        let hour_13_end_us: i64 = (1_798_070_400 + 13 * 3_600 + 3_599) * 1_000_000;
        let hour_14_start_us: i64 = (1_798_070_400 + 14 * 3_600 + 1) * 1_000_000;
        assert_eq!(utc_hour_key(hour_13_end_us), "2026-12-24_13");
        assert_eq!(utc_hour_key(hour_14_start_us), "2026-12-24_14");

        let handle = StorageHandle::spawn(cfg)?;
        assert!(handle.try_record(make_sample_record(hour_13_end_us - 500_000, 1, 10, Some(0.1))));
        assert!(handle.try_record(make_sample_record(hour_13_end_us, 2, 20, Some(0.2))));
        assert!(handle.try_record(make_sample_record(hour_14_start_us, 3, -5, Some(-0.1))));

        let hour_13_final = tmp.path.join("btcusdt_2026-12-24_13.parquet");
        let hour_13_tmp = tmp.path.join("btcusdt_2026-12-24_13.parquet.tmp");
        let hour_14_final = tmp.path.join("btcusdt_2026-12-24_14.parquet");
        let hour_14_tmp = tmp.path.join("btcusdt_2026-12-24_14.parquet.tmp");

        // Motor hâlâ çalışırken 13. saat mühürlenmiş, 14. saat ise .tmp olarak açık olmalı
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if hour_14_tmp.exists() && hour_13_final.exists() {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }

        assert!(hour_13_final.exists());
        assert!(!hour_13_tmp.exists());
        assert!(hour_14_tmp.exists());
        assert!(!hour_14_final.exists());

        let batches_13 = read_parquet_batches(&hour_13_final)?;
        let rows_13: usize = batches_13.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows_13, 2);

        // Kapanış sonrası 14. saat de mühürlenmeli ve hiçbir .tmp kalmamalı
        handle.shutdown()?;
        assert!(hour_14_final.exists());
        assert!(!hour_14_tmp.exists());

        let batches_14 = read_parquet_batches(&hour_14_final)?;
        let rows_14: usize = batches_14.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows_14, 1);

        Ok(())
    }

    #[test]
    fn graceful_shutdown_flushes_unfilled_final_batch_without_loss() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("shutdown")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        // Otomatik satır ve süre eşiklerini bilerek çok yüksek tutuyoruz;
        // yalnızca graceful shutdown son batch'i diske mühürleyebilir.
        cfg.batch_max_rows = 10_000;
        cfg.batch_max_age = Duration::from_secs(3_600);

        let base_ts_us: i64 = 1_798_070_400_000_000;
        let handle = StorageHandle::spawn(cfg)?;
        for i in 1..=37_u64 {
            let ts = base_ts_us + (i as i64) * 100_000;
            assert!(handle.try_record(make_sample_record(ts, i, i as i64, Some(0.0))));
        }

        let tel = Arc::clone(handle.telemetry());
        handle.shutdown()?;

        assert_eq!(tel.written_rows(), 37);
        assert_eq!(tel.dropped_records(), 0);

        let final_path = tmp.path.join("btcusdt_2026-12-24_00.parquet");
        let tmp_path = tmp.path.join("btcusdt_2026-12-24_00.parquet.tmp");
        assert!(final_path.exists());
        assert!(!tmp_path.exists());

        let batches = read_parquet_batches(&final_path)?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 37);

        Ok(())
    }

    #[test]
    fn full_channel_never_blocks_hot_path_and_increments_dropped_records() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("backpressure")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        cfg.channel_capacity = 4;
        cfg.batch_max_rows = 16;

        let (tx, rx) = mpsc::channel(cfg.channel_capacity);
        let telemetry = Arc::new(StorageTelemetry::new());
        let handle = StorageHandle {
            sender: Some(tx),
            telemetry: Arc::clone(&telemetry),
            worker: None,
        };

        let base_ts_us: i64 = 1_798_070_400_000_000;
        let start = Instant::now();
        for i in 1..=10_u64 {
            let accepted = handle.try_record(make_sample_record(base_ts_us + (i as i64), i, 1, None));
            if i <= 4 {
                assert!(accepted);
            } else {
                assert!(!accepted);
            }
        }
        assert!(start.elapsed() < Duration::from_millis(50));
        assert_eq!(telemetry.dropped_records(), 6);

        // Gönderici kapatılıp yazıcı döngüsü çalıştırıldığında kabul edilen 4 kayıt eksiksiz mühürlenmeli
        handle.shutdown()?;
        run_writer_loop(cfg, rx, Arc::clone(&telemetry))?;
        assert_eq!(telemetry.written_rows(), 4);
        assert_eq!(telemetry.dropped_records(), 6);

        Ok(())
    }
}
