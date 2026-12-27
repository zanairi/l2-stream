use std::fmt;
use std::fs::{self, File, TryLockError};
use std::io::{BufWriter, ErrorKind};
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
// The Parquet footer is only written when the file is closed, and a file without it cannot be read,
// so this is the most recording time a crash can lose.
pub const DEFAULT_PART_MAX_AGE: Duration = Duration::from_secs(300);
pub const DEFAULT_SYMBOL_PREFIX: &str = "btcusdt";

#[derive(Debug)]
pub enum StorageError {
    Io(std::io::Error),
    Arrow(ArrowError),
    Parquet(ParquetError),
    AlreadyRunning(PathBuf),
    WorkerPanicked,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "disk I/O error: {e}"),
            Self::Arrow(e) => write!(f, "Arrow column error: {e}"),
            Self::Parquet(e) => write!(f, "Parquet write error: {e}"),
            Self::AlreadyRunning(dir) => {
                write!(f, "another engine is already writing to {}", dir.display())
            }
            Self::WorkerPanicked => {
                write!(f, "the Parquet writer thread crashed unexpectedly")
            }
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

/// Converts a UTC timestamp in microseconds to the `YYYY-MM-DD_HH` key used in file names,
/// using Howard Hinnant's days-to-civil calendar algorithm.
pub fn utc_hour_key(ts_us: i64) -> String {
    let total_secs = ts_us.div_euclid(1_000_000);
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = (secs_of_day / 3_600) as u32;

    let z = days + 719_468;
    let era = z.div_euclid(146_097);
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
    pub part_max_age: Duration,
}

impl StorageConfig {
    pub fn with_data_dir(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            symbol_prefix: DEFAULT_SYMBOL_PREFIX.to_string(),
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            batch_max_rows: DEFAULT_BATCH_MAX_ROWS,
            batch_max_age: DEFAULT_BATCH_MAX_AGE,
            part_max_age: DEFAULT_PART_MAX_AGE,
        }
    }
}

#[derive(Debug)]
pub struct StorageTelemetry {
    written_rows: AtomicU64,
    sealed_rows: AtomicU64,
    dropped_records: AtomicU64,
    active_file: Mutex<String>,
}

impl Default for StorageTelemetry {
    fn default() -> Self {
        Self {
            written_rows: AtomicU64::new(0),
            sealed_rows: AtomicU64::new(0),
            dropped_records: AtomicU64::new(0),
            active_file: Mutex::new("NONE".to_string()),
        }
    }
}

impl StorageTelemetry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Rows handed to the Parquet encoder; they live only in memory until the file is sealed.
    pub fn written_rows(&self) -> u64 {
        self.written_rows.load(Ordering::Relaxed)
    }

    /// Rows in files that were `fsync`ed and renamed to `.parquet`; a crash cannot lose them.
    pub fn sealed_rows(&self) -> u64 {
        self.sealed_rows.load(Ordering::Relaxed)
    }

    pub fn dropped_records(&self) -> u64 {
        self.dropped_records.load(Ordering::Relaxed)
    }

    pub(crate) fn count_dropped(&self) {
        self.dropped_records.fetch_add(1, Ordering::Relaxed);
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

// The 248-byte `BookRecord` is copied by value into the channel slot to avoid
// a heap allocation (`Box::new`) per record on the hot path.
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
    orphaned_tmp_files: usize,
}

impl StorageHandle {
    pub fn spawn(config: StorageConfig) -> Result<Self, StorageError> {
        fs::create_dir_all(&config.data_dir)?;
        let dir_lock = lock_data_dir(&config.data_dir, &config.symbol_prefix)?;
        let orphaned_tmp_files = clear_orphaned_tmp_files(&config.data_dir, &config.symbol_prefix)?;
        let cap = config.channel_capacity.max(1);
        let (tx, rx) = mpsc::channel(cap);
        let telemetry = Arc::new(StorageTelemetry::new());
        let worker_telemetry = Arc::clone(&telemetry);

        let handle = thread::Builder::new()
            .name("parquet-writer".to_string())
            .spawn(move || {
                // The writer thread holds the lock until the last part is sealed.
                let _dir_lock = dir_lock;
                run_writer_loop(config, rx, worker_telemetry)
            })?;

        Ok(Self {
            sender: Some(tx),
            telemetry,
            worker: Some(handle),
            orphaned_tmp_files,
        })
    }

    /// Number of unfinished `.parquet.tmp` files from an earlier run that were cleared at startup.
    pub fn orphaned_tmp_files(&self) -> usize {
        self.orphaned_tmp_files
    }

    /// If the writer thread ended with an error or a panic, the receiving end of the channel is gone.
    pub fn is_writer_dead(&self) -> bool {
        self.sender.as_ref().is_none_or(mpsc::Sender::is_closed)
    }

    pub fn telemetry(&self) -> &Arc<StorageTelemetry> {
        &self.telemetry
    }

    /// Called from the hot path; never blocks.
    /// If the channel is full or closed, increments the `dropped_records` counter.
    pub fn try_record(&self, record: BookRecord) -> bool {
        let Some(tx) = &self.sender else {
            self.telemetry.count_dropped();
            return false;
        };

        match tx.try_send(StorageEvent::Record(record)) {
            Ok(()) => true,
            Err(_) => {
                self.telemetry.count_dropped();
                false
            }
        }
    }

    /// Sends the periodic signal that triggers time-based writes and sealing.
    /// Ignored when the channel is full, because the writer is already busy writing.
    pub fn try_tick(&self) {
        if let Some(tx) = &self.sender {
            let _ = tx.try_send(StorageEvent::FlushTick);
        }
    }

    /// Closes the channel and waits for the writer thread to write every queued and
    /// buffered record to disk and seal the Parquet file.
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
        columns.push(Arc::new(Int64Array::from(
            self.exchange_event_ts_ms.clone(),
        )));
        columns.push(Arc::new(Int64Array::from(self.local_recv_ts_us.clone())));
        columns.push(Arc::new(UInt64Array::from(self.final_update_id.clone())));
        columns.push(Arc::new(UInt64Array::from(self.resync_epoch.clone())));
        columns.push(Arc::new(Int64Array::from(self.best_bid.clone())));
        columns.push(Arc::new(Int64Array::from(self.best_ask.clone())));
        columns.push(Arc::new(Int64Array::from(self.spread.clone())));
        columns.push(Arc::new(Float64Array::from(self.imbalance_5.clone())));
        columns.push(Arc::new(Int64Array::from(self.ofi.clone())));
        columns.push(Arc::new(UInt64Array::from(
            self.internal_latency_us.clone(),
        )));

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

struct PartWriter {
    hour_key: String,
    tmp_path: PathBuf,
    final_path: PathBuf,
    writer: ArrowWriter<BufWriter<File>>,
    rows: u64,
    opened_at: Instant,
}

impl PartWriter {
    fn open(
        data_dir: &Path,
        symbol_prefix: &str,
        hour_key: &str,
        schema: &Arc<Schema>,
    ) -> Result<Self, StorageError> {
        fs::create_dir_all(data_dir)?;
        let (file, tmp_path, final_path) = create_next_part(data_dir, symbol_prefix, hour_key)?;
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
            rows: 0,
            opened_at: Instant::now(),
        })
    }

    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), StorageError> {
        self.writer.write(batch)?;
        self.rows += batch.num_rows() as u64;
        Ok(())
    }

    // The `.parquet` name is given only after the footer is written and fsync succeeds.
    fn close_and_seal(self) -> Result<PathBuf, StorageError> {
        let file = self
            .writer
            .into_inner()?
            .into_inner()
            .map_err(|e| StorageError::Io(e.into_error()))?;
        file.sync_all()?;
        fs::rename(&self.tmp_path, &self.final_path)?;
        sync_parent_dir(&self.final_path)?;
        Ok(self.final_path)
    }
}

/// A rename survives a power loss only once the folder itself is fsynced.
#[cfg(unix)]
fn sync_parent_dir(path: &Path) -> std::io::Result<()> {
    let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) else {
        return Ok(());
    };
    match File::open(dir)?.sync_all() {
        // Some file systems cannot fsync a folder; the file contents are already on disk.
        Err(e) if matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported) => Ok(()),
        result => result,
    }
}

#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Lets only one engine write to the folder at a time; a second one would duplicate rows and
/// could overwrite part files. The OS releases the lock however the process ends.
fn lock_data_dir(data_dir: &Path, symbol_prefix: &str) -> Result<File, StorageError> {
    let lock_file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(data_dir.join(format!(".{symbol_prefix}.lock")))?;
    match lock_file.try_lock() {
        Err(TryLockError::WouldBlock) => Err(StorageError::AlreadyRunning(data_dir.to_path_buf())),
        // On file systems without lock support, recording continues without a lock.
        Ok(()) | Err(TryLockError::Error(_)) => Ok(lock_file),
    }
}

/// Clears unfinished `.parquet.tmp` files from an earlier run: deletes empty ones and renames
/// the rest to `.corrupt.<unix_ts>.tmp`. Must be called while holding the folder lock.
fn clear_orphaned_tmp_files(data_dir: &Path, symbol_prefix: &str) -> Result<usize, StorageError> {
    let quarantine_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs();
    let name_prefix = format!("{symbol_prefix}_");

    let mut cleared = 0;
    for entry in fs::read_dir(data_dir)? {
        let path = entry?.path();
        let Some(stem) = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| name.starts_with(&name_prefix))
            .and_then(|name| name.strip_suffix(".parquet.tmp"))
        else {
            continue;
        };

        if fs::metadata(&path)?.len() == 0 {
            fs::remove_file(&path)?;
        } else {
            fs::rename(
                &path,
                data_dir.join(format!("{stem}.corrupt.{quarantine_ts}.tmp")),
            )?;
        }
        cleared += 1;
    }
    Ok(cleared)
}

/// Opens the next free part of the hour; never overwrites an existing file.
fn create_next_part(
    data_dir: &Path,
    symbol_prefix: &str,
    hour_key: &str,
) -> Result<(File, PathBuf, PathBuf), StorageError> {
    let mut part: u32 = 1;
    loop {
        // Two-digit numbers keep the parts in time order when sorted by name.
        let stem = if part == 1 {
            format!("{symbol_prefix}_{hour_key}")
        } else {
            format!("{symbol_prefix}_{hour_key}_part{part:02}")
        };
        let final_path = data_dir.join(format!("{stem}.parquet"));
        let tmp_path = data_dir.join(format!("{stem}.parquet.tmp"));

        if !final_path.exists() {
            match File::create_new(&tmp_path) {
                Ok(file) => return Ok((file, tmp_path, final_path)),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }
        part = part.saturating_add(1);
    }
}

fn flush_buffer(
    buffer: &mut ColumnarBatchBuffer,
    active: &mut Option<PartWriter>,
    schema: &Arc<Schema>,
    telemetry: &StorageTelemetry,
) -> Result<(), StorageError> {
    let rows = buffer.len() as u64;
    if rows == 0 {
        return Ok(());
    }
    let Some(writer) = active.as_mut() else {
        buffer.clear();
        return Ok(());
    };
    let batch = buffer.build_and_clear(schema)?;
    writer.write_batch(&batch)?;
    telemetry.written_rows.fetch_add(rows, Ordering::Relaxed);
    Ok(())
}

fn seal_active_writer(
    buffer: &mut ColumnarBatchBuffer,
    active: &mut Option<PartWriter>,
    schema: &Arc<Schema>,
    telemetry: &StorageTelemetry,
) -> Result<(), StorageError> {
    flush_buffer(buffer, active, schema, telemetry)?;
    if let Some(writer) = active.take() {
        let rows = writer.rows;
        let sealed = writer.close_and_seal()?;
        telemetry.sealed_rows.fetch_add(rows, Ordering::Relaxed);
        telemetry.set_active_file(sealed.display().to_string());
    }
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
    let mut active_writer: Option<PartWriter> = None;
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
                        seal_active_writer(&mut buffer, &mut active_writer, &schema, &telemetry)?;
                        last_flush = Instant::now();
                    }

                    if active_writer.is_none() {
                        let new_writer = PartWriter::open(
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
                    // Age is checked here so that the open file is sealed even if the stream stops.
                    let part_expired = active_writer
                        .as_ref()
                        .is_some_and(|w| w.opened_at.elapsed() >= config.part_max_age);
                    if part_expired {
                        seal_active_writer(&mut buffer, &mut active_writer, &schema, &telemetry)?;
                        last_flush = Instant::now();
                    } else if last_flush.elapsed() >= config.batch_max_age {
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

    seal_active_writer(&mut buffer, &mut active_writer, &schema, &telemetry)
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
    fn roundtrip_writes_and_reads_back_exact_i64_values() -> Result<(), Box<dyn std::error::Error>>
    {
        let tmp = TempTestDir::new("roundtrip")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        cfg.batch_max_rows = 2;

        // 2026-12-24 00:00:00 UTC = 1_798_070_400 seconds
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
            .ok_or("local_recv_ts_us column not found")?;
        assert_eq!(local_ts.value(0), base_ts_us + 100_000);
        assert_eq!(local_ts.value(1), base_ts_us + 200_000);

        let best_bid = first_batch
            .column_by_name("best_bid")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("best_bid column not found")?;
        let best_ask = first_batch
            .column_by_name("best_ask")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("best_ask column not found")?;
        let spread = first_batch
            .column_by_name("spread")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("spread column not found")?;
        let ofi_col = first_batch
            .column_by_name("ofi")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ofi column not found")?;
        let bid_p3 = first_batch
            .column_by_name("bid_p3")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("bid_p3 column not found")?;
        let bid_p4 = first_batch
            .column_by_name("bid_p4")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("bid_p4 column not found")?;
        let ask_q2 = first_batch
            .column_by_name("ask_q2")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ask_q2 column not found")?;
        let ask_q3 = first_batch
            .column_by_name("ask_q3")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ask_q3 column not found")?;
        let imb_col = first_batch
            .column_by_name("imbalance_5")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or("imbalance_5 column not found")?;

        assert_eq!(best_bid.value(0), 9_500_000);
        assert_eq!(best_ask.value(0), 9_500_100);
        assert_eq!(spread.value(0), 100);
        assert_eq!(ofi_col.value(0), 450);
        assert_eq!(ofi_col.value(1), -320);
        assert_eq!(bid_p3.value(0), 9_499_800);
        assert_eq!(bid_p4.value(0), 0); // A missing 4th level must be the sentinel 0
        assert_eq!(ask_q2.value(0), 2_200);
        assert_eq!(ask_q3.value(0), 0); // A missing 3rd ask level must be the sentinel 0
        assert!(!imb_col.is_null(0));
        assert!(imb_col.is_null(1));

        Ok(())
    }

    #[test]
    fn every_column_holds_its_own_field() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("columns")?;
        // Every field has a different value: the test fails if two columns are swapped.
        let rec = BookRecord {
            exchange_event_ts_ms: 1,
            local_recv_ts_us: 2,
            final_update_id: 3,
            resync_epoch: 4,
            best_bid: 5,
            best_ask: 6,
            spread: 7,
            imbalance_5: Some(8.0),
            ofi: 9,
            internal_latency_us: 10,
            bid_prices: [11, 12, 13, 14, 15],
            bid_qtys: [16, 17, 18, 19, 20],
            ask_prices: [21, 22, 23, 24, 25],
            ask_qtys: [26, 27, 28, 29, 30],
        };
        let handle = StorageHandle::spawn(idle_config(&tmp.path))?;
        assert!(handle.try_record(rec));
        handle.shutdown()?;

        let batches = read_parquet_batches(&tmp.path.join("btcusdt_1970-01-01_00.parquet"))?;
        let mut names = [
            "exchange_event_ts_ms",
            "local_recv_ts_us",
            "final_update_id",
            "resync_epoch",
            "best_bid",
            "best_ask",
            "spread",
            "imbalance_5",
            "ofi",
            "internal_latency_us",
        ]
        .map(String::from)
        .to_vec();
        for group in ["bid_p", "bid_q", "ask_p", "ask_q"] {
            names.extend((1..=TOP_LEVELS).map(|level| format!("{group}{level}")));
        }
        assert_eq!(batches[0].num_columns(), names.len());
        for (expected, name) in (1_i64..).zip(&names) {
            let column = batches[0].column_by_name(name).ok_or("missing column")?;
            let column = column.as_any();
            let value = if let Some(c) = column.downcast_ref::<Int64Array>() {
                c.value(0)
            } else if let Some(c) = column.downcast_ref::<UInt64Array>() {
                c.value(0) as i64
            } else {
                let c = column
                    .downcast_ref::<Float64Array>()
                    .ok_or("unexpected column type")?;
                c.value(0) as i64
            };
            assert_eq!(value, expected, "{name}");
        }
        Ok(())
    }

    #[test]
    fn hourly_rotation_seals_previous_hour_and_opens_new_tmp()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("rotation")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        cfg.batch_max_rows = 4;

        // 2026-12-24 13:59:59 UTC and 14:00:01 UTC
        let hour_13_end_us: i64 = (1_798_070_400 + 13 * 3_600 + 3_599) * 1_000_000;
        let hour_14_start_us: i64 = (1_798_070_400 + 14 * 3_600 + 1) * 1_000_000;
        assert_eq!(utc_hour_key(hour_13_end_us), "2026-12-24_13");
        assert_eq!(utc_hour_key(hour_14_start_us), "2026-12-24_14");

        let handle = StorageHandle::spawn(cfg)?;
        assert!(handle.try_record(make_sample_record(
            hour_13_end_us - 500_000,
            1,
            10,
            Some(0.1)
        )));
        assert!(handle.try_record(make_sample_record(hour_13_end_us, 2, 20, Some(0.2))));
        assert!(handle.try_record(make_sample_record(hour_14_start_us, 3, -5, Some(-0.1))));

        let hour_13_final = tmp.path.join("btcusdt_2026-12-24_13.parquet");
        let hour_13_tmp = tmp.path.join("btcusdt_2026-12-24_13.parquet.tmp");
        let hour_14_final = tmp.path.join("btcusdt_2026-12-24_14.parquet");
        let hour_14_tmp = tmp.path.join("btcusdt_2026-12-24_14.parquet.tmp");

        // While the engine is running, hour 13 must be sealed and hour 14 still open as .tmp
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

        // After shutdown, hour 14 must be sealed too and no .tmp may remain
        handle.shutdown()?;
        assert!(hour_14_final.exists());
        assert!(!hour_14_tmp.exists());

        let batches_14 = read_parquet_batches(&hour_14_final)?;
        let rows_14: usize = batches_14.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows_14, 1);

        Ok(())
    }

    #[test]
    fn graceful_shutdown_flushes_unfilled_final_batch_without_loss()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("shutdown")?;
        let mut cfg = StorageConfig::with_data_dir(&tmp.path);
        // The row and time thresholds are deliberately very high,
        // so only a graceful shutdown can write the last batch to disk.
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
    fn full_channel_never_blocks_hot_path_and_increments_dropped_records()
    -> Result<(), Box<dyn std::error::Error>> {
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
            orphaned_tmp_files: 0,
        };

        let base_ts_us: i64 = 1_798_070_400_000_000;
        let start = Instant::now();
        for i in 1..=10_u64 {
            let accepted =
                handle.try_record(make_sample_record(base_ts_us + (i as i64), i, 1, None));
            if i <= 4 {
                assert!(accepted);
            } else {
                assert!(!accepted);
            }
        }
        assert!(start.elapsed() < Duration::from_millis(50));
        assert_eq!(telemetry.dropped_records(), 6);

        // Once the sender is closed and the writer loop runs, all 4 accepted records must be sealed
        handle.shutdown()?;
        run_writer_loop(cfg, rx, Arc::clone(&telemetry))?;
        assert_eq!(telemetry.written_rows(), 4);
        assert_eq!(telemetry.dropped_records(), 6);

        Ok(())
    }

    const TEN_YEARS: Duration = Duration::from_secs(315_360_000);
    // 2026-12-24 00:00:00 UTC
    const BASE_TS_US: i64 = 1_798_070_400_000_000;

    /// No threshold triggers by itself; each test enables only the one it checks.
    fn idle_config(path: &Path) -> StorageConfig {
        let mut cfg = StorageConfig::with_data_dir(path);
        cfg.batch_max_rows = 1_000;
        cfg.batch_max_age = TEN_YEARS;
        cfg.part_max_age = TEN_YEARS;
        cfg
    }

    fn sample(update_id: u64) -> BookRecord {
        make_sample_record(
            BASE_TS_US + (update_id as i64) * 100_000,
            update_id,
            0,
            None,
        )
    }

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            if Instant::now() > deadline {
                return Err(format!("did not happen within 5 seconds: {what}"));
            }
            thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }

    fn file_names(dir: &Path) -> Result<Vec<String>, std::io::Error> {
        let mut names = Vec::new();
        for entry in fs::read_dir(dir)? {
            names.push(entry?.file_name().to_string_lossy().into_owned());
        }
        names.retain(|name| !name.ends_with(".lock"));
        names.sort();
        Ok(names)
    }

    fn row_count(path: &Path) -> Result<usize, Box<dyn std::error::Error>> {
        Ok(read_parquet_batches(path)?
            .iter()
            .map(RecordBatch::num_rows)
            .sum())
    }

    #[test]
    fn utc_hour_key_matches_calendar_for_every_day_until_2400() {
        let is_leap = |y: i64| (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
        let (mut year, mut month, mut day) = (1970_i64, 1_u32, 1_u32);
        for days in 0..157_054_i64 {
            let hour = days % 24;
            let ts_us = ((days * 24 + hour) * 3_600 + 3_599) * 1_000_000 + 999_999;
            assert_eq!(
                utc_hour_key(ts_us),
                format!("{year:04}-{month:02}-{day:02}_{hour:02}")
            );
            let month_len = match month {
                2 if is_leap(year) => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            day += 1;
            if day > month_len {
                day = 1;
                month += 1;
            }
            if month > 12 {
                month = 1;
                year += 1;
            }
        }
        assert_eq!((year, month, day), (2400, 1, 1));
        assert_eq!(utc_hour_key(-1), "1969-12-31_23");
    }

    #[test]
    fn hour_comes_from_local_clock_and_files_sort_in_time_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("local_hour")?;
        let mut rec = sample(1);
        rec.local_recv_ts_us = BASE_TS_US;
        rec.exchange_event_ts_ms = BASE_TS_US / 1_000 - 1;
        for _ in 0..11 {
            let handle = StorageHandle::spawn(idle_config(&tmp.path))?;
            assert!(handle.try_record(rec));
            handle.shutdown()?;
        }
        let names = file_names(&tmp.path)?;
        assert_eq!(names.len(), 11);
        assert_eq!(names[0], "btcusdt_2026-12-24_00.parquet");
        assert_eq!(names[1], "btcusdt_2026-12-24_00_part02.parquet");
        assert_eq!(names[10], "btcusdt_2026-12-24_00_part11.parquet");
        Ok(())
    }

    #[test]
    fn restart_in_same_hour_keeps_the_sealed_file() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("restart")?;
        for rows in [3_u64, 1] {
            let handle = StorageHandle::spawn(idle_config(&tmp.path))?;
            for id in 1..=rows {
                assert!(handle.try_record(sample(id)));
            }
            handle.shutdown()?;
        }
        assert_eq!(
            row_count(&tmp.path.join("btcusdt_2026-12-24_00.parquet"))?,
            3
        );
        assert_eq!(
            row_count(&tmp.path.join("btcusdt_2026-12-24_00_part02.parquet"))?,
            1
        );
        Ok(())
    }

    #[test]
    fn tick_seals_expired_part_without_new_records() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("part_age")?;
        let mut cfg = idle_config(&tmp.path);
        cfg.part_max_age = Duration::ZERO;
        let handle = StorageHandle::spawn(cfg)?;
        let tel = Arc::clone(handle.telemetry());
        let first = tmp.path.join("btcusdt_2026-12-24_00.parquet");

        assert!(handle.try_record(sample(1)));
        assert!(handle.try_record(sample(2)));
        handle.try_tick();
        wait_until("the part should be sealed", || tel.sealed_rows() == 2)?;
        // The file must be readable while the engine is still running.
        assert_eq!(row_count(&first)?, 2);
        assert_eq!(file_names(&tmp.path)?, ["btcusdt_2026-12-24_00.parquet"]);
        wait_until("active_file should show the sealed name", || {
            tel.active_file() == first.display().to_string()
        })?;

        assert!(handle.try_record(sample(3)));
        handle.shutdown()?;
        assert_eq!(tel.sealed_rows(), 3);
        assert_eq!(
            row_count(&tmp.path.join("btcusdt_2026-12-24_00_part02.parquet"))?,
            1
        );
        Ok(())
    }

    #[test]
    fn batches_reach_the_encoder_only_when_a_threshold_is_met()
    -> Result<(), Box<dyn std::error::Error>> {
        // No threshold reached: neither a record nor a tick may write.
        let tmp = TempTestDir::new("thresholds")?;
        let handle = StorageHandle::spawn(idle_config(&tmp.path))?;
        let tel = Arc::clone(handle.telemetry());
        assert_eq!(tel.active_file(), "NONE");
        assert!(handle.try_record(sample(1)));
        handle.try_tick();
        assert!(handle.try_record(sample(2)));
        wait_until("the file should be opened", || {
            tel.active_file().ends_with("_00.parquet.tmp")
        })?;
        thread::sleep(Duration::from_millis(100));
        assert_eq!((tel.written_rows(), tel.sealed_rows()), (0, 0));
        handle.shutdown()?;
        assert_eq!((tel.written_rows(), tel.sealed_rows()), (2, 2));

        // Row threshold.
        let tmp = TempTestDir::new("threshold_rows")?;
        let mut cfg = idle_config(&tmp.path);
        cfg.batch_max_rows = 2;
        let handle = StorageHandle::spawn(cfg)?;
        for id in 1..=3 {
            assert!(handle.try_record(sample(id)));
        }
        let tel = Arc::clone(handle.telemetry());
        wait_until("the row threshold should write", || tel.written_rows() == 2)?;
        handle.shutdown()?;

        // Time threshold: first with a record, then with a tick only.
        let tmp = TempTestDir::new("threshold_age")?;
        let mut cfg = idle_config(&tmp.path);
        cfg.batch_max_age = Duration::ZERO;
        let handle = StorageHandle::spawn(cfg)?;
        assert!(handle.try_record(sample(1)));
        let tel = Arc::clone(handle.telemetry());
        wait_until("the time threshold should write on a record", || {
            tel.written_rows() == 1
        })?;
        handle.shutdown()?;

        let tmp = TempTestDir::new("threshold_tick")?;
        let mut cfg = idle_config(&tmp.path);
        cfg.batch_max_age = Duration::from_millis(300);
        let handle = StorageHandle::spawn(cfg)?;
        assert!(handle.try_record(sample(1)));
        let tel = Arc::clone(handle.telemetry());
        wait_until("the time threshold should write on a tick", || {
            handle.try_tick();
            tel.written_rows() == 1
        })?;
        assert_eq!(tel.sealed_rows(), 0);
        handle.shutdown()?;
        Ok(())
    }

    #[test]
    fn startup_clears_orphaned_tmp_files_only() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("orphans")?;
        let write = |name: &str, body: &str| fs::write(tmp.path.join(name), body);
        write("btcusdt_2026-12-23_22.parquet.tmp", "")?;
        write("btcusdt_2026-12-23_23.parquet.tmp", "partial")?;
        write("btcusdt_2026-12-23_21.parquet", "sealed")?;
        write("ethusdt_2026-12-23_23.parquet.tmp", "other")?;
        write("btcusdt_2026-12-23_20.corrupt.1.tmp", "old")?;

        let handle = StorageHandle::spawn(idle_config(&tmp.path))?;
        assert_eq!(handle.orphaned_tmp_files(), 2);
        assert!(handle.try_record(sample(1)));
        handle.shutdown()?;

        let names = file_names(&tmp.path)?;
        let quarantined: Vec<&String> = names
            .iter()
            .filter(|n| n.starts_with("btcusdt_2026-12-23_23.corrupt.") && n.ends_with(".tmp"))
            .collect();
        assert_eq!(quarantined.len(), 1);
        assert_eq!(
            fs::read_to_string(tmp.path.join(quarantined[0]))?,
            "partial"
        );
        let mut rest: Vec<&str> = names.iter().map(String::as_str).collect();
        rest.retain(|n| n != quarantined[0]);
        assert_eq!(
            rest,
            [
                "btcusdt_2026-12-23_20.corrupt.1.tmp",
                "btcusdt_2026-12-23_21.parquet",
                "btcusdt_2026-12-24_00.parquet",
                "ethusdt_2026-12-23_23.parquet.tmp",
            ]
        );
        Ok(())
    }

    #[test]
    fn second_engine_on_same_folder_is_refused() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("lock")?;
        let first = StorageHandle::spawn(idle_config(&tmp.path))?;
        assert!(first.try_record(sample(1)));
        let tel = Arc::clone(first.telemetry());
        wait_until("the first file should be opened", || {
            tel.active_file() != "NONE"
        })?;

        let refused = StorageHandle::spawn(idle_config(&tmp.path)).err();
        assert!(matches!(refused, Some(StorageError::AlreadyRunning(dir)) if dir == tmp.path));
        // The refused engine must not touch the running engine's open file.
        assert_eq!(
            file_names(&tmp.path)?,
            ["btcusdt_2026-12-24_00.parquet.tmp"]
        );

        // An engine that shuts down releases the lock.
        first.shutdown()?;
        StorageHandle::spawn(idle_config(&tmp.path))?.shutdown()?;
        assert_eq!(
            row_count(&tmp.path.join("btcusdt_2026-12-24_00.parquet"))?,
            1
        );
        Ok(())
    }

    #[test]
    fn unopenable_part_is_an_error_not_an_endless_search() -> Result<(), Box<dyn std::error::Error>>
    {
        let tmp = TempTestDir::new("unopenable")?;
        let err = create_next_part(&tmp.path, "missing_folder/btcusdt", "2026-12-24_00").err();
        assert!(matches!(err, Some(StorageError::Io(e)) if e.kind() == ErrorKind::NotFound));
        Ok(())
    }

    // /dev/full rejects every write with ENOSPC; /dev/null rejects fsync with EINVAL.
    #[cfg(target_os = "linux")]
    #[test]
    fn failed_footer_or_fsync_never_yields_a_parquet_name() -> Result<(), Box<dyn std::error::Error>>
    {
        for device in ["/dev/full", "/dev/null"] {
            let tmp = TempTestDir::new("seal_failure")?;
            let tmp_path = tmp.path.join("x.parquet.tmp");
            let final_path = tmp.path.join("x.parquet");
            fs::write(&tmp_path, "partial")?;

            let schema = book_arrow_schema();
            let mut buffer = ColumnarBatchBuffer::with_capacity(1);
            buffer.push(&sample(1));
            let file = File::options().write(true).open(device)?;
            let mut writer = PartWriter {
                hour_key: String::new(),
                tmp_path: tmp_path.clone(),
                final_path: final_path.clone(),
                writer: ArrowWriter::try_new(BufWriter::new(file), Arc::clone(&schema), None)?,
                rows: 0,
                opened_at: Instant::now(),
            };
            writer.write_batch(&buffer.build_and_clear(&schema)?)?;

            assert!(writer.close_and_seal().is_err(), "{device}");
            assert!(tmp_path.exists(), "{device}");
            assert!(!final_path.exists(), "{device}");
        }
        Ok(())
    }

    #[test]
    fn dead_writer_is_reported_with_its_error() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempTestDir::new("dead_writer")?;
        let dir = tmp.path.join("data");
        let handle = StorageHandle::spawn(idle_config(&dir))?;
        assert!(!handle.is_writer_dead());

        // With a file in place of the folder, the writer fails on the first record.
        fs::remove_dir_all(&dir)?;
        fs::write(&dir, "")?;
        assert!(handle.try_record(sample(1)));
        wait_until("the dead writer should be noticed", || {
            handle.is_writer_dead()
        })?;
        assert!(!handle.try_record(sample(2)));
        assert_eq!(handle.telemetry().dropped_records(), 1);

        let err = handle
            .shutdown()
            .err()
            .ok_or("shutdown should report the error")?;
        assert!(err.to_string().starts_with("disk I/O error: "), "{err}");
        Ok(())
    }
}
