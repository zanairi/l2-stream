//! Reads recorded Parquet files and checks that they are valid.
//!
//! `cargo run --release --example inspect_parquet -- [folder or file]` (default: `data`)

use std::env;
use std::error::Error;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, UInt64Array};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn inspect_file(path: &Path, out: &mut impl Write) -> Result<usize, Box<dyn Error>> {
    let mut raw =
        File::open(path).map_err(|e| format!("could not open {}: {e}", path.display()))?;
    let size_bytes = raw.metadata()?.len();
    if size_bytes < 8 {
        return Err(format!("file is too small ({size_bytes} bytes): {}", path.display()).into());
    }

    let mut head_magic = [0_u8; 4];
    let mut tail_magic = [0_u8; 4];
    raw.read_exact(&mut head_magic)?;
    raw.seek(SeekFrom::End(-4))?;
    raw.read_exact(&mut tail_magic)?;
    if &head_magic != b"PAR1" || &tail_magic != b"PAR1" {
        return Err(format!(
            "invalid Parquet PAR1 signature (head={head_magic:?}, tail={tail_magic:?}): {}",
            path.display()
        )
        .into());
    }

    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let num_row_groups = builder.metadata().num_row_groups();
    let num_cols = builder.schema().fields().len();
    let reader = builder.build()?;

    let mut total_rows: usize = 0;
    let mut first_sample: Option<String> = None;
    let mut last_sample: Option<String> = None;

    for batch_res in reader {
        let batch: RecordBatch = batch_res?;
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }

        let ts_ms = batch
            .column_by_name("exchange_event_ts_ms")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("exchange_event_ts_ms column is missing or has the wrong type")?;
        let u_id = batch
            .column_by_name("final_update_id")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or("final_update_id column is missing or has the wrong type")?;
        let epoch = batch
            .column_by_name("resync_epoch")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or("resync_epoch column is missing or has the wrong type")?;
        let bid = batch
            .column_by_name("best_bid")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("best_bid column is missing or has the wrong type")?;
        let ask = batch
            .column_by_name("best_ask")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("best_ask column is missing or has the wrong type")?;
        let spr = batch
            .column_by_name("spread")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("spread column is missing or has the wrong type")?;
        let imb = batch
            .column_by_name("imbalance_5")
            .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
            .ok_or("imbalance_5 column is missing or has the wrong type")?;
        let ofi = batch
            .column_by_name("ofi")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or("ofi column is missing or has the wrong type")?;
        let lat = batch
            .column_by_name("internal_latency_us")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or("internal_latency_us column is missing or has the wrong type")?;

        for idx in 0..rows {
            let b = bid.value(idx);
            let a = ask.value(idx);
            let s = spr.value(idx);
            if b <= 0 || a <= b || s != a - b {
                return Err(format!(
                    "inconsistent book ({}, row {}): bid={b}, ask={a}, spread={s}",
                    path.display(),
                    total_rows + idx
                )
                .into());
            }
        }

        let fmt_row = |idx: usize| -> String {
            let imb_str = if imb.is_null(idx) {
                "NULL".to_string()
            } else {
                format!("{:+.3}", imb.value(idx))
            };
            format!(
                "ts_ms={} u={} epoch={} best_bid={} best_ask={} spread={} imb5={} ofi={} lat_us={}",
                ts_ms.value(idx),
                u_id.value(idx),
                epoch.value(idx),
                bid.value(idx),
                ask.value(idx),
                spr.value(idx),
                imb_str,
                ofi.value(idx),
                lat.value(idx)
            )
        };

        if first_sample.is_none() {
            first_sample = Some(fmt_row(0));
        }
        last_sample = Some(fmt_row(rows - 1));
        total_rows += rows;
    }

    writeln!(
        out,
        "[OK] {} | size={}B | row_groups={} | columns={} | rows={}",
        path.display(),
        size_bytes,
        num_row_groups,
        num_cols,
        total_rows
    )?;
    if let Some(first) = first_sample {
        writeln!(out, "     first row -> {first}")?;
    }
    if let Some(last) = last_sample {
        writeln!(out, "     last row  -> {last}")?;
    }

    Ok(total_rows)
}

fn main() -> Result<(), Box<dyn Error>> {
    let target = env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("data"));

    let mut parquet_files = Vec::new();
    let mut tmp_files = Vec::new();

    if target.is_dir() {
        for entry in fs::read_dir(&target)? {
            let path = entry?.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if name.ends_with(".parquet") {
                parquet_files.push(path);
            } else if name.ends_with(".tmp") {
                tmp_files.push(path);
            }
        }
    } else {
        parquet_files.push(target);
    }

    parquet_files.sort();
    tmp_files.sort();

    // println! panics on a closed pipe (`| head`); writeln! returns the error instead.
    let mut out = std::io::stdout().lock();
    for file in &tmp_files {
        writeln!(
            out,
            "[SKIPPED] {} | not sealed: still being written, or left over from an abrupt end",
            file.display()
        )?;
    }
    if parquet_files.is_empty() {
        return Err("no .parquet files to check".into());
    }

    let mut grand_total = 0_usize;
    for file in &parquet_files {
        grand_total += inspect_file(file, &mut out)?;
    }
    writeln!(
        out,
        "\n[ALL VALID] files checked={}, .tmp files skipped={}, rows read={grand_total}",
        parquet_files.len(),
        tmp_files.len()
    )?;
    Ok(())
}
