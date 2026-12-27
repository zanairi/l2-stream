# L2 Order Book Recorder

A Rust program that follows the live Binance Futures BTCUSDT order book, keeps a copy of it in memory
and records the top 5 levels to disk after every update.

An order book is the list of waiting buy and sell orders, sorted by price. "L2" is the version that
shows the total amount at each price level. The exchange does not keep sending the whole book. About
10 times per second it sends only the levels that changed. If a single one of those packets is missed,
the local copy is wrong from then on, and nothing about it looks wrong. This project focuses on
noticing when that happens and recovering from it.

**How missing data is handled:** the engine checks that each packet continues where the previous one
ended. If there is a gap, it discards the book and rebuilds it instead of carrying on with a wrong one.
Data sent while the connection is down is not recovered. The break can be seen in the recording,
because the `resync_epoch` column changes.

**Status:** the longest live run checked against the exchange's raw data so far is 2 hours
([results](#live-comparison)), and recovery was tested by cutting the live connection on purpose
([results](#connection-cuts)). The engine has not been tested over days of continuous use yet. A 48-hour
test comes next, and its results will be added here very soon.

## What it does

- Applies the exchange's updates in order and checks for lost, out-of-order and malformed packets.
- Reconnects on its own when the connection drops, and respects the exchange's request limits.
- On every update, computes the spread, the buy/sell balance of the top 5 levels and the order flow
  imbalance (OFI).
- Writes the results to Parquet files that Python, DuckDB and Polars can read directly.
- Measures its own processing time.
- Writes the records it still holds to disk when it is stopped normally.

It does not trade and needs no account or API key. It only reads public market data.

## Getting started

You need Rust 1.89 or newer ([install](https://rustup.rs)).

```bash
git clone https://github.com/zanairi/l2-stream.git
cd l2-stream
cargo run --release
```

Press `Ctrl+C` to stop. Recordings go to the `data/` folder. To use another folder:

```bash
L2_DATA_DIR=/path/to/folder cargo run --release
```

While running, it prints a summary every second and a health line every minute:

```text
[SYNCED] Mid: 49290.95  | Spr: 0.10  | Imb(5): +0.33  | OFI(1s/last): -0.764 / +0.205 | p50/95/99: 71/219/492µs   | Pkt: 307
[HEALTH] uptime_s=60 sessions=1 ... written_rows=531 sealed_rows=0 dropped_records=0 ...
```

| Field | Meaning |
| :--- | :--- |
| `Mid`, `Spr` | Midpoint between the best bid and best ask, and the gap between them (USDT) |
| `Imb(5)` | Balance of the top 5 levels: `+1` is all buyers, `-1` is all sellers |
| `OFI` | Net order flow at the best prices (BTC), over the last second and for the last packet; positive means buying pressure |
| `p50/95/99` | Processing time of the last 1,000 packets: 50%, 95% and 99% of them took no longer than this |
| `Pkt` | Number of packets measured so far |
| `written_rows`, `sealed_rows` | Rows handed to the file writer, and rows stored in finished files |
| `dropped_records` | Records discarded because the disk could not keep up; should stay at `0` |

`sealed_rows` stays at `0` for the first 5 minutes because a file is only finished every 5 minutes.

### With Docker

```bash
docker compose up -d --build
docker compose logs -f
docker compose stop
```

The container runs without root privileges, as user 1000, and writes to `./data`. If your user ID is
different (check with `id -u`):

```bash
L2_UID=$(id -u) L2_GID=$(id -g) docker compose up -d --build
```

## Recorded data

Each packet becomes one row. Prices and amounts are stored as whole numbers to avoid rounding errors:
divide prices by 100 and amounts by 1,000 to get the real values.

| Column | Description |
| :--- | :--- |
| `exchange_event_ts_ms` | When the exchange created the packet (Unix time, milliseconds) |
| `local_recv_ts_us` | When the packet reached this computer (Unix time, microseconds) |
| `final_update_id` | Last update number contained in the packet |
| `resync_epoch` | Identifies one unbroken session; a new value means there was a break |
| `best_bid`, `best_ask`, `spread` | Best buy price, best sell price and their difference (÷100) |
| `imbalance_5` | Balance of the top 5 levels, from `-1` to `+1` |
| `ofi` | Net order flow since the previous packet (÷1,000) |
| `internal_latency_us` | Time spent processing the packet (microseconds) |
| `bid_p1..5`, `bid_q1..5` | Price and amount of the top 5 buy levels |
| `ask_p1..5`, `ask_q1..5` | Price and amount of the top 5 sell levels |

File names contain the UTC hour: `btcusdt_2026-12-27_02.parquet`, followed by
`btcusdt_2026-12-27_02_part02.parquet` and so on within the same hour. The 2-hour test run
took 3.5 MB, which comes to about 42 MB per day.

Reading the files with Python:

```python
import polars as pl

df = pl.read_parquet("data/*.parquet").with_columns(
    pl.from_epoch("exchange_event_ts_ms", time_unit="ms").alias("time"),
    pl.col("best_bid", "best_ask", "spread") / 100,
    pl.col("bid_q1", "ask_q1", "ofi") / 1000,
)
print(df.select("time", "best_bid", "best_ask", "imbalance_5", "ofi"))
```

A small tool checks that the recorded files are valid:

```bash
cargo run --release --example inspect_parquet
```

## How it works

```mermaid
flowchart LR
    A[Binance<br>live stream] --> B[Sequence check]
    S[Binance<br>full book] --> B
    B --> C[Book in memory]
    C --> D[Metrics]
    D --> E[Queue]
    E --> F[Writer]
    F --> G[(Parquet)]
    B -. error .-> R[Discard the book,<br>reconnect]
    R -.-> A
```

1. **Connect and buffer.** The engine first connects to the live stream and holds on to the incoming
   packets. Only then does it ask for the full book. The other way around, packets arriving between the
   two steps would be lost.
2. **Merge.** Packets already included in the full book are skipped; the rest are applied in order.
3. **Check.** For every packet, the update numbers must follow on from the previous packet, and the best
   bid must be below the best ask. If either check fails, the book is discarded and the engine goes back
   to step 1.
4. **Measure and record.** The metrics are computed and the row is placed in a queue. A separate thread
   writes to disk, so a slow disk does not hold up the live stream.

Main design decisions:

- **Prices are whole numbers, not decimals.** Floating-point numbers introduce tiny errors (`0.1 + 0.2`
  is not exactly `0.3`), which could make one price look like two different levels. Whole numbers avoid
  that.
- **A file is finished every 5 minutes.** A Parquet file cannot be read until it is finished. Short
  files limit what a sudden crash can lose to about the last 5 minutes.
- **Unfinished files are easy to tell apart.** A file is written with a `.tmp` name and renamed to
  `.parquet` only after its contents have been written to disk.

## When something goes wrong

| Situation | What the engine does |
| :--- | :--- |
| Lost packet, malformed data or inconsistent book | Discards the book, reconnects and rebuilds it |
| Connection drops | Retries after 1, 2, 4 … up to 30 seconds |
| Connected, but no data for 15 seconds | Stops showing the outdated book and reconnects |
| Exchange reports too many requests (HTTP 429/418) | Waits as long as the exchange asks (at most 5 minutes for 429) |
| `Ctrl+C` or `docker stop` | Writes the remaining records and exits with code `0` |
| Disk full or folder not writable | Prints the error and exits with code `1` instead of running without recording |
| Process is killed | Loses up to about the last 5 minutes; files finished before that are kept |
| A second engine is started on the same folder | The second one refuses to start and says why |

The two connection rows were tried on the live exchange ([results](#connection-cuts)). Lost packets,
malformed data and request limits were only tried against a fake exchange, because they cannot be caused
on purpose on the real one.

## Tests

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

There are 72 automated tests. Some of them connect the engine to a fake exchange running on the same
machine, to try out disconnects, malformed packets, silent connections and request limits without using
the internet.

### Live comparison

On 27 December 2026 the engine ran live for 2 hours. At the same time, a separate Python script recorded
the raw messages over its own connection. Every row the engine stored was then checked against them.

| Check | Result |
| :--- | :--- |
| Packets recorded | 70,562 |
| Missing or extra packets | 0 |
| Top 5 levels, balance and OFI, recomputed in Python for every row | 0 differences |
| Top 5 levels, against 1,359 full books fetched from the exchange during the run | 0 differences |
| Top 5 levels, against 4,401 matching messages of the exchange's own top 5 stream | 0 differences |
| Reconnects / dropped records | 0 / 0 |
| Processing time (p50 / p95 / p99 / max) | 85 / 226 / 515 / 2,219 µs |
| Memory use after the first minute | about 13 to 15 MB, not growing over the run |
| CPU use | 0.6% of one core |

During the run the price fell about 49 USDT below the lowest level of the full book fetched at the start.
The top 5 still matched the exchange there, in 517 of the 1,359 comparisons with a full book.

Times were measured on a laptop (WSL2) and do not include network delay. The connection never dropped
during these 2 hours, so recovery was tested separately, as described below.

The [full report](live_test/results/2026-12-27_2h/report.md) lists every check, and
[live_test](live_test/README.md) explains how to repeat both tests.

A 48-hour non-stop test has not been done yet; its results will be added here very soon.

### Connection cuts

On the same day the engine's connection to the live exchange was cut on purpose, 7 times in 4 different
ways, while the raw recorder stayed connected.

| What was cut | What the engine did | Not recorded |
| :--- | :--- | :--- |
| Connection broken off (2 times) | Noticed at once, reconnected after 1 s | 2.3 and 2.5 s |
| All traffic lost for 5 s (2 times) | Kept the connection; the delayed packets arrived and were recorded | nothing |
| Network gone for 30 s (2 times) | Noticed after 15 s without data, retried after 1, 2, 4, 8, 16 s | 47 s each time |
| Network gone for 150 s (once) | Noticed after 15 s without data, retry waits grew to 30 s and stayed there | 167 s |

- Every break is visible in the recording as a new `resync_epoch`. Within a session no packet was missing.
- After every reconnect the rows matched the exchange's own top 5 levels again, with 0 differences.
- The gap is longer than the outage itself. Once the network was back, it took about 17 s until the next
  attempt was due and recording continued. With waits of up to 30 s, it can take longer than that.

The [full report](live_test/results/2026-12-27_connection_cuts/report.md) lists every check.

## Project layout

| File | Purpose |
| :--- | :--- |
| `src/main.rs` | Connection, retries, shutdown and console output |
| `src/sync.rs` | Merging the full book with the live stream, sequence checks |
| `src/book.rs` | The order book in memory |
| `src/parser.rs` | Converting incoming text to exact whole numbers |
| `src/metrics.rs` | Balance, order flow and latency calculations |
| `src/storage.rs` | Parquet writer |
| `src/session_tests.rs` | Session tests against the fake exchange |
| `examples/inspect_parquet.rs` | Tool that checks recorded files |
| `live_test/` | Live tests against the exchange's raw data, and their results |

## Known limits

- **BTCUSDT only.** The symbol and its number of decimal places are fixed in the code.
- **Distant levels may be missing at first.** Binance does not provide the whole book, only the nearest
  1,000 levels on each side. Levels further away become known only when they change. If the price moves
  far in a short time, a level there that has not changed can be missing from the book.
- **Use the exchange's clock for analysis.** Files are split by this computer's clock. If that clock is
  off, a few rows around the hour can end up in the neighbouring file, so rely on
  `exchange_event_ts_ms`.
- **Changes inside a packet are not visible.** The exchange groups changes into one packet every
  100 milliseconds.
- **A real power cut has not been tested.** File contents are flushed to disk before a file is renamed,
  but crashes were only tried by killing the process.
- **Outside Docker, nothing restarts the engine.** After a disk error the process exits. Docker starts
  it again; `cargo run` does not.

## License

[MIT](LICENSE)
