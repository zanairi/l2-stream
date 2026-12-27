# Live test: PASSED

2026-12-27T04:12:17Z to 2026-12-27T06:12:19Z, engine at commit `b504a5e`, 11th Gen Intel(R) Core(TM) i5-1135G7 @ 2.40GHz, Linux 6.18.58.1-microsoft-standard-WSL2.

| Check | Result | Measured |
| :--- | :--- | :--- |
| Ran for the whole planned time | pass | 120.0 of 120 minutes |
| Stopped cleanly | pass | exit code 0 |
| The raw recording covers every row | pass | 70,562 of 70,562 rows |
| No packet missing or extra | pass | 0 missing, 0 extra |
| Rows in order, none twice | pass | 70,562 rows |
| Each row follows directly on the one before it | pass | 0 differences in 70,561 |
| Exchange time stored correctly | pass | 0 differences in 70,562 |
| Top 5 levels and spread, recomputed from raw packets | pass | 0 differences in 70,562 |
| Balance, recomputed from raw packets | pass | 0 differences in 70,562 |
| OFI, recomputed from raw packets | pass | 0 differences in 70,561 |
| Top 5 levels, against the exchange's own top 5 stream | pass | 0 differences in 4,401 |
| Top 5 levels, against fresh full books from the exchange | pass | 0 differences in 1,359 |
| No record dropped | pass | 0 dropped |
| Every row the engine counted is in the files | pass | 70562 written, 70562 sealed, 70562 read back |
| All files valid and finished | pass | 25 files, 0 unfinished |

Measured, with no pass or fail limit:

| Measurement | Value |
| :--- | :--- |
| Reconnects | 0 |
| Packets sent by the exchange during reconnects (not recorded) | 0 |
| Processing time p50 / p95 / p99 / p99.9 / max | 85 / 226 / 515 / 829 / 2219 µs |
| Memory (MB) | minute 1: 13.4, minute 10: 14.2, minute 30: 14.6, minute 60: 13.3, minute 90: 13.3, end: 13.2, peak: 14.6 |
| CPU | 0.56% of one core |
| Threads / open files (highest) | 11 / 13 |
| Parquet files | 25 files, 3.53 MB |
| Longest time between two packets | 108 ms |
| Price range during the run | 199.9 USDT |
| Time from the stop signal to exit | 0.117 s |
| Longest time between two resource samples (normally 10 s) | 10.1 s |
