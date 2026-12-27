# Connection cut test: PASSED

2026-12-27T06:22:57Z to 2026-12-27T06:27:58Z, engine at commit `b504a5e` in Docker, 11th Gen Intel(R) Core(TM) i5-1135G7 @ 2.40GHz, Linux 6.18.58.1-microsoft-standard-WSL2.

## Connection broken off, network stays up

| Check | Result | Measured |
| :--- | :--- | :--- |
| The cut was real | pass | connection aborted |
| Every cut ended the session, and nothing else did | pass | breaks: 2, expected: 2 |
| Noticed at most 1 s after the cut | pass | 0.0 s, 0.0 s |
| Old book no longer shown after that | pass | 0 times shown |
| Waits between attempts follow 1, 2, 4 … 30 s | pass | 1; 1 s |
| No packet missing, extra or out of order inside a session | pass | 0 missing, 0 extra, 2,824 rows |
| Rows match the book rebuilt from raw packets | pass | 0 differences |
| Rows match the exchange's own numbers in every session | pass | 0 differences, compared 19 + 14 + 52 times |
| Stopped cleanly with every row stored | pass | exit code 0, 0 dropped, 2,824 of 2,824 rows in files |

| Break | Reason given by the engine | Back online to recording again | Time without rows | Packets not recorded |
| :--- | :--- | :--- | :--- | :--- |
| 1 | WebSocket read error: IO error: Software caused connection abort (os error 103) | 2.38 s | 2.45 s | 23 |
| 2 | WebSocket read error: IO error: Software caused connection abort (os error 103) | 2.26 s | 2.34 s | 22 |

## All traffic lost for 5 s, connection survives

| Check | Result | Measured |
| :--- | :--- | :--- |
| The cut was real | pass | 0 packets arrived during it |
| Kept the connection | pass | breaks: 0, expected: 0 |
| No packet missing, extra or out of order inside a session | pass | 0 missing, 0 extra, 2,864 rows |
| Rows match the book rebuilt from raw packets | pass | 0 differences |
| Rows match the exchange's own numbers in every session | pass | 0 differences, compared 86 times |
| Stopped cleanly with every row stored | pass | exit code 0, 0 dropped, 2,864 of 2,864 rows in files |

## Network gone for 30 s

| Check | Result | Measured |
| :--- | :--- | :--- |
| The cut was real | pass | 0 packets arrived during it |
| Every cut ended the session, and nothing else did | pass | breaks: 2, expected: 2 |
| Noticed after 15 s without data | pass | 15.0 s, 15.0 s |
| Old book no longer shown after that | pass | 0 times shown |
| Waits between attempts follow 1, 2, 4 … 30 s | pass | 1, 2, 4, 8, 16; 1, 2, 4, 8, 16 s |
| No packet missing, extra or out of order inside a session | pass | 0 missing, 0 extra, 1,933 rows |
| Rows match the book rebuilt from raw packets | pass | 0 differences |
| Rows match the exchange's own numbers in every session | pass | 0 differences, compared 19 + 14 + 28 times |
| Stopped cleanly with every row stored | pass | exit code 0, 0 dropped, 1,933 of 1,933 rows in files |

| Break | Reason given by the engine | Back online to recording again | Time without rows | Packets not recorded |
| :--- | :--- | :--- | :--- | :--- |
| 1 | no depth packet for 15s (read timeout) | 17.13 s | 47.33 s | 463 |
| 2 | no depth packet for 15s (read timeout) | 17.17 s | 47.32 s | 463 |

## Network gone for 150 s

| Check | Result | Measured |
| :--- | :--- | :--- |
| The cut was real | pass | 0 packets arrived during it |
| Every cut ended the session, and nothing else did | pass | breaks: 1, expected: 1 |
| Noticed after 15 s without data | pass | 15.0 s |
| Old book no longer shown after that | pass | 0 times shown |
| Waits between attempts follow 1, 2, 4 … 30 s | pass | 1, 2, 4, 8, 16, 30, 30, 30, 30 s |
| No packet missing, extra or out of order inside a session | pass | 0 missing, 0 extra, 1,213 rows |
| Rows match the book rebuilt from raw packets | pass | 0 differences |
| Rows match the exchange's own numbers in every session | pass | 0 differences, compared 19 + 22 times |
| Stopped cleanly with every row stored | pass | exit code 0, 0 dropped, 1,213 of 1,213 rows in files |

| Break | Reason given by the engine | Back online to recording again | Time without rows | Packets not recorded |
| :--- | :--- | :--- | :--- | :--- |
| 1 | no depth packet for 15s (read timeout) | 17.26 s | 167.49 s | 1641 |
