# Live tests

Two tests that run the engine on the live market and check every row it stored against data recorded
separately: `run.py` lets it run undisturbed for a set time, `cuts.py` cuts its connection on purpose.

## How the rows are checked

A Python script (`record.py`) opens its own connection to the exchange and saves the raw messages.
When the time is up, the engine is stopped and `compare.py` checks its files in three ways:

1. **Packets.** The engine must have stored the same packets, each following directly on the one before.
2. **Recomputed.** The script rebuilds the order book from the raw packets and recomputes the top 5
   levels, spread, balance and OFI of every row.
3. **Against the exchange's own numbers.** Both the engine and the script start from one full book, so
   both could make the same mistake later on. To catch that, the engine's rows are also compared with a
   full book fetched every 5 seconds and with the top 5 levels the exchange publishes itself.

What counts as a pass is fixed in `compare.py` before the run: a single difference fails the test.
Reconnects do not fail it, because connections do drop; they are counted and listed.

## Running it

Linux only, since memory and CPU use are read from `/proc`.

```bash
python3 -m venv live_test/.venv
live_test/.venv/bin/pip install -r live_test/requirements.txt
live_test/.venv/bin/python live_test/run.py --minutes 120
```

The computer must stay awake. Output goes to `data/live-test/<start time>/`: `report.md` is the result,
`summary.json` the same with more detail.

## Cutting the connection

```bash
live_test/.venv/bin/python live_test/cuts.py
```

This takes about 5 minutes and needs Docker. Four engines run at the same time, each in its own container
and network, and each is cut off in a different way: the connection is broken off, all traffic is lost
for 5 seconds, or the network is removed for 30 or 150 seconds. The recorder stays online, so what the
exchange sent during the cut is known.

Besides the checks above, it verifies that the cut was real, that the engine noticed it in time, that it
did not go on showing the old book, that the waits between attempts are as documented, and that every
break is visible in the recording. The containers and networks are removed afterwards; the two images
`l2-stream-live-test` and `l2-stream-live-test-cutter` stay.

## Results

| Date | Test | Result |
| :--- | :--- | :--- |
| 27 December 2026 | 2 hours, undisturbed | [passed](results/2026-12-27_2h/report.md) |
| 27 December 2026 | 5 minutes, 7 connection cuts | [passed](results/2026-12-27_connection_cuts/report.md) |

## What it does not show

- In `run.py` the recorder uses the same network as the engine, so an outage there affects both.
- The exchange's own numbers can only be compared where they describe exactly the same moment as a row.
- Lost packets, malformed data and request limits cannot be caused on purpose on the real exchange. They
  are covered only by the automated tests, which use a fake one.
