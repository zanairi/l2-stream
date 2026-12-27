"""Compares the engine's Parquet files with the raw data recorded next to it.

usage: compare.py RUN_FOLDER   (writes summary.json and report.md there; exit code 1 if a check fails)

The engine's rows are checked in three independent ways:
  1. packets  the same packets must be there, each following directly on the one before it
  2. replay   this script rebuilds the book from the raw packets and recomputes every column
  3. exchange the engine's top 5 must equal the top 5 that the exchange itself published. This one
              matters because a replay starts from one full book, just like the engine, so both could
              share the same mistake; the exchange's own numbers cannot.
"""

import csv
import heapq
import json
import re
import statistics
import sys
from collections import Counter, deque
from pathlib import Path

import pyarrow.parquet as pq

LEVELS = 5
# How many recent packets to keep for matching a fresh REST book, which may arrive a bit late.
RECENT_PACKETS = 600


def fixed(text, decimals):
    """ "45062.70" -> 4506270, without going through floating point."""
    whole, _, frac = text.partition(".")
    if frac[decimals:].strip("0"):
        raise ValueError(f"more than {decimals} decimals: {text}")
    return int(whole) * 10**decimals + int(frac[:decimals].ljust(decimals, "0") or 0)


def levels(raw):
    return [(fixed(p, 2), fixed(q, 3)) for p, q in raw]


class Book:
    def __init__(self, msg, bids="bids", asks="asks"):
        self.bids = dict(levels(msg[bids]))
        self.asks = dict(levels(msg[asks]))

    def apply(self, packet):
        for side, changes in ((self.bids, packet["b"]), (self.asks, packet["a"])):
            for price, qty in levels(changes):
                if qty == 0:
                    side.pop(price, None)
                else:
                    side[price] = qty

    def top(self):
        bids = heapq.nlargest(LEVELS, self.bids)
        asks = heapq.nsmallest(LEVELS, self.asks)
        return [(p, self.bids[p]) for p in bids], [(p, self.asks[p]) for p in asks]


def order_flow(prev, cur):
    """Order flow imbalance between two (best bid, best ask) pairs of (price, amount)."""
    (pb, pbq), (pa, paq) = prev
    (cb, cbq), (ca, caq) = cur
    bid = cbq if cb > pb else -pbq if cb < pb else cbq - pbq
    ask = caq if ca < pa else -paq if ca > pa else caq - paq
    return bid - ask


class Rows:
    """The engine's rows in file order, plus a lookup by update id."""

    def __init__(self, folder):
        self.files = sorted(folder.glob("*.parquet"))
        self.unfinished = len(list(folder.glob("*.tmp")))
        self.bytes = sum(f.stat().st_size for f in self.files)
        columns = {}
        for f in self.files:
            for name, values in pq.read_table(f).to_pydict().items():
                columns.setdefault(name, []).extend(values)
        if not columns:
            sys.exit(f"no finished Parquet files in {folder}")
        self.col = columns
        self.ids = columns["final_update_id"]
        self.at = {u: i for i, u in enumerate(self.ids)}

    def top(self, i):
        c = self.col
        return tuple(
            [(c[f"{side}_p{n}"][i], c[f"{side}_q{n}"][i]) for n in range(1, LEVELS + 1)]
            for side in ("bid", "ask")
        )


class Tally:
    """Counts comparisons and differences, and keeps the first few differences as examples."""

    def __init__(self):
        self.compared = self.different = 0
        self.examples = []

    def add(self, same, *example):
        self.compared += 1
        if not same:
            self.different += 1
            if len(self.examples) < 5:
                self.examples.append([str(e) for e in example])

    def as_dict(self):
        return vars(self)


def read_raw(path):
    with open(path, encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                sys.exit(f"{path}: line {number} is damaged")
            yield record["kind"], record["conn"], record["msg"]


def compare_with_raw(rows, raw_path):
    replay, imbalance, flow = Tally(), Tally(), Tally()
    exchange_stream, exchange_rest = Tally(), Tally()
    event_time, chain, first_flow = Tally(), Tally(), Tally()
    exchange_by_session = Counter()
    raw_ids, coverage, raw_gaps = [], [], 0

    recent = deque(maxlen=RECENT_PACKETS)
    pending_rest, unmatched_rest = [], 0
    conn = book = prev_best = last_u = None
    waiting = []

    def check_rest(msg, packet):
        """A fresh book plus the packet that contains its update id is the exact book at that packet."""
        i = rows.at.get(packet["u"])
        if i is not None:
            fresh = Book(msg)
            fresh.apply(packet)
            exchange_rest.add(rows.top(i) == fresh.top(), packet["u"], rows.top(i), fresh.top())
            exchange_by_session[rows.col["resync_epoch"][i]] += 1

    def replay_packet(packet):
        nonlocal prev_best
        book.apply(packet)
        bids, asks = book.top()
        best = (bids[0], asks[0])
        i = rows.at.get(packet["u"])
        if i is not None:
            c = rows.col
            same = (
                rows.top(i) == (bids, asks)
                and c["best_bid"][i] == bids[0][0]
                and c["best_ask"][i] == asks[0][0]
                and c["spread"][i] == asks[0][0] - bids[0][0]
            )
            replay.add(same, packet["u"], rows.top(i), (bids, asks))
            b, a = sum(q for _, q in bids), sum(q for _, q in asks)
            expected = (b - a) / (b + a)
            got = c["imbalance_5"][i]
            imbalance.add(got is not None and abs(got - expected) < 1e-12, packet["u"], got, expected)
            same_session = i > 0 and c["resync_epoch"][i] == c["resync_epoch"][i - 1]
            if prev_best:
                expected = order_flow(prev_best, best)
                if same_session:
                    flow.add(c["ofi"][i] == expected, packet["u"], c["ofi"][i], expected)
                else:
                    # The first row of a session is compared with the full book just fetched, or is 0
                    # if there was nothing to compare with. It must never span the break.
                    first_flow.add(c["ofi"][i] in (0, expected), packet["u"], c["ofi"][i], expected)
        prev_best = best

    for kind, number, msg in read_raw(raw_path):
        if kind == "rest":
            pending_rest.append(msg)
        elif kind == "base":
            if number == conn:
                book, base_id = Book(msg), msg["lastUpdateId"]
                for packet in waiting:
                    if packet["u"] >= base_id:
                        replay_packet(packet)
                waiting = []
        elif msg["stream"].endswith("@depth5@100ms"):
            data = msg["data"]
            i = rows.at.get(data["u"])
            if i is not None:
                published = (levels(data["b"]), levels(data["a"]))
                exchange_stream.add(rows.top(i) == published, data["u"], rows.top(i), published)
                exchange_by_session[rows.col["resync_epoch"][i]] += 1
        else:
            packet = msg["data"]
            if number != conn:  # the recorder itself reconnected
                conn, book, prev_best, waiting = number, None, None, []
                recent.clear()
                coverage.append([packet["u"], packet["u"]])
            elif packet["pu"] != last_u:
                raw_gaps += 1
            last_u = coverage[-1][1] = packet["u"]
            raw_ids.append(last_u)
            recent.append(packet)

            i = rows.at.get(last_u)
            if i is not None:
                event_time.add(rows.col["exchange_event_ts_ms"][i] == packet["E"], last_u)
                if i > 0 and rows.col["resync_epoch"][i] == rows.col["resync_epoch"][i - 1]:
                    chain.add(rows.ids[i - 1] == packet["pu"], last_u, rows.ids[i - 1], packet["pu"])
            if book is None:
                waiting.append(packet)
            elif packet["u"] >= base_id:
                replay_packet(packet)

        if pending_rest and recent:
            still_pending = []
            for msg in pending_rest:
                update_id = msg["lastUpdateId"]
                if update_id > recent[-1]["u"]:
                    still_pending.append(msg)
                    continue
                packet = next((p for p in recent if p["pu"] < update_id <= p["u"]), None)
                if packet:
                    check_rest(msg, packet)
                else:
                    unmatched_rest += 1
            pending_rest = still_pending

    # Packets inside a session must all be there; packets between two sessions are the visible break.
    epochs = rows.col["resync_epoch"]
    sessions = []
    for u, epoch in zip(rows.ids, epochs):
        if not sessions or sessions[-1][0] != epoch:
            sessions.append([epoch, u, u])
        sessions[-1][2] = u
    missing = during_breaks = 0
    for u in set(raw_ids) - rows.at.keys():
        if any(first < u < last for _, first, last in sessions):
            missing += 1
        elif sessions[0][1] < u < sessions[-1][2]:
            during_breaks += 1
    covered = [u for u in rows.ids if any(first <= u <= last for first, last in coverage)]
    extra = len(set(covered) - set(raw_ids))

    return {
        "sessions": len(sessions),
        "raw_packets": len(raw_ids),
        "raw_recorder_connections": len(coverage),
        "raw_sequence_gaps": raw_gaps,
        "rows_covered_by_raw": len(covered),
        "missing_packets": missing,
        "extra_packets": extra,
        "packets_during_reconnects": during_breaks,
        "sequence_chain": chain.as_dict(),
        "event_time": event_time.as_dict(),
        "replay_book": replay.as_dict(),
        "replay_imbalance": imbalance.as_dict(),
        "replay_ofi": flow.as_dict(),
        "first_ofi_of_session": first_flow.as_dict(),
        "exchange_comparisons_per_session": [exchange_by_session[s[0]] for s in sessions],
        "exchange_top5_stream": exchange_stream.as_dict(),
        "exchange_rest_book": exchange_rest.as_dict(),
        "rest_books_outside_recording": unmatched_rest,
    }


def percentile(ordered, pct):
    """Nearest rank, the same definition the engine uses."""
    rank = -(-len(ordered) * pct // 100)
    return ordered[max(int(rank), 1) - 1]


def engine_counters(log_path):
    """The last [HEALTH] line, which the engine prints after it has stored everything."""
    health = [line for line in log_path.read_text().splitlines() if "[HEALTH]" in line]
    if not health:
        return {}
    return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)(?= |$)", health[-1])}


def resource_use(path):
    with open(path) as f:
        samples = [{k: float(v) for k, v in row.items()} for row in csv.DictReader(f)]
    first, last = samples[0], samples[-1]
    span = last["elapsed_s"]
    marks = sorted({m for m in (1, 10, 30, 60, 90) if m * 60 < span})
    memory = {}
    for minute in marks:
        near = min(samples, key=lambda s: abs(s["elapsed_s"] - minute * 60))
        memory[f"minute_{minute}"] = round(near["rss_kb"] / 1024, 1)
    memory["end"] = round(last["rss_kb"] / 1024, 1)
    # The kernel's own peak counter can go down again, so take the highest of all samples.
    memory["peak"] = round(max(s["peak_rss_kb"] for s in samples) / 1024, 1)
    return {
        "memory_mb": memory,
        "cpu_percent_of_one_core": round(
            100 * (last["cpu_s"] - first["cpu_s"]) / max(span - first["elapsed_s"], 1), 2
        ),
        "threads_max": int(max(s["threads"] for s in samples)),
        "open_files_max": int(max(s["open_files"] for s in samples)),
        # Normally about 10 s. Much more means that the computer was asleep or overloaded.
        "longest_sample_gap_s": round(
            max((b["unix_time"] - a["unix_time"] for a, b in zip(samples, samples[1:])), default=0), 1
        ),
    }


def main(run_dir):
    run = json.loads((run_dir / "run.json").read_text())
    rows = Rows(run_dir / "parquet")
    raw = compare_with_raw(rows, run_dir / "raw.jsonl")
    counters = engine_counters(run_dir / "engine.log")
    resources = resource_use(run_dir / "resources.csv")
    resyncs = [
        line for line in (run_dir / "engine.err").read_text().splitlines() if "[RESYNC]" in line
    ]

    c, count = rows.col, len(rows.ids)
    latency = sorted(c["internal_latency_us"])
    times = c["exchange_event_ts_ms"]
    engine = {
        "rows": count,
        "files": len(rows.files),
        "unfinished_files": rows.unfinished,
        "size_mb": round(rows.bytes / 1e6, 2),
        "recorded_minutes": round((times[-1] - times[0]) / 60_000, 2),
        "resyncs": resyncs,
        "counters": counters,
        "latency_us": {
            **{f"p{p}": percentile(latency, p) for p in (50, 95, 99, 99.9)},
            "max": latency[-1],
            "mean": round(statistics.fmean(latency), 1),
        },
        "longest_gap_between_packets_ms": max(b - a for a, b in zip(times, times[1:])),
        "price_range_usdt": (max(c["best_ask"]) - min(c["best_bid"])) / 100,
    }

    def no_difference(*names):
        return all(raw[n]["compared"] > 0 and raw[n]["different"] == 0 for n in names)

    def result(name):
        return f"{raw[name]['different']:,} differences in {raw[name]['compared']:,}"

    ids = rows.ids
    stored = [counters.get("written_rows"), counters.get("sealed_rows"), count]
    # (what is checked, passed, measured)
    checks = [
        (
            "Ran for the whole planned time",
            not run["engine_exited_early"] and run["ran_seconds"] >= run["planned_minutes"] * 60,
            f"{run['ran_seconds'] / 60:.1f} of {run['planned_minutes']:g} minutes",
        ),
        ("Stopped cleanly", run["exit_code"] == 0, f"exit code {run['exit_code']}"),
        (
            "The raw recording covers every row",
            raw["rows_covered_by_raw"] == count,
            f"{raw['rows_covered_by_raw']:,} of {count:,} rows",
        ),
        (
            "No packet missing or extra",
            raw["missing_packets"] == raw["extra_packets"] == 0,
            f"{raw['missing_packets']:,} missing, {raw['extra_packets']:,} extra",
        ),
        (
            "Rows in order, none twice",
            all(a < b for a, b in zip(ids, ids[1:])),
            f"{count:,} rows",
        ),
        (
            "Each row follows directly on the one before it",
            no_difference("sequence_chain"),
            result("sequence_chain"),
        ),
        ("Exchange time stored correctly", no_difference("event_time"), result("event_time")),
        (
            "Top 5 levels and spread, recomputed from raw packets",
            no_difference("replay_book"),
            result("replay_book"),
        ),
        (
            "Balance, recomputed from raw packets",
            no_difference("replay_imbalance"),
            result("replay_imbalance"),
        ),
        ("OFI, recomputed from raw packets", no_difference("replay_ofi"), result("replay_ofi")),
        (
            "Top 5 levels, against the exchange's own top 5 stream",
            no_difference("exchange_top5_stream"),
            result("exchange_top5_stream"),
        ),
        (
            "Top 5 levels, against fresh full books from the exchange",
            no_difference("exchange_rest_book"),
            result("exchange_rest_book"),
        ),
        (
            "No record dropped",
            counters.get("dropped_records") == 0,
            f"{counters.get('dropped_records')} dropped",
        ),
        (
            "Every row the engine counted is in the files",
            len(set(stored)) == 1,
            "{} written, {} sealed, {} read back".format(*stored),
        ),
        (
            "All files valid and finished",
            run["inspect_exit_code"] == 0 and rows.unfinished == 0,
            f"{len(rows.files)} files, {rows.unfinished} unfinished",
        ),
    ]
    passed = all(ok for _, ok, _ in checks)

    summary = {
        "passed": passed,
        "run": run,
        "checks": [{"check": n, "passed": ok, "measured": m} for n, ok, m in checks],
        "engine": engine,
        "raw_comparison": raw,
        "resources": resources,
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    memory = ", ".join(f"{k.replace('_', ' ')}: {v}" for k, v in resources["memory_mb"].items())
    lat = engine["latency_us"]
    measured = [
        ("Reconnects", len(resyncs)),
        ("Packets sent by the exchange during reconnects (not recorded)", raw["packets_during_reconnects"]),
        ("Processing time p50 / p95 / p99 / p99.9 / max", " / ".join(str(lat[k]) for k in ("p50", "p95", "p99", "p99.9", "max")) + " µs"),
        ("Memory (MB)", memory),
        ("CPU", f"{resources['cpu_percent_of_one_core']}% of one core"),
        ("Threads / open files (highest)", f"{resources['threads_max']} / {resources['open_files_max']}"),
        ("Parquet files", f"{engine['files']} files, {engine['size_mb']} MB"),
        ("Longest time between two packets", f"{engine['longest_gap_between_packets_ms']} ms"),
        ("Price range during the run", f"{engine['price_range_usdt']:.1f} USDT"),
        ("Time from the stop signal to exit", f"{run['shutdown_seconds']} s"),
        ("Longest time between two resource samples (normally 10 s)", f"{resources['longest_sample_gap_s']} s"),
    ]
    lines = [
        f"# Live test: {'PASSED' if passed else 'FAILED'}",
        "",
        f"{run['started_utc']} to {run['ended_utc']}, engine at commit `{run['commit'][:7]}`"
        + (" **with local changes**" if run["engine_source_modified"] else "")
        + f", {run['cpu']}, Linux {run['kernel']}.",
        "",
        "| Check | Result | Measured |",
        "| :--- | :--- | :--- |",
        *(f"| {n} | {'pass' if ok else '**FAIL**'} | {m} |" for n, ok, m in checks),
        "",
        "Measured, with no pass or fail limit:",
        "",
        "| Measurement | Value |",
        "| :--- | :--- |",
        *(f"| {n} | {v} |" for n, v in measured),
        "",
    ]
    (run_dir / "report.md").write_text("\n".join(lines))
    print("\n".join(lines))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
