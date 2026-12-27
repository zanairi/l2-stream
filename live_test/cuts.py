"""Cuts the engine's connection to the live exchange on purpose and checks how it recovers.

usage: cuts.py                 run the test (about 5 minutes, needs Docker)
       cuts.py --check FOLDER  check a finished run again

Four engines run at the same time, each in its own container and network, and each has its connection
cut in a different way. The raw recorder runs outside Docker and stays connected, so what the exchange
sent while an engine was offline is known exactly.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

import compare
import run

ENGINE_IMAGE = "l2-stream-live-test"
CUTTER_IMAGE = "l2-stream-live-test-cutter"
CUTTER_DOCKERFILE = "FROM alpine:3\nRUN apk add --no-cache iproute2-ss iptables\n"

# The engine waits 1 s before reconnecting only if it was in sync for 45 s before the cut.
STABLE_SECS = 50
# Seconds that the engines keep running after the first cut.
RUN_SECS = 240
READ_TIMEOUT_SECS = 15
RETRY_WAITS = [1, 2, 4, 8, 16, 30]

# name: (how, [(start in seconds after the first cut, length in seconds)], what happens)
SCENARIOS = {
    "abrupt": ("kill", [(0, 0), (60, 0)], "Connection broken off, network stays up"),
    "short-loss": ("drop", [(0, 5), (60, 5)], "All traffic lost for 5 s, connection survives"),
    "outage-30s": ("unplug", [(0, 30), (105, 30)], "Network gone for 30 s"),
    "outage-150s": ("unplug", [(0, 150)], "Network gone for 150 s"),
}


def docker(*args, **kwargs):
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, **kwargs
    ).stdout.strip()


def container_of(name):
    return f"l2-live-test-{name}"


def start_engine(name, folder):
    """The same restrictions as docker-compose.yml, but without automatic restarts."""
    container = container_of(name)
    (folder / "parquet").mkdir(parents=True)
    docker("network", "create", container)
    docker(
        "run", "--detach", "--name", container, "--network", container,
        "--user", f"{os.getuid()}:{os.getgid()}", "--read-only", "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges:true",
        "--volume", f"{(folder / 'parquet').resolve()}:/app/data", ENGINE_IMAGE,
    )  # fmt: skip


def cut(name, how, seconds):
    """Cuts one connection and returns when it was gone and when it was back, in Unix time."""
    container = container_of(name)
    if how == "unplug":
        docker("network", "disconnect", container, container)
        gone = time.time()
        time.sleep(seconds)
        back = time.time()
        docker("network", "connect", container, container)
        return gone, back
    if how == "kill":
        script = "echo gone; ss -K -tn state established dport = 443 >/dev/null; echo back"
    else:
        rules = ("INPUT -i eth0 -j DROP", "OUTPUT -o eth0 -j DROP")
        add, delete = (" && ".join(f"iptables -{op} {r}" for r in rules) for op in "AD")
        script = f"{add} && echo gone && sleep {seconds} && echo back && {delete}"
    # A helper container that shares the engine's network; the engine itself has no such rights.
    helper = subprocess.Popen(
        ["docker", "run", "--rm", "--network", f"container:{container}", "--cap-add", "NET_ADMIN",
         CUTTER_IMAGE, "sh", "-c", script],
        stdout=subprocess.PIPE, text=True,
    )  # fmt: skip
    times = [time.time() for _ in helper.stdout]
    if helper.wait() != 0 or len(times) != 2:
        raise RuntimeError(f"could not cut the connection of {container}")
    return times[0], times[1]


def log_events(folder):
    """The engine's console output as (Unix time, text), in time order."""
    events = []
    for file in ("engine.log", "engine.err"):
        for line in (folder / file).read_text().splitlines():
            stamp, _, text = line.partition(" ")
            if text:
                events.append((datetime.fromisoformat(stamp[:26] + "+00:00").timestamp(), text))
    return sorted(events)


def wait_until_synced(name, timeout=60):
    for _ in range(timeout):
        if "[SYNCED]" in docker("logs", container_of(name)):
            return
        time.sleep(1)
    raise RuntimeError(f"{name}: the engine did not sync within {timeout} s")


def run_scenario(name, folder, begin):
    how, cuts, _ = SCENARIOS[name]
    done = []
    for start, seconds in cuts:
        time.sleep(max(begin + start - time.time(), 0))
        gone, back = cut(name, how, seconds)
        done.append({"gone": gone, "back": back})
        print(f"[{run.utc_now()}] {name}: cut for {back - gone:.1f} s", flush=True)
    time.sleep(max(begin + RUN_SECS - time.time(), 0))

    container = container_of(name)
    docker("stop", "--timeout", "60", container)
    logs = subprocess.run(["docker", "logs", "-t", container], capture_output=True, text=True)
    (folder / "engine.log").write_text(logs.stdout)
    (folder / "engine.err").write_text(logs.stderr)
    state = {
        "cuts": done,
        "exit_code": int(docker("inspect", "--format", "{{.State.ExitCode}}", container)),
        "inspect_exit_code": run.inspect_files(folder / "parquet", folder / "inspect.log"),
    }
    (folder / "run.json").write_text(json.dumps(state, indent=2) + "\n")


def run_all():
    os.chdir(run.REPO)
    subprocess.run(["cargo", "build", "--release", "--examples"], check=True)
    docker("build", "--tag", ENGINE_IMAGE, ".")
    docker("build", "--tag", CUTTER_IMAGE, "-", input=CUTTER_DOCKERFILE)

    run_dir = Path("data/live-test") / (time.strftime("%Y-%m-%d_%H%M%S", time.gmtime()) + "_cuts")
    run_dir.mkdir(parents=True)
    info = run.build_info()
    recorder = run.start_recorder(run_dir)
    errors = []

    def guarded(name, begin):
        try:
            run_scenario(name, run_dir / name, begin)
        except Exception as e:
            errors.append(f"{name}: {e!r}")

    try:
        for name in SCENARIOS:
            start_engine(name, run_dir / name)
        for name in SCENARIOS:
            wait_until_synced(name)
        begin = time.time() + STABLE_SECS
        print(f"[{run.utc_now()}] all engines in sync, output in {run_dir}", flush=True)
        threads = [threading.Thread(target=guarded, args=(n, begin)) for n in SCENARIOS]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        run.stop_recorder(recorder)
    finally:
        if recorder.poll() is None:
            recorder.kill()
        for name in SCENARIOS:
            for kind in (["rm", "--force"], ["network", "rm"]):
                subprocess.run(["docker", *kind, container_of(name)], capture_output=True)
    if errors:
        sys.exit("\n".join(errors))
    info["ended_utc"] = run.utc_now()
    (run_dir / "run.json").write_text(json.dumps(info, indent=2) + "\n")
    return run_dir


def describe_breaks(rows, events, cuts, raw_times):
    """What happened at each point where the recording changes to a new session."""
    epochs, received = rows.col["resync_epoch"], rows.col["local_recv_ts_us"]
    breaks = []
    for i in range(1, len(epochs)):
        if epochs[i] == epochs[i - 1]:
            continue
        last, first = received[i - 1] / 1e6, received[i] / 1e6
        resyncs = [(t, text) for t, text in events if "[RESYNC]" in text and last <= t <= first]
        shown = [t for t, text in events if "Mid:" in text and last <= t <= first]
        cause = max((c for c in cuts if c["gone"] <= first), key=lambda c: c["gone"], default=None)
        noticed = resyncs[0][0] if resyncs else None
        breaks.append(
            {
                "reasons": [text.split("|")[0].replace("[RESYNC] ", "").strip() for _, text in resyncs],
                "retry_waits_s": [
                    int(re.search(r"reconnecting in (\d+) s", text)[1]) for _, text in resyncs
                ],
                "last_data_to_noticed_s": round(noticed - last, 2) if noticed else None,
                "cut_to_noticed_s": round(noticed - cause["gone"], 2) if noticed and cause else None,
                "old_book_shown_after_noticed": sum(1 for t in shown if noticed and t > noticed),
                "back_online_to_recording_s": round(first - cause["back"], 2) if cause else None,
                "not_recorded_s": round(first - last, 2),
                "packets_not_recorded": sum(
                    1 for u in raw_times if rows.ids[i - 1] < u < rows.ids[i]
                ),
            }
        )
    return breaks


def check_scenario(name, folder, raw_path, raw_ids):
    how, planned, _ = SCENARIOS[name]
    state = json.loads((folder / "run.json").read_text())
    rows = compare.Rows(folder / "parquet")
    raw = compare.compare_with_raw(rows, raw_path)
    counters = compare.engine_counters(folder / "engine.log")
    events = log_events(folder)
    breaks = describe_breaks(rows, events, state["cuts"], raw_ids)
    received = [t / 1e6 for t in rows.col["local_recv_ts_us"]]
    survives = how == "drop"

    def equal(*names):
        return all(raw[n]["compared"] > 0 and raw[n]["different"] == 0 for n in names)

    # Packets that arrived while the network was supposed to be cut would mean that it was not.
    during_cut = sum(
        1 for t in received for c in state["cuts"] if c["gone"] + 0.5 < t < c["back"] - 0.1
    )
    if how == "kill":
        cut_worked = all(b["cut_to_noticed_s"] is not None for b in breaks) and bool(breaks)
        noticed = all(b["cut_to_noticed_s"] is not None and b["cut_to_noticed_s"] < 1 for b in breaks)
        limit = "1 s after the cut"
    else:
        cut_worked = during_cut == 0
        noticed = all(
            b["last_data_to_noticed_s"] is not None
            and READ_TIMEOUT_SECS - 0.5 <= b["last_data_to_noticed_s"] <= READ_TIMEOUT_SECS + 1
            for b in breaks
        )
        limit = f"{READ_TIMEOUT_SECS} s without data"

    waits = [b["retry_waits_s"] for b in breaks]
    expected_waits = [[RETRY_WAITS[min(k, 5)] for k in range(len(w))] for w in waits]
    per_session = raw["exchange_comparisons_per_session"]
    stored = [counters.get("written_rows"), counters.get("sealed_rows"), len(rows.ids)]
    expected_breaks = 0 if survives else len(planned)

    checks = [
        (
            "The cut was real",
            cut_worked and len(state["cuts"]) == len(planned),
            "connection aborted" if how == "kill" else f"{during_cut} packets arrived during it",
        ),
        (
            "Kept the connection" if survives else "Every cut ended the session, and nothing else did",
            len(breaks) == expected_breaks,
            f"breaks: {len(breaks)}, expected: {expected_breaks}",
        ),
        (
            "No packet missing, extra or out of order inside a session",
            raw["missing_packets"] == raw["extra_packets"] == 0 and equal("sequence_chain"),
            f"{raw['missing_packets']} missing, {raw['extra_packets']} extra, {len(rows.ids):,} rows",
        ),
        (
            "Rows match the book rebuilt from raw packets",
            equal("replay_book", "replay_imbalance", "replay_ofi", "first_ofi_of_session"),
            f"{sum(raw[n]['different'] for n in ('replay_book', 'replay_imbalance', 'replay_ofi', 'first_ofi_of_session'))} differences",
        ),
        (
            "Rows match the exchange's own numbers in every session",
            equal("exchange_top5_stream", "exchange_rest_book") and min(per_session) > 0,
            f"{raw['exchange_top5_stream']['different'] + raw['exchange_rest_book']['different']} differences, "
            f"compared {' + '.join(map(str, per_session))} times",
        ),
        (
            "Stopped cleanly with every row stored",
            state["exit_code"] == state["inspect_exit_code"] == 0
            and rows.unfinished == 0
            and counters.get("dropped_records") == 0
            and len(set(stored)) == 1,
            f"exit code {state['exit_code']}, {counters.get('dropped_records')} dropped, "
            f"{stored[2]:,} of {stored[0]:,} rows in files",
        ),
    ]
    if not survives:
        checks[2:2] = [
            (
                f"Noticed at most {limit}" if how == "kill" else f"Noticed after {limit}",
                noticed and bool(breaks),
                ", ".join(
                    f"{b['cut_to_noticed_s' if how == 'kill' else 'last_data_to_noticed_s']} s"
                    for b in breaks
                ),
            ),
            (
                "Old book no longer shown after that",
                all(b["old_book_shown_after_noticed"] == 0 for b in breaks),
                f"{sum(b['old_book_shown_after_noticed'] for b in breaks)} times shown",
            ),
            (
                "Waits between attempts follow 1, 2, 4 … 30 s",
                all(waits) and waits == expected_waits,
                "; ".join(", ".join(map(str, w)) for w in waits) + " s",
            ),
        ]
    return {
        "passed": all(ok for _, ok, _ in checks),
        "checks": [{"check": n, "passed": ok, "measured": m} for n, ok, m in checks],
        "breaks": breaks,
        "cut_lengths_s": [round(c["back"] - c["gone"], 1) for c in state["cuts"]],
        "raw_comparison": raw,
        "counters": counters,
    }


def check_all(run_dir):
    info = json.loads((run_dir / "run.json").read_text())
    raw_path = run_dir / "raw.jsonl"
    raw_ids = [
        msg["data"]["u"]
        for kind, _, msg in compare.read_raw(raw_path)
        if kind == "stream" and msg["stream"].endswith("@depth@100ms")
    ]
    results = {n: check_scenario(n, run_dir / n, raw_path, raw_ids) for n in SCENARIOS}
    passed = all(r["passed"] for r in results.values())
    summary = {"passed": passed, "run": info, "scenarios": results}
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    lines = [
        f"# Connection cut test: {'PASSED' if passed else 'FAILED'}",
        "",
        f"{info['started_utc']} to {info['ended_utc']}, engine at commit `{info['commit'][:7]}`"
        + (" **with local changes**" if info["engine_source_modified"] else "")
        + f" in Docker, {info['cpu']}, Linux {info['kernel']}.",
        "",
    ]
    for name, r in results.items():
        lines += [
            f"## {SCENARIOS[name][2]}",
            "",
            "| Check | Result | Measured |",
            "| :--- | :--- | :--- |",
            *(
                f"| {c['check']} | {'pass' if c['passed'] else '**FAIL**'} | {c['measured']} |"
                for c in r["checks"]
            ),
            "",
        ]
        if r["breaks"]:
            lines += [
                "| Break | Reason given by the engine | Back online to recording again "
                "| Time without rows | Packets not recorded |",
                "| :--- | :--- | :--- | :--- | :--- |",
                *(
                    f"| {i} | {b['reasons'][0] if b['reasons'] else '-'} "
                    f"| {b['back_online_to_recording_s']} s | {b['not_recorded_s']} s "
                    f"| {b['packets_not_recorded']} |"
                    for i, b in enumerate(r["breaks"], 1)
                ),
                "",
            ]
    (run_dir / "report.md").write_text("\n".join(lines))
    print("\n".join(lines))
    return 0 if passed else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", type=Path, metavar="FOLDER")
    folder = parser.parse_args().check
    sys.exit(check_all(folder or run_all()))
