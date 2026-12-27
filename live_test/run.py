"""Runs the engine live next to an independent recorder, then compares the two recordings.

usage: run.py [--minutes 120]

Everything is written to data/live-test/<start time>/. Stopping early with Ctrl+C still produces a
report for the part that ran.
"""

import argparse
import csv
import hashlib
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
SAMPLE_SECS = 10


def output_of(*cmd):
    return subprocess.run(cmd, cwd=REPO, capture_output=True, text=True).stdout.strip()


def utc_now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def cpu_model():
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return platform.machine()


def sample(pid):
    """Memory, CPU time, threads and open files of one process, read from /proc."""
    status = dict(
        line.split(":", 1) for line in Path(f"/proc/{pid}/status").read_text().splitlines()
    )
    # The process name may contain spaces, so split after its closing parenthesis.
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return {
        "rss_kb": int(status["VmRSS"].split()[0]),
        "peak_rss_kb": int(status["VmHWM"].split()[0]),
        "cpu_s": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
        "threads": int(status["Threads"]),
        "open_files": len(os.listdir(f"/proc/{pid}/fd")),
    }


def build_info():
    """Which engine ran on which machine."""
    return {
        "started_utc": utc_now(),
        "commit": output_of("git", "rev-parse", "HEAD"),
        "engine_source_modified": bool(
            output_of("git", "status", "--porcelain", "--", "src", "Cargo.toml", "Cargo.lock")
        ),
        "rustc": output_of("rustc", "--version"),
        "cpu": cpu_model(),
        "cpu_count": os.cpu_count(),
        "kernel": platform.release(),
    }


def start_recorder(run_dir):
    """Starts record.py and returns once it has a full book and is receiving packets."""
    log_path = run_dir / "recorder.log"
    with open(log_path, "w") as log_file:
        # Own process group: Ctrl+C reaches only the calling script, which then stops it in order.
        recorder = subprocess.Popen(
            [sys.executable, HERE / "record.py", run_dir / "raw.jsonl"],
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    for _ in range(60):
        if "READY" in log_path.read_text():
            return recorder
        if recorder.poll() is not None:
            break
        time.sleep(1)
    recorder.kill()
    sys.exit(f"The raw recorder did not start:\n{log_path.read_text()}")


def stop_recorder(recorder):
    # It runs a little longer than the engine, so that it also covers the engine's last packets.
    time.sleep(3)
    recorder.terminate()
    recorder.wait(timeout=30)


def inspect_files(folder, log_path):
    """Checks the Parquet files with the project's own tool; returns its exit code."""
    with open(log_path, "w") as f:
        return subprocess.run(
            ["target/release/examples/inspect_parquet", folder], stdout=f, stderr=subprocess.STDOUT
        ).returncode


def watch(engine, minutes, csv_path):
    """Samples the engine until the time is up, it exits on its own, or Ctrl+C is pressed."""
    stop = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.append(True))
    start = time.monotonic()
    with open(csv_path, "w", newline="") as f:
        out = None
        next_sample = start
        while time.monotonic() - start < minutes * 60 and engine.poll() is None and not stop:
            if time.monotonic() >= next_sample:
                try:
                    values = sample(engine.pid)
                except (OSError, KeyError):  # the engine exited while being sampled
                    continue
                # Wall clock and monotonic clock drift apart if the computer goes to sleep.
                row = {
                    "elapsed_s": round(time.monotonic() - start, 1),
                    "unix_time": round(time.time(), 1),
                    **values,
                }
                if out is None:
                    out = csv.DictWriter(f, row)
                    out.writeheader()
                out.writerow(row)
                f.flush()
                next_sample += SAMPLE_SECS
            time.sleep(0.2)
    return time.monotonic() - start


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=120)
    args = parser.parse_args()

    os.chdir(REPO)
    subprocess.run(["cargo", "build", "--release", "--bins", "--examples"], check=True)
    # Relative paths, so that the logs do not contain the user's home folder.
    run_dir = Path("data/live-test") / time.strftime("%Y-%m-%d_%H%M%S", time.gmtime())
    run_dir.mkdir(parents=True)
    binary = run_dir / "l2-stream"
    shutil.copy2("target/release/l2-stream", binary)

    info = {
        **build_info(),
        "planned_minutes": args.minutes,
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
    }

    recorder = start_recorder(run_dir)
    with open(run_dir / "engine.log", "w") as out, open(run_dir / "engine.err", "w") as err:
        engine = subprocess.Popen(
            [binary],
            stdout=out,
            stderr=err,
            env={**os.environ, "L2_DATA_DIR": str(run_dir / "parquet")},
            start_new_session=True,
        )
        print(f"[{utc_now()}] running for {args.minutes:g} minutes, output in {run_dir}", flush=True)
        info["ran_seconds"] = round(watch(engine, args.minutes, run_dir / "resources.csv"), 1)
        info["ended_utc"] = utc_now()

        info["engine_exited_early"] = engine.poll() is not None
        stop_started = time.monotonic()
        if not info["engine_exited_early"]:
            engine.send_signal(signal.SIGTERM)
        try:
            info["exit_code"] = engine.wait(timeout=60)
        except subprocess.TimeoutExpired:
            engine.kill()
            info["exit_code"] = "did not stop within 60 s, killed"
        info["shutdown_seconds"] = round(time.monotonic() - stop_started, 3)

    stop_recorder(recorder)
    info["inspect_exit_code"] = inspect_files(run_dir / "parquet", run_dir / "inspect.log")
    (run_dir / "run.json").write_text(json.dumps(info, indent=2) + "\n")
    sys.exit(subprocess.run([sys.executable, HERE / "compare.py", run_dir]).returncode)


if __name__ == "__main__":
    main()
