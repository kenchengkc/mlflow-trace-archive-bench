"""Trace PID 1 sync calls during the macOS replay. Only fs_usage runs through sudo."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
import re
import subprocess
from time import perf_counter_ns, sleep

from bench.ingestion.otlp_sync import replay


DAY_US = 86_400_000_000
TRACE_SECONDS = 350


def sync_rows(lines):
    """Keep exact sync calls and discard unrelated activity, paths and thread IDs."""
    for line in lines:
        fields = line.split()
        if len(fields) < 2 or fields[1] != "sync":
            continue
        stamp = re.fullmatch(r"(\d\d):(\d\d):(\d\d)\.(\d{6})", fields[0])
        tail = fields[-3] if fields[-2] == "W" else fields[-2]
        elapsed = re.fullmatch(r"(\d+)\.(\d{6})W?", tail)
        name = fields[-1].rsplit(".", 1)[0].lower()
        if not stamp or not elapsed or name not in ("launchd", "python", "python3"):
            raise ValueError("Unexpected fs_usage sync record")
        h, m, s, us = map(int, stamp.groups())
        if h >= 24 or m >= 60 or s >= 60:
            raise ValueError("Invalid fs_usage timestamp")
        end = ((h * 60 + m) * 60 + s) * 1_000_000 + us
        yield name == "launchd", end, int("".join(elapsed.groups()))


def align(rows, controls, origin):
    """Use the two known Python calls to check the syscall clock against the replay."""
    known = [(end, duration) for launchd, end, duration in rows if not launchd]
    if len(known) != 2:
        raise ValueError("Expected both calibration syncs. Check PID filtering and trace duration.")
    first, last = known
    elapsed = (last[0] - first[0]) % DAY_US
    if not 0 < elapsed <= TRACE_SECONDS * 1_000_000:
        raise ValueError("Invalid calibration times")
    # Entry and return must both lie within each Python call. Fit one offset
    # shared by the controls, without depending on the wall clock between them.
    bounds = []
    for (_, duration), (a, b) in zip(known, controls, strict=True):
        if abs(b - a - duration * 1000) > 1_000_000:
            raise ValueError("Calibration duration differs by more than 1 ms")
        bounds.append([a - origin, b - origin, duration * 1000])
    low = max(a + duration - delta for (a, _, duration), delta in zip(bounds, (0, elapsed * 1000)))
    high = min(bounds[0][1], bounds[1][1] - elapsed * 1000)
    if low > high:
        raise ValueError("Trace and replay clocks diverged between calibrations")
    offset = (low + high) // 2
    calls = []
    for launchd, end, duration in rows:
        relative = (end - first[0]) % DAY_US
        if launchd and duration <= relative <= elapsed:
            stop = offset + 1000 * relative
            calls.append([stop - duration * 1000, stop])
    return {"pid": 1, "process": "launchd", "syscall": "sync", "calls": calls,
            "control_ns": bounds, "control_gap_us": elapsed, "offset_ns": [low, high]}


def calibration():
    before = perf_counter_ns()
    os.sync()
    return before, perf_counter_ns()


def read_trace(stream):
    # Drain the pipe even if a selected row later fails validation.
    selected = [line for line in stream if line.split(maxsplit=2)[1:2] == ["sync"]]
    return list(sync_rows(selected))


def trace():
    if os.geteuid() == 0:
        raise RuntimeError("Run the replay as a regular user")
    command = ["sudo", "-n", "/usr/bin/fs_usage", "-w", "-f", "filesys", "-t",
               str(TRACE_SECONDS), "1", str(os.getpid())]
    with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          text=True, errors="replace") as tracer, ThreadPoolExecutor(max_workers=1) as reader:
        capture = reader.submit(read_trace, tracer.stdout)
        try:
            sleep(1)
            if tracer.poll() is not None:
                raise RuntimeError("fs_usage did not start. Run sudo -v in the same terminal first.")
            before = calibration()
            origin = perf_counter_ns()
            report = replay(origin=origin)
            after = calibration()
            rows = capture.result()
            if tracer.wait():
                raise RuntimeError("fs_usage failed")
        except BaseException:
            if tracer.poll() is None:
                tracer.terminate()
            raise
    report["sync"]["fs_usage"] = align(rows, [before, after], origin)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = trace()
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
