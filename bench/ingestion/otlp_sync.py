"""Compare system-wide file syncs with hybrid ingestion on two macOS filesystems."""
import argparse
from contextlib import ExitStack, contextmanager
import gzip
import json
import os
from pathlib import Path
import platform
from select import select
import subprocess
import sys
from tempfile import mkdtemp
from time import perf_counter_ns, sleep

from bench.ingestion.otlp_disk_io import Marker
from bench.ingestion.otlp_storage_waits import run


MS = 1_000_000


@contextmanager
def probe_volume():
    """Keep the second marker on a private APFS disk image outside the PostgreSQL filesystem."""
    root = Path(mkdtemp(dir="/tmp", prefix="sync-probe-"))
    image = root / "probe.sparseimage"
    mount = root / "volume"
    mount.mkdir()
    try:
        subprocess.run(["hdiutil", "create", "-quiet", "-size", "64m", "-fs", "APFS", "-volname",
                        "ReplayProbe", "-type", "SPARSE", "-o", image], check=True)
        subprocess.run(["hdiutil", "attach", "-quiet", "-nobrowse", "-noautoopen", "-mountpoint",
                        mount, image], check=True)
        try:
            if root.stat().st_dev == mount.stat().st_dev:
                raise RuntimeError("Expected two filesystems")
            yield root, mount
        finally:
            subprocess.run(["hdiutil", "detach", "-quiet", mount], check=True)
    finally:
        if not mount.is_mount():
            image.unlink(missing_ok=True)
            if mount.exists():
                mount.rmdir()
            root.rmdir()


def calibrate(first, second):
    """Only the system-wide control should clear the page on the second volume."""
    os.fsync(first.file.fileno())
    if not first.clean() or second.clean():
        raise RuntimeError("Single-file control did not isolate the two filesystems")
    first.dirty()
    os.sync()
    deadline = perf_counter_ns() + 2_000 * MS
    while not (first.clean() and second.clean()):
        if perf_counter_ns() >= deadline:
            raise RuntimeError("System-wide sync did not clear both markers")
        sleep(.005)
    first.dirty()
    second.dirty()


def system_cpu_ms():
    # macOS ps displays cumulative kernel CPU time in centiseconds.
    value = subprocess.check_output(["/bin/ps", "-p", "1", "-o", "stime="], text=True).strip()
    minutes, seconds = value.split(":")
    return int(minutes) * 60_000 + round(float(seconds) * 1000)


def sample(directories):
    with ExitStack() as stack:
        markers = [Marker(directory, stack) for directory in directories]
        calibrate(*markers)
        if subprocess.check_output(["/bin/ps", "-p", "1", "-o", "comm="], text=True).strip() != "/sbin/launchd":
            raise RuntimeError("Expected launchd as PID 1")
        cpu = []
        changes = [[], []]
        previous = next_cpu = perf_counter_ns()
        print("ready", flush=True)
        while not select([sys.stdin], [], [], .005)[0]:
            before = perf_counter_ns()
            for marker, samples in zip(markers, changes, strict=True):
                if marker.clean():
                    samples.append([previous, perf_counter_ns()])
                    marker.dirty()
            previous = before
            if before >= next_cpu:
                cpu.append([before, system_cpu_ms(), perf_counter_ns()])
                next_cpu = before + 100 * MS
        return {"markers": changes, "launchd_cpu": cpu}


def replay(*, origin=None):
    with probe_volume() as dirs, subprocess.Popen(
        [sys.executable, "-m", "bench.ingestion.otlp_sync", "--observe", *dirs],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    ) as observer:
        try:
            if not select([observer.stdout], [], [], 20)[0] or observer.stdout.readline() != "ready\n":
                raise RuntimeError("Could not start sync observer")
            start = perf_counter_ns() if origin is None else origin
            report = run(disk_io="pages", origin=start)
            output, _ = observer.communicate(timeout=10)
            if observer.returncode:
                raise RuntimeError(f"Observer exited with status {observer.returncode}")
        finally:
            if observer.poll() is None:
                observer.kill()
    activity = json.loads(output)
    activity["markers"] = [[[a - start, b - start] for a, b in events] for events in activity["markers"]]
    baseline = activity["launchd_cpu"][0][1]
    activity["launchd_cpu"] = [[a - start, ms - baseline, b - start] for a, ms, b in activity["launchd_cpu"]]
    return {**report, "macos": platform.mac_ver()[0], "sync": activity}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--output", type=Path)
    action.add_argument("--observe", nargs=2, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.observe:
        print(json.dumps(sample(args.observe)))
    else:
        report = replay()
        with gzip.open(args.output, "wt", encoding="utf-8") as stream:
            json.dump(report, stream, separators=(",", ":"))
