"""Compare one scheduled system-wide sync with a matched no-op on macOS."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import gzip
import json
import os
from pathlib import Path
import platform
from random import Random
from threading import Event
from time import perf_counter_ns, sleep, time_ns

from bench.ingestion.otlp_arrivals import NS_PER_MS, environment
from bench.ingestion.otlp_hybrid_phases import RATES, _trial
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS, schedule
from bench.shared.cli import positive_int


STEPS = 32
CYCLES = 8
LEAD_CYCLES = 6
PAIRS = 12
TEXT_FILE = "pg_stat_tmp/pgss_query_texts.stat"


def assignments(pairs, *, cursor_study=False):
    """Counterbalance the two execution orders separately for each rate and arrival seed."""
    rng = Random(560680)
    for index in range(pairs):
        if index % 6 == 0:
            first = {rate: [rng.choice((("sync", "control"), ("control", "sync"))) for _ in range(3)]
                     for rate in RATES}
        for rate in (RATES if index % 2 == 0 else RATES[::-1]):
            if cursor_study and rate != 680:
                continue
            order = first[rate][index % 3]
            yield rate, index, order if index % 6 < 3 else order[::-1]


def fire(epoch, target_ms, arm, cancelled):
    deadline = epoch + target_ms * NS_PER_MS
    if cancelled.wait(max(0, deadline - perf_counter_ns()) / 1e9):
        return
    start = perf_counter_ns()
    if arm == "sync":
        os.sync()
    stop = perf_counter_ns()
    return {"arm": arm, "target_ms": target_ms, "start_ns": start - epoch, "end_ns": stop - epoch}


def name_order(index, arm):
    """Reverse name order between arms and every second six-pair block."""
    names = ("unique", "reused")
    return names[::-1] if (index // 6 + (arm == "control")) % 2 else names


def text_records(path, name):
    # The file holds NUL-terminated records. Other backends append concurrently.
    return path.read_bytes().split(b"\0").count(f'CLOSE "{name}"'.encode())


def prime_close(cur, mode):
    """Close one cursor in a separate session with the same role and database."""
    import psycopg2

    name = cur.name
    other = ("x" if name[0] != "x" else "y") + name[1:]
    prime = name if mode == "reused" else other
    with closing(psycopg2.connect(cur.connection.dsn)) as conn:
        with conn.cursor(name=prime) as warmup:
            warmup.execute("SELECT 1")
        with conn.cursor() as reader:
            reader.execute("SHOW data_directory")
            path = Path(reader.fetchone()[0]) / TEXT_FILE
            reader.execute("""
                SELECT query, queryid, calls, total_exec_time FROM pg_stat_statements
                WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND userid = current_user::regrole AND toplevel AND query IN (%s, %s)
            """, (f'CLOSE "{name}"', f'CLOSE "{other}"'))
            rows = reader.fetchall()
    if len(rows) != 1 or rows[0][0] != f'CLOSE "{prime}"' or rows[0][2] != 1:
        raise RuntimeError("Expected exactly one priming CLOSE")
    records = text_records(path, name)
    if records != int(mode == "reused"):
        raise RuntimeError("Unexpected query text before CLOSE")
    return path, rows[0][1], rows[0][3], records


class CloseSync:
    """Launch the treatment before the same scheduled named close in both arms."""

    def __init__(self, timer, arm, target_ms, lead_ms, *, skip_close_stats=False, name_mode=None):
        self.name_mode = name_mode
        self.skip_close_stats = skip_close_stats
        self.lead_ms = lead_ms
        self.timer = timer
        self.arm = arm
        self.target_ms = target_ms
        self.future = None
        self.server = None
        self.started = Event()

    def select(self, plan):
        # The full batches at the cycle boundary have no named cursor.
        index = next(i for i, (ready, _) in enumerate(plan) if ready > self.target_ms)
        self.key = f"0-{index}".encode()

    def fire(self):
        self.start = perf_counter_ns()
        self.wall_start = time_ns()
        self.started.set()
        if self.arm == "sync":
            os.sync()
        return perf_counter_ns(), time_ns()

    @staticmethod
    def utility_tracking(cur, enabled):
        from psycopg2.extensions import cursor

        # Keep the experiment's SET commands outside the MLflow cursor profile.
        with cur.connection.cursor(cursor_factory=cursor) as settings:
            settings.execute("SET LOCAL pg_stat_statements.track_utility = " + ("on" if enabled else "off"))

    def measure(self, cur, timed_close, sql):
        if self.future is not None:
            raise RuntimeError("Expected one named cursor in the selected request")
        pid = cur.connection.get_backend_pid()
        if self.name_mode:
            path, prime_id, prime_ms, records = prime_close(cur, self.name_mode)
        if self.skip_close_stats:
            self.utility_tracking(cur, False)
        self.future = self.timer.submit(self.fire)
        if not self.started.wait(5):
            raise RuntimeError("Close timer did not start")
        deadline = self.start + self.lead_ms * NS_PER_MS
        sleep(max(0, deadline - perf_counter_ns()) / 1e9)
        result = timed_close(cur)
        # Read the idle backend from a separate connection before this one can issue
        # another command. Never persist the generated cursor name or SQL text.
        row = sql(f"""
            SELECT json_build_object(
                'query', a.query, 'queryid', s.queryid, 'calls', s.calls, 'execution_ms', s.total_exec_time,
                'start_us', (extract(epoch FROM a.query_start) * 1e6)::bigint,
                'end_us', (extract(epoch FROM a.state_change) * 1e6)::bigint)
            FROM pg_stat_activity a LEFT JOIN pg_stat_statements s
              ON a.datid = s.dbid AND a.usesysid = s.userid AND a.query = s.query AND s.toplevel
            WHERE a.pid = {pid} AND a.state = 'idle in transaction'
        """)
        if self.skip_close_stats:
            self.utility_tracking(cur, True)
        if not row:
            raise RuntimeError("Missing idle CLOSE")
        stats = json.loads(row)
        reused = self.name_mode == "reused"
        expected = None if self.skip_close_stats else 1 + reused
        if stats["query"] != f'CLOSE "{cur.name}"' or stats["calls"] != expected:
            raise RuntimeError("Unexpected CLOSE identity or statement count")
        self.server = {"pid": pid, "execution_ms": stats["execution_ms"],
                       "start_ns": stats["start_us"] * 1000 - self.wall_start,
                       "end_ns": stats["end_us"] * 1000 - self.wall_start}
        if self.name_mode:
            after = text_records(path, cur.name)
            if after != 1 or (stats["queryid"] == prime_id) != reused:
                raise RuntimeError("Unexpected query text or statement identity after CLOSE")
            if reused:
                self.server["execution_ms"] -= prime_ms
            self.server.update(name_mode=self.name_mode, records_before=records, records_after=after,
                               matched_prime=stats["queryid"] == prime_id, calls_after=stats["calls"],
                               prime_ms=prime_ms, total_ms=stats["execution_ms"])
        return result

    def event(self, epoch):
        if self.future is None:
            raise RuntimeError("Selected request had no named cursor")
        stop, wall_stop = self.future.result()
        if self.server is None:
            raise RuntimeError("Failed to inspect the named cursor close")
        if abs((wall_stop - self.wall_start) - (stop - self.start)) > NS_PER_MS:
            raise RuntimeError("System clock moved during the sync")
        return {"arm": self.arm, "target_ms": self.target_ms, "start_ns": self.start - epoch,
                "end_ns": stop - epoch, "wall_duration_ns": wall_stop - self.wall_start,
                "lead_ms": self.lead_ms, "server_close": self.server}


def timed_trial(rate, index, arm, *, separate_storage=False, trace_closes=False, close_lead_ms=None,
                skip_close_stats=False, name_mode=None, track_utility=None):
    _, ends = schedule(STEPS, 1000, rate, cycles=LEAD_CYCLES)
    target_ms = ends[-1]
    cancelled = Event()
    with ThreadPoolExecutor(max_workers=1) as timer:
        future = None
        probe = None
        if close_lead_ms is not None:
            probe = CloseSync(timer, arm, target_ms, close_lead_ms, skip_close_stats=skip_close_stats,
                              name_mode=name_mode)

        def start(epoch):
            nonlocal future
            future = timer.submit(fire, epoch, target_ms, arm, cancelled)

        try:
            trial = _trial(rate, "sampled", index, STEPS, CYCLES, storage=True, max_wal_size_mb=4096,
                           disk_io="pages", on_start=None if probe else start, separate_storage=separate_storage,
                           trace_closes=trace_closes, close_probe=probe, track_utility=track_utility)
        finally:
            cancelled.set()
        event = probe.event(trial["storage"]["start_ns"]) if probe else future.result()
    last_ack = max(client[-1]["ack_ns"] for client in trial["clients"])
    if not event or not target_ms * NS_PER_MS <= event["start_ns"] <= event["end_ns"] <= last_ack:
        raise RuntimeError("Timer did not complete during ingestion")
    del trial["storage"]["start_ns"]
    return {**trial, "timer": event}


def utility_cases(index, order):
    """Reverse tracking order on the second visit to each seed and sync order."""
    for position, arm in enumerate(order):
        on_first = (index % 3 + index // 6 + position) % 2 == 0
        for enabled in (on_first, not on_first):
            yield arm, enabled


def check_utility(stats, enabled, named):
    if (not named or stats["track_utility"] != ("on" if enabled else "off")
            or stats["close_calls"] != (named if enabled else 0)
            or not 0 <= stats["close_statements"] <= stats["close_calls"]
            or bool(stats["close_statements"]) != enabled):
        raise ValueError(f"Utility counters disagree with {named} named closes: {stats}")


def run(pairs, *, separate_storage=False, cursor_study=False, close_lead_ms=None, skip_close_stats=False,
        compare_close_names=False, compare_utility=False):
    if platform.system() != "Darwin":
        raise RuntimeError("The page and process counters require macOS")
    if skip_close_stats and close_lead_ms is None:
        raise ValueError("--skip-close-stats requires --close-lead-ms")
    if compare_close_names and (skip_close_stats or close_lead_ms is None):
        raise ValueError("--compare-close-names requires --close-lead-ms and utility tracking")
    if compare_utility and close_lead_ms is not None:
        raise ValueError("--compare-utility requires uninterrupted cursor timing")
    cursor_study = cursor_study or close_lead_ms is not None or compare_utility
    separate_storage = separate_storage or cursor_study
    trials = []
    for rate, index, order in assignments(pairs, cursor_study=cursor_study):
        if compare_utility:
            cases = [(arm, None, enabled) for arm, enabled in utility_cases(index, order)]
        else:
            cases = [(arm, name, None) for arm in order
                     for name in (name_order(index, arm) if compare_close_names else (None,))]
        for arm, name_mode, enabled in cases:
            trial = timed_trial(rate, index, arm, separate_storage=separate_storage, trace_closes=cursor_study,
                                close_lead_ms=close_lead_ms, skip_close_stats=skip_close_stats,
                                name_mode=name_mode, track_utility=enabled)
            if compare_utility:
                stats = trial["postgres_stats"]
                named = sum(call["kind"] == "named_cursor" and call["phase"] == "close"
                            for client in trial["clients"] for req in client for call in req["server"]["driver_calls"])
                check_utility(stats, enabled, named)
            # Keep earlier request graphs out of the next trial's cyclic GC scans.
            trials.append(json.dumps(trial, separators=(",", ":")))
            event = trial["timer"]
            label = f"{arm} {name_mode}" if name_mode else arm
            if compare_utility:
                label += " tracking " + stats["track_utility"]
            print(f"{rate} pair {index + 1} {label} {(event['end_ns'] - event['start_ns']) / NS_PER_MS:.3f} ms, "
                  f"p95 {trial['p95_ms']:.1f} ms, {trial['verified_spans']} verified spans", flush=True)
            del trial
    return {**environment(), "macos": platform.mac_ver()[0], "policy": "hybrid", "steps": STEPS,
            "cycles": CYCLES, "clients": CLIENTS, "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS,
            "storage_sampler": "separate" if separate_storage else "inline",
            "cursor_study": cursor_study, "close_lead_ms": close_lead_ms, "skip_close_stats": skip_close_stats,
            "compare_close_names": compare_close_names, "compare_utility": compare_utility, "pairs_per_rate": pairs,
            "trials": [json.loads(trial) for trial in trials]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=positive_int, default=PAIRS, help="matched pairs per rate")
    parser.add_argument("--separate-storage", action="store_true",
                        help="sample storage and host counters on a dedicated worker and database connection")
    parser.add_argument("--cursor-study", action="store_true",
                        help="time every cursor close at 680 spans/s with separate storage sampling")
    parser.add_argument("--close-lead-ms", type=positive_int,
                        help="trigger sync or a no-op this many ms before a named cursor close at 680 spans/s")
    parser.add_argument("--skip-close-stats", action="store_true",
                        help="disable pg_stat_statements utility tracking only around the targeted close")
    parser.add_argument("--compare-close-names", action="store_true",
                        help="compare new and previously recorded CLOSE text in each targeted pair")
    parser.add_argument("--compare-utility", action="store_true",
                        help="compare utility tracking on and off for entire 680 spans/s replays")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = run(args.pairs, separate_storage=args.separate_storage, cursor_study=args.cursor_study,
                 close_lead_ms=args.close_lead_ms, skip_close_stats=args.skip_close_stats,
                 compare_close_names=args.compare_close_names, compare_utility=args.compare_utility)
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
