"""Sample the disposable PostgreSQL cluster and macOS outside the replay process."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
import json
import os
from pathlib import Path
from select import select
import subprocess
import sys
from time import perf_counter_ns


POLL_NS = 5_000_000
HOST_NS = 100_000_000


def _cpu_seconds(process):
    times = process.cpu_times()
    return times.user + times.system


def _host(parent, sessions, disk_counters, cursor):
    import psutil

    before = perf_counter_ns()
    io = {"io": disk_counters.snapshot(cursor)} if disk_counters else {}
    cpu = psutil.cpu_times()
    busy = cpu.user + cpu.nice + cpu.system
    disk = psutil.disk_io_counters(nowrap=False)
    # On macOS psutil 7.2.2 reports page-ins/outs here, including file-backed I/O.
    paging = psutil.swap_memory()
    process = _cpu_seconds(parent)
    backends = []
    for pid, *_ in sessions:
        try:
            backends.append([pid, _cpu_seconds(psutil.Process(pid))])
        except psutil.NoSuchProcess:
            continue
    return {"ns": (before + perf_counter_ns()) // 2, "busy_s": busy, "total_s": busy + cpu.idle,
            "read_bytes": disk.read_bytes, "write_bytes": disk.write_bytes,
            "sin": paging.sin, "sout": paging.sout, "process_s": process, "backends": backends, **io}


def _storage(cursor, path):
    # Read the replay database's TOAST file from the same disposable cluster.
    before = perf_counter_ns()
    cursor.execute("""
        SELECT (pg_stat_file(%s)).size, coalesce((pg_stat_file(%s, true)).size, 0),
               (pg_current_wal_insert_lsn() - '0/0')::bigint,
               checkpoints_req, checkpoints_timed
        FROM pg_stat_bgwriter
    """, (path, path + ".1"))
    return [before, perf_counter_ns(), *cursor.fetchone()]


def _sample(uri, storage, disk_io, separate_storage=False, trace_closes=False):
    import psutil
    import psycopg2
    from sqlalchemy.engine import make_url

    url = make_url(uri)
    parent = psutil.Process(os.getppid())
    polls, host = [], []
    extra = {}
    if storage:
        with closing(psycopg2.connect(dbname=url.database, user=url.username, **url.query)) as setup:
            with setup.cursor() as cursor:
                cursor.execute("""
                    SELECT pg_relation_filepath(reltoastrelid), reltoastrelid,
                           pg_size_bytes(current_setting('segment_size')),
                           pg_size_bytes(current_setting('max_wal_size'))
                    FROM pg_class WHERE oid = 'spans'::regclass
                """)
                path, toast, segment, max_wal = cursor.fetchone()
        extra["storage"] = {"segment_bytes": segment, "max_wal_bytes": max_wal, "sizes": [], "locks": []}
    # The replay's statement counters are scoped to postgres. Keep observer SQL out of them.
    with closing(psycopg2.connect(dbname="template1", user=url.username, **url.query)) as conn:
        conn.autocommit = True
        counters = None
        if disk_io:
            from bench.ingestion.otlp_disk_io import DiskCounters, clock_sample

            counters = DiskCounters(conn.get_backend_pid())
            extra["storage"].update(roles=counters.roles, clock_samples=[], checkpointer_waits=[])
        with ExitStack() as stack, conn.cursor() as cursor:
            if disk_io == "pages":
                from bench.ingestion.otlp_disk_io import PageProbe

                probe = PageProbe(Path(url.query["host"]), path, segment, stack)
                extra["storage"].update(pages=[], stride_bytes=probe.stride)

            storage_cursor = cursor
            worker = pending = None
            if separate_storage:
                # A second cursor on the polling connection would still serialize both queries.
                observer = stack.enter_context(closing(psycopg2.connect(
                    dbname="template1", user=url.username, **url.query)))
                observer.autocommit = True
                storage_cursor = stack.enter_context(observer.cursor())
                if counters:
                    counters.fixed[observer.get_backend_pid()] = "storage observer"
                worker = stack.enter_context(ThreadPoolExecutor(max_workers=1))

            def sample_host(sessions):
                if disk_io:
                    extra["storage"]["clock_samples"].append(clock_sample())
                if storage:
                    size = _storage(storage_cursor, path)
                    extra["storage"]["sizes"].append(size)
                    if disk_io == "pages":
                        extra["storage"]["pages"].append(probe.sample(size[2]))
                host.append(_host(parent, sessions, counters, storage_cursor))

            # Collect the checkpointer's wait state on the same clock as the client backends.
            # Record only whether the backend's current or last command was CLOSE.
            command = "starts_with(query, 'CLOSE ')," if trace_closes else ""
            query = f"""
                SELECT pid, state, wait_event_type, wait_event,
                       (extract(epoch FROM clock_timestamp() - query_start) * 1e6)::bigint,
                       (extract(epoch FROM clock_timestamp() - state_change) * 1e6)::bigint,
                       {command} backend_type
                FROM pg_stat_activity
                WHERE (datname = 'postgres' AND backend_type = 'client backend')
            """
            if disk_io:
                query += " OR backend_type = 'checkpointer'"
            next_poll = perf_counter_ns()
            next_host = next_poll
            while True:
                start = perf_counter_ns()
                cursor.execute(query)
                end = perf_counter_ns()
                sessions = []
                for row in cursor.fetchall():
                    if row[-1] == "checkpointer":
                        extra["storage"]["checkpointer_waits"].append([start, end, *row[2:4]])
                    else:
                        sessions.append(row[:-1])
                polls.append((start, end, sessions))
                if storage and any(row[3] in ("extend", "DataFileExtend") for row in sessions):
                    before = perf_counter_ns()
                    cursor.execute("""
                        SELECT pid, granted FROM pg_locks
                        WHERE locktype = 'extend' AND relation = %s
                          AND database = (SELECT oid FROM pg_database WHERE datname = 'postgres')
                    """, (toast,))
                    extra["storage"]["locks"].append([before, perf_counter_ns(), cursor.fetchall()])
                if end >= next_host:
                    if worker is None:
                        sample_host(sessions)
                    elif pending is None or pending.done():
                        # Skip missed ticks rather than building a queue of stale readings.
                        if pending is not None:
                            pending.result()
                        pending = worker.submit(sample_host, sessions)
                    next_host += (1 + (end - next_host) // HOST_NS) * HOST_NS
                if len(polls) == 1:
                    if pending is not None:
                        pending.result()
                    print("ready", flush=True)
                # Closing the parent pipe also stops the sampler if the replay exits early.
                now = perf_counter_ns()
                next_poll += (1 + (now - next_poll) // POLL_NS) * POLL_NS
                delay = (next_poll - now) / 1e9
                if select([sys.stdin], [], [], delay)[0]:
                    if pending is not None:
                        pending.result()
                    host.append(_host(parent, sessions, counters, storage_cursor))
                    break
    return {"polls": polls, "host": host, **extra}


@contextmanager
def observe(uri, *, storage=False, disk_io=None, separate_storage=False, trace_closes=False):
    """Yield a dict populated on exit. All clocks use the replay's perf_counter_ns timebase."""
    result = {}
    command = [sys.executable, "-m", __name__]
    if disk_io:
        command.append("--pages" if disk_io == "pages" else "--disk-io")
    if storage or disk_io:
        command.append("--storage")
    if separate_storage:
        command.append("--separate-storage")
    if trace_closes:
        command.append("--trace-closes")
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as child:
        try:
            child.stdin.write(uri + "\n")
            child.stdin.flush()
            if not select([child.stdout], [], [], 15)[0] or child.stdout.readline() != "ready\n":
                raise RuntimeError("PostgreSQL and host sampler failed to start")
            yield result
            output, _ = child.communicate(timeout=15)
            if child.returncode:
                raise RuntimeError(f"Sampler exited with status {child.returncode}")
            result.update(json.loads(output))
        finally:
            if child.poll() is None:
                child.kill()


if __name__ == "__main__":
    mode = "pages" if "--pages" in sys.argv else "counters" if "--disk-io" in sys.argv else None
    samples = _sample(sys.stdin.readline().strip(), "--storage" in sys.argv, mode,
                      "--separate-storage" in sys.argv, "--trace-closes" in sys.argv)
    print(json.dumps(samples, separators=(",", ":")))
