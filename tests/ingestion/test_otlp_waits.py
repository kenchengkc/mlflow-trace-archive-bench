from importlib.util import find_spec
import unittest
from unittest.mock import patch

from bench.ingestion import otlp_hybrid_phases, otlp_storage_waits
from bench.ingestion.otlp_waits import Activity, correlate
from bench.shared.mlflow_driver import MLFLOW_VERSION
from results.ingestion.compare_otlp_waits import host_bins, midpoint_event
from tests.selection.test_driver_fixture import installed_mlflow


MS = 1_000_000


def matched(polls):
    call = {"start_ns": 50 * MS, "end_ns": 110 * MS, "pid": 7}
    server = {"entry_ns": 0, "response_ns": 115 * MS, "driver_calls": [call]}
    trial = {"clients": [[{"server": server}]], "polls": polls, "gc": [(45 * MS, 55 * MS, 2)],
             "host": [{"ns": t * MS} for t in (0, 75, 150)]}
    return next(correlate(trial))


class WaitsTest(unittest.TestCase):
    def test_matches_whole_polls_by_pid_and_rejects_boundary_straddles(self):
        row = [7, "idle in transaction", "Client", "ClientRead", 12500, 5000]
        result = matched([(49 * MS, 51 * MS, [row]), (60 * MS, 61 * MS, [[8, *row[1:]]]),
                          (70 * MS, 71 * MS, [row]), (109 * MS, 111 * MS, [row])])
        self.assertEqual(len(result["matches"]), 1)
        self.assertEqual(result["idle_tail_ns"], 43 * MS)
        self.assertEqual(result["host_index"], 1)
        self.assertEqual(result["gc2_ns"], 5 * MS)

    def test_previous_command_or_later_active_poll_cannot_explain_a_tail(self):
        idle = [7, "idle in transaction", "Client", "ClientRead", 15000, 5000]
        active = [7, "active", None, None, 800, 800]
        self.assertEqual(matched([])["idle_tail_ns"], 0)
        self.assertEqual(matched([(60 * MS, 61 * MS, [idle])])["idle_tail_ns"], 0)
        self.assertEqual(matched([(70 * MS, 71 * MS, [idle]), (90 * MS, 91 * MS, [active])])["idle_tail_ns"], 0)

    def test_window_preserves_counter_deltas_and_requires_coverage(self):
        samples = {"polls": [[100, 109, []], [110, 120, []]],
                   "host": [{"ns": n, "busy_s": i + 10, "backends": []} for i, n in enumerate([95, 115, 130])]}
        data = Activity(samples).window(105, 20)
        self.assertEqual(data["polls"], [[5, 15, []]])
        self.assertEqual([x["ns"] for x in data["host"]], [-10, 10, 25])
        self.assertEqual(data["host"][-1]["busy_s"], 2)
        with self.assertRaisesRegex(RuntimeError, "cover"):
            Activity(samples).window(105, 26)

    def test_one_midpoint_vote_and_one_host_interval_per_group(self):
        polls = [(t * MS, t * MS + 1, [[7, "active", "IO", event, 0, 0]])
                 for t, event in [(55, None), (82, "DataFileExtend"), (105, None)]]
        slow = dict(matched(polls), phase="sql", kind="span_upsert")
        self.assertEqual(midpoint_event(slow), "extend")
        reference = dict(slow, duration_ns=10 * MS)
        fetch = dict(slow, phase="fetch", kind="named_cursor", matches=[(0, 1, "", "", "ClientWrite")])
        host = [{"ns": t * MS, "total_s": 0, "busy_s": 0, "write_bytes": t * 2**20, "process_s": t / 1000}
                for t in (0, 75, 150)]
        rows = list(host_bins(host, [slow, slow, reference, fetch], 10))
        self.assertEqual([label for label, _ in rows], ["extension", "ClientWrite"])
        self.assertIsNone(rows[0][1]["busy_pct"])
        self.assertEqual(rows[0][1]["write_mib"], 75)
        host[2].update(total_s=.75, busy_s=.375)
        self.assertEqual(list(host_bins(host, [reference], 10)), [
            ("reference", {"busy_pct": 50, "process_cores": 1, "write_mib": 75})])

    def test_packing_preserves_trial_order_and_samples(self):
        with patch.object(otlp_hybrid_phases, "environment", return_value={}), patch.object(
            otlp_hybrid_phases, "_trial", side_effect=lambda *args: {"sample": list(args)}
        ):
            regular = otlp_hybrid_phases.run(rounds=2)
            packed = otlp_hybrid_phases.run(rounds=2, pack_history=True)
        self.assertTrue(packed.pop("packed_history"))
        self.assertEqual(packed, regular)

    def test_storage_probe_reverses_order_for_larger_wal_limit(self):
        with patch.object(otlp_storage_waits, "environment", return_value={}), patch.object(
            otlp_storage_waits, "_trial", return_value={"storage": {"sizes": [[1, 2]]}}
        ) as trial:
            otlp_storage_waits.run()
        self.assertEqual([(c.args[0], c.kwargs["max_wal_size_mb"]) for c in trial.call_args_list],
                         [(560, None), (680, None), (680, 4096), (560, 4096)])
        self.assertTrue(all(c.kwargs["storage"] and c.args[1] == "sampled" for c in trial.call_args_list))

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and find_spec("psutil"),
                         "requires the driver study and psutil")
    def test_blocked_storage_does_not_stop_polls_or_hide_final_worker_error(self):
        from threading import Event

        from bench.ingestion import otlp_sampler
        from bench.shared.local_postgres import local_database

        blocked, release = Event(), Event()
        polls = reads = 0

        def read(cursor, path):
            nonlocal reads
            reads += 1
            if reads == 1:
                return [1, 2]  # Initial reading before the sampler signals readiness.
            blocked.set()
            if not release.wait(3):
                raise AssertionError("Storage blocked the wait poller")
            raise OSError("final read failed")

        def after_poll(*args):
            nonlocal polls
            polls += 1
            if polls == 2:
                self.assertTrue(blocked.wait(3))
            if polls == 5:
                release.set()
                return [True], [], []
            return [], [], []

        with (
            local_database() as (sql, uri),
            patch.object(otlp_sampler, "HOST_NS", 1),
            patch.object(otlp_sampler, "_storage", read),
            patch.object(otlp_sampler, "select", after_poll),
        ):
            sql("CREATE TABLE spans (value text)")
            with self.assertRaisesRegex(OSError, "final read failed"):
                otlp_sampler._sample(uri, storage=True, disk_io=None, separate_storage=True)
        self.assertEqual((polls, reads), (5, 2))

    @unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and find_spec("psutil"),
                         "requires the driver study and psutil")
    def test_sampler_finds_a_known_wait_on_the_right_backend(self):
        import psycopg2
        from contextlib import closing
        from sqlalchemy.engine import make_url
        from time import perf_counter_ns

        from bench.ingestion.otlp_sampler import observe
        from bench.shared.local_postgres import local_database

        with local_database() as (_, uri):
            url = make_url(uri)
            with closing(psycopg2.connect(dbname=url.database, user=url.username, **url.query)) as conn:
                with observe(uri) as data, conn.cursor() as cursor:
                    start = perf_counter_ns()
                    cursor.execute("SELECT pg_sleep(0.15)")
                    end = perf_counter_ns()
                self.assertTrue(any(row[0] == conn.get_backend_pid() and row[3] == "PgSleep"
                                    for a, b, rows in data["polls"] if start <= a < b <= end for row in rows))
