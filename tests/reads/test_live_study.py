"""Run an instrumented retrieval command against a disposable MLflow server."""

import json
import os
import sqlite3
import subprocess
import sys
import unittest
from importlib.util import find_spec
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bench.reads import live_study
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow

# This child uses only the public SDK. Its expected results come from the
# return values, independent of the traces the study reads back over HTTP.
RETRIEVER = """
import json
import os
import sys
from pathlib import Path
from time import perf_counter_ns

import mlflow
from mlflow.entities import Document, SpanType

assert 'MLFLOW_TRACKING_TOKEN' not in os.environ
assert 'http_proxy' not in os.environ
assert os.environ['PATH'] and os.environ['MLFLOW_ENABLE_ASYNC_TRACE_LOGGING'] == 'true'
assert sys.argv[1:] == ['--config', 'a b']
assert Path.cwd() == Path(sys.argv[0]).parent
out = Path(os.environ["RETRIEVAL_OUTPUT"])
assert out.is_absolute() and not list(out.iterdir())

@mlflow.trace(span_type=SpanType.RETRIEVER)
def search(query_id, cutoff):
    docs = ['a', 'b', 'ø'] if query_id != "empty" else []
    return [Document(id=key, page_content="private text", metadata={"revision": 2})
            for key in docs]

def refs(docs):
    return [{"id": doc.id, "revision": doc.metadata["revision"]} for doc in docs]

@mlflow.trace(span_type=SpanType.RETRIEVER)
def retrieve(query_id, cutoff):
    docs = search(query_id, cutoff)
    record["candidates"] = refs(docs)
    return docs[:2] if side == 'baseline' else docs[2:0:-1]

experiment = mlflow.set_experiment("retrieval")
runs = {}
for side in ("baseline", "challenger"):
    with mlflow.start_run() as run, (out / f"{side}.jsonl").open("x") as stream:
        runs[side] = run.info.run_id
        for key, tick in [("問", -1), ("b", 8), ("empty", 9)]:
            record = {"id": key, "cutoff": tick, "private": "private metadata"}
            with mlflow.start_span("answer") as root:
                root.set_inputs({"prompt": "private prompt"})
                start = perf_counter_ns()
                docs = retrieve(key, tick)
                record["elapsed_ns"] = perf_counter_ns() - start
                root.set_outputs(docs)
            record["hits"] = refs(docs)
            print(json.dumps(record), file=stream)
        mlflow.flush_trace_async_logging()
manifest = {"experiment_id": experiment.experiment_id, "runs": runs}
(out / "runs.json").write_text(json.dumps(manifest))
print("progress from the retriever")
"""


class LiveStudyTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.out = self.root / "result"
        self.queries = self.root / "roster.jsonl"
        self.queries.write_text(
            '{"id":"empty","cutoff":9}\n{"id":"問","cutoff":-1}\n{"id":"b","cutoff":8}\n',
            encoding="utf-8",
        )

    def test_fail_before_launch(self):
        with patch.object(live_study, "local_database") as database:
            with self.assertRaises(ValueError):
                live_study.run(self.queries, self.out, [])
            with self.assertRaises(ValueError):
                live_study.run(self.queries, self.out, ["ignored"], page_size=0)
            self.queries.write_text('{"id":"q","cutoff":0}\n' * 2)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                live_study.run(self.queries, self.out, ["ignored"])
            self.out.mkdir()
            with self.assertRaises(FileExistsError):
                live_study.run(self.queries, self.out, ["ignored"])
            database.assert_not_called()

    def test_failed_command_or_ambiguous_runs_leave_no_output(self):
        script = """
import json, os, pathlib, sys
raw = pathlib.Path(os.environ["RETRIEVAL_OUTPUT"])
runs = {"baseline": "a", "challenger": "a"}
(raw / "runs.json").write_text(json.dumps({"experiment_id": "1", "runs": runs}))
sys.exit(int(sys.argv[1]))
"""
        with (
            patch.object(live_study, "local_database") as database,
            patch.object(live_study, "open_store"),
            patch.object(live_study, "tracking_server") as server,
        ):
            database.return_value.__enter__.return_value = (None, None)
            server.return_value.__enter__.return_value = "http://127.0.0.1:1"
            with self.assertRaisesRegex(RuntimeError, "status 42"):
                live_study.run(self.queries, self.out, [sys.executable, "-c", script, "42"])
            with self.assertRaisesRegex(ValueError, "distinct run"):
                live_study.run(self.queries, self.out, [sys.executable, "-c", script, "0"])
            self.assertEqual(list(self.root.iterdir()), [self.queries])

    def test_search_must_finish_inside_retrieval_span(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE spans (trace_id, span_id, parent_span_id, name,
                                start_time_unix_nano, end_time_unix_nano,
                                duration_ns AS (end_time_unix_nano - start_time_unix_nano));
            INSERT INTO spans VALUES
                (1, 1, NULL, 'answer', 100, 200),
                (1, 2, 1, 'retrieve', 110, 150),
                (1, 3, 2, 'search', 120, 190);
        """)
        self.assertIsNone(db.execute(live_study._NESTED_TRACES).fetchone())
        db.execute("UPDATE spans SET end_time_unix_nano=150 WHERE name='search'")
        self.assertEqual(db.execute(live_study._NESTED_TRACES).fetchone(), (1, 40, 30))

    def test_nearest_rank_uses_integer_nanoseconds(self):
        base = 2**53
        self.assertEqual(
            live_study._percentiles(range(base + 20, base, -1)),
            {"p50": base + 10, "p95": base + 19, "p99": base + 20},
        )

    def test_different_rankings_fail_independently(self):
        raw = self.root / "raw.jsonl"
        a, b = [{"id": key, "revision": 1} for key in ("a", "b")]
        calls = []
        for name in ("retrieve", "search"):
            calls.append(
                {
                    "name": name,
                    "start_time_unix_nano": 100,
                    "end_time_unix_nano": 110,
                    "attributes": {
                        "mlflow.spanInputs": '{"query_id":"q","cutoff":0}',
                        "mlflow.spanOutputs": json.dumps(
                            [{"id": key, "metadata": {"revision": 1}} for key in ("a", "b")]
                        ),
                    },
                }
            )
        trace = {"info": {"trace_id": "tr-id"}, "data": {"spans": calls}}
        projected = self.root / "projected.jsonl"
        projected.write_text(json.dumps(trace))
        good = {"id": "q", "cutoff": 0, "elapsed_ns": 1, "hits": [a, b], "candidates": [a, b]}
        raw.write_text(json.dumps(good))
        durations = {"tr-id": {"retrieve": 10, "search": 10}}
        ids, timings = live_study._verify(raw, projected, durations)
        self.assertEqual(ids, {"tr-id"})
        self.assertEqual(timings["request"]["p95"], 1)
        with self.assertRaisesRegex(ValueError, "duration"):
            live_study._verify(raw, projected, {"tr-id": {"retrieve": 20, "search": 10}})
        for change in [
            {"hits": [b, a]},
            {"candidates": [b, a]},
            {"cutoff": 1},
            {"elapsed_ns": True},
            {"elapsed_ns": -1},
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                raw.write_text(json.dumps(good | change))
                live_study._verify(raw, projected, durations)

    @unittest.skipUnless(
        installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and which("initdb"),
        "requires MLflow, psycopg2 and local PostgreSQL",
    )
    def test_native_sdk_round_trip(self):
        child = self.root / "child.py"
        child.write_text(RETRIEVER, encoding="utf-8")
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "bench.reads.live_study",
                str(self.queries),
                "--out",
                str(self.out),
                "--page-size",
                "2",
                "--",
                sys.executable,
                str(child),
                "--config",
                "a b",
            ],
            env={
                **os.environ,
                "PYTHONPATH": str(Path(__file__).resolve().parents[2]),
                "MLFLOW_TRACKING_TOKEN": "not for loopback",
                "MLFLOW_ENABLE_TELEMETRY": "false",
                "http_proxy": "http://127.0.0.1:1",
            },
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=90,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report, json.loads((self.out / "study.json").read_bytes()))
        self.assertGreater(report["archive_bytes"], 0)
        self.assertGreater(report["database"]["database_span_bytes"], 0)
        self.assertEqual(report["archive"]["database_span_bytes"], 0)
        self.assertEqual(report["archive"]["cleared_span_rows"], 18)
        ids = set()
        for side in ("baseline", "challenger"):
            timings = report["latency_ns"][side]
            self.assertGreaterEqual(timings["retrieve"]["p95"], timings["search"]["p95"])
            self.assertGreater(timings["request"]["p50"], 0)
            for phase in ("database", "archive"):
                stats = report[phase][side]
                self.assertEqual(stats["traces"], 3)
                self.assertEqual(stats["pages"], 2)
                self.assertEqual((stats["hits"], stats["candidate_hits"]), (4, 6))
                self.assertEqual(stats["empty_results"], 1)
                self.assertGreater(stats["http_requests"], 0)
            raw = self.out / "raw" / f"{side}.jsonl"
            self.assertIn("private metadata", raw.read_text())
            projected = self.out / f"{side}.jsonl"
            self.assertNotIn("private", projected.read_text())
            self.assertEqual(projected.stat().st_mode & 0o777, 0o600)
            for line in projected.read_bytes().splitlines():
                trace = json.loads(line)
                ids.add(trace["info"]["trace_id"])
                spans = trace["data"]["spans"]
                self.assertEqual([s["name"] for s in spans], ["retrieve", "search"])
                for span in spans:
                    self.assertGreater(span["end_time_unix_nano"], span["start_time_unix_nano"])
        self.assertEqual(len(ids), 6)


class PublishedLiveTest(unittest.TestCase):
    def test_trial_table_and_archived_inventory(self):
        results = Path(__file__).resolve().parents[2] / "results" / "retrieval"
        report = json.loads((results / "live.json").read_bytes())
        guide = (results / "live.md").read_text(encoding="utf-8")
        trials = report["trials"]
        self.assertCountEqual([t["trial"] for t in trials], [a + b for a in "abcde" for b in "12"])
        self.assertEqual(
            report["signatures"]["baseline"], report["followup_signatures"]["baseline"]
        )
        for t in trials:
            name = t["trial"]
            config = t["configuration"]
            study = t["study"]
            with self.subTest(trial=name):
                self.assertEqual(config["record_text"], name[0] == "a")
                self.assertEqual(config["inline_encoder"], name[0] in "abc")
                self.assertEqual(config["flush_every"], 100 if name[0] in "ab" else 200)
                self.assertEqual(config["probes"], 128 if name[0] == "e" else 256)
                if name[0] in "ab":
                    self.assertIn(f"{study['archive_bytes']:,}", guide)
                self.assertEqual(study["archive"]["database_span_bytes"], 0)
                self.assertEqual(study["archive"]["cleared_span_rows"], 60_000)
                latency = study["latency_ns"]
                for side in ("baseline", "challenger"):
                    self.assertEqual(latency[side]["request"], t["stage_ns"][side]["elapsed_ns"])
                    self.assertEqual(t["flushes"][side]["count"] * config["flush_every"], 10_000)
                    for phase in ("database", "archive"):
                        stats = study[phase]
                        self.assertEqual((stats["traces"], stats["span_rows"]), (20_000, 60_000))
                        self.assertEqual(stats[side]["queries"], 10_000)
                        self.assertEqual(stats[side]["candidate_hits"], 500_000)
                        self.assertEqual(stats[side]["hits"], 100_000)
                    self.assertEqual(
                        study["database"][side]["jsonl_bytes"],
                        study["archive"][side]["jsonl_bytes"],
                    )
                flush = sum(s["total_ns"] for s in t["flushes"].values())
                self.assertIn(
                    f"| {name.upper()} | {latency['baseline']['retrieve']['p95'] / 1e6:.3f} "
                    f"| {latency['challenger']['retrieve']['p95'] / 1e6:.3f} "
                    f"| {latency['challenger']['request']['p95'] / 1e6:.3f} "
                    f"| {flush / 1e9:.0f} | {study['command_seconds']:.0f} |",
                    guide,
                )
