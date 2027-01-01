"""Test missing trace accounting independently of the live scheduling race."""

import csv
import gzip
import json
import os
import subprocess
import sys
import unittest
from importlib.util import find_spec
from itertools import groupby, product
from pathlib import Path
from shutil import which
from statistics import fmean
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from bench.reads import trace_coverage as coverage
from tests.reads.test_export_retrieval import Client, Page, trace
from tests.selection.test_driver_fixture import installed_mlflow


def example(number=1):
    docs = [("a", 1), ("b", 1)]
    record = trace(number, ("retrieve", "q", 4, docs), ("search", "q", 4, docs))
    record.info.tags = {}
    spans = record.data.spans
    spans[0] = SimpleNamespace(
        name="answer", to_dict=lambda: {"status": {"code": "STATUS_CODE_OK"}}
    )
    for i, span in enumerate(spans):
        span.trace_id = record.info.trace_id
        span.span_id = f"{i or 3:016x}"
        span.parent_id = spans[i - 1].span_id if i else None
        span.start_time_ns = 1700000000000000000
        span.end_time_ns = span.start_time_ns + 1
    hits = [{"id": key, "revision": revision} for key, revision in docs]
    receipt = dict(
        id="q",
        cutoff=4,
        elapsed_ns=3,
        trace_id=record.info.trace_id,
        span_ids={s.name: s.span_id for s in spans},
        retrieve_ns=1,
        hits=hits,
        candidates=hits.copy(),
    )
    return receipt, record


class TraceCoverageTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "report"

    def test_missing_empty_partial_and_complete_are_distinct(self):
        expected = {}
        records = []
        for n in range(1, 5):
            receipt, record = example(n)
            receipt["id"] = f"q{n}"
            for span in record.data.spans[1:]:
                span.to_dict()["attributes"]["mlflow.spanInputs"] = json.dumps(
                    {"query_id": receipt["id"], "cutoff": 4}
                )
            expected[receipt["trace_id"]] = receipt
            if n < 4:
                records.append((receipt["trace_id"], record.data.spans[: (0, 2, 3)[n - 1]]))
        ids, stats = coverage._collect(self.out, expected, reversed(records))
        self.assertEqual(ids, {records[2][0]})
        self.assertEqual(stats.pop("traces"), 3)
        self.assertEqual(stats.pop("spans"), 5)
        stats.pop("seconds")
        self.assertEqual(stats, dict(complete=1, empty=1, absent=1, partial=1))
        self.assertNotIn("private", self.out.read_text())
        self.assertEqual(len(json.loads(self.out.read_text())["data"]["spans"]), 2)

    def test_validate_every_returned_span_even_in_partial_chains(self):
        receipt, record = example()
        answer, final, search = record.data.spans
        self.assertIsNone(coverage._projection(receipt, [search, final]))
        for bad in ([answer, answer], [search, final, final]):
            with self.assertRaises(ValueError):
                coverage._projection(receipt, bad)
        for wrong in (
            {"id": "other"},
            {"cutoff": 3},
            {"hits": receipt["hits"][::-1]},
            {"retrieve_ns": 2},
        ):
            with self.assertRaises(ValueError):
                coverage._projection(receipt | wrong, [final])
        search.end_time_ns += 1
        with self.assertRaisesRegex(ValueError, "outside parent"):
            coverage._projection(receipt, [final, search])
        final.parent_id = None
        with self.assertRaisesRegex(ValueError, "disagrees"):
            coverage._projection(receipt, [final])

    def test_receipts_cannot_substitute_or_reuse_queries(self):
        row, _ = example()
        self.out.write_text(json.dumps(row))
        seen = set()
        coverage._receipts(self.out, {"q": 4}, seen)
        with self.assertRaisesRegex(ValueError, "duplicate application trace"):
            coverage._receipts(self.out, {"q": 4}, seen)
        with self.assertRaisesRegex(ValueError, "roster"):
            coverage._receipts(self.out, {"q": 5}, set())
        with self.assertRaisesRegex(ValueError, "retrieval duration"):
            coverage._receipt(row | {"retrieve_ns": -1})
        for change in ({"span_ids": {}}, {"retrieve_ns": True}, {"candidates": []}):
            with self.assertRaises(ValueError):
                coverage._receipt(row | change)

    def test_follow_sdk_pages_and_track_artifact_routes_by_id(self):
        _, one = example()
        _, two = example(2)
        two.info.tags["mlflow.trace.spansLocation"] = "TRACKING_STORE"
        client = Client(one, two)
        client.pages = [Page([two], "next"), Page([one])]
        artifacts = set()
        results = list(coverage._search(client, "3", "source", artifacts))
        self.assertEqual(artifacts, {one.info.trace_id})
        self.assertEqual([row[0] for row in results], [two.info.trace_id, one.info.trace_id])
        self.assertEqual(client.searches[1]["page_token"], "next")
        client.pages = [Page([], "again"), Page([], "again")]
        with self.assertRaisesRegex(ValueError, "repeated page"):
            list(coverage._search(client, "3", "source", artifacts))

    @unittest.skipUnless(
        installed_mlflow in ("3.18.0", "3.19.0") and find_spec("psycopg2") and which("initdb"),
        "requires MLflow, psycopg2 and local PostgreSQL",
    )
    def test_live_receipts_and_empty_results_with_isolated_clients(self):
        roster = self.root / "queries"
        roster.write_text('{"id":"q","cutoff":0}\n')
        env = {
            **os.environ,
            "MLFLOW_TRACKING_TOKEN": "not for local clients",
            "http_proxy": "http://127.0.0.1:1",
            "no_proxy": "",
            "NO_PROXY": "",
        }
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "bench.reads.trace_coverage",
                str(roster),
                "--out",
                str(self.out),
                "--",
                sys.executable,
                "-c",
                RETRIEVER,
            ],
            capture_output=True,
            text=True,
            timeout=90,
            env=env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report, json.loads((self.out / "study.json").read_bytes()))
        for side in ("baseline", "challenger"):
            for route in ("sql", "sdk"):
                self.assertEqual(report[side][route]["complete"], 1)
                self.assertEqual(report[side][route]["spans"], 3)
                data = (self.out / route / f"{side}.jsonl").read_text()
                self.assertNotIn("private", data)
                self.assertEqual(len(json.loads(data)["data"]["spans"]), 2)


RETRIEVER = """
import json, os, mlflow
from pathlib import Path
from mlflow.entities import SpanType
assert "MLFLOW_TRACKING_TOKEN" not in os.environ
out = Path(os.environ["RETRIEVAL_OUTPUT"])
experiment = mlflow.set_experiment("coverage")
runs = {}
for side in ("baseline", "challenger"):
    with mlflow.start_run() as run:
        runs[side] = run.info.run_id
        with mlflow.start_span("answer") as root:
            root.set_inputs({"prompt": "private"})
            with mlflow.start_span("retrieve", span_type=SpanType.RETRIEVER) as final:
                with mlflow.start_span("search", span_type=SpanType.RETRIEVER) as search:
                    search.set_inputs({"query_id":"q", "cutoff":0})
                    search.set_outputs([])
                final.set_inputs({"query_id":"q", "cutoff":0})
                final.set_outputs([])
        mlflow.flush_trace_async_logging()
        row = dict(id="q", cutoff=0, trace_id=root.trace_id, hits=[], candidates=[],
                   span_ids={s.name:s.span_id for s in (root,final,search)},
                   retrieve_ns=final.end_time_ns-final.start_time_ns,
                   elapsed_ns=root.end_time_ns-root.start_time_ns)
        (out / f"{side}.jsonl").write_text(json.dumps(row))
(out / "runs.json").write_text(json.dumps(dict(experiment_id=experiment.experiment_id,runs=runs)))
"""


class PublishedCoverageTest(unittest.TestCase):
    root = Path(__file__).resolve().parents[2] / "results/retrieval"

    def test_inventory_and_rankings_across_settings(self):
        reports = json.loads((self.root / "coverage.json").read_bytes())
        signatures = {}
        orders = set()
        for report in reports[1:]:
            dataset = report["dataset"]
            orders.add((dataset, report["setting"], report["first"]))
            n = report["queries"]
            self.assertEqual(n, {"quora": 10000, "cqadupstack": 13145}[dataset])
            for side in ("baseline", "challenger"):
                signature = report[side]["sha256"]
                self.assertEqual(signatures.setdefault((dataset, side), signature), signature)
                for route in ("sql", "sdk"):
                    stats = report[route][side]
                    self.assertEqual(stats["traces"], n)
                    self.assertEqual(stats["complete"] + stats["empty"], n)
                    self.assertEqual(stats["spans"], 3 * stats["complete"])
                self.assertEqual(report["sdk"][side]["complete"], n)
                self.assertEqual(
                    report["sql"][side]["empty"], report[side]["sdk_only_via_artifacts"]
                )
            self.assertAlmostEqual(report["sdk"]["ndcg_delta"]["observed"], report["delta"])
        self.assertEqual(
            orders,
            set(
                product(
                    ["quora", "cqadupstack"],
                    ["stock", "patch", "serial", "small", "merged"],
                    ["baseline", "challenger"],
                )
            ),
        )
        self.assertEqual(len(orders), len(reports) - 1)

    def test_recompute_incomplete_pair_scores_from_request_positions(self):
        reports = {
            r["trial"]: r
            for r in json.loads((self.root / "coverage.json").read_bytes())
            if r["sql"]["pairs"] != r["queries"]
        }
        with gzip.open(self.root / "coverage.csv.gz", "rt", encoding="utf-8") as stream:
            for name, group in groupby(csv.DictReader(stream), key=lambda r: r["trial"]):
                report = reports.pop(name)
                rows = list(group)
                n = report["queries"]
                self.assertEqual([int(r["position"]) for r in rows], list(range(1, n + 1)))
                known, paired = [], []
                for row in rows:
                    left, right = float(row["baseline_ndcg"]), float(row["challenger_ndcg"])
                    a, b = int(row["baseline_sql"]), int(row["challenger_sql"])
                    known.append(b * right - a * left)
                    if a and b:
                        paired.append(right - left)
                sql = report["sql"]
                self.assertEqual(sql["pairs"], len(paired))
                score = sql["ndcg_delta"]
                self.assertAlmostEqual(score["observed"], fmean(paired))
                self.assertAlmostEqual(score["lower"], fmean(known) - sql["baseline"]["empty"] / n)
                self.assertAlmostEqual(
                    score["upper"], fmean(known) + sql["challenger"]["empty"] / n
                )
                for side in ("baseline", "challenger"):
                    clocks = sorted(int(r[f"{side}_ns"]) for r in rows)
                    self.assertEqual(report[side]["retrieve_p95_ns"], clocks[(95 * n - 1) // 100])
                    self.assertAlmostEqual(
                        report[side]["ndcg"], fmean(float(r[f"{side}_ndcg"]) for r in rows)
                    )
        self.assertFalse(reports)
