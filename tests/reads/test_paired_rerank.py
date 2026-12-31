"""Check paired reranker evidence offline, including the strict latency boundary."""

import json
import subprocess
import sys
import unittest
from base64 import b64encode
from pathlib import Path
from tempfile import TemporaryDirectory

from bench.reads.paired_rerank import run


def write_json(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


def write_rows(path, rows):
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def make_trial(root, reverse=False, *, p95=9_999_999, change=None, offset=0):
    """Two queries, two sides and opposite raw/export ordering."""
    raw = root / "raw"
    raw.mkdir(parents=True)
    order = ["baseline", "challenger"]
    if reverse:
        order.reverse()
    config = dict(k=2, candidates=3, order=order, policy="new", dataset="sample", token="private")
    runs = {side: f"{offset}-{int(reverse)}-{side}" for side in order}
    write_json(raw / "runs.json", {"experiment_id": "1", "runs": runs, "configuration": config})
    study = {
        "mlflow": "3.18.0",
        "python": "3.11",
        "postgres": "16",
        "page_size": 100,
        "command_seconds": 1.0,
        "archive_bytes": 4000,
        "database": dict(traces=4, span_rows=12, cleared_span_rows=0, database_span_bytes=3800),
        "archive": dict(traces=4, span_rows=12, cleared_span_rows=12, database_span_bytes=0),
        "latency_ns": {},
    }
    for i, side in enumerate(order):
        requests, traces = [], []
        duration = p95 if side == "challenger" else 13_000_000
        for j, key in enumerate(("private-query", "語")):
            number = offset + int(reverse) * 4 + i * 2 + j + 1
            docs = [dict(id=letter, revision=1) for letter in "abc"]
            hits = docs[:2] if side == "baseline" else ([docs[1], docs[2]] if j else docs[1::-1])
            row = dict(id=key, candidates=docs, hits=hits, cutoff=-3, elapsed_ns=20_000_000)
            if change:
                change(side, row)
            requests.append(row)
            trace_id = f"tr-{number:032x}"
            start = 2**54 + i * 100_000_000 + j * 25_000_000
            spans = []
            for stage, field in (("search", "candidates"), ("retrieve", "hits")):
                outputs = [
                    {"id": d["id"], "metadata": {"revision": d["revision"]}} for d in row[field]
                ]
                spans.append(
                    {
                        "trace_id": b64encode(number.to_bytes(16, "big")).decode(),
                        "span_id": b64encode((len(spans) + 1).to_bytes(8, "big")).decode(),
                        "name": stage,
                        "start_time_unix_nano": start,
                        "end_time_unix_nano": start + (1000 if stage == "search" else duration),
                        "status": {"code": "STATUS_CODE_OK"},
                        "attributes": {
                            "mlflow.traceRequestId": json.dumps(trace_id),
                            "mlflow.spanType": '"RETRIEVER"',
                            "mlflow.spanInputs": json.dumps(
                                {"query_id": key, "cutoff": row["cutoff"]}
                            ),
                            "mlflow.spanOutputs": json.dumps(outputs),
                        },
                    }
                )
            traces.append(
                {
                    "info": {
                        "trace_id": trace_id,
                        "state": "OK",
                        "trace_location": {"mlflow_experiment": {"experiment_id": "1"}},
                    },
                    "data": {"spans": spans},
                }
            )
        path = root / f"{side}.jsonl"
        write_rows(path, traces if reverse else reversed(traces))
        write_rows(raw / path.name, reversed(requests) if reverse else requests)
        for phase in ("database", "archive"):
            study[phase][side] = dict(
                queries=2,
                traces=2,
                hits=4,
                candidate_hits=6,
                empty_results=0,
                jsonl_bytes=path.stat().st_size,
            )
        study["latency_ns"][side] = {
            stage: dict.fromkeys(("p50", "p95", "p99"), n)
            for stage, n in (("request", 20_000_000), ("retrieve", duration), ("search", 1000))
        }
    write_json(root / "study.json", study)


class PublishedRerankTest(unittest.TestCase):
    def test_table_includes_failed_trials_and_matching_rankings_across_repeats(self):
        root = Path(__file__).resolve().parents[2] / "results/retrieval"
        report = json.loads((root / "rerank.json").read_bytes())
        guide = (root / "live.md").read_text(encoding="utf-8")
        self.assertEqual(report["max_p95_ms"], "10")
        self.assertFalse(report["passed"])
        signatures = {}
        traces = spans = 0
        for pair in report["pairs"]:
            config = pair["configuration"]
            dataset, policy = config["dataset"], config["policy"]
            rule = {"jaccard-vs-guarded": "Guarded", "jaccard-vs-reorder": "Reorder"}[policy]
            self.assertEqual(pair["queries"], {"quora": 10000, "cqadupstack": 13145}[dataset])
            self.assertEqual((config["k"], config["candidates"]), (10, 50))
            for stage, digest in pair["signatures"].items():
                key = dataset, policy if stage == "challenger" else stage
                self.assertEqual(signatures.setdefault(key, digest), digest)
            a, b = pair["trials"]
            self.assertEqual(a["order"], b["order"][::-1])
            for trial in (a, b):
                traces += trial["traces"]
                spans += trial["span_rows"]
                self.assertEqual(trial["traces"], 2 * pair["queries"])
                self.assertEqual(trial["span_rows"], 3 * trial["traces"])
                latency = trial["latency_ns"]
                old = latency["baseline"]["retrieve"]["p95"]
                new = latency["challenger"]["retrieve"]["p95"]
                request = latency["challenger"]["request"]["p95"]
                self.assertEqual(trial["passed"], new < 10_000_000)
                first = "J" if trial["order"][0] == "baseline" else rule[0]
                check = "Pass" if trial["passed"] else "Fail"
                timings = " | ".join(f"{n / 1e6:.3f}" for n in (old, new, request))
                self.assertIn(f"| {rule} | {first} | {timings} | {check} |", guide)
        self.assertEqual((traces, spans), (490320, 1470960))


class PairedRerankTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.a, self.b = Path(tmp.name) / "a", Path(tmp.name) / "b"
        make_trial(self.a)

    def test_independent_of_query_order_and_private_fields(self):
        make_trial(self.b, reverse=True)
        result = run([(self.a, self.b)])
        self.assertTrue(result["passed"])
        self.assertNotIn("private", json.dumps(result))
        (pair,) = result["pairs"]
        self.assertEqual(pair["queries"], 2)
        self.assertEqual(pair["driver"]["page_size"], 100)
        self.assertEqual(
            pair["trials"][0]["clocks"]["challenger"],
            dict(max_retrieve_ns=9_999_999, max_gap_ns=15_000_001, gaps_over_10s=0),
        )
        self.assertEqual((pair["changed_rankings"], pair["changed_membership"]), (2, 1))
        self.assertEqual((pair["hits_per_query"], pair["candidates_per_query"]), (2, 3))
        self.assertNotEqual(pair["signatures"]["baseline"], pair["signatures"]["challenger"])
        (flipped,) = run([(self.b, self.a)])["pairs"]
        self.assertEqual(flipped["signatures"], pair["signatures"])

    def test_multiple_pairs_are_independent_and_must_be_fresh(self):
        c, d = self.a.parent / "c", self.a.parent / "d"
        make_trial(self.b, reverse=True)
        make_trial(c, offset=8)
        make_trial(d, reverse=True, offset=8, p95=13_000_000)
        result = run([(self.a, self.b), (c, d)])
        self.assertEqual(len(result["pairs"]), 2)
        self.assertFalse(result["passed"])
        with self.assertRaisesRegex(ValueError, "reused"):
            run([(self.a, self.b), (self.a, self.b)])

    def test_cli_gates_each_trial_and_equality_fails(self):
        make_trial(self.b, reverse=True, p95=10_000_000)
        command = [sys.executable, "-m", "bench.reads.paired_rerank", "--pair", self.a, self.b]
        result = subprocess.run(command, capture_output=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertFalse(report["passed"])
        self.assertEqual([t["passed"] for t in report["pairs"][0]["trials"]], [True, False])
        for limit, status in [("10.000000001", 0), ("NaN", 2), ("0", 2)]:
            other = subprocess.run([*command, "--max-p95-ms", limit], capture_output=True)
            self.assertEqual(other.returncode, status, other.stderr)

    def test_wrong_candidate_order_even_when_projected_correctly(self):
        def reorder(side, row):
            if side == "challenger":
                row["candidates"].reverse()

        make_trial(self.b, reverse=True, change=reorder)
        with self.assertRaisesRegex(ValueError, "candidate"):
            run([(self.a, self.b)])

    def test_reorder_only_checks_membership_even_without_relevance_labels(self):
        make_trial(self.b, reverse=True)
        for trial in (self.a, self.b):
            path = trial / "raw" / "runs.json"
            manifest = json.loads(path.read_bytes())
            manifest["configuration"]["policy"] = "jaccard-vs-reorder"
            write_json(path, manifest)
        # Both runs agree on [b, c] for the second query, but c was third in search.
        with self.assertRaisesRegex(ValueError, "reorder-only"):
            run([(self.a, self.b)])

    def test_inconsistent_top_k_across_repeats(self):
        def reorder(side, row):
            if side == "baseline":
                row["hits"].reverse()

        make_trial(self.b, reverse=True, change=reorder)
        with self.assertRaisesRegex(ValueError, "ranking"):
            run([(self.a, self.b)])

    def test_projection_disagrees_with_application(self):
        make_trial(self.b, reverse=True)
        path = self.b / "raw" / "challenger.jsonl"
        rows = list(map(json.loads, path.read_bytes().splitlines()))
        rows[0]["hits"].reverse()
        write_rows(path, rows)
        with self.assertRaisesRegex(ValueError, "projection"):
            run([(self.a, self.b)])

    def test_projection_requires_unique_traces_and_nested_timings(self):
        make_trial(self.b, reverse=True)
        path = self.b / "challenger.jsonl"
        a, b = map(json.loads, path.read_bytes().splitlines())
        b["info"]["trace_id"] = a["info"]["trace_id"]
        write_rows(path, (a, b))
        with self.assertRaisesRegex(ValueError, "repeated trace"):
            run([(self.a, self.b)])
        search = a["data"]["spans"][0]
        search["start_time_unix_nano"] -= 1
        write_rows(path, (a, b))
        with self.assertRaisesRegex(ValueError, "outside retrieval span"):
            run([(self.a, self.b)])

    def test_falsified_order(self):
        make_trial(self.b, offset=8)
        path = self.b / "raw" / "runs.json"
        data = json.loads(path.read_bytes())
        with self.assertRaisesRegex(ValueError, "opposite orders"):
            run([(self.a, self.b)])
        data["configuration"]["order"].reverse()
        write_json(path, data)
        with self.assertRaisesRegex(ValueError, "timestamps"):
            run([(self.a, self.b)])

    def test_different_settings_or_clock_cannot_be_paired(self):
        make_trial(self.b, reverse=True, change=lambda side, row: row.update(cutoff=4))
        with self.assertRaisesRegex(ValueError, "cutoffs"):
            run([(self.a, self.b)])
        path = self.b / "raw" / "runs.json"
        manifest = json.loads(path.read_bytes())
        manifest["configuration"]["policy"] = "other"
        write_json(path, manifest)
        with self.assertRaisesRegex(ValueError, "matching configurations"):
            run([(self.a, self.b)])

    def test_returned_revisions_must_match_candidates(self):
        def change(side, row):
            row["hits"][0] = dict(row["hits"][0], revision=2)

        make_trial(self.b, reverse=True, change=change)
        with self.assertRaisesRegex(ValueError, "outside candidate pool"):
            run([(self.a, self.b)])

    def test_mismatched_driver(self):
        make_trial(self.b, reverse=True)
        path = self.b / "study.json"
        study = json.loads(path.read_bytes())
        study["postgres"] = "17"
        write_json(path, study)
        with self.assertRaisesRegex(ValueError, "driver settings"):
            run([(self.a, self.b)])

    def test_drain_time_cannot_exceed_worker_time(self):
        make_trial(self.b, reverse=True)
        path = self.b / "raw" / "runs.json"
        manifest = json.loads(path.read_bytes())
        manifest["flushes"] = {
            "baseline": {"total_ns": 900_000_000},
            "challenger": {"total_ns": 200_000_000},
        }
        write_json(path, manifest)
        with self.assertRaisesRegex(ValueError, "flush times"):
            run([(self.a, self.b)])

    def test_falsified_summary(self):
        make_trial(self.b, reverse=True)
        path = self.b / "study.json"
        study = json.loads(path.read_bytes())
        for keys in [
            ("latency_ns", "challenger", "retrieve", "p95"),
            ("database", "baseline", "hits"),
            ("archive", "cleared_span_rows"),
        ]:
            row = study
            for k in keys[:-1]:
                row = row[k]
            row[keys[-1]] -= 1
            write_json(path, study)
            with self.assertRaises(ValueError):
                run([(self.a, self.b)])
            row[keys[-1]] += 1
