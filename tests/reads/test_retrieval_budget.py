"""A fast partial trace inventory or a different ranking cannot pass a replay."""

import hashlib
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from bench.reads.retrieval_budget import run
from tests.reads.test_paired_rerank import make_trial, write_json, write_rows


def read(path):
    return json.loads(path.read_bytes())


def fixture(root, reverse, baseline_ns=9_999_999, offset=0):
    make_trial(root, reverse=reverse, offset=offset)
    study = read(root / "study.json")
    study["queries"] = 2
    stats = dict(traces=2, spans=6, complete=2, partial=0, absent=0, empty=0)
    reference = dict(setting="merged", dataset="sample", queries=2)
    runs = read(root / "raw/runs.json")
    first = runs["configuration"]["order"][0]
    reference["first"] = first
    for route in ("sql", "sdk"):
        (root / route).mkdir()
    for side in ("baseline", "challenger"):
        path = root / f"{side}.jsonl"
        raw = root / "raw" / path.name
        rows = sorted(map(json.loads, raw.read_text().splitlines()), key=lambda r: r["id"])
        records = list(map(json.loads, path.read_text().splitlines()))
        duration = baseline_ns if side == "baseline" else 9_999_999
        digest = hashlib.sha256()
        for row, trace in zip(rows, records if reverse else reversed(records), strict=True):
            trace["info"].pop("trace_location")
            final = trace["data"]["spans"][1]
            final["end_time_unix_nano"] = final["start_time_unix_nano"] + duration
            row.update(
                trace_id=trace["info"]["trace_id"],
                span_ids=dict(answer=f"{3:016x}", retrieve=f"{2:016x}", search=f"{1:016x}"),
                retrieve_ns=duration,
                encode_ns=10,
                search_ns=20,
                select_ns=30,
            )
            values = [row[k] for k in ("id", "cutoff", "candidates", "hits")]
            digest.update(
                json.dumps(values, separators=(",", ":"), sort_keys=True).encode() + b"\n"
            )
        write_rows(raw, rows)
        for route in ("sql", "sdk"):
            write_rows(root / route / path.name, records)
        study[side] = dict(
            sql=stats,
            sdk=stats,
            sql_only=0,
            sdk_only=0,
            sdk_only_via_artifacts=0,
            latency_ns={
                key: dict.fromkeys(("p50", "p95", "p99"), rows[0][key])
                for key in ("elapsed_ns", "retrieve_ns")
            },
        )
        reference[side] = dict(sha256=digest.hexdigest())
    write_json(root / "study.json", study)
    return reference


class BudgetTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.a, self.b = Path(tmp.name) / "a", Path(tmp.name) / "b"
        self.pairs = [(self.a, self.b)]
        self.reference = [fixture(self.a, False), fixture(self.b, True)]

    def test_both_orders_both_sides_and_strict_cutoff(self):
        result = run(self.pairs, self.reference)
        self.assertTrue(result["passed"])
        self.assertNotIn("private", json.dumps(result))
        c = self.a.parent / "c"
        fixture(c, True, baseline_ns=10_000_000)
        failed = run([(self.a, c)], self.reference)
        self.assertFalse(failed["passed"])
        self.assertEqual(failed["trials"][1]["baseline"]["at_or_over_limit"], 2)
        self.assertEqual(failed["trials"][1]["challenger"]["at_or_over_limit"], 0)
        with self.assertRaises(ValueError):
            run([(self.a, self.a)], self.reference)
        with self.assertRaises(ValueError):
            run(self.pairs * 2, self.reference)

    def test_one_dataset_cannot_stand_in_for_two(self):
        more = [r | {"dataset": "second"} for r in self.reference]
        with self.assertRaisesRegex(ValueError, "every reference dataset"):
            run(self.pairs, self.reference + more)

    def test_reference_is_independent_of_current_runs(self):
        for ref in self.reference:
            ref["challenger"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "reference"):
            run(self.pairs, self.reference)

    def test_sdk_success_cannot_cover_sql_loss(self):
        study = read(self.b / "study.json")
        study["challenger"]["sql"].update(spans=5, complete=1, partial=1)
        write_json(self.b / "study.json", study)
        with self.assertRaisesRegex(ValueError, "sql"):
            run(self.pairs, self.reference)

    def test_missing_or_swapped_projections(self):
        for route in ("sql", "sdk"):
            path = self.a / route / "baseline.jsonl"
            original = path.read_text()
            records = list(map(json.loads, original.splitlines()))
            write_rows(path, records[:1])
            with self.assertRaises(ValueError):
                run(self.pairs, self.reference)
            records[0]["data"]["spans"][0]["span_id"] = "AAAAAAAAAAQ="
            write_rows(path, records)
            with self.assertRaises(ValueError):
                run(self.pairs, self.reference)
            path.write_text(original)

    def test_mixed_driver_and_export_settings_across_pairs(self):
        other = (self.a.parent / "c", self.a.parent / "d")
        for reverse, root in enumerate(other):
            fixture(root, bool(reverse), offset=8)
            path = root / "study.json"
            write_json(path, read(path) | {"mlflow": "3.19.1.dev0"})
        with self.assertRaisesRegex(ValueError, "settings"):
            run([*self.pairs, other], self.reference)
        for root in other:
            path = root / "study.json"
            write_json(path, read(path) | {"mlflow": "3.18.0"})
            path = root / "raw/runs.json"
            manifest = read(path)
            manifest["configuration"]["export_workers"] = 1
            write_json(path, manifest)
        with self.assertRaisesRegex(ValueError, "settings"):
            run([*self.pairs, other], self.reference)

    def test_wrong_summary(self):
        path = self.a / "study.json"
        study = read(path)
        study["baseline"]["latency_ns"]["retrieve_ns"]["p95"] -= 1
        write_json(path, study)
        with self.assertRaisesRegex(ValueError, "percentiles"):
            run(self.pairs, self.reference)


class PublishedBudgetTest(unittest.TestCase):
    def test_latency_by_order_matches_the_merged_rankings(self):
        root = Path(__file__).resolve().parents[2] / "results/retrieval"
        reference = {
            (r["dataset"], r["first"]): r
            for r in read(root / "coverage.json")
            if r["setting"] == "merged"
        }
        report = read(root / "latency.json")
        for key in ("unlocked", "locked"):
            run = report[key]
            self.assertEqual(run["driver"]["mlflow"], "3.19.1.dev0")
            self.assertEqual(run["client"].get("lock_index", False), key == "locked")
            self.assertEqual(run["client"]["density_source"], "faiss")
            self.assertEqual(run["max_p95_ms"], "10")
            trials = run["trials"]
            self.assertEqual(len(trials), 12)
            self.assertEqual(sum(t["spans"] for t in trials), 833_220)
            for start in range(0, len(trials), 4):
                orders = {(t["dataset"], t["first"]) for t in trials[start : start + 4]}
                self.assertEqual(orders, reference.keys())
            outcomes = []
            for trial in trials:
                old = reference[trial["dataset"], trial["first"]]
                self.assertEqual(trial["queries"], old["queries"])
                self.assertEqual(trial["spans"], 6 * old["queries"])
                self.assertLess(trial["flush_ns"], trial["command_seconds"] * 1e9)
                for side in ("baseline", "challenger"):
                    result = trial[side]
                    self.assertEqual(result["sha256"], old[side]["sha256"])
                    score = report["scores"][trial["dataset"]][side]
                    self.assertAlmostEqual(score["ndcg"], old[side]["ndcg"], places=13)
                    p95 = result["latency_ns"]["retrieve_ns"]["p95"]
                    self.assertEqual(result["passed"], p95 < 10_000_000)
                    self.assertEqual(
                        result["passed"], result["at_or_over_limit"] * 20 <= old["queries"]
                    )
                    outcomes.append(result["passed"])
            self.assertEqual(run["passed"], all(outcomes))
            self.assertEqual(sum(outcomes), 24 if key == "locked" else 22)
