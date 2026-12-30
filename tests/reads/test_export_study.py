"""Verify that an experiment with two runs produces a complete, distinct pair."""

import json
import os
import unittest
from importlib.util import find_spec
from pathlib import Path
from shutil import which
from statistics import median
from unittest.mock import patch

from bench.reads import export_retrieval, export_study
from bench.reads.archive_read_api import tracking_api
from bench.reads.retrieval_roundtrip import read_cases
from bench.reads.s3_read_fixture import archive_read_fixture, s3_transport
from bench.shared.local_postgres import local_database
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.reads.test_retrieval_roundtrip import RetrievalFixture
from tests.selection.test_driver_fixture import installed_mlflow


class PublishedExportTest(unittest.TestCase):
    def test_archived_pair_preserves_the_faiss_comparison_at_scale(self):
        root = Path(__file__).resolve().parents[2] / "results" / "retrieval"
        report = json.loads((root / "scale.json").read_bytes())
        note = (root / "scale.md").read_text(encoding="utf-8")
        study, comparison = report["study"], report["comparison"]
        copies = study["copies"]
        n = 210 * copies
        self.assertEqual(comparison["queries"], n)
        self.assertEqual(study["archive"]["cleared_span_rows"], 2 * n)
        self.assertEqual(study["archive"]["database_span_bytes"], 0)
        self.assertIn(f"{2 * n:,} MLflow traces", note)
        self.assertIn(f"{10 * n:,} ranked hits", note)
        for phase in ("database", "archive"):
            for side in ("baseline", "challenger"):
                reads = study[phase][side]
                for data in reads.values():
                    self.assertEqual((data["traces"], data["queries"], data["hits"]), (n, n, 5 * n))
                    self.assertEqual(
                        data["jsonl_bytes"], study["database"][side]["single"]["jsonl_bytes"]
                    )
                requests = [reads[mode]["http_requests"] for mode in ("single", "batch")]
                self.assertEqual(requests, [203618, 14114])
                self.assertIn(f"{requests[0]:,} to {requests[1]:,}", note)

        snapshots = report["snapshots"]
        self.assertEqual([s["snapshot"] for s in snapshots if s["failed"]], ["1.1.3", "1.7.2"])
        self.assertEqual(
            [s["target_losses"] for s in snapshots], [copies, 0, 0, 0, copies, copies, 0]
        )
        self.assertEqual(comparison["target_losses"], 3 * copies)
        self.assertIn(f"{comparison['target_losses']:,} losses", note)
        for key in ("target_hits_before", "target_hits_after"):
            self.assertEqual(comparison[key], sum(s[key] for s in snapshots))
            self.assertIn(f"{comparison[key]:,} / {comparison['eligible_queries']:,}", note)
        self.assertEqual(
            comparison["failures"],
            ["max_searchable_drop", "max_target_losses", "max_snapshot_drop"],
        )
        for ranking, before, after in [("published", 981, 983), ("searchable", 1015, 1013)]:
            for key, hits in [("before", before), ("after", after)]:
                total = comparison[ranking][key]
                self.assertEqual(total, hits * copies)
                self.assertEqual(total, sum(s[ranking][key] for s in snapshots))
                self.assertIn(f"{total:,} / {5 * n:,}", note)

    def test_timings_request_counts_and_storage_inventory(self):
        root = Path(__file__).resolve().parents[2] / "results" / "retrieval"
        trials = json.loads((root / "verified-reads.json").read_bytes())
        guide = (root / "export.md").read_text(encoding="utf-8")
        self.assertCountEqual([t["copies"] for t in trials], [1] * 3 + [10] * 3)
        for copies, single, batch in [(1, 428, 35), (10, 4244, 296)]:
            n = copies * 210
            for phase, label in [("database", "PostgreSQL"), ("archive", "S3 compatible")]:
                times = {"single": [], "batch": []}
                for trial in trials:
                    if trial["copies"] != copies:
                        continue
                    self.assertEqual(trial["s3"]["object_count"], n * 2)
                    self.assertEqual(
                        trial[phase]["cleared_span_rows"], n * 2 if phase == "archive" else 0
                    )
                    for side in ("baseline", "challenger"):
                        for mode, expected in [("single", single), ("batch", batch)]:
                            data = trial[phase][side][mode]
                            self.assertEqual(data["http_requests"], expected)
                            self.assertEqual(
                                data["s3_requests"],
                                {"GET": n, "HEAD": n} if phase == "archive" else {},
                            )
                            self.assertEqual((data["queries"], data["hits"]), (n, 5 * n))
                            self.assertEqual(
                                data["jsonl_bytes"],
                                trial["database"][side]["single"]["jsonl_bytes"],
                            )
                            times[mode].append(data["seconds"])
                row = f"| {n:,} | {label} | {single:,} → {batch:,} |"
                for values in times.values():
                    row += f" {median(values):.2f} ({min(values):.2f}–{max(values):.2f}) |"
                self.assertIn(row, guide)


class StudyTest(RetrievalFixture):
    def test_rejects_bad_inputs_before_starting_postgres(self):
        with patch.object(export_study, "local_database") as start:
            for options in ({"copies": 0}, {"page_size": 50001}):
                with self.assertRaises(ValueError):
                    export_study.run(self.queries, self.results, self.results, self.out, **options)
            self.out.mkdir()
            with self.assertRaises(FileExistsError):
                export_study.run(self.queries, self.results, self.results, self.out)
            start.assert_not_called()

    @unittest.skipUnless(
        installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and which("initdb"),
        "requires MLflow, psycopg2 and local PostgreSQL",
    )
    @patch.dict(os.environ, http_proxy="http://127.0.0.1:1", no_proxy="", NO_PROXY="")
    def test_same_experiment_two_distinct_runs(self):
        new = self.results.with_name("new")
        new.write_text('{"id":"q1","hits":[]}\n{"id":"問2","hits":[{"id":"b","revision":2}]}\n')
        report = export_study.run(self.queries, self.results, new, self.out, copies=2, page_size=3)
        self.assertEqual(report["archive"]["cleared_span_rows"], 8)
        self.assertGreater(report["database"]["database_span_bytes"], 4096)
        self.assertEqual(report["archive"]["database_span_bytes"], 0)
        ids = set()
        for name, hits in [("baseline", 4), ("challenger", 2)]:
            for phase in ("database", "archive"):
                for mode in ("single", "batch"):
                    run = report[phase][name][mode]
                    self.assertEqual(
                        (run["pages"], run["hits"], run["empty_results"]), (2, hits, 2)
                    )
                    self.assertGreater(run["http_requests"], 0)
            path = self.out / f"{name}.jsonl"
            self.assertEqual(path.stat().st_size, run["jsonl_bytes"])
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            keys = set()
            for line in path.read_bytes().splitlines():
                trace = json.loads(line)
                ids.add(trace["info"]["trace_id"])
                (span,) = trace["data"]["spans"]
                key = json.loads(span["attributes"]["mlflow.spanInputs"])["query_id"]
                keys.add(key)
            self.assertEqual(keys, {"0/q1", "0/問2", "1/q1", "1/問2"})
        self.assertEqual(len(ids), 8)

    def test_failed_last_read_does_not_publish_first_file(self):
        # Isolate the publication boundary from the external services.
        def fail(sql, uri, store, cases, copies, page_size, staging, archive, endpoint):
            (Path(staging) / "pair" / "baseline.jsonl").write_text("partial")
            raise RuntimeError("failed last read")

        with (
            patch.object(export_study, "local_database") as start,
            patch.object(export_study, "open_store"),
            patch.object(export_study, "_measure", side_effect=fail),
        ):
            start.return_value.__enter__.return_value = (None, None)
            with self.assertRaisesRegex(RuntimeError, "last read"):
                export_study.run(self.queries, self.results, self.results, self.out)
        self.assertCountEqual(self.out.parent.iterdir(), [self.queries, self.results])


@unittest.skipUnless(
    installed_mlflow == MLFLOW_VERSION
    and find_spec("psycopg2")
    and which("initdb")
    and find_spec("boto3")
    and which("rclone"),
    "requires PostgreSQL, MLflow, rclone and S3 dependencies",
)
class S3ExportTest(RetrievalFixture):
    @patch.dict(os.environ, MLFLOW_ENABLE_TELEMETRY="false", MLFLOW_DISABLE_AGENT_HINT="1")
    def test_partial_archival_and_missing_object_on_mixed_page(self):
        from mlflow import MlflowClient

        with local_database() as (_, uri), open_store(uri) as store, local_s3() as endpoint:
            experiment = store.create_experiment("mixed")
            cases = read_cases(self.queries, self.results)
            run_id, _ = export_study._seed(store, experiment, "mixed", 1, cases)
            with tracking_api(uri, self.out.parent.as_uri()) as api:
                options = dict(
                    experiment_id=experiment,
                    run_id=run_id,
                    retriever="retrieve",
                    client=MlflowClient(tracking_uri=api.url),
                    batch=True,
                )
                before = self.out.with_name("before")
                export_retrieval.run(self.queries, before, **options)
                archive_read_fixture(store, f"s3://{endpoint.bucket}/mixed", 1)
                mixed = self.out.with_name("mixed")
                with s3_transport(endpoint.url, 0) as requests:
                    stats = export_retrieval.run(self.queries, mixed, **options)
                self.assertEqual((stats["traces"], stats["pages"], requests["GET"]), (2, 1, 1))
                self.assertEqual(before.read_bytes(), mixed.read_bytes())
                listing = endpoint.client.list_objects_v2(Bucket=endpoint.bucket)
                (item,) = listing["Contents"]
                endpoint.client.delete_object(Bucket=endpoint.bucket, Key=item["Key"])
                with self.assertRaisesRegex(export_retrieval.ExportError, "missing retriever span"):
                    export_retrieval.run(self.queries, self.out, **options)
                self.assertFalse(self.out.exists())

    def test_batched_reads_still_fetch_each_object(self):
        report = export_study.run(
            self.queries, self.results, self.results, self.out, copies=6, s3=True
        )
        self.assertEqual(report["s3"]["object_count"], 24)
        for name in ("baseline", "challenger"):
            archived = report["archive"][name]
            self.assertLess(archived["batch"]["http_requests"], archived["single"]["http_requests"])
            for mode in ("single", "batch"):
                self.assertEqual(report["database"][name][mode]["s3_requests"], {})
                self.assertEqual(archived[mode]["s3_requests"]["GET"], 12)
