import gzip
import hashlib
import json
import unittest
from importlib.util import find_spec
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.parse import unquote, urlsplit

from bench.reads import retrieval_roundtrip as study
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


class ArchivedPanelTest(unittest.TestCase):
    def test_published_trace_export_matches_each_trial(self):
        root = Path(__file__).resolve().parents[2] / "results" / "retrieval"
        report = json.loads((root / "measurements.json").read_bytes())
        raw = gzip.decompress((root / "archived.jsonl.gz").read_bytes())
        self.assertEqual(hashlib.sha256(raw).hexdigest(), report["jsonl_sha256"])
        queries = set()
        hits = 0
        for line in raw.splitlines():
            trace = json.loads(line)
            self.assertEqual(trace["info"]["tags"], {"mlflow.trace.spansLocation": "ARCHIVE_REPO"})
            (span,) = trace["data"]["spans"]
            attrs = span["attributes"]
            inputs = json.loads(attrs["mlflow.spanInputs"])
            self.assertEqual(set(inputs), {"query_id", "cutoff"})
            self.assertNotIn(inputs["query_id"], queries)
            queries.add(inputs["query_id"])
            docs = json.loads(attrs["mlflow.spanOutputs"])
            self.assertTrue(all(d["page_content"] == "" for d in docs))
            self.assertEqual(len(docs), 5)
            hits += len(docs)
        self.assertEqual((len(queries), hits), (210, 1050))
        self.assertEqual(len(report["trials"]), 3)
        for trial in report["trials"]:
            self.assertEqual(trial["traces"], len(queries))
            self.assertEqual(trial["cleared_span_rows"], len(queries))
            self.assertEqual(trial["hits"], hits)
            self.assertEqual(trial["jsonl_bytes"], len(raw))


class RetrievalFixture(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.queries = Path(tmp.name) / "questions.jsonl"
        self.results = Path(tmp.name) / "served.jsonl"
        self.out = Path(tmp.name) / "archived.jsonl"
        self.queries.write_text(
            '{"id":"q1","cutoff":-1,"text":"private prompt","vector":[9.125]}\n'
            '{"id":"問2","cutoff":9223372036854775807}\n',
            encoding="utf-8",
        )
        self.results.write_text(
            '{"id":"問2","hits":[]}\n'
            '{"id":"q1","hits":[{"id":"ž","revision":9223372036854775807},{"id":"a","revision":0}]}\n',
            encoding="utf-8",
        )


class RetrievalInputTest(RetrievalFixture):
    def test_ambiguous_or_incomplete_inputs_fail_before_ingestion(self):
        for bad in (
            "",
            '{"id":"問2","hits":[]}',
            '{"id":"q1","hits":[],"hits":[]}',
            '{"id":"q1","hits":[{"id":"a","revision":1},{"id":"a","revision":1}]}',
            '{"id":"q1","hits":[{"id":"a","revision":true}]}',
            '{"id":"q1","hits":[{"id":"a","revision":-1}]}',
            '{"id":"q1","hits":[{"id":"a","revision":9223372036854775808}]}',
            '{"id":"q1","hits":[{"id":"a"}]}',
        ):
            with self.subTest(row=bad):
                self.results.write_text(bad + '\n{"id":"問2","hits":[]}', encoding="utf-8")
                with self.assertRaises(ValueError):
                    study.read_cases(self.queries, self.results)

    def test_rejects_boolean_cutoffs_and_repeated_queries(self):
        for invalid in ('{"id":"q1","cutoff":true}', '{"id":"問2","cutoff":0}'):
            with self.subTest(row=invalid):
                self.queries.write_text(invalid + '\n{"id":"問2","cutoff":1}', encoding="utf-8")
                with self.assertRaises(ValueError):
                    study.read_cases(self.queries, self.results)

    def test_existing_export_is_never_replaced(self):
        self.out.write_text("original", encoding="utf-8")
        with self.assertRaises(FileExistsError):
            study.run(self.queries, self.results, self.out)
        self.assertEqual(self.out.read_text(encoding="utf-8"), "original")


@unittest.skipUnless(
    installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and which("initdb"),
    "requires MLflow, psycopg2 and local PostgreSQL",
)
class RetrievalRoundTripTest(RetrievalFixture):
    def test_archived_sdk_export_keeps_order_empty_hits_and_exact_integer_clocks(self):
        from mlflow.entities import Trace

        report = study.run(self.queries, self.results, self.out)
        self.assertEqual((report["traces"], report["hits"], report["empty_results"]), (2, 2, 1))
        self.assertEqual(report["cleared_span_rows"], 2)
        self.assertGreater(report["database_span_bytes"], 0)
        self.assertGreater(report["archive_bytes"], 0)
        self.assertEqual(report["jsonl_bytes"], self.out.stat().st_size)
        self.assertTrue(all(ns > 0 for ns in report["timings_ns"].values()))
        raw = self.out.read_text(encoding="utf-8")
        for private in ("private prompt", "9.125", "file://"):
            self.assertNotIn(private, raw)
        traces = [Trace.from_json(line) for line in raw.splitlines()]
        self.assertEqual(len({t.trace_id for t in traces}), 2)
        for trace in traces:
            (span,) = trace.data.spans
            self.assertEqual(trace.trace_id, span.trace_id)
            self.assertEqual(
                (span.name, span.span_type, span.status.status_code),
                ("retrieve", "RETRIEVER", "OK"),
            )
            self.assertEqual(trace.info.tags["mlflow.trace.spansLocation"], "ARCHIVE_REPO")
        first, second = [t.data.spans[0] for t in traces]
        self.assertEqual(first.inputs, {"query_id": "q1", "cutoff": -1})
        self.assertEqual(
            first.outputs,
            [
                {"id": "ž", "page_content": "", "metadata": {"revision": 2**63 - 1}},
                {"id": "a", "page_content": "", "metadata": {"revision": 0}},
            ],
        )
        self.assertEqual(second.inputs, {"query_id": "問2", "cutoff": 2**63 - 1})
        self.assertEqual(second.outputs, [])

    def test_missing_second_archive_never_publishes_partial_or_empty_results(self):
        from mlflow.tracing.otel.otel_archival import TRACE_ARCHIVAL_FILENAME

        archive = study.archive_read_fixture

        def lose_last(store, uri, count):
            archive(store, uri, count)
            root = Path(unquote(urlsplit(uri).path))
            first, last = sorted(root.rglob(TRACE_ARCHIVAL_FILENAME))
            self.assertGreater(first.stat().st_size, 0)
            last.unlink()

        with patch.object(study, "archive_read_fixture", lose_last):
            with self.assertRaisesRegex(RuntimeError, "Span readback"):
                study.run(self.queries, self.results, self.out)
        self.assertFalse(self.out.exists())
        self.assertCountEqual(self.out.parent.iterdir(), [self.queries, self.results])
