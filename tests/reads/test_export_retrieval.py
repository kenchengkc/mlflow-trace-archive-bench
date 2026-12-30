"""Export a known query cohort without exposing raw MLflow payloads."""

import json
import os
import subprocess
import sys
import unittest
from base64 import b64encode
from importlib.util import find_spec
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from bench.reads import export_retrieval as export
from bench.reads.archive_read_api import tracking_api
from bench.reads.retrieval_roundtrip import _retrieval_span
from bench.reads.s3_read_fixture import archive_object_key, archive_read_fixture
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


class Page(list):
    def __init__(self, items, token=None):
        super().__init__(items)
        self.token = token


class Client:
    def __init__(self, *traces):
        self.traces = {t.info.trace_id: t for t in traces}
        self.pages = [Page(traces)]
        self.searches = []
        self.reads = []

    def get_run(self, run_id):
        info = SimpleNamespace(run_id=run_id, experiment_id="3", status="FINISHED", end_time=1)
        return SimpleNamespace(info=info)

    def search_traces(self, **options):
        self.searches.append(options)
        return self.pages.pop(0)

    def get_trace(self, trace_id, *, display):
        self.reads.append((trace_id, display))
        return self.traces[trace_id]


def trace(number, *calls):
    def encoded(value, n):
        return b64encode(value.to_bytes(n, "big")).decode()

    info = SimpleNamespace(
        trace_id=f"tr-{number:032x}",
        state="OK",
        experiment_id="3",
        trace_metadata={"mlflow.sourceRun": "source", "private": "private metadata"},
        request_time=1700000000000,
        request_preview="private preview",
    )
    spans = [SimpleNamespace(name="agent")]
    for index, (name, key, cutoff, hits) in enumerate(calls, 1):
        data = {
            "name": name,
            "trace_id": encoded(number, 16),
            "span_id": encoded(index, 8),
            "start_time_unix_nano": 1700000000000000000,
            "end_time_unix_nano": 1700000000000000001,
            "events": ["private event"],
            "links": ["private link"],
            "status": {"code": "STATUS_CODE_OK", "message": "private debug log"},
            "attributes": {
                "mlflow.traceRequestId": json.dumps(info.trace_id),
                "mlflow.spanType": '"RETRIEVER"',
                "mlflow.spanInputs": json.dumps(
                    {"query_id": key, "cutoff": cutoff, "prompt": "private prompt"}
                ),
                "mlflow.spanOutputs": json.dumps(
                    [
                        {
                            "id": doc,
                            "metadata": {"revision": rev, "title": "private title"},
                            "page_content": "private passage",
                        }
                        for doc, rev in hits
                    ]
                ),
                "private": "private attribute",
            },
        }
        spans.append(SimpleNamespace(name=name, to_dict=lambda data=data: data))
    return SimpleNamespace(info=info, data=SimpleNamespace(spans=spans))


ONE = ("retrieve", "q1", -1, [("ø", 2), ("a", 0)])
TWO = ("retrieve", "q2", 2**63 - 1, [])


class ExportFixture(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.queries = root / "queries.jsonl"
        self.queries.write_text(
            '{"id":"q1","cutoff":-1,"text":"private text"}\n'
            '{"id":"q2","cutoff":9223372036854775807}\n',
            encoding="utf-8",
        )
        self.out = root / "traces.jsonl"

    def export(self, client, **opts):
        return export.run(
            self.queries,
            self.out,
            experiment_id="3",
            run_id="source",
            retriever="retrieve",
            client=client,
            **opts,
        )

    def assert_rejected(self, client, reason, **opts):
        with self.assertRaisesRegex((ValueError, RuntimeError), reason) as exc:
            self.export(client, **opts)
        self.assertNotIn("private", str(exc.exception))
        self.assertCountEqual(self.out.parent.iterdir(), [self.queries])


class ExportTest(ExportFixture):
    def test_linked_run_rejected_before_batch_download(self):
        item = trace(1, ONE, TWO)
        item.info.trace_metadata["mlflow.sourceRun"] = "other"
        client = Client(item)
        self.assert_rejected(client, "source run", batch=True)
        self.assertEqual(len(client.searches), 1)
        self.assertFalse(client.searches[0]["include_spans"])

    def test_batch_follows_metadata_order_even_if_payloads_are_reordered(self):
        a, b = trace(1, ONE, TWO), trace(2, ONE)
        separate = trace(3, TWO)
        client = Client(b, separate)
        client.pages.append(Page([separate, b]))
        self.export(client, batch=True)
        self.assertEqual(client.reads, [])
        self.assertEqual([s["include_spans"] for s in client.searches], [False, True])
        ids = [json.loads(line)["info"]["trace_id"] for line in self.out.read_bytes().splitlines()]
        self.assertEqual(ids, [b.info.trace_id, separate.info.trace_id])
        self.out.unlink()
        for full in ([b], [b, b], [a, separate], [b, separate, a]):
            client = Client(b, separate)
            client.pages.append(Page(full))
            self.assert_rejected(client, "batch", batch=True)

    def test_batch_must_reuse_the_input_token_and_agree_on_more_pages(self):
        a, b = trace(1, ONE), trace(2, TWO)
        client = Client(a, b)
        client.pages = [Page([a], "next"), Page([a], "next"), Page([b]), Page([b])]
        self.export(client, page_size=1, batch=True)
        self.assertEqual([s["page_token"] for s in client.searches], [None, None, "next", "next"])
        self.out.unlink()
        client.pages = [Page([a, b]), Page([a, b], "next")]
        self.assert_rejected(client, "batch", batch=True)

    def test_run_must_remain_finished_throughout_export(self):
        for status in ("RUNNING", "SCHEDULED", "FAILED", "KILLED"):
            client = Client(trace(1, ONE, TWO))
            pending = client.get_run("source")
            pending.info.status = status
            with patch.object(client, "get_run", return_value=pending):
                self.assert_rejected(client, "FINISHED")
            self.assertFalse(client.searches)
        client = Client(trace(1, ONE, TWO))
        before, after = client.get_run("source"), client.get_run("source")
        after.info.end_time += 1
        with patch.object(client, "get_run", side_effect=[before, after]):
            self.assert_rejected(client, "end time changed")
        with patch.object(client, "get_run", side_effect=Exception("private server token")):
            self.assert_rejected(client, "lookup failed")

    def test_metadata_pages_do_not_drop_calls_or_export_other_fields(self):
        first, last = trace(1, TWO), trace(2, ONE)
        client = Client(first, last)
        client.pages = [Page([first], "opaque"), Page([last])]
        report = self.export(client, page_size=1)
        self.assertEqual(
            client.searches,
            [
                dict(
                    locations=["3"],
                    run_id="source",
                    max_results=1,
                    include_spans=False,
                    page_token=token,
                )
                for token in (None, "opaque")
            ],
        )
        self.assertEqual(client.reads, [(t.info.trace_id, False) for t in (first, last)])
        raw = self.out.read_bytes()
        self.assertNotIn(b"private", raw)
        self.assertNotIn(b"source", raw)
        self.assertEqual(self.out.stat().st_mode & 0o077, 0)
        self.assertEqual(
            report,
            dict(traces=2, queries=2, hits=2, empty_results=1, pages=2, jsonl_bytes=len(raw)),
        )
        for line, original, call in zip(raw.splitlines(), (first, last), (TWO, ONE), strict=True):
            clean = json.loads(line)
            self.assertEqual(clean["info"]["trace_id"], original.info.trace_id)
            (span,) = clean["data"]["spans"]
            self.assertEqual(span["end_time_unix_nano"] - span["start_time_unix_nano"], 1)
            inputs = json.loads(span["attributes"]["mlflow.spanInputs"])
            self.assertEqual(inputs, {"query_id": call[1], "cutoff": call[2]})
            docs = json.loads(span["attributes"]["mlflow.spanOutputs"])
            self.assertEqual([(d["id"], d["metadata"]["revision"]) for d in docs], call[3])

    def test_multi_call_candidates_are_matched_by_query_and_cutoff(self):
        pool = ("search", "q1", -1, [("a", 0), ("c", 2**64 - 1), ("ø", 2)])
        second = ("search", *TWO[1:])
        client = Client(trace(1, ONE, second, TWO, pool))
        report = self.export(client, candidate_span="search")
        self.assertEqual(report["candidate_hits"], 3)
        self.assertEqual((report["traces"], report["queries"]), (1, 2))
        calls = json.loads(self.out.read_bytes())["data"]["spans"]
        self.assertEqual([s["name"] for s in calls], ["retrieve", "search", "retrieve", "search"])

    def test_incomplete_or_ambiguous_candidates(self):
        for pool in (
            ("search", "q1", -1, []),
            ("search", "q1", 0, ONE[3]),
            ("search", "other", -1, ONE[3]),
        ):
            self.assert_rejected(
                Client(trace(1, ONE, pool), trace(2, TWO, ("search", *TWO[1:]))),
                "candidate",
                candidate_span="search",
            )
        self.assert_rejected(Client(trace(1, ONE, TWO)), "candidate", candidate_span="search")

    def test_rejects_missing_failed_and_ambiguous_calls(self):
        self.assert_rejected(Client(), "missing")
        self.assert_rejected(Client(trace(1, ONE)), "missing")
        self.assert_rejected(Client(trace(1, ONE), trace(2)), "retrieve")
        for call in (
            ONE,
            ("retrieve", "q2", 0, []),
            ("retrieve", "extra", 1, []),
            ("retrieve", "q2", TWO[2], [("x", 1), ("x", 1)]),
            ("retrieve", "q2", TWO[2], [("x", True)]),
            ("retrieve", "q2", TWO[2], [("x", 2**64)]),
        ):
            with self.subTest(call=call):
                self.assert_rejected(Client(trace(1, ONE), trace(2, call)), "trace")
        for key, value in (
            ("state", "IN_PROGRESS"),
            ("experiment_id", "4"),
            ("trace_metadata", {"mlflow.sourceRun": "other"}),
            ("trace_metadata", {}),
        ):
            for on_get in [True, False]:
                client = Client(trace(1, ONE, TWO))
                invalid = trace(1, ONE, TWO)
                setattr(invalid.info, key, value)
                if on_get:
                    client.traces[invalid.info.trace_id] = invalid
                else:
                    client.pages = [Page([invalid])]
                self.assert_rejected(client, "trace")

    def test_invalid_span_data_is_never_coerced_or_printed(self):
        for key, value in (
            ("mlflow.traceRequestId", '"tr-other"'),
            ("mlflow.spanType", '"CHAT_MODEL"'),
            ("mlflow.spanOutputs", None),
            ("mlflow.spanOutputs", "{private invalid json"),
            ("mlflow.spanOutputs", "null"),
            ("mlflow.spanInputs", '{"query_id":"q1","cutoff":-1,"cutoff":-1}'),
            ("mlflow.spanInputs", '{"query_id":"q1","cutoff":false}'),
            ("status", {"code": "STATUS_CODE_ERROR"}),
            ("span_id", "AAAAAAAAAAA="),
            ("trace_id", "AAAAAAAAAAAAAAAAAAAAAg=="),
            ("end_time_unix_nano", 1),
        ):
            with self.subTest(key=key):
                item = trace(1, ONE, TWO)
                span = item.data.spans[1].to_dict()
                target = span["attributes"] if key.startswith("mlflow.") else span
                target[key] = value
                self.assert_rejected(Client(item), "trace")

    def test_duplicate_metadata_or_wrong_readback_id(self):
        first, second = trace(1, ONE), trace(2, TWO)
        client = Client(first, second)
        client.pages = [Page([first], "token"), Page([first])]
        self.assert_rejected(client, "duplicate")
        client.pages = [Page([first], "token"), Page([second], "token")]
        self.assert_rejected(client, "token")
        client.pages = [Page([first, second])]
        client.traces[second.info.trace_id] = trace(3, TWO)
        self.assert_rejected(client, "trace")

    def test_late_backend_error_and_retry(self):
        client = Client(trace(1, ONE), trace(2, TWO))
        with patch.object(
            client, "get_trace", side_effect=[trace(1, ONE), OSError("private server token")]
        ):
            self.assert_rejected(client, "trace 2")
        repaired = Client(trace(1, ONE), trace(2, TWO))
        self.assertEqual(self.export(repaired)["traces"], 2)
        old = self.out.read_bytes()
        with self.assertRaises(FileExistsError):
            self.export(client)
        self.assertEqual(self.out.read_bytes(), old)

    def test_concurrent_publisher_wins_without_overwrite(self):
        item = trace(1, ONE, TWO)
        client = Client(item)

        def publish(*args, **kwargs):
            self.out.write_bytes(b"other export")
            return item

        with patch.object(client, "get_trace", side_effect=publish):
            with self.assertRaises(FileExistsError):
                self.export(client)
        self.assertEqual(self.out.read_bytes(), b"other export")
        self.assertCountEqual(self.out.parent.iterdir(), [self.queries, self.out])

    def test_invalid_roster_and_options_fail_before_any_network_read(self):
        client = Client()
        for options in ({"page_size": 0}, {"page_size": True}, {"candidate_span": "retrieve"}):
            self.assert_rejected(client, "page|differ", **options)
        for raw in ("", '{"id":"x","cutoff":true}', '{"id":"x","cutoff":1}\n' * 2):
            self.queries.write_text(raw, encoding="utf-8")
            self.assert_rejected(client, "empty|cutoff|duplicate")
        self.assertEqual(client.searches, [])

    def test_cli_fails_closed_on_implicit_or_local_tracking_uri(self):
        for uri in (None, "sqlite:///private.db", "https://private:token@host", "https://[private"):
            env = os.environ.copy()
            env.pop("MLFLOW_TRACKING_URI", None)
            if uri:
                env["MLFLOW_TRACKING_URI"] = uri
            result = subprocess.run(
                command(self.queries, self.out, "3", "source"), env=env, capture_output=True
            )
            self.assertEqual(result.returncode, 2)
            self.assertNotIn(b"private", result.stderr)
            self.assertIn(b"MLFLOW_TRACKING_URI", result.stderr)
            self.assertFalse(result.stdout)


def command(queries, out, experiment, run_id):
    return [
        sys.executable,
        "-B",
        "-m",
        "bench.reads.export_retrieval",
        str(queries),
        "--out",
        str(out),
        "--experiment-id",
        experiment,
        "--run-id",
        run_id,
        "--page-size",
        "1",
        "--retriever",
        "retrieve",
    ]


@unittest.skipUnless(
    installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and which("initdb"),
    "requires MLflow, psycopg2 and local PostgreSQL",
)
class TrackingServerTest(ExportFixture):
    def test_public_client_over_http_before_and_after_archiving(self):
        from mlflow.entities import RunStatus, Trace

        with local_database() as (_, uri), open_store(uri) as store, TemporaryDirectory() as tmp:
            experiment = store.create_experiment("retrieval-export")
            run = store.create_run(experiment, "test", 1700000000000, [], "retriever")
            run_id = run.info.run_id
            for index, (_, key, tick, hits) in enumerate((ONE, TWO)):
                docs = [{"id": doc, "revision": rev} for doc, rev in hits]
                span = _retrieval_span(index, key, tick, docs)
                store.log_spans(experiment, [span])
                info = store.get_trace_info(span.trace_id)
                info.trace_metadata["mlflow.sourceRun"] = run_id
                info.trace_metadata["private"] = "private metadata"
                store.start_trace(info)
            with tracking_api(uri, Path(tmp).as_uri()) as api:
                env = {
                    "HOME": tmp,
                    "NO_PROXY": "127.0.0.1",
                    "no_proxy": "127.0.0.1",
                    "MLFLOW_TRACKING_URI": api.url,
                    "MLFLOW_ENABLE_TELEMETRY": "false",
                    "MLFLOW_DISABLE_AGENT_HINT": "1",
                }

                def invoke(path, *options):
                    return subprocess.run(
                        [*command(self.queries, path, experiment, run_id), *options],
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=45,
                    )

                pending = invoke(self.out)
                self.assertEqual(pending.returncode, 2)
                self.assertIn("FINISHED", pending.stderr)
                self.assertFalse(self.out.exists())
                store.update_run_info(run_id, RunStatus.FINISHED, 1700000001000, None)
                outputs = []
                for stage in ("before", "after"):
                    if stage == "after":
                        archive_read_fixture(store, Path(tmp).as_uri(), 2)
                    path = self.out.with_name(stage + ".jsonl")
                    result = invoke(path)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(json.loads(result.stdout)["pages"], 2)
                    raw = path.read_text(encoding="utf-8")
                    self.assertNotIn("private", raw)
                    self.assertNotIn(run_id, raw)
                    outputs.append(raw)
                self.assertEqual(*outputs)
                traces = [Trace.from_json(line) for line in outputs[0].splitlines()]
                spans = {t.data.spans[0].inputs["query_id"]: t.data.spans[0] for t in traces}
                for _, key, tick, hits in (ONE, TWO):
                    self.assertEqual(spans[key].inputs, {"query_id": key, "cutoff": tick})
                    docs = [(d["id"], d["metadata"]["revision"]) for d in spans[key].outputs]
                    self.assertEqual(docs, hits)

                # A missing object still returns a successful trace header over HTTP.
                key = archive_object_key("", experiment, traces[-1].info.trace_id)
                (Path(tmp) / key).unlink()
                result = invoke(self.out)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("trace 2 on page 2: missing retriever span", result.stderr)
                self.assertNotIn("private", result.stderr)
                self.assertFalse(result.stdout)
                self.assertFalse(self.out.exists())
                result = invoke(self.out, "--batch")
                self.assertEqual(result.returncode, 2)
                self.assertIn("page 2", result.stderr)
                self.assertNotIn("private", result.stderr)
                self.assertFalse(self.out.exists())
