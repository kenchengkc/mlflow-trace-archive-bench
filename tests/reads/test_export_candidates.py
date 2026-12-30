"""Exercise nested, instrumented retrieval through a real local MLflow server."""

import os
import socket
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from importlib.util import find_spec
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
from time import time_ns
from unittest.mock import patch

from bench.reads.export_retrieval import ExportError, run
from bench.reads.s3_read_fixture import archive_read_fixture
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow

# Isolate MLflow's process-global active experiment and asynchronous tracer.
LOG_QUERY = """
import mlflow
from mlflow.entities import Document, SpanType

@mlflow.trace(span_type=SpanType.RETRIEVER)
def search(query_id, cutoff):
    return [
        Document(id="a", page_content="private passage", metadata={"revision": 1}),
        Document(id="b", page_content="private excerpt", metadata={"revision": 4, "private": 1}),
    ]

@mlflow.trace(span_type=SpanType.RETRIEVER)
def retrieve(query_id, cutoff):
    candidates = search(query_id, cutoff)
    return candidates[1:]

mlflow.set_experiment("retrieval")
with mlflow.start_run() as run:
    with mlflow.start_span("answer") as root:
        root.set_inputs({"prompt": "private prompt"})
        root.set_outputs(retrieve("q1", 1700000000123456789))
    mlflow.flush_trace_async_logging()
print(run.info.experiment_id, run.info.run_id)
"""


@contextmanager
def tracking_server(store):
    # The tracing SDK posts spans to /v1/traces, outside the Flask read API.
    import uvicorn
    from mlflow.server import handlers
    from mlflow.server.fastapi_app import app

    server = uvicorn.Server(
        uvicorn.Config(app, log_config=None, lifespan="off", ws="none", loop="asyncio")
    )
    with (
        patch.object(handlers, "_tracking_store", store),
        socket.create_server(("127.0.0.1", 0)) as listener,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        worker = pool.submit(server.run, sockets=[listener])
        try:
            yield f"http://127.0.0.1:{listener.getsockname()[1]}"
        finally:
            server.should_exit = True
            worker.result()


@unittest.skipUnless(
    installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2") and which("initdb"),
    "requires MLflow, psycopg2 and local PostgreSQL",
)
class CandidateExportTest(unittest.TestCase):
    @patch.dict(
        os.environ,
        NO_PROXY="127.0.0.1",
        no_proxy="127.0.0.1",
        MLFLOW_ENABLE_TELEMETRY="false",
        MLFLOW_DISABLE_AGENT_HINT="1",
    )
    def test_public_sdk_nested_retrieval_survives_archival(self):
        from mlflow import MlflowClient
        from mlflow.entities import Trace

        with (
            local_database() as (_, uri),
            open_store(uri) as store,
            tracking_server(store) as url,
            TemporaryDirectory() as tmp,
        ):
            root = Path(tmp)
            queries = root / "queries.jsonl"
            queries.write_text('{"id":"q1","cutoff":1700000000123456789}\n', encoding="utf-8")
            result = subprocess.run(
                [sys.executable, "-B", "-c", LOG_QUERY],
                cwd=root,
                env={
                    "HOME": tmp,
                    "NO_PROXY": "127.0.0.1",
                    "no_proxy": "127.0.0.1",
                    "MLFLOW_TRACKING_URI": url,
                    "MLFLOW_ENABLE_TELEMETRY": "false",
                    "MLFLOW_DISABLE_AGENT_HINT": "1",
                },
                capture_output=True,
                text=True,
                timeout=45,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            experiment, run_id = result.stdout.splitlines()[-1].split()
            client = MlflowClient(tracking_uri=url)
            options = dict(client=client, experiment_id=experiment, run_id=run_id)
            projected = []
            for stage in ("before", "after"):
                if stage == "after":
                    future = time_ns() // 1_000_000 + 2 * 86_400_000
                    with patch.object(store, "_get_archive_traces_now_millis", return_value=future):
                        archive_read_fixture(store, root.as_uri(), 1)
                for batch in (False, True):
                    path = root / f"{stage}-{batch}.jsonl"
                    stats = run(
                        queries,
                        path,
                        retriever="retrieve",
                        candidate_span="search",
                        batch=batch,
                        **options,
                    )
                    self.assertEqual((stats["hits"], stats["candidate_hits"]), (1, 2))
                    projected.append(path.read_text(encoding="utf-8"))
            self.assertEqual(len(set(projected)), 1)
            self.assertNotIn("private", projected[0])
            trace = Trace.from_json(projected[0])
            source = client.get_trace(trace.info.trace_id, display=False)
            original = {s.name: s for s in source.data.spans}
            self.assertEqual(original["answer"].inputs, {"prompt": "private prompt"})
            self.assertEqual(original["search"].parent_id, original["retrieve"].span_id)
            self.assertEqual(original["retrieve"].parent_id, original["answer"].span_id)
            spans = {s.name: s for s in trace.data.spans}
            self.assertEqual(set(spans), {"search", "retrieve"})
            for name, docs in (("search", [("a", 1), ("b", 4)]), ("retrieve", [("b", 4)])):
                span = spans[name]
                self.assertEqual(span.inputs, {"query_id": "q1", "cutoff": 1700000000123456789})
                self.assertEqual(span.start_time_ns, original[name].start_time_ns)
                self.assertEqual(span.end_time_ns, original[name].end_time_ns)
                self.assertEqual([(d["id"], d["metadata"]["revision"]) for d in span.outputs], docs)
            # Swapping the roles makes "a" an impossible reranker output.
            bad = root / "wrong.jsonl"
            with self.assertRaisesRegex(ExportError, "outside candidate pool"):
                run(queries, bad, retriever="search", candidate_span="retrieve", **options)
            self.assertFalse(bad.exists())
