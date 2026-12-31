"""Serve MLflow on loopback for native tracing and archived trace reads."""
import socket
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event, Thread
from unittest.mock import patch
from urllib.parse import quote

from bench.reads.s3_read_fixture import verify_trace_read


@contextmanager
def tracking_server(store):
    """Serve the SDK's /v1/traces endpoint alongside the tracking API."""
    import uvicorn
    from mlflow.server import handlers
    from mlflow.server.fastapi_app import app

    ready = Event()

    class Server(uvicorn.Server):
        async def main_loop(self):
            ready.set()
            await super().main_loop()

    server = Server(
        uvicorn.Config(app, log_config=None, lifespan="off", ws="none", loop="asyncio")
    )
    with (
        patch.object(handlers, "_tracking_store", store),
        socket.create_server(("127.0.0.1", 0)) as listener,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        worker = pool.submit(server.run, sockets=[listener])
        worker.add_done_callback(lambda _: ready.set())
        try:
            if not ready.wait(timeout=15) or not server.started:
                raise RuntimeError("MLflow tracking server did not start")
            yield f"http://127.0.0.1:{listener.getsockname()[1]}"
        finally:
            server.should_exit = True
            worker.result()


def observe_client(client, experiment_id, trace_id, expected, archive_uri):
    from mlflow.exceptions import MlflowException

    outcomes = {}
    for name in ("get", "search_full", "search_metadata"):
        metadata_only = name == "search_metadata"
        try:
            if name == "get":
                traces = [client.get_trace(trace_id, display=False)]
            else:
                traces = client.search_traces(locations=[experiment_id], include_spans=not metadata_only)
        except MlflowException as error:
            outcomes[name] = {"exception": type(error).__name__, "error_code": error.error_code}
            continue

        records = {}
        for trace in traces:
            ident = trace.info.trace_id
            if ident not in expected or ident in records:
                raise ValueError(f"Unexpected or duplicate trace from {name}: {ident}")
            spans = trace.data.spans
            verify_trace_read(trace, ident, expected, archive_uri, missing=metadata_only or not spans)
            records[ident] = [span.name for span in spans]
        outcomes[name] = {"records": records}
    return outcomes


class TraceAPI:
    def __init__(self, url, session):
        self.url = url
        self.session = session

    def info(self, trace_id):
        return self._summary(*self._get(quote(trace_id, safe=""), {}), metadata=True)

    def read(self, trace_id):
        return self._summary(*self.fetch("get", [trace_id]))

    def batch(self, trace_ids):
        return self._summary(*self.fetch("batch", trace_ids))

    def fetch(self, kind, trace_ids):
        """Fetch full REST records for a batch or a single ID, retaining HTTP errors."""
        if kind == "batch":
            return self._get("batchGet", {"trace_ids": trace_ids})
        if kind == "get" and len(trace_ids) == 1:
            return self._get("get", {"trace_id": trace_ids[0]})
        raise ValueError("Expected a batch or a get with one trace ID")

    @staticmethod
    def _summary(status, error_code, records, *, metadata=False):
        if records is None:
            return {"status": status, "error_code": error_code}
        names = {i: None if metadata else [s["name"] for s in trace.get("spans", [])]
                 for i, trace in records.items()}
        return {"status": status, "records": names}

    def _get(self, path, params):
        url = f"{self.url}/api/3.0/mlflow/traces/{path}"
        with self.session.get(url, params=params, timeout=30) as response:
            if response.status_code >= 400:
                code = None
                if "application/json" in response.headers.get("Content-Type", ""):
                    code = response.json().get("error_code")
                return response.status_code, code, None
            data = response.json()
            traces = data.get("traces", []) if path == "batchGet" else [data["trace"]]
            records = {trace["trace_info"]["trace_id"]: trace for trace in traces}
            if len(records) != len(traces):
                raise ValueError("Duplicate trace IDs in the REST response")
            return response.status_code, None, records


@contextmanager
def tracking_api(db_uri, artifact_uri, *, store_class=None):
    from mlflow.server import app, handlers
    from mlflow.store.tracking.sqlalchemy_store import SqlAlchemyStore
    import requests
    from werkzeug.serving import make_server

    store = (store_class or SqlAlchemyStore)(db_uri=db_uri, default_artifact_root=artifact_uri)
    try:
        with patch.object(handlers, "_tracking_store", store), make_server("127.0.0.1", 0, app) as server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                with requests.Session() as session:
                    session.trust_env = False
                    yield TraceAPI(f"http://127.0.0.1:{server.server_port}", session)
            finally:
                server.shutdown()
                worker.join()
    finally:
        store.engine.dispose()
