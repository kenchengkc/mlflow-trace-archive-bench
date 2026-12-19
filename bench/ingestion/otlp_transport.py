"""Serve MLflow's OTLP trace router on loopback and send prebuilt protobuf batches."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.client import HTTPConnection
import socket
from threading import Event
from unittest.mock import patch


PROTOBUF = "application/x-protobuf"


def encode_batch(spans) -> bytes:
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

    request = ExportTraceServiceRequest()
    scope = request.resource_spans.add().scope_spans.add()
    scope.spans.extend(span.to_otel_proto() for span in spans)
    return request.SerializeToString()


@contextmanager
def otlp_server(store, *, keep_alive=5, profile=None):
    """Run one router at a time because MLflow resolves the store at module scope."""
    from fastapi import FastAPI
    from mlflow.server import otel_api
    import uvicorn

    app = FastAPI()
    app.include_router(otel_api.otel_router)
    if profile is not None:
        app.add_middleware(profile.middleware)
    ready = Event()

    class Server(uvicorn.Server):
        async def main_loop(self):
            ready.set()
            await super().main_loop()

    server = Server(uvicorn.Config(app, log_config=None, loop="asyncio", http="h11", ws="none",
                                   timeout_keep_alive=keep_alive))
    with (
        socket.create_server(("127.0.0.1", 0)) as listener,
        patch.object(otel_api, "_get_tracking_store", lambda: store),
        patch.object(otel_api, "_record_event", lambda *args, **kwargs: None),
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        worker = pool.submit(server.run, sockets=[listener])
        worker.add_done_callback(lambda _: ready.set())  # Wake the caller on startup failure too.
        try:
            if not ready.wait(timeout=15) or not server.started:
                raise RuntimeError("OTLP server did not start")
            yield listener.getsockname()
        finally:
            server.should_exit = True
            worker.result()


@contextmanager
def otlp_client(endpoint, experiment_id):
    """Open one persistent connection per worker before timing the requests."""
    from mlflow.tracing.utils.otlp import MLFLOW_EXPERIMENT_ID_HEADER, OTLP_TRACES_PATH
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse

    headers = {"Content-Type": PROTOBUF, MLFLOW_EXPERIMENT_ID_HEADER: experiment_id}
    with closing(HTTPConnection(*endpoint, timeout=60)) as connection:
        connection.connect()

        def send(payload, *, request_id=None):
            request_headers = headers if request_id is None else {**headers, "X-Bench-Id": request_id}
            connection.request("POST", OTLP_TRACES_PATH, payload, request_headers)
            response = connection.getresponse()
            body = response.read()
            if response.status != 200 or response.getheader("Content-Type") != PROTOBUF:
                raise RuntimeError(f"Unexpected OTLP response: HTTP {response.status}, {body[:256]!r}")
            result = ExportTraceServiceResponse.FromString(body)
            if result.HasField("partial_success"):
                raise RuntimeError(f"OTLP partial success: {result.partial_success}")

        yield send
