"""Benchmark-only opt-in for per-trace archive decode errors on MLflow's batch route."""
from contextlib import contextmanager
from contextvars import ContextVar
import json
from unittest.mock import patch

from bench.reads.archive_read_api import TraceAPI, tracking_api


BATCH_PATH = "/api/3.0/mlflow/traces/batchGet"
OPT_IN_HEADER = "X-MLflow-Bench-Partial-Results"


class PartialTraceAPI(TraceAPI):
    def fetch_partial(self, ids):
        from google.protobuf.json_format import ParseDict
        from mlflow.entities import Trace
        from mlflow.protos.service_pb2 import Trace as ProtoTrace

        with self.session.get(self.url + BATCH_PATH, params={"trace_ids": ids},
                              headers={OPT_IN_HEADER: "1"}, timeout=30) as response:
            response.raise_for_status()
            payload = response.json()
        traces = [Trace.from_proto(ParseDict(raw, ProtoTrace())) for raw in payload.get("traces", [])]
        return traces, payload["trace_errors"]


@contextmanager
def partial_api(db_uri, artifact_uri):
    from flask import request
    from google.protobuf.message import DecodeError
    from mlflow.exceptions import MlflowException, MlflowTraceDataCorrupted
    from mlflow.server import app
    from mlflow.store.tracking.sqlalchemy_store import SqlAlchemyStore
    from mlflow.tracing.constant import SpansLocation, TraceTagKey

    request_errors = ContextVar("archive_decode_errors", default=None)

    class PartialBatchStore(SqlAlchemyStore):
        def _get_spans_with_trace_info(self, trace_info, spans, allow_partial=True):
            try:
                return super()._get_spans_with_trace_info(trace_info, spans, allow_partial)
            except MlflowTraceDataCorrupted as exc:
                errors = request_errors.get()
                cause = exc.__cause__
                archived = trace_info.tags.get(TraceTagKey.SPANS_LOCATION) == SpansLocation.ARCHIVE_REPO.value
                if (errors is None or not archived or exc.error_code != "INVALID_STATE"
                        or not isinstance(cause, MlflowException) or cause.error_code != "INVALID_PARAMETER_VALUE"
                        or not isinstance(cause.__cause__, DecodeError)):
                    raise
                errors[trace_info.trace_id] = exc.error_code
                # The stock batch loop skips None and retains valid empty span lists.
                return None

    endpoint, _ = app.url_map.bind("localhost").match(BATCH_PATH, method="GET")
    batch_get = app.view_functions[endpoint]

    def batch_get_with_errors():
        if request.headers.get(OPT_IN_HEADER) != "1":
            return batch_get()
        errors = {}
        token = request_errors.set(errors)
        try:
            response = batch_get()
        finally:
            request_errors.reset(token)
        if response.status_code == 200:
            payload = response.get_json()
            payload["trace_errors"] = errors
            response.set_data(json.dumps(payload, separators=(",", ":")))
        return response

    with (patch.dict(app.view_functions, {endpoint: batch_get_with_errors}),
          tracking_api(db_uri, artifact_uri, store_class=PartialBatchStore) as api):
        yield PartialTraceAPI(api.url, api.session)
