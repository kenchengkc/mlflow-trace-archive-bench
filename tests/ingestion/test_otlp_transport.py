from concurrent.futures import ThreadPoolExecutor
from importlib.util import find_spec
import unittest
from unittest.mock import patch

from bench.ingestion.agent_trace import build_trace, verify_trace
from bench.ingestion.otlp_transport import encode_batch, otlp_client, otlp_server
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class OtlpTransportTest(unittest.TestCase):
    def test_concurrent_multi_trace_requests_preserve_spans_and_totals(self):
        from mlflow.server import otel_api

        def export(traces):
            with otlp_client(endpoint, experiment) as send:
                for index in (1, 3):
                    send(encode_batch([span for trace in traces for span in trace[index:index + 2]]))
                send(encode_batch([trace[0] for trace in traces]))

        groups = [[build_trace(4 * i + j + 1, 2, 256) for j in range(4)] for i in range(4)]
        original = otel_api._get_tracking_store
        with local_database() as (_, uri), open_store(uri) as store:
            experiment = store.create_experiment("otlp")
            with otlp_server(store) as endpoint:
                with ThreadPoolExecutor(max_workers=4) as pool:
                    list(pool.map(export, groups))
                with otlp_client(endpoint, experiment) as send, self.assertRaisesRegex(RuntimeError, "400"):
                    send(b"")
            self.assertIs(otel_api._get_tracking_store, original)
            for group in groups:
                for trace in group:
                    totals = verify_trace(store, trace)
                    self.assertEqual(totals["token_usage"]["total_tokens"], 56)
                    self.assertEqual(totals["cost"]["total_cost"], 14 / 4096)

    def test_client_rejects_partial_success(self):
        from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse

        partial = ExportTraceServiceResponse()
        partial.partial_success.rejected_spans = 1
        with patch("bench.ingestion.otlp_transport.HTTPConnection") as connection:
            response = connection.return_value.getresponse.return_value
            response.status = 200
            response.getheader.return_value = "application/x-protobuf"
            response.read.return_value = partial.SerializeToString()
            with otlp_client(("127.0.0.1", 0), "1") as send, self.assertRaisesRegex(RuntimeError, "partial"):
                send(b"payload")
