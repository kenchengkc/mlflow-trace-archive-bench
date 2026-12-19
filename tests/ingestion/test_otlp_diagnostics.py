from contextlib import nullcontext
from importlib.util import find_spec
import unittest

from bench.ingestion.agent_trace import build_trace
from bench.ingestion.otlp_diagnostics import observe_reads
from bench.ingestion.usage_projection import install_projection, projected_usage
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class OtlpDiagnosticsTest(unittest.TestCase):
    def test_first_touch_and_new_trace_in_a_recompute_request(self):
        with local_database() as (_, uri), open_store(uri) as store:
            experiment = store.create_experiment("mixed-first-touch")

            def send(batch):
                store.log_spans(experiment, batch)

            a, b, c = (build_trace(i, 2, 128) for i in range(3))
            stats = observe_reads(store, [a[1:], [a[0]]], send)
            self.assertEqual(stats, {"queries": 0, "historical_rows": 0, "historical_bytes": 0,
                                     "current_rows": 0, "current_bytes": 0})
            stats = observe_reads(store, [b[1:3], b[3:] + c[1:], [b[0], c[0]]], send)
            self.assertEqual(stats["queries"], 1)
            self.assertEqual(stats["historical_rows"], 2)
            self.assertEqual(stats["current_rows"], 2)

    def test_same_span_ids_on_four_traces_with_one_or_four_traces_per_request(self):
        from mlflow.store.tracking.dbmodels.models import SqlSpan
        from sqlalchemy import column, func

        with local_database() as (sql, uri), open_store(uri) as store:
            experiment = store.create_experiment("read-accounting")
            for projected in (False, True):
                if projected:
                    install_projection(sql)
                with projected_usage(store) if projected else nullcontext():
                    for mixed in (False, True):
                        start = 1 + 8 * projected + 4 * mixed
                        traces = [build_trace(i, 8, 128) for i in range(start, start + 4)]
                        if mixed:
                            batches = [[s for t in traces for s in t[i:i + 2]] for i in range(1, 17, 2)]
                        else:
                            batches = [t[i:i + 8] for i in (1, 9) for t in traces]
                        batches.append([t[0] for t in traces])
                        stats = observe_reads(store, batches, lambda batch: store.log_spans(experiment, batch))
                        self.assertEqual(stats["queries"], 7 if mixed else 4)
                        self.assertEqual(stats["historical_rows"], 224 if mixed else 32)
                        self.assertEqual(stats["current_rows"], 56 if mixed else 32)

                        field = column("usage_summary") if projected else SqlSpan.content
                        with store.ManagedSessionMaker() as session:
                            rows = session.query(SqlSpan.trace_id, SqlSpan.span_id, func.octet_length(field))
                            sizes = {(tid, sid): size for tid, sid, size in rows.all()}
                        # Each pair of spans is reread once per subsequent request for its trace.
                        pairs = [sum(sizes[t[0].trace_id, t[i].span_id]
                                     for t in traces for i in (j, j + 1)) for j in range(1, 17, 2)]
                        history = sum((7 - j) * size for j, size in enumerate(pairs)) if mixed else sum(pairs[:4])
                        self.assertEqual(stats["historical_bytes"], history)
                        self.assertEqual(stats["current_bytes"], sum(pairs[1 if mixed else 4:]))
