from concurrent.futures import ThreadPoolExecutor
from importlib.util import find_spec
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from bench.ingestion.agent_trace import build_trace, verify_trace
from bench.ingestion.storage_reuse_fixture import archive_first_batch
from bench.ingestion.usage_projection import install_projection, projected_usage
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class UsageProjectionTest(unittest.TestCase):
    def test_projection_preserves_nested_and_string_attributes_and_parser_fallback(self):
        from sqlalchemy import text

        with local_database() as (sql, uri), open_store(uri) as store:
            install_projection(sql)
            with store.ManagedSessionMaker() as session:
                def project(payload):
                    return session.scalar(text("SELECT span_usage_summary(:payload)"), {"payload": payload})

                attrs = {"mlflow.chat.tokenUsage": {"total_tokens": 10},
                         "mlflow.llm.cost": json.dumps({"total_cost": 1.25})}
                payload = json.dumps({"attributes": {**attrs, "mlflow.spanInputs": "large prompt"}})
                self.assertEqual(json.loads(project(payload)), {"attributes": attrs})
                # Python accepts a non-finite value that PostgreSQL's JSON parser rejects.
                nonstandard = json.dumps({"attributes": attrs, "value": float("nan")})
                self.assertEqual(project(nonstandard), nonstandard)

    def test_legacy_resend_refreshes_both_cost_and_tokens_before_a_new_sibling(self):
        from mlflow.entities import Span
        from mlflow.tracing.constant import SpanAttributeKey as Key

        spans = build_trace(5, 2, 128)
        original = spans[1].to_dict()
        original["attributes"][Key.CHAT_USAGE] = json.dumps({
            "input_tokens": 8, "output_tokens": 2, "total_tokens": 10,
        })
        original["attributes"][Key.LLM_COST] = json.dumps({
            "input_cost": 0.5, "output_cost": 0.25, "total_cost": 0.75,
        })
        with local_database() as (sql, uri), open_store(uri) as legacy, open_store(uri) as newer:
            experiment = legacy.create_experiment("resend")
            install_projection(sql)
            with projected_usage(newer):
                newer.log_spans(experiment, [spans[0], Span.from_dict(original), spans[2]])
                legacy.log_spans(experiment, [spans[1]])
                verify_trace(legacy, spans[:3])
                newer.log_spans(experiment, spans[3:])
                verify_trace(newer, spans)

    def test_failed_header_update_rolls_back_span_and_summary_together(self):
        from mlflow.exceptions import MlflowException

        spans = build_trace(1, 2, 128)
        with local_database() as (sql, uri), open_store(uri) as store:
            experiment = store.create_experiment("rollback")
            store.log_spans(experiment, spans[:3])
            install_projection(sql)
            counts = "SELECT count(*), count(usage_summary) FROM spans"
            sql("ALTER TABLE trace_info ADD CONSTRAINT reject_later_usage CHECK (total_tokens <= 20)")
            with projected_usage(store):
                with self.assertRaisesRegex(MlflowException, "reject_later_usage"):
                    store.log_spans(experiment, spans[3:])
                self.assertEqual(sql(counts), "3|0")
                verify_trace(store, spans[:3])
                sql("ALTER TABLE trace_info DROP CONSTRAINT reject_later_usage")
                store.log_spans(experiment, spans[3:])
                self.assertEqual(sql(counts), "5|5")
                verify_trace(store, spans)

    def test_concurrent_legacy_and_projected_writers_keep_both_batches(self):
        spans = build_trace(2, 3, 128)
        ready = Barrier(2, timeout=10)

        def write(store, batch):
            trace_query = store._trace_query

            def meet_before_lock(session, **kwargs):
                if kwargs.get("for_update_or_delete"):
                    ready.wait()
                return trace_query(session, **kwargs)

            with patch.object(store, "_trace_query", meet_before_lock):
                store.log_spans(experiment, batch)

        with local_database() as (sql, uri), open_store(uri) as legacy, open_store(uri) as upgraded:
            experiment = legacy.create_experiment("concurrent")
            legacy.log_spans(experiment, spans[:3])
            install_projection(sql)
            with projected_usage(upgraded), ThreadPoolExecutor(max_workers=2) as pool:
                one = pool.submit(write, legacy, spans[3:5])
                two = pool.submit(write, upgraded, spans[5:])
                one.result()
                two.result()
            verify_trace(legacy, spans)
            self.assertEqual(sql("SELECT count(*) FROM spans WHERE usage_summary IS NULL"), "0")

    def test_parent_usage_suppresses_child_tokens_but_preserves_leaf_costs(self):
        from mlflow.entities import Span
        from mlflow.tracing.constant import SpanAttributeKey

        spans = build_trace(3, 2, 128)
        usage = {"input_tokens": 60, "output_tokens": 10, "total_tokens": 70,
                 "cache_read_input_tokens": 12, "cache_creation_input_tokens": 4,
                 "cache_creation_input_tokens_above_1hr": 3}
        root = spans[0].to_dict()
        root["attributes"][SpanAttributeKey.CHAT_USAGE] = json.dumps(usage)
        spans[0] = Span.from_dict(root)
        with local_database() as (sql, uri), open_store(uri) as store:
            install_projection(sql)
            experiment = store.create_experiment("rollup")
            store.log_spans(experiment, spans[1:3])
            with projected_usage(store):
                store.log_spans(experiment, spans[:1])
                store.log_spans(experiment, spans[3:])
            trace = store.get_trace(spans[0].trace_id)
            self.assertEqual(trace.info.token_usage, usage)
            self.assertEqual(trace.info.cost, {"input_cost": 3 / 1024, "output_cost": 2 / 4096,
                                               "total_cost": 14 / 4096})
            self.assertCountEqual([s.to_dict() for s in trace.data.spans], [s.to_dict() for s in spans])

    def test_archival_clears_summaries_and_excludes_rows_from_recomputation(self):
        spans = build_trace(4, 2, 128)
        with local_database() as (sql, uri), open_store(uri) as store, TemporaryDirectory() as tmp:
            install_projection(sql)
            experiment = store.create_experiment("archive")
            store.log_spans(experiment, spans)
            archive_first_batch(store, Path(tmp).resolve(), 1)
            self.assertEqual(sql("SELECT count(*) FROM spans WHERE content = '' AND usage_summary = ''"),
                             str(len(spans)))
            with projected_usage(store), store.ManagedSessionMaker() as session:
                query = store._stored_span_rows_query(session, [spans[0].trace_id])
                self.assertEqual(list(query.yield_per(16)), [])
            verify_trace(store, spans)
