from importlib.util import find_spec
import unittest

from bench.ingestion.agent_trace import build_trace, verify_totals, verify_trace
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION, "requires the driver study's MLflow")
class AgentTraceTest(unittest.TestCase):
    def test_growth_and_trace_shape_are_identical_across_series(self):
        first = build_trace(1, 3, 129)
        other = build_trace(2, 3, 129)
        self.assertNotEqual(first[0].trace_id, other[0].trace_id)
        self.assertEqual([s.span_type for s in first], ["AGENT"] + ["LLM", "TOOL"] * 3)
        self.assertEqual(len({s.span_id for s in first}), 7)
        self.assertTrue(all(s.parent_id == first[0].span_id for s in first[1:]))
        self.assertTrue(all(s.trace_id == first[0].trace_id for s in first))
        for left, right in zip(first, other, strict=True):
            a, b = left.to_dict(), right.to_dict()
            for doc in (a, b):
                del doc["trace_id"], doc["attributes"]["mlflow.traceRequestId"]
            self.assertEqual(a, b)
        prompts = [s.inputs for s in first[1::2]]
        self.assertEqual([len(p.encode()) for p in prompts], [129, 258, 387])
        self.assertTrue(prompts[2].startswith(prompts[1]) and prompts[1].startswith(prompts[0]))
        self.assertEqual(build_trace(1, 1, 0)[1].inputs, "")

    @unittest.skipUnless(find_spec("psycopg2"), "requires psycopg2")
    def test_log_spans_incrementally_and_in_one_batch(self):
        with local_database() as (_, uri), open_store(uri) as store:
            experiment = store.create_experiment("agent-replay")
            spans = build_trace(1, 3, 512)
            root = spans[0]
            for index, span in enumerate(spans[1:]):
                store.log_spans(experiment, [span])
                verify_totals(store, root.trace_id, index // 2 + 1)
            store.log_spans(experiment, [root])
            result = verify_trace(store, spans)
            self.assertEqual(result["spans_read_back"], 7)
            self.assertEqual(result["token_usage"], {"input_tokens": 96, "output_tokens": 12,
                                                     "total_tokens": 108})
            self.assertEqual(result["cost"]["total_cost"], 27 / 4096)
            whole = build_trace(2, 3, 512)
            store.log_spans(experiment, whole)
            self.assertEqual(verify_trace(store, whole), result)
            empty = build_trace(3, 1, 0)
            store.log_spans(experiment, empty[:1])
            verify_totals(store, empty[0].trace_id, 0)
            store.log_spans(experiment, empty[1:])
            verify_trace(store, empty)
            with self.assertRaises(RuntimeError):
                verify_totals(store, root.trace_id, 2)
            with self.assertRaises(RuntimeError):
                verify_trace(store, build_trace(1, 3, 513))
            with self.assertRaises(RuntimeError):
                verify_trace(store, [*spans[:-1], spans[-2]])
