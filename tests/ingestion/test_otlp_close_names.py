from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from bench.ingestion import otlp_timed_sync as study
from bench.ingestion.otlp_query_write import marked_source
from results.ingestion.compare_otlp_close_names import MS, analyze, name_stats, write_samples


class CursorNameTest(unittest.TestCase):
    def test_name_order_reverses_across_arms_and_repetitions_of_each_seed(self):
        for i in range(6):
            order = study.name_order(i, "sync")
            self.assertEqual(set(order), {"unique", "reused"})
            self.assertEqual(order[::-1], study.name_order(i, "control"))
            self.assertEqual(order[::-1], study.name_order(i + 6, "sync"))

    def test_counts_whole_query_text_records(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "query_texts"
            path.write_bytes(b'CLOSE "target1"\0SELECT 1\0CLOSE "target"\0other CLOSE "target"\0')
            self.assertEqual(study.text_records(path, "target"), 1)
            self.assertEqual(study.text_records(path, "other"), 0)

    def test_subtracts_prime_only_when_reusing_the_same_statement(self):
        cur = SimpleNamespace(name="target", connection=SimpleNamespace(get_backend_pid=lambda: 17))
        for reused in (True, False):
            mode = "reused" if reused else "unique"
            stats = {"query": 'CLOSE "target"', "queryid": 51 if reused else 52,
                     "calls": 1 + reused, "execution_ms": .04, "start_us": 10, "end_us": 90}
            with ThreadPoolExecutor(max_workers=1) as pool, \
                    patch.object(study, "prime_close", return_value=(None, 51, .01, int(reused))), \
                    patch.object(study, "text_records", return_value=1):
                probe = study.CloseSync(pool, "control", 10, 1, name_mode=mode)
                probe.measure(cur, lambda c: None, lambda _: json.dumps(stats))
                server = probe.event(0)["server_close"]
            self.assertAlmostEqual(server["execution_ms"], .03 if reused else .04)
            self.assertEqual(name_stats(server)["records_before"], int(reused))
            for key, value in (("calls_after", 3), ("records_after", 2), ("matched_prime", not reused),
                               ("execution_ms", .06)):
                with self.assertRaisesRegex(ValueError, "query text"):
                    name_stats({**server, key: value})

    def test_takes_inner_edges_of_active_marked_close_samples(self):
        def sample(t, state="active", event="Extension", close=True):
            return (t * MS, (t + 1) * MS, state, "Extension", event, 0, 0, close)

        samples = [sample(1, close=False), sample(5), sample(10), sample(15, state="idle"),
                   sample(20, event="DataFileExtend")]
        self.assertEqual(write_samples({"matches": samples}), {"write_polls": 2, "write_span_ms": 4})
        self.assertEqual(write_samples({"matches": samples[:1]}), {"write_polls": 0, "write_span_ms": 0})

    def test_rejects_incomplete_blocks_and_unknown_extension_sources(self):
        with self.assertRaisesRegex(ValueError, "misordered"):
            analyze({"compare_close_names": True, "trials": [], "pairs_per_rate": 1})
        with self.assertRaisesRegex(ValueError, "14.19"):
            marked_source(b"other version")
