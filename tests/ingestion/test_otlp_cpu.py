from time import perf_counter_ns
import unittest

from bench.ingestion.cpu_load import workers
from bench.ingestion.otlp_cpu import cases, check_workers
from bench.ingestion.otlp_saturation import CLIENTS, GROWTH_BYTES, WAIT_MS
from bench.ingestion.otlp_timed_sync import CYCLES, STEPS
from results.ingestion.compare_otlp_cpu import analyze


class CpuLoadTest(unittest.TestCase):
    def test_each_schedule_reverses_all_four_trials_and_keeps_pairs_adjacent(self):
        blocks = [[] for _ in range(6)]
        for i, enabled, mode in cases(len(blocks)):
            blocks[i].append((enabled, mode))
        for first, second in zip(blocks[:3], blocks[3:], strict=True):
            self.assertEqual(set(first), {(on, m) for on in (True, False) for m in ("control", "loaded")})
            self.assertEqual(first[::-1], second)
            self.assertEqual(first[0][0], first[1][0])
            self.assertEqual(first[2][0], first[3][0])

    def test_every_worker_must_start_during_warmup_and_cover_drain(self):
        start, ack = 10**6, 16 * 10**6
        sample = {"start_ns": start - 1, "end_ns": ack, "cpu_ns": 100}
        check_workers([sample], 1, 1, ack)
        for invalid in ([], [dict(sample, start_ns=start)], [dict(sample, end_ns=ack - 1)]):
            with self.assertRaises(ValueError):
                check_workers(invalid, 1, 1, ack)

    def test_sleeping_control_and_failure_both_reap_workers(self):
        with workers(1, "control") as control:
            control.start(perf_counter_ns())
            control.finish()
        self.assertEqual(control.children[0].returncode, 0)
        self.assertGreater(control.samples[0]["end_ns"], control.samples[0]["start_ns"])
        with self.assertRaisesRegex(RuntimeError, "client failed"):
            with workers(1, "loaded") as active:
                active.start(perf_counter_ns())
                raise RuntimeError("client failed")
        self.assertIsNotNone(active.children[0].returncode)

    def test_reject_missing_trials_or_a_scheduled_sync(self):
        report = {"policy": "hybrid", "clients": CLIENTS, "steps": STEPS, "cycles": CYCLES,
                  "growth_bytes": GROWTH_BYTES, "wait_ms": WAIT_MS, "worker_count": 1,
                  "logical_cpus": 4, "blocks": 1, "trials": []}
        for trials in ([], [{"round": 0, "rate": 680, "load": "control", "timer": {}}]):
            with self.assertRaisesRegex(ValueError, "misordered"):
                analyze({**report, "trials": trials})
