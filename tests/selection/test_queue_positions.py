from collections import Counter
import hashlib
import json
import unittest

from bench.selection.queue_positions import EVIDENCE, POSITIONS, load_study, positions, rebuild


def seeded_headers(rows: int) -> list[tuple]:
    """Repeat the header formulas in sql/seed.sql, in archival order."""
    headers = []
    for n in range(1, rows + 1):
        experiment = 99 if n % 31 == 0 else 1 if n % 10 < 6 else 2 + n // 10 % 7
        millis = 1700000000000 + (n - 1) // 8 - rows * 98 // 100 // 8
        status = "IN_PROGRESS" if n % 19 == 0 else "ERROR" if n % 7 == 0 else "OK"
        spans = 0 if n % 13 == 0 else 2 if n % 5 == 0 else 1
        headers.append((millis, f"tr-{rows - n + 1:032x}", experiment, status, spans))
    return sorted(headers)


class QueuePositionsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.study = load_study()
        cls.saved = json.loads(POSITIONS.read_text(encoding="utf-8"))

    def test_positions_match_the_saved_study_without_a_database(self):
        self.assertEqual(self.saved["seed"], self.study["seed"])
        self.assertEqual(len(self.saved["queues"]), len(self.study["cases"]))
        for queue, case in zip(self.saved["queues"], self.study["cases"]):
            with self.subTest(layout=case["layout"]):
                self.assertEqual({key: queue[key] for key in EVIDENCE}, {key: case[key] for key in EVIDENCE})
                headers = seeded_headers(case["rows"])
                lines = "".join(f"{trace}|{experiment}|{millis}|{status}\n"
                                for millis, trace, experiment, status, _ in headers)
                self.assertEqual(hashlib.sha256(lines.encode()).hexdigest(), case["header_sha256"])

                matching = [h for h in headers if h[2] in case["experiment_ids"]
                            and h[0] <= 1700000000000 and h[3] != "IN_PROGRESS"]
                self.assertEqual(len(matching), case["matching_headers"])
                found = positions(queue)
                self.assertTrue(all(gap > 0 for gap in queue["position_gaps"]))
                self.assertLessEqual(found[-1], len(matching))
                self.assertEqual(len(found), case["eligible_remaining_in_scope"])
                self.assertEqual(found[case["batch_size"] - 1], case["kth_eligible_header_position"])
                self.assertEqual(sum(p <= case["probe_limit"] for p in found), case["eligible_in_prefix"])

                eligible = [matching[p - 1] for p in found]
                batch = [f"{trace}|{experiment}|{millis}" for millis, trace, experiment, *_
                         in eligible[:case["batch_size"]]]
                self.assertEqual(batch, case["expected_rows"])
                self.assertEqual(hashlib.sha256("\n".join(batch).encode()).hexdigest(), case["result_sha256"])
                self.assertEqual(Counter((h[2], h[4]) for h in eligible),
                                 {(g["experiment_id"], g["span_count"]): g["remaining"] for g in case["strata"]})

    def test_rebuilding_the_queues_reproduces_every_position(self):
        for queue, case in zip(self.saved["queues"], self.study["cases"]):
            with self.subTest(layout=case["layout"]):
                self.assertEqual(rebuild(case, self.study["seed"]), queue)


if __name__ == "__main__":
    unittest.main()
