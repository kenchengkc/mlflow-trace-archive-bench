import unittest

from bench.reads.boundary_checks import ROUTE, verify_timed_boundary


IDS = list("abcdefghijk")
BAD = IDS[-1]
DEADLINE = 5_000_000_000


def search(reader, missed=False, last_start=DEADLINE):
    stock = reader == "stock"
    partial = reader == "partial"
    wire = []
    waves = []
    for group, start, broken in (([], 0, False), (IDS[:10], 10, False),
                                 ([BAD], 20, True), ([BAD], last_start, missed)):
        failed = broken and not partial
        wire.append({
            "method": "GET" if group else "POST", "path": ROUTE + ("batchGet" if group else "search"),
            "status": 500 if failed else 200, "error_code": "INVALID_STATE" if failed else None,
            "ids": group, "s3_get_ids": group, "opt_in": bool(group) and partial,
            "started_ns": start, "finished_ns": start + 3,
        })
        if group and not stock:
            waves.append({"ids": IDS if BAD in group and not broken else IDS[:10],
                          "received_ns": start + 4, "errors": {BAD: "INVALID_STATE"} if broken else {}})
    return {
        "reader": reader, "wire": wire, "waves": waves, "metadata_ids": IDS, "max_retries": 1,
        "elapsed_ns": last_start + 5, "first_healthy_ns": last_start + 5 if stock else 14,
        "returned_ids": IDS[:10] if missed else IDS, "request_error": None,
        "trace_errors": {BAD: "INVALID_STATE"} if missed else {},
        "repair_started_ns": DEADLINE, "repair_finished_ns": DEADLINE + 2,
    }


class ClockChecksTest(unittest.TestCase):
    def test_overlapping_request_can_read_either_version(self):
        for reader in ("stock", "partial"):
            result = verify_timed_boundary(search(reader), IDS, BAD, 5)
            self.assertEqual(result, {"missed_repair": False, "failed_reads": 1,
                                      "full_recovery_ns": DEADLINE + (5 if reader == "stock" else 4)})
        for start in (30, DEADLINE):
            result = verify_timed_boundary(search("immediate", True, start), IDS, BAD, 5)
            self.assertEqual(result, {"missed_repair": True, "failed_reads": 2, "full_recovery_ns": None})

    def test_rejects_outcomes_inconsistent_with_the_write(self):
        for receipt in (search("partial", True, DEADLINE + 5),
                        search("stock", False, 30),
                        dict(search("client"), repair_started_ns=DEADLINE - 1)):
            with self.assertRaises(RuntimeError):
                verify_timed_boundary(receipt, IDS, BAD, 5)

    def test_rejects_early_exit_and_reordered_recovery(self):
        for receipt in (dict(search("immediate", True, 30), max_retries=2),
                        dict(search("partial"), returned_ids=IDS[::-1])):
            with self.assertRaises(RuntimeError):
                verify_timed_boundary(receipt, IDS, BAD, 5)
