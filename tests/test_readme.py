import gzip
import json
from pathlib import Path
import unittest

from summarize import STRATEGIES, include_planning

ROOT = Path(__file__).resolve().parents[1]


FULL_CHECKOUT = unittest.skipUnless((ROOT / "results" / "tag-upsert").is_dir(), "needs the full checkout")


def load(name):
    with gzip.open(ROOT / "results" / name, "rt", encoding="utf-8") as source:
        return json.load(source)


def medians(case):
    return {name: f"{include_planning(case['strategies'][name])['median_ms']:,.2f} ms" for name in STRATEGIES}


class ReadmeNumbersTest(unittest.TestCase):
    """Fail when a headline number in the README stops matching its saved report."""

    def setUp(self):
        self.readme = (ROOT / "README.md").read_text(encoding="utf-8")

    def test_matched_queue_table(self):
        cases = load("strategy-study/matched-queues.json.gz")["cases"]
        columns = [medians(case) for case in cases]
        for name, label in {"global": "Global scan", "per_experiment": "Per experiment",
                            "bounded_probe": "Bounded probe"}.items():
            row, = [line for line in self.readme.splitlines() if line.startswith(f"| [{label}]")]
            cells = [f"**{lane[name]}**" if name == min(lane, key=lambda key: float(lane[key][:-3])) else lane[name]
                     for lane in columns]
            self.assertTrue(row.endswith(" | ".join(["", *cells, ""]).rstrip()), row)
        for case in cases:
            self.assertIn(f"{case['kth_eligible_header_position']:,} headers", self.readme)

    def test_million_trace_times(self):
        fresh, late = (medians(load(f"strategy-study/million-{name}.json.gz")["cases"][0]) for name in ("start", "late"))
        for time in (fresh["global"], late["global"], late["bounded_probe"]):
            self.assertIn(time, self.readme)

    @FULL_CHECKOUT
    def test_tag_write_counts_and_savings(self):
        reports = [load(f"tag-upsert/run-{run}/runner-{runner}.json.gz") for run in (1, 2) for runner in (1, 2)]
        counts = {mode: {p["sql_statements"] for report in reports for queue in report["diagnostics"]
                         if queue["workload"] == "default" and queue["mode"] == mode
                         for p in queue["passes"] if p["archived_count"] == report["compared_pass_size"]}
                  for mode in ("stock", "tag_upsert")}
        (before,), (after,) = counts.values()
        self.assertIn(f"from {before} to {after} SQL statements", self.readme)
        saved = [-report["summary"]["default"]["paired"]["median_difference_pct"] for report in reports]
        self.assertIn(f"{min(saved):.1f}% to {max(saved):.1f}%", self.readme)

    @FULL_CHECKOUT
    def test_retry_downloads(self):
        searches = [case for host in ("linux", "macos")
                    for case in load(f"archive-read-outcomes/partial-batch-{host}.json.gz")["cases"]
                    if case["state"] == "persistent_last" and case["max_retries"] == 7]
        (before,), (after,) = ({case["s3_gets"] for case in searches if case["reader"] == reader}
                               for reader in ("stock", "partial"))
        self.assertIn(f"from {before} to {after}", self.readme)


if __name__ == "__main__":
    unittest.main()
