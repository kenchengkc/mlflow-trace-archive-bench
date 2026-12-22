"""Check cursor name reuse and compare matched CLOSE calls with utility tracking enabled."""
import argparse
from pathlib import Path
from statistics import median

from bench.ingestion.otlp_query_write import SOURCE_SHA256
from bench.ingestion.otlp_timed_sync import assignments, name_order
from results.ingestion.compare_otlp_close_sync import checked_measurement, describe
from results.ingestion.compare_otlp_closes import write_csv
from results.ingestion.compare_otlp_timed_sync import check_pair, read_report
from results.ingestion.compare_otlp_waits import MS


def write_samples(call):
    """Only the diagnostic build marks the query-byte write as an Extension wait."""
    marks = [(a, b) for a, b, state, kind, event, _, _, is_close in call["matches"]
             if is_close and state == "active" and kind == event == "Extension"]
    # Bound the time between observations using the inner edges of complete polls.
    span = max(0, marks[-1][0] - marks[0][1]) / MS if marks else 0
    return {"write_polls": len(marks), "write_span_ms": span}


def name_stats(server):
    reused = server["name_mode"] == "reused"
    prime = server["prime_ms"]
    if (server["matched_prime"] is not reused or server["records_before"] != int(reused)
            or server["records_after"] != 1 or server["calls_after"] != 1 + reused
            or prime < 0 or server["execution_ms"] != server["total_ms"] - (prime if reused else 0)):
        raise ValueError("Unexpected query text, call count or execution time")
    return {key: server[key] for key in ("name_mode", "matched_prime", "records_before", "records_after",
                                         "calls_after", "prime_ms", "total_ms")}


def analyze(report):
    if not report.get("compare_close_names") or report.get("skip_close_stats"):
        raise ValueError("Expected --compare-close-names with utility tracking enabled")
    marked = "query_write_marker" in report
    if marked and report["query_write_marker"] != SOURCE_SHA256:
        raise ValueError("Unknown query write probe")
    trials = iter(report["trials"])
    rows = []
    for rate, index, order in assignments(report["pairs_per_rate"], cursor_study=True):
        reference = None
        targets = set()
        for arm in order:
            for mode in name_order(index, arm):
                trial = next(trials, None)
                if not trial or (trial["rate"], trial["round"], trial["timer"]["arm"],
                                 trial["timer"]["server_close"]["name_mode"]) != (rate, index, arm, mode):
                    raise ValueError("Incomplete or misordered cursor name comparison")
                if reference is None:
                    reference = trial
                else:
                    check_pair(reference, trial)
                row, call = checked_measurement(report, trial)
                targets.add((row["client"], row["request"], row["close"]))
                row.update(name_stats(trial["timer"]["server_close"]))
                if marked:
                    row.update(write_samples(call))
                rows.append(row)
        if len(targets) != 1:
            raise ValueError("Selected cursor differs across trials")
    if not rows or next(trials, None) is not None:
        raise ValueError("Expected complete four-trial blocks")
    return rows


def summarize(rows):
    by_mode = {}
    for row in rows:
        pairs = by_mode.setdefault(row["name_mode"], {})
        pairs.setdefault(row["pair"], {})[row["arm"]] = row
    for mode, pairs in by_mode.items():
        print(mode)
        describe(list(pairs.values()))
        if "write_polls" in rows[0]:
            for arm in ("sync", "control"):
                hits = [p[arm] for p in pairs.values() if p[arm]["write_polls"]]
                print(f"  {arm}: {len(hits)} calls sampled in query write,"
                      f" {sum(r['write_polls'] for r in hits)} polls")
    both = [(p["sync"], by_mode["reused"][i]["sync"]) for i, p in by_mode["unique"].items()]
    overlaps = [(a, b) for a, b in both if a["overlap_ms"] and b["overlap_ms"]]
    for label, group in (("all", both), ("both overlapped", overlaps)):
        if group:
            delta = median(a["pg_ms"] - b["pg_ms"] for a, b in group)
            print(f"Unique minus reused, {label} ({len(group)}): median {delta:+.3f} ms")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    results = analyze(read_report(args.report))
    summarize(results)
    if args.output:
        write_csv(results, args.output)
