"""Plot paired PostgreSQL CLOSE durations with unique and reused cursor names."""
import argparse
import csv
from pathlib import Path

from results.ingestion.plot_otlp_close_sync import plot_pairs


def plot(rows, output):
    groups = {"unique": [], "reused": []}
    leads = set()
    for row in rows:
        if row["name_mode"] not in groups:
            raise ValueError("Expected unique or reused cursor names")
        groups[row["name_mode"]].append(row)
        leads.add(int(row["lead_ms"]))
    if len(leads) != 1:
        raise ValueError("Expected a single sync lead time")
    if {int(row["pair"]) for row in groups["unique"]} != {int(row["pair"]) for row in groups["reused"]}:
        raise ValueError("Expected the same trial pairs for both cursor names")
    panels = {"Unique cursor names": groups["unique"], "Reused cursor names": groups["reused"]}
    lead, = leads
    plot_pairs(panels, output, f"PostgreSQL CLOSE with a {lead} ms sync lead at 680 spans/s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        plot(csv.DictReader(stream), args.output)
