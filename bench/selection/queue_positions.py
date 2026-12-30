"""Rebuild the two 95%-archived queues and save where their eligible traces sit.

Rebuilding needs PostgreSQL. It stops unless every trace header, count and returned
batch matches the saved study. Positions count matching headers from the oldest, starting
at 1. The file stores the gap from one eligible trace to the next to stay small.
"""

import argparse
import gzip
import hashlib
from itertools import accumulate
import json
from pathlib import Path

from bench.selection.queues import CREATE_INDEX, inspect_queue, prepare, strategy_queries
from bench.shared.local_postgres import local_postgres

STUDY_DIR = Path(__file__).resolve().parents[2] / "results" / "strategy-study"
STUDY = STUDY_DIR / "matched-queues.json.gz"
POSITIONS = STUDY_DIR / "queue-positions.json"
EVIDENCE = ("layout", "header_sha256", "result_sha256", "matching_headers", "returned",
            "kth_eligible_header_position", "eligible_remaining_in_scope")


def load_study() -> dict:
    with gzip.open(STUDY, "rt", encoding="utf-8") as source:
        return json.load(source)


def positions(queue: dict) -> list[int]:
    return list(accumulate(queue["position_gaps"]))


def rebuild(case: dict, seed: int) -> dict:
    """Recreate one saved queue, check it against the study and return its eligible positions."""
    found = []
    with local_postgres() as sql:
        counts = prepare(sql, case["rows"], case["archived_pct"], layout=case["layout"], seed=seed)
        sql(CREATE_INDEX)
        queue = inspect_queue(sql, case["batch_size"], case["experiment_ids"], eligible_positions=found)
        batches = {name: sql(query, variables={"batch_size": case["batch_size"]})
                   for name, query in strategy_queries(tuple(case["experiment_ids"])).items()}
    for key, value in {**counts, **queue, "eligible_remaining_in_scope": len(found)}.items():
        if value != case[key]:
            raise RuntimeError(f"{case['layout']}: rebuilt {key} differs from the saved study")
    for name, rows in batches.items():
        if hashlib.sha256(rows.encode()).hexdigest() != case["result_sha256"]:
            raise RuntimeError(f"{case['layout']}: {name} returned a different batch than the saved study")
    gaps = [after - before for before, after in zip([0, *found], found)]
    return {**{key: case[key] for key in EVIDENCE}, "position_gaps": gaps}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=POSITIONS)
    args = parser.parse_args()
    study = load_study()
    queues = [rebuild(case, study["seed"]) for case in study["cases"]]
    # One line per queue keeps the file compact and its diffs readable.
    lines = ",\n".join(json.dumps(queue, separators=(",", ":")) for queue in queues)
    args.output.write_text(f'{{"seed":{study["seed"]},"queues":[\n{lines}\n]}}\n', encoding="utf-8")
    for queue in queues:
        print(f"{queue['layout']}: {len(queue['position_gaps']):,} eligible traces among "
              f"{queue['matching_headers']:,} matching headers. Every saved check matched.")


if __name__ == "__main__":
    main()
