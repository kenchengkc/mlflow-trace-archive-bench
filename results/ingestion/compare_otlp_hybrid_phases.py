"""Reproduce the short replay and the matched requests in the macOS study guide."""
import gzip
import json
from pathlib import Path
from statistics import mean

from bench.ingestion.otlp_arrivals import NS_PER_MS
from bench.ingestion.otlp_hybrid_phases import request_times, service_times
from bench.ingestion.otlp_saturation import measure, schedule


RESULTS = Path(__file__).resolve().parents[1]


def read(path):
    with gzip.open(RESULTS / path, "rt", encoding="utf-8") as stream:
        return json.load(stream)


def signature(req):
    # Each cycle gets new trace IDs but repeats the four original positions per client.
    return req["body_bytes"], [(t % 4, i) for _, t, i in req["events"]], req["server"]["calls"]


def compare():
    short = read("otlp-saturation/macos-repeat.json.gz")
    previous = None
    for case in short["cases"]:
        if case["policy"] == "hybrid" and case["rate"] in (560, 680):
            _, ends = schedule(short["steps"], 1008, case["rate"])
            clients = case["trials"][2]["clients"]
            batches = [[(r["body_bytes"], [e[1:] for e in r["events"]]) for r in c] for c in clients]
            if previous is not None and previous != batches:
                raise ValueError("Short replays differ in batch membership or payload length")
            previous = batches
            stats = service_times(clients, ends, False)
            times = {k: round(v, 3) for k, v in stats["service_ms"].items()}
            print(f"Short repeat, round 3 at {case['rate']} spans/s (ms)", times)

    report = read("otlp-hybrid-phases/macos.json.gz")
    profiles = {t["rate"]: t["clients"] for t in report["trials"] if t["mode"] == "profile" and t["round"] == 2}
    _, ends = schedule(report["steps"], 1008, 560)
    original = profiles[560]
    early = measure(original, ends)
    print("First four cycles at 560 spans/s", {k: early[k] for k in ("p95_ms", "queue_depths", "saturated")})

    # Select by actual dispatch time to locate the work in progress during queue buildup.
    indexes = [(i, j) for i, client in enumerate(original) for j, req in enumerate(client)
               if ends[0] * NS_PER_MS <= req["start_ns"] < ends[-1] * NS_PER_MS]
    for rate, clients in sorted(profiles.items()):
        for offset in (0, report["cycles"] - 4):
            samples = []
            for i, j in indexes:
                client = clients[i]
                req = client[j + offset * (len(client) // report["cycles"])]
                if signature(req) != signature(original[i][j]):
                    raise ValueError("Matched requests differ in spans, payload length or SQL calls")
                parts = request_times(req, True)
                samples.append({**parts, "busy": sum(parts.values()), "fetch": req["server"]["fetch_ns"],
                                "execute": req["server"]["sql_ns"]})
            times = {k: round(mean(s[k] for s in samples) / NS_PER_MS, 3) for k in samples[0]}
            print(f"{rate} spans/s, offset {offset} cycles, {len(samples)} requests (ms)", times)


if __name__ == "__main__":
    compare()
