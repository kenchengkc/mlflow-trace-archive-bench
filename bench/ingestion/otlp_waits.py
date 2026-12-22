"""Match PostgreSQL and host observations to recorded OTLP driver calls."""
from bisect import bisect_left, bisect_right
from contextlib import contextmanager, nullcontext
import gc
from time import perf_counter_ns


class Activity:
    def __init__(self, samples):
        self.samples = samples
        self.collections = []

    def collect(self, phase, info):
        now = perf_counter_ns()
        if phase == "start":
            self.start = now
        elif hasattr(self, "start"):
            self.collections.append((self.start, now, info["generation"]))

    def window(self, epoch, elapsed):
        stop = epoch + elapsed
        data = {"gc": [[a - epoch, b - epoch, gen] for a, b, gen in self.collections if a < stop and b > epoch]}
        if self.samples is not None:
            data["polls"] = [[a - epoch, b - epoch, rows] for a, b, rows in self.samples["polls"]
                             if epoch <= a <= b <= stop]
            # Retain a counter reading on either side of the trial for interval deltas.
            host = self.samples["host"]
            times = [s["ns"] for s in host]
            left = bisect_right(times, epoch) - 1
            right = bisect_left(times, stop)
            if not data["polls"] or left < 0 or right == len(host):
                raise RuntimeError("Sampler did not cover the replay")
            data["host"] = []
            for row in host[left:right + 1]:
                counters = {k: v - host[left][k] for k, v in row.items() if k not in ("ns", "backends", "io")}
                data["host"].append({**row, "ns": row["ns"] - epoch, **counters})
            if "storage" in self.samples:
                data["storage"] = self.samples["storage"]
                for key in ("sizes", "locks", "checkpointer_waits", "pages"):
                    if key not in data["storage"]:
                        continue
                    data["storage"][key] = [[a - epoch, b - epoch, *values]
                                            for a, b, *values in data["storage"][key] if epoch <= a <= b <= stop]
        return data


@contextmanager
def record_activity(uri, *, sampled, storage=False, disk_io=None, separate_storage=False, trace_closes=False):
    from bench.ingestion.otlp_sampler import observe

    with observe(uri, storage=storage, disk_io=disk_io,
                 separate_storage=separate_storage, trace_closes=trace_closes) if sampled else nullcontext() as samples:
        activity = Activity(samples)
        gc.callbacks.append(activity.collect)
        try:
            yield activity
        finally:
            gc.callbacks.remove(activity.collect)


def driver_calls(trial):
    for client in trial["clients"]:
        for req in client:
            server = req["server"]
            prev = server["entry_ns"]
            for call in server["driver_calls"]:
                if not prev <= call["start_ns"] < call["end_ns"] <= server["response_ns"]:
                    raise ValueError("Out-of-order driver call or timing outside its HTTP request")
                prev = call["end_ns"]
                yield call


def _idle_tail(call, polls):
    """Conservative time after a new command reached idle, allowing 1 ms for clock error."""
    if not polls:
        return 0
    before, after, state, _, event, query_age, state_age, *_ = polls[-1]
    if (event != "ClientRead" or state != "idle in transaction" or query_age is None
            or state_age is None or not 0 <= state_age <= query_age):
        return 0
    margin = 1_000_000
    if before - query_age * 1000 < call["start_ns"] + margin:
        return 0
    return max(0, call["end_ns"] - (after - state_age * 1000) - margin)


def correlate(trial):
    """Only use observations whose entire sampling query fits inside this driver's call."""
    polls = trial["polls"]
    starts = [p[0] for p in polls]
    host = [s["ns"] for s in trial["host"]]
    collections = [(a, b) for a, b, generation in trial["gc"] if generation == 2]
    for call in driver_calls(trial):
        start, end = call["start_ns"], call["end_ns"]
        matched = []
        for i in range(bisect_left(starts, start), bisect_left(starts, end)):
            before, after, rows = polls[i]
            if after <= end:
                matched.extend((before, after, *row[1:]) for row in rows if row[0] == call["pid"])
        bucket = bisect_right(host, (start + end) // 2) - 1
        if not 0 <= bucket < len(host) - 1:
            raise ValueError("Driver call is outside the sampled host intervals")
        paused = sum(max(0, min(b, end) - max(a, start)) for a, b in collections)
        yield {**call, "duration_ns": end - start, "matches": matched, "gc2_ns": paused,
               "host_index": bucket, "idle_tail_ns": _idle_tail(call, matched)}
