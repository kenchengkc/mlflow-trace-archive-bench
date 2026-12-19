"""Seeded per-client span arrivals and deadline-bounded OTLP batch schedules."""
from random import Random


def arrivals(steps: int, seed: int, pattern: str) -> list[tuple[int, int, int]]:
    """Return (arrival ms, trace number, build_trace index) in completion order."""
    if steps < 1 or pattern not in ("staggered", "bursty"):
        raise ValueError("Expected positive steps and a staggered or bursty pattern")
    rng = Random(seed)
    events = []
    for trace in range(4):
        model = 50 * trace + rng.randrange(50)
        for i in range(1, 2 * steps, 2):
            if i > 1:
                model += rng.randint(140, 260)
            tool = model + rng.randint(5, 45)
            events.extend(((model, trace, i), (tool, trace, i + 1)))
        events.append((tool + rng.randint(1, 10), trace, 0))

    events.sort()
    start = events[0][0]
    # The first release is time zero for both patterns. Keep completion order within bursts.
    window = 1000 if pattern == "bursty" else 1
    return [((ms - start) // window * window, trace, i) for ms, trace, i in events]


def plan_batches(events, policy: str, wait_ms: int):
    """Release up to eight spans when full or when the oldest span reaches its deadline."""
    if policy not in ("mixed", "trace") or wait_ms < 0:
        raise ValueError("Expected a mixed or trace policy and nonnegative wait")
    pending = {}
    output = []
    previous = 0
    for event in events:
        ms, trace, _ = event
        if ms < previous:
            raise ValueError("Arrival times must be nonnegative and in order")
        previous = ms
        # Each queue has the same timeout, so insertion order is also deadline order.
        while pending:
            oldest = next(iter(pending))
            deadline = pending[oldest][0][0] + wait_ms
            if deadline > ms:
                break
            output.append((deadline, pending.pop(oldest)))
        key = trace if policy == "trace" else None
        batch = pending.setdefault(key, [])
        batch.append(event)
        if len(batch) == 8:
            output.append((ms, pending.pop(key)))

    output.extend((batch[0][0] + wait_ms, batch) for batch in pending.values())
    return output
