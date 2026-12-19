"""Seeded per-client span arrivals and deadline-bounded OTLP batch schedules."""
from random import Random


MAX_BATCH = 8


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
    """Send full queues immediately. Only hybrid combines partial queues at a deadline."""
    if policy not in ("mixed", "trace", "hybrid") or wait_ms < 0:
        raise ValueError("Expected a mixed, trace or hybrid policy and nonnegative wait")
    pending = {}
    output = []

    def head(key):
        return pending[key][0][0]

    def flush_due(now):
        while pending:
            # Taking part of a queue can change which trace is due next.
            oldest = min(pending, key=head)
            deadline = head(oldest) + wait_ms
            if now is not None and deadline > now:
                break
            batch = pending.pop(oldest)
            if policy == "hybrid":
                for key in sorted(pending, key=head):
                    queue = pending[key]
                    take = min(len(queue), MAX_BATCH - len(batch))
                    batch.extend(queue[:take])
                    del queue[:take]
                    if not queue:
                        del pending[key]
                    if len(batch) == MAX_BATCH:
                        break
            output.append((deadline, batch))

    previous = 0
    for event in events:
        ms, trace, _ = event
        if ms < previous:
            raise ValueError("Arrival times must be nonnegative and in order")
        previous = ms
        flush_due(ms)
        key = None if policy == "mixed" else trace
        batch = pending.setdefault(key, [])
        batch.append(event)
        if len(batch) == MAX_BATCH:
            output.append((ms, pending.pop(key)))

    flush_due(None)
    return output
