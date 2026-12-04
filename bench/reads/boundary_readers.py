"""Yield ordered trace results as each batch in an MLflow search completes."""
from collections import deque

from bench.reads.partial_batch_client import iter_partial_batches, retry_policy


def _decode(records):
    from google.protobuf.json_format import ParseDict
    from mlflow.entities import Trace
    from mlflow.protos.service_pb2 import Trace as ProtoTrace

    for ident, raw in records.items():
        trace = Trace.from_proto(ParseDict(raw, ProtoTrace()))
        if trace.info.trace_id != ident:
            raise ValueError("Trace ID does not match the batch record key")
        yield ident, trace


def _split_batch(ids, api, max_retries, backoff_factor, backoff_jitter, immediate):
    policy = retry_policy(max_retries, backoff_factor, backoff_jitter)
    pending = deque([(ids, max_retries)])
    isolated = deque()
    healthy = {}
    errors = {}
    while pending or isolated:
        if pending:
            group, remaining = pending.popleft()
            # The original client shares one wait across sibling probes at each depth.
            if not immediate and policy is not None and remaining < policy.total:
                policy = policy.increment()
                policy.sleep()
            retry = policy
        else:
            # Drain split probes first. Each failed singleton starts its own backoff.
            group, remaining, retry = isolated.popleft()
            if retry is not None:
                retry = retry.increment()
                retry.sleep()
        status, code, records = api.fetch("batch", group)
        if (status, code) == (200, None):
            if not isinstance(records, dict) or not records.keys() <= set(group):
                raise ValueError("Unexpected IDs in batch response")
            healthy.update(_decode(records))
            for ident in group:
                errors.pop(ident, None)
        elif (status, code) != (500, "INVALID_STATE"):
            raise RuntimeError(f"batchGet returned HTTP {status} ({code})")
        elif len(group) == 1:
            errors[group[0]] = code
            if remaining:
                if immediate:
                    isolated.append((group, remaining - 1, retry))
                else:
                    pending.append((group, remaining - 1))
        else:
            if not remaining:
                raise RuntimeError("Retry budget exhausted before isolating the failed trace")
            middle = len(group) // 2
            pending.append((group[:middle], remaining - 1))
            pending.append((group[middle:], remaining - 1))
        yield [healthy[i] for i in ids if i in healthy], {i: errors[i] for i in ids if i in errors}


def iter_boundary_batches(ids, api, reader, batch_size, max_retries, backoff_factor=0, backoff_jitter=0):
    """Read initial groups before retrying and yield a page snapshot after each response.

    A split probe spends a retry for each ID it requests. A multi-ID HTTP 500
    identifies no particular trace. Only a singleton failure or an explicit
    per-trace response contributes to the error map. Omitted IDs stay absent.
    """
    ids = list(ids)
    if reader not in ("client", "immediate", "partial"):
        raise ValueError(f"Unknown progressive reader: {reader}")
    if len(set(ids)) != len(ids):
        raise ValueError("Duplicate trace IDs in request")
    if not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(max_retries, int) or max_retries < 0:
        raise ValueError("max_retries must be a nonnegative integer")

    readers = deque()
    pages = []
    for start in range(0, len(ids), batch_size):
        group = ids[start:start + batch_size]
        if reader == "partial":
            updates = iter_partial_batches(group, api.fetch_partial, max_retries, backoff_factor, backoff_jitter)
        else:
            updates = _split_batch(group, api, max_retries, backoff_factor, backoff_jitter,
                                   immediate=reader == "immediate")
        readers.append((len(pages), updates))
        pages.append(([], {}))

    while readers:
        index, updates = readers.popleft()
        try:
            pages[index] = next(updates)
        except StopIteration:
            continue
        readers.append((index, updates))
        traces = [trace for rows, _ in pages for trace in rows]
        errors = {i: code for _, failures in pages for i, code in failures.items()}
        yield traces, errors
