"""Progressive client for the benchmark's opt-in partial trace batch response."""


def retry_policy(max_retries, backoff_factor, backoff_jitter):
    if backoff_factor < 0 or backoff_jitter < 0:
        raise ValueError("Retry delays must be nonnegative")
    if not (backoff_factor or backoff_jitter):
        return None
    from urllib3.util import Retry

    if not hasattr(Retry.DEFAULT, "backoff_jitter"):
        from mlflow.utils.request_utils import JitteredRetry as Retry
    return Retry(total=max_retries, backoff_factor=backoff_factor, backoff_jitter=backoff_jitter)


def iter_partial_batches(ids, fetch, max_retries, backoff_factor=0, backoff_jitter=0):
    """Yield ordered snapshots of readable traces and remaining per-trace errors.

    fetch(ids) sends one request and returns (traces, errors_by_id). Exceptions
    propagate. As in MLflow's batchGet, an omitted ID has no returned trace.
    Only explicit INVALID_STATE entries are eligible for another attempt.
    """
    ids = list(ids)
    if len(ids) != len(set(ids)):
        raise ValueError("Duplicate trace IDs in request")
    if not isinstance(max_retries, int) or max_retries < 0:
        raise ValueError("max_retries must be a nonnegative integer")
    policy = retry_policy(max_retries, backoff_factor, backoff_jitter)

    healthy = {}
    errors = {}
    pending = ids
    for attempt in range(max_retries + 1):
        if not pending:
            return
        if attempt and policy is not None:
            policy = policy.increment()
            policy.sleep()
        requested = set(pending)
        traces, failures = fetch(pending)
        if not isinstance(failures, dict) or not failures.keys() <= requested:
            raise ValueError("Unexpected error IDs in partial batch response")
        if any(not isinstance(code, str) or not code for code in failures.values()):
            raise ValueError("Invalid error code in partial batch response")
        for trace in traces:
            trace_id = trace.info.trace_id
            if trace_id not in requested or trace_id in healthy or trace_id in failures:
                raise ValueError(f"Unexpected, duplicate, or conflicting trace ID in response: {trace_id}")
            healthy[trace_id] = trace

        for trace_id in pending:
            errors.pop(trace_id, None)
        errors.update(failures)
        pending = [i for i in pending if failures.get(i) == "INVALID_STATE"]
        yield [healthy[i] for i in ids if i in healthy], {i: errors[i] for i in ids if i in errors}
