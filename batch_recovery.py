"""Recover readable MLflow traces after a batch returns HTTP 500 INVALID_STATE."""


def recover(ids, strategy, fetch):
    """Return successful records and isolated failing IDs in the original request order.

    fetch(kind, ids) performs a batch or singleton get and returns (HTTP status,
    MLflow error code, records keyed by ID). Successful empty-span records are kept.
    """
    if strategy not in ("individual", "bisect"):
        raise ValueError(f"Unknown recovery strategy: {strategy}")
    ids = tuple(ids)
    if len(set(ids)) != len(ids):
        raise ValueError("Trace IDs must not contain duplicates")

    healthy = {}
    failed = []

    def read(kind, group):
        status, code, records = fetch(kind, group)
        if status == 200 and code is None:
            if not isinstance(records, dict) or records.keys() != set(group):
                raise ValueError(f"{kind} returned unexpected trace IDs for {group!r}")
            for trace_id in group:
                healthy[trace_id] = records[trace_id]
            return
        if (status, code) != (500, "INVALID_STATE"):
            raise RuntimeError(f"{kind} returned HTTP {status} ({code}) for {group!r}")
        if len(group) == 1:
            failed.append(group[0])
        elif strategy == "individual":
            for trace_id in group:
                read("get", (trace_id,))
        else:
            middle = len(group) // 2
            read("batch", group[:middle])
            read("batch", group[middle:])

    if ids:
        read("batch", ids)
    return healthy, failed
