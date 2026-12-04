"""Verify requests and caller-visible results on either side of MLflow's 10-ID boundary."""
from bench.reads.partial_batch_study import ROUTE


def verify_boundary(receipt, ids, bad, repair_after):
    stock = receipt["reader"] == "stock"
    partial = receipt["reader"] == "partial"
    metadata, *batches = receipt["wire"]
    waves = receipt["waves"]
    if (metadata["method"], metadata["path"], metadata["status"], metadata["error_code"],
            metadata["ids"], metadata["s3_get_ids"], metadata["opt_in"]) != (
            "POST", ROUTE + "search", 200, None, [], [], False):
        raise RuntimeError("Unexpected metadata search")
    if len(ids) != 11 or len(set(ids)) != 11 or (bad is not None and bad not in ids[-2:]):
        raise ValueError("Expected 11 distinct IDs and a fault at position 10 or 11")
    groups = [ids[:10], ids[10:]]
    requested = [row["ids"] for row in batches]
    if stock and any(group not in requested for group in groups):
        raise RuntimeError("The SDK omitted an initial batch")
    if not stock and (receipt["metadata_ids"] != ids or requested[:2] != groups):
        raise RuntimeError("Recovery changed the initial batch order or membership")
    if len(waves) != (0 if stock else len(batches)):
        raise RuntimeError("Unexpected number of caller-visible updates")

    successful = set()
    errors = {}
    bad_reads = 0
    for index, row in enumerate(batches):
        group = row["ids"]
        if (not group or group != [i for i in ids if i in group] or successful.intersection(group)
                or (stock and group not in groups) or (partial and index >= 2 and group != [bad])):
            raise RuntimeError(f"Unexpected batch membership: {group}")
        broken = bad in group and (not repair_after or bad_reads < repair_after)
        bad_reads += int(bad in group)
        failed = broken and not partial
        reads = group[:group.index(bad) + 1] if failed else group
        if (row["method"], row["path"], row["opt_in"], row["status"], row["error_code"],
                row["s3_get_ids"]) != (
                "GET", ROUTE + "batchGet", partial, 500 if failed else 200,
                "INVALID_STATE" if failed else None, reads):
            raise RuntimeError(f"Unexpected response or storage reads: {row}")
        if not failed:
            successful.update(i for i in group if not broken or i != bad)
        if not stock:
            if broken and (partial or len(group) == 1):
                errors[bad] = "INVALID_STATE"
            elif bad in successful:
                errors.pop(bad, None)
            wave = waves[index]
            if wave["ids"] != [i for i in ids if i in successful] or wave["errors"] != errors:
                raise RuntimeError(f"Invalid ordered results or unresolved errors at response {index + 1}")

    if bad and bad_reads != (repair_after or receipt["max_retries"]) + 1:
        raise RuntimeError("Unexpected number of attempts on the malformed archive")
    persistent = bad is not None and not repair_after
    failed_search = stock and persistent
    expected = [] if failed_search else [i for i in ids if not persistent or i != bad]
    error = {"type": "RestException", "code": "INVALID_STATE"} if failed_search else None
    trace_errors = {bad: "INVALID_STATE"} if persistent and not stock else {}
    if (receipt["returned_ids"], receipt["request_error"], receipt["trace_errors"]) != (expected, error, trace_errors):
        raise RuntimeError("Final trace order or error differs from the injected fault")
    if stock:
        first = None if failed_search else receipt["elapsed_ns"]
    else:
        if waves[-1]["ids"] != expected or waves[-1]["errors"] != trace_errors:
            raise RuntimeError("Last update omitted a trace or error")
        first = next(wave["received_ns"] for wave in waves if wave["ids"])
    times = [0, *(w["received_ns"] for w in waves), receipt["elapsed_ns"]]
    if receipt["first_healthy_ns"] != first or times != sorted(times):
        raise RuntimeError("Inconsistent time to first usable trace or completion")


def verify_timed_boundary(receipt, ids, bad, repair_seconds):
    """Infer the failed reads from responses, then check them against the repair window."""
    start, finish = receipt["repair_started_ns"], receipt["repair_finished_ns"]
    if not 0 < repair_seconds * 1_000_000_000 <= start <= finish:
        raise RuntimeError("Repair timing differs from the scheduled deadline")

    stock = receipt["reader"] == "stock"
    attempts = failed_reads = 0
    for index, row in enumerate(receipt["wire"]):
        begin, end = row["started_ns"], row["finished_ns"]
        if not 0 <= begin <= end <= receipt["elapsed_ns"]:
            raise RuntimeError("Tracking request outside the search window")
        if index == 0:
            continue
        if not stock and receipt["waves"][index - 1]["received_ns"] < end:
            raise RuntimeError("Caller received traces before the batch response")
        if bad not in row["ids"]:
            continue
        if receipt["reader"] == "partial":
            failed = bad in receipt["waves"][index - 1]["errors"]
        else:
            failed = row["status"] == 500
        # A batch that overlaps the PUT may have fetched either version.
        if (failed and begin >= finish) or (not failed and end <= start):
            raise RuntimeError("Archive read contradicts the repair timing")
        attempts += 1
        failed_reads += int(failed)

    if not failed_reads or attempts > receipt["max_retries"] + 1:
        raise RuntimeError("Expected a failed read and a bounded number of retries")
    missed = failed_reads == attempts
    verify_boundary(receipt, ids, bad, 0 if missed else failed_reads)
    full = None
    if not missed:
        full = receipt["elapsed_ns"] if stock else receipt["waves"][-1]["received_ns"]
    return {"missed_repair": missed, "full_recovery_ns": full, "failed_reads": failed_reads}
