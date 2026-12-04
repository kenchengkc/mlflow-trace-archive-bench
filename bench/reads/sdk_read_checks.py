"""Verify complete and interrupted S3 transfers from the proxy's HTTP observations."""
from collections import Counter


def verify_sdk_transfer(attempts, mode, size, config, cut):
    """Check request ranges and actual byte coverage, returning reader-initiated recovery attempts."""
    if mode == "managed_fallback" and cut is not None:
        verify_sdk_transfer(attempts[:1], "single_get", size, config, cut)
        verify_sdk_transfer(attempts[1:], "when_supported", size, config, None)
        return 1

    head_first = mode in ("when_supported", "stock")
    get_first = mode == "when_required"
    if not (head_first or get_first or mode in ("single_get", "managed_fallback")):
        raise ValueError(f"Unknown S3 reader: {mode}")

    ranges = {None: (0, size)}
    if get_first or (head_first and size >= config.multipart_threshold):
        chunk = config.multipart_chunksize
        ranges = {}
        for start in range(0, size, chunk):
            bounded = (get_first and start == 0) or start + chunk < size
            end = str(start + chunk - 1) if bounded else ""
            ranges[f"bytes={start}-{end}"] = (start, min(chunk, size - start))
    first_range = next(iter(ranges))
    expected = Counter(("GET", r) for r in ranges)
    if head_first:
        expected["HEAD", None] += 1
    retry = cut is not None and (head_first or get_first)
    if retry:
        expected["GET", first_range] += 1
    if Counter((a["method"], a["range"]) for a in attempts) != expected:
        raise RuntimeError(f"Unexpected {mode} transfer attempts: {attempts}")
    if head_first and attempts[0]["method"] != "HEAD":
        raise RuntimeError("Expected HEAD before downloading any ranges")
    if get_first and any(a["range"] != first_range for a in attempts[:1 + int(retry)]):
        raise RuntimeError("Expected the first range to finish before requesting later ranges")

    first_get = next(a for a in attempts if a["method"] == "GET" and a["range"] == first_range)
    for a in attempts:
        head = a["method"] == "HEAD"
        start, length = (0, size) if head else ranges[a["range"]]
        response_range = f"bytes {start}-{start + length - 1}/{size}" if a["range"] else None
        interrupted = cut is not None and a is first_get
        sent = cut if interrupted else (0 if head else length)
        if (a["status"] not in (200, 206) or a["content_length"] != length or a["body_bytes"] != sent
                or a["content_range"] != response_range or a["interrupted"] != interrupted
                or (interrupted and not 0 < cut < length)):
            raise RuntimeError(f"Unexpected {mode} response: {a}")
    return sum(a["method"] == "GET" for a in attempts) - len(ranges)
