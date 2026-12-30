"""Export only the retrieval evidence for a settled MLflow run to Revision Index."""

import argparse
import json
import os
import re
import sqlite3
from base64 import b64decode, b64encode
from contextlib import closing, redirect_stderr
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from bench.reads.retrieval_roundtrip import _cutoff, _id, _rows, _unique


class ExportError(ValueError):
    """Safe to display without including the server response or raw trace content."""


def _client():
    uri = os.environ.get("MLFLOW_TRACKING_URI", "")
    try:
        url = urlsplit(uri)
        valid = (
            uri.startswith(("http://", "https://"))
            and url.hostname
            and url.username is None
            and not url.query
            and not url.fragment
        )
    except ValueError:
        valid = False
    if not valid:
        raise ExportError("set MLFLOW_TRACKING_URI to an HTTP(S) server without credentials")
    try:
        from mlflow import MlflowClient

        return MlflowClient(tracking_uri=uri)
    except ImportError:
        raise ExportError("install requirements-driver.txt to use the MLflow client") from None
    except Exception:
        raise ExportError("cannot initialize MLflow client, check MLFLOW_TRACKING_URI") from None


def _roster(db, queries):
    db.execute("CREATE TABLE expected (id TEXT PRIMARY KEY, cutoff INTEGER) WITHOUT ROWID")
    count = 0
    for number, key, cutoff in _rows(queries, _cutoff):
        try:
            db.execute("INSERT INTO expected VALUES (?, ?)", (key, cutoff))
        except sqlite3.IntegrityError:
            raise ValueError(f"{queries}:{number}: duplicate query id") from None
        count += 1
    if not count:
        raise ValueError("empty query roster")
    return count


def _check_info(info, experiment_id, run_id):
    # MLflow's run filter also matches traces merely linked to another run.
    if info.experiment_id != experiment_id or info.trace_metadata.get("mlflow.sourceRun") != run_id:
        raise ExportError("wrong experiment or source run")
    if info.state != "OK":
        raise ExportError("expected a successful trace")
    if not re.fullmatch(r"tr-[0-9a-f]{32}", info.trace_id) or not int(info.trace_id[3:], 16):
        raise ExportError("invalid MLflow experiment trace ID")
    return info.trace_id


def _finished_at(client, experiment_id, run_id):
    try:
        info = client.get_run(run_id).info
        if (
            info.experiment_id == experiment_id
            and info.run_id == run_id
            and info.status == "FINISHED"
            and info.end_time is not None
        ):
            return info.end_time
    except Exception:
        raise ExportError("MLflow run lookup failed") from None
    raise ExportError("expected a FINISHED run in the specified experiment")


def _project_span(span, trace_id):
    data = span.to_dict()
    attrs = data["attributes"]

    def read(name):
        try:
            return json.loads(attrs["mlflow." + name], object_pairs_hook=_unique)
        except (KeyError, TypeError, ValueError):
            raise ExportError(f"missing or invalid JSON in mlflow.{name}") from None

    if data["status"]["code"] != "STATUS_CODE_OK" or read("spanType") != "RETRIEVER":
        raise ExportError("expected a successful RETRIEVER span")
    raw_id = b64encode(bytes.fromhex(trace_id[3:])).decode()
    if data["trace_id"] != raw_id or read("traceRequestId") != trace_id:
        raise ExportError("trace and span IDs disagree")
    span_id = b64decode(data["span_id"], validate=True)
    if len(span_id) != 8 or not any(span_id):
        raise ExportError("invalid span ID")
    start = data["start_time_unix_nano"]
    end = data["end_time_unix_nano"]
    if type(start) is not int or type(end) is not int or not 0 <= start <= end < 2**63:
        raise ExportError("invalid span timestamps")

    inputs = read("spanInputs")
    try:
        key = inputs["query_id"]
        cutoff = _cutoff(inputs)
    except (KeyError, TypeError, ValueError):
        raise ExportError("expected query_id and a signed 64-bit cutoff") from None
    if not isinstance(key, str) or not key:
        raise ExportError("expected a nonempty query_id")
    outputs = read("spanOutputs")
    if not isinstance(outputs, list):
        raise ExportError("expected a document list, including [] for empty results")
    docs = []
    hits = set()
    for doc in outputs:
        try:
            doc_id = _id(doc)
            revision = doc["metadata"]["revision"]
        except (KeyError, TypeError, ValueError):
            raise ExportError("expected a document id and metadata.revision") from None
        if type(revision) is not int or not 0 <= revision < 2**64:
            raise ExportError("expected an unsigned 64-bit revision")
        if (doc_id, revision) in hits:
            raise ExportError("duplicate document revision")
        hits.add((doc_id, revision))
        docs.append({"id": doc_id, "metadata": {"revision": revision}})

    # Build a fresh allowlist. The original may contain prompts in previews,
    # events, status messages, tags and even arbitrary document metadata.
    clean = {
        "trace_id": raw_id,
        "span_id": b64encode(span_id).decode(),
        "parent_span_id": None,
        "name": span.name,
        "start_time_unix_nano": start,
        "end_time_unix_nano": end,
        "status": {"code": "STATUS_CODE_OK"},
        "attributes": {
            "mlflow.traceRequestId": json.dumps(trace_id),
            "mlflow.spanType": '"RETRIEVER"',
            "mlflow.spanInputs": json.dumps({"query_id": key, "cutoff": cutoff}),
            "mlflow.spanOutputs": json.dumps(docs),
        },
    }
    return clean, key, cutoff, hits


def _project(db, trace, retriever, candidate_span, report):
    calls = {retriever: {}}
    if candidate_span is not None:
        calls[candidate_span] = {}
    spans = []
    seen = set()
    for span in trace.data.spans:
        if span.name not in calls:
            continue
        clean, key, cutoff, hits = _project_span(span, trace.info.trace_id)
        if clean["span_id"] in seen or key in calls[span.name]:
            raise ExportError("duplicate span or query")
        seen.add(clean["span_id"])
        calls[span.name][key] = (cutoff, hits)
        spans.append(clean)

    returned = calls[retriever]
    if not returned:
        raise ExportError("missing retriever span")
    candidates = calls.get(candidate_span)
    if candidates is not None and candidates.keys() != returned.keys():
        raise ExportError("candidate and retrieved query IDs differ")
    for key, (cutoff, hits) in returned.items():
        if candidates is not None:
            tick, pool = candidates[key]
            if tick != cutoff or not hits <= pool:
                raise ExportError("candidate cutoff differs or result outside candidate pool")
            report["candidate_hits"] += len(pool)
        removed = db.execute("DELETE FROM expected WHERE id=? AND cutoff=?", (key, cutoff))
        if not removed.rowcount:
            raise ExportError("duplicate or unexpected query ID or mismatched cutoff")
        report["hits"] += len(hits)
        report["empty_results"] += not hits

    instant = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
        milliseconds=trace.info.request_time
    )
    info = {
        "trace_id": trace.info.trace_id,
        "state": "OK",
        "trace_location": {
            "type": "MLFLOW_EXPERIMENT",
            "mlflow_experiment": {"experiment_id": trace.info.experiment_id},
        },
        "request_time": instant.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    return {"info": info, "data": {"spans": spans}}


def _batch(client, search, ids, token, page_number):
    # A full search can omit a failed download, fill the gap with another trace
    # and reorder mixed storage locations. The metadata page is authoritative.
    try:
        full = client.search_traces(**search, include_spans=True)
        traces = {t.info.trace_id: t for t in full}
        if (
            len(traces) == len(full) == len(ids)
            and traces.keys() == set(ids)
            and bool(full.token) == bool(token)
        ):
            return traces
    except Exception:
        raise ExportError(f"MLflow batch read failed on page {page_number}") from None
    raise ExportError(f"batch disagrees with metadata on page {page_number}")


def _export(
    db,
    client,
    stream,
    report,
    *,
    experiment_id,
    run_id,
    page_size,
    retriever,
    candidate_span,
    batch,
):
    finished_at = _finished_at(client, experiment_id, run_id)
    db.execute("CREATE TABLE traces (id TEXT PRIMARY KEY) WITHOUT ROWID")
    db.execute("CREATE TABLE pages (token BLOB PRIMARY KEY) WITHOUT ROWID")
    token = None
    while True:
        report["pages"] += 1
        search = dict(
            locations=[experiment_id], run_id=run_id, max_results=page_size, page_token=token
        )
        try:
            page = client.search_traces(**search, include_spans=False)
            token = page.token
        except Exception:
            raise ExportError(f"MLflow metadata read failed on page {report['pages']}") from None
        if token is not None and not isinstance(token, (str, bytes)):
            raise ExportError("invalid MLflow pagination token")
        if token:
            if not page:
                raise ExportError("empty intermediate MLflow page")
            try:
                db.execute("INSERT INTO pages VALUES (?)", (token,))
            except sqlite3.IntegrityError:
                raise ExportError("repeated MLflow pagination token") from None

        # Reject linked or duplicate trace IDs before requesting any payloads for the page.
        ids = []
        for number, header in enumerate(page, start=report["traces"] + 1):
            prefix = f"trace {number} on page {report['pages']}"
            try:
                trace_id = _check_info(header.info, experiment_id, run_id)
                db.execute("INSERT INTO traces VALUES (?)", (trace_id,))
                ids.append(trace_id)
            except sqlite3.IntegrityError:
                raise ExportError(f"{prefix}: duplicate trace ID") from None
            except ExportError as exc:
                raise ExportError(f"{prefix}: {exc}") from None
            except Exception:
                raise ExportError(f"{prefix}: invalid metadata") from None

        traces = _batch(client, search, ids, token, report["pages"]) if batch and ids else None
        for trace_id in ids:
            report["traces"] += 1
            prefix = f"trace {report['traces']} on page {report['pages']}"
            try:
                trace = (
                    traces.pop(trace_id)
                    if traces is not None
                    else client.get_trace(trace_id, display=False)
                )
                if _check_info(trace.info, experiment_id, run_id) != trace_id:
                    raise ExportError("wrong trace returned")
                result = _project(db, trace, retriever, candidate_span, report)
            except ExportError as exc:
                raise ExportError(f"{prefix}: {exc}") from None
            except Exception as exc:
                # SDK failures can embed credentials, server payloads or logged inputs.
                raise ExportError(
                    f"{prefix}: MLflow read or invalid span ({type(exc).__name__})"
                ) from None
            print(json.dumps(result, separators=(",", ":")), file=stream)
        if not token:
            break
    missing = db.execute("SELECT count(*) FROM expected").fetchone()[0]
    if missing:
        raise ExportError(f"missing results for {missing} queries")
    if _finished_at(client, experiment_id, run_id) != finished_at:
        raise ExportError("run end time changed during export")


def run(
    queries: Path,
    out: Path,
    *,
    experiment_id: str,
    run_id: str,
    retriever: str,
    candidate_span: str | None = None,
    page_size: int = 100,
    batch: bool = False,
    client=None,
) -> dict:
    """Read a closed cohort. Publish a new owner-only file after all checks pass."""
    if os.path.lexists(out):
        raise FileExistsError(f"Output already exists: {out}")
    if not re.fullmatch(r"[0-9]+", experiment_id) or not re.fullmatch(
        r"[a-zA-Z0-9][\w-]{0,255}", run_id
    ):
        raise ValueError("invalid experiment or run ID")
    if type(page_size) is not int or not 1 <= page_size <= 50000:
        raise ValueError("page size must be between 1 and 50000")
    if not retriever or candidate_span == "":
        raise ValueError("supply nonempty span names")
    if retriever == candidate_span:
        raise ValueError("candidate and retriever names must differ")

    with TemporaryDirectory(dir=out.parent) as staging:
        path = Path(staging) / "traces.jsonl"
        with closing(sqlite3.connect("")) as db, path.open("x", encoding="utf-8") as stream:
            path.chmod(0o600)
            count = _roster(db, queries)
            report = dict(traces=0, queries=count, hits=0, empty_results=0, pages=0)
            if candidate_span is not None:
                report["candidate_hits"] = 0
            if client is None:
                client = _client()
            _export(
                db,
                client,
                stream,
                report,
                experiment_id=experiment_id,
                run_id=run_id,
                page_size=page_size,
                retriever=retriever,
                candidate_span=candidate_span,
                batch=batch,
            )
        report["jsonl_bytes"] = path.stat().st_size
        os.link(path, out)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("queries", type=Path, help="expected query IDs and cutoffs in JSONL")
    parser.add_argument("--experiment-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--retriever", required=True, help="exact name of the final RETRIEVER span")
    parser.add_argument("--candidate-span", help="exact name of the candidate RETRIEVER span")
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument(
        "--batch", action="store_true", help="fetch one full page at once and verify its trace IDs"
    )
    parser.add_argument("--out", required=True, type=Path, help="new trace JSONL path")
    args = parser.parse_args()
    os.environ["MLFLOW_ENABLE_TELEMETRY"] = "false"
    try:
        # Keep SDK request logs, including retry URLs, off the CLI's error stream.
        with open(os.devnull, "w") as silent, redirect_stderr(silent):
            report = run(**vars(args))
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
