"""Compare MLflow's public responses to a missing archive and two forms of corruption."""
import argparse
from collections import Counter
from contextlib import closing, contextmanager
from hashlib import sha256
from importlib.metadata import version
from inspect import getsource
import json
import logging
import os
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bench.reads.archive_read_api import observe_client, tracking_api
from bench.reads.archive_read_states import archive_states
from bench.reads.s3_read_fixture import archive_read_fixture, seed_read_fixture
from bench.shared.local_s3 import local_s3


@contextmanager
def archive_warnings():
    counts = Counter()

    class Capture(logging.Handler):
        def emit(self, record):
            counts[record.getMessage()] += 1

    logger = logging.getLogger("mlflow.store.artifact.artifact_repo")
    handler = Capture(logging.WARNING)
    logger.addHandler(handler)
    try:
        yield counts
    finally:
        logger.removeHandler(handler)


def check_controls(case, clients, rest, expected, subject, sibling):
    full = {i: [row["span"]["name"]] for i, row in expected.items()}
    for observations in clients.values():
        if observations["search_metadata"] != {"records": {i: [] for i in expected}}:
            raise RuntimeError(f"Metadata search lost a trace in {case}")
        if case in ("clean", "restored"):
            if (observations["get"] != {"records": {subject: full[subject]}}
                    or observations["search_full"] != {"records": full}):
                raise RuntimeError(f"Clean span control failed in {case}")
    if rest["info"] != {"status": 200, "records": {subject: None}}:
        raise RuntimeError(f"REST metadata unavailable in {case}")
    if rest["sibling_get"] != {"status": 200, "records": {sibling: full[sibling]}}:
        raise RuntimeError(f"Healthy sibling unreadable in isolation in {case}")
    if case in ("clean", "restored"):
        if (rest["get"] != {"status": 200, "records": {subject: full[subject]}}
                or rest["batch"] != {"status": 200, "records": full}):
            raise RuntimeError(f"REST clean span control failed in {case}")


def run():
    import mlflow
    from mlflow import MlflowClient
    from mlflow.store.artifact.artifact_repo import ArtifactRepository
    from mlflow.store.tracking.sqlalchemy_store import SqlAlchemyStore

    report = {
        "mlflow": mlflow.__version__, "boto3": version("boto3"), "botocore": version("botocore"),
        "archive_reader_sha256": sha256(getsource(ArtifactRepository.download_archived_trace_data).encode()).hexdigest(),
        "tracking_store": "SQLite", "sqlite": sqlite3.sqlite_version, "http_retries": 0, "cases": {},
    }
    with TemporaryDirectory() as tmp, local_s3() as endpoint:
        report["s3_server"] = endpoint.version
        db_uri = f"sqlite:///{tmp}/tracking.db"
        artifacts = Path(tmp, "artifacts").as_uri()
        archive_uri = f"s3://{endpoint.bucket}/read-outcomes"
        store = SqlAlchemyStore(db_uri=db_uri, default_artifact_root=artifacts)
        try:
            experiment, expected = seed_read_fixture(store, 2, 0)
            archive_read_fixture(store, archive_uri, 2)
        finally:
            store.engine.dispose()
        subject, sibling = expected
        report.update(subject_id=subject, sibling_id=sibling)
        # Observe the first server response on each request, including HTTP 500.
        with tracking_api(db_uri, artifacts) as api, patch.dict(os.environ, MLFLOW_HTTP_REQUEST_MAX_RETRIES="0"):
            clients = {"python_sqlite": MlflowClient(tracking_uri=db_uri),
                       "python_http": MlflowClient(tracking_uri=api.url)}
            with closing(archive_states(endpoint, archive_uri, experiment, subject)) as states:
                for case, storage in states:
                    with archive_warnings() as messages:
                        responses = {k: observe_client(client, experiment, subject, expected, archive_uri)
                                     for k, client in clients.items()}
                        rest = {"get": api.read(subject), "batch": api.batch([subject, sibling]),
                                "info": api.info(subject), "sibling_get": api.read(sibling)}
                    check_controls(case, responses, rest, expected, subject, sibling)
                    report["cases"][case] = {"storage": storage, **responses, "rest": rest, "warnings": dict(messages)}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="save the HTTP statuses, SDK outcomes and warning messages as JSON")
    args = parser.parse_args()
    report = run()
    output = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
