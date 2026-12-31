"""Let start_trace win ten inserts in a batch of eleven on a disposable PostgreSQL store."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bench.ingestion.chunk_ingest import build_span
from bench.ingestion.otlp_transport import encode_batch, otlp_client, otlp_server
from bench.shared.local_postgres import local_database


# With rollups enabled the outer writer could hold the queue lock needed by start_trace.
@patch.dict(os.environ, MLFLOW_SQL_TRACE_ROLLUPS_ENABLED="false")
def reproduce(store, conflicts=10):
    from mlflow.entities import TraceInfo, TraceState
    from mlflow.entities.trace_location import TraceLocation
    from mlflow.store.tracking.dbmodels.models import SqlSpan, SqlTraceInfo
    from sqlalchemy import event

    experiment = store.create_experiment("trace-creation-race")
    spans = [build_span(1, i, None) for i in range(conflicts + 1)]
    # Leave the first ID uncontested. Its insert succeeds, then rolls back on each conflict.
    competing = {s.trace_id for s in spans[1:]}

    def start_first(mapper, connection, target):
        if target.request_id in competing:
            competing.remove(target.request_id)
            # A separate transaction commits between log_spans' lookup and its INSERT.
            store.start_trace(
                TraceInfo(
                    trace_id=target.request_id,
                    trace_location=TraceLocation.from_experiment_id(experiment),
                    request_time=target.timestamp_ms,
                    execution_duration=1,
                    state=TraceState.OK,
                    trace_metadata={},
                    tags={},
                )
            )

    with otlp_server(store) as endpoint, otlp_client(endpoint, experiment) as send:
        event.listen(SqlTraceInfo, "before_insert", start_first)
        try:
            send(encode_batch(spans))  # Requires HTTP 200 without OTLP partial success.
        finally:
            event.remove(SqlTraceInfo, "before_insert", start_first)
    if competing:
        raise RuntimeError("The competing inserts did not run")

    expected = {(s.trace_id, s.span_id) for s in spans}
    with store.ManagedSessionMaker() as session:
        saved = set(
            session.query(SqlSpan.trace_id, SqlSpan.span_id).filter_by(experiment_id=experiment)
        )
    return {
        "conflicts": conflicts,
        "accepted": len(spans),
        "stored": len(saved),
        "missing": sorted(expected - saved),
        "unexpected": sorted(saved - expected),
    }


def main():
    import mlflow
    from mlflow.store.tracking.sqlalchemy_store import SqlAlchemyStore

    with local_database() as (_, uri), TemporaryDirectory() as artifacts:
        store = SqlAlchemyStore(uri, Path(artifacts).as_uri())
        try:
            result = reproduce(store)
        finally:
            store.engine.dispose()
    print(json.dumps({"mlflow": mlflow.__version__, **result}, sort_keys=True))
    return int(bool(result["missing"] or result["unexpected"]))


if __name__ == "__main__":
    raise SystemExit(main())
