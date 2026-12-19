"""Count stored span reads during an untimed, single-client OTLP replay."""
from collections import Counter, defaultdict
from types import SimpleNamespace
from unittest.mock import patch

from bench.ingestion.agent_reads_study import summarize_reads


def observe_reads(store, batches, send):
    """Reconcile each trace separately, but count a shared query only once."""
    from mlflow.store.tracking.dbmodels.models import SqlSpan
    from sqlalchemy import func

    original = store._stored_span_rows_query
    field = SqlSpan.content
    submitted = defaultdict(list)
    observed = defaultdict(list)
    queries = 0

    def observe(session, trace_ids):
        nonlocal field
        query = original(session, trace_ids)
        field = query.column_descriptions[-1]["expr"]

        def stream(size):
            nonlocal queries
            queries += 1
            for row in query.yield_per(size):
                tid, sid, _, content = row
                if tid not in expected or sid in observed[tid][-1]:
                    raise RuntimeError("Unexpected trace or duplicate span in recompute query")
                observed[tid][-1][sid] = len(content.encode("utf-8"))
                yield row

        return SimpleNamespace(yield_per=stream)

    with patch.object(store, "_stored_span_rows_query", new=observe):
        for batch in batches:
            expected = {s.trace_id for s in batch if s.span_type == "LLM" and s.trace_id in submitted}
            grouped = defaultdict(list)
            for span in batch:
                grouped[span.trace_id].append(span.span_id)
            for tid, ids in grouped.items():
                submitted[tid].append(ids)
                observed[tid].append({})
            before = queries
            send(batch)
            if queries - before != bool(expected) or any(not observed[tid][-1] for tid in expected):
                raise RuntimeError("Unexpected recompute schedule for OTLP request")

    lengths = defaultdict(dict)
    with store.ManagedSessionMaker() as session:
        rows = session.query(SqlSpan.trace_id, SqlSpan.span_id, func.octet_length(field))
        for tid, sid, size in rows.filter(SqlSpan.trace_id.in_(submitted)):
            lengths[tid][sid] = size

    totals = Counter()
    for tid, ids in submitted.items():
        audit = summarize_reads(lengths[tid], ids, observed[tid])
        for key in ("historical_rows", "historical_bytes", "current_rows", "current_bytes"):
            totals[key] += audit[key]
    return {"queries": queries, **totals}
