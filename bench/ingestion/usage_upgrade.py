"""Exercise a legacy MLflow writer against simulated per-span token columns."""
import argparse
from base64 import b64encode
import json

from bench.ingestion.chunk_ingest import build_span
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store


def _child(root, number, tokens):
    from mlflow.entities import Span
    from mlflow.tracing.constant import SpanAttributeKey

    data = root.to_dict()
    data["name"] = f"model-{number}"
    data["parent_span_id"] = data["span_id"]
    data["span_id"] = b64encode(number.to_bytes(8, "big")).decode("ascii")
    data["attributes"][SpanAttributeKey.CHAT_USAGE] = json.dumps({
        "input_tokens": tokens - 2, "output_tokens": 2, "total_tokens": tokens,
    })
    return Span.from_dict(data)


def _snapshot(sql, store, root, children, expected):
    # The two leaves have no rollup parent with usage, so their token counts are additive.
    rows = json.loads(sql("""
        SELECT json_agg(json_build_array(
            (content::jsonb->'attributes'->>'mlflow.chat.tokenUsage')::jsonb->'total_tokens',
            total_tokens, usage_recorded
        ) ORDER BY span_id)
        FROM spans WHERE parent_span_id IS NOT NULL
    """))
    trace = store.get_trace(root.trace_id)
    stored = {span.span_id: span.to_dict() for span in trace.data.spans}
    if len(trace.data.spans) != 1 + len(children) or stored != {
        span.span_id: span.to_dict() for span in [root, *children]
    }:
        raise RuntimeError("MLflow span readback differs from the latest writes")
    total = trace.info.token_usage["total_tokens"]
    if rows != expected or sum(row[0] for row in rows) != total:
        raise RuntimeError(f"Unexpected token counts: {rows}, MLflow total {total}")
    payloads, columns, flags = map(list, zip(*rows))
    return {
        "content_tokens": payloads,
        "column_tokens": columns,
        "usage_recorded": flags,
        "trace_tokens": total,
        "fallback_tokens": sum(content if flag is None else column for content, column, flag in rows),
    }


def run():
    """Seed the proposed fields on one row, then let the unmodified store resend it."""
    with local_database() as (sql, uri), open_store(uri) as store:
        report = {"legacy_writer": MLFLOW_VERSION, "postgres": sql("SHOW server_version")}
        experiment = store.create_experiment("mixed-version")
        root = build_span(1, 1, None)
        first = _child(root, 2, 10)
        store.log_spans(experiment, [root, first])
        sql("ALTER TABLE spans ADD COLUMN total_tokens bigint, ADD COLUMN usage_recorded boolean")
        report["legacy"] = _snapshot(sql, store, root, [first], [[10, None, None]])

        # Simulate the state left by an upgraded writer. This is the only populated cache row.
        sql("UPDATE spans SET total_tokens = 10, usage_recorded = true WHERE parent_span_id IS NOT NULL")
        report["seeded"] = _snapshot(sql, store, root, [first], [[10, 10, True]])

        resent = _child(root, 2, 25)
        store.log_spans(experiment, [resent])
        report["resent"] = _snapshot(sql, store, root, [resent], [[25, 10, True]])

        sibling = _child(root, 3, 5)
        store.log_spans(experiment, [sibling])
        leaves = [resent, sibling]
        report["with_sibling"] = _snapshot(sql, store, root, leaves, [[25, 10, True], [5, None, None]])

        # Control: invalidate only the flag so the same reader uses the current payload.
        sql("UPDATE spans SET usage_recorded = NULL WHERE usage_recorded IS TRUE")
        report["invalidated"] = _snapshot(sql, store, root, leaves, [[25, 10, None], [5, None, None]])
        return report


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    print(json.dumps(run(), indent=2))
