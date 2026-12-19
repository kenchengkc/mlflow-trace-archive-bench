"""PostgreSQL prototype for MLflow 3.18.0's tree-aware usage and cost recompute."""
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch


def install_projection(sql):
    sql((Path(__file__).resolve().parents[2] / "sql" / "usage_projection.sql").read_text())


@contextmanager
def projected_usage(store):
    """Change only the stored rows fed to MLflow's existing aggregate functions."""
    from mlflow.store.tracking.dbmodels.models import SqlSpan
    from sqlalchemy import Text, bindparam, column, text

    # The store already holds each trace lock. Only rows predating the trigger
    # need this one-time fill, in the same transaction as the incoming upsert.
    fill = text("""
        UPDATE spans SET usage_summary = span_usage_summary(content)
        WHERE trace_id IN :ids AND usage_summary IS NULL
    """).bindparams(bindparam("ids", expanding=True))
    summary = column("usage_summary", Text)

    def stored_rows(session, trace_ids):
        session.execute(fill, {"ids": trace_ids})
        return session.query(SqlSpan.trace_id, SqlSpan.span_id, SqlSpan.parent_span_id, summary).filter(
            SqlSpan.trace_id.in_(trace_ids), summary != "",
        )

    with patch.object(store, "_stored_span_rows_query", new=stored_rows):
        yield
