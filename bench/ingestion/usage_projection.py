"""PostgreSQL prototype for MLflow 3.18.0's tree-aware usage and cost recompute."""
from contextlib import contextmanager, ExitStack
from pathlib import Path
from unittest.mock import patch

from bench.shared.local_postgres import db_sql
from bench.shared.mlflow_driver import open_store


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


@contextmanager
def replay_stores(sql, uri, compare_projection=True):
    """Keep the stock schema untouched while replaying identical traces against both readers."""
    with ExitStack() as stack:
        stores = {"stock": stack.enter_context(open_store(uri))}
        if compare_projection:
            from sqlalchemy.engine import make_url

            # Keep trigger overhead out of the stock measurement.
            sql("CREATE DATABASE projected")
            projected_uri = make_url(uri).set(database="projected").render_as_string(hide_password=False)
            stores["projected"] = stack.enter_context(open_store(projected_uri))
            install_projection(db_sql(sql, "projected"))
            stack.enter_context(projected_usage(stores["projected"]))
        yield stores
