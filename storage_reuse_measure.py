"""Measure allocated PostgreSQL relations and local archive contents at each study phase."""
import json
from pathlib import Path

from local_postgres import Sql


def control_autovacuum(sql: Sql) -> None:
    """Leave maintenance of the disposable database's public tables to the measured VACUUM."""
    sql(r"""
        SELECT format('ALTER TABLE %s SET (autovacuum_enabled = false%s)', oid::regclass,
                      CASE WHEN reltoastrelid <> 0 THEN ', toast.autovacuum_enabled = false'
                           ELSE '' END)
        FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'
        ORDER BY relname
        \gexec
    """)


def vacuum(sql: Sql) -> None:
    """Run standard VACUUM on each public table, including its TOAST relation by default."""
    sql(r"""
        SELECT format('VACUUM %s', oid::regclass)
        FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'
        ORDER BY relname
        \gexec
    """)


def snapshot(sql: Sql, artifact_root: Path) -> dict:
    """Count all ordinary public tables once, and split out the physical and logical span data."""
    result = json.loads(sql("""
        WITH sizes AS (
            SELECT pg_table_size(oid) AS table_bytes, pg_indexes_size(oid) AS index_bytes,
                   CASE WHEN reltoastrelid <> 0 THEN pg_total_relation_size(reltoastrelid)
                        ELSE 0 END AS toast_bytes,
                   pg_total_relation_size(oid) AS total_bytes
            FROM pg_class WHERE oid = 'public.spans'::regclass
        ), contents AS (
            SELECT count(*) AS span_rows,
                   count(*) FILTER (WHERE octet_length(content) > 0) AS nonempty_span_rows,
                   coalesce(sum(octet_length(content)), 0) AS logical_span_bytes
            FROM public.spans
        )
        SELECT json_build_object(
            'tracking_bytes', (SELECT sum(pg_total_relation_size(oid)) FROM pg_class
                               WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'),
            'spans', json_build_object(
                'heap_bytes', table_bytes - toast_bytes,
                'index_bytes', index_bytes,
                'toast_bytes', toast_bytes,
                'total_bytes', total_bytes),
            'logical_span_bytes', logical_span_bytes,
            'span_rows', span_rows,
            'nonempty_span_rows', nonempty_span_rows
        ) FROM sizes CROSS JOIN contents
    """))
    spans = result["spans"]
    if spans["heap_bytes"] + spans["index_bytes"] + spans["toast_bytes"] != spans["total_bytes"]:
        raise ValueError("Span relation sizes do not sum to the total")
    files = [path for path in artifact_root.rglob("*") if path.is_file()]
    result["artifact_files"] = len(files)
    result["artifact_bytes"] = sum(path.stat().st_size for path in files)
    return result
