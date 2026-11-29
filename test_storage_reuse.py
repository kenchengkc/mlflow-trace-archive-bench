import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from local_postgres import local_postgres
from storage_reuse_measure import control_autovacuum, snapshot, vacuum


class StorageAccountingTest(unittest.TestCase):
    def test_counts_out_of_line_payloads_once_and_tracks_live_bytes_separately(self):
        with local_postgres() as sql, TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql("""
                CREATE TABLE spans (id int PRIMARY KEY, content text);
                CREATE TABLE trace_info (id int PRIMARY KEY);
                ALTER TABLE spans ALTER COLUMN content SET STORAGE EXTERNAL;
                INSERT INTO spans VALUES (1, repeat('x', 65536));
                INSERT INTO trace_info VALUES (1);
            """)
            control_autovacuum(sql)
            before = snapshot(sql, root)
            heap, indexes, toast, other = json.loads(sql("""
                SELECT json_build_array(
                    pg_relation_size(oid) + pg_relation_size(oid, 'fsm') + pg_relation_size(oid, 'vm'),
                    pg_indexes_size(oid), pg_total_relation_size(reltoastrelid),
                    pg_total_relation_size('trace_info'))
                FROM pg_class WHERE oid = 'spans'::regclass
            """))
            self.assertGreater(toast, 65536)
            self.assertEqual(before["spans"], {"heap_bytes": heap, "index_bytes": indexes,
                             "toast_bytes": toast, "total_bytes": heap + indexes + toast})
            self.assertEqual(before["tracking_bytes"], before["spans"]["total_bytes"] + other)
            self.assertEqual(before["logical_span_bytes"], 65536)
            sql("UPDATE spans SET content = ''")
            (root / "sample").write_bytes(b"payload")
            vacuum(sql)
            after = snapshot(sql, root)
            self.assertEqual((after["logical_span_bytes"], after["nonempty_span_rows"], after["span_rows"]),
                             (0, 0, 1))
            self.assertEqual((after["artifact_files"], after["artifact_bytes"]), (1, 7))
