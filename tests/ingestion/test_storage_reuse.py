import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from bench.ingestion.storage_reuse_measure import control_autovacuum, page_reuse, snapshot, toast_pages, vacuum
from bench.shared.local_postgres import local_postgres


class StorageAccountingTest(unittest.TestCase):
    def test_observes_reuse_of_vacated_toast_blocks_between_live_spans(self):
        with local_postgres() as sql:
            sql("CREATE TABLE spans (id int PRIMARY KEY, content text)")
            control_autovacuum(sql)
            sql("ALTER TABLE spans ALTER COLUMN content SET STORAGE EXTERNAL")
            sql("INSERT INTO spans VALUES (0, 'inline')")
            inline = toast_pages(sql)
            self.assertEqual((inline["heap_blocks"], inline["occupied_blocks"]), (0, []))
            sql("INSERT INTO spans SELECT i, repeat('a', 65536) FROM generate_series(1, 32) AS i")
            before = toast_pages(sql)
            sql("UPDATE spans SET content = '' WHERE id % 2 = 1")
            vacuum(sql)
            after_vacuum = toast_pages(sql)
            sql("INSERT INTO spans SELECT i, repeat('b', 65536) FROM generate_series(33, 48) AS i")
            reuse = page_reuse(before, after_vacuum, toast_pages(sql))
            self.assertGreater(reuse["reoccupied_blocks"], 0)
            self.assertLessEqual(reuse["reoccupied_blocks"], reuse["emptied_retained_blocks"])
            self.assertEqual(reuse["truncated_blocks"], 0)

    def test_excludes_vacuum_truncated_blocks_even_if_append_restores_their_numbers(self):
        common = {"database_oid": 1, "relfilenode": 100}
        before = {**common, "heap_blocks": 4, "occupied_blocks": [0, 1, 2, 3]}
        vacuumed = {**common, "heap_blocks": 2, "occupied_blocks": [1]}
        self.assertEqual(page_reuse(before, vacuumed, before), {
            "before_heap_blocks": 4, "vacuum_heap_blocks": 2, "final_heap_blocks": 4,
            "emptied_retained_blocks": 1, "reoccupied_blocks": 1, "reoccupied_sample": [0],
            "truncated_blocks": 2, "appended_heap_blocks": 2,
        })
        with self.assertRaisesRegex(ValueError, "different heap"):
            page_reuse(before, vacuumed, {**before, "relfilenode": 101})
        with self.assertRaisesRegex(ValueError, "shrank"):
            page_reuse(before, vacuumed, {**before, "heap_blocks": 1})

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
