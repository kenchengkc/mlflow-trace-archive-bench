"""Pin the PostgreSQL failure boundary in the released driver."""

import unittest
from importlib.util import find_spec

from bench.ingestion.trace_creation_race import reproduce
from bench.shared.local_postgres import local_database
from bench.shared.mlflow_driver import MLFLOW_VERSION, open_store
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(
    installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
    "requires the driver study's MLflow and psycopg2 dependencies",
)
class TraceCreationRaceTest(unittest.TestCase):
    def test_only_the_tenth_conflict_loses_the_uncontested_span(self):
        for conflicts in (9, 10):
            with (
                self.subTest(conflicts=conflicts),
                local_database() as (_, uri),
                open_store(uri) as store,
            ):
                result = reproduce(store, conflicts)
                self.assertEqual(result["accepted"], conflicts + 1)
                self.assertEqual(result["stored"], 10)
                self.assertEqual(result["unexpected"], [])
                missing = [("tr-f00d0000000000010000000000000000", "0000000000000001")]
                self.assertEqual(result["missing"], missing if conflicts == 10 else [])
