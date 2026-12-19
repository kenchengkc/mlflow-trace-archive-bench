from importlib.util import find_spec
import unittest

from bench.ingestion.usage_upgrade import run
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("psycopg2"),
                     "requires the driver study's MLflow and psycopg2 dependencies")
class UsageUpgradeTest(unittest.TestCase):
    def test_resend_leaves_an_existing_token_column_stale_but_null_rows_fall_back(self):
        report = run()
        self.assertEqual(report["legacy"]["fallback_tokens"], 10)
        self.assertEqual(report["seeded"]["fallback_tokens"], 10)
        self.assertEqual(report["resent"]["trace_tokens"], 25)
        self.assertEqual(report["resent"]["fallback_tokens"], 10)
        final = report["with_sibling"]
        self.assertEqual(final["trace_tokens"], 30)
        self.assertEqual(final["content_tokens"], [25, 5])
        self.assertEqual(final["column_tokens"], [10, None])
        self.assertEqual(final["usage_recorded"], [True, None])
        self.assertEqual(final["fallback_tokens"], 15)
        invalidated = report["invalidated"]
        self.assertEqual(invalidated["column_tokens"], final["column_tokens"])
        self.assertEqual(invalidated["fallback_tokens"], 30)
