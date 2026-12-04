from importlib.util import find_spec
from shutil import which
import unittest

from bench.reads.sdk_integrity import check_integrity
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("boto3") and which("rclone"),
                     "requires the pinned MLflow/S3 dependencies and rclone")
class ArchiveChecksumTest(unittest.TestCase):
    def test_changed_but_parseable_span_and_restored_control(self):
        with local_s3() as endpoint:
            result = check_integrity(endpoint)
        self.assertNotEqual(result["stored_crc32"], result["changed_crc32"])
        for mode in ("when_supported", "when_required", "managed_fallback"):
            for state in ("clean", "restored"):
                self.assertEqual(result[state][mode]["span_name"], "ingestion-root")
            altered = result["changed"][mode]
            self.assertEqual(altered["span_name"], "Ingestion-root" if mode == "when_required" else None)
            self.assertEqual([r["method"] for r in altered["requests"]],
                             ["HEAD", "GET"] if mode == "when_supported" else ["GET"])
            absent = result["missing"][mode]
            self.assertEqual(absent["span_count"], 0)
            self.assertEqual([(r["method"], r["status"]) for r in absent["requests"]],
                             [("HEAD" if mode == "when_supported" else "GET", 404)])
