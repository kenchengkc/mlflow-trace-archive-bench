from importlib.util import find_spec
from shutil import which
import unittest

from bench.reads.archive_read_outcomes import run
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("boto3") and which("rclone"),
                     "requires the pinned S3 study dependencies and rclone")
class ArchiveReadOutcomesTest(unittest.TestCase):
    def test_pinned_mlflow_distinguishes_parse_failure_only_after_a_successful_download(self):
        report = run()
        cases = report["cases"]
        subject, sibling = report["subject_id"], report["sibling_id"]
        missing, mismatch, malformed = (cases[name] for name in ("missing", "checksum_mismatch", "invalid_protobuf"))
        self.assertEqual(missing["storage"]["http_status"], 404)
        self.assertEqual(mismatch["storage"]["sdk_error"], "FlexibleChecksumError")
        self.assertEqual(malformed["storage"]["protobuf_error"], "DecodeError")
        for access in ("python_sqlite", "python_http", "rest"):
            self.assertEqual(missing[access], mismatch[access])
            self.assertEqual(cases["clean"][access], cases["restored"][access])
        self.assertEqual(missing["rest"]["get"], {"status": 200, "records": {subject: []}})
        self.assertEqual(missing["rest"]["batch"]["records"], {subject: [], sibling: ["ingestion-root"]})
        self.assertEqual(malformed["rest"]["batch"], {"status": 500, "error_code": "INVALID_STATE"})
        self.assertEqual(malformed["python_http"]["get"]["error_code"], "INVALID_STATE")
        self.assertEqual(malformed["python_sqlite"]["get"]["error_code"], "BAD_REQUEST")
