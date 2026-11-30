from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from mlflow_driver import MLFLOW_VERSION
from single_get import _SingleGetDownload, single_get
from test_driver_fixture import installed_mlflow


class SingleGetStreamTest(unittest.TestCase):
    def test_forwards_download_options_and_closes_body(self):
        body = BytesIO(b"archived payload")
        client = Mock()
        client.get_object.return_value = {"Body": body}
        opts = {"ExpectedBucketOwner": "123456789012", "RequestPayer": "requester"}
        with TemporaryDirectory() as tmp:
            dest = Path(tmp) / "traces.pb"
            _SingleGetDownload(client).download_file("bucket", "path/traces.pb", dest, ExtraArgs=opts)
            self.assertEqual(dest.read_bytes(), b"archived payload")
        self.assertTrue(body.closed)
        client.get_object.assert_called_once_with(Bucket="bucket", Key="path/traces.pb", **opts)

    def test_closes_interrupted_response_and_propagates_transfer_error(self):
        body = Mock()
        body.read.side_effect = OSError("interrupted response")
        client = Mock()
        client.get_object.return_value = {"Body": body}
        with TemporaryDirectory() as tmp, self.assertRaisesRegex(OSError, "interrupted"):
            _SingleGetDownload(client).download_file("bucket", "traces.pb", Path(tmp) / "payload")
        body.close.assert_called_once_with()


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("boto3"),
                     "requires the pinned S3 study dependencies")
class SingleGetArchiveTest(unittest.TestCase):
    def test_parse_failure_remains_visible_and_other_downloads_keep_the_managed_transfer(self):
        from mlflow.exceptions import MlflowTraceDataCorrupted
        from mlflow.store.artifact.s3_artifact_repo import S3ArtifactRepository

        repo = S3ArtifactRepository("s3://bucket/old-trace")
        client = Mock()
        body = BytesIO(b"\xff")
        client.get_object.return_value = {"Body": body}
        with patch.object(repo, "_get_s3_client", return_value=client), single_get():
            with self.assertRaises(MlflowTraceDataCorrupted):
                repo.download_archived_trace_data()
            self.assertTrue(body.closed)
            client.get_object.assert_called_once_with(Bucket="bucket", Key="old-trace/traces.pb")
            repo._download_file("traces.pb", "another-target")
            client.download_file.assert_called_once_with("bucket", "old-trace/traces.pb", "another-target")
