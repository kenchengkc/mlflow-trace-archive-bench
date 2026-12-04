from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from bench.reads.single_get import _SingleGetDownload, single_get
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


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


@unittest.skipUnless(find_spec("s3transfer"), "requires the pinned S3 study dependencies")
class ManagedFallbackTest(unittest.TestCase):
    def test_closes_interrupted_stream_before_restarting_a_complete_download(self):
        from botocore.exceptions import ResponseStreamingError

        body, client = Mock(), Mock()
        body.read.side_effect = [b"old prefix", ResponseStreamingError(error="socket closed")]
        client.get_object.return_value = {"Body": body}
        options = {"RequestPayer": "requester"}
        with TemporaryDirectory() as tmp:
            path = Path(tmp, "trace.pb")

            def restart(bucket, key, filename, ExtraArgs):
                body.close.assert_called_once_with()
                self.assertEqual((bucket, key, ExtraArgs), ("b", "k", options))
                Path(filename).write_bytes(b"complete replacement")

            client.download_file.side_effect = restart
            _SingleGetDownload(client, recover=True).download_file("b", "k", path, options)
            self.assertEqual(path.read_bytes(), b"complete replacement")
            client.download_file.assert_called_once()

    def test_checksum_and_local_write_errors_do_not_trigger_a_second_transfer(self):
        from botocore.exceptions import FlexibleChecksumError

        for disk_error in (False, True):
            with self.subTest(disk_error=disk_error), TemporaryDirectory() as tmp:
                body, client = Mock(), Mock()
                client.get_object.return_value = {"Body": body}
                body.read.side_effect = [b"payload", b""] if disk_error else FlexibleChecksumError(error_msg="checksum mismatch")
                with patch("builtins.open") as target:
                    target.return_value.__enter__.return_value.write.side_effect = OSError("disk full")
                    with self.assertRaises(OSError if disk_error else FlexibleChecksumError):
                        _SingleGetDownload(client, recover=True).download_file("b", "k", Path(tmp, "trace.pb"))
                client.download_file.assert_not_called()
                body.close.assert_called_once()
