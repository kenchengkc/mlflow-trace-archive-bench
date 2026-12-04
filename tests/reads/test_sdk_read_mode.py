from importlib.util import find_spec
import os
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
import unittest

from bench.reads.multipart_fault import download_proxy
from bench.reads.sdk_read_mode import sdk_read_modes
from bench.shared.local_s3 import local_s3
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("boto3") and which("rclone"),
                     "requires the pinned S3 study dependencies and rclone")
class SDKReadModeTest(unittest.TestCase):
    def test_policies_use_the_same_object_and_keep_separate_warm_clients(self):
        from boto3.s3.transfer import TransferConfig
        from mlflow.store.artifact.s3_artifact_repo import S3ArtifactRepository

        chunk = TransferConfig().multipart_chunksize
        data = b"archived trace bytes"
        with local_s3() as endpoint, download_proxy(endpoint.url) as proxy, TemporaryDirectory() as tmp:
            key = "trace/traces.pb"
            endpoint.client.put_object(Bucket=endpoint.bucket, Key=key, Body=data)
            repo = S3ArtifactRepository(f"s3://{endpoint.bucket}/trace")
            with sdk_read_modes(proxy.url) as readers:
                clients = {}
                for mode in ("when_supported", "when_required", "when_supported", "when_required"):
                    with readers[mode](), proxy.observe(f"/{endpoint.bucket}/{key}") as attempts:
                        client = repo._get_s3_client()
                        self.assertIs(client, clients.setdefault(mode, client))
                        self.assertEqual(client.meta.config.response_checksum_validation, mode)
                        self.assertEqual(client.meta.config.request_checksum_calculation,
                                         endpoint.client.meta.config.request_checksum_calculation)
                        target = Path(tmp, "traces.pb")
                        repo._download_file("traces.pb", target)
                        self.assertEqual(target.read_bytes(), data)
                    expected = ([("HEAD", None), ("GET", None)] if mode == "when_supported"
                                else [("GET", f"bytes=0-{chunk - 1}")])
                    self.assertEqual([(a["method"], a["range"]) for a in attempts], expected)
                    self.assertEqual(os.environ["MLFLOW_S3_ENDPOINT_URL"], proxy.url)
                    self.assertNotIn("AWS_RESPONSE_CHECKSUM_VALIDATION", os.environ)
                self.assertIsNot(clients["when_supported"], clients["when_required"])
