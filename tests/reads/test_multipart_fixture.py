from importlib.util import find_spec
import unittest
from unittest.mock import Mock

from bench.ingestion.storage_reuse_fixture import batch_spans
from bench.reads.s3_read_fixture import archive_object_key, boundary_padding_bytes, verify_s3_objects
from bench.shared.mlflow_driver import MLFLOW_VERSION
from tests.selection.test_driver_fixture import installed_mlflow


@unittest.skipUnless(installed_mlflow == MLFLOW_VERSION and find_spec("boto3"),
                     "requires the S3 study dependencies")
class MultipartFixtureTest(unittest.TestCase):
    def test_serialized_span_hits_both_sides_of_threshold_exactly(self):
        from boto3.s3.transfer import TransferConfig
        from mlflow.tracing.otel.otel_archival import spans_to_traces_data_pb, traces_data_pb_to_spans

        threshold = TransferConfig().multipart_threshold
        for target in (threshold - 1, threshold + 1):
            with self.subTest(target=target):
                padding = boundary_padding_bytes(target)
                span = next(batch_spans(1, 1, padding))
                protobuf = spans_to_traces_data_pb([span])
                self.assertEqual(len(protobuf), target)
                restored, = traces_data_pb_to_spans(protobuf)
                self.assertEqual(len(restored.get_attribute("benchmark.payload")), padding)
                self.assertTrue(restored.to_dict() == span.to_dict())

    def test_inventory_checks_each_object_even_when_total_size_matches(self):
        archive = "s3://test-bucket/archives"
        expected = {"tr-a": {}, "tr-b": {}}
        objects = [{"Key": archive_object_key(archive, "1", trace_id), "Size": size}
                   for trace_id, size in zip(expected, (99, 101), strict=True)]
        client = Mock()
        client.get_paginator.return_value.paginate.return_value = [{"Contents": objects}]
        with self.assertRaisesRegex(RuntimeError, "every archived protobuf"):
            verify_s3_objects(client, expected, "1", archive, expected_size_bytes=100)
