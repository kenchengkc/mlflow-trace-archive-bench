from collections import Counter
from contextlib import closing
from importlib.util import find_spec
from io import BytesIO
from shutil import which
import unittest

from bench.reads.multipart_fault import download_proxy
from bench.shared.local_s3 import local_s3


@unittest.skipUnless(find_spec("boto3") and which("rclone"), "requires boto3 and rclone")
class DownloadProxyTest(unittest.TestCase):
    def test_truncated_range_is_retried_once_without_refetching_other_parts(self):
        import boto3
        from boto3.s3.transfer import TransferConfig
        from botocore.exceptions import ResponseStreamingError

        part = 8 * 1024 * 1024
        cut = part // 2
        data = bytes(range(251)) * ((part + 10_000) // 251)
        config = TransferConfig(multipart_threshold=part, multipart_chunksize=part,
                                preferred_transfer_client="classic")
        with local_s3() as upstream, download_proxy(upstream.url) as proxy:
            path = f"/{upstream.bucket}/one"
            upstream.client.upload_fileobj(BytesIO(data), upstream.bucket, "one", Config=config)
            with closing(boto3.client("s3", endpoint_url=proxy.url)) as client:
                with proxy.observe(path, cut_after=cut) as managed:
                    output = BytesIO()
                    client.download_fileobj(upstream.bucket, "one", output, Config=config)
                self.assertEqual(output.getvalue(), data)
                first = f"bytes=0-{part - 1}"
                self.assertEqual(Counter(a["range"] for a in managed if a["method"] == "GET"),
                                 {first: 2, f"bytes={part}-": 1})
                failed, = [a for a in managed if a["interrupted"]]
                self.assertIn(failed["status"], (200, 206))
                self.assertEqual((failed["range"], failed["body_bytes"], failed["content_length"]),
                                 (first, cut, part))
                head, = [a for a in managed if a["method"] == "HEAD"]
                self.assertEqual((head["body_bytes"], head["content_length"]), (0, len(data)))
                self.assertEqual(sum(a["body_bytes"] for a in managed), len(data) + cut)

                with proxy.observe(path, cut_after=cut) as direct:
                    with closing(client.get_object(Bucket=upstream.bucket, Key="one")["Body"]) as body:
                        self.assertEqual(body.read(cut), data[:cut])
                        with self.assertRaises(ResponseStreamingError):
                            body.read()
                attempt, = direct
                self.assertEqual((attempt["status"], attempt["range"], attempt["interrupted"],
                                  attempt["body_bytes"]), (200, None, True, cut))

                with proxy.observe(path) as recovery:
                    with closing(client.get_object(Bucket=upstream.bucket, Key="one")["Body"]) as body:
                        self.assertEqual(body.read(), data)
                self.assertEqual(len(recovery), 1)
                self.assertFalse(recovery[0]["interrupted"])
