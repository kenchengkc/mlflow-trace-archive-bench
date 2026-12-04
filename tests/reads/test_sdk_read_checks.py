from types import SimpleNamespace
import unittest

from bench.reads.sdk_read_checks import verify_sdk_transfer


CONFIG = SimpleNamespace(multipart_threshold=8, multipart_chunksize=8)


def get(byte_range, content_range, length, delivered=None):
    return {"method": "GET", "status": 200, "range": byte_range, "content_range": content_range,
            "content_length": length, "body_bytes": length if delivered is None else delivered,
            "interrupted": delivered is not None}


def head(length):
    return {"method": "HEAD", "status": 200, "range": None, "content_range": None,
            "content_length": length, "body_bytes": 0, "interrupted": False}


class SDKReadChecksTest(unittest.TestCase):
    def test_first_bounded_range_can_cover_a_smaller_object(self):
        complete = get("bytes=0-7", "bytes 0-6/7", 7)
        interrupted = get("bytes=0-7", "bytes 0-6/7", 7, 4)
        self.assertEqual(verify_sdk_transfer([complete], "when_required", 7, CONFIG, None), 0)
        self.assertEqual(verify_sdk_transfer([interrupted, complete], "when_required", 7, CONFIG, 4), 1)
        with self.assertRaises(RuntimeError):
            verify_sdk_transfer([get(None, None, 7)], "when_required", 7, CONFIG, None)
        with self.assertRaises(RuntimeError):
            verify_sdk_transfer([dict(complete, content_range="bytes 0-7/7")], "when_required", 7, CONFIG, None)

    def test_get_first_finishes_retry_before_requesting_tail(self):
        cut = get("bytes=0-7", "bytes 0-7/9", 8, 4)
        first = get("bytes=0-7", "bytes 0-7/9", 8)
        tail = get("bytes=8-", "bytes 8-8/9", 1)
        self.assertEqual(verify_sdk_transfer([cut, first, tail], "when_required", 9, CONFIG, 4), 1)
        with self.assertRaises(RuntimeError):
            verify_sdk_transfer([cut, tail, first], "when_required", 9, CONFIG, 4)
        self.assertEqual(verify_sdk_transfer([head(9), tail, cut, first], "when_supported", 9, CONFIG, 4), 1)

    def test_managed_fallback_restarts_only_after_an_interrupted_whole_get(self):
        for size in (7, 9):
            full = get(None, None, size)
            self.assertEqual(verify_sdk_transfer([full], "managed_fallback", size, CONFIG, None), 0)
            recovery = ([full] if size == 7 else
                        [get("bytes=8-", "bytes 8-8/9", 1), get("bytes=0-7", "bytes 0-7/9", 8)])
            self.assertEqual(verify_sdk_transfer([get(None, None, size, 4), head(size), *recovery],
                                                 "managed_fallback", size, CONFIG, 4), 1)
            with self.assertRaises(RuntimeError):
                verify_sdk_transfer([full, head(size), *recovery], "managed_fallback", size, CONFIG, 4)
