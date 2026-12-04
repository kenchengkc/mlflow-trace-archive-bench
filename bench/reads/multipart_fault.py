"""Forward real S3 reads and interrupt one response after a measured byte prefix."""
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from threading import Event, Lock, Thread
from urllib.parse import unquote, urlsplit
from unittest.mock import patch


class _DownloadProxy(ThreadingHTTPServer):
    def __init__(self, upstream_url):
        upstream = urlsplit(upstream_url)
        self.upstream = (upstream.hostname, upstream.port)
        self.lock = Lock()
        self.read = None
        super().__init__(("127.0.0.1", 0), _Handler)
        self.url = f"http://127.0.0.1:{self.server_port}"

    @contextmanager
    def observe(self, object_path, *, cut_after=None):
        """Record each HTTP response, optionally truncating the first GET covering byte zero."""
        if cut_after is not None and cut_after <= 0:
            raise ValueError("The cut must follow at least one response byte")
        attempts, finished, errors = [], [], []
        with self.lock:
            if self.read is not None:
                raise RuntimeError("An S3 read is already being observed")
            self.read = (object_path, cut_after, attempts, finished, errors)
        try:
            try:
                yield attempts
            finally:
                # A reader can receive its last byte before the proxy thread records the write.
                if not all(event.wait(30) for event in finished):
                    raise RuntimeError("S3 proxy timed out finishing a response")
            if errors:
                raise RuntimeError(f"S3 proxy could not deliver the requested response: {errors}")
            if cut_after is not None and sum(a["interrupted"] for a in attempts) != 1:
                raise RuntimeError("The read did not exercise the requested interruption")
        finally:
            with self.lock:
                self.read = None


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def do_GET(self):
        path = unquote(urlsplit(self.path).path)
        byte_range = self.headers.get("Range")
        attempt = {"method": self.command, "path": path, "range": byte_range, "body_bytes": 0}
        done = Event()
        with self.server.lock:
            if self.server.read is None:
                self.send_error(400, "No active read observation")
                return
            expected, cut_after, attempts, finished, errors = self.server.read
            starts_at_zero = byte_range is None or byte_range.startswith("bytes=0-")
            cut = (cut_after if self.command == "GET" and starts_at_zero
                   and not any(a["interrupted"] for a in attempts) else None)
            attempt["interrupted"] = cut is not None
            attempts.append(attempt)
            finished.append(done)
        try:
            if path != expected:
                raise ValueError(f"Expected {expected}, received {path}")
            with closing(HTTPConnection(*self.server.upstream, timeout=30)) as upstream:
                # Forward the original Host header along with the signature that covers it.
                upstream.request(self.command, self.path, headers=dict(self.headers))
                with upstream.getresponse() as response:
                    header = response.getheader("Content-Length")
                    # A missing-object HEAD can omit Content-Length and carries no body.
                    length = None if header is None and self.command == "HEAD" else int(header)
                    attempt.update(status=response.status, content_length=length,
                                   content_range=response.getheader("Content-Range"))
                    if cut is not None and (response.status not in (200, 206) or cut >= length):
                        raise ValueError(f"Cannot interrupt HTTP {response.status} after {cut} of {length} bytes")
                    self.send_response_only(response.status)
                    for name, value in response.getheaders():
                        if name.lower() not in {"connection", "keep-alive", "transfer-encoding"}:
                            self.send_header(name, value)
                    self.end_headers()
                    if self.command == "HEAD":
                        return
                    remaining = length if cut is None else cut
                    while remaining:
                        chunk = response.read(min(remaining, 256 * 1024))
                        if not chunk:
                            raise EOFError("S3 endpoint closed before its advertised length")
                        self.wfile.write(chunk)
                        attempt["body_bytes"] += len(chunk)
                        remaining -= len(chunk)
                    if cut is not None:
                        self.close_connection = True
        except Exception as error:
            errors.append(str(error))
            self.close_connection = True
        finally:
            done.set()

    do_HEAD = do_GET


@contextmanager
def download_proxy(upstream_url):
    """Route MLflow downloads through a loopback proxy for the real S3 endpoint."""
    with _DownloadProxy(upstream_url) as proxy:
        worker = Thread(target=proxy.serve_forever, daemon=True)
        worker.start()
        try:
            with patch.dict(os.environ, MLFLOW_S3_ENDPOINT_URL=proxy.url):
                yield proxy
        finally:
            proxy.shutdown()
            worker.join()
