"""Run an isolated disk-backed S3-compatible endpoint for the trace read study."""
from contextlib import closing, contextmanager
from dataclasses import dataclass
import os
from pathlib import Path
import re
from secrets import token_hex
import shutil
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from unittest.mock import patch


@dataclass(frozen=True)
class S3Endpoint:
    url: str
    bucket: str
    version: str
    client: object
    objects_dir: Path


@contextmanager
def local_s3():
    """Serve a temporary directory over loopback and configure MLflow's real S3 client."""
    import boto3

    executable = shutil.which("rclone")
    if executable is None:
        raise RuntimeError("Install rclone and put it on PATH (published runs use v1.73.5)")
    version = subprocess.check_output([executable, "version"], text=True).splitlines()[0]
    region = "us-east-1"
    key, secret = token_hex(12), token_hex(24)
    bucket = "trace-read-bench"
    with TemporaryDirectory(prefix="trace-s3-") as tmp:
        root = Path(tmp)
        objects = root / "objects"
        objects.mkdir()
        log = root / "rclone.log"
        # Let the kernel assign the port; rclone reports the bound address at startup.
        server_env = {k: v for k, v in os.environ.items() if not k.startswith("RCLONE_")}
        command = [
            executable, "serve", "s3", str(objects), "--config", os.devnull,
            "--addr", "127.0.0.1:0", "--auth-key", f"{key},{secret}",
            "--vfs-cache-mode", "off", "--cache-dir", str(root / "cache"),
        ]
        with log.open("w") as output:
            process = subprocess.Popen(command, env=server_env, stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = monotonic() + 15
            while True:
                message = log.read_text(errors="replace")
                match = re.search(r"Starting s3 server on \[(http://127\.0\.0\.1:\d+)/\]", message)
                if match:
                    break
                if process.poll() is not None or monotonic() >= deadline:
                    raise RuntimeError(f"rclone S3 endpoint failed to start: {message[-1500:]}")
                sleep(0.05)
            url = match.group(1)
            # Discard inherited profiles, credentials and endpoints for this isolated endpoint.
            env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "MLFLOW_S3_"))}
            env.update(AWS_ACCESS_KEY_ID=key, AWS_SECRET_ACCESS_KEY=secret, AWS_DEFAULT_REGION=region,
                       AWS_EC2_METADATA_DISABLED="true", AWS_CONFIG_FILE=os.devnull,
                       AWS_SHARED_CREDENTIALS_FILE=os.devnull, AWS_ENDPOINT_URL=url,
                       MLFLOW_S3_ENDPOINT_URL=url, MLFLOW_BOTO_CLIENT_ADDRESSING_STYLE="path",
                       MLFLOW_EXPERIMENTAL_S3_SIGNATURE_VERSION="s3v4",
                       NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
            with patch.dict(os.environ, env, clear=True), patch.object(boto3, "DEFAULT_SESSION", None):
                with closing(boto3.client("s3", endpoint_url=url)) as client:
                    client.create_bucket(Bucket=bucket)
                    yield S3Endpoint(url=url, bucket=bucket, version=version, client=client, objects_dir=objects)
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
