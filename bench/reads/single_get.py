"""Exercise one S3 GetObject through MLflow's normal archived-protobuf reader."""
from contextlib import closing, contextmanager
from functools import partial
from shutil import COPY_BUFSIZE, copyfileobj
from unittest.mock import patch


class _SingleGetDownload:
    """Use the bucket, key and download options already resolved by MLflow."""

    def __init__(self, client, *, recover=False):
        self.client = client
        self.recover = recover

    def download_file(self, bucket, key, filename, ExtraArgs=None):
        response = self.client.get_object(Bucket=bucket, Key=key, **(ExtraArgs or {}))
        with closing(response["Body"]) as body, open(filename, "wb") as output:
            if not self.recover:
                copyfileobj(body, output)
                return
            from s3transfer.utils import S3_RETRYABLE_DOWNLOAD_ERRORS

            while True:
                try:
                    chunk = body.read(COPY_BUFSIZE)
                except S3_RETRYABLE_DOWNLOAD_ERRORS:
                    break
                if not chunk:
                    return
                output.write(chunk)
        # The managed transfer replaces the partial file and owns any further retries.
        self.client.download_file(bucket, key, filename, ExtraArgs=ExtraArgs)


@contextmanager
def single_get(*, recover=False):
    """Replace the managed transfer only during an S3 archived trace read."""
    from mlflow.store.artifact.s3_artifact_repo import S3ArtifactRepository

    stock = S3ArtifactRepository.download_archived_trace_data

    def read(repo):
        get_client = repo._get_s3_client
        with patch.object(repo, "_get_s3_client", lambda: _SingleGetDownload(get_client(), recover=recover)):
            return stock(repo)

    with patch.object(S3ArtifactRepository, "download_archived_trace_data", read):
        yield


managed_fallback = partial(single_get, recover=True)
