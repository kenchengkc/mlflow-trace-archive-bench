"""Exercise one S3 GetObject through MLflow's normal archived-protobuf reader."""
from contextlib import closing, contextmanager
from shutil import copyfileobj
from unittest.mock import patch


class _SingleGetDownload:
    """Use the bucket, key and download options already resolved by MLflow."""

    def __init__(self, client):
        self.client = client

    def download_file(self, bucket, key, filename, ExtraArgs=None):
        response = self.client.get_object(Bucket=bucket, Key=key, **(ExtraArgs or {}))
        with closing(response["Body"]) as body, open(filename, "wb") as output:
            copyfileobj(body, output)


@contextmanager
def single_get():
    """Replace the managed transfer only during an S3 archived trace read."""
    from mlflow.store.artifact.s3_artifact_repo import S3ArtifactRepository

    stock = S3ArtifactRepository.download_archived_trace_data

    def read(repo):
        get_client = repo._get_s3_client
        with patch.object(repo, "_get_s3_client", lambda: _SingleGetDownload(get_client())):
            return stock(repo)

    with patch.object(S3ArtifactRepository, "download_archived_trace_data", read):
        yield
