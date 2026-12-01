"""Select S3 response checksum policies for paired reads through unchanged MLflow."""
from contextlib import ExitStack, contextmanager
from functools import partial
import os
from unittest.mock import patch


@contextmanager
def sdk_read_modes(endpoint_url):
    """Keep one warm, stock MLflow client per checksum setting on the same study endpoint."""
    from mlflow.store.artifact.s3_artifact_repo import _get_s3_client

    url = endpoint_url.rstrip("/")
    readers = {}
    with ExitStack() as clients:
        # MLflow's client cache keys on the endpoint URL but omits the checksum setting.
        # A trailing slash gives it a second key for the same S3 server and object path.
        for mode, endpoint in (("when_supported", url), ("when_required", url + "/")):
            reader = partial(patch.dict, os.environ, AWS_RESPONSE_CHECKSUM_VALIDATION=mode,
                             MLFLOW_S3_ENDPOINT_URL=endpoint)
            with reader():
                client = _get_s3_client()
                clients.callback(client.close)
                if (client.meta.endpoint_url.rstrip("/") != url
                        or client.meta.config.response_checksum_validation != mode):
                    raise RuntimeError(f"MLflow did not resolve the intended S3 endpoint and policy for {mode}")
            readers[mode] = reader
        yield readers
