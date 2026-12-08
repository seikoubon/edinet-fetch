import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import (
    ClientError, ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError,
    ReadTimeoutError, ResponseStreamingError,
)

from common import atomic, canonical, digest, now

PREFIX = "japan-swing/edinet/v1"


class SnapshotError(RuntimeError):
    """Safe to log; contains no endpoint, response text or credentials."""


class RetryableSnapshotError(SnapshotError):
    pass


R2_ERRORS = (
    ClientError, ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError,
    ReadTimeoutError, ResponseStreamingError,
)


def snapshot_error(exc, operation):
    if isinstance(exc, ClientError):
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        code = str(exc.response.get("Error", {}).get("Code", "Unknown"))
        safe_code = code if code.isalnum() and len(code) <= 64 else "Unknown"
        detail = f"{operation} HTTP {status} {safe_code}"
        if status not in (408, 409, 412, 429) and not 500 <= status < 600 and code not in (
            "RequestTimeout", "SlowDown", "Throttling", "ThrottlingException",
            "OperationAborted", "ConditionalRequestConflict", "PreconditionFailed",
        ):
            return SnapshotError(detail)
    else:
        detail = f"{operation} {type(exc).__name__}"
    return RetryableSnapshotError(detail)


class Storage:
    def __init__(self, root, client=None, bucket=None, prefix=None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.bucket = bucket or os.environ.get("SWING_S3_BUCKET")
        self.prefix = (prefix or PREFIX).strip("/")
        if not self.bucket:
            raise ValueError("SWING_S3_BUCKET is not configured")
        self.workers = max(
            1, min(16, int(os.environ.get("SWING_TRANSFER_WORKERS", "8")))
        )
        self.upload_workers = min(16, max(1, int(os.environ.get('EDINET_R2_UPLOAD_WORKERS', self.workers))))
        self.s3 = client or boto3.session.Session().client(
            "s3",
            endpoint_url=os.environ.get("SWING_S3_ENDPOINT") or None,
            region_name=os.environ.get("AWS_DEFAULT_REGION", "auto"),
            config=Config(
                max_pool_connections=max(self.workers, self.upload_workers),
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )
        self.marker = self.root / ".remote.json"

    def key(self, suffix):
        return f"{self.prefix}/{suffix}"


class Remote(Storage):
    def __init__(self, root, **kwargs):
        super().__init__(root, prefix=PREFIX, **kwargs)
        self.manifest = None
        self.baseline = {}
        self.uploaded = []
        self.upload_pool = None
        self.staged = {}
        self.published_blob_bytes = 0

    def open(self):
        r = self.s3.get_object(Bucket=self.bucket, Key=self.key("latest.json"))
        self.manifest = json.loads(r["Body"].read())
        self.baseline = dict(self.manifest["files"])
        atomic(self.marker, canonical({"etag": r["ETag"], "files": self.baseline}))
        state = (
            "state/checkpoint.json.gz"
            if "state/checkpoint.json.gz" in self.baseline
            else "state/checkpoint.json"
        )
        self.fetch(state)
        return self.manifest

    def fetch(self, relative):
        path = self.root / relative
        if Path(relative).is_absolute() or ".." in Path(relative).parts:
            raise ValueError("unsafe_manifest_path")
        if path.exists():
            return path
        sha = self.baseline[relative]
        body = self.s3.get_object(Bucket=self.bucket, Key=self.key("blobs/" + sha))[
            "Body"
        ].read()
        if digest(body) != sha:
            raise ValueError("remote_checksum_mismatch")
        atomic(path, body)
        return path

    def fetch_many(self, paths):
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            list(pool.map(self.fetch, paths))

    def upload_blob(self, sha, path, relative):
        body = path.read_bytes()
        if digest(body) != sha:
            raise ValueError("local_changed_during_publication")
        self.s3.put_object(Bucket=self.bucket, Key=self.key("blobs/" + sha), Body=body)
        return relative, sha, len(body)

    def stage_raw(self, relative):
        if self.upload_pool is None:
            return
        path = self.root / relative
        sha = path.stem
        if self.baseline.get(relative) != sha and sha not in self.staged:
            self.staged[sha] = self.upload_pool.submit(self.upload_blob, sha, path, relative)

    def publish_latest(self, snapshot, previous_etag):
        target = {"Bucket": self.bucket, "Key": self.key("latest.json")}
        condition = {"IfMatch": previous_etag} if previous_etag else {"IfNoneMatch": "*"}
        for attempt in range(4):
            try:
                return self.s3.put_object(**target, Body=snapshot, **condition)["ETag"]
            except R2_ERRORS as exc:
                error = snapshot_error(exc, "publish_latest")
                if not isinstance(error, RetryableSnapshotError):
                    raise error from None

            # A lost PUT response can mean that our conditional write already succeeded.
            try:
                current = self.s3.get_object(**target)
                with closing(current["Body"]) as body:
                    if body.read() == snapshot:
                        return current["ETag"]
            except R2_ERRORS as exc:
                read_error = snapshot_error(exc, "read_latest")
                if not isinstance(read_error, RetryableSnapshotError):
                    raise read_error from None
                error = read_error
            else:
                if current["ETag"] != previous_etag:
                    raise RetryableSnapshotError(f"{error}, latest changed, reload required")

            if attempt == 3:
                raise error
            print(f"Retrying conditional R2 publication ({attempt + 1}/3): {error}", flush=True)
            time.sleep(2 ** attempt)

    def push(self, changed_paths):
        old = json.loads(self.marker.read_text())
        merged = dict(old["files"])
        tasks = {}
        paths = (self.root / p for p in changed_paths)
        for path in paths:
            if not path.is_file():
                raise FileNotFoundError(path)
            if path.name.startswith(".") or path.name.endswith((".tmp", ".lock")):
                continue
            relative = path.relative_to(self.root).as_posix()
            body = path.read_bytes()
            sha = digest(body)
            merged[relative] = sha
            if old["files"].get(relative) != sha:
                tasks[sha] = (path, relative)

        if any(
            merged.get(p) != h for p, h in old["files"].items() if p.startswith("raw/")
        ):
            raise ValueError("immutable_raw_replacement_rejected")

        # Only publish the checkpoint after every referenced immutable blob was saved.
        with ThreadPoolExecutor(max_workers=self.upload_workers) as pool:
            pending = [
                self.staged[sha] if sha in self.staged else pool.submit(self.upload_blob, sha, path, relative)
                for sha, (path, relative) in tasks.items()
            ]
            self.uploaded = [future.result() for future in pending]
        snapshot = canonical({"version": 1, "created_at": now(), "files": merged})
        self.s3.put_object(
            Bucket=self.bucket,
            Key=self.key("snapshots/" + digest(snapshot) + ".json"),
            Body=snapshot,
        )
        etag = self.publish_latest(snapshot, old["etag"])
        assert all(
            merged.get(p) == h for p, h in old["files"].items() if p.startswith("raw/")
        )
        self.baseline = merged
        self.manifest = json.loads(snapshot)
        atomic(self.marker, canonical({"etag": etag, "files": merged}))
        self.staged.clear()
        self.published_blob_bytes += sum(item[2] for item in self.uploaded)
        self.metrics = {"files": len(tasks), "bytes": sum(x[2] for x in self.uploaded)}
        return len(tasks)
