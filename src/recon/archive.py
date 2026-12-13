"""Immutable raw archive (Principle 1: raw first, always).

Layout: <root>/<source_id>/<yyyy>/<mm>/<dd>/<hh>/<batch_id>.raw + <batch_id>.meta.json
The hour path is the *receive* hour in UTC. ``raw_ref`` = ``archive://<relative path>``.
Writes are idempotent on identical bytes and refuse to overwrite different bytes.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from recon.timeutil import to_datetime


class ArchiveIntegrityError(RuntimeError):
    pass


def remove_dev_workdir(path: str | Path) -> None:
    """Delete a *dev/demo* working directory including its read-only local archive objects.

    Never point this at a production archive: production immutability is S3 Object Lock, which
    this cannot (and must not be able to) bypass.
    """
    import shutil
    import stat

    p = Path(path)
    if not p.exists():
        return

    def _onexc(func, target, _exc):  # noqa: ANN001
        os.chmod(target, stat.S_IWRITE)
        func(target)

    shutil.rmtree(p, onexc=_onexc)


@dataclass(frozen=True, slots=True)
class ArchivedObject:
    raw_ref: str
    sha256: str
    size: int
    already_existed: bool


class RawArchive(Protocol):
    def put(self, source_id: str, batch_id: str, raw: bytes, received_ts_utc: int, meta: dict[str, Any]) -> ArchivedObject: ...
    def get(self, raw_ref: str) -> bytes: ...
    def meta(self, raw_ref: str) -> dict[str, Any]: ...
    def list_refs(self, source_id: str | None = None) -> list[str]: ...


def _rel_key(source_id: str, batch_id: str, received_ts_utc: int) -> str:
    dt = to_datetime(received_ts_utc)
    safe = batch_id.replace("/", "_").replace("\\", "_")
    return f"{source_id}/{dt:%Y/%m/%d/%H}/{safe}.raw"


class LocalArchive:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def put(self, source_id: str, batch_id: str, raw: bytes, received_ts_utc: int, meta: dict[str, Any]) -> ArchivedObject:
        rel = _rel_key(source_id, batch_id, received_ts_utc)
        path = self.root / rel
        sha = hashlib.sha256(raw).hexdigest()
        if path.exists():
            existing = hashlib.sha256(path.read_bytes()).hexdigest()
            if existing != sha:
                raise ArchiveIntegrityError(f"refusing to overwrite {rel} with different bytes")
            return ArchivedObject(f"archive://{rel}", sha, len(raw), True)
        path.parent.mkdir(parents=True, exist_ok=True)
        sidecar = dict(meta, sha256=sha, size=len(raw), received_ts_utc=received_ts_utc,
                       source_id=source_id, batch_id=batch_id)
        tmp = path.with_suffix(".raw.tmp")
        with open(tmp, "wb") as fh:
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        path.with_suffix(".meta.json").write_text(json.dumps(sidecar, sort_keys=True, indent=1), encoding="utf-8")
        try:
            os.chmod(path, 0o444)  # best-effort immutability locally; S3 uses object lock
        except OSError:
            pass
        return ArchivedObject(f"archive://{rel}", sha, len(raw), False)

    def _path(self, raw_ref: str) -> Path:
        if not raw_ref.startswith("archive://"):
            raise ValueError(raw_ref)
        return self.root / raw_ref.removeprefix("archive://").split("#", 1)[0]

    def get(self, raw_ref: str) -> bytes:
        path = self._path(raw_ref)
        data = path.read_bytes()
        expected = self.meta(raw_ref)["sha256"]
        if hashlib.sha256(data).hexdigest() != expected:
            raise ArchiveIntegrityError(f"sha256 mismatch for {raw_ref}")
        return data

    def meta(self, raw_ref: str) -> dict[str, Any]:
        return json.loads(self._path(raw_ref).with_suffix(".meta.json").read_text(encoding="utf-8"))

    def list_refs(self, source_id: str | None = None) -> list[str]:
        base = self.root / source_id if source_id else self.root
        if not base.exists():
            return []
        return sorted(f"archive://{p.relative_to(self.root).as_posix()}" for p in base.rglob("*.raw"))


class S3Archive:  # pragma: no cover - needs MinIO (pytest -m infra)
    """MinIO/S3 with Object Lock (COMPLIANCE retention) + sidecar JSON object."""

    def __init__(self, bucket: str, endpoint_url: str | None = None, retention_days: int = 2555) -> None:
        import boto3  # type: ignore[import-not-found]

        self.bucket = bucket
        self.retention_days = retention_days
        self.s3 = boto3.client("s3", endpoint_url=endpoint_url)

    def put(self, source_id: str, batch_id: str, raw: bytes, received_ts_utc: int, meta: dict[str, Any]) -> ArchivedObject:
        from datetime import UTC, datetime, timedelta

        key = _rel_key(source_id, batch_id, received_ts_utc)
        sha = hashlib.sha256(raw).hexdigest()
        try:
            head = self.s3.head_object(Bucket=self.bucket, Key=key)
            if head["Metadata"].get("sha256") != sha:
                raise ArchiveIntegrityError(f"refusing to overwrite {key}")
            return ArchivedObject(f"archive://{key}", sha, len(raw), True)
        except self.s3.exceptions.ClientError:
            pass
        until = datetime.now(UTC) + timedelta(days=self.retention_days)
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=raw, Metadata={"sha256": sha},
                           ObjectLockMode="COMPLIANCE", ObjectLockRetainUntilDate=until,
                           ChecksumAlgorithm="SHA256")
        sidecar = dict(meta, sha256=sha, size=len(raw), received_ts_utc=received_ts_utc,
                       source_id=source_id, batch_id=batch_id)
        self.s3.put_object(Bucket=self.bucket, Key=key.removesuffix(".raw") + ".meta.json",
                           Body=json.dumps(sidecar, sort_keys=True).encode())
        return ArchivedObject(f"archive://{key}", sha, len(raw), False)

    def get(self, raw_ref: str) -> bytes:
        key = raw_ref.removeprefix("archive://").split("#", 1)[0]
        obj = self.s3.get_object(Bucket=self.bucket, Key=key)
        data = obj["Body"].read()
        if hashlib.sha256(data).hexdigest() != obj["Metadata"].get("sha256"):
            raise ArchiveIntegrityError(raw_ref)
        return data

    def meta(self, raw_ref: str) -> dict[str, Any]:
        key = raw_ref.removeprefix("archive://").split("#", 1)[0].removesuffix(".raw") + ".meta.json"
        return json.loads(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())

    def list_refs(self, source_id: str | None = None) -> list[str]:
        pager = self.s3.get_paginator("list_objects_v2")
        out = []
        for page in pager.paginate(Bucket=self.bucket, Prefix=f"{source_id}/" if source_id else ""):
            out += [f"archive://{o['Key']}" for o in page.get("Contents", []) if o["Key"].endswith(".raw")]
        return sorted(out)
