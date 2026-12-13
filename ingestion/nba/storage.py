"""Byte-preserving download and GCS upload. Different bytes under one revision are refused."""

from __future__ import annotations

import base64
import hashlib
import json
import subprocess
from pathlib import Path
from typing import Any

from query.catalog import gcloud_executable

from ingestion.nba.layout import gcs_uri, upload_plan
from ingestion.nba.spec import BUCKET


class RevisionImmutabilityError(RuntimeError):
    """An existing object does not match the bytes this revision would write."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def md5_b64(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return base64.b64encode(digest.digest()).decode("ascii")


def download_file(url: str, destination: Path) -> dict[str, Any]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    header_path = destination.with_suffix(destination.suffix + ".headers")
    completed = subprocess.run(
        ["curl", "-fsSL", "--retry", "3", "--retry-delay", "2", "-D", str(header_path), "-o", str(destination), url],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"Download failed for {url}: {completed.stderr.strip()}")
    etag = None
    content_length = None
    for line in header_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        if key.lower() == "etag":
            etag = value.strip()
        elif key.lower() == "content-length" and value.strip().isdigit():
            content_length = int(value.strip())
    size = destination.stat().st_size
    if content_length is not None and content_length != size:
        raise RuntimeError(f"Byte size {size} does not match Content-Length {content_length} for {url}")
    digest = sha256_file(destination)
    return {"url": url, "byte_size": size, "sha256": digest, "etag": etag, "local_path": str(destination)}


def describe_object(object_name: str, bucket: str = BUCKET) -> dict[str, Any] | None:
    uri = gcs_uri(object_name, bucket)
    completed = subprocess.run(
        [gcloud_executable(), "storage", "objects", "describe", uri, "--format=json"],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).lower()
        if "not found" in detail or "404" in detail:
            return None
        raise RuntimeError(f"Could not describe {uri}: {completed.stderr.strip()}")
    return json.loads(completed.stdout)


def upload_bytes(
    local_path: Path,
    object_name: str,
    *,
    sha256: str,
    bucket: str = BUCKET,
    content_type: str = "application/octet-stream",
) -> dict[str, Any]:
    size = local_path.stat().st_size
    digest = sha256_file(local_path)
    if digest != sha256:
        raise RuntimeError(f"Local sha256 changed before upload for {object_name}")
    md5 = md5_b64(local_path)
    existing = describe_object(object_name, bucket)
    decision = upload_plan(existing, size=size, sha256=digest, md5_b64=md5)
    uri = gcs_uri(object_name, bucket)
    if decision == "refuse":
        raise RevisionImmutabilityError(
            f"Refusing to overwrite {uri}. Existing size or checksum does not match this revision."
        )
    if decision == "upload":
        completed = subprocess.run(
            [
                gcloud_executable(),
                "storage",
                "cp",
                str(local_path),
                uri,
                f"--content-type={content_type}",
                f"--custom-metadata=sha256={digest}",
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"Upload failed for {uri}: {completed.stderr.strip()}")
        existing = describe_object(object_name, bucket)
        if existing is None:
            raise RuntimeError(f"Upload did not produce {uri}")
    described_size = int(existing["size"])
    if described_size != size:
        raise RuntimeError(f"GCS size {described_size} does not match local size {size} for {uri}")
    described_md5 = existing.get("md5Hash")
    if described_md5 and described_md5 != md5:
        raise RuntimeError(f"GCS md5 does not match local md5 for {uri}")
    metadata = existing.get("metadata") or {}
    if metadata.get("sha256") not in (None, digest) and decision == "reuse":
        raise RevisionImmutabilityError(f"Existing sha256 metadata on {uri} does not match this file.")
    return {
        "object": object_name,
        "uri": uri,
        "byte_size": described_size,
        "sha256": digest,
        "md5_b64": described_md5 or md5,
        "crc32c": existing.get("crc32c"),
        "decision": decision,
        "generation": existing.get("generation"),
    }
