"""Paths, season labels, and the immutable source-revision pin."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from ingestion.nba.spec import BUCKET, CURATED_TRANSFORM


def season_label(season_end_year: int) -> str:
    """Polymarket label from an NBA end year. 2026 -> 2025-26. 2000 -> 1999-00."""

    if isinstance(season_end_year, bool) or not isinstance(season_end_year, int):
        raise TypeError("season_end_year must be an int")
    return f"{season_end_year - 1}-{season_end_year % 100:02d}"


def canonical_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def source_revision_id(pin_body: dict[str, Any]) -> str:
    """Hash of the commit, metadata snapshots, and source-file checksums.

    ETags and generated files are not part of the hash. The GitHub commit alone
    is not the revision.
    """

    return sha256_bytes(canonical_bytes(pin_body))


def curated_revision_id(source_revision: str) -> str:
    body = f"{CURATED_TRANSFORM}\n{source_revision}".encode("utf-8")
    return sha256_bytes(body)


def raw_object_name(source_revision: str, source_key: str, dataset: str, season_end_year: int | None) -> str:
    base = f"raw/nba/revision={source_revision}/{source_key}/{dataset}"
    if season_end_year is None:
        return f"{base}/data.parquet"
    return f"{base}/season={season_end_year}/data.parquet"


def curated_object_name(curated_revision: str, dataset_name: str, season_end_year: int | None) -> str:
    base = f"curated/nba/revision={curated_revision}/{dataset_name}"
    if season_end_year is None:
        return f"{base}/part-000.parquet"
    return f"{base}/season={season_end_year}/part-000.parquet"


def gcs_uri(object_name: str, bucket: str = BUCKET) -> str:
    return f"gs://{bucket}/{object_name}"


def upload_plan(existing: dict[str, Any] | None, *, size: int, sha256: str, md5_b64: str | None) -> str:
    """Return upload, reuse, or refuse. Never overwrite different bytes."""

    if existing is None:
        return "upload"
    existing_size = int(existing.get("size"))
    metadata = existing.get("metadata") or {}
    existing_sha = metadata.get("sha256")
    existing_md5 = existing.get("md5Hash")
    size_matches = existing_size == size
    sha_matches = bool(existing_sha) and existing_sha == sha256
    md5_matches = bool(md5_b64) and bool(existing_md5) and existing_md5 == md5_b64
    if size_matches and (sha_matches or md5_matches):
        return "reuse"
    return "refuse"
