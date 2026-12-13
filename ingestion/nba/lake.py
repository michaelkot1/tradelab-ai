"""Byte-preserving download and GCS upload.

A local file whose recorded SHA-256 already matches is not downloaded again.
A GCS object is reused only when size and MD5 match. A different object under
the same name is refused, not overwritten.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pyarrow.parquet as pq

from ingestion.nba.spec import (
    BUCKET,
    DUCKDB_URL,
    METADATA_URL,
    PUBLISHER_BASE,
    canonical_pin_bytes,
    decide_upload,
    source_revision_id,
)

STAGING = Path(os.environ.get("TRADELAB_NBA_STAGING", "/tmp/tradelab-nba-staging"))
PROGRESS_NAME = "progress.json"
_PROGRESS_LOCK = threading.RLock()


class UploadConflict(RuntimeError):
    """An existing GCS object does not match the publisher bytes."""


def gcloud_executable() -> str:
    override = os.environ.get("GCLOUD_BIN")
    if override:
        return override
    home = Path.home() / "google-cloud-sdk" / "bin" / "gcloud"
    if home.is_file():
        return str(home)
    raise RuntimeError("gcloud is not available.")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def md5_b64_file(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return base64.b64encode(digest.digest()).decode("ascii")


def parse_parquet_url(url: str) -> dict[str, Any]:
    prefix = f"{PUBLISHER_BASE}/"
    if not url.startswith(prefix) or not url.endswith("/data.parquet"):
        raise ValueError(f"Unexpected publisher parquet URL: {url}")
    relative = url[len(prefix):]
    source_key, dataset, season_part, filename = relative.split("/")
    if filename != "data.parquet" or not season_part.startswith("season="):
        raise ValueError(f"Unexpected publisher parquet URL: {url}")
    return {
        "url": url,
        "source_key": source_key,
        "source_dataset": dataset,
        "season_end_year": int(season_part.split("=", 1)[1]),
    }


def raw_object_name(
    revision: str,
    source_key: str,
    dataset: str,
    season_end_year: int | None,
) -> str:
    base = f"raw/nba/revision={revision}/{source_key}/{dataset}"
    if season_end_year is None:
        return f"{base}/data.parquet"
    return f"{base}/season={season_end_year}/data.parquet"


def curated_object_name(revision: str, dataset_name: str, season_end_year: int | None) -> str:
    base = f"curated/nba/revision={revision}/{dataset_name}"
    if season_end_year is None:
        return f"{base}/part-000.parquet"
    return f"{base}/season={season_end_year}/part-000.parquet"


def gcs_uri(object_name: str) -> str:
    return f"gs://{BUCKET}/{object_name}"


def progress_path() -> Path:
    return STAGING / PROGRESS_NAME


def load_progress() -> dict[str, Any]:
    path = progress_path()
    if not path.is_file():
        return {"files": {}, "uploads": {}}
    return json.loads(path.read_text(encoding="utf-8"))


def save_progress(progress: dict[str, Any]) -> None:
    path = progress_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".json.tmp")
    with _PROGRESS_LOCK:
        temporary.write_text(json.dumps(progress, indent=2, sort_keys=True), encoding="utf-8")
        temporary.replace(path)


def _header_map(text: str) -> dict[str, str]:
    headers: dict[str, str] = {}
    for line in text.splitlines():
        if ":" not in line or line.startswith("HTTP/"):
            continue
        key, value = line.split(":", 1)
        headers[key.strip().lower()] = value.strip()
    return headers


def _curl_download(url: str, dest: Path) -> dict[str, str]:
    dest.parent.mkdir(parents=True, exist_ok=True)
    partial = dest.with_suffix(dest.suffix + ".partial")
    header_path = dest.with_suffix(dest.suffix + ".headers")
    if partial.exists():
        partial.unlink()
    completed = subprocess.run(
        [
            "curl",
            "-fsSL",
            "--retry",
            "5",
            "--retry-delay",
            "2",
            "-D",
            str(header_path),
            "-o",
            str(partial),
            url,
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"Download failed for {url}: {completed.stderr.strip()[-400:]}")
    partial.replace(dest)
    return _header_map(header_path.read_text(encoding="utf-8", errors="replace"))


def _record_local(url: str, dest: Path, headers: dict[str, str] | None) -> dict[str, Any]:
    parquet_meta: dict[str, Any] = {}
    if dest.suffix == ".parquet":
        handle = pq.ParquetFile(dest)
        parquet_meta = {
            "row_count": int(handle.metadata.num_rows),
            "schema": [
                {"name": field.name, "type": str(field.type), "nullable": field.nullable}
                for field in handle.schema_arrow
            ],
        }
    record = {
        "url": url,
        "local_path": str(dest),
        "byte_size": dest.stat().st_size,
        "sha256": sha256_file(dest),
        "md5_b64": md5_b64_file(dest),
        "etag": (headers or {}).get("etag"),
        "last_modified": (headers or {}).get("last-modified"),
        "verified_local": True,
        **parquet_meta,
    }
    return record


def ensure_local_file(url: str, dest: Path, progress: dict[str, Any]) -> dict[str, Any]:
    """Reuse a checksum-verified local file. Download only when it is absent or mismatched."""

    with _PROGRESS_LOCK:
        cached = progress["files"].get(url)
    if dest.is_file() and cached and cached.get("verified_local") and cached.get("sha256"):
        if dest.stat().st_size == int(cached["byte_size"]) and sha256_file(dest) == cached["sha256"]:
            cached["local_path"] = str(dest)
            return cached
    if dest.is_file() and cached and cached.get("byte_size") == dest.stat().st_size:
        record = _record_local(url, dest, {"etag": cached.get("etag"), "last-modified": cached.get("last_modified")})
        with _PROGRESS_LOCK:
            progress["files"][url] = record
            save_progress(progress)
        return record
    headers = _curl_download(url, dest)
    record = _record_local(url, dest, headers)
    with _PROGRESS_LOCK:
        progress["files"][url] = record
        save_progress(progress)
    return record


def local_parquet_path(source_key: str, dataset: str, season_end_year: int) -> Path:
    return STAGING / "files" / source_key / dataset / f"season={season_end_year}" / "data.parquet"


def download_inventory(urls: list[str], workers: int = 8) -> dict[str, Any]:
    progress = load_progress()
    progress.setdefault("files", {})
    progress.setdefault("uploads", {})

    def one(url: str) -> str:
        parsed = parse_parquet_url(url)
        dest = local_parquet_path(parsed["source_key"], parsed["source_dataset"], parsed["season_end_year"])
        ensure_local_file(url, dest, progress)
        return url

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(one, url) for url in urls]
        done = 0
        for future in as_completed(futures):
            future.result()
            done += 1
            if done % 50 == 0 or done == len(urls):
                print(f"local files {done}/{len(urls)}", flush=True)
    return load_progress()


def ensure_duckdb() -> dict[str, Any]:
    progress = load_progress()
    dest = STAGING / "nba.duckdb"
    record = ensure_local_file(DUCKDB_URL, dest, progress)
    return record


def ensure_metadata() -> dict[str, Any]:
    progress = load_progress()
    dest = STAGING / "metadata.json"
    return ensure_local_file(METADATA_URL, dest, progress)


def build_source_pin(github_commit: str, file_urls: list[str]) -> dict[str, Any]:
    progress = load_progress()
    metadata = progress["files"][METADATA_URL]
    duckdb = progress["files"][DUCKDB_URL]
    files = []
    for url in sorted(file_urls):
        item = progress["files"][url]
        parsed = parse_parquet_url(url)
        files.append({
            "url": url,
            "sha256": item["sha256"],
            "byte_size": item["byte_size"],
            "etag": item.get("etag"),
            "source_key": parsed["source_key"],
            "source_dataset": parsed["source_dataset"],
            "season_end_year": parsed["season_end_year"],
            "row_count": item.get("row_count"),
        })
    pin_bytes = canonical_pin_bytes(
        github_commit,
        metadata["sha256"],
        duckdb["sha256"],
        files,
    )
    revision = source_revision_id(pin_bytes)
    return {
        "source_revision": revision,
        "canonical_sha256": revision,
        "canonical_bytes": pin_bytes.decode("utf-8"),
        "github_commit": github_commit,
        "metadata_json_sha256": metadata["sha256"],
        "duckdb_sha256": duckdb["sha256"],
        "files": files,
    }


def gcs_list(prefix: str) -> dict[str, dict[str, Any]]:
    """Map object name -> size, md5, crc32c. Empty when the prefix is absent.

    ``gcloud storage objects list`` is not recursive. ``gcloud storage ls --recursive``
    is. Names are normalized to the object path without the bucket.
    """

    completed = subprocess.run(
        [gcloud_executable(), "storage", "ls", "--recursive", "--json", prefix],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).lower()
        if "matched no objects" in detail or "not found" in detail or "one url matched no objects" in detail:
            return {}
        raise RuntimeError(completed.stderr.strip()[-500:] or "gcloud ls failed")
    text = completed.stdout.strip()
    if not text:
        return {}
    payload = json.loads(text)
    found: dict[str, dict[str, Any]] = {}
    for item in payload:
        meta = item.get("metadata") or item
        name = meta.get("name")
        if not name:
            continue
        size = meta.get("size")
        found[name] = {
            "name": name,
            "size": int(size) if size is not None else None,
            "md5_hash": meta.get("md5Hash") or meta.get("md5_hash"),
            "crc32c_hash": meta.get("crc32c") or meta.get("crc32c_hash"),
        }
    return found


def _upload_new(local: Path, object_name: str, content_type: str) -> None:
    uri = gcs_uri(object_name)
    completed = subprocess.run(
        [
            gcloud_executable(),
            "storage",
            "cp",
            str(local),
            uri,
            f"--content-type={content_type}",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"Upload failed for {uri}: {completed.stderr.strip()[-500:]}")


def gcs_describe(object_name: str) -> dict[str, Any] | None:
    completed = subprocess.run(
        [
            gcloud_executable(),
            "storage",
            "objects",
            "describe",
            gcs_uri(object_name),
            "--format=json(name,size,md5Hash,crc32c)",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or "").lower()
        if "not found" in detail or "404" in detail:
            return None
        raise RuntimeError(completed.stderr.strip()[-500:] or "gcloud describe failed")
    payload = json.loads(completed.stdout)
    return {
        "name": payload.get("name"),
        "size": int(payload["size"]) if payload.get("size") is not None else None,
        "md5_hash": payload.get("md5_hash") or payload.get("md5Hash"),
        "crc32c_hash": payload.get("crc32c_hash") or payload.get("crc32c"),
    }


def upload_verified(
    local: Path,
    object_name: str,
    md5_b64: str,
    byte_size: int,
    content_type: str,
    existing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Upload when absent. Reuse an exact match. Refuse a different object."""

    decision = decide_upload(existing, byte_size, md5_b64)
    if decision == "refuse":
        raise UploadConflict(
            f"{gcs_uri(object_name)} already exists and does not match "
            f"size {byte_size} md5 {md5_b64}. Refusing to overwrite."
        )
    if decision == "upload":
        _upload_new(local, object_name, content_type)
        existing = gcs_describe(object_name)
        if decide_upload(existing, byte_size, md5_b64) != "reuse":
            raise UploadConflict(f"Uploaded {gcs_uri(object_name)} but GCS metadata did not match the local file.")
    assert existing is not None
    return {
        "object_name": object_name,
        "gcs_uri": gcs_uri(object_name),
        "byte_size": int(existing["size"]),
        "md5_hash": existing["md5_hash"],
        "crc32c_hash": existing.get("crc32c_hash"),
        "decision": "reuse" if decision == "reuse" else "upload",
    }


def upload_bulk(jobs: list[dict[str, Any]], existing_objects: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Upload absent objects in one recursive copy. Never replace a different object.

    ``--no-clobber`` skips names that already exist. A following listing must
    still show the expected MD5 and size. A mismatch raises and is not repaired
    by a second copy.
    """

    import shutil

    refused = []
    pending = []
    for job in jobs:
        decision = decide_upload(existing_objects.get(job["object_name"]), int(job["byte_size"]), job["md5_b64"])
        if decision == "refuse":
            refused.append(job["object_name"])
        elif decision == "upload":
            pending.append(job)
    if refused:
        raise UploadConflict(
            "Refusing to overwrite GCS objects whose size or MD5 does not match: "
            + ", ".join(refused[:10])
        )
    if pending:
        root = STAGING / "upload-tree"
        if root.exists():
            shutil.rmtree(root)
        for job in pending:
            dest = root / job["object_name"]
            dest.parent.mkdir(parents=True, exist_ok=True)
            if dest.exists():
                dest.unlink()
            os.link(job["local_path"], dest)
        top = "raw" if pending[0]["object_name"].startswith("raw/") else "curated"
        revision_token = pending[0]["object_name"].split("revision=", 1)[1].split("/", 1)[0]
        print(f"bulk upload {len(pending)} {top} objects", flush=True)
        # cp --recursive puts the source directory name inside the destination.
        # Source .../nba/revision=<id> becomes gs://bucket/<top>/nba/revision=<id>.
        completed = subprocess.run(
            [
                gcloud_executable(),
                "storage",
                "cp",
                "--recursive",
                "--no-clobber",
                str(root / top / "nba" / f"revision={revision_token}"),
                gcs_uri(f"{top}/nba"),
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        if completed.returncode != 0:
            detail = ((completed.stderr or "") + "\n" + (completed.stdout or "")).strip()
            print(f"gcloud cp exit {completed.returncode}: {detail[-500:]}", flush=True)
    revision_token = jobs[0]["object_name"].split("revision=", 1)[1].split("/", 1)[0]
    top = "raw" if jobs[0]["object_name"].startswith("raw/") else "curated"
    confirmed = gcs_list(gcs_uri(f"{top}/nba/revision={revision_token}/"))
    results = []
    for job in jobs:
        current = confirmed.get(job["object_name"])
        if decide_upload(current, int(job["byte_size"]), job["md5_b64"]) != "reuse":
            raise UploadConflict(f"{gcs_uri(job['object_name'])} is missing or does not match after upload.")
        assert current is not None
        results.append({
            "object_name": job["object_name"],
            "gcs_uri": gcs_uri(job["object_name"]),
            "byte_size": int(current["size"]),
            "md5_hash": current["md5_hash"],
            "crc32c_hash": current.get("crc32c_hash"),
            "decision": "reuse" if job["object_name"] in existing_objects else "upload",
            "job_id": job["job_id"],
        })
    return results


def upload_many(jobs: list[dict[str, Any]], existing_objects: dict[str, dict[str, Any]], workers: int = 6) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []

    def one(job: dict[str, Any]) -> dict[str, Any]:
        record = upload_verified(
            Path(job["local_path"]),
            job["object_name"],
            job["md5_b64"],
            int(job["byte_size"]),
            job.get("content_type", "application/vnd.apache.parquet"),
            existing_objects.get(job["object_name"]),
        )
        record["job_id"] = job["job_id"]
        return record

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(one, job) for job in jobs]
        done = 0
        for future in as_completed(futures):
            results.append(future.result())
            done += 1
            if done % 25 == 0 or done == len(jobs):
                print(f"gcs uploads {done}/{len(jobs)}", flush=True)
    return results


def github_commit() -> dict[str, Any]:
    dest = STAGING / "github_commit.json"
    if not dest.is_file():
        _curl_download("https://api.github.com/repos/llimllib/nba_data/commits/main", dest)
    payload = json.loads(dest.read_text(encoding="utf-8"))
    return {
        "sha": payload["sha"],
        "date": payload["commit"]["committer"]["date"],
        "message": payload["commit"]["message"].splitlines()[0],
    }


def inventory_urls_from_views(view_dir: Path) -> list[str]:
    import re

    urls: list[str] = []
    derived = {
        "player_season_stats_per_game.sql",
        "player_season_stats_per_36.sql",
        "player_season_stats_per_100.sql",
    }
    for path in sorted(view_dir.glob("*.sql")):
        if path.name in derived:
            continue
        found = re.findall(r"https://basketball-data\.billmill\.org/nba/[^']+/data\.parquet", path.read_text())
        for url in found:
            if url not in urls:
                urls.append(url)
    return urls
