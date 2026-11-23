"""Opt-in reuse of profiler outputs for repeated joins on unchanged inputs.

The cache is populated only by real profiling; it never infers hot keys from
synthetic-data generator settings. This is NOT a cold-start optimization.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path

CACHE_VERSION = 1
PROFILER_REVISION = "profile_keys-sample-topk-seed47-v1"


def fingerprint_inputs(data_path: Path, manifest: dict, parameters: dict) -> str:
    """Fingerprint current Parquet file metadata plus all profiler settings.

    Size and nanosecond modification time are a pragmatic freshness check,
    not a cryptographic hash of Parquet contents.
    """
    data_path = data_path.resolve()
    parquet_files = []
    for subdir in ("reviews", "products"):
        directory = data_path / subdir
        files = sorted(p for p in directory.rglob("*.parquet") if p.is_file())
        if not files:
            raise FileNotFoundError(f"No Parquet data files found under {directory}")
        for file in files:
            info = file.stat()
            parquet_files.append({
                "path": str(file.relative_to(data_path)),
                "bytes": info.st_size,
                "mtime_ns": info.st_mtime_ns,
            })
    identity = {
        "cache_version": CACHE_VERSION,
        "profiler_revision": PROFILER_REVISION,
        "data_directory": str(data_path),
        "manifest": manifest,
        "parameters": parameters,
        "parquet_files": parquet_files,
    }
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def read_profile_cache(path: Path, fingerprint: str) -> tuple[dict[int, int], dict]:
    record = json.loads(path.read_text(encoding="utf-8"))
    if record.get("version") != CACHE_VERSION or record.get("fingerprint") != fingerprint:
        raise ValueError(
            f"Profile cache at {path} does not match the current inputs/settings. "
            "Choose a different --profile-cache path or remove the stale cache explicitly."
        )
    if not isinstance(record.get("fanouts"), dict) or not isinstance(record.get("details"), dict):
        raise ValueError(f"Malformed profile cache: {path}")
    fanouts = {int(k): int(v) for k, v in record["fanouts"].items()}
    details = dict(record["details"])
    # Never present old profiling timings as work performed in the cache-hit run.
    previous_stages = details.pop("profiler_stage_ms", None)
    if previous_stages is not None:
        details["cached_original_profiler_stage_ms"] = previous_stages
    return fanouts, details


def write_profile_cache(path: Path, fingerprint: str, fanouts: dict[int, int], details: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "version": CACHE_VERSION,
        "fingerprint": fingerprint,
        "fanouts": {str(k): v for k, v in fanouts.items()},
        "details": details,
    }
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent,
            prefix=path.name + ".", suffix=".tmp", delete=False,
        ) as handle:
            temporary_path = Path(handle.name)
            json.dump(record, handle, indent=2)
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
