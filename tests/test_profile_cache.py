"""Regression checks for explicitly opted-in profiler-statistics reuse."""
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from skewshield.profile_cache import fingerprint_inputs, read_profile_cache, write_profile_cache


def test_cache_round_trip_and_metadata_invalidation():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        for name in ("reviews", "products"):
            (root / name).mkdir()
            (root / name / "part-00000.parquet").write_bytes(b"example-parquet-file-metadata")
        manifest = {"fact_rows": 100}
        params = {"sample_fraction": 0.01, "seed": 47}
        key = fingerprint_inputs(root, manifest, params)
        cache = root / "statistics.json"
        write_profile_cache(
            cache, key, {0: 4},
            {"candidate_estimates": {0: 41.0}, "profiler_stage_ms": {"fact_sample_top_ms": 10}},
        )
        fanouts, details = read_profile_cache(cache, key)
        assert fanouts == {0: 4}
        assert details["candidate_estimates"] == {"0": 41.0}
        assert "profiler_stage_ms" not in details
        assert details["cached_original_profiler_stage_ms"] == {"fact_sample_top_ms": 10}

        with pytest.raises(ValueError, match="does not match"):
            read_profile_cache(cache, fingerprint_inputs(root, manifest, {"sample_fraction": 0.002}))

        (root / "reviews" / "part-00000.parquet").write_bytes(b"different-size-content")
        assert fingerprint_inputs(root, manifest, params) != key


def test_requires_both_parquet_directories():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        (root / "reviews").mkdir()
        (root / "reviews" / "part-00000.parquet").write_bytes(b"x")
        with pytest.raises(FileNotFoundError, match="No Parquet"):
            fingerprint_inputs(root, {}, {})
