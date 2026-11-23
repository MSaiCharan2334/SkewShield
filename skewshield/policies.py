"""Pure, independently testable fanout policy helpers.

WARNING: The cost proxy is an uncalibrated hypothesis, not a runtime predictor.
"""
from __future__ import annotations
import math

CANDIDATE_FANOUTS = (1, 2, 4, 8, 16)


def estimated_cost(large_rows: float, small_rows: float, fanout: int, replication_weight: float) -> float:
    if large_rows < 0 or small_rows < 0 or fanout < 1 or replication_weight < 0:
        raise ValueError("Invalid load/fanout/weight")
    return large_rows / fanout + replication_weight * (fanout - 1) * small_rows


def choose_fanout(large_rows: float, small_rows: float, replication_weight: float = 8000.0,
                  candidates: tuple[int, ...] = CANDIDATE_FANOUTS,
                  minimum_gain_fraction: float = 0.05) -> int:
    """Choose cheapest candidate only if savings exceed a configurable guardrail."""
    if not candidates or 1 not in candidates or not 0 <= minimum_gain_fraction < 1:
        raise ValueError("Candidates must contain 1; gain guardrail must be in [0,1)")
    costs = {f: estimated_cost(large_rows, small_rows, f, replication_weight) for f in candidates}
    f_best = min(costs, key=lambda f: (costs[f], f))
    baseline = costs[1]
    if baseline <= 0 or (baseline - costs[f_best]) / baseline < minimum_gain_fraction:
        return 1
    return f_best


def choose_fanout_refined(
    large_rows: float, small_rows: float, fact_row_bytes: float, dim_row_bytes: float,
    *, candidates: tuple[int, ...] = CANDIDATE_FANOUTS,
    min_hot_bytes: float = 128 * 1024 * 1024,
    fixed_overhead_bytes: float = 64 * 1024 * 1024,
    extra_bucket_overhead_bytes: float = 8 * 1024 * 1024,
    replication_weight: float = 1.0,
    minimum_gain_fraction: float = 0.10,
) -> tuple[int, dict]:
    """Choose a conservative fanout using an *uncalibrated* byte-equivalent proxy.

    Do not interpret proxy values as measured shuffle bytes or runtime. Fixed and
    per-bucket penalties are hypotheses to calibrate on *separate* training runs.
    """
    values = (large_rows, small_rows, fact_row_bytes, dim_row_bytes, min_hot_bytes,
              fixed_overhead_bytes, extra_bucket_overhead_bytes, replication_weight,
              minimum_gain_fraction)
    if any(not math.isfinite(float(v)) for v in values):
        raise ValueError("Policy inputs must be finite")
    if (large_rows < 0 or small_rows < 0 or fact_row_bytes <= 0 or dim_row_bytes <= 0
            or min_hot_bytes < 0 or fixed_overhead_bytes < 0
            or extra_bucket_overhead_bytes < 0 or replication_weight < 0
            or not 0 <= minimum_gain_fraction < 1):
        raise ValueError("Invalid policy input")
    if (not candidates or 1 not in candidates
            or len(set(candidates)) != len(candidates)
            or any(type(f) is not int or f < 1 for f in candidates)):
        raise ValueError("Candidates must be unique positive integers containing 1")

    hot_bytes = large_rows * fact_row_bytes
    matched_dim_bytes = small_rows * dim_row_bytes
    costs = {}
    for f in candidates:
        costs[f] = (hot_bytes if f == 1 else
                    hot_bytes / f + replication_weight * (f - 1) * matched_dim_bytes
                    + fixed_overhead_bytes + (f - 1) * extra_bucket_overhead_bytes)
    best = min(costs, key=lambda f: (costs[f], f))
    gain = ((costs[1] - costs[best]) / costs[1]) if costs[1] > 0 else 0.0

    if small_rows == 0:
        selected, reason = 1, "no_matching_dimension_key"
    elif hot_bytes < min_hot_bytes:
        selected, reason = 1, "hot_key_below_minimum_bytes"
    elif best == 1:
        selected, reason = 1, "salting_not_cheaper_in_proxy"
    elif gain < minimum_gain_fraction:
        selected, reason = 1, "estimated_gain_below_guardrail"
    else:
        selected, reason = best, "salting_selected_by_proxy"

    return selected, {
        "decision_reason": reason,
        "estimated_hot_payload_bytes": round(hot_bytes),
        "matched_dimension_payload_bytes": round(matched_dim_bytes),
        "proxy_cost_by_fanout": {str(f): round(costs[f]) for f in sorted(costs)},
        "unconstrained_best_fanout": best,
        "proxy_relative_gain": round(gain, 6),
        "warning": "Byte-equivalent cost proxy: not calibrated to runtime or shuffle bytes.",
    }
