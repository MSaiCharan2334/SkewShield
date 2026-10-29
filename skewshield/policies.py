"""Pure, independently testable fanout policy helpers.

WARNING: The cost proxy is an uncalibrated hypothesis, not a runtime predictor.
"""
from __future__ import annotations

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
