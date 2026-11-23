"""Conservative pre-execution join-strategy guardrails.

The initial physical plan is a planning signal, not a guarantee of the final
Adaptive Query Execution strategy. This module never performs a Spark action.
"""
from __future__ import annotations


def initial_plan_uses_broadcast_join(plan: str) -> bool:
    """Recognize a broadcast join in Spark's pre-execution physical plan.

    The SkewShield workload is an inner equi-join, so BroadcastHashJoin is
    the relevant broadcast marker. This deliberately does not infer
    broadcastability from Parquet byte sizes or synthetic manifest settings.
    """
    return "BroadcastHashJoin" in plan


def initial_plan_uses_sort_merge_join(plan: str) -> bool:
    """Detect SortMergeJoin without treating unrelated exchange nodes as a join."""
    return "SortMergeJoin" in plan


def choose_preexecution_veto(
    plan: str, *, broadcast_aware: bool, aqe_aware: bool,
    adaptive_enabled: bool, skew_split_enabled: bool,
) -> str | None:
    """Return an optional conservative veto reason, never a predicted speedup.

    The AQE veto is deliberately opt-in: configured AQE skew splitting does
    NOT prove that a skew split will happen or that native AQE is faster.
    """
    if broadcast_aware and initial_plan_uses_broadcast_join(plan):
        return "initial_broadcast_join_veto"
    if (aqe_aware and adaptive_enabled and skew_split_enabled
            and initial_plan_uses_sort_merge_join(plan)):
        return "aqe_skew_split_configured_veto"
    return None
