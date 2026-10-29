"""Extract join strategy from Spark's *executed* AQE plan.

Spark often includes both 'Final Plan' and 'Initial Plan' text. Only the final
section counts when attributing outcomes. If finality is unknown, flag it.
"""
from __future__ import annotations
import re

JOIN_MARKERS = ("BroadcastHashJoin", "ShuffledHashJoin", "SortMergeJoin", "BroadcastNestedLoopJoin", "CartesianProduct")


def final_plan_section(plan: str) -> str:
    if "== Final Plan ==" in plan:
        return plan.split("== Final Plan ==", 1)[1].split("== Initial Plan ==", 1)[0]
    if "== Initial Plan ==" in plan:
        return plan.split("== Initial Plan ==", 1)[0]
    return plan


def audit_plan(plan: str) -> dict:
    section = final_plan_section(plan)
    found = [marker for marker in JOIN_MARKERS if re.search(r"\b" + marker + r"\b", section)]
    if len(found) == 1:
        strategy = found[0]
    elif len(found) > 1:
        strategy = "MIXED:" + ",".join(found)
    else:
        strategy = "UNKNOWN"
    final_flag = "isFinalPlan=true" in plan or "== Final Plan ==" in plan
    return {
        "join_strategy": strategy,
        "final_plan_confirmed": final_flag,
        "join_markers": found,
        "broadcast_present": "BroadcastHashJoin" in found or "BroadcastNestedLoopJoin" in found,
        "shuffled_hash_present": "ShuffledHashJoin" in found,
        "aqe_skew_split_visible": "AQEShuffleRead skewed" in section or "isSkew=true" in section or "skewed" in section.lower(),
    }
