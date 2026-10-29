from skewshield.plans import audit_plan


def test_prefer_final_plan_section():
    plan = "AdaptiveSparkPlan isFinalPlan=true\n== Final Plan ==\nSortMergeJoin\n== Initial Plan ==\nBroadcastHashJoin"
    assert audit_plan(plan)["join_strategy"] == "SortMergeJoin"
    assert audit_plan(plan)["final_plan_confirmed"]


def test_unknown_is_flagged():
    result = audit_plan("AdaptiveSparkPlan isFinalPlan=false\nScan parquet")
    assert result["join_strategy"] == "UNKNOWN"
    assert not result["final_plan_confirmed"]


def test_broadcast_detected():
    result = audit_plan("AdaptiveSparkPlan isFinalPlan=true\n+- BroadcastHashJoin")
    assert result["broadcast_present"]
