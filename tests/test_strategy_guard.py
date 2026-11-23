from skewshield.strategy_guard import initial_plan_uses_broadcast_join


def test_detects_initial_broadcast_hash_join():
    plan = "AdaptiveSparkPlan isFinalPlan=false\n+- BroadcastHashJoin [key#1], [key#2], Inner, BuildRight, false"
    assert initial_plan_uses_broadcast_join(plan)


def test_does_not_misclassify_sort_merge_join():
    plan = "AdaptiveSparkPlan isFinalPlan=false\n+- SortMergeJoin [key#1], [key#2], Inner"
    assert not initial_plan_uses_broadcast_join(plan)


def test_does_not_treat_broadcast_exchange_alone_as_broadcast_join():
    plan = "AdaptiveSparkPlan isFinalPlan=false\n+- SortMergeJoin\n  +- BroadcastExchange"
    assert not initial_plan_uses_broadcast_join(plan)


from skewshield.strategy_guard import choose_preexecution_veto


_BROADCAST = "AdaptiveSparkPlan isFinalPlan=false\n+- BroadcastHashJoin"
_MERGE = "AdaptiveSparkPlan isFinalPlan=false\n+- SortMergeJoin"


def test_broadcast_veto_when_opted_in():
    assert choose_preexecution_veto(
        _BROADCAST, broadcast_aware=True, aqe_aware=True,
        adaptive_enabled=True, skew_split_enabled=True,
    ) == "initial_broadcast_join_veto"


def test_aqe_veto_when_enabled_and_initial_sort_merge():
    assert choose_preexecution_veto(
        _MERGE, broadcast_aware=False, aqe_aware=True,
        adaptive_enabled=True, skew_split_enabled=True,
    ) == "aqe_skew_split_configured_veto"


def test_aqe_veto_disabled_when_skew_splitting_off():
    assert choose_preexecution_veto(
        _MERGE, broadcast_aware=False, aqe_aware=True,
        adaptive_enabled=True, skew_split_enabled=False,
    ) is None


def test_aqe_veto_disabled_when_adaptive_off():
    assert choose_preexecution_veto(
        _MERGE, broadcast_aware=False, aqe_aware=True,
        adaptive_enabled=False, skew_split_enabled=True,
    ) is None


def test_aqe_veto_requires_opt_in():
    assert choose_preexecution_veto(
        _MERGE, broadcast_aware=False, aqe_aware=False,
        adaptive_enabled=True, skew_split_enabled=True,
    ) is None


def test_aqe_veto_does_not_treat_broadcast_as_sort_merge():
    assert choose_preexecution_veto(
        _BROADCAST, broadcast_aware=False, aqe_aware=True,
        adaptive_enabled=True, skew_split_enabled=True,
    ) is None
