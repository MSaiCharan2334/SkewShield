from skewshield.policies import choose_fanout, choose_fanout_refined, estimated_cost


def test_no_skew_choose_one():
    assert choose_fanout(100, 20, replication_weight=8000) == 1


def test_high_load_cheap_replication_can_split():
    assert choose_fanout(100000, 1, replication_weight=8000) in {2, 4, 8, 16}


def test_no_negative_load():
    try:
        estimated_cost(-1, 2, 4, 1)
        assert False, "Expected ValueError"
    except ValueError:
        pass


def test_zero_load_keeps_one():
    assert choose_fanout(0, 0) == 1


def test_refined_keeps_small_workload_unsalted():
    fanout, decision = choose_fanout_refined(409300, 1, 128, 128)
    assert fanout == 1
    assert decision["decision_reason"] == "hot_key_below_minimum_bytes"


def test_refined_can_salt_large_workload():
    fanout, decision = choose_fanout_refined(5_000_000, 1, 128, 128)
    assert fanout in {2, 4, 8, 16}
    assert decision["decision_reason"] == "salting_selected_by_proxy"


def test_refined_avoids_irrelevant_hot_key():
    fanout, decision = choose_fanout_refined(5_000_000, 0, 128, 128)
    assert fanout == 1
    assert decision["decision_reason"] == "no_matching_dimension_key"


def test_refined_penalizes_large_opposite_side():
    fanout, decision = choose_fanout_refined(5_000_000, 2_000_000, 128, 128)
    assert fanout == 1
    assert decision["decision_reason"] == "salting_not_cheaper_in_proxy"


def test_refined_rejects_invalid_input():
    import pytest
    with pytest.raises(ValueError):
        choose_fanout_refined(500, 1, 128, 128, candidates=(2, 4))
    with pytest.raises(ValueError):
        choose_fanout_refined(500, 1, float("nan"), 128)
