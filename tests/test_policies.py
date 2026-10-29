from skewshield.policies import choose_fanout, estimated_cost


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
