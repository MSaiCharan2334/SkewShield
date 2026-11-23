"""Three algorithms sharing the same materialized inputs and output oracle."""
from __future__ import annotations
import time
from pyspark.sql import functions as F
from .policies import choose_fanout, choose_fanout_refined


def profile_keys(left, right, left_rows: int, sample_fraction: float, min_hot_fraction: float,
                 replication_weight: float, max_hot_keys: int, seed: int = 47, *,
                 policy: str = "legacy", fact_row_bytes: float = 128,
                 dim_row_bytes: float = 128, min_hot_bytes: float = 128 * 1024 * 1024,
                 fixed_overhead_bytes: float = 64 * 1024 * 1024,
                 extra_bucket_overhead_bytes: float = 8 * 1024 * 1024,
                 minimum_gain_fraction: float = 0.10):
    if policy not in ("legacy", "refined"):
        raise ValueError("Unknown policy mode")
    if not 0 < sample_fraction <= 1 or not 0 < min_hot_fraction < 1:
        raise ValueError("Invalid sampling or hot-key threshold")
    t_fact = time.perf_counter()
    sample = left.sample(withReplacement=False, fraction=sample_fraction, seed=seed)
    top = (sample.groupBy("key").count().orderBy(F.desc("count"))
           .limit(max_hot_keys).collect())
    stage_ms = {"fact_sample_top_ms": round((time.perf_counter() - t_fact) * 1000, 1),
                "dimension_lookup_ms": 0.0}
    estimates = {int(row["key"]): int(row["count"]) / sample_fraction for row in top
                 if int(row["count"]) / sample_fraction >= left_rows * min_hot_fraction}
    if not estimates:
        details = {"candidate_estimates": {}, "opposite_side_counts": {},
                   "profiler_stage_ms": stage_ms}
        if policy == "refined":
            details.update({"policy_mode": "refined", "all_policy_fanouts": {},
                            "decisions": {}, "sample_fraction": sample_fraction,
                            "warning": "Byte-equivalent proxy is uncalibrated."})
        return {}, details
    t_dimension = time.perf_counter()
    counts = (right.filter(F.col("key").isin(list(estimates)))
              .groupBy("key").count().collect())
    stage_ms["dimension_lookup_ms"] = round((time.perf_counter() - t_dimension) * 1000, 1)
    small_counts = {int(r["key"]): int(r["count"]) for r in counts}
    if policy == "legacy":
        fanouts = {key: choose_fanout(load, small_counts.get(key, 0), replication_weight)
                   for key, load in estimates.items()}
        return {k: f for k, f in fanouts.items() if f > 1}, {
            "candidate_estimates": estimates, "opposite_side_counts": small_counts,
            "profiler_stage_ms": stage_ms,
            "all_policy_fanouts": fanouts, "sample_fraction": sample_fraction,
            "min_hot_fraction": min_hot_fraction, "replication_weight": replication_weight,
            "warning": "Row-count cost heuristic is not calibrated to actual runtime or row width."}

    decisions = {}
    fanouts = {}
    for key, load in estimates.items():
        fanout, decision = choose_fanout_refined(
            load, small_counts.get(key, 0), fact_row_bytes, dim_row_bytes,
            min_hot_bytes=min_hot_bytes, fixed_overhead_bytes=fixed_overhead_bytes,
            extra_bucket_overhead_bytes=extra_bucket_overhead_bytes,
            replication_weight=1.0, minimum_gain_fraction=minimum_gain_fraction,
        )
        fanouts[key] = fanout
        decisions[key] = decision
    return {k: f for k, f in fanouts.items() if f > 1}, {
        "policy_mode": "refined", "candidate_estimates": estimates,
        "profiler_stage_ms": stage_ms,
        "opposite_side_counts": small_counts, "all_policy_fanouts": fanouts,
        "decisions": decisions, "sample_fraction": sample_fraction,
        "min_hot_fraction": min_hot_fraction,
        "fact_row_bytes_proxy": fact_row_bytes,
        "dim_row_bytes_proxy": dim_row_bytes,
        "min_hot_bytes": min_hot_bytes,
        "fixed_overhead_bytes_equiv": fixed_overhead_bytes,
        "extra_bucket_overhead_bytes_equiv": extra_bucket_overhead_bytes,
        "minimum_gain_fraction": minimum_gain_fraction,
        "warning": "Byte-equivalent cost proxy is not calibrated to actual runtime or shuffle bytes."}


def selective_salted_join(left, right, fanouts: dict[int, int]):
    """Keep unmatched/cold keys at salt=0. Supports one or multiple hot keys."""
    if fanouts:
        entries = []
        for key, factor in sorted(fanouts.items()):
            if factor < 1:
                raise ValueError("fanout must be positive")
            entries.extend([F.lit(int(key)).cast("long"), F.lit(int(factor))])
        fanout_expr = F.create_map(*entries)
        left_factor = F.coalesce(F.element_at(fanout_expr, F.col("key")), F.lit(1))
        right_factor = F.coalesce(F.element_at(fanout_expr, F.col("key")), F.lit(1))
    else:
        left_factor = F.lit(1)
        right_factor = F.lit(1)
    salted_left = (left.withColumn("_f", left_factor)
                   .withColumn("_salt", F.pmod(F.xxhash64(F.col("review_id")), F.col("_f")))
                   .drop("_f"))
    salted_right = (right.withColumn("_f", right_factor)
                    .withColumn("_salt", F.explode(F.sequence(F.lit(0), F.col("_f")-F.lit(1))))
                    .drop("_f"))
    return salted_left.join(salted_right, on=["key", "_salt"], how="inner").drop("_salt")


def standard_join(left, right):
    return left.join(right, on="key", how="inner")


def output_signature(df):
    """Force both payloads and join to contribute; count() alone can prune columns."""
    return (df.agg(F.count("*").alias("output_rows"),
                   F.sum(F.pmod(F.xxhash64("review_id", "product_name"), F.lit(1000003))).alias("checksum"),
                   F.sum(F.length("fact_payload") + F.length("dim_payload")).alias("payload_length_sum"))
            .collect()[0].asDict())
