"""Three algorithms sharing the same materialized inputs and output oracle."""
from __future__ import annotations
from pyspark.sql import functions as F
from .policies import choose_fanout


def profile_keys(left, right, left_rows: int, sample_fraction: float, min_hot_fraction: float,
                 replication_weight: float, max_hot_keys: int, seed: int = 47):
    if not 0 < sample_fraction <= 1 or not 0 < min_hot_fraction < 1:
        raise ValueError("Invalid sampling or hot-key threshold")
    sample = left.sample(withReplacement=False, fraction=sample_fraction, seed=seed)
    top = (sample.groupBy("key").count().orderBy(F.desc("count"))
           .limit(max_hot_keys).collect())
    estimates = {int(row["key"]): int(row["count"]) / sample_fraction for row in top
                 if int(row["count"]) / sample_fraction >= left_rows * min_hot_fraction}
    if not estimates:
        return {}, {"candidate_estimates": {}, "opposite_side_counts": {}}
    counts = (right.filter(F.col("key").isin(list(estimates)))
              .groupBy("key").count().collect())
    small_counts = {int(r["key"]): int(r["count"]) for r in counts}
    fanouts = {key: choose_fanout(load, small_counts.get(key, 0), replication_weight)
               for key, load in estimates.items()}
    return {k: f for k, f in fanouts.items() if f > 1}, {
        "candidate_estimates": estimates, "opposite_side_counts": small_counts,
        "all_policy_fanouts": fanouts, "sample_fraction": sample_fraction,
        "min_hot_fraction": min_hot_fraction, "replication_weight": replication_weight,
        "warning": "Row-count cost heuristic is not calibrated to actual runtime or row width."}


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
