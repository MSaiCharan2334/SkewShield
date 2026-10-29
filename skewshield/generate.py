"""Generate materialized inputs once; never charge generation to join benchmarks."""
from __future__ import annotations
import json
from pathlib import Path
from pyspark.sql import functions as F


def generate(spark, data_dir: Path, rows: int, keys: int, hot_fraction: float,
             fact_payload_bytes: int, dimension_payload_bytes: int, overwrite: bool):
    if rows < 1 or keys < 2 or not 0 <= hot_fraction <= 1:
        raise ValueError("Require rows>=1, keys>=2, hot_fraction within [0,1]")
    if fact_payload_bytes < 0 or dimension_payload_bytes < 0:
        raise ValueError("Payload lengths must be nonnegative")
    data_dir.mkdir(parents=True, exist_ok=True)
    manifest = data_dir / "manifest.json"
    if manifest.exists() and not overwrite:
        raise FileExistsError(f"{manifest} exists. Supply --overwrite to regenerate.")
    fact = (spark.range(rows)
            .withColumnRenamed("id", "review_id")
            .withColumn("key", F.when(
                F.pmod(F.xxhash64(F.col("review_id")), F.lit(1000000)) < F.lit(int(hot_fraction*1000000)),
                F.lit(0)
            ).otherwise(F.lit(1) + F.pmod(F.xxhash64(F.col("review_id"), F.lit(12345)), F.lit(keys - 1))))
            .withColumn("fact_payload", F.repeat(F.lit("R"), fact_payload_bytes)))
    dimension = (spark.range(keys).withColumnRenamed("id", "key")
                 .withColumn("product_name", F.concat(F.lit("product_"), F.col("key")))
                 .withColumn("dim_payload", F.repeat(F.lit("M"), dimension_payload_bytes)))
    fact.write.mode("overwrite" if overwrite else "error").parquet(str(data_dir / "reviews"))
    dimension.write.mode("overwrite" if overwrite else "error").parquet(str(data_dir / "products"))
    details = {"fact_rows": rows, "distinct_keys": keys, "requested_hot_fraction": hot_fraction,
               "hot_key": 0, "fact_payload_bytes": fact_payload_bytes,
               "dimension_payload_bytes": dimension_payload_bytes,
               "dataset_type": "synthetic; product dimension has one row per key",
               "notice": "Requested skew rate is probabilistic/deterministic-hash approximated."}
    manifest.write_text(json.dumps(details, indent=2))
    return details
