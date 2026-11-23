"""Spark session construction. Crucially, event logging is enabled pre-start."""
import os
from pathlib import Path
from pyspark.sql import SparkSession

AQE_PROFILES = {
    "default": {"factor": "5", "threshold": "256MB", "advisory": "64MB", "partitions": "64"},
    "tuned_medium": {"factor": "3", "threshold": "16MB", "advisory": "8MB", "partitions": "64"},
    "tuned_aggressive": {"factor": "2", "threshold": "4MB", "advisory": "4MB", "partitions": "64"},
}


def build_spark(profile: str, strategy_mode: str, eventlog_directory: Path, master: str, partitions_override: int | None = None):
    if profile not in AQE_PROFILES:
        raise ValueError(f"Unknown AQE profile: {profile}")
    if strategy_mode not in ("controlled", "unrestricted"):
        raise ValueError("strategy_mode must be controlled or unrestricted")
    eventlog_directory.mkdir(parents=True, exist_ok=True)
    tuning = AQE_PROFILES[profile]
    skew_enabled = os.environ.get(
        "SKEWSHIELD_AQE_SKEW_ENABLED", "true"
    ).lower()
    if skew_enabled not in ("true", "false"):
        raise ValueError(
            "SKEWSHIELD_AQE_SKEW_ENABLED must be true or false"
        )
    builder = (SparkSession.builder.appName(f"SkewShield-{profile}-{strategy_mode}")
               .master(master)
               .config("spark.ui.enabled", "true")
               .config("spark.eventLog.enabled", "true")
               .config("spark.eventLog.compress", "false")
               .config("spark.eventLog.dir", eventlog_directory.resolve().as_uri())
               .config("spark.sql.adaptive.enabled", "true")
               .config("spark.sql.adaptive.skewJoin.enabled", skew_enabled)
               .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", tuning["factor"])
               .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", tuning["threshold"])
               .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", tuning["advisory"])
               .config("spark.sql.shuffle.partitions", str(partitions_override or int(tuning["partitions"])))
               .config("spark.sql.join.preferSortMergeJoin", "true"))
    if strategy_mode == "controlled":
        # Disable static AND adaptive broadcast and favor sort-merge. This is
        # a controlled shuffle-join study, not a production all-plans claim.
        builder = (builder.config("spark.sql.autoBroadcastJoinThreshold", "-1")
                   .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
                   .config("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "0"))
    return builder.getOrCreate()
