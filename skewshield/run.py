"""CLI runner for generator and one timed benchmark run.

Each `run` call launches one app, records entire job latency including profiling,
and writes config, result signature, and executed plan. No invented performance claims.
"""
from __future__ import annotations
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from .generate import generate
from .joins import standard_join, selective_salted_join, profile_keys, output_signature
from .plans import audit_plan
from .spark_session import AQE_PROFILES, build_spark


def make_parser():
    p = argparse.ArgumentParser(description="SkewShield research starter")
    sub = p.add_subparsers(dest="command", required=True)
    g = sub.add_parser("generate")
    g.add_argument("--data", default="data/pilot")
    g.add_argument("--rows", type=int, default=300000)
    g.add_argument("--keys", type=int, default=5000)
    g.add_argument("--hot-fraction", type=float, default=0.4)
    g.add_argument("--fact-payload-bytes", type=int, default=128)
    g.add_argument("--dimension-payload-bytes", type=int, default=128)
    g.add_argument("--overwrite", action="store_true")
    r = sub.add_parser("run")
    r.add_argument("--data", default="data/pilot")
    r.add_argument("--results", default="results")
    r.add_argument("--method", choices=["aqe", "static", "skewshield"], required=True)
    r.add_argument("--profile", choices=list(AQE_PROFILES), default="default")
    r.add_argument("--strategy-mode", choices=["controlled", "unrestricted"], default="controlled")
    r.add_argument("--static-hot-key", type=int, default=0)
    r.add_argument("--static-fanout", type=int, default=4)
    r.add_argument("--sample-fraction", type=float, default=0.01)
    r.add_argument("--hot-threshold", type=float, default=0.05)
    r.add_argument("--replication-weight", type=float, default=8000)
    r.add_argument("--max-hot-keys", type=int, default=16)
    r.add_argument("--partitions", type=int, default=None)
    r.add_argument("--trial", type=int, default=1)
    p.add_argument("--master", default="local[4]", help="Spark master; default local[4]")
    p.add_argument("--eventlogs", default="event-logs")
    return p


def main():
    args = make_parser().parse_args()
    spark = build_spark("default" if args.command == "generate" else args.profile,
                        "controlled" if args.command == "generate" else args.strategy_mode,
                        Path(args.eventlogs), args.master,
                        None if args.command == "generate" else args.partitions)
    try:
        spark.sparkContext.setLogLevel("WARN")
        if args.command == "generate":
            print(json.dumps(generate(spark, Path(args.data), args.rows, args.keys, args.hot_fraction,
                                      args.fact_payload_bytes, args.dimension_payload_bytes, args.overwrite), indent=2))
            return
        data = Path(args.data)
        manifest = json.loads((data / "manifest.json").read_text())
        result_dir = Path(args.results)
        result_dir.mkdir(parents=True, exist_ok=True)
        run_name = (f"{args.method}-{args.profile}-{args.strategy_mode}-"
                    f"p{args.partitions or AQE_PROFILES[args.profile]['partitions']}-trial{args.trial}-"
                    f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}")
        # Capture the full time from loading the inputs through profiling and action.
        start = time.perf_counter()
        left = spark.read.parquet(str(data / "reviews"))
        right = spark.read.parquet(str(data / "products"))
        fanouts = {}
        details = {}
        profile_ms = 0
        if args.method == "static":
            fanouts = {args.static_hot_key: args.static_fanout}
        elif args.method == "skewshield":
            t_profile = time.perf_counter()
            fanouts, details = profile_keys(left, right, manifest["fact_rows"], args.sample_fraction,
                                           args.hot_threshold, args.replication_weight, args.max_hot_keys)
            profile_ms = (time.perf_counter() - t_profile) * 1000
        joined = standard_join(left, right) if args.method == "aqe" else selective_salted_join(left, right, fanouts)
        # Collect the aggregate via this DataFrame; inspect this executed plan *after* the action.
        # output_signature is defined on the joined df, so derive the aggregate here for plan tracking.
        from pyspark.sql import functions as F
        measured = joined.agg(
            F.count("*").alias("output_rows"),
            F.sum(F.pmod(F.xxhash64("review_id", "product_name"), F.lit(1000003))).alias("checksum"),
            F.sum(F.length("fact_payload") + F.length("dim_payload")).alias("payload_length_sum"))
        initial_plan = measured._jdf.queryExecution().executedPlan().toString()
        signature = measured.collect()[0].asDict()
        elapsed_ms = (time.perf_counter() - start) * 1000
        executed_plan = measured._jdf.queryExecution().executedPlan().toString()
        audit = audit_plan(executed_plan)
        current_conf = dict(spark.sparkContext.getConf().getAll())
        runtime_keys = [
            "spark.sql.adaptive.enabled", "spark.sql.adaptive.skewJoin.enabled",
            "spark.sql.adaptive.skewJoin.skewedPartitionFactor",
            "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
            "spark.sql.adaptive.advisoryPartitionSizeInBytes", "spark.sql.shuffle.partitions",
            "spark.sql.autoBroadcastJoinThreshold", "spark.sql.adaptive.autoBroadcastJoinThreshold",
            "spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold", "spark.sql.join.preferSortMergeJoin"
        ]
        conf = {k: spark.conf.get(k) for k in runtime_keys}
        result = {"run": run_name, "method": args.method, "aqe_profile": args.profile,
                  "strategy_mode": args.strategy_mode, "trial": args.trial,
                  "started_at_utc": datetime.now(timezone.utc).isoformat(),
                  "spark_version": spark.version, "spark_app_id": spark.sparkContext.applicationId,
                  "master": args.master, "data_manifest": manifest,
                  "elapsed_ms": round(elapsed_ms, 1), "profile_ms": round(profile_ms, 1),
                  "signature": signature, "hot_fanouts": fanouts, "profiler_details": details,
                  "plan_audit": audit, "spark_sql_config": conf,
                  "caution": ("Join strategy comparisons require plan audit. Controlled mode disables "
                              "broadcast and discourages shuffled hash; actual executed plan is authoritative. "
                              "Aggregate signature reads payloads, but performance is workload-specific.")}
        (result_dir / (run_name + ".json")).write_text(json.dumps(result, indent=2))
        (result_dir / (run_name + ".initial-plan.txt")).write_text(initial_plan)
        (result_dir / (run_name + ".executed-plan.txt")).write_text(executed_plan)
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
