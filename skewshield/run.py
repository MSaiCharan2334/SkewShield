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
from .profile_cache import fingerprint_inputs, read_profile_cache, write_profile_cache
from .strategy_guard import (
    initial_plan_uses_broadcast_join, initial_plan_uses_sort_merge_join,
    choose_preexecution_veto,
)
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
    r.add_argument("--policy", choices=["legacy", "refined"], default="legacy")
    r.add_argument("--broadcast-aware", action="store_true",
                   help="Experimental V4 guard: in unrestricted refined SkewShield, skip profiling "
                        "and salting when the initial standard-join plan is BroadcastHashJoin")
    r.add_argument("--aqe-aware", action="store_true",
                   help="Experimental V4 guard: with native AQE skew splitting configured "
                        "and an initial SortMergeJoin, prefer the standard join without "
                        "profiling or salting; not a runtime predictor")
    r.add_argument("--profile-cache", default=None,
                   help="Optional JSON file for reusing profiler statistics on identical data/settings; "
                        "first run profiles normally and creates it, later runs reuse it")
    r.add_argument("--min-hot-mb", type=float, default=128.0,
                   help="Refined policy: minimum hot-key payload MiB to consider salting")
    r.add_argument("--salt-fixed-penalty-mb", type=float, default=64.0,
                   help="Refined policy: uncalibrated fixed byte-equivalent penalty in MiB")
    r.add_argument("--salt-bucket-penalty-mb", type=float, default=8.0,
                   help="Refined policy: uncalibrated per-extra-bucket penalty in MiB")
    r.add_argument("--min-policy-gain", type=float, default=0.10,
                   help="Refined policy: minimum proxy gain fraction")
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
        if args.profile_cache and args.method != "skewshield":
            raise ValueError("--profile-cache is supported only with --method skewshield")
        if args.broadcast_aware and (args.method != "skewshield" or args.policy != "refined"
                                     or args.strategy_mode != "unrestricted"):
            raise ValueError("--broadcast-aware requires --method skewshield "
                             "--policy refined --strategy-mode unrestricted")
        if args.aqe_aware and (args.method != "skewshield" or args.policy != "refined"
                               or args.strategy_mode != "unrestricted"):
            raise ValueError("--aqe-aware requires --method skewshield "
                             "--policy refined --strategy-mode unrestricted")
        data = Path(args.data)
        manifest = json.loads((data / "manifest.json").read_text())
        result_dir = Path(args.results)
        result_dir.mkdir(parents=True, exist_ok=True)
        if args.broadcast_aware and args.aqe_aware:
            method_tag = "skewshield-refined-v4-broadcast-aqe-guard"
        elif args.broadcast_aware:
            method_tag = "skewshield-refined-v4-guard"
        elif args.aqe_aware:
            method_tag = "skewshield-refined-v4-aqe-guard"
        elif args.method == "skewshield" and args.policy == "refined":
            method_tag = "skewshield-refined"
        else:
            method_tag = args.method
        run_name = (f"{method_tag}-{args.profile}-{args.strategy_mode}-"
                    f"p{args.partitions or AQE_PROFILES[args.profile]['partitions']}-trial{args.trial}-"
                    f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}")
        # Capture the full time from loading the inputs through profiling and action.
        start = time.perf_counter()
        left = spark.read.parquet(str(data / "reviews"))
        right = spark.read.parquet(str(data / "products"))
        fanouts = {}
        details = {}
        profile_ms = 0
        cache_info = {"status": "disabled"}
        guard_plan = None
        strategy_guard = {
            "enabled": bool(args.broadcast_aware or args.aqe_aware),
            "broadcast_aware": bool(args.broadcast_aware),
            "aqe_aware": bool(args.aqe_aware),
        }
        if args.broadcast_aware or args.aqe_aware:
            # Read the standard join's initial plan without triggering a Spark
            # action. Native AQE may still choose a different final plan.
            t_guard = time.perf_counter()
            guard_plan = standard_join(left, right)._jdf.queryExecution().executedPlan().toString()
            adaptive_enabled = spark.conf.get("spark.sql.adaptive.enabled").lower() == "true"
            skew_split_enabled = spark.conf.get("spark.sql.adaptive.skewJoin.enabled").lower() == "true"
            veto_reason = choose_preexecution_veto(
                guard_plan,
                broadcast_aware=args.broadcast_aware,
                aqe_aware=args.aqe_aware,
                adaptive_enabled=adaptive_enabled,
                skew_split_enabled=skew_split_enabled,
            )
            strategy_guard.update({
                "initial_standard_join_broadcast": initial_plan_uses_broadcast_join(guard_plan),
                "initial_standard_join_sort_merge": initial_plan_uses_sort_merge_join(guard_plan),
                "aqe_adaptive_configured": adaptive_enabled,
                "aqe_skew_split_configured": skew_split_enabled,
                "planning_ms": round((time.perf_counter() - t_guard) * 1000, 1),
                "decision": "bypass_profiler_and_salting" if veto_reason else "profile_normally",
                "decision_reason": veto_reason or "no_guard_veto",
                "caution": ("AQE skew splitting being configured does not prove it will execute "
                            "or outperform salting. Initial plan is not the final AQE plan."),
            })
        if args.method == "static":
            fanouts = {args.static_hot_key: args.static_fanout}
        elif args.method == "skewshield" and strategy_guard.get("decision") == "bypass_profiler_and_salting":
            # A veto skips every profiling/cache action and uses standard_join.
            reason = strategy_guard["decision_reason"]
            details = {
                "policy_mode": "refined", "decision_reason": reason,
                "warning": ("Experimental initial-plan/configuration guard. "
                            "No observed runtime improvement is implied."),
            }
            cache_info = {"status": ("bypassed_broadcast_guard" if
                                     reason == "initial_broadcast_join_veto" else
                                     "bypassed_aqe_guard")}
        elif args.method == "skewshield":
            t_profile = time.perf_counter()
            cache_path = Path(args.profile_cache) if args.profile_cache else None
            fingerprint = None
            if cache_path is not None:
                # Include every setting that could influence the cached output.
                cache_parameters = {
                    "policy": args.policy, "sample_fraction": args.sample_fraction,
                    "min_hot_fraction": args.hot_threshold,
                    "replication_weight": args.replication_weight,
                    "max_hot_keys": args.max_hot_keys, "seed": 47,
                    "fact_row_bytes": manifest["fact_payload_bytes"],
                    "dim_row_bytes": manifest["dimension_payload_bytes"],
                    "min_hot_mb": args.min_hot_mb,
                    "salt_fixed_penalty_mb": args.salt_fixed_penalty_mb,
                    "salt_bucket_penalty_mb": args.salt_bucket_penalty_mb,
                    "min_policy_gain": args.min_policy_gain,
                }
                fingerprint = fingerprint_inputs(data, manifest, cache_parameters)
            if cache_path is not None and cache_path.exists():
                fanouts, details = read_profile_cache(cache_path, fingerprint)
                cache_info = {"status": "hit", "file": str(cache_path)}
            else:
                fanouts, details = profile_keys(
                    left, right, manifest["fact_rows"], args.sample_fraction,
                    args.hot_threshold, args.replication_weight, args.max_hot_keys,
                    policy=args.policy,
                    fact_row_bytes=manifest["fact_payload_bytes"],
                    dim_row_bytes=manifest["dimension_payload_bytes"],
                    min_hot_bytes=args.min_hot_mb * 1024 * 1024,
                    fixed_overhead_bytes=args.salt_fixed_penalty_mb * 1024 * 1024,
                    extra_bucket_overhead_bytes=args.salt_bucket_penalty_mb * 1024 * 1024,
                    minimum_gain_fraction=args.min_policy_gain,
                )
                if cache_path is not None:
                    write_profile_cache(cache_path, fingerprint, fanouts, details)
                    cache_info = {"status": "miss_created", "file": str(cache_path)}
            profile_ms = (time.perf_counter() - t_profile) * 1000
        # A refined no-salt decision must avoid *all* salting transformations.
        use_standard = (args.method == "aqe" or
                        (args.method == "skewshield" and args.policy == "refined" and not fanouts))
        joined = (standard_join(left, right) if use_standard
                  else selective_salted_join(left, right, fanouts))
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
                  "profile_cache": cache_info, "strategy_guard": strategy_guard,
                  "signature": signature, "hot_fanouts": fanouts, "profiler_details": details,
                  "policy_mode": args.policy if args.method == "skewshield" else None,
                  "plan_audit": audit, "spark_sql_config": conf,
                  "caution": ("Join strategy comparisons require plan audit. Controlled mode disables "
                              "broadcast and discourages shuffled hash; actual executed plan is authoritative. "
                              "Aggregate signature reads payloads, but performance is workload-specific.")}
        (result_dir / (run_name + ".json")).write_text(json.dumps(result, indent=2))
        (result_dir / (run_name + ".initial-plan.txt")).write_text(initial_plan)
        if guard_plan is not None:
            (result_dir / (run_name + ".guard-plan.txt")).write_text(guard_plan)
        (result_dir / (run_name + ".executed-plan.txt")).write_text(executed_plan)
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
