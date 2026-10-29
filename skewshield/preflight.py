"""Step 1: confirm Spark installation, a real local join, and an inspectable AQE plan.

This is intentionally a functional smoke test, NEVER a performance benchmark.
Run: python -m skewshield.preflight
"""
from __future__ import annotations

import json
import platform
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path


def java_version() -> str:
    if not shutil.which("java"):
        raise RuntimeError("Java was not found on PATH. Install a supported JDK (17, 21, or 25).")
    result = subprocess.run(["java", "-version"], text=True, capture_output=True, timeout=15)
    message = (result.stderr or result.stdout).strip().splitlines()
    if result.returncode:
        raise RuntimeError("Java failed to run: " + " ".join(message[:2]))
    return message[0] if message else "Java available; version not reported"


def main() -> int:
    print("=== SkewShield Step 1: environment and Spark smoke test ===", flush=True)
    print("OS:", platform.platform(), flush=True)
    print("Python:", sys.version.split()[0], flush=True)
    try:
        java = java_version()
        print("Java:", java, flush=True)
        from pyspark.sql import functions as F
        from .plans import audit_plan
        from .spark_session import build_spark
    except (ImportError, RuntimeError) as exc:
        print("PREFLIGHT FAILED:", exc, file=sys.stderr)
        print("Install requirements from the repository root: python -m pip install -r requirements.txt", file=sys.stderr)
        return 1

    spark = None
    try:
        # The first run needs to prove Spark works and produces an inspectable plan.
        # Restricting broadcast is only to make the tiny join show a shuffle-join strategy.
        spark = build_spark("default", "controlled", Path("event-logs"), "local[2]", 4)
        spark.sparkContext.setLogLevel("ERROR")
        print("Spark:", spark.version, flush=True)
        left = spark.createDataFrame(
            [(1, "a"), (1, "b"), (2, "c"), (3, "d")],
            ["key", "review"],
        )
        right = spark.createDataFrame(
            [(1, "camera"), (2, "headphones"), (3, "keyboard")],
            ["key", "product"],
        )
        measured = left.join(right, on="key", how="inner").agg(
            F.count("*").alias("joined_rows"),
            F.countDistinct("review").alias("distinct_reviews"),
        )
        record = measured.collect()[0].asDict()
        executed_plan = measured._jdf.queryExecution().executedPlan().toString()
        audit = audit_plan(executed_plan)
        if record != {"joined_rows": 4, "distinct_reviews": 4}:
            raise AssertionError(f"Expected four matching review rows, got: {record}")
        if audit["join_strategy"] == "UNKNOWN":
            raise AssertionError("Join worked but no physical join strategy was recognized; inspect saved plan")
        Path("results").mkdir(exist_ok=True)
        (Path("results") / "preflight-executed-plan.txt").write_text(executed_plan)
        report = {
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "status": "PASS",
            "python_version": sys.version.split()[0],
            "java_version": java,
            "spark_version": spark.version,
            "master": "local[2]",
            "joined_rows": record["joined_rows"],
            "distinct_reviews": record["distinct_reviews"],
            "aqe_plan_audit": audit,
            "notes": "Functional smoke test only. Broadcast is disabled to expose a shuffle join; not performance evidence.",
        }
        (Path("results") / "preflight.json").write_text(json.dumps(report, indent=2))
        print("Joined rows: 4 (correct)", flush=True)
        print("Physical join strategy:", audit["join_strategy"], flush=True)
        print("AQE final plan confirmed:", audit["final_plan_confirmed"], flush=True)
        print("Saved: results/preflight.json and results/preflight-executed-plan.txt", flush=True)
        print("PREFLIGHT PASS", flush=True)
        return 0
    except Exception as exc:
        print("PREFLIGHT FAILED:", type(exc).__name__, str(exc), file=sys.stderr)
        print("Copy the error output into ChatGPT; don't proceed to benchmark until this passes.", file=sys.stderr)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
