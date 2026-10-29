"""Summarize benchmark JSON files; alert on signature or join-strategy mismatch.

This is not a statistical evaluation. Repeat runs and handle variance separately.
"""
from __future__ import annotations
import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--results", default="results")
    args=p.parse_args()
    files=list(Path(args.results).glob("*.json"))
    if not files:
        raise SystemExit("No results/*.json found. Run benchmarks first.")
    rows=[json.loads(f.read_text()) for f in files]
    by_group=defaultdict(list)
    for item in rows:
        key=(item["method"], item["aqe_profile"], item["strategy_mode"])
        by_group[key].append(item)
    print("Method | Profile | Mode | Runs | Median (s) | Join plan(s) | Warnings")
    print("---|---|---|---:|---:|---|---")
    for (method,profile,mode),group in sorted(by_group.items()):
        joins={str(g["plan_audit"]["join_strategy"]) for g in group}
        final_flags=[g["plan_audit"]["final_plan_confirmed"] for g in group]
        warnings=[]
        if any(not flag for flag in final_flags): warnings.append("AQE final plan NOT VERIFIED")
        if len(joins)>1 or "UNKNOWN" in joins: warnings.append("JOIN STRATEGY UNSTABLE")
        sigs={json.dumps(g["signature"],sort_keys=True) for g in rows if g["strategy_mode"]==mode}
        if len(sigs)>1: warnings.append("CORRECTNESS SIGNATURE MISMATCH")
        t=median(g["elapsed_ms"] for g in group)/1000
        print(f"{method}|{profile}|{mode}|{len(group)}|{t:.3f}|{','.join(sorted(joins))}|{'; '.join(warnings) or '—'}")
    print("\nDO NOT infer method superiority without paired workloads, plan checks, and repetitions.")

if __name__=="__main__": main()
