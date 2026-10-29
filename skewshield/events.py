"""Read uncompressed Spark event logs and summarize task metrics by stage.

Important: stages may belong to profiler or other actions. This is diagnostic
per-stage evidence, NOT automatic attribution to one SQL join execution.
"""
from __future__ import annotations
import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


def pct(values: list[float], q: float) -> float:
    v = sorted(values)
    if not v:
        return 0.0
    pos = (len(v)-1) * q
    low = int(pos)
    high = min(low+1, len(v)-1)
    return v[low] + (v[high]-v[low])*(pos-low)


def summarize_one_file(path: Path) -> list[dict]:
    stages = defaultdict(list)
    with path.open("r", encoding="utf-8", errors="replace") as source:
        for line in source:
            try:
                item = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
            if item.get("Event") != "SparkListenerTaskEnd":
                continue
            reason = item.get("Task End Reason", {})
            if isinstance(reason, dict) and reason.get("Reason") not in ("Success", None):
                continue
            info = item.get("Task Info", {})
            metrics = item.get("Task Metrics", {})
            if not info or not metrics:
                continue
            duration = info.get("Finish Time",0)-info.get("Launch Time",0)
            if duration < 0:
                continue
            read = metrics.get("Shuffle Read Metrics", {})
            write = metrics.get("Shuffle Write Metrics", {})
            stages[(item.get("Stage ID"), item.get("Stage Attempt ID",0))].append({
                "duration_ms": duration,
                "shuffle_read_bytes": read.get("Remote Bytes Read",0) + read.get("Local Bytes Read",0),
                "shuffle_write_bytes": write.get("Shuffle Bytes Written",0),
                "memory_spill_bytes": metrics.get("Memory Bytes Spilled",0),
                "disk_spill_bytes": metrics.get("Disk Bytes Spilled",0),
            })
    out=[]
    for (stage, attempt), tasks in sorted(stages.items(), key=lambda kv: str(kv[0])):
        times=[t["duration_ms"] for t in tasks]
        out.append({"eventlog": str(path), "stage_id": stage, "attempt": attempt,
                    "task_count": len(tasks), "task_p50_ms": round(median(times),2),
                    "task_p95_ms": round(pct(times,.95),2), "task_max_ms": max(times),
                    "shuffle_read_bytes": sum(t["shuffle_read_bytes"] for t in tasks),
                    "shuffle_write_bytes": sum(t["shuffle_write_bytes"] for t in tasks),
                    "memory_spill_bytes": sum(t["memory_spill_bytes"] for t in tasks),
                    "disk_spill_bytes": sum(t["disk_spill_bytes"] for t in tasks)})
    return out


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--eventlogs", default="event-logs")
    parser.add_argument("--output",default="results/event-stages.csv")
    args=parser.parse_args()
    base=Path(args.eventlogs)
    files=[p for p in base.rglob("*") if p.is_file() and not p.name.startswith(".")]
    rows=[]
    for file in files:
        rows.extend(summarize_one_file(file))
    if not rows:
        raise SystemExit("No parseable task events. Check Spark event logging and file compression.")
    output=Path(args.output)
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open("w",newline="") as fp:
        w=csv.DictWriter(fp,fieldnames=list(rows[0]))
        w.writeheader();w.writerows(rows)
    print(f"Saved {len(rows)} per-stage summaries to {output}")
    print("Caution: stages include profiling and nonjoin actions; map stage IDs to SQL executions before any join-specific claim.")

if __name__=="__main__":main()
