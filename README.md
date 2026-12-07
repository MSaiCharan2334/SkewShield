# SkewShield — cost-aware selective hot-key fanout for Spark joins

AMS 560 Big Data Systems · Fall 2026 · Group 2 · Stony Brook University · Prof. Zhenhua Liu

## 1. Repository and frozen version

Repository: <https://github.com/MSaiCharan2334/SkewShield>.
Audited core implementation: [`a869a63a805fbe87276afd66428f469e24188b7e`](https://github.com/MSaiCharan2334/SkewShield/commit/a869a63a805fbe87276afd66428f469e24188b7e). The final documentation/evidence release is [v1.0.2](https://github.com/MSaiCharan2334/SkewShield/tree/v1.0.2). The final evidence is `skewshield_final_evidence.zip` at the repository root; `scripts/reproduce_report.py` regenerates the report statistics. Historical starter README inside the evidence ZIP is preserved for provenance, not current instructions.

**Completed:** synthetic generator, Amazon All Beauty preparation, legacy and refined policies, selective salted inner join, profile caching, optional plan guards, baseline comparisons, output-signature checks, event-log diagnostics, and drift test. This is a DataFrame-level prototype, not a Spark-core extension. No claim of universal speedup or calibrated runtime prediction.

## 2. Architecture and execution path

| File | Responsibility |
|---|---|
| `skewshield/run.py` | CLI, read manifests/Parquet, optional plan veto, cache lookup/profiling, method selection, measured aggregate, JSON and plan output |
| `skewshield/spark_session.py` | AQE profiles, controlled/unrestricted strategy, event logging; environment switch for native skew splitting |
| `skewshield/generate.py`, `audit.py` | Deterministic synthetic inputs; exact distribution audit |
| `scripts/prepare_amazon.py` | Real-data projection, base-36 ASIN key conversion, source-count checks, independent reference signature |
| `skewshield/joins.py` | Sampled top-k profiling, opposite-side counts, standard and selective salted joins |
| `skewshield/policies.py` | Legacy row-based and refined payload-byte-equivalent cost gate, candidate fanouts 1/2/4/8/16 |
| `skewshield/profile_cache.py` | Fingerprint inputs/settings, reject stale profile, atomic write, preserve original profiling times separately |
| `skewshield/strategy_guard.py` | Optional initial broadcast or configured-AQE sort-merge veto |
| `skewshield/plans.py`, `events.py`, `summarize.py` | Plan audit, per-stage event metrics, exploratory summaries |
| `tests/` | Policy, cache, guard, plan and event-parser unit tests |

Inputs are `manifest.json`, `reviews/` and `products/` under the data directory. The left input holds `key`, `review_id`, `fact_payload`; right holds `key`, `product_name`, `dim_payload`. `run.py` starts timing before Parquet reads and stops after collecting the shared aggregate signature (not Spark JVM startup, generation or result serialization). AQE uses a standard inner join. Static salting uses a supplied key and fanout. SkewShield samples the left with seed 47 (default 1%), estimates counts for up to 16 candidates above a 5% fraction, counts matching right keys, then evaluates fanout. For refined policy, H = estimated left rows × fact payload bytes and D = matching right rows × dimension payload bytes. C(1)=H; C(f>1)=H/f+(f−1)D+64 MiB+(f−1)8 MiB (defaults). Reject no-match keys, H below 128 MiB, or estimated savings below 10%. These are proxy costs, not measured runtime or shuffle bytes. Legacy uses rows/f + replication_weight × (f−1) × matching rows. Fact rows receive one hash salt, right rows are copied to each salt, cold keys use zero. A refined empty decision uses the standard join directly.

Cache hits reuse profile and fanouts only with matching version, absolute data path, manifest, settings, Parquet paths/sizes/mtimes. This metadata fingerprint is not a content checksum. A mismatch fails explicitly; use a new cache path for changed data. The two opt-in guards skip profiling and salting if the initial plan is broadcast or if it is sort-merge with AQE and native skew splitting configured. They do not predict actual runtime or guarantee native splitting occurs. Guards require refined/unrestricted mode.

## 3. Environment and dependencies

Recorded local environment: macOS ARM64, Python 3.14.4, OpenJDK 17.0.21, PySpark 4.2.0, `local[4]`, 64 shuffle partitions (preflight uses `local[2]`, 4 partitions). Benchmark hardware: Apple MacBook Air (Mac16,12), Apple M4 chip with 10 CPU cores (4 performance and 6 efficiency), and 16 GB RAM. Hardware specifications were confirmed on the original benchmark host during final submission verification. Per-run resource telemetry was not recorded. Use the recorded versions for closest reproduction. `requirements.txt` pins PySpark and bounds pytest; it is not a full lockfile. Run on a host with adequate memory/disk for Parquet and Spark logs. No cluster-wide conclusions.

```bash
git clone https://github.com/MSaiCharan2334/SkewShield.git
cd SkewShield
git checkout v1.0.2
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
java -version
python -m pytest -q
python -m skewshield.preflight
```

The source snapshot passed 24 unit tests on independent inspection; the archived Spark preflight passed on the original host. The unit tests are not an end-to-end Spark integration test. The full benchmark matrix was not rerun during documentation preparation.

## 4. Reproduction procedure

### A. Reproduce report tables from archived evidence (no Spark required)

```bash
python scripts/reproduce_report.py --evidence skewshield_final_evidence.zip
```

The script de-duplicates by run ID, checks signatures within 10 workload definitions and Amazon reference signature, then computes medians, min/max, profile time, and peak task metrics where available. It selects Phase 4 development/holdout and interleaved ablation folders, Phase 3 controlled skew and cache folders, and Phase 5 Amazon/drift folders. Peak task = maximum successful task duration across stages associated with the final recorded SQL execution of each app, then median across trials. It is not an isolated join operator duration. The archived JSONs cover 193 unique successful records, while the derived application/SQL maps cover 176. Raw logs and actual executed-plan text are not included in the evidence ZIP; the JSON plan audits and derived CSVs are available. `report_metrics.txt` is the generated reference output. Do not use the historical consolidated all-runs CSV as the complete data set.

### B. Rerun benchmark workloads (fresh inputs, fresh cache files)

Run from the repository root in a Bash shell (execute `bash` first if using Zsh). Keep Sections 4B and 4C in the same Bash session because Section 4C reuses the functions and variables defined below. The following Bash functions preserve the CLI options. These commands reconstruct the key configurations; exact old execution order and machine state are not fully archived. Do not overwrite archived results. Cache filenames below must be new for the initial run; use a new reproduction directory on repeated invocations. A new Spark process is launched for each run. Data generation is untimed.

```bash
set -e
R=results/reproduction
mkdir -p "$R"
run() { python -m skewshield.run run --profile tuned_aggressive --partitions 64 "$@"; }
gen() { python -m skewshield.run generate --data "$1" --rows "$2" --keys "$3" --hot-fraction "$4"; }
export SKEWSHIELD_AQE_SKEW_ENABLED=true
# Controlled 5M skew sweep, 5K dimension keys; 3 trials per method.
for skew in 0.1 0.4 0.7; do
  D=data/repro_5m_${skew}; gen "$D" 5000000 5000 "$skew"
  for t in 1 2 3; do
    run --data "$D" --results "$R/sweep/$skew/aqe" --method aqe --trial "$t"
    run --data "$D" --results "$R/sweep/$skew/refined" --method skewshield --policy refined --trial "$t"
    for f in 4 8 16; do
      run --data "$D" --results "$R/sweep/$skew/static$f" --method static --static-fanout "$f" --trial "$t"
    done
  done
  for t in 1 2 3 4; do
    run --data "$D" --results "$R/cache/$skew" --method skewshield --policy refined --profile-cache "$R/cache/$skew/stats.json" --trial "$t"
  done
done
# Development and holdout: large dimension, unrestricted, native skew splitting off.
export SKEWSHIELD_AQE_SKEW_ENABLED=false
for spec in 'dev 5000000 0.7' 'holdout 3000000 0.5'; do
  set -- $spec; name=$1; D=data/repro_$name; gen "$D" "$2" 2000000 "$3"
  python -m skewshield.audit --data "$D"
  cache="$R/$name/stats.json"
  guard=(); if [ "$name" = holdout ]; then guard=(--broadcast-aware --aqe-aware); fi
  run --data "$D" --results "$R/$name/cold" --method skewshield --policy refined --strategy-mode unrestricted --profile-cache "$cache" "${guard[@]}" --trial 0
  for t in 1 2 3 4; do
    run --data "$D" --results "$R/$name/aqe" --method aqe --strategy-mode unrestricted --trial "$t"
    run --data "$D" --results "$R/$name/skewshield" --method skewshield --policy refined --strategy-mode unrestricted --profile-cache "$cache" "${guard[@]}" --trial "$t"
  done
done
# Native AQE skew splitting ablation, same 5M/70%/2M input.
for t in 1 2 3 4; do
  for flag in true false; do
    export SKEWSHIELD_AQE_SKEW_ENABLED=$flag
    run --data data/repro_dev --results "$R/ablation/$flag/aqe" --method aqe --strategy-mode unrestricted --trial "$t"
    run --data data/repro_dev --results "$R/ablation/$flag/static" --method static --static-fanout 8 --strategy-mode unrestricted --trial "$t"
  done
done
unset SKEWSHIELD_AQE_SKEW_ENABLED
```

To reproduce earlier scale tests, use the same generator with `(rows,keys,skew) = (300000,5000,.4), (1000000,5000,.4), (3000000,5000,.4)`, 128-byte payload defaults, controlled mode and 64 partitions. Candidate AQE profiles are `default` (factor 5, threshold 256MB, advisory 64MB), `tuned_medium` (3,16MB,8MB), `tuned_aggressive` (2,4MB,4MB); names denote candidates, not globally optimal tuning. For legacy policy use `--policy legacy`; for sampling sensitivity use `--sample-fraction 0.005` and `0.01`. For static use `--static-hot-key 0 --static-fanout 2/4/8/16` (one numeric value per run). Use actual per-run JSON configs and policy details for historical variations. Controlled disables static and adaptive broadcast; unrestricted permits Spark's normal strategy choice. Audit actual final plans before comparing.

### C. Amazon All Beauty (natural skew)

Download the two pinned Parquet files (approximately 199 MB combined) from the upstream dataset, respecting its terms. No raw data is distributed here.

```bash
mkdir -p data/amazon/raw
BASE=https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/cc1738074a1806e611755be24d10d9a7ee0926c4
curl -fL "$BASE/raw_review_All_Beauty/full-00000-of-00001.parquet" -o data/amazon/raw/reviews.parquet
curl -fL "$BASE/raw_meta_All_Beauty/full-00000-of-00001.parquet" -o data/amazon/raw/products.parquet
python scripts/prepare_amazon.py
D=data/amazon/all_beauty_prepared
export SKEWSHIELD_AQE_SKEW_ENABLED=true
for t in 1 2 3; do
  run --data "$D" --results "$R/amazon/aqe" --method aqe --strategy-mode unrestricted --trial "$t"
  run --data "$D" --results "$R/amazon/static_f4" --method static --static-hot-key 1117798004521642 --static-fanout 4 --strategy-mode unrestricted --trial "$t"
  run --data "$D" --results "$R/amazon/refined_v2" --method skewshield --policy refined --strategy-mode unrestricted --trial "$t"
  run --data "$D" --results "$R/amazon/guarded_v4" --method skewshield --policy refined --strategy-mode unrestricted --broadcast-aware --aqe-aware --trial "$t"
done
```

Preparation refuses to overwrite an existing prepared directory. Expected: 701,528 review rows, 112,590 unique metadata keys, 112,565 reviewed keys, top key 1,962 reviews (0.2797%). Reference signature: `(701528, 351080756057, 566373568)` in order rows, checksum, payload length sum.

### D. Drift and event diagnostics

Use `data/repro_holdout` as workload A. Create B by swapping fact keys 0 and 1 while leaving products unchanged; retain rows and change manifest hot key to 1. The included `scripts/reproduce_drift.py` performs a fresh equivalent experiment and expects a stale-cache rejection, then reprofiles with a new cache. It is a documentation-stage reproduction helper, not the original experimental runner. Run:

```bash
python scripts/reproduce_drift.py --source data/repro_holdout --output data/repro_drift --results results/reproduction/drift
python -m skewshield.events --eventlogs event-logs --output results/reproduction/event-stages.csv
```

The events parser outputs all successful task stage metrics; use SQL execution IDs and stage mapping before attributing peak metrics to a measured query. The repository does not currently contain the original ad hoc SQL mapping extraction script; the archived derived mappings suffice to reproduce reported peak-task tables with `reproduce_report.py`. New raw event logs would need equivalent SQL-to-stage mapping for a new peak-task study. `summarize.py` is exploratory and should only be run on a homogeneous dataset/config directory, not a mixed experiment tree.

## 5. Verification, ownership and limitations

**Project ownership — Group 2:** Sai Charan Movva, Naga Ratan Kumar Veerla, Pardhasaradhi Kancharlapalli, V. N. S. Karthik Chithirala, and Suresh Srinivas Ramesh.

Project-level contributions include the SkewShield prototype, reproducible benchmark suite, comparative experimental evaluation, and research documentation and reproducibility package.

AI assistance was used for research organization, code and documentation assistance, and report drafting. The authors are responsible for validation and conclusions.

Correctness: every successful run matches its workload's signature; all Amazon runs match the independently prepared reference. A count, modular hash sum and payload length sum are a practical regression oracle, not a proof against every possible collision. The salting rewrite preserves non-null equijoin pairs by assigning one left salt and making one right copy at that salt for each matching right row. 185 final SortMergeJoin plans and 8 BroadcastHashJoin plans recorded. The cached development result (4 trials each, native AQE skew splitting disabled) reduces median runtime 12.01% and peak task 64.97%; holdout reduces peak 32.88% but runtime is 0.25% higher. Enabled native AQE wins the interleaved ablation. Amazon guard returns close to native runtime; no significant speedup established. Drift rejects stale cache but provides no reliable speed claim (single observations). Full cold-start superiority, calibrated costs, strong natural-skew validation, multi-hot-key and high replication sweeps, cluster-scale results and automatic optimal AQE tuning remain unestablished.

For submission verification, check the frozen release, run the unit tests and report reproduction script, and confirm instructor access to the public repository. Raw data, event logs, and generated results stay excluded by `.gitignore`. Keep original evidence immutable. The final report is intended to be uploaded separately as PDF; code is hosted in GitHub.
