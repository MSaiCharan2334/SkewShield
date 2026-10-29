# SkewShield research starter — AMS 560

**SkewShield: Cost-Aware Selective Hot-Key Fanout for Skewed Spark Joins**<br>
Group 2, Fall 2026 · Prof. Zhenhua Liu · Stony Brook University

## What exists in this starter

- Synthetic Parquet review/product generator (deterministically skewed product key 0).
- Three benchmark methods: Spark AQE, manually salted hot key + AQE, and an **initial uncalibrated** sampled-profiler/cost-gated fanout prototype + AQE.
- Three **candidate** AQE profiles (one default-like, two more aggressive; **not proven tuned**).
- Physical execution plan capture after an action; join-family and AQE-finality flags.
- Controlled shuffle-join mode and unrestricted join-choice sensitivity mode.
- One common correctness signature (rows, checksum, payload length sum).
- Spark event logging; a per-stage exploratory task-metrics parser.
- Midpoint report template and precise professor-feedback evaluation requirements.

**These are starter implementations, not measured results.** The supplied PySpark scripts have not been executed on this build machine; the local environment lacked PySpark. Python source compiles and pure-Python unit tests passed. Perform a first real Spark smoke run and fix any environment/version differences before relying on data.

## STEP 01 — Start here (solo developer)

Follow [`docs/STEP_01_SETUP.md`](docs/STEP_01_SETUP.md). After installing prerequisites, run `python -m pytest -q` and `python -m skewshield.preflight`. The preflight writes the **real executed join plan** and basic environment proof to `results/`. Do not run benchmark comparisons until this passes.

## Prerequisites

- Python 3.11 or 3.12, Java supported by your pinned Spark runtime, and sufficient RAM/disk.
- Install `pyspark==4.2.0` or agree on and **pin an alternate version across all team machines**.
- Run the commands from the repository root. The sample `local[4]` configuration is for debugging, not a replacement for a reproducible cluster experiment.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
python -m skewshield.run generate --data data/pilot --rows 300000 --keys 5000 --hot-fraction 0.4
python -m skewshield.audit --data data/pilot  # verify actual hot-key fraction
python -m skewshield.run run --data data/pilot --method aqe --profile default --trial 1
python -m skewshield.run run --data data/pilot --method aqe --profile tuned_medium --trial 1
python -m skewshield.run run --data data/pilot --method aqe --profile tuned_aggressive --trial 1
python -m skewshield.run run --data data/pilot --method static --profile tuned_medium --static-fanout 4 --trial 1
python -m skewshield.run run --data data/pilot --method skewshield --profile tuned_medium --trial 1
python -m skewshield.summarize --results results
python -m skewshield.events --eventlogs event-logs --output results/event-stages.csv
```

Shortcut: `bash scripts/quickstart.sh` performs generation and five benchmark runs. To report physical join conversion rather than controlling it away, run `bash scripts/unrestricted-check.sh` **after** generating the data.

**If the pilot completes too quickly** (seconds) and the tasks show little skew, increase row count, payload width or skew, reduce shuffle partitions with care, and preserve realistic workload scales for later evaluation. Small examples establish plumbing and correctness; they cannot establish performance superiority.

## Understanding the outputs

- `data/pilot/manifest.json` and `audit.json`: generation parameters and actual measured hot-key distribution.
- `results/*.json`: method, runtime (includes profiling), signature, AQE knobs, fanouts, join-plan flags.
- `results/*executed-plan.txt`: query plan from the DataFrame that actually executed the aggregate. Check `isFinalPlan=true`, actual join strategy, skew markers, and shuffle partitioning.
- `event-logs/`: Spark History Server inputs from all apps.
- `results/event-stages.csv`: **all task stages**; correlate with SQL executions before attributing a specific stage to the join.

## Research claims not yet supported

- No speedup, scalability, optimality or low-overhead claims until fair repeated runs complete.
- Default AQE is not sufficient; these two example AQE tuning profiles do **not** automatically constitute a 'carefully tuned' AQE baseline.
- Disabling broadcast in the controlled study is explicitly artificial; unrestricted experiments must show how normal Spark would execute the query.
- The initial fanout cost is row-count-based, not row-width-aware; must be calibrated and tested.

See `docs/PROFESSOR_FEEDBACK_PROTOCOL.md`, `docs/TEAM_PLAN.md` and `docs/MIDPOINT_REPORT_TEMPLATE.md`.
