# Required controls (based on Prof. Liu's 4.8/5 proposal feedback)

## Concern 1: tuned AQE baseline

- **Never call Spark's defaults the only AQE comparator.** Pilot default, tuned_medium, tuned_aggressive and optionally shuffle partition count, under the same budget used for static and proposed policies.
- Spark skewed-partition classification requires BOTH a relative skew factor and an absolute byte threshold; making only the relative factor small does not always trigger AQE skew splitting.
- The supplied candidate settings are **examples, not optimized values**. Choose the best configuration on a tuning subset/workload, then evaluate that choice on separate repeated held-out runs. Do not cherry-pick the fastest single observed time.
- Save exact configs, initial/executed plans, seed, row count, resources, Spark version, methods, repeats, and every failed run.
- For a scientific final report, include equal tuning effort/budgets across methods, run-order controls, and median/IQR.

## Concern 2: join-strategy changes

- Primary experiment **controlled**: disable both ordinary and AQE broadcast thresholds; discourage adaptive shuffled hash conversion; preserve other AQE skew optimizations. These settings do not replace checking the actual physical plan.
- Secondary experiment **unrestricted**: allow Spark to choose its joins. Report every broadcast or shuffled-hash conversion; explain that the fastest plan may not be a shuffle join and might make SkewShield irrelevant.
- Save query execution plans **after action** and require `isFinalPlan=true` (or equivalent confirmed final marker) before trusting join-strategy attribution.
- Main comparisons must be interpreted together with actual plan types. A change from SortMergeJoin to BroadcastHashJoin can explain improvement without any fanout benefit.
- If the optimizer picks a different plan in one run, report it; do not erase that run or silently add an optimizer hint.
- Do not interpret a missing `skewed` marker as proof AQE did nothing: verify the Spark UI/SQL stages, plan, and partition statistics.

## Important scope warnings

- The pilot synthetic product table contains one row per product and may be so small that broadcast is best for real workloads. **Controlled shuffle joins are mechanism research, not claims of production superiority.** Plan a larger opposite-side workload for full evaluation.
- The sample profiler uses a row-count cost proxy with a hand-chosen replication weight. It is a prototype heuristic, **not** an experimentally calibrated predictor.
- The event-log parser reports each *stage* (including profiler stages) and does not automatically identify which tasks belong exclusively to the target SQL join. Correlate stages and SQL execution IDs in Spark UI before making join-specific claims.
- Benchmark time includes input reads, policy profiling (where applicable), salted rewrite, physical join and the same output aggregation. Generated data itself is materialized before all timed runs and is excluded equally.
- Output signature (`rows`, `checksum`, `payload_length_sum`) is an inexpensive correctness smoke test, not a proof of row-by-row equality. Add full result equality tests on tiny many-to-many and null-key fixtures for the full project.

References:
- https://spark.apache.org/docs/4.2.0/sql-performance-tuning.html
- https://spark.apache.org/docs/4.2.0/monitoring.html
