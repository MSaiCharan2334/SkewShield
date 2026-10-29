# SkewShield — Midpoint Progress Report / Recording Outline

**Team:** A Sai Charan Movva · B Naga Ratan Kumar Veerla · C Pardhasaradhi Kancharlapalli · D Venkata Naga Sai Karthik Chithirala · E Suresh Srinivas Ramesh<br>
**Course:** AMS 560 Big Data Systems, Algorithms and Networks<br>
**Professor:** Zhenhua Liu<br>
**Submission deadline:** Verify course announcement; team expects a deadline around October 25–26, 2026.

> Important: this is an editable reporting outline, **not** a results-filled report. Replace evidence placeholders only with real, reproduced measurements.

## 1. Objective and professor feedback

SkewShield explores when cost-aware per-key salting before a Spark shuffle join improves execution relative to Spark AQE and tuned static salting **after charging profiler/replication overhead**.

Proposal score: **4.8/5 (96%)**. Professor requested (1) tuned AQE, not default thresholds alone; and (2) control or document broadcast/shuffled-hash changes in executed physical plans.

## 2. What has actually been implemented

- [ ] Spark environment and version recorded: `...`
- [ ] Synthetic data generated and materialized: `...` rows, `...` keys, actual skew audit `...`
- [ ] Default AQE benchmark executed: `...`
- [ ] At least two tuned AQE configurations executed: `...`
- [ ] Executed physical plans archived; strategy and final-plan status verified: `...`
- [ ] Static-salting benchmark executed: `...`
- [ ] Initial SkewShield policy prototype executed: `...` (if achieved)
- [ ] Correctness checks between methods: `...`
- [ ] Event logs and timing tables saved: `...`

## 3. Preliminary comparison table

| Method | AQE tuning profile | Runtime median / trials | Executed join | Correctness signature | Profiling overhead |
|---|---|---|---|---|---|
| Default AQE | Default | Pending run | Pending inspection | Pending | N/A |
| Tuned AQE | ... | Pending run | Pending inspection | Pending | N/A |
| Static + tuned AQE | ... | Pending run | Pending inspection | Pending | N/A |
| SkewShield + tuned AQE | ... | Pending run | Pending inspection | Pending | Pending |

**Do not report speedup unless runs, plans and matching workloads are verified.**

## 4. Explain the plan audit

- Controlled shuffle-join run: broadcast thresholds negative; max shuffled-hash map threshold zero; verify actual join family.
- Unrestricted run: capture whether the optimizer selects broadcast/shuffled hash instead; do not attribute such a change solely to salting.
- Attach two executed-plan excerpts/screenshots and identify *why* differences occur.

## 5. Results interpretation and limitations

- Which AQE profile was fastest on tuning runs? `...`
- Was the initial plan finally executed? `...`
- Was there measurable skew in stage durations/shuffle partitions? `...`
- Were profile, salting and replication costs included? `...`
- What remains unimplemented or unverified? `...`

## 6. Next steps for full project

1. Complete calibrated hot-key profiler and sampling-accuracy study.
2. Complete selective per-key policy, correctness and cost-model ablation.
3. Run a held-out AQE-tuning benchmark and fair repeated methods comparison.
4. Test real Amazon Reviews 2023 data and workload drift.
5. Produce final event-log plots, break-even analysis, repository and report.

## Short recording idea (5–7 minutes if permitted)

A: problem, novelty, feedback (60s) · B: synthetic data and skew audit (60s) · C: AQE settings/tuning (75s) · D: salting/prototype and correctness (75s) · E: executed plans, metrics, schedule (90s). Adapt to professor's actual recording instructions.
