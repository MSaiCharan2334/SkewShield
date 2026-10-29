# SkewShield implementation roadmap and time budget

## 72-hour midpoint sprint (target October 25–26, 2026)

This is 2–3 calendar days, assuming five teammates can work in parallel and a Spark environment is available. Hours below are **person-hours summed across teammates**, not elapsed wall-clock hours.

| Work | Owner(s) | Team-hours target | Evidence |
|---|---|---:|---|
| Spark installation/version, shared repo, working pilot | A + E | 5–7 | `spark.version`, commands, reproducible run |
| Synthetic generator + data QA | B | 5–7 | Parquet and distribution audit |
| Default + two tuned AQE candidates | A + E | 8–12 | Benchmark JSON + executed plans |
| Plan classification/physical plan sanity | A | 4–6 | No unreported broadcast/shuffle hash |
| Static baseline and smoke correctness | D + B | 5–8 | Matching output signatures |
| Preliminary profiler/fanout pilot, if stable | C + D | 5–8 | Profiler overhead and sample output |
| Midpoint report, plots/screenshots, recording | All | 7–10 | Submission-ready narrative and evidence |
| Integration/failed-run buffer | All | 5–8 | Checked, reproducible results |

**Total target: 44–66 combined person-hours**, approximately 9–13 per student. More minimal but still honest: 30–40 hours for environment + synthetic data + AQE tuning/plan audit + report, with static/SkewShield stated as pending.

## Full project budget

| Workstream | Team person-hours |
|---|---:|
| Environment, repo and reproducibility | 8–12 |
| Synthetic generator and data audit | 12–18 |
| AQE tuning and physical plan verification | 18–28 |
| Tuned static-salting baseline | 10–16 |
| Hot-key profiler and sampling tests | 14–22 |
| Fanout policy, dataflow rewrite, correctness tests | 22–35 |
| Event-log parser, harness and metrics | 18–28 |
| Pilot + controlled and repeated experiments | 30–50 |
| Amazon Reviews and drift validation | 12–24 |
| Analysis, plots, report and demo/recording | 20–30 |
| Integration, debugging and contingency | 20–35 |
| **Overall** | **184–298 combined person-hours** |

Expected if the team works efficiently: around **220–250 person-hours** (44–50 hours per member, not counting external job waits). At 8–10 hours per member per week, budget roughly 5–7 calendar weeks for a trustworthy full evaluation. Heavy tests may run for hours unattended; do not confuse machine execution hours with hands-on labor.

## Milestone progression

- By Oct 25–26: midpoint evidence, not performance promises.
- Week after midpoint: profiler and selective salting pass small-data correctness; tune AQE systematically.
- Following 1–2 weeks: cost model and synthetic ablations; full-scale repeatable harness.
- By the late-November prototype checkpoint: repeated controlled and unrestricted comparisons, Amazon audit and initial real-data result.
- By Dec 8 working final-report date: freeze results, interpretation, limitations, clean repo and presentation.

## Risks

- Weak/invalid baseline: AQE tuned only by adjusting one setting.
- AQE changes join strategy silently: save/validate executed plans, do unrestricted sensitivity study.
- Dataset too small: benchmark measures overhead/noise, not skew; scale rows and payloads carefully.
- Spark caching/warm-up bias: randomize order; repeat; record input cache and executor settings.
- Fanout many-to-many correctness: complete explicit fixtures before claiming valid general join support.
- Delayed Amazon download or resource limits: keep synthetic benchmarks on critical path.
