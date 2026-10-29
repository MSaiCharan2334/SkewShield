# STEP 01 — Local Spark setup and first join

**Goal:** Verify a functioning Python + Java + Spark environment, correctness of a tiny inner join, and capture the final AQE execution plan. **Do not interpret the smoke test as a benchmark or speedup.**

## macOS / Linux commands

1. Extract the project zip and open Terminal inside `skewshield-starter`.
2. Check existing installations:

```bash
python3 --version
java -version
```

3. Apache Spark 4.2.0 supports Python 3.10+ and Java 17, 21, or 25. If Java is missing or unsupported, install a compatible JDK first. Choose Python 3.11 or 3.12 if available, or another supported Python version.
4. Install isolated dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

5. Verify Python-only logic and actual local Spark:

```bash
python -m pytest -q
python -m skewshield.preflight
```

**Expected:** eight pure-Python tests passing (or more if tests are added), `Joined rows: 4 (correct)`, a physical join strategy such as `SortMergeJoin`, and `PREFLIGHT PASS`. For Spark versions that differ from the pinned one, a changed join strategy may be valid but must be recorded.

Two machine-generated files appear:

- `results/preflight.json` — Java, Python, Spark versions; AQE plan information and correctness.
- `results/preflight-executed-plan.txt` — actual executed physical plan. This is essential for the professor's feedback about join strategy attribution.

## If it fails

- `java: command not found`: install JDK 17 or 21 and confirm `java -version` works.
- `No module named pyspark`: activate your venv and reinstall requirements.
- Spark fails to bind to the hostname: post the exact error output; fix based on your operating system instead of guessing.
- Spark returns `UNKNOWN` plan: inspect `executedPlan`, Spark version, and parser before proceeding.

## Milestone to report

Copy the output of `python -m skewshield.preflight` into ChatGPT. The next step is **STEP 02: generate 300,000 skewed review records and run the first AQE baseline**. The pilot is for plumbing; final measurements need controlled experimental scale and repeated executions.
