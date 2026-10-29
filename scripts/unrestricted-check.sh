#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Explicitly allow join-strategy conversions so they are reported instead of silently ignored.
for method in aqe static skewshield; do
  python -m skewshield.run run --data data/pilot --method "$method" --profile tuned_medium --strategy-mode unrestricted --trial 1
done
python -m skewshield.summarize --results results
