#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python -m skewshield.run generate --data data/pilot --rows 300000 --keys 5000 --hot-fraction 0.4
python -m skewshield.audit --data data/pilot
python -m skewshield.run run --data data/pilot --method aqe --profile default --trial 1
python -m skewshield.run run --data data/pilot --method aqe --profile tuned_medium --trial 1
python -m skewshield.run run --data data/pilot --method aqe --profile tuned_aggressive --trial 1
python -m skewshield.run run --data data/pilot --method static --profile tuned_medium --static-fanout 4 --trial 1
python -m skewshield.run run --data data/pilot --method skewshield --profile tuned_medium --trial 1
python -m skewshield.summarize --results results
