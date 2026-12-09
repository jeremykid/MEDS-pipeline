#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_DIR"

TS="${TS:-$(date +%Y%m%d_%H%M%S)}"
SOURCE="ahs"
COMPONENTS="${COMPONENTS:-ecgs,ecg_measurements,labs,admissions,eds,diagnosis,procedures,medicines,demographics,censor}"
BUCKETS="${BUCKETS:-256}"
CFG="${CFG:-src/meds_pipeline/configs/ahs.yaml}"
BASE="${BASE:-src/meds_pipeline/configs/base.yaml}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
LOG="${LOG:-/tmp/ahs_full_all_components_${TS}.log}"
PID_FILE="${PID_FILE:-/tmp/ahs_full_all_components_${TS}.pid}"

CMD=(
  env PYTHONPATH=src "$PYTHON_BIN" -m meds_pipeline.cli run
  --source "$SOURCE"
  --components "$COMPONENTS"
  --cfg "$CFG"
  --base "$BASE"
  --progress
  --layout patient-bucketed
  --patient-buckets "$BUCKETS"
  --incremental
)

echo "Source: $SOURCE"
echo "Components: $COMPONENTS"
echo "Buckets: $BUCKETS"
echo "Config: $CFG"
echo "Base: $BASE"

if [[ "${FOREGROUND:-0}" == "1" ]]; then
  echo "Mode: foreground"
  exec "${CMD[@]}"
fi

echo "Mode: background"
echo "Log: $LOG"
echo "PID file: $PID_FILE"
nohup "${CMD[@]}" > "$LOG" 2>&1 &
PID="$!"
echo "$PID" > "$PID_FILE"
echo "PID: $PID"

