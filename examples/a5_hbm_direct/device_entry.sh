#!/usr/bin/env bash
set -euo pipefail
umask 077
case_dir="$1"
device="$2"
scene=$(dirname "$(dirname "$case_dir")")
test "$case_dir" = "${A5_TEST_CASE_DIR:?set by submitter}"
test "$device" = "${TASK_DEVICE:?launch through TaskQueue}"
[[ "$device" =~ ^[0-9]+$ ]]
export A5_HBM_SCENE="$scene"
# Capture the first instructions after assignment, even if runtime loading fails.
date -Ins >"$case_dir/allocated-at"
printf '%s\n' "$device" >"$case_dir/device"
mkdir -p "$case_dir/scratch" "$case_dir/device-logs"
exec 7<"$scene/.a5-assets.lock"
flock -s -n 7
test -s "$scene/prepared/host-ready.json"
src="$scene/source/examples/a5_hbm_direct"
source "$src/runtime_env.sh"
export TMPDIR="$case_dir/scratch" TMP="$case_dir/scratch" TEMP="$case_dir/scratch"
export ASCEND_PROCESS_LOG_PATH="$case_dir/device-logs"
export ASCEND_WORK_PATH="$case_dir/scratch"
export ASCEND_GLOBAL_LOG_LEVEL=1
export ASCEND_SLOG_PRINT_TO_STDOUT=0
cd "$case_dir"
exec "$PYPTO_DEMO_PYTHON" -u "$src/rank_runner.py" \
  --case "$case_dir" --device "$device" --library "$scene/prepared/libdemo_ctp.so" \
  --input-directory "$scene/prepared/input"
