#!/usr/bin/env bash
set -euo pipefail
umask 077
root=$(realpath "$1")
case_directory="$2"
test "$case_directory" = "${A5_TEST_CASE_DIR:?use TaskQueue}"
src="$root/source/examples/a5_data_process_ldst"
source "$src/runtime_env.sh" "$root"
cd "$case_directory"
exec "$PYPTO_DEMO_PYTHON" -u -B "$src/device_actor.py" "$case_directory" "$root/build"
