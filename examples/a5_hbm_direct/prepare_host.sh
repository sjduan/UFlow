#!/usr/bin/env bash
set -euo pipefail
umask 077
scene=$(realpath "$1")
case "$scene" in
  /data/disk2/users/duanshijin/uflow/run08-a5-hbm-20261130/P|/data/disk2/users/duanshijin/uflow/run08-a5-hbm-20261130/D) ;;
  *) echo "invalid Demo 2 role directory" >&2; exit 2;;
esac
test -w "$scene"
test "$(findmnt -T "$scene" -n -o TARGET)" = /data/disk2
export A5_HBM_SCENE="$scene"
src="$scene/source/examples/a5_hbm_direct"
mkdir -p "$scene/logs" "$scene/prepared/tmp"
exec 7>"$scene/.a5-assets.lock"
flock -x -n 7
date -Ins >"$scene/logs/host-start"
source "$src/runtime_env.sh"
export TMPDIR="$scene/prepared/tmp" TMP="$scene/prepared/tmp" TEMP="$scene/prepared/tmp"
export ASCEND_PROCESS_LOG_PATH="$scene/logs"
"$PYPTO_DEMO_CXX" -std=c++17 -Wall -Wextra -Werror -O2 -fPIC -shared \
    -I"$ASCEND_HOME_PATH/include" "$src/native_bridge.cpp" \
    -L"$ASCEND_HOME_PATH/lib64" -Wl,-z,defs \
    -lcann_hixl -lhcomm -lascendcl -lgraph -o "$scene/prepared/libdemo_ctp.so"
"$PYPTO_DEMO_PYTHON" "$src/case_data.py" "$scene/prepared/input"
cp "$scene/prepared/input/input-manifest.json" "$scene/logs/input-manifest.json"
"$PYPTO_DEMO_PYTHON" -m unittest discover -s "$src" -v
# This subprocess follows the exact Native and Python package loading path used by the device runner.
"$PYPTO_DEMO_PYTHON" "$src/host_preflight.py" "$scene"
