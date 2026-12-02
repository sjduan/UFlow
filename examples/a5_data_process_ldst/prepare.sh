#!/usr/bin/env bash
set -euo pipefail
umask 077
root=$(realpath "$1")
mode="$2"
test "$(findmnt -T "$root" -n -o TARGET)" = /data/disk2
scene=$(dirname "$root")
src="$root/source/examples/a5_data_process_ldst"
build="$root/build"
mkdir -p "$build/tmp" "$root/logs"
exec 7>"$scene/.a5-assets.lock"
flock -x -n 7
source "$src/runtime_env.sh" "$root"
export TMPDIR="$build/tmp" TMP="$build/tmp" TEMP="$build/tmp"
export ASCEND_PROCESS_LOG_PATH="$root/logs"
date +%s%N >"$root/logs/host-start-ns"
gcc -std=gnu11 -Wall -Wextra -Werror -O2 -shared -fPIC \
  -I/usr/include/ub/umdk/urma "$src/native/cpu_mapping.c" -lurma -Wl,--no-undefined \
  -o "$build/librun08_host_ub.so"
if test "$mode" = native; then
    "$PYPTO_DEMO_PYTHON" "$src/prepare_fabric.py" "$build"
    (source "$ASCEND_HOME_PATH/set_env.sh"
     cmake -S "$src/native" -B "$build/asc" -DCMAKE_ASC_ARCHITECTURES=dav-3510
     cmake --build "$build/asc" --parallel 2)
    install -m 600 "$build/asc/librun08_ddr_aiv.so" "$build/librun08_ddr_aiv.so"
else
    test "$mode" = host
fi
"$PYPTO_DEMO_PYTHON" -m unittest discover -s "$src" -p 'test_*.py' >&2
"$PYPTO_DEMO_PYTHON" "$src/preflight.py" "$root" "$mode"
