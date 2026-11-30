#!/usr/bin/env bash
# Called by both the Host preflight and the device entry point.
set -euo pipefail

: "${A5_HBM_SCENE:?requires the Demo 2 role directory}"
toolchain=/data/pyptouser/duanshijin/a5-v41-k5-0018a39-ZI6jUr/toolchain
historical="/data/disk2/users/duanshijin/v4_1pddisag/run011-phase-a-20261127/$(hostname -s)/scene"
conda_prefix="$historical/conda-env"
export ASCEND_HOME_PATH=/usr/local/Ascend/cann-9.3.0
export ASCEND_INSTALL_PATH="$ASCEND_HOME_PATH"
export ASCEND_OPP_PATH="$ASCEND_HOME_PATH/opp"
export PATH="$conda_prefix/bin:$toolchain/bin:/usr/local/bin/ptoas-bin:/usr/local/bin:/usr/bin:/bin"
export LD_LIBRARY_PATH="$toolchain/runtime-libs:$conda_prefix/lib:$ASCEND_HOME_PATH/lib64:/usr/local/Ascend/driver/lib64/common:/usr/local/Ascend/driver/lib64/driver"
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$A5_HBM_SCENE/source/sdk/python:$A5_HBM_SCENE/source/examples/a5_hbm_direct"
export PYPTO_DEMO_PYTHON="$conda_prefix/bin/python"
export PYPTO_DEMO_CXX="$toolchain/bin/g++"
export PYPTO_DEMO_HISTORICAL="$historical"
