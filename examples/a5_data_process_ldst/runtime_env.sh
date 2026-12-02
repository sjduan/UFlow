#!/usr/bin/env bash
# Keep the Run011 CANN/PyPTO/Simpler stack and put this demo first on PYTHONPATH.
set -euo pipefail
export A5_HBM_SCENE="$1"
source "$A5_HBM_SCENE/source/examples/a5_hbm_direct/runtime_env.sh"
export PYTHONPATH="$A5_HBM_SCENE/source/sdk/python:$A5_HBM_SCENE/source/examples/a5_data_process_ldst:$A5_HBM_SCENE/source/examples/a5_ddr_pool"
export PTO_ISA_ROOT="$PYPTO_DEMO_HISTORICAL/source/pto-isa"
export CXX="$PYPTO_DEMO_CXX"
