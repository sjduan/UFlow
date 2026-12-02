# Copyright (c) PyPTO Contributors.
# This program is free software, you can redistribute it and/or modify it under the terms and conditions of
# CANN Open Software License Agreement Version 2.0 (the "License").
# Please refer to the License for details. You may not use this file except in compliance with the License.
# THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR IMPLIED,
# INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY, OR FITNESS FOR A PARTICULAR PURPOSE.
# See LICENSE in the root of the software repository for the full text of the License.
# -----------------------------------------------------------------------------------------------------------
"""Build the A5 Fabric map helper and read callable on Host."""

import argparse
import os
from pathlib import Path
import subprocess

from simpler_setup.elf_parser import extract_text_section
from simpler_setup.kernel_compiler import KernelCompiler
from simpler_setup.pto_isa import ensure_pto_isa_root


PTO_ISA_PIN = "45435c0624c1d0d056bf38aa60d4f56dc0ef3b6b"


def pto_isa_root():
    path = os.environ.get("PTO_ISA_ROOT") or ensure_pto_isa_root()
    actual = subprocess.check_output(["git", "-C", path, "rev-parse", "HEAD"], text=True).strip()
    if actual != PTO_ISA_PIN:
        raise RuntimeError(f"expected Run011 PTO-ISA {PTO_ISA_PIN}, found {actual}")
    return path


def prepare(output):
    source = Path(__file__).resolve().with_name("native")
    output.mkdir(parents=True, exist_ok=True)
    cann = Path(os.environ["ASCEND_HOME_PATH"])
    subprocess.run([
        os.environ.get("CXX", "c++"), "-std=c++17", "-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC",
        "-I", str(cann / "include"), str(source / "fabric_map.cpp"), "-L", str(cann / "lib64"), "-lascendcl",
        "-o", str(output / "libpd-fabric.so"),
    ], check=True)
    runtime = "tensormap_and_ringbuffer"
    compiler = KernelCompiler(platform="a5")
    incore = compiler.compile_incore(
        source_path=str(source / "fabric_pull.cpp"), core_type="aiv",
        pto_isa_root=pto_isa_root(), extra_include_dirs=compiler.get_orchestration_include_dirs(runtime),
    )
    orch = compiler.compile_orchestration(runtime_name=runtime, source_path=str(source / "fabric_orchestration.cpp"))
    (output / "pd-fabric-core.bin").write_bytes(extract_text_section(incore))
    (output / "pd-fabric-orch.bin").write_bytes(orch)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    prepare(parser.parse_args().output)
