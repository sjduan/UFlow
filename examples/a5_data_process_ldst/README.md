# A5 data-process LD/ST

Two A5 nodes run the same UFlow object and version through six cross-node
copy operations and a local HBM import control. Each compute process holds
the original VMM allocation. Its local and remote Simpler L2 data processes
import only the Fabric V2 handles issued to their bare PIDs. The Host data
process on each node holds the original Simpler POSIX DDR pool across both
phases. The paired device jobs open the existing DDR backing by inode, and
the DDR provider verifies it from its original CPU view.

The test uses the existing SDK object, placement, binding, handle and event
records and the Run08 range arbiter. A mapping is an access view. A verified
copy of an existing version adds a placement for the exact copied interval
after both native completion and an original-owner readback. A request
with an invalid generation, permission or range is denied before submission.
An uncertain write quarantines the relevant lease and prevents replay.

## Reproduce

Run from this worktree. Set the local module search path to
`examples/a5_ddr_pool` and `sdk/python` in addition to the example directory.
Use the installed `a5-test` cleanup helper and the configured A5 SSH aliases.

```text
python -B examples/a5_data_process_ldst/controller.py prepare build-001 --cleanup <a5_cleanup.py> --evidence <build-evidence>
python -B examples/a5_data_process_ldst/controller.py run host-001 --host-only --build build-001 --host-ready <build-evidence>/host-ready.json --evidence <host-evidence>
python -B examples/a5_data_process_ldst/controller.py run paired-001 --build build-001 --host-ready <build-evidence>/host-ready.json --evidence <paired-evidence>
python -B examples/a5_data_process_ldst/verify_case.py <paired-evidence>
```

The Host-only invocation uses zero cards. The paired invocation repeats
the Host operations on its own original pool, then checks both queues
before it submits the device work. If a required slot is occupied, it
records another snapshot after ten minutes. Both tickets allow unlimited
queue wait. D on `a5dt-2` is submitted first. The local controller submits
A on `a5dt-1` as soon as it observes actual allocation on D. Host actions
and verification are scoped to this test batch.

The HBM kernel and orchestration are from the verified Run011 2026-12-02
independent data-process reference. Host URMA and device HCOMM are based
on the accepted Run08 adapters. The Host provider probes the returned
CPU mapping for each direction. The device data process probes the original
DDR allocation's local device alias for a Fabric V2 handle. The DDR-to-HBM
and HBM-to-DDR routes use HCOMM across the two hosts. On the initiating
host, Fabric V2 AIV loads and stores connect the compute owner's HBM
view and the registered HCOMM work window. Each result records the real
address kind, backend, execution process and owner checks.

The batch root is `/data/disk2/users/duanshijin/uflow/run08-a5-data-process-ldst-20261203/<host>`
on both hosts. After all exact task tickets and provider processes are
retired, preview and apply the A5 cleanup helper to the generated
`<build>/build` path on each node. The sources, input identity and logs stay
in the batch directory.
