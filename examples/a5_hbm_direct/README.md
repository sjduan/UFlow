# Run08 Demo 2 — owner-local A5 HBM PUT

A Simpler L3 launcher on each A5 host owns one exportable 12 KiB tensor through
its chip rank. The rank service created by `chip_service_factories` binds the
original rank's ACL context, initializes the original VMM, discovers the local
CANN topology and uniquely selects the native CTP descriptor for the shared
SuperPoD and plane. The owner then registers its original address through the
CANN 9.3 HIXL client/server API. The launcher holds the real Simpler export
lease until the rank has drained the link.

The demo's `DirectSession` uses the existing UFlow SDK object, placement,
resource binding, access binding, handle and transfer event records. A placement
describes the actual owner allocation. Before the connection is used, the
session grants read on P and a bounded write range on D to the current P session.
Both ranks check the session, generations, native registration address and
range. Each batch checks cached bindings locally. The peer socket carries
control frames and digests. HIXL moves the payload from each P VMM segment to
the corresponding original D VMM segment.

The two batches follow Run 011's nonzero source and destination offsets.
D independently checks all 12,288 bytes after each batch, including the last
batch's unopened ranges after batch 1. Confirmed native completion and the
receiver's byte verification are both required for publication. A completion
whose result is unknown leaves the session and native export protected.
Successful retirement records HIXL unregister/destroy on both sides, followed
by export release, original allocation free, Worker close and the peer's
matching release receipt. CANN 9.3 CS retires its connection inside
`HixlCSClientDestroy` after the synchronous transfers have drained.

This is the Demo 2 adapter on the A5 development branch. Shared public protocol
integration and production service discovery are separate follow-up work. The
native operations use the fixed Simpler owner hooks and CANN's
`HcommEndpointGetDescNum/Descs` plus HIXL CS. The reference Simpler transfer
domain uses the A3 Device RoCE endpoint constructor. An A5 Simpler provider can
replace the shim once it supports original VMM pinning, CTP endpoint discovery,
bounded batched PUT and a native drain/unregister witness.

## Reproduce

1. Verify both data disk mounts, write permission, free space and
   `task-submit --help`/`--skill` separately through PyPTO. Choose a fresh,
   scoped case. The P and D scenes are
   `/data/disk2/users/duanshijin/uflow/run08-a5-hbm-20261130/{P,D}` on
   `a5dt-1` and `a5dt-2`, respectively.
2. Build the exact Host upload from the worktree and the installed A5 cleanup
   helper. The helper is supplied as a path and staged with the other inputs.

   ```sh
   python examples/a5_hbm_direct/make_package.py <evidence-dir> --cleanup <path-to-a5_cleanup.py>
   ```

   Use the manifest to verify the exact archive SHA256 on both hosts. Extract
   into a fresh `<scene>/source` directory. Retain the manifest and source for
   replay. On each Host run the following from a normal login shell.

   ```sh
   bash <scene>/source/examples/a5_hbm_direct/prepare_host.sh <scene>
   ```

   Host preparation compiles the CANN shim, prepares the synthetic inputs,
   runs the seven contract tests and exercises the real loader in a new
   Python process. Check `logs/host-ready.json` for current source pins,
   loaded binaries, linkage and tool paths. The pinned existing Run 011
   environment is CANN 9.3.0, PyPTO a89f1831bc13b9aa015d25dc989234c20d46f62d,
   Simpler 69e17ad336db3a5a8df1634da0151256a9d7c3b3 and PTO-ISA
   45435c0624c1d0d056bf38aa60d4f56dc0ef3b6b. Kernel compilation is unnecessary
   for this probe. The preflight records the currently available PTOAS and the
   historical build record for the reused runtime.
3. Start a single coordinated trial after both roles show Host ready. The
   submitter must have both task hosts in its SSH config and the PyPTO jump
   alias. Pick an unused triplet of high ports. The submitter runs the Host
   control connectivity check before it submits. It requests one card per
   host and immediately submits P after D's device runner records allocation.
   Both tickets default to unlimited queue wait. A D runner that has already
   received a card waits for the peer for up to 90 seconds before retiring.
   Each device runner uses the queue assignment, and tickets and terminal
   status are recorded under their own case paths.

   ```sh
   python examples/a5_hbm_direct/pair.py run08-demo2-case001 --port 43771 --queue 0 --output <fresh-case-evidence-dir>
   ```

   The collector keeps raw log originals in the respective remote role and
   copies structured status, artifact fingerprints, native channel marker
   indexes and full synthetic target readbacks. Endpoint addresses and live
   pairing details are stored in private role-local records. Each round calls
   the A5 cleanup helper for the exact ticket after confirming terminal state.
4. When the last pair is done, verify the two scenes and retire the generated
   Host artifacts with the helper, first in preview and then applying the
   exact list. The original source, case readbacks, raw logs and proof remain
   in the respective role directory.

   ```sh
   python3 <scene>/source/a5_cleanup.py batch <scene> --artifact prepared
   python3 <scene>/source/a5_cleanup.py batch <scene> --artifact prepared --apply
   ```

The static acceptance target is two batch completion receipts, one successful
connection, zero per-PUT UFlow RPCs, 4,896 payload bytes, full D readback
verification at each stage, matching guard bytes and verified two-sided
retirement. Native logs identify the real path. The task report records the
actual outcome separately from this target.
