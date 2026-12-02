"""Run011 Fabric V2 HBM operations in separate compute and data processes."""

import ctypes as ct
from dataclasses import dataclass
import hashlib
import multiprocessing as mp
from pathlib import Path


RUNTIME = "tensormap_and_ringbuffer"
HELPER = "libpd-fabric.so"
CORE = "pd-fabric-core.bin"
ORCHESTRATION = "pd-fabric-orch.bin"
ALIGNMENT = 32
OWNER_TIMEOUT = 25
PTR = ct.c_void_p


def _bind(lib, name, *args, result=ct.c_int):
    fn = getattr(lib, name)
    fn.argtypes = args
    fn.restype = result
    return fn


def _check(operation, status):
    if status:
        raise RuntimeError(f"{operation} returned {status}")


class _FabricLibrary:
    def __init__(self, build):
        helper = ct.CDLL(str(build / HELPER))
        self.descriptor_size = _bind(helper, "pd_fabric_descriptor_size")()
        self.extent = _bind(helper, "pd_fabric_descriptor_extent", PTR, result=ct.c_size_t)
        self.allocate = _bind(helper, "pd_fabric_allocate", ct.c_size_t, ct.POINTER(ct.c_int32),
                              ct.c_size_t, PTR, ct.POINTER(PTR), ct.POINTER(PTR))
        self.map = _bind(helper, "pd_fabric_map", PTR, ct.POINTER(PTR), ct.POINTER(ct.c_size_t),
                         ct.POINTER(PTR))
        self.unmap = _bind(helper, "pd_fabric_unmap", PTR)
        acl = ct.CDLL("libascendcl.so")
        self.init = _bind(acl, "aclInit", ct.c_char_p)
        self.set_device = _bind(acl, "aclrtSetDevice", ct.c_int32)
        self.finalize = _bind(acl, "aclFinalize")
        self.current_context = _bind(acl, "aclrtGetCurrentContext", ct.POINTER(PTR))
        self.bare_pid = _bind(acl, "aclrtDeviceGetBareTgid", ct.POINTER(ct.c_int32))
        self.memcpy = _bind(acl, "aclrtMemcpy", PTR, ct.c_size_t, PTR, ct.c_size_t, ct.c_int)


def _kernel(build):
    from simpler.task_interface import ArgDirection, ChipCallable, CoreCallable

    signature = [ArgDirection.IN] * 3
    core_binary = (build / CORE).read_bytes()
    orchestration_binary = (build / ORCHESTRATION).read_bytes()
    if not core_binary or not orchestration_binary:
        raise ValueError("empty prebuilt Fabric callable")
    core = CoreCallable.build(signature=signature, binary=core_binary)
    return ChipCallable.build(signature=signature, func_name="pd_fabric_pull",
                              config_name="pd_fabric_pull_config", binary=orchestration_binary,
                              children=[(0, core)])


def preflight(build: Path):
    """Check the exact helper, callable, and pinned runtime loader without a device."""
    from simpler_setup.runtime_builder import RuntimeBuilder

    build = Path(build)
    library = _FabricLibrary(build)
    _kernel(build)
    binaries = RuntimeBuilder("a5").get_binaries(RUNTIME, build=False)
    paths = [build / name for name in (HELPER, CORE, ORCHESTRATION)]
    paths.extend(Path(getattr(binaries, name))
                 for name in ("host_path", "aicpu_path", "aicore_path", "dispatcher_path"))
    return {
        "fabric_descriptor_bytes": library.descriptor_size,
        "runtime": RUNTIME,
        "files": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths},
    }


@dataclass(frozen=True)
class _View:
    va: int
    extent: int
    used: int


class FabricExecutor:
    """Own the Simpler L2 context and map compute-owner allocations into it."""

    def __init__(self, build: Path, device: int):
        from simpler.task_interface import CallConfig
        from simpler.worker import Worker

        build = Path(build)
        self._lib = _FabricLibrary(build)
        self._views = []
        self._fenced = True
        worker = Worker(level=2, platform="a5", runtime=RUNTIME, device_id=device)
        self._handle = worker.register(_kernel(build))
        self._config = CallConfig()
        worker.init()
        try:
            context = PTR()
            pid = ct.c_int32()
            _check("data ACL context", self._lib.current_context(ct.byref(context)))
            _check("data bare PID", self._lib.bare_pid(ct.byref(pid)))
            if not context.value or pid.value <= 0:
                raise RuntimeError("Simpler L2 did not establish an active data context")
            self.bare_pid = pid.value
        except Exception:
            worker.close()
            raise
        self._worker = worker

    def import_region(self, descriptor: bytes, used: int):
        if self._worker is None or not self._fenced:
            raise RuntimeError("Fabric executor cannot import a new region")
        if len(descriptor) != self._lib.descriptor_size or type(used) is not int or used <= 0:
            raise ValueError("invalid Fabric descriptor or range")
        wire = ct.create_string_buffer(descriptor)
        if used > self._lib.extent(wire):
            raise ValueError("authorized byte range exceeds the Fabric descriptor")
        address, extent, mapping = PTR(), ct.c_size_t(), PTR()
        _check("Fabric V2 import and map",
               self._lib.map(wire, ct.byref(address), ct.byref(extent), ct.byref(mapping)))
        if not address.value or not mapping.value or extent.value < used:
            if mapping.value:
                _check("release incomplete Fabric view", self._lib.unmap(mapping))
            raise RuntimeError("invalid mapped Fabric view")
        view = _View(address.value, extent.value, used)
        self._views.append((view, mapping))
        return view

    def copy(self, src_va: int, dst_va: int, nbytes: int, *, workspace=None):
        from simpler.task_interface import TaskArgs

        if self._worker is None or not self._fenced:
            raise RuntimeError("Fabric executor is closed or previous completion is unknown")
        if any(type(value) is not int or value <= 0 or value % ALIGNMENT
               for value in (src_va, dst_va, nbytes)):
            raise ValueError("Fabric copy operands must be positive and 32-byte aligned")
        imported = [any(view.va <= address and address + nbytes <= view.va + view.used
                        for view, _ in self._views) for address in (src_va, dst_va)]
        if workspace is None:
            if not all(imported):
                raise ValueError("Fabric copy exceeds an imported authorized range")
        else:
            work_base, work_bytes = workspace
            operand = dst_va if imported[0] else src_va
            if sum(imported) != 1 or not work_base <= operand <= work_base + work_bytes - nbytes:
                raise ValueError("local work HBM requires one authorized imported operand and a bounded window")
        if src_va < dst_va + nbytes and dst_va < src_va + nbytes:
            raise ValueError("overlapping Fabric copy operands")
        args = TaskArgs()
        for value in (src_va, dst_va, nbytes):
            args.add_scalar(value)
        self._fenced = False
        self._worker.run(self._handle, args=args, config=self._config)
        self._fenced = True

    def close(self, fenced=True):
        """Return whether all views were explicitly unmapped in the live context."""
        worker = self._worker
        if worker is None:
            return not self._views
        try:
            if fenced and self._fenced:
                while self._views:
                    _, mapping = self._views[-1]
                    _check("unmap imported HBM", self._lib.unmap(mapping))
                    self._views.pop()
        finally:
            self._fenced = False
            worker.close()
            self._worker = None
        return not self._views


def _owner_main(connection, build, device, initial):
    with connection:
        try:
            fabric = _FabricLibrary(build)
            _check("compute ACL init", fabric.init(None))
            _check("compute ACL device", fabric.set_device(device))
        except Exception as error:
            connection.send((False, str(error)))
            return
        connection.send((True, None))
        address, mapping = PTR(), PTR()
        while True:
            try:
                operation, value = connection.recv()
            except EOFError:
                return
            try:
                if operation == "allocate":
                    if mapping.value:
                        raise RuntimeError("compute owner already allocated HBM")
                    pids = (ct.c_int32 * len(value))(*value)
                    descriptor = ct.create_string_buffer(fabric.descriptor_size)
                    _check("compute allocate and export Fabric V2",
                           fabric.allocate(len(initial), pids, len(pids), descriptor,
                                           ct.byref(address), ct.byref(mapping)))
                    _check("initialize original HBM",
                           fabric.memcpy(address, len(initial), initial, len(initial), 1))
                    reply = {"descriptor": descriptor.raw, "owner_va": address.value,
                             "extent": fabric.extent(descriptor),
                             "owner_pid": mp.current_process().pid}
                elif operation == "verify":
                    if not mapping.value or len(value) != len(initial):
                        raise ValueError("verify requires the full allocated image")
                    output = ct.create_string_buffer(len(initial))
                    _check("read original HBM", fabric.memcpy(output, len(initial), address, len(initial), 2))
                    actual = output.raw
                    if actual != value:
                        offset = next(i for i, (got, expected) in enumerate(zip(actual, value)) if got != expected)
                        raise ValueError(f"original HBM differs at byte {offset}")
                    reply = hashlib.sha256(actual).hexdigest()
                elif operation == "close":
                    if mapping.value:
                        _check("release original HBM", fabric.unmap(mapping))
                        mapping = PTR()
                    _check("compute ACL finalize", fabric.finalize())
                    connection.send((True, None))
                    return
                else:
                    raise ValueError(f"unknown compute owner request {operation}")
            except Exception as error:
                connection.send((False, str(error)))
            else:
                connection.send((True, reply))


class ComputeOwner:
    """A separate process that keeps the original HBM live until explicit close."""

    def __init__(self, build, device, initial: bytes):
        if not isinstance(initial, bytes) or not initial:
            raise ValueError("compute owner requires a nonempty byte image")
        context = mp.get_context("spawn")
        self._connection, child = context.Pipe()
        self._process = context.Process(target=_owner_main, args=(child, Path(build), device, initial))
        try:
            self._process.start()
        except Exception:
            self._connection.close()
            raise
        finally:
            child.close()
        self.pid = self._process.pid
        try:
            self._receive("initialization")
        except Exception:
            self.abort()
            raise

    def _receive(self, operation):
        if not self._connection.poll(OWNER_TIMEOUT):
            raise TimeoutError(f"compute owner did not complete {operation}")
        try:
            ok, value = self._connection.recv()
        except EOFError as error:
            raise RuntimeError(f"compute owner exited during {operation}") from error
        if not ok:
            raise RuntimeError(f"compute owner {operation}: {value}")
        return value

    def _request(self, operation, value=None):
        self._connection.send((operation, value))
        return self._receive(operation)

    def allocate(self, allowed_pids):
        pids = tuple(dict.fromkeys(allowed_pids))
        if not pids or any(type(pid) is not int or not 0 < pid < 2**31 for pid in pids):
            raise ValueError("Fabric V2 export requires authorized data-process PIDs")
        return self._request("allocate", pids)

    def verify(self, expected: bytes):
        if not isinstance(expected, bytes):
            raise TypeError("compute owner expected image must be bytes")
        return self._request("verify", expected)

    def close(self):
        if self._connection.closed:
            return
        self._request("close")
        self._process.join(10)
        if self._process.exitcode != 0:
            raise RuntimeError(f"compute owner did not exit normally: {self._process.exitcode}")
        self._connection.close()

    def abort(self):
        """Terminate only the non-retired compute process created by this owner."""
        if self._process.is_alive():
            self._process.terminate()
            self._process.join(5)
        if self._process.is_alive():
            self._process.kill()
            self._process.join(5)
        self._connection.close()
        if self._process.is_alive():
            raise RuntimeError("compute owner did not terminate")
