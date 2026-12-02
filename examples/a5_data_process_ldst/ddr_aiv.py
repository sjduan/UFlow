"""Local HBM work windows and original POSIX DDR over AIV UB CTP."""

import ctypes as c
from pathlib import Path

from cases import COUNT

PAGE_BYTES = 64 * 1024


class DdrAivError(RuntimeError):
    def __init__(self, operation, status, completion_unknown):
        super().__init__(f"DDR AIV {operation} failed with status {status}")
        self.status = status
        self.completion_unknown = completion_unknown


class DdrAiv:
    """Use one adapter per process in its existing ACL worker context."""

    def __init__(self, build: Path):
        self.binary = (build / "librun08_ddr_aiv.so").resolve(strict=True)
        self._lib = c.CDLL(str(self.binary))
        uint, ptr = c.c_uint32, c.c_void_p
        args = {
            "abi": [],
            "root": [ptr],
            "start": [uint, ptr, ptr, ptr],
            "workspace": [uint, c.POINTER(ptr)],
            "prepare": [c.POINTER(uint)],
            "connect": [c.c_uint16],
            "copy": [c.c_bool, uint, uint, uint, uint, uint],
            "unfenced": [],
            "probe": [uint, c.POINTER(c.c_int32), c.POINTER(c.c_int32)],
            "close": [],
        }
        for name, argtypes in args.items():
            function = getattr(self._lib, "run08_ddr_aiv_" + name)
            function.argtypes = argtypes
            function.restype = c.c_uint32 if name == "abi" else c.c_int
        self._lib.run08_root_bytes.argtypes = []
        self._lib.run08_root_bytes.restype = c.c_size_t
        self.abi = self._lib.run08_ddr_aiv_abi()
        self.root_bytes = self._lib.run08_root_bytes()
        if self.abi != 2 or not 1 <= self.root_bytes <= 8192:
            raise RuntimeError("DDR AIV ABI mismatch")

    @property
    def completion_unknown(self):
        return bool(self._lib.run08_ddr_aiv_unfenced())

    def _call(self, name, *args):
        status = getattr(self._lib, "run08_ddr_aiv_" + name)(*args)
        if status:
            raise DdrAivError(name, status, self.completion_unknown)

    def root_info(self) -> bytes:
        root = c.create_string_buffer(self.root_bytes)
        self._call("root", root)
        return root.raw

    def start(self, rank: int, root: bytes, pages: tuple[int, int] | None):
        if type(rank) is not int or rank not in (0, 1) or len(root) != self.root_bytes:
            raise ValueError("invalid DDR AIV rank or HCCL root info")
        pointer_limit = (1 << (c.sizeof(c.c_void_p) * 8)) - PAGE_BYTES
        if rank == 0:
            if pages is not None:
                raise ValueError("rank A owns its HBM work windows")
            pages = (0, 0)
        elif (pages is None or len(pages) != 2
              or any(type(page) is not int or not 0 < page <= pointer_limit for page in pages)):
            raise ValueError("rank B requires two original DDR window bases")
        self._call("start", rank, c.create_string_buffer(root, self.root_bytes), *pages)

    def workspace(self, slot):
        address = c.c_void_p()
        self._call("workspace", slot, c.byref(address))
        return address.value

    def prepare(self) -> int:
        port = c.c_uint32()
        self._call("prepare", c.byref(port))
        return port.value

    def connect(self, port: int):
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("invalid device UB listener port")
        self._call("connect", port)

    def copy(self, write: bool, local_slot: int, local_offset: int,
             remote_slot: int, remote_offset: int, size: int) -> dict:
        if (type(write) is not bool
                or any(type(slot) is not int or slot not in (0, 1) for slot in (local_slot, remote_slot))
                or type(size) is not int or size != COUNT
                or any(type(offset) is not int or not 0 <= offset <= PAGE_BYTES - size
                       for offset in (local_offset, remote_offset))):
            raise ValueError("transfer outside registered DDR AIV windows")
        self._call("copy", write, local_slot, local_offset, remote_slot, remote_offset, size)
        return {
            "backend": "hcomm",
            "engine": "AIV",
            "protocol": "UB_CTP",
            "instruction": "WriteNbi+Drain" if write else "ReadNbi+Drain",
            "local_address_kind": "hcomm_registered_work_hbm",
            "local_slot": local_slot,
            "local_offset_bytes": local_offset,
            "remote_address_kind": "hcomm_mr",
            "remote_slot": remote_slot,
            "remote_offset_bytes": remote_offset,
            "nbytes": size,
            "confirmed": True,
        }

    def probe_ddr_fabric(self) -> dict:
        """On B, look for a VMM allocation behind each original DDR alias."""
        windows = []
        for slot in range(2):
            retained, released = c.c_int32(), c.c_int32()
            self._call("probe", slot, c.byref(retained), c.byref(released))
            windows.append({
                "slot": slot,
                "retain_rc": retained.value,
                "release_rc": None if retained.value else released.value,
            })
        return {
            "backing": "original_posix_ddr",
            "local_alias": "aclrtHostRegister(ACL_HOST_REGISTER_MAPPED)",
            "lookup": "aclrtMemRetainAllocationHandle",
            "windows": windows,
            "fabric_export": "no_retainable_handle" if all(item["retain_rc"] for item in windows) else "unverified",
            "remote_operand": "hcomm_mr",
        }

    def close(self):
        self._call("close")
