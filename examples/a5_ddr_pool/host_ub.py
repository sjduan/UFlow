"""Host-only UB transport for the Demo's leased DDR ranges."""

import ctypes
from ipaddress import IPv6Address
import mmap
import os
from pathlib import Path
import re
import secrets
import threading

DEVICE = "udmac0d1e2"
LIBRARY = Path(__file__).with_name("librun08_host_ub.so")
P = ctypes.c_void_p
OUT = ctypes.POINTER(P)
U32 = ctypes.c_uint32
U64 = ctypes.c_uint64
FLAG = ctypes.c_bool


def load(library=LIBRARY):
    lib = ctypes.CDLL(str(library))
    signatures = {
        "run08_ub_open": (ctypes.c_char_p, FLAG, OUT),
        "run08_ub_register": (P, U64, U64, FLAG, U32, OUT, P),
        "run08_ub_unregister": (P,),
        "run08_ub_copy": (P, P, P, FLAG, U32),
        "run08_ub_close": (P,),
    }
    for name, args in signatures.items():
        method = getattr(lib, name)
        method.argtypes = args
        method.restype = ctypes.c_int
    lib.run08_ub_grant_bytes.argtypes = ()
    lib.run08_ub_grant_bytes.restype = ctypes.c_size_t
    return lib


def host_eid(device):
    if not re.fullmatch(r"udmac\d+d\d+e\d+", device):
        raise ValueError("expected a Host UDMA device name")
    raw = Path("/sys/class/ubcore", device, "eids", "eid0").read_text().strip()
    eid = IPv6Address(raw)
    if eid.is_unspecified:
        raise RuntimeError(f"{device} has no Host UB EID")
    return eid.exploded


def checked(code, step):
    if code:
        raise RuntimeError(f"{step} failed ({code})")


def address(buffer, offset=0):
    return ctypes.addressof(ctypes.c_char.from_buffer(buffer, offset))


class Endpoint:
    def __init__(self, device, receiver, library=LIBRARY):
        self.lib = load(library)
        self.handle = P()
        self.identity = {"transport": "host_ub_ctp", "device": device, "eid": host_eid(device)}
        checked(self.lib.run08_ub_open(device.encode("ascii"), receiver, ctypes.byref(self.handle)),
                "open Host UB endpoint")

    def register(self, base, size, write=False, export=False):
        region = P()
        desc = ctypes.create_string_buffer(self.lib.run08_ub_grant_bytes()) if export else None
        checked(self.lib.run08_ub_register(self.handle, base, size, write,
                                          secrets.randbits(32) if export else 0,
                                          ctypes.byref(region), desc), "register Host DDR")
        return region, desc.raw.hex() if desc is not None else None

    def unregister(self, region):
        checked(self.lib.run08_ub_unregister(region), "retire Host DDR registration")

    def close(self):
        checked(self.lib.run08_ub_close(self.handle), "close Host UB endpoint")


class HostIO:
    def __init__(self, device, buffer_bytes):
        self.device = device
        self.buffer_bytes = buffer_bytes
        self.endpoint = None
        self.buffer = None
        self.registration = None
        self.incomplete = False
        self.lock = threading.Lock()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.endpoint is not None and not self.incomplete:
            if self.registration is not None:
                self.endpoint.unregister(self.registration)
            self.endpoint.close()
            self.buffer.close()

    def copy(self, grant, offset, size, data):
        if not 0 <= offset < self.buffer_bytes or not 0 < size <= self.buffer_bytes - offset:
            raise ValueError("transfer outside leased DDR")
        if "local_path" in grant:
            return self.copy_local(grant, offset, size, data), "local_ddr"
        with self.lock:
            if self.incomplete:
                raise RuntimeError("previous Host UB completion is unknown")
            if self.endpoint is None:
                self.buffer = mmap.mmap(-1, self.buffer_bytes)
                self.endpoint = Endpoint(self.device, receiver=False)
                self.registration, _ = self.endpoint.register(address(self.buffer), len(self.buffer))
            desc = bytes.fromhex(grant["ub_grant"])
            if len(desc) != self.endpoint.lib.run08_ub_grant_bytes():
                raise ValueError("invalid Host UB grant")
            if data is not None:
                self.buffer[:size] = data
            wire = ctypes.create_string_buffer(desc, len(desc))
            self.incomplete = True
            code = self.endpoint.lib.run08_ub_copy(self.endpoint.handle, self.registration, wire,
                                                   data is not None, size)
            checked(code, "Host UB GET/PUT completion")
            self.incomplete = False
            result = self.buffer[:size] if data is None else None
            return result, self.endpoint.identity["transport"]

    @staticmethod
    def copy_local(grant, offset, size, data):
        info = grant["backing"]
        start = grant["data_offset"] + offset
        flags = os.O_RDONLY if data is None else os.O_RDWR
        fd = os.open(grant["local_path"], flags | os.O_NOFOLLOW)
        try:
            st = os.fstat(fd)
            if (st.st_dev, st.st_ino, st.st_size) != (info["device"], info["inode"], info["allocated_bytes"]):
                raise RuntimeError("local DDR backing identity changed")
            access = mmap.ACCESS_READ if data is None else mmap.ACCESS_WRITE
            with mmap.mmap(fd, st.st_size, access=access) as view:
                if data is None:
                    return view[start:start + size]
                view[start:start + size] = data
        finally:
            os.close(fd)
