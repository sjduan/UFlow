"""Load the CANN shim. The only calls that touch the NPU run in an owner."""
import ctypes as c
import json

VOID, U32, I32, U64 = c.c_void_p, c.c_uint32, c.c_int32, c.c_uint64
OUT = c.POINTER(VOID)


class NativeError(RuntimeError):
    def __init__(self, op, status):
        super().__init__(f"{op}: native status {status}")
        self.operation = op
        self.status = status


class Native:
    def __init__(self, library, log=lambda *args, **fields: None):
        self.lib = c.CDLL(str(library))
        self.log = log
        for name, args in {
            "context": (OUT, c.POINTER(I32), c.POINTER(I32)),
            "bind_context": (VOID,),
            "topology": (I32, VOID, U32),
            "select_endpoint": (I32, I32, VOID, VOID),
            "copy": (VOID, VOID, U64, U32),
            "create": (c.c_bool, VOID, VOID, c.c_char_p, U32, OUT),
            "register": (c.c_bool, VOID, U64, U64, OUT),
            "listen": (VOID,),
            "connect": (VOID,),
            "check_remote": (VOID, U64, U64),
            "put": (VOID, c.POINTER(U64), c.POINTER(U64), c.POINTER(U64), U32),
            "unregister": (c.c_bool, VOID, VOID),
            "destroy": (c.c_bool, VOID),
        }.items():
            function = getattr(self.lib, "demo_" + name)
            function.argtypes, function.restype = list(args), I32
        self.lib.demo_endpoint_size.argtypes = []
        self.lib.demo_endpoint_size.restype = U32
        self.endpoint_size = self.lib.demo_endpoint_size()
        if not 1 <= self.endpoint_size <= 512:
            raise RuntimeError("unexpected CANN EndpointDesc size")

    def checked(self, op, *args):
        status = getattr(self.lib, "demo_" + op)(*args)
        self.log("native_status", function=op, status=status)
        if status:
            raise NativeError(op, status)

    def context(self):
        address, logical, physical = VOID(), I32(), I32()
        self.checked("context", c.byref(address), c.byref(logical), c.byref(physical))
        return address.value, logical.value, physical.value

    def bind(self, context):
        self.checked("bind_context", context)

    def load_topology(self, physical):
        buffer = c.create_string_buffer(1 << 20)
        self.checked("topology", physical, buffer, len(buffer))
        return json.loads(buffer.value)

    def select(self, logical, physical, eid):
        raw_bytes = bytes.fromhex(eid)
        if len(raw_bytes) != 16:
            raise ValueError("expected a native 16-byte EID")
        raw = c.create_string_buffer(self.endpoint_size)
        self.checked("select_endpoint", logical, physical, raw_bytes, raw)
        return raw.raw

    def initialize(self, target, content):
        host = c.create_string_buffer(content, len(content))
        self.checked("copy", target, host, len(content), 1)

    def readback(self, ptr, nbytes):
        host = c.create_string_buffer(nbytes)
        self.checked("copy", host, ptr, nbytes, 2)
        return host.raw


class Link:
    def __init__(self, native, role, local, remote, ip, port):
        self.native = native
        self.receiver = role == "D"
        self.local = c.create_string_buffer(local, native.endpoint_size)
        self.remote = c.create_string_buffer(remote, native.endpoint_size)
        self.ip = ip.encode("ascii")
        self.port = port
        self.handle, self.registration = VOID(), VOID()
        self.connected = False
        self.unconfirmed_put = False

    def open(self):
        self.native.checked(
            "create", self.receiver, self.local, self.remote, self.ip, self.port, c.byref(self.handle),
        )

    def register(self, region):
        if self.registration:
            raise ValueError("rank was registered twice")
        self.native.checked(
            "register", self.receiver, self.handle, region.va, region.size, c.byref(self.registration),
        )
        if not self.registration:
            raise RuntimeError("native register did not return a handle")

    def arm(self):
        if self.connected:
            raise ValueError("link already armed")
        self.native.checked("listen" if self.receiver else "connect", self.handle)
        self.connected = True

    def confirm_remote(self, region):
        self.native.checked("check_remote", self.handle, region.va, region.size)

    def put(self, source, target, segments):
        if self.receiver or not self.connected or not self.registration or self.unconfirmed_put:
            raise ValueError("source native link cannot submit")
        arrays = U64 * len(segments)
        self.unconfirmed_put = True
        self.native.checked(
            "put", self.handle,
            arrays(*(source.va + s.src_offset for s in segments)),
            arrays(*(target.va + s.dst_offset for s in segments)),
            arrays(*(s.size for s in segments)), len(segments),
        )
        self.unconfirmed_put = False

    def close(self):
        if self.unconfirmed_put:
            raise RuntimeError("cannot release an unconfirmed native PUT")
        if self.registration:
            self.native.checked("unregister", self.receiver, self.handle, self.registration)
            self.registration = VOID()
        if self.handle:
            # CANN 9.3 CS has no separate client Disconnect entry point.
            # Destruction retires the drained client connection / listener.
            self.native.checked("destroy", self.receiver, self.handle)
            self.handle = VOID()
