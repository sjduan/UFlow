"""Run08's in-process UFlow control plane for two existing rank allocations.

The catalog owns placement and lease metadata. The rank owns the original ACL
allocation, HIXL link and native completion. This demo has no payload API.
"""
from dataclasses import dataclass, replace
from time import time_ns

from uflow.idl import AccessBinding, DataHandle, DataObject, DataPlacement, ResourceBinding, TransferEvent

PROVIDER = "simpler-owner/hixl-ctp"
TRANSPORT = "DEV_NET/UB_CTP"
MAX_U64 = (1 << 64) - 1


@dataclass(frozen=True)
class RankRegion:
    role: str
    host: str
    device: int
    pid: int
    va: int
    size: int
    lease: str
    context: str

    @property
    def identity(self):
        return (self.host, self.device, self.pid, self.context, self.va, self.size, self.lease)


@dataclass(frozen=True)
class Access:
    session: str
    generation: int
    source: AccessBinding
    target: AccessBinding


@dataclass(frozen=True)
class Segment:
    src_offset: int
    dst_offset: int
    size: int


def _integer(value, minimum=0, maximum=MAX_U64):
    return type(value) is int and minimum <= value <= maximum


def _check_range(offset, size, base, capacity):
    if not _integer(offset) or not _integer(size, 1) or offset < base or size > capacity:
        raise ValueError("segment outside binding")
    if offset - base > capacity - size:
        raise ValueError("segment outside binding")


class DirectSession:
    """One paired rank incarnation, one link, one in-flight batch.

    Once the native call can have started, an unknown result holds both leases
    for the rest of the demo. Only a native success and the destination's
    verification publish data. A verified native stop permits ordinary close.
    """

    def __init__(self, session, generation=1):
        if not isinstance(session, str) or not session or not _integer(generation, 1, MAX_U64 - 1):
            raise ValueError("session and generation required")
        self.session = session
        self.generation = generation
        self.regions = {}
        self.objects = {}
        self.placements = {}
        self.bindings = {}
        self.handles = {}
        self.access = None
        self.connects = 0
        self.state = "admitting"
        self.active = None
        self.events = []
        self.published = 0
        self.closed_ranks = set()

    def register(self, region):
        if self.state != "admitting" or self.access is not None:
            raise ValueError("registration closed")
        if (not isinstance(region, RankRegion) or region.role not in ("P", "D")
                or region.role in self.regions or not region.host or not region.context or not region.lease
                or not _integer(region.device) or not _integer(region.pid, 1)
                or not _integer(region.va, 1) or not _integer(region.size, 1)
                or region.size - 1 > MAX_U64 - region.va):
            raise ValueError("invalid or duplicate rank region")
        if self.regions and next(iter(self.regions.values())).host == region.host:
            raise ValueError("Demo 2 requires independent hosts")
        resource_id = repr(region.identity)
        rid = 1 if region.role == "P" else 2
        self.objects[region.role] = DataObject(
            rid, self.session, region.role, "rank-vmm", region.size, "single_writer",
            1 if region.role == "P" else 0, region.host, "", "uint8",
            "ready" if region.role == "P" else "uncommitted",
        )
        self.placements[region.role] = DataPlacement(
            rid, rid, "hbm", f"{region.host}/npu:{region.device}", self.session,
            "owner_device_va", 0, region.size, "active", node_id=region.host,
            provider_id=PROVIDER, provider_session_id=self.session, addressability="device_only",
            topology_generation=self.generation, capability_generation=self.generation,
        )
        self.bindings[region.role] = ResourceBinding(
            rid, rid, PROVIDER, self.session, resource_id, self.generation, 0, region.size, "active",
        )
        self.handles[region.role] = DataHandle(
            rid, rid, rid, rid, "read" if rid == 1 else "write", self.session,
        )
        self.regions[region.role] = region

    def grant(self, source_range, target_range):
        """Discover and bind both registered ranges once before native PUT."""
        if self.state != "admitting" or self.access is not None or self.regions.keys() != {"P", "D"}:
            raise ValueError("need both owner bindings and no prior grant")
        granted = []
        for role, mode, (offset, size) in zip(("P", "D"), ("read", "write"), (source_range, target_range)):
            resource = self.bindings[role]
            _check_range(offset, size, resource.allowed_offset_bytes, resource.allowed_bytes)
            granted.append(AccessBinding(
                access_binding_id=resource.binding_id,
                placement_id=resource.placement_id,
                source_binding_id=resource.binding_id,
                accessor_node_id=self.regions["P"].host,
                accessor_provider_id=PROVIDER,
                accessor_provider_session_id=self.session,
                accessor_resource_id=self.bindings["P"].provider_resource_id,
                access_binding_generation=self.generation,
                source_binding_generation=resource.binding_generation,
                access_kind="direct_submit",
                transport_kind=TRANSPORT,
                access_mode=mode,
                allowed_offset_bytes=offset,
                allowed_bytes=size,
                state="active",
            ))
        self.access = Access(self.session, self.generation, *granted)
        return self.access

    def connected(self, access):
        if self.state != "admitting" or self.connects:
            raise ValueError("a fresh session must connect exactly once")
        self._check_access(access)
        self.connects = 1
        self.state = "ready"

    def _check_access(self, access):
        if (not isinstance(access, Access) or access.session != self.session
                or access.generation != self.generation or access != self.access):
            raise ValueError("stale or foreign access binding")

    def check_segments(self, access, segments):
        self._check_access(access)
        segments = tuple(segments)
        if not 1 <= len(segments) <= 32:
            raise ValueError("batch must have 1-32 segments")
        for segment in segments:
            if not isinstance(segment, Segment):
                raise ValueError("invalid segment")
            for offset, binding in ((segment.src_offset, access.source), (segment.dst_offset, access.target)):
                _check_range(offset, segment.size, binding.allowed_offset_bytes, binding.allowed_bytes)
        ranges = sorted((seg.dst_offset, seg.dst_offset + seg.size) for seg in segments)
        if any(left[1] > right[0] for left, right in zip(ranges, ranges[1:])):
            raise ValueError("batch has overlapping destination segments")
        return segments

    def begin(self, access, batch_id, segments):
        if self.state != "ready" or self.active is not None:
            raise ValueError("session does not admit PUT")
        if not _integer(batch_id, 1) or batch_id != len(self.events) + 1:
            raise ValueError("unexpected batch sequence")
        segments = self.check_segments(access, segments)
        self.active = (batch_id, sum(seg.size for seg in segments), time_ns())
        self.state = "in_flight"
        return segments

    def native_completion(self, batch_id, *, confirmed):
        if self.state != "in_flight" or self.active is None or self.active[0] != batch_id:
            raise ValueError("completion does not own active batch")
        if type(confirmed) is not bool:
            raise ValueError("invalid completion proof")
        _, size, started = self.active
        event = TransferEvent.from_response({
            "event_id": str(batch_id), "plan_id": str(batch_id),
            "event_status": "complete" if confirmed else "unknown",
            "bytes_done": str(size if confirmed else 0),
            "completion_kind": "native_sync" if confirmed else "unconfirmed",
            "submitted_at_ns": str(started), "started_at_ns": str(started),
            "completed_at_ns": str(time_ns() if confirmed else 0),
            "actual_engine": PROVIDER, "actual_path": TRANSPORT,
        })
        self.events.append(event)
        self.state = "awaiting_readback" if confirmed else "unknown"
        return event

    def visible(self, batch_id, *, verified):
        if self.state != "awaiting_readback" or self.active is None or self.active[0] != batch_id:
            raise ValueError("visibility requires matching native completion")
        if type(verified) is not bool:
            raise ValueError("invalid verification proof")
        self.active = None
        if verified:
            self.published = batch_id
        self.objects["D"] = replace(
            self.objects["D"], content_version=self.published, state="ready" if verified else "invalid",
        )
        self.state = "ready" if verified else "invalid"

    def begin_retire(self):
        if self.state not in ("admitting", "ready", "invalid", "awaiting_readback"):
            raise ValueError("unconfirmed native obligation retains both leases")
        self.state = "draining"

    def owner_closed(self, role):
        """Call only after that rank disconnects, deregisters and frees."""
        if self.state != "draining" or role not in self.regions or role in self.closed_ranks:
            raise ValueError("unexpected owner retirement receipt")
        self.closed_ranks.add(role)
        self.bindings[role] = replace(self.bindings[role], state="closed")
        self.placements[role] = replace(self.placements[role], state="closed")
        self.handles.pop(role)
        if self.closed_ranks == self.regions.keys():
            self.generation += 1
            self.access = None
            self.active = None
            self.state = "retired"
