"""Use the UFlow SDK records and the Run08 owner range arbiter."""

from dataclasses import asdict
import json
import time

from uflow.idl import AccessBinding, DataHandle, DataObject, DataPlacement, ResourceBinding, TransferEvent

from cases import INITIAL, NODES, OBJECT, PLAN, Span, digest
from pool import ALIGN, Region, Session


def fingerprint(value):
    return digest(json.dumps(value, sort_keys=True, separators=(",", ":")).encode())


class Catalog:
    """Each data process admits leases only for its own backing allocations."""

    def __init__(self, node, session, owned, completed=()):
        self.node = node
        self.session = session
        self.object = DataObject(1, session, "run08-copy", "user", len(OBJECT), "single_writer", 1,
                                 NODES["A"], str(len(OBJECT)), "uint8", "Live")
        self.owners = dict(owned)
        self.regions = {name: Region() for name in owned}
        self.placements = {}
        self.pending = {}
        self.completed = set(completed)
        self.unknown = set()
        for index, span in enumerate(INITIAL, 1):
            if span.resource in owned:
                self._seed(span, index)
        for move in completed:
            if move.target.resource in owned:
                self._seed(move.target, self._placement_id(move))

    @staticmethod
    def _placement_id(move):
        return 10 + PLAN.index(move)

    def _records(self, span, ident, state):
        owner = self.owners[span.resource]
        medium = span.medium
        provider = "fabric-v2-owner" if medium == "hbm" else "simpler-posix-shm"
        location = NODES[span.node]
        device = owner.get("device_index")
        target = f"{location}/device/{device}" if device is not None else location
        placement = DataPlacement(
            ident, self.object.object_id, medium, target, location, "provider_slice",
            span.object_offset, span.size, state, node_id=location, provider_id=provider,
            provider_session_id=self.session, addressability="provider_owned",
        )
        resource = ResourceBinding(ident, ident, provider, self.session, fingerprint(owner),
                                   owner["generation"], span.offset, span.size, state)
        return placement, resource

    def _seed(self, span, ident):
        placement, binding = self._records(span, ident, "Committed")
        self.placements[ident] = (span, placement, binding)
        region = self.regions[span.resource]
        lo = span.offset // ALIGN
        hi = (span.end + ALIGN - 1) // ALIGN
        region.next_version += 1
        region.slots[lo:hi] = [(region.next_version, digest(span.payload), "Committed")] * (hi - lo)

    def _source(self, span):
        for stored, placement, binding in self.placements.values():
            if (stored.resource == span.resource and stored.offset <= span.offset
                    and span.end <= stored.end
                    and stored.object_offset + span.offset - stored.offset == span.object_offset):
                return placement, binding
        raise ValueError("read has no committed placement")

    def _grant(self, move, span, mode, actor, path):
        if (span.offset < 0 or span.end > 4 * ALIGN or span.size <= 0
                or actor["node"] != NODES[move.executor] or actor["session"] != self.session):
            raise ValueError("invalid physical interval or accessor")
        if actor["generation"] != 1 or self.owners[span.resource]["generation"] != 1:
            raise ValueError("stale generation")
        placement, binding = (self._source(span) if mode == "r"
                              else self._records(span, self._placement_id(move), "Reserved"))
        if mode == "w":
            for stored, _, _ in self.placements.values():
                if stored.resource == span.resource and stored.offset < span.end and span.offset < stored.end:
                    raise ValueError("copy target overlaps a committed extent")
        envelope = (span.offset // ALIGN) * ALIGN
        length = ((span.end + ALIGN - 1) // ALIGN) * ALIGN - envelope
        region = self.regions[span.resource]
        session = Session("data", {
            "access_mode": mode, "client_session": self.session,
            "block_id": binding.binding_id, "generation": binding.binding_generation,
        }, time.monotonic() + 45)
        identity = region.acquire(session, 2 * PLAN.index(move) + (mode == "w") + 1,
                                  envelope, length, mode)
        access = AccessBinding(
            identity["lease_generation"], placement.placement_id, binding.binding_id,
            actor["node"], "run08-data-process", self.session, fingerprint(actor),
            actor["generation"], binding.binding_generation, path["operands"][mode],
            path["transport"], "read" if mode == "r" else "write", span.offset,
            span.size, "Active",
        )
        handle = DataHandle(access.access_binding_id, self.object.object_id, placement.placement_id,
                            identity["lease_generation"], access.access_mode, access.access_kind)
        return {"move": move.name, "span": asdict(span), "content_version": self.object.content_version,
                "object": asdict(self.object), "placement": asdict(placement), "resource": asdict(binding),
                "access": asdict(access), "handle": asdict(handle), "lease": identity}

    def admit(self, move, actor, path):
        if move in self.completed or move in self.pending or self.unknown:
            raise ValueError("cannot replay completed, active or quarantined work")
        self.pending[move] = grants = []
        try:
            for span, mode in ((move.source, "r"), (move.target, "w")):
                if span.resource in self.owners:
                    grants.append(self._grant(move, span, mode, actor, path))
        except BaseException:
            self.abort(move)
            raise
        return grants

    def _active(self, move):
        for grant in self.pending[move]:
            span = Span(**grant["span"])
            region = self.regions[span.resource]
            yield grant, span, region, region.leases[grant["lease"]["lease_id"]]

    def abort(self, move):
        for _, _, region, lease in self._active(move):
            region.release(lease)
        del self.pending[move]

    def quarantine(self, move):
        for _, _, region, lease in self._active(move):
            region.unknown(lease)
        self.unknown.add(move)

    def publish(self, move, receipt, verification):
        if move in self.unknown or receipt["bytes_done"] != move.target.size or not verification:
            raise ValueError("native completion and owner visibility are required")
        placements = []
        for grant, span, region, lease in self._active(move):
            if lease.write:
                region.publish(lease, digest(span.payload))
                placement = DataPlacement(**{**grant["placement"], "state": "Committed"})
                resource = ResourceBinding(**{**grant["resource"], "state": "Committed"})
                self.placements[placement.placement_id] = (span, placement, resource)
                placements.append({"placement": asdict(placement), "resource": asdict(resource),
                                   "content_version": self.object.content_version})
            else:
                region.release(lease)
        self.completed.add(move)
        del self.pending[move]
        return placements

    def snapshot(self):
        return [{"span": asdict(span), "placement": asdict(placement), "resource": asdict(binding),
                 "version": self.object.content_version}
                for span, placement, binding in self.placements.values()]


def check_grants(move, grants, actor, owners, path):
    """Validate the pair of owner-issued authorizations before native submission."""
    for span, mode in ((move.source, "read"), (move.target, "write")):
        rows = [g for g in grants if g["span"] == asdict(span) and g["access"]["access_mode"] == mode]
        if len(rows) != 1:
            raise ValueError("each native operand requires exactly one owner lease")
        grant, = rows
        access, binding, lease = grant["access"], grant["resource"], grant["lease"]
        if (grant["move"] != move.name or grant["content_version"] != 1
                or binding["provider_session_id"] != actor["session"]
                or binding["provider_resource_id"] != fingerprint(owners[span.resource])
                or access["source_binding_id"] != binding["binding_id"]
                or access["source_binding_generation"] != binding["binding_generation"]
                or access["access_binding_generation"] != actor["generation"]
                or lease["client_session"] != actor["session"] or lease["generation"] != binding["binding_generation"]
                or access["accessor_node_id"] != actor["node"] or access["accessor_resource_id"] != fingerprint(actor)
                or access["access_kind"] != path["operands"][mode[0]]
                or access["transport_kind"] != path["transport"]
                or lease["mode"] != mode[0] or lease["offset"] > span.offset
                or lease["offset"] + lease["nbytes"] < span.end
                or (access["allowed_offset_bytes"], access["allowed_bytes"]) != (span.offset, span.size)):
            raise ValueError("owner lease does not authorize this exact operand")
    if len(grants) != 2:
        raise ValueError("unexpected extra operand authorization")


def native_event(move, path, started):
    now = time.time_ns()
    return asdict(TransferEvent(
        PLAN.index(move) + 1, PLAN.index(move) + 1, "complete", path["completion"], move.source.size,
        started, started, now, (now - started) / 1000, 0.0, path["engine"],
        path["transport"], bool(path.get("fallback_reason")), path.get("fallback_reason", ""), "", "",
    ))
