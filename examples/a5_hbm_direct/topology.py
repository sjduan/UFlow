"""Pair A5 endpoints using the current CANN topology from each owner."""
import re
from dataclasses import dataclass

EID = re.compile(r"[0-9a-f]{32}")
PLANE = re.compile(r"plane_pg_([0-9]+)")


@dataclass(frozen=True)
class Endpoint:
    plane: str
    eid: str
    peer_eid: str | None


def candidates(document):
    pod = document.get("net_instance_id")
    if not isinstance(pod, str) or not re.fullmatch(r"superpod_[0-9]+", pod):
        raise ValueError("CANN did not identify a SuperPoD")
    planes = {}
    for raw in document["endpoint_list"]:
        if (raw.get("placement") != "device" or raw.get("protocol") != "ub_ctp"
                or not PLANE.fullmatch(raw.get("plane", ""))):
            continue
        eid = raw["comm_id"].lower().removeprefix("0x")
        peer = (raw.get("dst_eid") or "").lower().removeprefix("0x") or None
        if not EID.fullmatch(eid) or (peer and not EID.fullmatch(peer)):
            raise ValueError("invalid CANN device EID")
        if raw["plane"] in planes:
            raise ValueError("CANN returned an ambiguous EID for a plane")
        planes[raw["plane"]] = Endpoint(raw["plane"], eid, peer)
    if not planes:
        raise ValueError("no CANN device UB CTP plane")
    return pod, planes


def pair_endpoints(source, target):
    p_pod, p_planes = candidates(source)
    d_pod, d_planes = candidates(target)
    if p_pod != d_pod:
        raise ValueError("P and D are on different SuperPoDs")
    for plane in sorted(p_planes.keys() & d_planes.keys(), key=lambda x: int(PLANE.fullmatch(x)[1])):
        p, d = p_planes[plane], d_planes[plane]
        if p.eid != d.eid and p.peer_eid in (None, d.eid) and d.peer_eid in (None, p.eid):
            return p_pod, p, d
    raise ValueError("no mutually advertised CTP plane")
