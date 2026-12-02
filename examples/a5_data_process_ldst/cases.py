"""One versioned test object and its physical byte ranges."""

from dataclasses import dataclass
import hashlib
import random

from pool import ALIGN, BACKING_BYTES, DATA_BYTES, GUARD

COUNT = 1024
SEED = 20261203
OBJECT = random.Random(SEED).randbytes(2 * ALIGN)
NODES = {"A": "a5dt-1", "B": "a5dt-2"}


def digest(data):
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Span:
    resource: str
    offset: int
    object_offset: int
    size: int

    @property
    def node(self):
        return self.resource[0]

    @property
    def medium(self):
        return self.resource[1:]

    @property
    def end(self):
        return self.offset + self.size

    @property
    def payload(self):
        return OBJECT[self.object_offset:self.object_offset + self.size]


@dataclass(frozen=True)
class Move:
    name: str
    direction: str
    intent: str
    executor: str
    source: Span
    target: Span

    def __post_init__(self):
        if (self.source.object_offset, self.source.size) != (self.target.object_offset, self.target.size):
            raise ValueError("a copy must name the same object interval at both ends")


AH0 = Span("Ahbm", 0, 0, ALIGN)
AH1 = Span("Ahbm", ALIGN, ALIGN, ALIGN)
AD0 = Span("Addr", 0, 0, ALIGN)
BD0 = Span("Bddr", 0, 0, ALIGN)
DDR_HOP = Span("Bddr", 2 * ALIGN + 512, ALIGN + 2048, COUNT)
INITIAL = (AH0, AH1, AD0)
HOST = (
    Move("host-write", "H2H", "ST", "A", AD0, BD0),
    Move("host-read", "H2H", "LD", "A", BD0, Span("Addr", ALIGN, 0, ALIGN)),
)
DEVICE = (
    Move("local-import", "local", "LD", "A", AH0, Span("Ahbm", 3 * ALIGN, 0, ALIGN)),
    Move("d2d-pull", "D2D", "LD", "B", AH0, Span("Bhbm", 0, 0, ALIGN)),
    Move("d2d-push", "D2D", "ST", "A", AH1, Span("Bhbm", ALIGN, ALIGN, ALIGN)),
    Move("ddr-write", "D2RH", "ST", "A", Span("Ahbm", ALIGN + 2048, ALIGN + 2048, COUNT), DDR_HOP),
    Move("ddr-readback", "RH2D", "LD", "A", DDR_HOP, Span("Ahbm", 2 * ALIGN + 4096, ALIGN + 2048, COUNT)),
)
PLAN = HOST + DEVICE


def image(resource, completed):
    """Expected entire owner allocation, including two untouched guard pages."""
    body = bytearray(DATA_BYTES)
    for span in (*INITIAL, *(move.target for move in completed)):
        if span.resource == resource:
            body[span.offset:span.end] = span.payload
    raw = GUARD + body + GUARD
    assert len(raw) == BACKING_BYTES
    return raw


def verify_image(resource, completed, actual):
    expected = image(resource, completed)
    if actual != expected:
        raise RuntimeError(f"{resource} owner allocation or guard disagrees with the expected bytes")
    return {"bytes": len(expected), "guard_bytes": 2 * ALIGN, "sha256": digest(expected)}
