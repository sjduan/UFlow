"""Prepare the synthetic input and independent full-allocation oracle on Host."""
import argparse
import hashlib
import json
from pathlib import Path

from uflow_session import Segment

SIZE = 12 * 1024
# These are Run 011's two owner-local PUT batches, in source/target/length order.
BATCHES = (
    (Segment(256, 512, 64), Segment(1024, 2048, 4096), Segment(8192, 9216, 128)),
    (Segment(128, 64, 64), Segment(9216, 10624, 512), Segment(11872, 11800, 32)),
)
TOTAL = 4896


def digest(data):
    return hashlib.sha256(data).hexdigest()


def envelope(side):
    offsets = [(getattr(s, f"{side}_offset"), s.size) for batch in BATCHES for s in batch]
    first = min(offset for offset, _ in offsets)
    return first, max(offset + length for offset, length in offsets) - first


def prepare(directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    # Use a non-periodic source and a distinct, position-dependent guard.
    source = hashlib.shake_256(b"Run08 Demo2 source v1").digest(SIZE)
    initial = hashlib.shake_256(b"Run08 Demo2 destination guard v1").digest(SIZE)
    expected = bytearray(initial)
    images = {"source.bin": source, "destination-0.bin": initial}
    touched = set()
    stages = []
    for number, batch in enumerate(BATCHES, 1):
        for segment in batch:
            start, end = segment.dst_offset, segment.dst_offset + segment.size
            if not (0 < start < end <= SIZE and 0 < segment.src_offset <= SIZE - segment.size):
                raise ValueError("invalid historical segment")
            if touched.intersection(range(start, end)):
                raise ValueError("unexpected overlapping historical segments")
            touched.update(range(start, end))
            expected[start:end] = source[segment.src_offset:segment.src_offset + segment.size]
        images[f"destination-{number}.bin"] = bytes(expected)
        stages.append({"batch": number, "changed_ranges": len(batch),
                       "supposed_written_bytes": len(touched), "guard_bytes": SIZE - len(touched)})
    if len(touched) != TOTAL:
        raise ValueError("unexpected Run 011 byte count")
    for name, content in images.items():
        (directory / name).write_bytes(content)
    (directory / "input-manifest.json").write_text(
        json.dumps({"allocation_bytes": SIZE, "payload_bytes": TOTAL,
                    "sha256": {name: digest(data) for name, data in images.items()},
                    "stages": stages}, indent=2) + "\n", encoding="utf-8",
    )


def read_images(directory):
    directory = Path(directory)
    manifest = json.loads((directory / "input-manifest.json").read_text())
    names = ("source.bin", "destination-0.bin", "destination-1.bin", "destination-2.bin")
    images = {name: (directory / name).read_bytes() for name in names}
    if any(len(data) != SIZE or digest(data) != manifest["sha256"][name] for name, data in images.items()):
        raise ValueError("prepared image fingerprint mismatch")
    return images


def verify_image(actual, expected, batch_id):
    if len(actual) != SIZE or len(expected) != SIZE or actual != expected:
        raise ValueError(f"batch {batch_id}: full destination including guards mismatches")
    written = sum(s.size for batch in BATCHES[:batch_id] for s in batch)
    return {"batch": batch_id, "bytes_verified": SIZE, "written_bytes": written,
            "guard_bytes": SIZE - written, "sha256": digest(actual)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    prepare(parser.parse_args().output)
