"""Issue both owner leases before one native submission, then verify visibility."""

from dataclasses import asdict
import time

from cases import NODES, PLAN, digest, image
from contract import check_grants, native_event
from pool import emit


def run_step(wire, node, catalog, move, actors, owners, path, execute, verify):
    actor = actors[move.executor]
    grants = catalog.admit(move, actor, path)
    attempted = False
    try:
        both = grants + wire.checkpoint(move.name + "-grants", grants)
        check_grants(move, both, actor, owners, path)
        emit("authorized", move=move.name, direction=move.direction, intent=move.intent,
             actor=actor, grants=both, node=NODES[node])
        if wire.checkpoint(move.name + "-authorized", True) is not True:
            raise RuntimeError("peer did not approve both native operands")
        attempted = True
        local_receipt = None
        submission_error = None
        if node == move.executor:
            started = time.time_ns()
            try:
                witness = execute()
                local_receipt = {"event": native_event(move, path, started), "witness": witness}
                emit("native_complete", move=move.name, actor=actor, receipt=local_receipt)
            except Exception as exc:
                submission_error = exc
                local_receipt = {"error": f"{type(exc).__name__}: {exc}"}
        peer_receipt = wire.checkpoint(move.name + "-receipt", local_receipt)
        receipt = local_receipt if node == move.executor else peer_receipt
        if receipt and receipt.get("error"):
            raise RuntimeError(f"{move.name} native submission failed: {receipt['error']}") from submission_error
        if (not receipt or receipt["event"]["status"] != "complete"
                or receipt["event"]["bytes_done"] != move.target.size
                or receipt["event"]["plan_id"] != PLAN.index(move) + 1
                or (local_receipt is not None) == (peer_receipt is not None)):
            raise RuntimeError("one matching native completion is required")
        after = (*catalog.completed, move)
        names = {move.source.resource, move.target.resource}
        verification_error = None
        try:
            local_proof = {name: verify(name, after) for name in sorted(names & catalog.owners.keys())}
        except Exception as exc:
            verification_error = exc
            local_proof = {"error": f"{type(exc).__name__}: {exc}"}
        remote_proof = wire.checkpoint(move.name + "-visible", local_proof)
        if err := local_proof.get("error") or remote_proof.get("error"):
            raise RuntimeError(f"{move.name} owner verification failed: {err}") from verification_error
        if local_proof.keys() & remote_proof.keys():
            raise RuntimeError("two authorities claimed the same original allocation")
        verification = {**local_proof, **remote_proof}
        if set(verification) != names or any(
            found["sha256"] != digest(image(name, after))
            or found["owner"] != owners[name]["fingerprint"]
            for name, found in verification.items()
        ):
            raise RuntimeError("original allocation verification did not match the transfer")
        placements = catalog.publish(move, receipt["event"], verification)
    except BaseException:
        if attempted:
            catalog.quarantine(move)
            emit("quarantined", move=move.name, source=asdict(move.source), target=asdict(move.target),
                 node=NODES[node])
        else:
            catalog.abort(move)
        raise
    emit("published", move=move.name, node=NODES[node], content_version=catalog.object.content_version,
         placements=placements, receipt=receipt, original_owner_checks=verification)
    return {"move": move.name, "path": path, "completion": receipt, "owner_checks": verification}
