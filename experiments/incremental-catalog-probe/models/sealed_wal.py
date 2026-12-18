#!/usr/bin/env python3
"""Bounded protocol model, not a storage implementation or a liveness proof."""
from collections import deque
from dataclasses import dataclass, replace
import hashlib
import json
import unittest


@dataclass(frozen=True)
class Claimer:
    cursor: int = 0
    phase: str = "seal"


@dataclass(frozen=True)
class State:
    log: tuple = ()
    old_slot: int = 0
    old_phase: str = "submit"
    acknowledged: tuple = ()
    claimers: tuple = (Claimer(), Claimer())
    owner: int = -1
    cut: int = 0
    adopted: tuple = ()
    new_ack: bool = False


@dataclass(frozen=True)
class WalRecord:
    """Canonical schema-only record for one durable catalog mutation."""

    scope: str
    epoch: str
    slot: int
    predecessor_digest: str
    logical_revision: int
    request_id: str
    action: str
    mutation: object
    mutation_digest: str
    receipt: dict
    intent: dict
    record_digest: str

    def body(self):
        return {
            "epoch": self.epoch,
            "intent": self.intent,
            "logical_revision": self.logical_revision,
            "mutation": self.mutation,
            "mutation_digest": self.mutation_digest,
            "predecessor_digest": self.predecessor_digest,
            "receipt": self.receipt,
            "request_id": self.request_id,
            "scope": self.scope,
            "slot": self.slot,
        }


def canonical_bytes(value):
    return json.dumps(
        value, ensure_ascii=True, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def make_record(scope, epoch, slot, predecessor_digest, logical_revision,
                request_id, mutation, table_id, action):
    """Render one record with receipt and outbox intent bound to its mutation."""
    mutation_digest = digest({"action": action, "mutation": mutation})
    receipt = {
        "logical_revision": logical_revision,
        "mutation_digest": mutation_digest,
        "request_id": request_id,
        "status": "committed",
        "table_id": table_id,
    }
    intent = {
        "logical_revision": logical_revision,
        "mutation_digest": mutation_digest,
        "projection": "catalog",
        "request_id": request_id,
    }
    record = WalRecord(
        scope=scope,
        epoch=epoch,
        slot=slot,
        predecessor_digest=predecessor_digest,
        logical_revision=logical_revision,
        request_id=request_id,
        action=action,
        mutation=mutation,
        mutation_digest=mutation_digest,
        receipt=receipt,
        intent=intent,
        record_digest="",
    )
    return replace(record, record_digest=digest(record.body()))


def validate_record(record):
    """Fail closed if the receipt, intent, or authenticated record body drifts."""
    assert record.scope and record.epoch and record.request_id
    assert record.slot >= 0
    assert record.logical_revision > 0
    assert len(record.predecessor_digest) == 64
    assert record.mutation_digest == digest(
        {"action": record.action, "mutation": record.mutation}
    )
    assert record.receipt == {
        "logical_revision": record.logical_revision,
        "mutation_digest": record.mutation_digest,
        "request_id": record.request_id,
        "status": "committed",
        "table_id": record.receipt.get("table_id"),
    }
    assert record.intent == {
        "logical_revision": record.logical_revision,
        "mutation_digest": record.mutation_digest,
        "projection": "catalog",
        "request_id": record.request_id,
    }
    assert record.record_digest == digest(record.body())


def set_claim(state, index, claim, **changes):
    claims = list(state.claimers)
    claims[index] = claim
    return replace(state, claimers=tuple(claims), **changes)


def successors(s, writes, seal_required=True, unique_claim=True):
    """Each transition is one local step or atomic store operation/response."""
    if s.old_phase == "submit" and s.old_slot < writes:
        yield replace(s, old_phase="pending")
    if s.old_phase == "pending":
        if s.old_slot == len(s.log):
            yield replace(s, log=s.log + ("data",), old_phase="reply")
        elif s.log[s.old_slot] == "seal":
            yield replace(s, old_phase="stopped")
    if s.old_phase == "reply":
        yield replace(s, old_phase="uncertain")
        yield replace(s, acknowledged=s.acknowledged + (s.old_slot,),
                      old_slot=s.old_slot + 1, old_phase="submit")
    if s.old_phase == "uncertain":
        # Recover only our exact deterministic data slot; no new candidate/sequence.
        assert s.log[s.old_slot] == "data"
        yield replace(s, acknowledged=s.acknowledged + (s.old_slot,),
                      old_slot=s.old_slot + 1, old_phase="submit")
    for index, claim in enumerate(s.claimers):
        if claim.phase == "seal":
            if not seal_required:
                yield set_claim(s, index, replace(claim, phase="cas"))
            elif claim.cursor == len(s.log):
                # PUT If-None-Match at the SAME next slot as the old writer.
                yield set_claim(s, index, replace(claim, phase="cas"), log=s.log + ("seal",))
            elif s.log[claim.cursor] == "data":
                yield set_claim(s, index, replace(claim, cursor=claim.cursor + 1))
            else:
                yield set_claim(s, index, replace(claim, phase="cas"))
        if claim.phase == "cas":
            if s.owner == -1:
                # Both claimers compare the same old HEAD version. Proposal has a nonce.
                yield set_claim(s, index, replace(claim, phase="reply"), owner=index, cut=claim.cursor)
            else:
                # A lost transport response does not prove our CAS ever reached storage.
                yield set_claim(s, index, replace(claim, phase="uncertain"))
                yield set_claim(s, index, replace(claim, phase="failed"))
        if claim.phase == "reply":
            yield set_claim(s, index, replace(claim, phase="uncertain"))
            yield set_claim(s, index, replace(claim, phase="adopted"), adopted=s.adopted + (index,))
        if claim.phase == "uncertain":
            if s.owner == index or (not unique_claim and s.owner != -1):
                yield set_claim(s, index, replace(claim, phase="adopted"), adopted=s.adopted + (index,))
            else:
                yield set_claim(s, index, replace(claim, phase="failed"))
    if s.owner in s.adopted and not s.new_ack:
        # One new-epoch create-only append, after recovered ownership admission.
        yield replace(s, new_ack=True)


def invariant(s, seal_required=True):
    if s.owner == -1:
        end = s.log.index("seal") if "seal" in s.log else len(s.log)
    else:
        end = s.cut
        if seal_required:
            assert s.log[end:] == ("seal",), "handoff must select the complete sealed prefix"
    assert all(slot < end and s.log[slot] == "data" for slot in s.acknowledged), \
        "an acknowledged old write disappeared from the selected history"
    assert len(set(s.acknowledged)) == len(s.acknowledged), "duplicate logical acknowledgment"
    assert len(s.adopted) <= 1, "two claimers adopted one epoch"
    assert all(owner == s.owner for owner in s.adopted), "foreign claim adopted after lost response"
    assert not s.new_ack or s.owner in s.adopted, "new epoch wrote before ownership admission"


def explore(writes=3, seal_required=True, unique_claim=True):
    initial = State()
    queue = deque([initial])
    paths = {initial: None}
    edges = 0
    terminal = 0
    while queue:
        state = queue.popleft()
        try:
            invariant(state, seal_required)
        except AssertionError as error:
            trace = []
            cursor = state
            while cursor is not None:
                trace.append(repr(cursor))
                cursor = paths[cursor]
            raise AssertionError(str(error) + "\n" + "\n".join(reversed(trace))) from error
        following = list(successors(state, writes, seal_required, unique_claim))
        edges += len(following)
        terminal += not following
        for candidate in following:
            if candidate not in paths:
                paths[candidate] = state
                queue.append(candidate)
        assert len(paths) < 500_000, "model budget exceeded"
    return {"writes": writes, "states": len(paths), "edges": edges, "terminal": terminal}


class Contract(unittest.TestCase):
    def test_record_binds_receipt_and_intent_to_one_mutation(self):
        record = make_record(
            "tenant=acme/metastore=hot",
            "epoch-claim-nonce",
            7,
            "a" * 64,
            42,
            "rename-42",
            {"old": "orders", "new": "customer_orders"},
            "table-1",
            "rename",
        )
        validate_record(record)
        self.assertEqual(record.receipt["logical_revision"], 42)
        self.assertEqual(record.intent["mutation_digest"], record.mutation_digest)
        self.assertEqual(record.receipt["request_id"], record.intent["request_id"])

    def test_record_rejects_tampered_receipt_or_scope(self):
        record = make_record(
            "tenant=acme/metastore=hot",
            "epoch-claim-nonce",
            7,
            "a" * 64,
            42,
            "rename-42",
            {"old": "orders", "new": "customer_orders"},
            "table-1",
            "rename",
        )
        with self.assertRaises(AssertionError):
            validate_record(replace(record, receipt={**record.receipt, "status": "pending"}))
        with self.assertRaises(AssertionError):
            validate_record(replace(record, scope="tenant=other/metastore=hot"))
        with self.assertRaises(AssertionError):
            validate_record(replace(record, mutation={"old": "tampered"}))

    def test_all_bounded_interleavings_preserve_acknowledged_prefix(self):
        for writes in (1, 2, 3, 4):
            report = explore(writes)
            self.assertGreater(report["terminal"], 0)

    def test_head_epoch_alone_does_not_fence_pending_append(self):
        with self.assertRaisesRegex(AssertionError, "acknowledged old write disappeared"):
            explore(1, seal_required=False)

    def test_epoch_without_claim_nonce_allows_false_adoption(self):
        with self.assertRaisesRegex(AssertionError, "(two claimers|foreign claim)"):
            explore(1, unique_claim=False)


if __name__ == "__main__":
    result = unittest.main(exit=False).result
    if not result.wasSuccessful():
        raise SystemExit(1)
    print(json.dumps({"model": "sealed-wal-bounded-v1", "scope": "abstract atomic store, no GC or auth",
                      "exploration": explore(4)}, sort_keys=True))
