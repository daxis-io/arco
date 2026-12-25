#!/usr/bin/env python3
"""Bounded model of the proposed attached catalog writer; not an implementation.

One abstract store holds HEAD and named log slots. Every storage request is
atomic. A sent request stays in the network until it can no longer succeed, so
it may arrive late, arrive again, or land without its sender learning about it.
Any actor may stop for ever at any step; a restarted one loses its memory.
Breadth-first search visits every interleaving of each small scenario and
prints the shortest trace to a broken property.

Known limit, kept as a test: an answer counts as started once its last
permission check passes, even if its first byte leaves later. It may therefore
leave after a revoke is confirmed. No check that starts after the confirmation
may pass on the old position, and no write approved under it may commit. The
same limit holds for a tenant disable.

A group's results must equal running its commands one at a time in arrival
order, all taking effect at one publication. A separate serial oracle decides.
A group that saved nothing and holds a refusal first confirms that the state it
started from is still current. A group of replays alone skips only that. If an
earlier attempt had to be stopped, its receipt is looked up again behind the
seal, and the final check applies as to every answer.

PF is judged from the reads that storage served after the check for an answer
began. It must have read a log end, then the tenant's identity, and the same end
again if that identity was new. A log end is a HEAD in direct mode, or a HEAD in
log mode and the slots after it up to the first that does not exist. Behind a
seal it takes another read of HEAD that still names the same epoch and claim. A
value from memory is never evidence, even if it is right.

A permission change is a slot of its own and makes no revision. Slot numbers and
revisions count separately. A position is the number of a permission ledger
entry; it stands for the whole settled prefix up to that entry. The position in
HEAD belongs to the last folded slot.

Not modelled: liveness beyond the goals below, clocks, retry windows, real
object-store behaviour, byte formats, size limits and content digests
(identities are assumed unique). Caller identity is part of each receipt; how a
caller proves it is not modelled. For permission changes, also not modelled:
- Who may make a change, the audit record, and how the ledger prefix is proven.
  The ledger is one list, so two entries can never share a position, and a slot
  that names another entry at the same position cannot occur.
- Table data fences. Settling or blocking every admitted commit is one step, and
  so is the check that admits one. A write revoke also denies the ordinary
  callers of the catalog here, which is stricter than the design.
- How a tenant disable stops earlier attempts. The model takes over in log mode
  and writes HEAD in direct mode; the design only says that it must be done.
- How little an owner may fold. It folds everything it has checked when the log
  is full; only the background folder stops at any slot.
- That a waiting revoke gets the first free place before ordinary commits, and
  the owner's cheaper check of its next slot alone. Checks here are full reads.
- Every run to its end. Ownership attempts are bounded, so where two servers
  compete for the log some runs stop before a change is confirmed. Such a case
  needs one complete run that confirms; `cannot_confirm` counts the states
  from which no run can. Cases with a goal need it from every state.
- A slot that names the wrong slot before it: no case shows the harm. The
  restore generation in a slot, and packing HEAD's own revisions at attach.
"""
from collections import deque
from functools import lru_cache
from itertools import product
import json
import re
import sys
import time
from typing import Any, NamedTuple
import unittest

# --- Store -----------------------------------------------------------------


class Record(NamedTuple):  # administrative; no caller's command can look like one
    kind: str  # "intent" to block table data commits, or "done"
    seq: int  # the write revoke it belongs to


class Commit(NamedTuple):
    rev: int
    root: tuple
    digest: tuple
    prev: Any  # digest of the slot before it
    parent: Any  # root this revision was built on
    cmds: tuple
    perm: int  # permission position after this slot
    num: int = 0  # slot number inside its epoch
    records: tuple = ()


class Perm(NamedTuple):  # a permission change; it makes no revision
    rev: int  # the unchanged revision and root it leaves as current
    root: Any
    digest: tuple
    prev: Any
    old: int
    perm: int
    num: int = 0
    cmds: tuple = ()  # always empty
    records: tuple = ()  # a record here is damage; only a broken variant writes one


class Seal(NamedTuple):  # its name gives the allocation, epoch and claim it closes
    last: int  # number of the last slot, -1 if there is none
    digest: Any
    rev: int
    root: Any
    perm: int


class End(NamedTuple):  # one end of the log, as a process knows it
    num: int  # the number the next slot takes
    rev: int
    digest: Any
    root: Any
    perm: int


MARKER = "marker"


class Head(NamedTuple):
    n: int = 0  # change counter
    mode: str = "direct"
    inc: int = 0  # allocation and incarnation, one identity here
    epoch: int = 0
    claim: Any = None
    base: int = 0  # revision the active epoch began from
    done: int = 0  # slots folded in the oldest epoch that is not fully folded
    hist: tuple = ()  # folded revisions; packs and archive are one sequence here
    root: Any = None  # root of the last folded revision
    digest: Any = None  # digest of the last folded slot, of either kind
    tip: tuple = (None, None, 0)  # digest, root and position the active epoch starts from
    packs: tuple = ()  # names of the packs that hold folded slots
    closed: tuple = ()  # (epoch, claim, slots) not yet folded
    perm: int = 0  # permission position after the last folded slot


class Put(NamedTuple):  # create only if the name is empty
    name: tuple
    value: Any
    by: tuple


class Pack(NamedTuple):  # store an immutable pack; repeating it changes nothing
    name: tuple
    by: tuple


class Mark(NamedTuple):  # replace a slot only if it still holds `seen`
    name: tuple
    seen: Any
    by: tuple


class Cas(NamedTuple):  # replace HEAD only if its bytes equal `expected`
    expected: Head
    new: Head
    version: int  # hidden from the store: which HEAD write was really read
    by: tuple
    kind: str


class Append(NamedTuple):  # add a permission ledger entry if its place is empty
    seq: int
    entry: tuple
    by: tuple


class Actor(NamedTuple):
    role: str
    phase: str = "idle"
    todo: tuple = ()
    head: Any = None
    version: int = 0  # checker's note of which HEAD write `head` came from
    hist: tuple = ()
    mine: Any = None  # identity of the epoch this process adopted
    req: Any = None
    seal: Any = None
    pack: Any = None  # pack this process has checked in storage
    published: int = 0  # revision that carries this group, 0 if none
    results: tuple = ()
    then: str = ""  # what a latest read is for
    lhead: Any = None
    lhist: tuple = ()
    saw: tuple = ()
    attempt: int = 0
    began: int = 0
    perm: int = 0
    check: bool = False  # checker's note: the check began after a confirmed revoke
    disabled: bool = False  # checker's note: it began with the tenant recorded as disabled
    entry: int = 0  # ledger place this process believes its request has
    seen: Any = None  # last tenant identity sequence this process read
    blocked: bool = False  # this process has settled or blocked the table data commits
    pin: Any = None  # log end pinned by a final check
    basis: Any = None  # checker's note: the known result that the last check began with
    known: Any = None  # checker's note: last identity sequence really read
    reads: tuple = ()  # checker's note: what the running final check really read
    trail: Any = None  # checker's note: HEAD and slots it read so far towards a log end
    joint: bool = False  # checker's note: once in this check, everything allowed the answer
    looked: bool = False
    runs: int = 0  # restarts, folds or reads still allowed
    limit: int = 0  # raises the scenario's cap on ownership attempts


class State(NamedTuple):
    head: Head
    slots: tuple = ()
    packs: tuple = ()
    net: frozenset = frozenset()
    actors: tuple = ()
    # Everything below is known to the checker, never to an actor.
    ledger: tuple = ()  # settled permission entries (request, kind); part of storage
    tenant: int = 0  # tenant identity sequence, disabled when odd
    truth: tuple = ()  # commits and permission changes in the order storage accepted them
    acks: tuple = ()
    granted: tuple = ()
    gone: tuple = ()  # used slot names that are empty again
    version: int = 0
    confirmed: int = 0  # highest ledger entry whose change was confirmed
    told: tuple = ()  # every ledger entry whose own change was confirmed
    stopped: bool = False  # the tenant disable was reported complete
    bad: tuple = ()


class Rules(NamedTuple):
    """The defaults are the proposed design."""
    counter: bool = True
    seal: bool = True
    detach_seals: bool = True
    claim: str = "attempt"  # or "process", or "shared"
    seal_match: str = "full"  # or "epoch", or "none"
    seal_checks: tuple = Seal._fields
    receipts: bool = True
    lookup_after_fence: bool = True
    same_slot: bool = True
    same_bytes: bool = True
    compare_bytes: bool = True
    fresh_head: bool = True
    wait_for_lower: bool = True
    used_names: str = "marker"  # or "delete"
    marker_after_fold: bool = True
    marker_exact: bool = True
    marker_restarts: bool = True
    fold_conditional: bool = True
    pack_first: str = "checked"  # or "assumed", or "never"
    fold_keeps_root: bool = True
    fold_keeps_digest: bool = True
    fold_keeps_perm: bool = True
    takeover_reads_perm: bool = True
    empty_epoch_keeps_perm: bool = True
    attach_reads_perm: bool = True
    claim_keeps_perm: bool = True
    claim_folds_perm: bool = False
    detach_folds_perm: bool = True
    perm_makes_revision: bool = False
    slot_checks: tuple = ("num", "rev", "root", "digest", "perm")
    seal_counts_perm: bool = True
    perm_fold_needs_pack: bool = False
    confirm_perm: bool = True
    replay_checked: bool = True
    refuse_moved: bool = False
    ledger_lookup: bool = True
    prefix_proof: str = "entry"  # or "number", or "none"
    intents: str = "passed"  # or "own", or "none"
    records: str = "record"  # or "key"
    intent_slot: str = "commit"  # or "permission"
    intent_first: bool = True
    wait_for_blocking: bool = True
    completion_blocks: bool = True
    identity: str = "after"  # or "unconfirmed", "first", or "cached"
    skip: tuple = ()  # broken: this kind of answer skips this step of its final check
    disable_settles: bool = True
    token_slot: str = "commit"  # or "newest", or "formula"
    commits_stop_early: bool = True
    reserve_takes_commits: bool = True
    closed_count: bool = True
    perm_limit: bool = True
    seal_always: bool = True
    owner_folds: bool = True
    final_check: str = "fresh"  # or "cached", or "none"
    token_check: bool = True
    staged_receipts: bool = True
    confirm: str = "any-refusal"  # or "all-refused", or "none"
    make_room: bool = True
    compact_packs: bool = True
    folder_makes_room: bool = True
    takeover_makes_room: bool = True
    merge_keeps: tuple = ("root", "digest", "perm")
    drop_empty: str = "no-slots"  # or "never", or "no-commits"
    arrival_order: bool = True
    clean_refusal: bool = True
    read_after_arrival: bool = True
    receipt_caller: bool = True


class Scenario(NamedTuple):
    name: str
    actors: tuple
    head: Head
    slots: tuple = ()
    truth: tuple = ()
    packs: tuple = ()
    acked: bool = True
    cached: Any = None  # an older HEAD a broken reader still holds
    clean: bool = False
    perms: bool = False
    errors: bool = False
    attempts: int = 1  # ownership attempts allowed to each process
    closed_limit: int = 4
    pack_limit: int = 2
    confirmed: int = 0
    ledger: tuple = ()
    tenant: Any = None  # first identity sequence, None if the case ignores tenants
    slot_limit: int = 99  # places for unfolded slots and closed epochs
    commit_limit: int = 99  # where ordinary commits stop
    parallel: int = 0
    goal: int = 0  # confirming exactly this ledger entry must stay reachable
    ends: int = 0  # some complete run must confirm it; others may run out of attempts
    must_see: tuple = ()
    never: tuple = ()


def identity(head):
    return head.inc, head.epoch, head.claim


def locate(head, count):
    """Name of the slot that follows `count` slots HEAD has not folded."""
    number = head.done + count
    for epoch, claim, slots in head.closed:
        if number < slots:
            return head.inc, epoch, claim, number
        number -= slots
    return head.inc, head.epoch, head.claim, number


def next_name(head, hist):
    return locate(head, len(hist) - len(head.hist))


def is_folded(head, name):
    """HEAD no longer needs this slot: it is folded, or a seal of a finished epoch."""
    epochs = [(epoch, claim) for epoch, claim, _ in head.closed]
    if head.mode == "log":
        epochs.append((head.epoch, head.claim))
    if name[0] != head.inc or name[1:3] not in epochs:
        return True
    return name[1:3] == epochs[0] and name[3] < head.done


def get(slots, name):
    for key, value in slots:
        if key == name:
            return value
    return None


def put(slots, name, value):
    return tuple(sorted([item for item in slots if item[0] != name] + [(name, value)],
                        key=lambda item: repr(item[0])))


def end_of(head, hist):
    """The log end after `hist`: folded revisions, then checked unfolded slots."""
    if head.mode == "direct":
        return End(0, len(head.hist), head.digest, head.root, head.perm)
    unfolded = hist[len(head.hist):]
    number = head.done + len(unfolded) - sum(slots for _, _, slots in head.closed)
    if number == 0:
        return End(0, head.base, *head.tip)
    if unfolded:
        last = unfolded[-1]
        return End(last.num + 1, last.rev, last.digest, last.root, last.perm)
    return End(number, len(head.hist), head.digest, head.root, head.perm)


def follows(head, hist, slot, rules):
    """Check what a slot states against its name and the slot before it."""
    end, commit = end_of(head, hist), isinstance(slot, Commit)
    right = {
        "num": slot.num == next_name(head, hist)[3],
        "rev": slot.rev == end.rev + commit,
        "root": (slot.parent if commit else slot.root) == end.root,
        "digest": slot.prev == end.digest,
        "perm": slot.perm >= end.perm if commit else slot.old == end.perm < slot.perm}
    return all(right[field] for field in rules.slot_checks)


def denied(ledger, perm):
    """Does this ledger prefix deny the ordinary callers?"""
    kinds = [kind for _, kind in ledger[:perm] if kind != "other"]
    return bool(kinds) and kinds[-1] != "grant"


def is_complete(hist, seq, rules):
    """Did a commit record that blocking for this write revoke is complete?"""
    if rules.records == "key":
        return any(cmd[1] == f"done-{seq}" for slot in hist for cmd in slot.cmds)
    return any(isinstance(slot, Commit) and Record("done", seq) in slot.records for slot in hist)


@lru_cache(maxsize=4096)
def resolve(head, slots):
    """Folded revisions and unfolded slots that storage selects, or what is wrong."""
    hist = head.hist
    if head.mode == "direct":
        return hist
    needed = sum(slots for _, _, slots in head.closed) - head.done
    while True:
        value = get(slots, next_name(head, hist))
        if isinstance(value, (Commit, Perm)):
            hist += (value,)
        elif value == MARKER:
            return "P5 a slot still needed by HEAD was replaced"
        elif len(hist) - len(head.hist) < needed or (hist[-1].rev if hist else 0) < head.base:
            return "P1 HEAD no longer reaches a saved write"
        else:
            return hist


# --- Commands --------------------------------------------------------------
# A command is (caller, key, operation, table). "write" always succeeds.


def tables(commits):
    found = set()
    for commit in commits:
        for _, _, op, arg in commit.cmds:
            (found.add if op == "create" else found.discard)(arg)
    return found


def receipt(commits, cmd, by_caller=True):
    skip = 0 if by_caller else 1
    for old in (c for commit in commits for c in commit.cmds):
        if old[skip:2] == cmd[skip:2]:
            return "replay" if old[2:] == cmd[2:] else "key-reused"
    return None


def judge(commits, cmd):
    _, _, op, arg = cmd
    if op == "create" and arg in tables(commits):
        return "exists"
    if op == "drop" and arg not in tables(commits):
        return "missing"
    return "new"


def refused(outcome):
    return outcome not in ("new", "replay")


def plan_group(hist, group, rules, looked):
    """Check in arrival order, each command seeing the accepted ones before it."""
    staged, results = (), {}
    order = range(len(group))
    for k in order if rules.arrival_order else reversed(order):
        cmd = group[k]
        pending = (Commit(0, (), (), None, None, staged, 0),) if staged else ()
        receipts = hist if rules.receipts and not looked else ()
        receipts += pending if rules.staged_receipts else ()
        outcome = receipt(receipts, cmd, rules.receipt_caller) or judge(hist + pending, cmd)
        results[k] = outcome
        if outcome == "new" or not rules.clean_refusal and outcome in ("exists", "missing"):
            staged += (cmd,)
    return tuple((group[k], results[k]) for k in order), staged


def serial(commits, group, refuse=False):
    """The oracle: one command at a time. Shares no code with the planner."""
    if refuse:
        return ["denied"] * len(group), []
    present, done, answers, effects = {}, {}, [], []
    for commit in commits:
        for caller, key, op, name in commit.cmds:
            done[caller, key] = op, name
            if op != "write":
                present[name] = op == "create"
    for caller, key, op, name in group:
        there = present.get(name, False)
        if (caller, key) in done:
            answers.append("saved" if done[caller, key] == (op, name) else "key-reused")
        elif op != "write" and there == (op == "create"):
            answers.append("exists" if there else "missing")
        else:
            answers.append("saved")
            effects.append((caller, key, op, name))
            done[caller, key] = op, name
            if op != "write":
                present[name] = op == "create"
    return answers, effects


# --- Effects and checks ----------------------------------------------------


def fail(s, message):
    return s._replace(bad=s.bad + (message,))


def audit(s):
    """Checks that follow every change of the store or of the promises made."""
    if any(pack not in s.packs for pack in s.head.packs):
        return fail(s, "P1 HEAD selects a pack that was never stored")
    selected = resolve(s.head, s.slots)
    if isinstance(selected, str):
        return fail(s, selected)
    kept = {cmd[:2] for commit in selected for cmd in commit.cmds}
    if any(key not in kept for key, _, _ in s.acks):
        return fail(s, "P1 an acknowledged write was lost")
    if ([(c.rev, c.cmds, c.records) for c in selected if isinstance(c, Commit)]
            != [(c.rev, c.cmds, c.records) for c in s.truth if isinstance(c, Commit)]):
        return fail(s, "P2 two writers committed: a landed write is outside the history")
    keys = [cmd[:2] for commit in s.truth for cmd in commit.cmds]
    if len(keys) != len(set(keys)):
        return fail(s, "P1 one command took effect twice")
    # HEAD must describe exactly its folded slot. The rest is still in the log.
    unfolded = selected[len(s.head.hist):]
    cut = len(s.truth) - len(unfolded)
    folded_end = standing(s.truth[:max(cut, 0)])
    if s.head.perm != folded_end.perm:
        return fail(s, "P9 HEAD's permission position is not that of its folded slot")
    if (s.head.digest, s.head.root) != (folded_end.digest, folded_end.root):
        return fail(s, "P9 HEAD lost the digest or root of the folded log")
    if [slot.digest for slot in unfolded] != [slot.digest for slot in s.truth[max(cut, 0):]]:
        return fail(s, "P9 a saved permission change is outside the log")
    return s


def standing(truth):
    """What is really current after these landed changes."""
    if not truth:
        return End(0, 0, None, None, 0)
    last = truth[-1]
    return End(0, last.rev, last.digest, last.root, last.perm)


def within_limits(s, cfg, before=None):
    """Every list in HEAD that the design limits, and the places in the log."""
    if len(s.head.packs) > cfg.pack_limit:
        s = fail(s, "P9 the pack list in HEAD is longer than its limit")
    if any(low == high for low, high, _ in s.head.packs):
        s = fail(s, "P9 HEAD selects a pack that holds no revision")
    if len(s.head.closed) > cfg.closed_limit:
        s = fail(s, "P9 the closed list in HEAD is longer than its limit")
    if any(slots == 0 for _, _, slots in s.head.closed):
        s = fail(s, "P9 HEAD lists a closed epoch that holds no slot")
    # Every unfolded commit or permission slot takes a place, and so does every
    # closed epoch that holds one. A seal takes none, but it can close an epoch.
    selected = resolve(s.head, s.slots)
    if s.head.mode == "direct" or isinstance(selected, str):
        return s
    used = len(selected) - len(s.head.hist) + sum(slots > 0 for _, _, slots in s.head.closed)
    if used > cfg.slot_limit + 1:
        s = fail(s, "P9 the log is more than one place over its limit")
    if before and len(s.truth) > len(before.truth):
        if used > cfg.slot_limit:
            s = fail(s, "P9 the log holds more unfolded slots than its limit")
        if used > cfg.commit_limit and is_ordinary(s.truth[-1]):
            s = fail(s, "P9 an ordinary commit used a place kept for permission changes")
    return s


def places(head, hist, rules=Rules()):
    """Places in use, as a server counts them. The checker counts for itself.

    Every unfolded slot takes one, and every closed epoch that is not empty.
    """
    closed = sum(slots > 0 for _, _, slots in head.closed) if rules.closed_count else 0
    return len(hist) - len(head.hist) + closed


def is_ordinary(slot):
    """It carries callers' commands. Administrative work is only ever a record."""
    return bool(slot.cmds)


def change_lands(s, slot):
    """A commit or a permission change took effect, in a slot or in direct HEAD."""
    before, commit = standing(s.truth), isinstance(slot, Commit)
    if (slot.parent if commit else slot.root) != before.root:
        s = fail(s, "P1 a write was built on a root that is not the one before it")
    if slot.prev != before.digest:
        s = fail(s, "P1 a saved slot does not chain to the slot before it")
    if slot.rev != before.rev + commit:
        s = fail(s, "P1 a slot states a revision that does not follow the one before it"
                 if commit else "P1 a permission slot made a revision")
    # Moving the position itself is the revoker's own authority.
    if is_ordinary(slot):
        if slot.perm < s.confirmed or denied(s.ledger, before.perm):
            s = fail(s, "P7 a write approved before a revoke committed after it")
        if s.stopped:
            s = fail(s, "P7 a write of a disabled tenant committed after the disable was complete")
    if slot.perm < before.perm or not commit and slot.perm == before.perm:
        s = fail(s, "P7 a permission slot did not move the position forward")
    if slot.perm > len(s.ledger):
        s = fail(s, "P7 a slot names a ledger entry that is not settled")
    if not commit and slot.old != before.perm:
        s = fail(s, "P7 a permission slot states an old position that is not the one before it")
    return records_land(s, slot, before.perm)._replace(truth=s.truth + (slot,))


def records_land(s, slot, position):
    """Judge a write revoke from storage alone: intent, then blocking, then completion."""
    records = slot.records if isinstance(slot, Commit) else ()
    earlier = [record for old in s.truth if isinstance(old, Commit) for record in old.records]
    passed = {seq for seq in range(position + 1, min(slot.perm, len(s.ledger)) + 1)
              if s.ledger[seq - 1][1] == "write-revoke"}
    if passed - {seq for kind, seq in records if kind == "intent"}:
        s = fail(s, "P7 the position passed a write revoke without its blocking intent")
    for k, record in enumerate(records):
        if record in earlier or record in records[:k]:
            s = fail(s, "P1 one command took effect twice")
        if record.kind == "intent" and record.seq not in passed:
            s = fail(s, "P7 an intent does not belong to an entry that its commit passes")
        if record.kind == "done" and Record("intent", record.seq) not in earlier:
            s = fail(s, "P7 a completion was saved without an intent before it")
        if record.kind == "done" and any(
                a.phase == "admitted" and a.entry < record.seq for a in s.actors):
            s = fail(s, "P7 a completion was saved before table data commits were blocked")
    return s


def confirm(s, seq, request):
    """The caller of a permission change is told that it is in force."""
    if standing(s.truth).perm < seq or s.ledger[seq - 1:seq] != (request,):
        s = fail(s, "P7 a permission change was confirmed that the position does not cover")
    done = [slot for slot in s.truth if isinstance(slot, Commit) and ("done", seq) in slot.records]
    if request[1] == "write-revoke" and not done:
        s = fail(s, "P7 a write revoke was confirmed before its blocking was complete")
    return s._replace(confirmed=max(s.confirmed, seq),
                      told=tuple(sorted({*s.told, seq})))


def accepts(s, req, rules):
    """Storage's own condition for one request."""
    if isinstance(req, Pack):
        return req.name not in s.packs
    if isinstance(req, Append):
        return req.seq == len(s.ledger) + 1
    if isinstance(req, Mark):
        value = get(s.slots, req.name)
        return value == req.seen if rules.marker_exact else value != MARKER
    if isinstance(req, Put):
        return get(s.slots, req.name) is None
    if req.kind == "fold" and not rules.fold_conditional:
        return s.head != req.new
    return s.head == req.expected


def land(s, req, rules):
    """Apply one storage request atomically; None if it changes nothing."""
    if not accepts(s, req, rules):
        return None
    if isinstance(req, Pack):
        return s._replace(packs=tuple(sorted(s.packs + (req.name,), key=repr)))
    if isinstance(req, Append):
        if req.entry in s.ledger:
            s = fail(s, "P7 one permission request has two ledger entries")
        return s._replace(ledger=s.ledger + (req.entry,))
    if isinstance(req, Mark):
        if rules.used_names == "delete":
            return s._replace(slots=tuple(item for item in s.slots if item[0] != req.name),
                              gone=s.gone + (req.name,))
        return audit(s._replace(slots=put(s.slots, req.name, MARKER)))
    if isinstance(req, Put):
        if req.name in s.gone:
            s = fail(s, "P5 a delayed create landed in a used slot name")
        number = req.name[3]
        stated = req.value.last + 1 if isinstance(req.value, Seal) else req.value.num
        if stated != number or number and get(s.slots, req.name[:3] + (number - 1,)) is None:
            s = fail(s, "P1 a slot number does not follow the slot before it")
        s = s._replace(slots=put(s.slots, req.name, req.value))
        if not isinstance(req.value, Seal):
            s = change_lands(s, req.value)
        return audit(s)
    if req.version != s.version and rules.fold_conditional:
        s = fail(s, "P2 a superseded HEAD request took effect")
    s = s._replace(head=req.new, version=s.version + 1)
    if req.kind == "direct":
        if req.expected.mode != "direct":
            s = fail(s, "P2 a direct commit replaced a log mode HEAD")
        s = change_lands(s, req.new.hist[-1])
    if req.kind == "position":
        s = change_lands(s, Perm(len(req.new.hist), req.new.root, req.new.digest,
                                 req.new.digest, req.expected.perm, req.new.perm))
    if req.kind in ("takeover", "attach"):
        s = claim_lands(s, req.expected, req.new)
        kept = tuple(g for g in s.granted if g[0] != identity(req.new)[:2])
        s = s._replace(granted=kept + ((identity(req.new)[:2], req.by),))
        if req.new.base != standing(s.truth).rev:
            s = fail(s, "P3 a stale seal chose where the new epoch begins")
        if req.new.tip[2] != standing(s.truth).perm:
            s = fail(s, "P3 a new epoch starts from a position that is not the current one")
    return audit(s)


def claim_lands(s, old, new):
    """A claim folds nothing: the folded slot, its digest and its position stay."""
    same = (old.hist, old.root, old.digest, old.perm) == (new.hist, new.root, new.digest, new.perm)
    # The count starts again only if the old epoch was folded up to its seal.
    finished = not old.closed and not new.closed and new.done == 0 and isinstance(
        get(s.slots, (*identity(old), old.done)), Seal)
    if not same or new.done != old.done and not finished:
        s = fail(s, "P9 a claim moved the folded slot, its digest or its position")
    return s


def prune(s, rules):
    """Forget requests that storage refuses now and must refuse for ever.

    Used names stay used and HEAD's counter only grows, so a refusal is final
    unless a broken variant deletes slots or removes a HEAD condition.
    """
    head_final = rules.counter and rules.fold_conditional
    name_final = rules.used_names != "delete"
    live = frozenset(req for req in s.net if accepts(s, req, rules) or not (
        isinstance(req, Append) or (head_final if isinstance(req, Cas) else name_final)))
    return s if len(live) == len(s.net) else s._replace(net=live)


def swap(s, i, actor, **changes):
    return s._replace(actors=s.actors[:i] + (actor,) + s.actors[i + 1:], **changes)


def acknowledge(s, a):
    """Compare the answers with the oracle, then note what callers were promised."""
    group = a.todo[0][1] if a.todo and a.todo[0][0] == "group" else ()
    if not group:
        return s
    answers = ["saved" if not refused(outcome) else outcome for _, outcome in a.results]

    def oracle(count):
        return serial(s.truth[:count], group, denied(s.ledger, standing(s.truth[:count]).perm))

    if a.published:
        at = [n for n, slot in enumerate(s.truth)
              if isinstance(slot, Commit) and slot.rev == a.published]
        if not at:
            return fail(s, "P1 an acknowledged write was lost")
        if oracle(at[0]) != (answers, list(s.truth[at[0]].cmds)):
            s = fail(s, "P8 results differ from running the group in arrival order")
    else:
        fits = [n for n in range(len(s.truth) + 1) if oracle(n) == (answers, [])]
        if not fits:
            s = fail(s, "P8 results differ from running the group in arrival order")
        elif fits[-1] < a.began and any(refused(outcome) for _, outcome in a.results):
            s = fail(s, "P8 a refusal rests on state older than its command")
    for cmd, outcome in a.results:
        if refused(outcome):
            continue
        saved_in = [c for c in s.truth if cmd[:2] in [old[:2] for old in c.cmds]]
        if not saved_in:
            return fail(s, "P1 an acknowledged write was lost")
        ack = (cmd[:2], saved_in[0].rev, saved_in[0].root)
        if ack not in s.acks:
            s = s._replace(acks=tuple(sorted(s.acks + (ack,))))
    return audit(s)


# --- Actors ----------------------------------------------------------------


def successor_head(head, rules, **changes):
    return head._replace(n=head.n + 1 if rules.counter else 0, **changes)


def folded(head, hist, rules):
    new = hist[len(head.hist):]
    commits = tuple(c for c in new if isinstance(c, Commit))
    if not rules.fold_keeps_root:
        commits = tuple(c._replace(root=("refolded", c.rev)) for c in commits)
    kept, number, closed = head.hist + commits, head.done + len(new), []
    for epoch in head.closed:
        if epoch[2] and number >= epoch[2] and not any(slots for _, _, slots in closed):
            number -= epoch[2]
        else:
            closed.append(epoch)
    root = commits[-1].root if commits else head.root
    # A permission slot adds nothing to a pack.
    packs = ((len(head.hist), len(kept), root),) if commits or rules.perm_fold_needs_pack else ()
    return successor_head(
        head, rules, hist=kept, done=number, closed=tuple(closed), root=root,
        digest=new[-1].digest if rules.fold_keeps_digest else None, packs=head.packs + packs,
        perm=new[-1].perm if rules.fold_keeps_perm else head.perm)


def next_fold(head, hist, rules, cfg):
    """The one capacity rule for every fold: merge first if the pack list is full.

    Returns (kind, new HEAD), or None if the design cannot make room.
    """
    new = folded(head, hist, rules)
    if len(new.packs) <= max(cfg.pack_limit, len(head.packs)):
        return "fold", new
    if not rules.compact_packs:
        return None
    lost = {"root": None, "digest": None, "perm": 0}
    return "merge", successor_head(
        head, rules, packs=((0, len(head.hist), head.root),),
        **{field: lost[field] for field in lost if field not in rules.merge_keeps})


def fold_all(s, i, a, cfg, rules, why):
    """Fold everything this process has checked, in up to three steps."""
    step = next_fold(a.head, a.hist, rules, cfg)
    if step is None:
        return
    kind, new = step
    why = why if kind == "fold" else "merge the full pack list"
    request = request_head(a, i, new, "room" if kind == "fold" else kind)
    # A fold of permission slots alone selects no new pack.
    if new.packs == a.head.packs or a.pack == new.packs[-1] or rules.pack_first == "never":
        yield send(s, i, a, request, why)
    elif rules.pack_first == "assumed":
        label, nxt = send(s, i, a, request, why)
        yield label, nxt._replace(net=nxt.net | {Pack(new.packs[-1], (i, 0))})
    else:
        yield "send a pack", swap(s, i, a._replace(phase="pack-check", pack=new.packs[-1]),
                                  net=s.net | {Pack(new.packs[-1], (i, 0))})


def new_epoch(i, a, h, rules, **changes):
    claim = {"attempt": (i, a.attempt), "process": (i, 0), "shared": "x"}[rules.claim]
    new = successor_head(h, rules, mode="log", claim=claim, **changes)
    # Epoch numbers restart in a new incarnation, the harder case for seal reuse.
    return new._replace(epoch=new.n - new.inc if rules.counter else h.epoch + 1)


def finish(a):
    todo = a.todo[1:]
    if not todo:
        return Actor(a.role, "done")
    phase = "own" if a.mine else "head"
    return a._replace(todo=todo, phase=phase, req=None,
                      results=(), then="", lhead=None, lhist=(), looked=False, perm=0,
                      check=False, entry=0, blocked=False, pin=None, joint=False,
                      basis=None, disabled=False, reads=(), trail=None,
                      seal=None, pack=None, published=0)


def send(s, i, a, req, label):
    """Send a request, and check a slot against the value its owner first tried there.

    No separate record is needed. A create stays in the network while its name is
    empty, and one that landed is in the slot. Only one owner ever uses the name.
    """
    nxt = swap(s, i, a._replace(phase="wait", req=req), net=s.net | {req})
    if isinstance(req, Put) and not isinstance(req.value, Seal):
        tried = [old.value for old in s.net if isinstance(old, Put) and old.name == req.name]
        tried.append(get(s.slots, req.name))
        if any(isinstance(old, (Commit, Perm)) and old != req.value for old in tried):
            nxt = fail(nxt, "P1 an owner sent other bytes to a slot it had already tried")
    return label, nxt


def server(s, i, a, cfg, rules):
    """Owner, direct writer, claimer, detacher, permission changer: one process, by task."""
    if not a.todo:
        return
    kind, body = a.todo[0]
    h, phase = a.head, a.phase

    if a.runs and phase not in ("idle",):
        yield "crash and return", swap(s, i, Actor(
            a.role, "head", a.todo, attempt=a.attempt, began=a.began,
            runs=a.runs - 1, limit=a.limit))

    if phase == "idle":
        early = not rules.read_after_arrival and not a.mine
        if early and a.head is None:
            yield "read HEAD before the command arrives", swap(
                s, i, enter(s, a)._replace(phase="idle"))
        following = "own" if a.mine else "head"
        if early and a.head and a.head.mode == "direct":
            following = "direct"
        yield "command arrives", swap(s, i, a._replace(began=len(s.truth), phase=following))
    elif phase == "head" and kind == "disable" and s.tenant % 2 == 0:
        if rules.disable_settles:
            yield "tenant authority records the disable", s._replace(tenant=s.tenant + 1)
        else:
            yield "disable reported complete at once", swap(
                s, i, finish(a), tenant=s.tenant + 1, stopped=True)
    elif phase == "head":
        yield "read HEAD", swap(s, i, enter(s, a))
    elif phase == "walk":
        value = get(s.slots, next_name(h, a.hist))
        if isinstance(value, (Commit, Perm)):
            if follows(h, a.hist, value, rules):
                what = "commit" if isinstance(value, Commit) else "permission change"
                yield f"read slot: {what}", swap(s, i, a._replace(hist=a.hist + (value,)))
            else:
                yield "refuse the slot", swap(s, i, a._replace(phase="stuck", mine=None))
        elif isinstance(value, Seal):
            own = make_seal(h, a.hist, rules)
            if all(getattr(value, f) == getattr(own, f) for f in rules.seal_checks):
                yield "read slot: seal", swap(s, i, a._replace(
                    phase="sealed", mine=None, seal=value))
            else:
                yield "refuse the seal", swap(s, i, a._replace(phase="stuck", mine=None))
        elif value == MARKER:
            yield "read slot: marker", swap(s, i, a._replace(phase="head"))
        elif a.mine == identity(h):
            yield "read slot: end, still owner", swap(s, i, a._replace(phase="own"))
        else:
            looked = a.looked
            if not rules.lookup_after_fence and kind == "group":
                looked = looked or all(receipt(a.hist, cmd) is None for cmd in body)
            yield "read slot: end", swap(s, i, a._replace(phase="seal", looked=looked))
    elif phase == "seal":
        if kind == "attach":
            yield "already attached", swap(s, i, finish(a))
        elif not rules.seal_always and places(h, a.hist, rules) >= cfg.slot_limit:
            if s.head != h:
                yield "log is full: read HEAD again", swap(s, i, a._replace(phase="head"))
        elif not (rules.seal and (rules.detach_seals or kind != "detach")):
            yield "skip the seal", swap(s, i, a._replace(
                phase="sealed", mine=None, seal=make_seal(h, a.hist, rules)))
        else:
            seal = make_seal(h, a.hist, rules)
            yield send(s, i, a, Put(next_name(h, a.hist), seal, (i, 0)), "send seal")
    elif phase == "sealed":
        yield from after_seal(s, i, a, cfg, rules, kind)
    elif phase in ("own", "direct"):
        yield from decide(s, i, a, cfg, rules, kind, body)
    elif phase == "wait":
        yield from waiting(s, i, a, cfg, rules, kind)
    elif phase == "check":
        value = get(s.slots, a.req.name)
        if value == a.req.value or (value is not None and not rules.compare_bytes):
            yield "read back: own bytes", swap(s, i, a._replace(
                phase="saved", hist=a.hist + (a.req.value,)))
        elif value is None and rules.same_slot:
            again = a.req if rules.same_bytes else a.req._replace(
                value=a.req.value._replace(digest=a.req.value.digest + ("again",)))
            yield send(s, i, a, again, "read back: empty, send the same bytes")
        elif value is None:
            inc, epoch, claim, number = a.req.name
            commit = a.req.value._replace(num=number + 1)
            yield send(s, i, a, Put((inc, epoch, claim, number + 1), commit, a.req.by),
                       "read back: empty, move to the next slot")
        else:
            # A marker does not say whose bytes it replaced; look for a receipt.
            yield "read back: seal or marker", swap(s, i, a._replace(phase="head"))
    elif phase == "pack-check":
        if a.pack in s.packs:
            yield "pack is stored", swap(s, i, a._replace(phase="own" if a.mine else "sealed"))
    elif phase == "adopt":
        yield from adopt(s, i, a, cfg, rules)
    elif phase == "saved":
        if kind in CHANGES:
            yield "change is saved", swap(s, i, a._replace(
                phase="own" if a.mine else "direct", published=1))
        elif cfg.perms and rules.final_check != "none" and not skips(a, "check", rules) and (
                rules.replay_checked or any(outcome != "replay" for _, outcome in a.results)):
            yield "check permission before answering", swap(
                s, i, begin_check(s, a, cfg, rules))
        else:
            yield answer(s, i, a, cfg)
    elif phase == "send":
        yield answer(s, i, a, cfg)
    elif phase == "confirm-change":
        yield "change confirmed", confirm(swap(s, i, finish(a)), a.entry, body)
    elif phase.startswith("L-"):
        yield from latest(s, i, a, cfg, rules)


CHANGES = ("change", "recover")


def make_seal(h, hist, rules=Rules()):
    end = end_of(h, hist)
    while not rules.seal_counts_perm and hist and isinstance(hist[-1], Perm):
        hist = hist[:-1]
        end = end_of(h, hist)
    return Seal(end.num - 1, end.digest, end.rev, end.root, end.perm)


def enter(s, a):
    head = s.head
    return a._replace(head=head, version=s.version, hist=head.hist, results=(), req=None,
                      seal=None, pack=None, published=0,
                      phase="walk" if head.mode == "log" else "direct",
                      mine=a.mine if a.mine == identity(head) else None)


def is_denial(a):
    """The whole group was denied, which tells the caller nothing about the catalog."""
    return a.role == "server" and any(outcome == "denied" for _, outcome in a.results)


def answer_kind(a):
    outcomes = {outcome for _, outcome in a.results} if a.role == "server" else ()
    if a.role != "server" or "denied" in outcomes:
        return "denied" if outcomes else a.role
    if a.published:
        return "saved"
    return "replay" if outcomes == {"replay"} else "error"


def skips(a, step, rules):
    return bool(rules.skip) and rules.skip == (answer_kind(a), step)


def begin_check(s, a, cfg, rules):
    """The last check: log end, tenant identity, and the same end again if needed."""
    first = cfg.tenant is not None and rules.identity == "first"
    # The rest is for the checker: what was known and recorded when the check began.
    known = not a.published or a.published <= standing(s.truth).rev
    return a._replace(phase="L-id" if first else "L-head", then="send", joint=False,
                      disabled=s.tenant % 2 == 1, reads=(), trail=(),
                      basis=(a.results, a.published) if known else None)


def read_identity(s, a):
    """The only way to learn the tenant's identity; it notes what was read."""
    note = ("identity", s.tenant, s.tenant == a.known)
    return s.tenant, a._replace(known=s.tenant, reads=(a.reads + (note,))[-3:])


def read_head(s, a):
    """Read HEAD from storage; a running final check notes what storage held.

    A HEAD in direct mode is a log end by itself. In log mode it opens a trail of
    slots. Behind a seal it closes the trail if it still names the same epoch and
    claim, and opens a new one if not.
    """
    h = s.head
    if a.trail is None:
        return h, a
    if h.mode == "direct":
        return h, note_end(s, a, h, h.hist)
    if a.trail and a.trail[2] and identity(h) == identity(a.trail[0]):
        return h, note_end(s, a, *a.trail[:2])
    return h, a._replace(trail=(h, h.hist, False))


def read_slot(s, a, name):
    """Read a slot from storage; it is noted only if it is the next one of the trail."""
    value = get(s.slots, name)
    if not a.trail or a.trail[2] or name != next_name(*a.trail[:2]):
        return value, a
    head, hist, _ = a.trail
    if value is None:
        return value, note_end(s, a, head, hist)
    if isinstance(value, (Commit, Perm)):
        return value, a._replace(trail=(head, hist + (value,), False))
    return value, a._replace(trail=(head, hist, True) if isinstance(value, Seal) else ())


def note_end(s, a, head, hist):
    """The reads reached a log end. It counts only if storage has that end right now."""
    end, now = end_of(head, hist), standing(s.truth)
    if (end.rev, end.root, end.perm) != (now.rev, now.root, now.perm):
        return a._replace(trail=())
    before = a.reads[:-1] if a.reads[-1:] and a.reads[-1][0] == "end" else a.reads
    return a._replace(trail=(), reads=(before + (("end", (end.rev, end.root, end.perm)),))[-3:])


def is_complete_check(s, a, cfg):
    """Judge the reads: log end, identity, and the same end again if identity was new."""
    if cfg.tenant is None:
        ends, identities = a.reads[-1:], ()
    elif a.reads[-1:] and a.reads[-1][0] == "identity":
        ends, identities = a.reads[-2:-1], a.reads[-1:]
        if not identities[0][2]:
            return False
    else:
        ends, identities = a.reads[-3::2], a.reads[-2:-1]
        if len(ends) != 2 or ends[0] != ends[1]:
            return False
    if not ends or any(note[0] != "end" for note in ends):
        return False
    if any(note[0] != "identity" or note[1] % 2 for note in identities):
        return False
    return is_denial(a) or not denied(s.ledger, ends[-1][1][2])


def answer(s, i, a, cfg):
    nxt = swap(s, i, finish(a))
    if cfg.perms:
        if a.basis != (a.results, a.published):
            nxt = fail(nxt, "P7 an answer was sent without a final check of its result")
        if not is_complete_check(s, a, cfg):
            nxt = fail(nxt, "PF an answer was sent without the reads of a complete final check")
        disabled = s.stopped and s.tenant % 2
        if disabled or denied(s.ledger, s.confirmed) and not is_denial(a):
            what = "disable" if disabled else "revoke"
            nxt = fail(nxt, f"LIMIT an answer checked before the {what} was sent after it")
        if cfg.tenant is not None and not a.joint and not is_denial(a):
            nxt = fail(nxt, "P7 permission and tenant never allowed the answer at one moment")
    return "answer the caller", acknowledge(nxt, a)


def request_head(a, i, new, kind):
    return Cas(a.head, new, a.version, (i, a.attempt), kind)


def after_seal(s, i, a, cfg, rules, kind):
    """The epoch is sealed. What follows is taken from the seal, not recomputed."""
    h, seal = a.head, a.seal
    unfolded = len(a.hist) > len(h.hist)
    if kind == "detach":
        if not rules.detach_folds_perm:
            unfolded = any(isinstance(slot, Commit) for slot in a.hist[len(h.hist):])
        if unfolded:
            yield from fold_all(s, i, a, cfg, rules, "fold everything before detach")
        else:
            new = successor_head(h, rules, mode="direct", epoch=0, claim=None, base=0, done=0,
                                 closed=(), tip=Head().tip)
            yield send(s, i, a, request_head(a, i, new, "detach"), "send detach")
        return
    if kind == "attach":
        yield "already attached", swap(s, i, finish(a))
        return
    # An epoch that is empty, or already folded to its end, is dropped at once.
    slots, closed, done = seal.last + 1, h.closed, h.done
    empty = slots <= (0 if closed else done)
    if rules.drop_empty == "no-commits":
        empty = seal.rev <= max(h.base, len(h.hist))
    if not empty or not slots and rules.drop_empty == "never":
        closed += ((h.epoch, h.claim, slots),)
    elif not closed:
        done = 0
    if len(closed) > cfg.closed_limit and rules.takeover_makes_room:
        if rules.make_room and unfolded:
            yield from fold_all(s, i, a, cfg, rules, "fold to make room")
        return
    if a.attempt >= max(cfg.attempts, a.limit):
        return  # bound: servers may otherwise replace each other for ever
    a = a._replace(attempt=a.attempt + 1)
    # The claim leaves HEAD's position alone; the epoch starts from the seal's.
    from_seal = rules.takeover_reads_perm and (rules.empty_epoch_keeps_perm or seal.last >= 0)
    tip = seal.digest, seal.root, seal.perm if from_seal else h.perm
    perm = h.perm
    if kind in CHANGES and not rules.claim_keeps_perm:
        perm, tip = len(s.ledger), tip[:2] + (len(s.ledger),)
    new = new_epoch(i, a, h, rules, base=seal.rev, closed=closed, done=done, perm=perm, tip=tip)
    if rules.claim_folds_perm and unfolded and all(
            isinstance(slot, Perm) for slot in a.hist[len(h.hist):]):
        new = new._replace(closed=(), done=0, digest=seal.digest, perm=seal.perm)
    yield send(s, i, a, request_head(a, i, new, "takeover"), "send takeover")


def why_blocked(s, cfg):
    """Explain a process that must save a permission change but has no next step."""
    for a in s.actors:
        if a.phase in ("seal", "sealed", "own") and a.todo[0][0] in CHANGES:
            h = a.head
            what = "takeover" if a.phase != "own" else "permission change"
            return (f"{what} blocked: closed list holds {len(h.closed)} of"
                    f" {cfg.closed_limit}, pack list {len(h.packs)} of {cfg.pack_limit},"
                    f" log {places(h, a.hist)} of {cfg.slot_limit} places,"
                    f" {len(a.hist) - len(h.hist)} slots left to fold")
    return ""


def adopt(s, i, a, cfg, rules):
    """The reply to an attach or takeover was lost, or it lost the race."""
    h, sent = s.head, a.req
    if h.mode == "log" and identity(h) == identity(sent.new):
        yield "HEAD names this claim", owns(s, i, a)
        return
    if h == sent.expected:
        yield "HEAD unchanged, send the same request", swap(
            s, i, a._replace(phase="wait"), net=s.net | {sent})
        if a.attempt < cfg.attempts:
            yield "HEAD unchanged, new attempt", swap(s, i, a._replace(
                req=None, phase="sealed" if sent.kind == "takeover" else "direct"))
        return
    if sent.kind == "takeover" and h.mode == "log" and (
            rules.seal_match == "none"
            or rules.seal_match == "epoch" and h.epoch == sent.expected.epoch):
        yield "reuse the seal unchecked", swap(s, i, a._replace(
            head=h, version=s.version, req=None, phase="sealed"))
        return
    # Full rule: the same identity leads back to the same seal, from the current
    # folded position; anything else starts again from the new state.
    same = identity(h) == identity(sent.expected)
    yield ("HEAD moved, check the same seal again" if same else "HEAD moved, start again",
           swap(s, i, enter(s, a)))


def owns(s, i, a):
    new = a.req.new
    nxt = swap(s, i, a._replace(phase="own", head=new, version=a.req.version + 1,
                              mine=identity(new), req=None))
    if dict(s.granted).get(identity(new)[:2]) != a.req.by:
        nxt = fail(nxt, "P3 a claim attempt that did not win was adopted")
    return nxt


def decide(s, i, a, cfg, rules, kind, body):
    h, own = a.head, a.phase == "own"
    end = end_of(h, a.hist)
    if kind == "attach":
        if own:
            yield "attached", swap(s, i, finish(a))
        elif a.attempt < cfg.attempts:
            a = a._replace(attempt=a.attempt + 1)
            tip = end[2:] if rules.attach_reads_perm else end[2:4] + (0,)
            new = new_epoch(i, a, h, rules, base=end.rev, tip=tip)
            yield send(s, i, a, request_head(a, i, new, "attach"), "send attach")
        return
    if kind == "detach":
        yield (("begin detach", swap(s, i, a._replace(phase="seal"))) if own
               else ("detached", swap(s, i, finish(a))))
        return
    if kind == "restore":
        if h.inc:
            yield "restored", swap(s, i, finish(a))
        else:
            new = successor_head(h, rules)
            yield send(s, i, a, request_head(a, i, new._replace(inc=new.n), "restore"),
                       "send restore")
        return
    if kind == "disable":
        if own:  # a seal stopped every earlier attempt
            yield "disable is complete", swap(s, i, finish(a), stopped=True)
        elif a.attempt < cfg.attempts:
            a = a._replace(attempt=a.attempt + 1)
            yield send(s, i, a, request_head(a, i, successor_head(h, rules), "fence"),
                       "send HEAD write that stops earlier attempts")
        return
    results, staged, records = (), (), ()
    if kind in CHANGES:
        seq = len(s.ledger) if kind == "recover" else ledger_place(s, a, end, rules, body)
        if not seq:
            seq = len(s.ledger) + 1
            yield send(s, i, a._replace(entry=seq), Append(seq, body, (i, 0)),
                       "send ledger entry")
            return
        a, perm = a._replace(entry=seq), max(seq, end.perm)
        block = swap(s._replace(actors=tuple(
            b._replace(phase="blocked") if b.phase == "admitted" and rules.completion_blocks else b
            for b in s.actors)), i, a._replace(blocked=True))
        if end.perm >= seq and (a.published or rules.prefix_proof != "none"):
            if kind == "recover":
                yield "position recovered", swap(s, i, finish(a))
                return
            if body[1] != "write-revoke" or not rules.wait_for_blocking or is_complete(
                    a.hist, seq, rules):
                yield "position covers the entry", swap(s, i, a._replace(phase="confirm-change"))
                return
            if not a.blocked:
                yield "table data commits are settled or blocked", block
                return
            records = (Record("done", seq),)
        else:
            # Every write revoke that the position passes needs its own intent.
            perm = seq
            passed = [k for k in range(end.perm + 1, seq + 1) if s.ledger[k - 1][1] == (
                "write-revoke") and (rules.intents == "passed" or k == seq)]
            records = tuple(Record("intent", k) for k in passed if rules.intents != "none")
            if records and not rules.intent_first and not a.blocked:
                yield "table data commits are settled or blocked", block
                return
    else:
        if cfg.tenant is not None:
            tenant, a = read_identity(s, a._replace(seen=s.tenant))
            if tenant % 2:
                yield "refuse: tenant disabled", swap(s, i, finish(a))
                return
        perm = end.perm
        if denied(s.ledger, perm):
            results, staged = tuple((cmd, "denied") for cmd in body), ()
        else:
            results, staged = plan_group(a.hist, body, rules, a.looked)
    a = a._replace(results=results, perm=perm)
    if kind == "group" and not staged:
        errors = [refused(outcome) for _, outcome in results]
        needed = {"any-refusal": any(errors), "all-refused": all(errors), "none": False}
        if own and needed[rules.confirm]:
            yield "nothing saved: confirm the log end", swap(
                s, i, a._replace(phase="L-head", then="confirm"))
        else:
            yield ("refuse: permission revoked" if is_denial(a) else "nothing to save",
                   swap(s, i, a._replace(phase="saved")))
        return
    ordinary = kind == "group" or bool(records) and not rules.reserve_takes_commits
    if own and not has_place(a, cfg, rules, ordinary):
        if s.head != h:  # reading an unchanged HEAD again would change nothing
            yield "log is full: read HEAD again", swap(s, i, a._replace(phase="head"))
        elif rules.owner_folds:
            yield from fold_all(s, i, a, cfg, rules, "owner folds a full log")
        return
    name = h.inc, h.epoch, h.claim, end.num
    if not staged and (not records or rules.intent_slot == "permission" and perm > end.perm):
        slot = Perm(end.rev + rules.perm_makes_revision, end.root,
                    ("perm", end.rev, end.perm, perm, i, a.attempt),
                    end.digest, end.perm, perm, end.num, records=records)
        if own:
            yield send(s, i, a, Put(name, slot, (i, a.attempt)), "send permission slot")
        else:
            yield send(s, i, a, request_head(a, i, successor_head(h, rules, perm=perm),
                                             "position"), "send direct permission change")
        return
    rev = end.rev + 1
    a = a._replace(published=rev)
    root = (rev, i, a.attempt) + tuple(c[1] for c in staged) + records
    commit = Commit(rev, root, ("digest",) + root, end.digest, end.root, staged, perm, end.num,
                    records)
    if own:
        yield send(s, i, a, Put(name, commit, (i, a.attempt)), "send slot")
    else:
        new = successor_head(h, rules, hist=a.hist + (commit,), root=commit.root,
                             digest=commit.digest, perm=perm)
        yield send(s, i, a, request_head(a, i, new, "direct"), "send direct commit")


def ledger_place(s, a, end, rules, request):
    """Where the ledger holds this exact request; 0 if the server must add it."""
    if rules.prefix_proof == "number" and 0 < a.entry <= end.perm:
        return a.entry  # broken: a higher position is taken as proof
    if a.entry and s.ledger[a.entry - 1:a.entry] == (request,):
        return a.entry
    return s.ledger.index(request) + 1 if rules.ledger_lookup and request in s.ledger else 0


def has_place(a, cfg, rules, ordinary):
    """Ordinary commits stop first; the last places are for permission changes."""
    if ordinary:
        limit = cfg.commit_limit if rules.commits_stop_early else cfg.slot_limit
    elif not rules.perm_limit:
        return True
    else:
        limit = cfg.slot_limit
    return places(a.head, a.hist, rules) < limit


def waiting(s, i, a, cfg, rules, kind):
    req = a.req
    if isinstance(req, Put):
        fallback = "walk" if isinstance(req.value, Seal) else "check"
    elif isinstance(req, Append):
        fallback = "head"  # look the entry up again, against the current position
    else:
        fallback = "adopt" if req.kind in ("takeover", "attach") else "head"
    beaten = isinstance(req, Put) and isinstance(req.value, Seal) and get(
        s.slots, req.name)
    names = {Commit: "a commit beat the seal", Perm: "a permission change beat the seal"}
    yield (names[type(beaten)] if type(beaten) in names else "conflict, timeout or lost reply",
           swap(s, i, a._replace(phase=fallback)))
    landed = land(s, req, rules)
    if landed is None:
        return
    if isinstance(req, Append):
        yield "ledger entry saved, reply arrives", swap(
            landed, i, a._replace(phase="own" if a.mine else "direct"))
    elif isinstance(req, Put):
        if not isinstance(req.value, Seal):
            b = a._replace(phase="saved", hist=a.hist + (req.value,))
            yield "slot saved, reply arrives", swap(landed, i, b)
        else:
            yield "seal saved, reply arrives", swap(landed, i, a._replace(
                phase="sealed", mine=None, seal=req.value))
    elif req.kind in ("takeover", "attach"):
        yield f"{req.kind} saved, reply arrives", owns(landed, i, a)
    elif req.kind == "fence":
        yield "disable is complete", swap(landed, i, finish(a), stopped=True)
    elif req.kind in ("direct", "position"):
        yield "direct commit saved, reply arrives", swap(landed, i, a._replace(
            phase="saved", head=req.new, version=landed.version, hist=req.new.hist))
    elif req.kind in ("room", "merge"):
        yield f"{req.kind} saved, reply arrives", swap(landed, i, a._replace(
            phase="own" if a.mine else "sealed", head=req.new, version=landed.version,
            hist=req.new.hist if req.kind == "room" else a.hist, pack=None))
    else:
        yield f"{req.kind} saved, reply arrives", swap(landed, i, finish(a))


def latest(s, i, a, cfg, rules):
    """Latest read, used by readers and by every final check."""
    if a.phase == "L-head":
        if a.then != "same":
            a = a._replace(pin=None, check=a.then == "send" and denied(s.ledger, s.confirmed))
        if a.then == "send" and rules.final_check == "cached":
            yield "final check: cached position", checked(s, i, a, a.perm, cfg, rules)
            return
        if a.role == "reader" and not rules.fresh_head:
            h = cfg.cached or cfg.head
        elif skips(a, "first HEAD", rules):
            h = a.head or cfg.head
        else:
            h, a = read_head(s, a)
        b = a._replace(lhead=h, lhist=h.hist, saw=(None,) * cfg.parallel, phase="L-walk")
        yield ("latest: read HEAD", swap(s, i, b) if h.mode == "log"
               else found(s, i, b, cfg, rules))
    elif a.phase == "L-id":
        tenant, a = read_identity(s, a)
        if tenant % 2:
            yield "identity: tenant disabled, withhold", swap(s, i, finish(a))
        elif rules.identity == "first":
            yield "identity: read before the log end", swap(s, i, a._replace(phase="L-head"))
        elif rules.identity == "unconfirmed" or tenant != a.seen and skips(
                a, "second end", rules):
            yield "identity: used without a check", checked(s, i, a, a.pin.perm, cfg, rules)
        elif tenant == a.seen:
            yield "identity: seen before, the pair is safe", checked(
                s, i, a, a.pin.perm, cfg, rules)
        else:
            yield "identity: new, confirm the same end", swap(
                s, i, a._replace(phase="L-head", then="same", seen=tenant))
    elif a.phase == "L-seal":
        if a.role == "reader" and not rules.fresh_head:
            h = cfg.cached or cfg.head
        elif skips(a, "HEAD behind a seal", rules):
            h = a.lhead
        else:
            h, a = read_head(s, a)
        if identity(h) == identity(a.lhead) and h.mode == a.lhead.mode:
            yield "latest: sealed, same HEAD", found(s, i, a, cfg, rules)
        else:
            yield "latest: sealed, HEAD moved", swap(s, i, a._replace(phase="L-head"))
    elif cfg.parallel and a.role == "reader":
        for k, value in enumerate(a.saw):
            if value is None:
                read = get(s.slots, locate(
                    a.lhead, len(a.lhist) - len(a.lhead.hist) + k)) or "missing"
                order = "after" if any(a.saw[k + 1:]) else "before"
                yield f"latest: slot read completes {order} a higher one", swap(
                    s, i, a._replace(saw=a.saw[:k] + (read,) + a.saw[k + 1:]))
        prefix = ()
        for value in a.saw:
            if not isinstance(value, (Commit, Perm)) or not follows(
                    a.lhead, a.lhist + prefix, value, rules):
                break
            prefix += (value,)
        stop = None if len(prefix) == len(a.saw) else a.saw[len(prefix)]
        if not rules.wait_for_lower and "missing" in a.saw:
            stop = "missing"
        b = a._replace(lhist=a.lhist + prefix, saw=(None,) * cfg.parallel)
        if len(prefix) == len(a.saw):
            yield "latest: read more slots", swap(s, i, b)
        elif stop is not None:
            yield stopped(s, i, b, stop, cfg, rules)
    else:
        value, a = read_slot(s, a, next_name(a.lhead, a.lhist))
        if isinstance(value, (Commit, Perm)):
            if follows(a.lhead, a.lhist, value, rules):
                what = "commit" if isinstance(value, Commit) else "permission change"
                yield f"latest: {what}", swap(s, i, a._replace(lhist=a.lhist + (value,)))
        else:
            yield stopped(s, i, a, value or "missing", cfg, rules)


def stopped(s, i, a, value, cfg, rules):
    if isinstance(value, Seal):
        return "latest: seal", swap(s, i, a._replace(phase="L-seal"))
    if value == MARKER and rules.marker_restarts:
        return "latest: marker, restart", swap(s, i, a._replace(phase="L-head"))
    return "latest: end", found(s, i, a, cfg, rules)


def checked(s, i, a, perm, cfg, rules):
    """The final check ended with `perm` as the latest position it saw."""
    if not is_denial(a) and (denied(s.ledger, perm) or rules.refuse_moved and perm > a.perm):
        nxt = swap(s, i, finish(a))  # withheld; the caller learns nothing
        if s.tenant == 0 and all(kind == "other" for _, kind in s.ledger[:standing(s.truth).perm]):
            nxt = fail(nxt, "P8 an answer was withheld from a caller whom nothing denied")
        return nxt
    nxt = swap(s, i, a._replace(phase="send", pin=None, then="", check=False,
                                   disabled=False))
    if a.check and not is_denial(a) and denied(s.ledger, standing(s.truth).perm):
        nxt = fail(nxt, "P7 a check begun after the revoke passed")
    if a.disabled and s.tenant % 2:
        nxt = fail(nxt, "P7 a check begun after the disable was recorded passed")
    return nxt


def same_end(one, other, rules):
    """The same log end: revision and permission position."""
    return one[1:4:2] == other[1:4:2] and (one.perm == other.perm or not rules.confirm_perm)


def found(s, i, a, cfg, rules):
    """A latest read finished with a.lhist."""
    end = end_of(a.lhead, a.lhist)
    b = a._replace(lhead=None, lhist=(), saw=(), then="")
    if a.then == "confirm":
        same = same_end(end, end_of(a.head, a.hist), rules)
        return swap(s, i, b._replace(phase="saved") if same else b._replace(
            phase="head", results=()))
    if a.then == "same":
        same = same_end(end, a.pin, rules) or skips(a, "same end", rules)
        return (checked(s, i, b, a.pin.perm, cfg, rules) if same
                else swap(s, i, b._replace(phase="L-head", then="send")))
    if a.then == "send":
        if skips(a, "identity", rules):
            return swap(s, i, b._replace(phase="send"))
        if cfg.tenant is None or rules.identity in ("first", "cached"):
            return checked(s, i, b, end.perm, cfg, rules)
        return swap(s, i, b._replace(phase="L-id", then="send", pin=end))
    commits = [slot.digest for slot in a.lhist if isinstance(slot, Commit)]
    landed = [n for n in range(a.began, len(s.truth) + 1)
              if standing(s.truth[:n])[1:] == end[1:] and commits == [
                  slot.digest for slot in s.truth[:n] if isinstance(slot, Commit)]]
    if not landed:
        return fail(swap(s, i, b), "P4 a latest read missed a write that landed before it began")
    if cfg.perms and not denied(s.ledger, end.perm):
        return swap(s, i, begin_check(s, b, cfg, rules))
    return swap(s, i, finish(b))


def reader(s, i, a, cfg, rules):
    if a.phase == "idle":
        # Every landed write counts, also one whose reply was lost.
        yield "latest read begins", swap(s, i, a._replace(
            phase="L-head", then="result", began=len(s.truth)))
    elif a.phase == "send":
        yield "answer the reader", answer(s, i, a, cfg)[1]
    elif a.phase.startswith("L-"):
        yield from latest(s, i, a, cfg, rules)


def find_commit(s, head, rev, rules):
    """The slot that made this revision, found from the slots before it.

    One step can read them all. They were all saved before the token was made,
    so each holds its slot or a marker. A slow reader that meets no marker sees
    what it would have seen at its first read, and one that meets a marker starts
    again, as it would if it had read everything at that moment.
    """
    if rules.token_slot == "formula" and rev > head.base:
        return get(s.slots, (head.inc, head.epoch, head.claim, rev - head.base - 1))
    match, count = None, 0
    while (value := get(s.slots, locate(head, count))) and not isinstance(value, Seal):
        if value == MARKER:
            return match or MARKER
        if value.rev == rev and (isinstance(value, Commit) or rules.token_slot == "newest"):
            match = value
            if rules.token_slot == "commit":
                break
        count += 1
    return match


def token_reader(s, i, a, cfg, rules):
    if a.phase == "idle":
        for _, rev, root in s.acks:
            yield "token read begins", swap(s, i, a._replace(phase="head", results=(rev, root)))
        return
    if a.phase == "done":
        return
    if a.phase in ("send", "unchecked"):
        yield answer(s, i, a, cfg)
        return
    if a.phase.startswith("L-"):
        yield from latest(s, i, a, cfg, rules)
        return
    rev, root = a.results
    if a.phase == "head":
        if rev > len(s.head.hist) and s.head.mode == "log":
            yield "token: read HEAD", swap(s, i, a._replace(phase="slot", head=s.head))
            return
        commit = s.head.hist[rev - 1] if rev <= len(s.head.hist) else None
        where = "token: found in folded history"
    else:
        commit = find_commit(s, a.head, rev, rules)
        where = "token: read slot"
        if commit == MARKER and rules.marker_restarts:
            yield "token: marker, restart", swap(s, i, a._replace(phase="head", head=None))
            return
    nxt = swap(s, i, Actor(a.role, "done"))
    if cfg.perms:
        nxt = swap(s, i, begin_check(s, Actor(a.role), cfg, rules) if rules.token_check
                   else Actor(a.role, "unchecked"))
    if not isinstance(commit, Commit) or (commit.rev, commit.root) != (rev, root):
        nxt = fail(nxt, "P6 a token no longer names the same revision and root")
    yield where, nxt


def folder(s, i, a, cfg, rules):
    """Read, store a pack, check the pack, then swap HEAD."""
    if a.limit and a.phase != "idle":
        yield "crash and return", swap(s, i, Actor(a.role, runs=a.runs, limit=a.limit - 1))
    if a.phase == "idle":
        if a.runs and s.head.mode == "log":
            yield "read HEAD", swap(s, i, a._replace(
                phase="slots", head=s.head, version=s.version))
    elif a.phase == "slots":
        # Slots never change, except into markers, so one step can read them all.
        hist = a.head.hist
        while isinstance(value := get(s.slots, next_name(a.head, hist)), (Commit, Perm)) and (
                follows(a.head, hist, value, rules)):
            hist += (value,)
        if value == MARKER or len(hist) == len(a.head.hist):
            yield "nothing to fold here", swap(s, i, a._replace(
                phase="idle", head=None, version=0))
            return
        for size in range(len(a.head.hist) + 1, len(hist) + 1):
            step = next_fold(a.head, hist[:size], rules, cfg)
            if not rules.folder_makes_room:
                step = "fold", folded(a.head, hist[:size], rules)
            if step is None:
                return
            kind, new = step
            if new.packs == a.head.packs:
                yield "send fold of permission slots alone", swap(
                    s, i, Actor(a.role, runs=a.runs - 1, limit=a.limit),
                    net=s.net | {request_head(a, i, new, kind)})
                continue
            wanted = {Pack(new.packs[-1], (i, 0))} if rules.pack_first != "never" else set()
            yield "send a pack", swap(s, i, a._replace(
                phase="pack-check", req=request_head(a, i, new, kind)), net=s.net | wanted)
    elif a.phase == "pack-check":
        if a.req.new.packs[-1] in s.packs or rules.pack_first != "checked":
            label = "send fold" if a.req.kind == "fold" else "merge the full pack list"
            yield label, swap(s, i, Actor(a.role, runs=a.runs - 1, limit=a.limit),
                                    net=s.net | {a.req})


def clean(s, rules):
    """Inspect a slot and send its replacement; the write may land late or never."""
    heads = [s.head]
    if not rules.marker_after_fold:
        heads += [r.new for r in s.net if isinstance(r, Cas) and r.kind == "fold"]
    for name, value in s.slots:
        ready = value != MARKER and any(is_folded(head, name) for head in heads)
        request = Mark(name, value, ("cleaner", 0))
        if ready and request not in s.net:
            yield "inspect a folded slot, send its replacement", s._replace(net=s.net | {request})


def engine(s, i, a, cfg, rules):
    """One table data commit outside the catalog, for example to a Delta table.

    Its fence is one flag here: a process settles or blocks every admitted commit
    in one step. Admission reads the current position in one step too.
    """
    if a.phase == "idle" and not denied(s.ledger, standing(s.truth).perm):
        yield "table data commit admitted", swap(
            s, i, a._replace(phase="admitted", entry=standing(s.truth).perm))
    elif a.phase == "admitted":
        nxt = swap(s, i, Actor(a.role, "done"))
        if any(seq > a.entry and s.ledger[seq - 1][1] == "write-revoke" for seq in s.told):
            nxt = fail(nxt, "P7 a table data commit landed after its revoke was confirmed")
        yield "table data commit lands", nxt


def authority(s, i, a, cfg, rules):
    """The tenant identity authority disables or enables the tenant."""
    if a.runs:
        yield "tenant identity changes", swap(s, i, a._replace(runs=a.runs - 1),
                                              tenant=s.tenant + 1)


ROLES = {"server": server, "reader": reader, "token": token_reader, "folder": folder,
         "engine": engine, "authority": authority}


def successors(s, cfg, rules):
    for req in sorted(s.net, key=repr):
        landed = land(s, req, rules)
        if landed is not None:
            yield f"storage applies a request from actor {req.by[0]}, no reply", landed
    for i, actor in enumerate(s.actors):
        for label, nxt in ROLES[actor.role](s, i, actor, cfg, rules):
            yield f"actor {i} {actor.role}: {label}", nxt
    if cfg.clean:
        for label, nxt in clean(s, rules):
            yield f"cleaner: {label}", nxt


def witness(s):
    """Note for each running final check that everything allows its answer now."""
    if s.tenant % 2 or denied(s.ledger, standing(s.truth).perm):
        return s
    return s._replace(actors=tuple(
        a._replace(joint=True) if a.phase.startswith("L-") and a.then in ("send", "same") else a
        for a in s.actors))


# --- Search ----------------------------------------------------------------

STATE_LIMIT = 400_000


class Broken(AssertionError):
    pass


def explore(cfg, rules=Rules(), only=None, head_writes=None):
    """`only` keeps the search going past failures of other properties.

    The known limit is ignored unless it is asked for by name.
    """
    initial = State(cfg.head, cfg.slots, actors=cfg.actors, truth=cfg.truth,
                    acks=tuple((c[:2], t.rev, t.root) for t in cfg.truth for c in t.cmds
                               if cfg.acked), packs=cfg.packs,
                    version=cfg.head.n, confirmed=cfg.confirmed,
                    ledger=cfg.ledger, tenant=cfg.tenant or 0)
    start = within_limits(audit(initial), cfg).bad
    assert not start, f"{cfg.name} starts broken: {start}"
    paths, queue = {initial: None}, deque([initial])
    order, edges, labels = [], 0, set()
    backward = {}

    def stop(state, message):
        steps = []
        while paths[state] is not None:
            state, label = paths[state]
            steps.append(label)
        steps.reverse()
        raise Broken("\n".join([f"{cfg.name}: {message}"] + [
            f"  {k + 1:2}. {step}" for k, step in enumerate(steps)]))

    while queue:
        state = queue.popleft()
        order.append(state)
        for label, nxt in successors(state, cfg, rules):
            edges += 1
            labels.add(label.split(": ", 1)[-1])
            nxt = within_limits(nxt, cfg, state)
            if cfg.tenant is not None:
                nxt = witness(nxt)
            if nxt.bad:
                nxt = nxt._replace(bad=tuple(m for m in nxt.bad if (
                    m.startswith(only) if only else not m.startswith("LIMIT"))))
            if head_writes and nxt.version > head_writes:
                continue
            nxt = prune(nxt, rules)
            if nxt not in paths:
                paths[nxt] = (state, label)
                if nxt.bad:
                    stop(nxt, nxt.bad[0])
                queue.append(nxt)
            if label.split(": ", 1)[-1] in cfg.never and (only or "P0") == "P0":
                stop(nxt, "P0 a step that this case rules out")
            if cfg.goal or cfg.ends:
                backward.setdefault(nxt, []).append(state)
        if len(paths) > STATE_LIMIT:
            raise RuntimeError(f"{cfg.name}: state budget exceeded")
    report = {"scenario": cfg.name, "states": len(paths), "edges": edges}
    if cfg.goal or cfg.ends:
        able = [s for s in order if (cfg.goal or cfg.ends) in s.told]
        complete = any(all(a.phase == "done" for a in s.actors if a.role == "server")
                       for s in able)
        reached = set(able)
        while able:
            for before in backward.get(able.pop(), ()):
                if before not in reached:
                    reached.add(before)
                    able.append(before)
        unable = [state for state in order if state not in reached]
        if cfg.ends:
            assert complete or rules != Rules(), f"{cfg.name}: no complete run confirms"
            return check_labels(cfg, rules, labels, report | {"cannot_confirm": len(unable)})
        for state in unable:
            if why_blocked(state, cfg) and not any(successors(state, cfg, rules)):
                stop(state, "P9 the change can no longer be confirmed; "
                     + why_blocked(state, cfg))
        if unable:
            stop(unable[0], "P9 the change can no longer be confirmed")
    return check_labels(cfg, rules, labels, report)


def check_labels(cfg, rules, labels, report):
    missing = [want for want in cfg.must_see if want not in labels and rules == Rules()]
    assert not missing, f"{cfg.name} never reached {missing}"
    return report


# --- Scenarios -------------------------------------------------------------


def write(key):
    return ("group", (("amy", key, "write", ""),))


def log_head(**changes):
    return Head(n=1, mode="log", epoch=1, claim="old")._replace(**changes)


def owner(*todo, head=log_head(), hist=(), runs=0, errors=False):
    return Actor("server", "idle" if errors else "own", todo, head, head.n, hist or head.hist,
                 identity(head), runs=runs)


def process(*todo, errors=False):
    return Actor("server", "idle" if errors else "head", todo)


def saved(rev, before=None, key="", op="write", arg="", perm=0, num=0):
    root = (rev, "setup")
    return Commit(rev, root, ("digest",) + root, before.digest if before else None,
                  before.root if before else None, (("amy", key or f"s{rev}", op, arg),), perm, num)


def moved(before, perm, num=0):
    """A permission slot of the setup, one ledger entry after `before`."""
    if not before:
        return Perm(0, None, None, None, perm - 1, perm, num)
    return Perm(before.rev, before.root, ("perm", perm, "setup"), before.digest,
                before.perm, perm, num)


def in_log(*slots):
    """These slots, saved in the epoch of the first owner and not yet folded."""
    return {"slots": tuple(((0, 1, "old", k), slot) for k, slot in enumerate(slots)),
            "truth": slots}


READER, TOKEN, FOLDER = Actor("reader"), Actor("token"), Actor("folder", runs=1)
ENGINE, AUTHORITY = Actor("engine"), Actor("authority", runs=1)
ATTACH, DETACH, RESTORE, RECOVER, DISABLE = (
    (kind, ()) for kind in ("attach", "detach", "restore", "recover", "disable"))
# Permission requests: "other" changes nothing for the callers of this model.
R, G, O, W = ("r", "revoke"), ("g", "grant"), ("o", "other"), ("w", "write-revoke")
REVOKE, GRANT, OTHER, FENCE = (("change", request) for request in (R, G, O, W))

X, Y, Z = write("x"), write("y"), write("z")


def full_head(perm=0, folded_perm=0):
    """Two packs, two closed epochs and an active epoch with one slot each.

    The revoke is in the last closed epoch, or already folded into HEAD, or absent.
    """
    first = saved(1)
    second = saved(2, first, perm=folded_perm)
    third = saved(3, second, perm=folded_perm)
    fourth = saved(4, third, perm=max(perm, folded_perm))
    fifth = saved(5, fourth, perm=max(perm, folded_perm))
    packs = ((0, 1, first.root), (1, 2, second.root))
    head = log_head(n=9, epoch=9, base=4, hist=(first, second), root=second.root,
                    digest=second.digest, tip=(fourth.digest, fourth.root, fourth.perm),
                    packs=packs, perm=folded_perm, closed=((7, "a", 1), (8, "b", 1)))
    slots = (((0, 7, "a", 0), third), ((0, 8, "b", 0), fourth), ((0, 9, "old", 0), fifth))
    return {"head": head, "slots": slots, "truth": (first, second, third, fourth, fifth),
            "packs": packs, "closed_limit": 2, "pack_limit": 2, "ledger": (R,)}


def full_packs():
    """A full pack list, and a log that holds one permission slot and nothing else."""
    full = full_head()
    first, second = full["truth"][:2]
    head = log_head(n=2, base=2, hist=(first, second), root=second.root, digest=second.digest,
                    tip=(second.digest, second.root, 0), packs=full["packs"])
    slot = moved(second, 1)
    return {"head": head, "slots": (((0, 1, "old", 0), slot),), "packs": full["packs"],
            "truth": (first, second, slot), "ledger": (R,)}


def after_partial_fold():
    """One takeover is done, and a fold has passed only the first slot of the old epoch.

    HEAD's position is the folded one, 0. The active epoch is empty and starts at 1.
    """
    first = saved(1)
    slot = moved(first, 1, 1)
    pack = (0, 1, first.root)
    head = log_head(n=3, epoch=3, claim="next", base=1, done=1, hist=(first,), root=first.root,
                    digest=first.digest, tip=(slot.digest, slot.root, 1), packs=(pack,),
                    closed=((1, "old", 2),))
    slots = (((0, 1, "old", 0), first), ((0, 1, "old", 1), slot),
             ((0, 1, "old", 2), Seal(1, slot.digest, 1, slot.root, 1)))
    return {"head": head, "slots": slots, "truth": (first, slot), "packs": (pack,)}


def bad_seal(field, wrong):
    """A stored seal with one wrong field; the permission case follows a revoke."""
    perm = 1 if field == "perm" else 0
    first = saved(1, perm=perm)
    seal = make_seal(log_head(), (first,))._replace(**{field: wrong})
    return Scenario(f"bad-seal-{field}", (process(Y),), log_head(), ledger=(R,),
                    slots=(((0, 1, "old", 0), first), ((0, 1, "old", 1), seal)),
                    truth=(first,), perms=bool(perm), confirmed=perm,
                    must_see=("refuse the seal",), never=("send takeover",))


def final_checks(mode):
    """A saved write, an error and a replay, while permission and tenant change."""
    first = saved(1, key="k0", op="create", arg="A")
    tasks = (X, ("group", (("amy", "k1", "create", "A"),)), ("group", first.cmds))
    if mode == "log":
        actor, head, log = owner(*tasks, hist=(first,)), log_head(), in_log(first)
    else:
        actor, log = process(*tasks), {"truth": (first,)}
        head = Head(hist=(first,), root=first.root, digest=first.digest)
    return Scenario(f"final-{mode}", (actor, process(REVOKE), AUTHORITY._replace(runs=2)), head,
                    ledger=(R,), perms=True, tenant=0, **log,
                    must_see=("identity: new, confirm the same end", "answer the caller",
                              "refuse: permission revoked") if mode == "direct" else (
                                  "identity: new, confirm the same end", "answer the caller",
                                  "nothing saved: confirm the log end"))


def final_attach():
    """Every kind of answer, while another server attaches the log and saves a revoke."""
    direct = final_checks("direct")
    return direct._replace(
        name="final-attach", actors=(direct.actors[0], process(ATTACH, REVOKE)),
        must_see=("attached", "send permission slot", "latest: permission change",
                  "nothing saved: confirm the log end"))


def bad_slot(field):
    """A stored slot that states one wrong thing; storage's truth has it right."""
    first = saved(1)
    slot, change = moved(first, 1, 1), {"num": 2, "rev": 2, "root": "wrong"}
    ledger = (O,)
    if field == "perm":  # a commit that moves the position back over a revoke
        first, ledger = moved(None, 1), (R,)
        slot, change = saved(1, perm=1, num=1), {"perm": 0}
    log = in_log(first, slot)
    wrong = slot._replace(**{field: change[field]})
    log["slots"] = log["slots"][:1] + (((0, 1, "old", 1), wrong),)
    return Scenario(f"bad-slot-{field}", (process(Y),), log_head(), ledger=ledger, **log,
                    must_see=("refuse the slot",), never=("send seal",))


SCENARIOS = {cfg.name: cfg for cfg in (
    # The client retries x elsewhere while the first attempt is still in flight.
    Scenario("retry", (owner(X, runs=1), process(X), FOLDER), log_head(), clean=True,
             must_see=("a commit beat the seal", "crash and return",
                       "read back: seal or marker",
                       "read back: empty, send the same bytes")),
    # The same, when the first attempt is a direct commit and the log is attached.
    Scenario("retry-attach", (process(X), process(ATTACH, X, DETACH), process(X)), Head(),
             must_see=("begin detach", "send detach", "detach saved, reply arrives")),
    Scenario("attach-detach", (process(ATTACH, Y), process(DETACH), process(X)), Head(),
             must_see=("detach saved, reply arrives", "HEAD names this claim")),
    Scenario("repeat-attach", (process(ATTACH, X), process(Y)), Head(), attempts=2,
             must_see=("HEAD unchanged, new attempt",)),
    # A replaced owner must stop using its epoch when it goes on in direct mode.
    Scenario("replaced-owner", (owner(X, Y), process(DETACH)), log_head(),
             must_see=("send direct commit",)),
    # The first attach may arrive after another process attached and detached.
    Scenario("empty-cycle", (process(ATTACH), process(ATTACH, DETACH), process(X)), Head()),
    Scenario("two-claimers", (owner(X), process(Y), process(Z)), log_head(),
             must_see=("read slot: seal",)),
    # One claimer loses the race after sealing, then tries again.
    Scenario("stale-seal", (process(Y)._replace(limit=2), process(Z)), log_head(),
             must_see=("HEAD moved, start again",)),
    Scenario("repeat-claims", (owner(X), process(Y), FOLDER), log_head(), attempts=2,
             must_see=("HEAD unchanged, new attempt", "HEAD moved, check the same seal again")),
    Scenario("new-incarnation", (process(Y)._replace(limit=2),
                                 process(DETACH, RESTORE, ATTACH, Z)), log_head()),
    Scenario("old-head", (process(Y), process(ATTACH, X), READER), Head()),
    # The write landed, but its owner never learned it and nobody was told.
    Scenario("lost-reply", (READER,), log_head(), slots=(((0, 1, "old", 0), saved(1)),),
             truth=(saved(1),), acked=False, cached=Head()),
    Scenario("latest-fold", (owner(X, Y), READER, FOLDER), log_head(), clean=True,
             must_see=("latest: marker, restart",)),
    Scenario("latest-takeover", (owner(X), process(Y), READER), log_head(),
             must_see=("latest: sealed, same HEAD", "latest: sealed, HEAD moved")),
    # The old owner is gone; one of its writes is already in the log.
    Scenario("latest-all", (process(Y), READER, FOLDER), log_head(), clean=True,
             slots=(((0, 1, "old", 0), saved(1)),), truth=(saved(1),),
             must_see=("latest: marker, restart", "latest: sealed, HEAD moved")),
    Scenario("latest-parallel", (owner(X, Y), process(Z), READER), log_head(), parallel=2,
             must_see=("latest: read more slots", "latest: slot read completes before a higher one",
                       "latest: slot read completes after a higher one")),
    Scenario("slot-names", (owner(X), process(Y), FOLDER), log_head(), clean=True),
    Scenario("token-takeover", (owner(X), process(Y), TOKEN, FOLDER), log_head(), clean=True,
             must_see=("token: marker, restart", "token: read slot",
                       "token: found in folded history")),
    Scenario("token-detach", (owner(X), process(DETACH), TOKEN, FOLDER), log_head(), clean=True),
    # The folder may stop between any two of its steps and start again.
    Scenario("fold-crash", (owner(X, Y), process(Z), FOLDER._replace(limit=1)), log_head(),
             must_see=("crash and return", "send fold")),
    Scenario("revoke-token", (owner(X, REVOKE), TOKEN, FOLDER), log_head(), ledger=(R,), perms=True,
             must_see=("change confirmed", "token: read slot",
                       "token: found in folded history")),
    # The revoke is a slot; another server may take over straight after it.
    Scenario("revoke-slot", (owner(X, REVOKE, Y), process(Z), FOLDER), log_head(),
             ledger=(R,), perms=True,
             must_see=("nothing saved: confirm the log end", "change confirmed")),
    # Another server saves the revoke; the old owner still has answers in memory.
    Scenario("revoke-takeover", (owner(X, Y), process(REVOKE), READER), log_head(),
             ledger=(R,), perms=True,
             must_see=("change confirmed", "answer the reader")),
    # No reader: only the replaced owner, answering from memory, can fail here.
    Scenario("revoke-old-owner", (owner(X), process(REVOKE)), log_head(), ledger=(R,), perms=True,
             must_see=("change confirmed", "answer the caller")),
    Scenario("revoke-direct", (process(X), process(REVOKE), READER), Head(),
             ledger=(R,), perms=True,
             must_see=("change confirmed", "refuse: permission revoked",
                       "answer the reader")),
    Scenario("full-lists", (owner(X, head=full_head()["head"], hist=full_head()["truth"]),
                            process(REVOKE)._replace(limit=4)),
             goal=1, must_see=("merge the full pack list", "fold to make room"), **full_head()),
    Scenario("full-lists-revoked", (process(Y),), perms=True, confirmed=1, **full_head(1)),
    # The background folder alone on the same full lists, with a crash allowed.
    Scenario("folder-full", (FOLDER._replace(runs=2, limit=1), TOKEN), clean=True,
             must_see=("merge the full pack list", "send fold", "crash and return",
                       "token: marker, restart"), **full_head()),
    Scenario("folder-full-revoked", (FOLDER._replace(runs=2), process(Y)), perms=True,
             confirmed=1, must_see=("merge the full pack list", "send fold"),
             **full_head(folded_perm=1)),
    # Folder and takeover race for the same full lists.
    Scenario("folder-takeover", (FOLDER._replace(runs=2), process(REVOKE)._replace(limit=4)),
             goal=1, must_see=("merge the full pack list", "send fold", "send takeover",
                                  "fold to make room", "change confirmed"), **full_head()),
    Scenario("empty-epochs", (process(Y), process(REVOKE)._replace(limit=4)), log_head(),
             ledger=(R,), closed_limit=1, goal=1),
    # The revoker's HEAD is old and the slot it needs is already a marker.
    Scenario("revoke-markers", (process(REVOKE)._replace(limit=3), FOLDER), log_head(), ledger=(R,),
             slots=(((0, 1, "old", 0), saved(1)),), truth=(saved(1),), clean=True, goal=1,
             must_see=("read slot: marker",)),
    # Permission slots between commits, with a takeover, folding and cleaning.
    Scenario("permission-slots", (owner(X, OTHER, Y), process(Z), FOLDER), log_head(),
             ledger=(O,), must_see=("a permission change beat the seal", "send fold")),
    Scenario("token-slots", (owner(X, OTHER, Y), TOKEN, FOLDER._replace(runs=2)), log_head(),
             ledger=(O,), clean=True, must_see=("token: read slot", "token: marker, restart",
                                                "send fold of permission slots alone")),
    # An epoch that holds the revoke and nothing else, taken over twice.
    Scenario("permission-epoch", (process(Y), process(Z), FOLDER), log_head(), ledger=(R,),
             clean=True, **in_log(moved(None, 1)),
             must_see=("send fold of permission slots alone",)),
    Scenario("permission-race", (owner(REVOKE), process(Y), FOLDER), log_head(),
             ends=1, ledger=(R,),
             must_see=("a permission change beat the seal", "change confirmed")),
    Scenario("permission-detach", (owner(REVOKE), process(DETACH), process(X)), log_head(),
             ends=1, ledger=(R,), must_see=("detach saved, reply arrives", "send direct commit")),
    Scenario("permission-attach", (process(REVOKE), process(ATTACH, X)), Head(),
             ends=1, ledger=(R,),
             must_see=("send direct permission change", "send permission slot", "attached")),
    # The pack list is full, and stays as it is.
    Scenario("permission-fold", (process(DETACH), FOLDER), never=("merge the full pack list",),
             must_see=("send fold of permission slots alone", "send detach"), **full_packs()),
    # The owner denies the caller from memory while another server grants access.
    Scenario("regrant", (owner(X, errors=True, head=log_head(perm=1, tip=(None, None, 1))),
                         process(GRANT)), log_head(perm=1, tip=(None, None, 1)),
             truth=(moved(None, 1),), ledger=(R, G), errors=True,
             must_see=("nothing saved: confirm the log end", "answer the caller", "send slot")),
    # The same request on two servers, and another request that wants its ledger place.
    Scenario("change-retry", (owner(REVOKE, runs=1), process(REVOKE)), log_head(), ends=1,
             must_see=("crash and return", "position covers the entry", "change confirmed")),
    Scenario("change-place", (owner(REVOKE), process(OTHER)), log_head(), ends=1,
             must_see=("send ledger entry", "position covers the entry")),
    Scenario("change-behind", (owner(OTHER), process(REVOKE)), log_head(), ends=1, ledger=(R, O)),
    # Two takeovers, one straight after the other, then a slot that moves the position on.
    Scenario("takeovers", (process(Y), process(REVOKE)._replace(limit=2)), log_head(),
             ledger=(O, R), **in_log(moved(None, 1)), ends=2,
             must_see=("send permission slot", "read slot: seal")),
    # The same with a fold in between that may stop before the permission slot.
    Scenario("takeovers-fold", (process(Y), process(REVOKE)._replace(limit=2), FOLDER),
             log_head(), ledger=(O, R), **in_log(saved(1), moved(saved(1), 1, 1)), ends=2,
             must_see=("send permission slot", "send fold")),
    Scenario("takeover-after-fold", (process(REVOKE),), ledger=(O, R), goal=2,
             must_see=("send permission slot",), **after_partial_fold()),
    # A caller names a key like a record of the write revoke.
    Scenario("ordinary-key", (owner(write("done-1"), FENCE), ENGINE), log_head(), ledger=(W,),
             goal=1),
    # A write revoke, and other changes that pass over it.
    Scenario("write-revoke", (owner(FENCE, runs=1), process(FENCE), ENGINE), log_head(),
             ends=1, ledger=(W,), must_see=("table data commits are settled or blocked",
                                    "table data commit lands", "change confirmed")),
    Scenario("pass-grant", (owner(OTHER), process(FENCE), ENGINE), log_head(),
             ends=1, ledger=(W, O), must_see=("change confirmed", "table data commit lands")),
    Scenario("pass-recover", (process(RECOVER), process(FENCE), ENGINE), log_head(),
             ends=1, ledger=(W, O), must_see=("position recovered", "change confirmed")),
    Scenario("pass-direct", (process(OTHER), process(FENCE), ENGINE), Head(), ends=1, ledger=(W, O),
             must_see=("change confirmed", "table data commit lands")),
    # The caller is revoked while the tenant is disabled, then the tenant returns.
    Scenario("identity-enable", (owner(REVOKE), AUTHORITY, READER), log_head(), ledger=(R,),
             perms=True, tenant=1, must_see=("identity: new, confirm the same end",
                                             "answer the reader")),
    # The caller gets access only after the tenant is disabled.
    Scenario("identity-disable", (owner(GRANT, hist=(saved(1), moved(saved(1), 1, 1))),
                                  AUTHORITY, TOKEN), log_head(), ledger=(R, G), perms=True,
             tenant=0, **in_log(saved(1), moved(saved(1), 1, 1)),
             must_see=("identity: tenant disabled, withhold", "answer the caller")),
    Scenario("identity-owner", (owner(X), process(REVOKE), AUTHORITY), log_head(), ledger=(R,),
             perms=True, tenant=0, must_see=("identity: seen before, the pair is safe",
                                             "identity: tenant disabled, withhold")),
    # Every kind of answer, with a tenant that is disabled and enabled again.
    final_checks("log"), final_checks("direct"), final_attach(),
    # The caller is granted access again while a denial is being checked.
    Scenario("final-denied", (process(X), process(GRANT), AUTHORITY._replace(runs=2)),
             Head(perm=1), truth=(moved(None, 1),), ledger=(R, G), perms=True, tenant=0,
             must_see=("identity: new, confirm the same end", "refuse: permission revoked")),
    Scenario("final-denied-log", (owner(X, head=log_head(perm=1, tip=(None, None, 1))),
                                  process(GRANT), AUTHORITY._replace(runs=2)),
             log_head(perm=1, tip=(None, None, 1)), truth=(moved(None, 1),), ledger=(R, G),
             perms=True, tenant=0, must_see=("identity: new, confirm the same end",
                                             "nothing saved: confirm the log end")),
    # A token is checked while another server takes over and saves the revoke.
    Scenario("final-token-takeover", (process(REVOKE), TOKEN), log_head(), ledger=(R,),
             perms=True, **in_log(saved(1)), must_see=(
                 "latest: sealed, same HEAD", "latest: sealed, HEAD moved", "answer the caller")),
    Scenario("final-token", (owner(REVOKE, hist=(saved(1),)), AUTHORITY, TOKEN), log_head(),
             ledger=(R,), perms=True, tenant=1, **in_log(saved(1)),
             must_see=("identity: new, confirm the same end", "answer the caller")),
    Scenario("tenant-disable", (owner(X), process(DISABLE), process(Y)), log_head(), tenant=0,
             perms=True, must_see=("disable is complete", "refuse: tenant disabled")),
    Scenario("tenant-direct", (process(X), process(DISABLE)), Head(), tenant=0,
             perms=True, must_see=("disable is complete", "refuse: tenant disabled")),
    # A group of saved commands alone needs no confirming read, but does need the last check.
    Scenario("replay-revoke", (owner(write("s1"), hist=(saved(1),)), process(REVOKE)), log_head(),
             ledger=(R,), perms=True, **in_log(saved(1)),
             must_see=("nothing to save", "answer the caller", "change confirmed"),
             never=("nothing saved: confirm the log end",)),
    Scenario("replay-disable", (owner(write("s1"), hist=(saved(1),)), process(DISABLE)),
             log_head(), perms=True, tenant=0, **in_log(saved(1)),
             must_see=("nothing to save", "answer the caller",
                       "identity: tenant disabled, withhold"),
             never=("nothing saved: confirm the log end",)),
    # The retry must stop the first attempt before its receipt counts, then check again.
    Scenario("replay-takeover", (owner(X, REVOKE), process(X)), log_head(),
             ledger=(R,), perms=True, must_see=("a commit beat the seal", "nothing to save",
                                                "answer the caller", "change confirmed")),
    # Another caller's grant moves the position and must not withhold this answer.
    Scenario("other-answer", (owner(X), process(OTHER), READER), log_head(), ledger=(O,),
             perms=True, must_see=("answer the caller", "answer the reader",
                                   "change confirmed")),
    # One place for ordinary commits and one more for a permission change.
    Scenario("log-limit", (owner(X, Y, OTHER, REVOKE), FOLDER), log_head(), ledger=(O, R),
             commit_limit=1, slot_limit=2, goal=2,
             must_see=("log is full: read HEAD again", "owner folds a full log")),
    # No folder here: the owner folds, and a folder racing it is in the case above.
    Scenario("log-limit-takeover", (owner(X, Y), process(REVOKE)._replace(limit=5)),
             log_head(), ledger=(R,), commit_limit=1, slot_limit=2, goal=1,
             must_see=("owner folds a full log", "change confirmed")),
    # The owner is gone and every place is used.
    Scenario("log-full", (process(REVOKE),), log_head(), ledger=(O, R), commit_limit=1,
             slot_limit=2, goal=2, **in_log(saved(1), moved(saved(1), 1, 1)),
             must_see=("owner folds a full log",)),
    # The intent and the completion both need a place from the reserve, and nobody folds.
    Scenario("log-fence", (owner(FENCE, hist=(saved(1),)), ENGINE), log_head(), ledger=(W,),
             commit_limit=1, slot_limit=3, goal=1, **in_log(saved(1)),
             must_see=("table data commits are settled or blocked", "change confirmed"),
             never=("owner folds a full log",)),
    # Two takeovers in a row of a full log. The first closes an epoch and goes one over.
    # Its own epoch stays empty until it has folded, so the second adds nothing.
    Scenario("log-full-twice", (process(GRANT), process(REVOKE)._replace(limit=2)), log_head(),
             ledger=(O, R, G), commit_limit=1, slot_limit=2, ends=2,
             **in_log(saved(1), moved(saved(1), 1, 1)),
             must_see=("owner folds a full log", "read slot: seal")),
    # The closed epoch takes the last place.
    Scenario("log-closed", (process(REVOKE),), log_head(), ledger=(R,), commit_limit=1,
             slot_limit=2, goal=1, **in_log(saved(1)), must_see=("owner folds a full log",)),
    *(bad_slot(field) for field in ("num", "rev", "root", "perm")),
    bad_seal("last", -1), bad_seal("digest", "wrong"), bad_seal("rev", 0),
    bad_seal("root", "wrong"), bad_seal("perm", 0),
)}


DROP_DROP_CREATE = (("amy", "k1", "drop", "A"), ("amy", "k2", "drop", "A"),
                    ("amy", "k3", "create", "A"))


def group_scenario(group, truth, mode, rival=None):
    last = truth[-1] if truth else None
    head = Head(hist=truth, root=last and last.root, digest=last and last.digest)
    task = ("group", group)
    actors = (process(task, errors=True),)
    if mode == "log":
        head = head._replace(n=1, mode="log", epoch=1, claim="old", base=len(truth),
                             tip=(head.digest, head.root, 0))
        actors = (owner(task, head=head, errors=True),)
    name = f"{mode} group " + " ".join(f"{c}/{k}:{op}" for c, k, op, _ in group)
    name += f" saved={len(truth)}"
    if rival:
        actors += (process(("group", (rival,)), errors=True),)
        name += f" rival={rival[2]}"
    return Scenario(name, actors, head, truth=truth, errors=True)


def group_scenarios():
    """Every group of up to three commands alone, and of up to two with a rival."""
    alphabet = (("amy", "k0", "create", "A"), ("amy", "k1", "create", "A"),
                ("amy", "k2", "create", "A"), ("amy", "k3", "drop", "A"),
                ("amy", "k1", "drop", "A"), ("bob", "k0", "create", "A"))
    rivals = (("eve", "r1", "create", "A"), ("eve", "r2", "drop", "A"))
    first = saved(1, key="k0", op="create", arg="A")
    for mode, truth in product(("log", "direct"), ((), (first,))):
        for size in (1, 2, 3):
            for group in product(alphabet, repeat=size):
                yield group_scenario(group, truth, mode)
                if size < 3:
                    for rival in rivals:
                        yield group_scenario(group, truth, mode, rival)


def explore_groups(mode, rules=Rules(), only=None):
    total = {"scenario": f"{mode}-groups", "groups": 0, "states": 0, "edges": 0}
    chosen = [cfg for cfg in group_scenarios() if cfg.name.startswith(mode)]
    for cfg in sorted(chosen, key=lambda cfg: (len(cfg.actors), len(cfg.name))):
        report = explore(cfg, rules, only)
        total["groups"] += 1
        total["states"] += report["states"]
        total["edges"] += report["edges"]
    return total


GROUPS = ("log-groups", "direct-groups")


def run(name, rules=Rules(), only=None):
    if name in GROUPS:
        return explore_groups(name.split("-")[0], rules, only)
    return explore(SCENARIOS[name], rules, only)


# Steps a counterexample must show in this order, so that it fails for the right reason.
CHANGE_LANDS = r"actor 0 server: slot saved|request from actor 0"
LOST_THEN_TAKEOVER = (r"actor 0 server: send permission slot", r"request from actor 0, no reply",
                      r"actor 1 server: takeover saved", r"actor 1 server: send permission slot")
TWO_TAKEOVERS = (r"actor 0 server: send takeover", r"request from actor 0|actor 0 .* saved",
                 r"actor 1 server: send takeover")

# (scenario, what is broken, failure the search must report, optional steps in order)
BROKEN = (
    ("retry", {"receipts": False}, "P1 one command took effect twice"),
    ("retry", {"lookup_after_fence": False}, "P1 one command took effect twice"),
    ("retry", {"same_slot": False}, "P1"),
    ("retry", {"compare_bytes": False}, "P1 an acknowledged write was lost"),
    ("retry", {"seal": False}, "P1 an acknowledged write was lost"),
    ("attach-detach", {"detach_seals": False}, "P2 two writers committed"),
    ("empty-cycle", {"counter": False}, "P2 a superseded HEAD request took effect"),
    ("two-claimers", {"claim": "shared"}, "P3 a claim attempt that did not win"),
    ("repeat-claims", {"claim": "process"}, "P3 a claim attempt that did not win"),
    ("stale-seal", {"seal_match": "none"}, "P3 a stale seal"),
    ("new-incarnation", {"seal_match": "epoch"}, "P3 a stale seal"),
    ("repeat-claims", {"fold_conditional": False}, "P1 an acknowledged write was lost"),
    ("old-head", {"fresh_head": False}, "P4"),
    ("lost-reply", {"fresh_head": False}, "P4"),
    ("latest-fold", {"used_names": "delete"}, "P4"),
    ("latest-fold", {"marker_restarts": False}, "P4"),
    ("latest-parallel", {"wait_for_lower": False}, "P4"),
    ("slot-names", {"used_names": "delete"}, "P5 a delayed create"),
    ("slot-names", {"marker_after_fold": False}, "P5 a slot still needed"),
    ("token-takeover", {"fold_keeps_root": False}, "P6"),
    ("token-takeover", {"marker_restarts": False}, "P6"),
    ("revoke-slot", {"takeover_reads_perm": False}, "P7 a write approved"),
    ("revoke-slot", {"fold_keeps_perm": False}, "P7 a write"),
    ("revoke-takeover", {"final_check": "none"}, "P7 an answer was sent without"),
    ("revoke-takeover", {"final_check": "cached"}, "P7 a check begun after"),
    ("revoke-old-owner", {"final_check": "none"}, "P7 an answer was sent without"),
    ("revoke-old-owner", {"final_check": "cached"}, "P7 a check begun after"),
    ("revoke-direct", {"final_check": "cached"}, "P7 a check begun after"),
    ("revoke-token", {"token_check": False}, "P7 an answer was sent without"),
    ("revoke-token", {"final_check": "cached"}, "P7 a check begun after"),
    ("log-groups", {"confirm": "none"}, "P8 a refusal rests on state older"),
    ("log-groups", {"confirm": "all-refused"}, "P8 a refusal rests on state older"),
    ("direct-groups", {"read_after_arrival": False}, "P8 a refusal rests on state older"),
    ("log-groups", {"arrival_order": False}, "P8 results differ"),
    ("direct-groups", {"arrival_order": False}, "P8 results differ"),
    ("log-groups", {"clean_refusal": False}, "P8 results differ"),
    ("direct-groups", {"clean_refusal": False}, "P8 results differ"),
    ("log-groups", {"receipt_caller": False}, "P8 results differ"),
    ("log-groups", {"staged_receipts": False}, "P1 one command took effect twice"),
    ("full-lists", {"make_room": False}, "P9 the change can no longer"),
    ("full-lists", {"compact_packs": False}, "P9 the change can no longer"),
    ("full-lists", {"fold_keeps_digest": False}, "P9 HEAD lost the digest or root"),
    ("full-lists", {"takeover_makes_room": False}, "P9 the closed list in HEAD is longer"),
    ("folder-full", {"folder_makes_room": False}, "P9 the pack list in HEAD is longer"),
    ("folder-takeover", {"folder_makes_room": False}, "P9 the pack list in HEAD is longer"),
    ("folder-full", {"merge_keeps": ("digest", "perm")}, "P9 HEAD lost the digest or root"),
    ("folder-full", {"merge_keeps": ("root", "perm")}, "P9 HEAD lost the digest or root"),
    ("folder-full-revoked", {"merge_keeps": ("root", "digest")}, "P9 HEAD's permission"),
    ("full-lists-revoked", {"fold_keeps_perm": False}, "P9 HEAD's permission"),
    ("empty-epochs", {"drop_empty": "never"}, "P9 HEAD lists a closed epoch"),
    ("fold-crash", {"pack_first": "never"}, "P1 HEAD selects a pack"),
    ("fold-crash", {"pack_first": "assumed"}, "P1 HEAD selects a pack"),
    ("full-lists", {"pack_first": "assumed"}, "P1 HEAD selects a pack"),
    # 1. A permission change has its own slot and makes no revision.
    ("permission-slots", {"perm_makes_revision": True}, "P1 a permission slot made a revision"),
    # 2. A claim never changes the position; only folding moves the one in HEAD.
    ("revoke-takeover", {"claim_keeps_perm": False}, "P9 a claim moved the folded slot"),
    ("permission-race", {"claim_folds_perm": True}, "P9 a claim moved the folded slot"),
    ("permission-race", {"takeover_reads_perm": False}, "P7 a write approved"),
    ("takeovers", {"empty_epoch_keeps_perm": False}, "P3 a new epoch starts from a position",
     TWO_TAKEOVERS),
    ("takeovers", {"empty_epoch_keeps_perm": False}, "P7 a permission slot states an old",
     TWO_TAKEOVERS),
    ("takeovers-fold", {"empty_epoch_keeps_perm": False}, "P3 a new epoch starts from a pos",
     TWO_TAKEOVERS),
    ("takeovers-fold", {"empty_epoch_keeps_perm": False}, "P7 a permission slot states an old",
     TWO_TAKEOVERS),
    ("takeover-after-fold", {"empty_epoch_keeps_perm": False}, "P3 a new epoch starts from"),
    ("takeover-after-fold", {"empty_epoch_keeps_perm": False}, "P7 a permission slot states"),
    ("permission-attach", {"attach_reads_perm": False}, "P7 a write approved"),
    ("permission-detach", {"detach_folds_perm": False}, "P9 HEAD's permission"),
    # 3. Permission slots count for seals and closed epochs, but not for packs.
    ("permission-race", {"seal_counts_perm": False}, "P9 HEAD's permission"),
    ("permission-epoch", {"drop_empty": "no-commits"}, "P9 HEAD's permission"),
    ("permission-fold", {"perm_fold_needs_pack": True}, "P9 HEAD selects a pack that holds no"),
    # 4. A group that saved nothing confirms revision and position.
    ("regrant", {"confirm_perm": False}, "P8 a refusal rests on state older"),
    # A group of replays needs no such read, but it needs the final check.
    ("replay-revoke", {"replay_checked": False}, "P7 an answer was sent without"),
    ("replay-disable", {"replay_checked": False}, "P7 an answer was sent without"),
    ("replay-takeover", {"lookup_after_fence": False}, "P1 one command took effect twice",
     ("actor 1 server: read slot: end", "a commit beat the seal", "actor 1 server: send slot")),
    # 5. A lost reply never adds a ledger entry, and a higher number is no proof.
    ("change-retry", {"ledger_lookup": False}, "P7 one permission request has two"),
    ("change-place", {"prefix_proof": "number"}, "P7 a permission change was confirmed"),
    ("change-retry", {"prefix_proof": "none"}, "P7 a permission slot did not move",
     LOST_THEN_TAKEOVER),
    ("change-behind", {"prefix_proof": "none"}, "P7 a permission slot did not move"),
    ("retry", {"same_bytes": False}, "P1 an owner sent other bytes"),
    ("change-retry", {"same_bytes": False}, "P1 an owner sent other bytes"),
    ("permission-race", {"compare_bytes": False}, "P7 a permission change was confirmed"),
    ("change-retry", {"same_slot": False}, "P1 a slot number does not follow"),
    # 6. A write revoke needs its intent and its completion, also when passed over.
    ("write-revoke", {"intents": "none"}, "P7 the position passed a write revoke"),
    ("pass-grant", {"intents": "own"}, "P7 the position passed a write revoke"),
    ("pass-recover", {"intents": "own"}, "P7 the position passed a write revoke"),
    ("pass-direct", {"intents": "own"}, "P7 the position passed a write revoke"),
    ("write-revoke", {"wait_for_blocking": False}, "P7 a write revoke was confirmed before"),
    ("write-revoke", {"completion_blocks": False}, "P7 a completion was saved before table"),
    ("write-revoke", {"intent_first": False}, "P7 a completion was saved before table"),
    ("write-revoke", {"intent_slot": "permission"}, "P7 the position passed a write revoke"),
    ("ordinary-key", {"records": "key"}, "P7 a write revoke was confirmed before"),
    # 7. Log end, then identity, then the same end again. A disable stops old attempts.
    ("identity-enable", {"identity": "unconfirmed"}, "P7 permission and tenant never",
     (CHANGE_LANDS, "tenant identity changes", "used without a check", "answer the reader")),
    ("identity-enable", {"confirm_perm": False}, "P7 permission and tenant never",
     (CHANGE_LANDS, "tenant identity changes", "confirm the same end", "answer the reader")),
    ("identity-enable", {"identity": "cached"}, "P7 a check begun after the disable"),
    ("identity-owner", {"skip": ("denied", "identity")}, "PF an answer was sent without",
     ("nothing saved: confirm the log end", "check permission before", "answer the caller")),
    ("identity-disable", {"identity": "first"}, "P7 permission and tenant never",
     ("read before the log end", "tenant identity changes", CHANGE_LANDS, "latest: read HEAD",
      "answer the caller")),
    ("tenant-disable", {"identity": "cached"}, "P7 a check begun after the disable",
     ("records the disable", "latest: ")),
    ("tenant-direct", {"identity": "cached"}, "P7 a check begun after the disable",
     ("records the disable", "latest: ")),
    ("tenant-disable", {"final_check": "none"}, "P7 an answer was sent without"),
    ("other-answer", {"refuse_moved": True}, "P8 an answer was withheld"),
    ("tenant-disable", {"disable_settles": False}, "P7 a write of a disabled tenant"),
    ("tenant-direct", {"disable_settles": False}, "P7 a write of a disabled tenant"),
    # 8. A token means the commit slot of its revision.
    ("token-slots", {"token_slot": "newest"}, "P6"),
    ("token-slots", {"token_slot": "formula"}, "P6"),
    # 9. Places are kept for permission changes, and a seal needs none.
    ("log-limit", {"commits_stop_early": False}, "P9 an ordinary commit used a place"),
    ("log-limit", {"perm_limit": False}, "P9 the log holds more unfolded slots"),
    ("log-full", {"seal_always": False}, "P9 the change can no longer"),
    ("log-full", {"owner_folds": False}, "P9 the change can no longer"),
    ("log-fence", {"reserve_takes_commits": False}, "P0 a step that this case rules out",
     ("owner folds a full log",)),
    ("log-full-twice", {"drop_empty": "never"}, "P9 HEAD lists a closed epoch",
     TWO_TAKEOVERS),
    ("log-closed", {"closed_count": False}, "P9 the log holds more unfolded slots"),
) + tuple(
    (f"bad-seal-{field}", {"seal_checks": tuple(f for f in Seal._fields if f != field)}, message)
    for field, message in (
        ("last", "P1 HEAD no longer reaches a saved write"),
        ("digest", "P1 a saved slot does not chain"),
        ("rev", "P3 a stale seal"),
        ("root", "P1 a write was built on a root"),
        ("perm", "P7 a write approved before"))
) + tuple(
    (f"bad-slot-{field}", {"slot_checks": tuple(f for f in Rules().slot_checks if f != field)},
     message) for field, message in (
        ("num", "P1 a slot number does not follow"),
        ("rev", "P1 a slot states a revision"),
        ("root", "P1 a write was built on a root"),
        ("perm", "P7 a write approved before"))
)

# An earlier failure hides these in the table above. Here the search looks only for them.
LATER = (
    ("write-revoke", {"completion_blocks": False},
     "P7 a table data commit landed after its revoke was confirmed",
     ("commit admitted", "change confirmed", "table data commit lands")),
    # A takeover went one over the limit, and the new owner saves a slot without folding.
    ("log-full-twice", {"perm_limit": False},
     "P9 the log is more than one place over its limit",
     ("send takeover", "send permission slot")),
    ("empty-epochs", {"drop_empty": "never"}, "P9 the change can no longer be confirmed",
     ("send takeover", "send seal")),
    # The harm of a HEAD from memory: the log was attached and holds the revoke.
    ("final-attach", {"skip": ("replay", "first HEAD")}, "P7 a check begun after the revoke",
     ("nothing to save", "attached", "change confirmed", "latest: read HEAD")),
)

# Each kind of answer skips one step of its own final check. The rows above break the
# steps for every kind together, and the shortest trace shows only one of them.
BROKEN += tuple(("final-direct", {"skip": (kind, step)}, "PF an answer was sent without")
                for kind in ("saved", "replay", "error")
                for step in ("second end", "same end")) + (
    ("final-direct", {"skip": ("denied", "second end")}, "PF an answer was sent without"),
    ("final-denied", {"skip": ("denied", "same end")}, "PF an answer was sent without"),
    ("final-denied-log", {"skip": ("denied", "same end")}, "PF an answer was sent without"),
    ("final-direct", {"skip": ("error", "check")}, "P7 an answer was sent without"),
    ("final-direct", {"skip": ("error", "identity")}, "PF an answer was sent without"),
    ("final-token", {"skip": ("token", "same end")}, "PF an answer was sent without"),
)

# One read of HEAD is skipped and the HEAD this process already had is used.
BROKEN += tuple((name, {"skip": (kind, "first HEAD")}, "PF an answer was sent without")
                for name in ("final-attach", "final-log")
                for kind in ("saved", "replay", "error", "denied")) + (
    ("final-direct", {"skip": ("denied", "first HEAD")}, "PF an answer was sent without"),
) + tuple(
    (name, {"skip": (kind, "HEAD behind a seal")}, "PF an answer was sent without")
    for name, kind in (("final-log", "saved"), ("final-log", "replay"), ("final-log", "error"),
                       ("final-denied-log", "denied"), ("final-token-takeover", "token"))) + (
    ("final-token-takeover", {"skip": ("token", "first HEAD")}, "PF an answer was sent without"),
)

# Removing these rules breaks no property here; the tests say why.
REDUNDANT = {"marker_exact"}


class Contract(unittest.TestCase):
    """Runs the search once per scenario, then once per broken rule."""

    reports: list = []
    caught: list = []
    limits: list = []

    def assert_broken(self, name, change, message, steps=(), only=None):
        # Look only for this property, so a side effect cannot hide it.
        with self.assertRaises(Broken) as caught:
            run(name, Rules(**change), only or message[:2])
        trace = str(caught.exception)
        self.assertIn(message, trace)
        lines = iter(trace.splitlines()[1:])
        for step in steps:
            self.assertTrue(any(re.search(step, line) for line in lines),
                            f"no step '{step}' in its place in {trace}")
        self.caught.append({"property": message[:2], "scenario": name, "broken": change,
                            "failure": message, "steps": trace.count("\n")})

    def test_rules_hold_in_every_bounded_interleaving(self):
        for name in (*SCENARIOS, *GROUPS):
            with self.subTest(scenario=name):
                self.reports.append(run(name))

    def test_every_broken_variant_is_caught(self):
        for name, change, message, *steps in BROKEN:
            with self.subTest(scenario=name, broken=change):
                self.assert_broken(name, change, message, *steps)

    def test_failures_behind_an_earlier_one_are_reachable(self):
        for name, change, message, steps in LATER:
            with self.subTest(scenario=name, broken=change):
                self.assert_broken(name, change, message, steps, only=message)

    def test_every_rule_has_a_broken_variant(self):
        used = {rule for _, change, *_ in BROKEN for rule in change}
        self.assertEqual(used | REDUNDANT, set(Rules._fields))
        self.assertFalse(used & REDUNDANT)

    def test_callers_commands_are_ordinary_whatever_the_caller_is_called(self):
        for name, change, message in (
                ("permission-race", {"takeover_reads_perm": False}, "P7 a write approved"),
                ("log-limit", {"commits_stop_early": False}, "P9 an ordinary commit used")):
            cfg = SCENARIOS[name]
            admin = tuple(a._replace(todo=tuple(
                (kind, tuple(("admin", *cmd[1:]) for cmd in body) if kind == "group" else body)
                for kind, body in a.todo)) for a in cfg.actors)
            with self.subTest(scenario=name), self.assertRaisesRegex(Broken, message):
                explore(cfg._replace(actors=admin), Rules(**change), message[:2])

    def test_a_later_confirmation_is_no_proof_for_an_earlier_entry(self):
        # The grant at place 2 is confirmed, but nobody asks for the write revoke.
        cfg = SCENARIOS["pass-grant"]._replace(actors=(owner(OTHER), ENGINE), must_see=())
        explore(cfg._replace(ends=2))
        with self.assertRaisesRegex(AssertionError, "no complete run confirms"):
            explore(cfg._replace(ends=1))

    def test_a_commit_may_not_repeat_a_record(self):
        intent = Record("intent", 1)
        for records, failures in (((intent,), 0), ((intent, intent), 1)):
            slot = saved(1, perm=1)._replace(cmds=(), records=records)
            judged = records_land(State(Head(), ledger=(W,)), slot, 0)
            self.assertEqual(len(judged.bad), failures, judged.bad)

    def test_known_limit_a_checked_answer_may_follow_the_revoke(self):
        # An answer counts as started once its last check passes, even if its
        # first byte leaves later. Direct mode has the same limit.
        # A tenant disable has the same limit.
        for name, event in (("revoke-takeover", "change confirmed"),
                            ("revoke-direct", "change confirmed"),
                            ("tenant-disable", "disable is complete"),
                            ("tenant-direct", "disable is complete")):
            with self.subTest(scenario=name):
                with self.assertRaises(Broken) as caught:
                    run(name, only="LIMIT")
                trace = str(caught.exception)
                steps = trace.splitlines()
                confirmed = next(k for k, step in enumerate(steps) if event in step)
                sender = steps[-1].split(". ", 1)[1].split(": ", 1)[0]
                before = [step for step in steps[1:-1] if sender in step]
                self.assertIn("answer the ", steps[-1])
                self.assertLess(steps.index(before[-1]), confirmed)
                self.limits.append(trace)

    def test_drop_drop_create_gets_the_serial_answer(self):
        # "missing" describes a point between two commands that no reader sees.
        truth = (saved(1, key="k0", op="create", arg="A"),)
        self.assertEqual(serial(truth, DROP_DROP_CREATE), (
            ["saved", "missing", "saved"], [DROP_DROP_CREATE[0], DROP_DROP_CREATE[2]]))
        for mode in ("log", "direct"):
            with self.subTest(mode=mode):
                explore(group_scenario(DROP_DROP_CREATE, truth, mode)._replace(
                    must_see=("answer the caller",)))

    def test_a_refused_group_is_answered_after_the_confirming_read(self):
        truth = (saved(1, key="k0", op="create", arg="A"),)
        explore(group_scenario((("amy", "k1", "create", "A"),), truth, "log")._replace(
            must_see=("nothing saved: confirm the log end", "answer the caller")))

    def test_a_late_marker_write_is_harmless_without_its_condition(self):
        # Used names never empty, contents only turn into markers, and a folded
        # slot stays folded. So a slot that was safe to replace when inspected is
        # still safe when the write lands. The condition guards other mistakes.
        for name in ("slot-names", "latest-all", "token-takeover"):
            with self.subTest(scenario=name):
                run(name, Rules(marker_exact=False))

    def test_without_the_counter_the_seal_still_prevents_two_commits(self):
        # The counter stops a superseded HEAD request. It is not what stops two
        # commits here: identical HEAD bytes imply an empty and sealed epoch.
        others = ("P1", "P2 two writers", "P3", "P4", "P5")
        # Without it HEAD can repeat for ever, so this search has its own bound.
        explore(SCENARIOS["attach-detach"], Rules(counter=False), others, head_writes=4)


if __name__ == "__main__":
    started = time.monotonic()
    result = unittest.main(exit=False).result
    if not result.wasSuccessful():
        raise SystemExit(1)
    for trace in Contract.limits:
        print("KNOWN LIMIT,", trace, file=sys.stderr)
    print(json.dumps({
        "model": "attached-log-bounded-v9",
        "scope": "abstract atomic store; no liveness, clocks, real storage or digests",
        "exploration": Contract.reports, "broken_variants_caught": Contract.caught,
        "known_limits": [trace.splitlines()[0] for trace in Contract.limits],
        "seconds": round(time.monotonic() - started, 1)}, indent=1))
