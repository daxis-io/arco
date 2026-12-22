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
may pass on the old position, and no write approved under it may commit.

A group's results must equal running its commands one at a time in arrival
order, all taking effect at one publication. A separate serial oracle decides.

Not modelled: liveness, clocks, retry windows, real object-store behaviour,
byte formats, size limits and content digests (identities are assumed unique).
Caller identity is part of each receipt; how a caller proves it is not modelled.
"""
from collections import deque
from functools import lru_cache
from itertools import product
import json
import sys
import time
from typing import Any, NamedTuple
import unittest

# --- Store -----------------------------------------------------------------


class Commit(NamedTuple):
    rev: int
    root: tuple
    digest: tuple
    prev: Any  # digest of the slot before it
    parent: Any  # root this revision was built on
    cmds: tuple
    perm: int


class Seal(NamedTuple):  # its name gives the allocation, epoch and claim it closes
    last: int  # number of the last commit slot, -1 if there is none
    digest: Any
    rev: int
    root: Any
    perm: int


MARKER = "marker"


class Head(NamedTuple):
    n: int = 0  # change counter
    mode: str = "direct"
    inc: int = 0  # allocation and incarnation, one identity here
    epoch: int = 0
    claim: Any = None
    base: int = 0
    hist: tuple = ()  # folded history; packs and archive are one sequence here
    root: Any = None  # root and digest of the last folded revision
    digest: Any = None
    tip: tuple = (None, None)  # digest and root the active epoch starts from
    packs: tuple = ()  # names of the packs that hold folded slots
    closed: tuple = ()  # (epoch, claim, base, end) not yet folded
    perm: int = 0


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
    check: int = 0  # checker's note: revokes confirmed when the last check began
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
    truth: tuple = ()  # commits in the order storage accepted them
    acks: tuple = ()
    granted: tuple = ()
    gone: tuple = ()  # used slot names that are empty again
    version: int = 0
    confirmed: int = 0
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
    final_check: str = "fresh"  # or "cached", or "none"
    token_check: bool = True
    staged_receipts: bool = True
    confirm: str = "any-refusal"  # or "all-refused", or "none"
    make_room: bool = True
    compact_packs: bool = True
    folder_makes_room: bool = True
    takeover_makes_room: bool = True
    merge_keeps: tuple = ("root", "digest", "perm")
    drop_empty: bool = True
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
    parallel: int = 0
    goal: bool = False  # confirming the revoke must stay reachable
    must_see: tuple = ()
    never: tuple = ()


def identity(head):
    return head.inc, head.epoch, head.claim


def locate(head, rev):
    for epoch, claim, base, end in head.closed:
        if rev <= end:
            return head.inc, epoch, claim, rev - base - 1
    return head.inc, head.epoch, head.claim, rev - head.base - 1


def get(slots, name):
    for key, value in slots:
        if key == name:
            return value
    return None


def put(slots, name, value):
    return tuple(sorted([item for item in slots if item[0] != name] + [(name, value)],
                        key=lambda item: repr(item[0])))


def tail(head, hist):
    """Digest and root of the last revision in `hist`, as this process knows them."""
    if len(hist) == head.base:
        return head.tip
    if len(hist) > len(head.hist):
        return hist[-1].digest, hist[-1].root
    return head.digest, head.root


def position(head, hist):
    """Highest permission position in HEAD or in a slot HEAD has not folded."""
    return max([head.perm] + [c.perm for c in hist[len(head.hist):]])


@lru_cache(maxsize=4096)
def resolve(head, slots):
    """The one history that storage now selects, or why it cannot be read."""
    hist = head.hist
    if head.mode == "direct":
        return hist
    end = head.closed[-1][3] if head.closed else head.base
    while True:
        value = get(slots, locate(head, len(hist) + 1))
        if isinstance(value, Commit):
            hist += (value,)
        elif value == MARKER:
            return "P5 a slot still needed by HEAD was replaced"
        elif len(hist) < end:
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


def serial(commits, group):
    """The oracle: one command at a time. Shares no code with the planner."""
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
    if [(c.rev, c.cmds) for c in selected] != [(c.rev, c.cmds) for c in s.truth]:
        return fail(s, "P2 two writers committed: a landed write is outside the history")
    keys = [cmd[:2] for commit in s.truth for cmd in commit.cmds]
    if len(keys) != len(set(keys)):
        return fail(s, "P1 one command took effect twice")
    if s.head.hist and (s.head.digest, s.head.root) != s.head.hist[-1][2:0:-1]:
        return fail(s, "P9 HEAD lost the digest or root of the folded log")
    if position(s.head, selected) < max([s.confirmed] + [c.perm for c in s.truth]):
        return fail(s, "P9 HEAD lost the permission position of the folded log")
    return s


def within_limits(s, cfg):
    """Every list in HEAD that the design limits."""
    if len(s.head.packs) > cfg.pack_limit:
        s = fail(s, "P9 the pack list in HEAD is longer than its limit")
    if len(s.head.closed) > cfg.closed_limit:
        s = fail(s, "P9 the closed list in HEAD is longer than its limit")
    return s


def commit_lands(s, commit):
    before = s.truth[-1] if s.truth else Commit(0, None, None, None, None, (), 0)
    if commit.parent != before.root:
        s = fail(s, "P1 a write was built on a root that is not the one before it")
    if commit.prev != before.digest:
        s = fail(s, "P1 a saved slot does not chain to the slot before it")
    s = s._replace(truth=s.truth + (commit,))
    # Moving the position itself is the revoker's own authority.
    if commit.perm < s.confirmed:
        s = fail(s, "P7 a write approved before a confirmed revoke committed")
    if s.confirmed and any(cmd[0] != "admin" for cmd in commit.cmds):
        s = fail(s, "P7 a revoked caller's write committed")
    return s


def accepts(s, req, rules):
    """Storage's own condition for one request."""
    if isinstance(req, Pack):
        return req.name not in s.packs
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
    if isinstance(req, Mark):
        if rules.used_names == "delete":
            return s._replace(slots=tuple(item for item in s.slots if item[0] != req.name),
                              gone=s.gone + (req.name,))
        return audit(s._replace(slots=put(s.slots, req.name, MARKER)))
    if isinstance(req, Put):
        if req.name in s.gone:
            s = fail(s, "P5 a delayed create landed in a used slot name")
        s = s._replace(slots=put(s.slots, req.name, req.value))
        if isinstance(req.value, Commit):
            s = commit_lands(s, req.value)
        return audit(s)
    if req.version != s.version and rules.fold_conditional:
        s = fail(s, "P2 a superseded HEAD request took effect")
    s = s._replace(head=req.new, version=s.version + 1)
    if req.kind == "direct":
        if req.expected.mode != "direct":
            s = fail(s, "P2 a direct commit replaced a log mode HEAD")
        s = commit_lands(s, req.new.hist[-1])
    if req.kind in ("takeover", "attach"):
        kept = tuple(g for g in s.granted if g[0] != identity(req.new)[:2])
        s = s._replace(granted=kept + ((identity(req.new)[:2], req.by),))
        if req.new.base != len(s.truth):
            s = fail(s, "P3 a stale seal chose where the new epoch begins")
    return audit(s)


def prune(s, rules):
    """Forget requests that storage refuses now and must refuse for ever.

    Used names stay used and HEAD's counter only grows, so a refusal is final
    unless a broken variant deletes slots or removes a HEAD condition.
    """
    head_final = rules.counter and rules.fold_conditional
    name_final = rules.used_names != "delete"
    live = frozenset(req for req in s.net if accepts(s, req, rules) or not (
        head_final if isinstance(req, Cas) else name_final))
    return s if len(live) == len(s.net) else s._replace(net=live)


def swap(s, i, actor, **changes):
    return s._replace(actors=s.actors[:i] + (actor,) + s.actors[i + 1:], **changes)


def acknowledge(s, a):
    """Compare the answers with the oracle, then note what callers were promised."""
    group = a.todo[0][1] if a.todo and a.todo[0][0] == "group" else ()
    if not group:
        return s
    answers = ["saved" if not refused(outcome) else outcome for _, outcome in a.results]
    if a.published:
        if len(s.truth) < a.published:
            return fail(s, "P1 an acknowledged write was lost")
        effects = list(s.truth[a.published - 1].cmds)
        if serial(s.truth[:a.published - 1], group) != (answers, effects):
            s = fail(s, "P8 results differ from running the group in arrival order")
    else:
        fits = [n for n in range(len(s.truth) + 1)
                if serial(s.truth[:n], group) == (answers, [])]
        if not fits:
            s = fail(s, "P8 results differ from running the group in arrival order")
        elif fits[-1] < a.began:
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
    kept = hist
    if not rules.fold_keeps_root:
        kept = head.hist + tuple(c._replace(root=("refolded", c.rev))
                                 for c in hist[len(head.hist):])
    closed = tuple(c for c in head.closed
                   if c[3] > len(hist) or (not rules.drop_empty and c[2] == c[3]))
    return successor_head(
        head, rules, hist=kept, closed=closed, root=kept[-1].root,
        digest=kept[-1].digest if rules.fold_keeps_digest else None,
        packs=head.packs + ((len(head.hist), len(hist), kept[-1].root),),
        perm=position(head, hist) if rules.fold_keeps_perm else head.perm)


def next_fold(head, hist, rules, cfg):
    """The one capacity rule for every fold: merge first if the pack list is full.

    Returns (kind, new HEAD), or None if the design cannot make room.
    """
    if len(head.packs) < cfg.pack_limit:
        return "fold", folded(head, hist, rules)
    if not rules.compact_packs:
        return None
    lost = {"root": None, "digest": None, "perm": 0}
    return "merge", successor_head(
        head, rules, packs=((0, len(head.hist), head.root),),
        **{field: lost[field] for field in lost if field not in rules.merge_keeps})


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
                      results=(), then="", lhead=None, lhist=(), looked=False, perm=0, check=0,
                      seal=None, pack=None, published=0)


def send(s, i, a, req, label):
    return label, swap(s, i, a._replace(phase="wait", req=req), net=s.net | {req})


def server(s, i, a, cfg, rules):
    """Owner, direct writer, claimer, detacher, revoker: one process, by task."""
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
    elif phase == "head":
        yield "read HEAD", swap(s, i, enter(s, a))
    elif phase == "walk":
        name = locate(h, len(a.hist) + 1)
        value = get(s.slots, name)
        if isinstance(value, Commit):
            yield "read slot: commit", swap(s, i, a._replace(hist=a.hist + (value,)))
        elif isinstance(value, Seal):
            own = make_seal(h, a.hist)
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
                looked = all(receipt(a.hist, cmd) is None for cmd in body)
            yield "read slot: end", swap(s, i, a._replace(phase="seal", looked=looked))
    elif phase == "seal":
        if kind == "attach":
            yield "already attached", swap(s, i, finish(a))
        elif not (rules.seal and (rules.detach_seals or kind != "detach")):
            yield "skip the seal", swap(s, i, a._replace(
                phase="sealed", mine=None, seal=make_seal(h, a.hist)))
        else:
            seal = make_seal(h, a.hist)
            yield send(s, i, a, Put(locate(h, len(a.hist) + 1), seal, (i, 0)), "send seal")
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
            yield "read back: empty, send the same bytes", swap(
                s, i, a._replace(phase="wait"), net=s.net | {a.req})
        elif value is None:
            inc, epoch, claim, number = a.req.name
            commit = a.req.value
            yield send(s, i, a, Put((inc, epoch, claim, number + 1), commit, a.req.by),
                       "read back: empty, move to the next slot")
        else:
            # A marker does not say whose bytes it replaced; look for a receipt.
            yield "read back: seal or marker", swap(s, i, a._replace(phase="head"))
    elif phase == "pack-check":
        if a.pack in s.packs:
            yield "pack is stored", swap(s, i, a._replace(phase="sealed"))
    elif phase == "adopt":
        yield from adopt(s, i, a, cfg, rules)
    elif phase == "saved":
        if kind == "revoke":
            yield "revoke is saved", swap(s, i, a._replace(phase="confirm-revoke"))
        elif cfg.perms and rules.final_check != "none":
            yield "check permission before answering", swap(
                s, i, a._replace(phase="L-head", then="send"))
        else:
            yield answer(s, i, a, cfg)
    elif phase == "send":
        yield answer(s, i, a, cfg)
    elif phase == "confirm-revoke":
        yield "revoke confirmed", swap(s, i, finish(a), confirmed=1)
    elif phase.startswith("L-"):
        yield from latest(s, i, a, cfg, rules)


def make_seal(h, hist):
    digest, root = tail(h, hist)
    return Seal(len(hist) - h.base - 1, digest, len(hist), root, position(h, hist))


def enter(s, a):
    head = s.head
    return a._replace(head=head, version=s.version, hist=head.hist, results=(), req=None,
                      seal=None, pack=None, published=0,
                      phase="walk" if head.mode == "log" else "direct",
                      mine=a.mine if a.mine == identity(head) else None)


def answer(s, i, a, cfg):
    nxt = swap(s, i, finish(a))
    if cfg.perms and s.confirmed:
        nxt = fail(nxt, "LIMIT an answer checked before the revoke was sent after it"
                   if a.phase == "send" else "P7 an answer was sent without a final check")
    return "answer the caller", acknowledge(nxt, a)


def request_head(a, i, new, kind):
    return Cas(a.head, new, a.version, (i, a.attempt), kind)


def after_seal(s, i, a, cfg, rules, kind):
    """The epoch is sealed. What follows is taken from the seal, not recomputed."""
    h, seal = a.head, a.seal
    end = h.base + seal.last + 1
    unfolded = len(a.hist) > len(h.hist)

    def fold(why):
        step = next_fold(h, a.hist, rules, cfg)
        if step is None:
            return
        kind, new = step
        why = why if kind == "fold" else "merge the full pack list"
        request = request_head(a, i, new, "room" if kind == "fold" else kind)
        if a.pack == new.packs[-1] or rules.pack_first == "never":
            yield send(s, i, a, request, why)
        elif rules.pack_first == "assumed":
            label, nxt = send(s, i, a, request, why)
            yield label, nxt._replace(net=nxt.net | {Pack(new.packs[-1], (i, 0))})
        else:
            yield "send a pack", swap(s, i, a._replace(phase="pack-check", pack=new.packs[-1]),
                                      net=s.net | {Pack(new.packs[-1], (i, 0))})

    if kind == "detach":
        if unfolded:
            yield from fold("fold everything before detach")
        else:
            new = successor_head(h, rules, mode="direct", epoch=0, claim=None, base=0,
                                 closed=(), tip=(None, None))
            yield send(s, i, a, request_head(a, i, new, "detach"), "send detach")
        return
    if kind == "attach":
        yield "already attached", swap(s, i, finish(a))
        return
    closed = h.closed
    if end > max(h.base, len(h.hist)) or seal.last < 0 and not rules.drop_empty:
        closed += ((h.epoch, h.claim, h.base, end),)
    if len(closed) > cfg.closed_limit and rules.takeover_makes_room:
        if rules.make_room and unfolded:
            yield from fold("fold to make room")
        return
    if a.attempt >= max(cfg.attempts, a.limit):
        return  # bound: servers may otherwise replace each other for ever
    a = a._replace(attempt=a.attempt + 1)
    perm = max(h.perm, seal.perm) if rules.takeover_reads_perm else h.perm
    if kind == "revoke":
        perm = 1
    new = new_epoch(i, a, h, rules, base=seal.rev, closed=closed, perm=perm,
                    tip=(seal.digest, seal.root))
    yield send(s, i, a, request_head(a, i, new, "takeover"), "send takeover")


def why_blocked(s, cfg):
    """Explain a revoker that has a seal but no next step."""
    for a in s.actors:
        if a.phase == "sealed" and a.todo[0][0] == "revoke":
            h = a.head
            text = (f"takeover blocked: closed list holds {len(h.closed)} of"
                    f" {cfg.closed_limit}, pack list {len(h.packs)} of {cfg.pack_limit}")
            return text + f", {len(a.hist) - len(h.hist)} slots left to fold"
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
    # A new owner starts from the position its takeover put in HEAD.
    perm = max([h.perm] + [c.perm for c in a.hist[max(h.base, len(h.hist)):]])
    if kind == "attach":
        if own:
            yield "attached", swap(s, i, finish(a))
        elif a.attempt < cfg.attempts:
            a = a._replace(attempt=a.attempt + 1)
            new = new_epoch(i, a, h, rules, base=len(a.hist), tip=tail(h, a.hist))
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
    if kind == "revoke":
        if perm >= 1:
            yield "revoke is saved", swap(s, i, a._replace(phase="confirm-revoke"))
            return
        results, staged, perm = (), (("admin", "revoke", "write", ""),), 1
    else:
        if perm >= 1:
            yield "refuse: permission revoked", swap(s, i, finish(a))
            return
        results, staged = plan_group(a.hist, body, rules, a.looked)
    a = a._replace(results=results, perm=perm)
    if not staged:
        errors = [refused(outcome) for _, outcome in results]
        needed = {"any-refusal": any(errors), "all-refused": all(errors), "none": False}
        if own and needed[rules.confirm]:
            yield "nothing saved: confirm the revision", swap(
                s, i, a._replace(phase="L-head", then="confirm"))
        else:
            yield "nothing to save", swap(s, i, a._replace(phase="saved"))
        return
    rev = len(a.hist) + 1
    a = a._replace(published=rev)
    root = (rev, i, a.attempt) + tuple(c[1] for c in staged)
    commit = Commit(rev, root, ("digest",) + root, *tail(h, a.hist), staged, perm)
    if own:
        yield send(s, i, a, Put(locate(h, rev), commit, (i, a.attempt)), "send slot")
    else:
        new = successor_head(h, rules, hist=a.hist + (commit,), root=commit.root,
                             digest=commit.digest, perm=perm)
        yield send(s, i, a, request_head(a, i, new, "direct"), "send direct commit")


def waiting(s, i, a, cfg, rules, kind):
    req = a.req
    if isinstance(req, Put):
        fallback = "check" if isinstance(req.value, Commit) else "walk"
    else:
        fallback = "adopt" if req.kind in ("takeover", "attach") else "head"
    beaten = isinstance(req, Put) and isinstance(req.value, Seal) and isinstance(
        get(s.slots, req.name), Commit)
    yield ("a commit beat the seal" if beaten else "conflict, timeout or lost reply",
           swap(s, i, a._replace(phase=fallback)))
    landed = land(s, req, rules)
    if landed is None:
        return
    if isinstance(req, Put):
        if isinstance(req.value, Commit):
            b = a._replace(phase="saved", hist=a.hist + (req.value,))
            yield "slot saved, reply arrives", swap(landed, i, b)
        else:
            yield "seal saved, reply arrives", swap(landed, i, a._replace(
                phase="sealed", mine=None, seal=req.value))
    elif req.kind in ("takeover", "attach"):
        yield f"{req.kind} saved, reply arrives", owns(landed, i, a)
    elif req.kind == "direct":
        yield "direct commit saved, reply arrives", swap(landed, i, a._replace(
            phase="saved", head=req.new, version=landed.version, hist=req.new.hist))
    elif req.kind in ("room", "merge"):
        yield f"{req.kind} saved, reply arrives", swap(landed, i, a._replace(
            phase="sealed", head=req.new, version=landed.version, pack=None))
    else:
        yield f"{req.kind} saved, reply arrives", swap(landed, i, finish(a))


def latest(s, i, a, cfg, rules):
    """Latest read, used by readers and by every final check."""
    if a.phase == "L-head":
        h = s.head
        a = a._replace(check=s.confirmed if a.then == "send" else 0)
        if a.then == "send" and rules.final_check == "cached":
            yield "final check: cached position", checked(s, i, a, a.perm, cfg)
            return
        if a.role == "reader" and not rules.fresh_head:
            h = cfg.cached or cfg.head
        b = a._replace(lhead=h, lhist=h.hist, saw=(None,) * cfg.parallel, phase="L-walk")
        yield ("latest: read HEAD", swap(s, i, b) if h.mode == "log"
               else found(s, i, b, cfg))
    elif a.phase == "L-seal":
        h = s.head if rules.fresh_head or a.role != "reader" else cfg.cached or cfg.head
        if identity(h) == identity(a.lhead) and h.mode == a.lhead.mode:
            yield "latest: sealed, same HEAD", found(s, i, a, cfg)
        else:
            yield "latest: sealed, HEAD moved", swap(s, i, a._replace(phase="L-head"))
    elif cfg.parallel and a.role == "reader":
        for k, value in enumerate(a.saw):
            if value is None:
                read = get(s.slots, locate(a.lhead, len(a.lhist) + k + 1)) or "missing"
                order = "after" if any(a.saw[k + 1:]) else "before"
                yield f"latest: slot read completes {order} a higher one", swap(
                    s, i, a._replace(saw=a.saw[:k] + (read,) + a.saw[k + 1:]))
        prefix = ()
        for value in a.saw:
            if not isinstance(value, Commit):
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
        value = get(s.slots, locate(a.lhead, len(a.lhist) + 1))
        if isinstance(value, Commit):
            yield "latest: commit", swap(s, i, a._replace(lhist=a.lhist + (value,)))
        else:
            yield stopped(s, i, a, value or "missing", cfg, rules)


def stopped(s, i, a, value, cfg, rules):
    if isinstance(value, Seal):
        return "latest: seal", swap(s, i, a._replace(phase="L-seal"))
    if value == MARKER and rules.marker_restarts:
        return "latest: marker, restart", swap(s, i, a._replace(phase="L-head"))
    return "latest: end", found(s, i, a, cfg)


def checked(s, i, a, perm, cfg):
    """The final check ended with `perm` as the latest position it saw."""
    if perm > a.perm:
        return swap(s, i, finish(a))  # withheld; the caller learns nothing
    nxt = swap(s, i, a._replace(phase="send"))
    if a.check:
        nxt = fail(nxt, "P7 a check begun after the revoke passed")
    return nxt


def found(s, i, a, cfg):
    """A latest read finished with a.lhist."""
    perm = position(a.lhead, a.lhist)
    b = a._replace(lhead=None, lhist=(), saw=(), then="")
    if a.then == "confirm":
        same = tail(a.lhead, a.lhist)[1] == tail(a.head, a.hist)[1]
        return swap(s, i, b._replace(phase="saved") if same else b._replace(
            phase="head", results=()))
    if a.then == "send":
        return checked(s, i, b, perm, cfg)
    if len(a.lhist) < a.began or a.lhist != s.truth[:len(a.lhist)]:
        return fail(swap(s, i, b), "P4 a latest read missed a write that landed before it began")
    if cfg.perms and perm == 0:
        return swap(s, i, b._replace(phase="L-head", then="send"))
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
        commit = get(s.slots, locate(a.head, rev))
        where = "token: read slot"
        if commit == MARKER and rules.marker_restarts:
            yield "token: marker, restart", swap(s, i, a._replace(phase="head", head=None))
            return
    nxt = swap(s, i, Actor(a.role, "done"))
    if cfg.perms:
        nxt = swap(s, i, Actor(a.role, "L-head", then="send") if rules.token_check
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
        while isinstance(value := get(s.slots, locate(a.head, len(hist) + 1)), Commit):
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
    done = [len(s.head.hist)]
    if not rules.marker_after_fold:
        done += [len(r.new.hist) for r in s.net if isinstance(r, Cas) and r.kind == "fold"]
    for name, value in s.slots:
        if isinstance(value, Commit):
            ready = value.rev <= max(done)
        else:
            ready = value != MARKER and name[:3] != identity(s.head) and (
                value.rev <= len(s.head.hist))
        request = Mark(name, value, ("cleaner", 0))
        if ready and request not in s.net:
            yield "inspect a folded slot, send its replacement", s._replace(net=s.net | {request})


ROLES = {"server": server, "reader": reader, "token": token_reader, "folder": folder}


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
                    version=cfg.head.n, confirmed=cfg.confirmed)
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
            nxt = within_limits(nxt, cfg)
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
            if cfg.goal:
                backward.setdefault(nxt, []).append(state)
        if len(paths) > STATE_LIMIT:
            raise RuntimeError(f"{cfg.name}: state budget exceeded")
    if cfg.goal:
        able = [s for s in order if s.confirmed]
        reached = set(able)
        while able:
            for before in backward.get(able.pop(), ()):
                if before not in reached:
                    reached.add(before)
                    able.append(before)
        unable = [state for state in order if state not in reached]
        for state in unable:
            if why_blocked(state, cfg) and not any(successors(state, cfg, rules)):
                stop(state, "P9 the revoke can no longer be confirmed; "
                     + why_blocked(state, cfg))
        if unable:
            stop(unable[0], "P9 the revoke can no longer be confirmed")
    missing = [want for want in cfg.must_see if want not in labels and rules == Rules()]
    assert not missing, f"{cfg.name} never reached {missing}"
    assert not labels & set(cfg.never), f"{cfg.name} reached {labels & set(cfg.never)}"
    return {"scenario": cfg.name, "states": len(paths), "edges": edges}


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


def saved(rev, before=None, key="", op="write", arg="", perm=0):
    root = (rev, "setup")
    return Commit(rev, root, ("digest",) + root, before.digest if before else None,
                  before.root if before else None, (("amy", key or f"s{rev}", op, arg),), perm)


READER, TOKEN, FOLDER = Actor("reader"), Actor("token"), Actor("folder", runs=1)
ATTACH, DETACH, RESTORE, REVOKE = (("attach", ()), ("detach", ()), ("restore", ()), ("revoke", ()))

X, Y, Z = write("x"), write("y"), write("z")


def full_head(perm=0, revoked_by_takeover=False):
    """Two packs, two closed epochs and an active epoch with one slot each.

    After a revoke by takeover only HEAD holds the new position, so the active
    epoch has no slot yet.
    """
    first = saved(1)
    second = saved(2, first)
    third = saved(3, second)
    fourth = saved(4, third, perm=perm)
    fifth = saved(5, fourth, perm=perm)
    packs = ((0, 1, first.root), (1, 2, second.root))
    head = log_head(n=9, epoch=9, base=4, hist=(first, second), root=second.root,
                    digest=second.digest, tip=(fourth.digest, fourth.root), packs=packs,
                    perm=int(revoked_by_takeover), closed=((7, "a", 2, 3), (8, "b", 3, 4)))
    slots = (((0, 7, "a", 0), third), ((0, 8, "b", 0), fourth), ((0, 9, "old", 0), fifth))
    truth = (first, second, third, fourth, fifth)
    if revoked_by_takeover:
        slots, truth = slots[:-1], truth[:-1]
    return {"head": head, "slots": slots, "truth": truth,
            "packs": packs, "closed_limit": 2, "pack_limit": 2}


def bad_seal(field, wrong):
    """A stored seal with one wrong field; the permission case follows a revoke."""
    perm = 1 if field == "perm" else 0
    first = saved(1, perm=perm)
    seal = make_seal(log_head(), (first,))._replace(**{field: wrong})
    return Scenario(f"bad-seal-{field}", (process(Y),), log_head(),
                    slots=(((0, 1, "old", 0), first), ((0, 1, "old", 1), seal)),
                    truth=(first,), perms=bool(perm), confirmed=perm,
                    must_see=("refuse the seal",), never=("send takeover",))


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
    Scenario("revoke-token", (owner(X, REVOKE), TOKEN, FOLDER), log_head(), perms=True,
             must_see=("revoke confirmed", "token: read slot",
                       "token: found in folded history")),
    # The revoke is a slot; another server may take over straight after it.
    Scenario("revoke-slot", (owner(X, REVOKE, Y), process(Z), FOLDER), log_head(), perms=True,
             must_see=("refuse: permission revoked", "revoke confirmed")),
    # The revoke is a takeover; the old owner still has answers in memory.
    Scenario("revoke-takeover", (owner(X, Y), process(REVOKE), READER), log_head(), perms=True,
             must_see=("revoke confirmed", "answer the reader")),
    # No reader: only the replaced owner, answering from memory, can fail here.
    Scenario("revoke-old-owner", (owner(X), process(REVOKE)), log_head(), perms=True,
             must_see=("revoke confirmed", "answer the caller")),
    Scenario("revoke-direct", (process(X), process(REVOKE), READER), Head(), perms=True,
             must_see=("revoke confirmed", "refuse: permission revoked",
                       "answer the reader")),
    Scenario("full-lists", (owner(X, head=full_head()["head"], hist=full_head()["truth"]),
                            process(REVOKE)._replace(limit=3)),
             goal=True, must_see=("merge the full pack list", "fold to make room"), **full_head()),
    Scenario("full-lists-revoked", (process(Y),), perms=True, confirmed=1, **full_head(1)),
    # The background folder alone on the same full lists, with a crash allowed.
    Scenario("folder-full", (FOLDER._replace(runs=2, limit=1), TOKEN), clean=True,
             must_see=("merge the full pack list", "send fold", "crash and return",
                       "token: marker, restart"), **full_head()),
    Scenario("folder-full-revoked", (FOLDER._replace(runs=2), process(Y)), perms=True,
             confirmed=1, must_see=("merge the full pack list", "send fold"),
             **full_head(revoked_by_takeover=True)),
    # Folder and takeover race for the same full lists.
    Scenario("folder-takeover", (FOLDER._replace(runs=2), process(REVOKE)._replace(limit=4)),
             goal=True, must_see=("merge the full pack list", "send fold", "send takeover",
                                  "fold to make room", "revoke confirmed"), **full_head()),
    Scenario("empty-epochs", (process(Y), process(REVOKE)._replace(limit=3)), log_head(),
             closed_limit=1, goal=True),
    # The revoker's HEAD is old and the slot it needs is already a marker.
    Scenario("revoke-markers", (process(REVOKE)._replace(limit=3), FOLDER), log_head(),
             slots=(((0, 1, "old", 0), saved(1)),), truth=(saved(1),), clean=True, goal=True,
             must_see=("read slot: marker",)),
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
                             tip=(head.digest, head.root))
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


# (scenario, what is broken, failure the search must report)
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
    ("revoke-slot", {"takeover_reads_perm": False}, "P7 a write"),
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
    ("full-lists", {"make_room": False}, "P9 the revoke can no longer"),
    ("full-lists", {"compact_packs": False}, "P9 the revoke can no longer"),
    ("full-lists", {"fold_keeps_digest": False}, "P9 HEAD lost the digest or root"),
    ("full-lists", {"takeover_makes_room": False}, "P9 the closed list in HEAD is longer"),
    ("folder-full", {"folder_makes_room": False}, "P9 the pack list in HEAD is longer"),
    ("folder-takeover", {"folder_makes_room": False}, "P9 the pack list in HEAD is longer"),
    ("folder-full", {"merge_keeps": ("digest", "perm")}, "P9 HEAD lost the digest or root"),
    ("folder-full", {"merge_keeps": ("root", "perm")}, "P9 HEAD lost the digest or root"),
    ("folder-full-revoked", {"merge_keeps": ("root", "digest")}, "P9 HEAD lost the permission"),
    ("full-lists-revoked", {"fold_keeps_perm": False}, "P9 HEAD lost the permission"),
    ("empty-epochs", {"drop_empty": False}, "P9 the revoke can no longer"),
    ("fold-crash", {"pack_first": "never"}, "P1 HEAD selects a pack"),
    ("fold-crash", {"pack_first": "assumed"}, "P1 HEAD selects a pack"),
    ("full-lists", {"pack_first": "assumed"}, "P1 HEAD selects a pack"),
) + tuple(
    (f"bad-seal-{field}", {"seal_checks": tuple(f for f in Seal._fields if f != field)}, message)
    for field, message in (
        ("last", "P1 HEAD no longer reaches a saved write"),
        ("digest", "P1 a saved slot does not chain"),
        ("rev", "P3 a stale seal"),
        ("root", "P1 a write was built on a root"),
        ("perm", "P7 a write approved before"))
)

# Removing these rules breaks no property here; the tests say why.
REDUNDANT = {"marker_exact"}


class Contract(unittest.TestCase):
    """Runs the search once per scenario, then once per broken rule."""

    reports: list = []
    caught: list = []
    limits: list = []

    def assert_broken(self, name, change, message):
        # Look only for this property, so a side effect cannot hide it.
        with self.assertRaises(Broken) as caught:
            run(name, Rules(**change), message[:2])
        self.assertIn(message, str(caught.exception))
        return str(caught.exception)

    def test_rules_hold_in_every_bounded_interleaving(self):
        for name in (*SCENARIOS, *GROUPS):
            with self.subTest(scenario=name):
                self.reports.append(run(name))

    def test_every_broken_variant_is_caught(self):
        for name, change, message in BROKEN:
            with self.subTest(scenario=name, broken=change):
                trace = self.assert_broken(name, change, message)
                self.caught.append({"property": message[:2], "scenario": name,
                                    "broken": change, "steps": trace.count("\n")})

    def test_every_rule_has_a_broken_variant(self):
        used = {rule for _, change, _ in BROKEN for rule in change}
        self.assertEqual(used | REDUNDANT, set(Rules._fields))
        self.assertFalse(used & REDUNDANT)

    def test_known_limit_a_checked_answer_may_follow_the_revoke(self):
        # An answer counts as started once its last check passes, even if its
        # first byte leaves later. Direct mode has the same limit.
        for name in ("revoke-takeover", "revoke-direct"):
            with self.subTest(scenario=name):
                with self.assertRaises(Broken) as caught:
                    run(name, only="LIMIT")
                trace = str(caught.exception)
                steps = trace.splitlines()
                confirmed = next(k for k, step in enumerate(steps) if "revoke confirmed" in step)
                sender = steps[-1].split(". ", 1)[1].split(": ", 1)[0]
                before = [step for step in steps[1:-1] if sender in step]
                self.assertIn("answer the reader", steps[-1])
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
            must_see=("nothing saved: confirm the revision", "answer the caller")))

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
        "model": "attached-log-bounded-v4",
        "scope": "abstract atomic store; no liveness, clocks, real storage or digests",
        "exploration": Contract.reports, "broken_variants_caught": Contract.caught,
        "known_limits": [trace.splitlines()[0] for trace in Contract.limits],
        "seconds": round(time.monotonic() - started, 1)}, indent=1))
