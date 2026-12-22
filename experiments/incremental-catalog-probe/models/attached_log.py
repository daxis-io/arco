#!/usr/bin/env python3
"""Bounded model of the proposed attached catalog writer; not an implementation.

One abstract store holds HEAD and named log slots. Every storage request is
atomic. A sent request stays in the network until it can no longer succeed, so
it may arrive late, arrive again, or land without its sender learning about it.
Any actor may stop for ever at any step; a restarted one loses its memory.
Breadth-first search visits every interleaving of each small scenario and
prints the shortest trace to a broken property.

Known limit, kept as a test: an answer whose last permission check passed before
a revoke was confirmed may still be sent after it. Closing that gap would mean
waiting for every server's answers, including those of a dead server. What must
hold is that no check started after the confirmation passes on the old position,
and that no write approved under it commits.

History: the first version of this model found that gap, and found that a group
could return an error that was true at no committed revision. The design now
states the first as a limit and ends a group early to prevent the second.

Not modelled: liveness, clocks, retry windows, real object-store behaviour,
byte formats, size limits and content digests (identities are assumed unique).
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
    prev: Any  # root of the revision before it: the slot's digest link
    cmds: tuple
    perm: int


class Seal(NamedTuple):
    end: int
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
    root: Any = None  # digest of the last folded revision
    packs: int = 0
    closed: tuple = ()  # (epoch, claim, base, end) not yet folded
    perm: int = 0


class Put(NamedTuple):  # create only if the name is empty
    name: tuple
    value: Any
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
    fold_keeps_root: bool = True
    fold_keeps_digest: bool = True
    fold_keeps_perm: bool = True
    takeover_reads_perm: bool = True
    final_check: str = "fresh"  # or "cached", or "none"
    staged_receipts: bool = True
    confirm: str = "any-refusal"  # or "all-refused", or "none"
    make_room: bool = True
    compact_packs: bool = True
    drop_empty: bool = True
    end_group_early: bool = True


class Scenario(NamedTuple):
    name: str
    actors: tuple
    head: Head
    slots: tuple = ()
    truth: tuple = ()
    clean: bool = False
    perms: bool = False
    errors: bool = False
    attempts: int = 1  # ownership attempts allowed to each process
    closed_limit: int = 4
    pack_limit: int = 0  # 0: not counted
    confirmed: int = 0
    parallel: int = 0
    goal: bool = False  # confirming the revoke must stay reachable
    must_see: tuple = ()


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


def last_root(hist):
    return hist[-1].root if hist else None


def position(head, hist):
    """Highest permission position in HEAD or in a slot HEAD has not folded."""
    return max([head.perm] + [c.perm for c in hist[len(head.hist):]])


@lru_cache(maxsize=4096)
def resolve(head, slots):
    """The one history that storage now selects, or None if it has a hole."""
    hist = head.hist
    if head.mode == "direct":
        return hist
    end = head.closed[-1][3] if head.closed else head.base
    while True:
        value = get(slots, locate(head, len(hist) + 1))
        if isinstance(value, Commit):
            hist += (value,)
        elif value == MARKER or len(hist) < end:
            return None
        else:
            return hist


# --- Commands --------------------------------------------------------------
# A command is (key, operation, argument). "write" always succeeds.


def tables(commits):
    found = set()
    for commit in commits:
        for _, op, arg in commit.cmds:
            (found.add if op == "create" else found.discard)(arg)
    return found


def judge(commits, cmd, receipts=True):
    key, op, arg = cmd
    if receipts:
        for old in (c for commit in commits for c in commit.cmds):
            if old[0] == key:
                return "replay" if old == cmd else "key-reused"
    if op == "create" and arg in tables(commits):
        return "exists"
    if op == "drop" and arg not in tables(commits):
        return "missing"
    return "new"


def refused(outcome):
    return outcome not in ("new", "replay")


def plan_group(hist, group, rules, looked):
    """Check in arrival order. Returns (results, staged, commands consumed)."""
    use_saved = rules.receipts and not looked

    def run(cmds):
        staged, results = (), ()
        for cmd in cmds:
            pending = (Commit(0, (), None, staged, 0),) if staged else ()
            receipts = (hist if use_saved else ()) + (pending if rules.staged_receipts else ())
            outcome = judge(receipts, cmd)
            if outcome not in ("replay", "key-reused"):
                outcome = judge(hist + pending, cmd, receipts=False)
            results += ((cmd, outcome),)
            if outcome == "new":
                staged += (cmd,)
        return results, staged

    size = len(group)
    if rules.end_group_early:
        # Stop before the first command that would leave an earlier refusal
        # untrue at both the group's base and its result.
        for size in range(1, len(group) + 1):
            results, staged = run(group[:size])
            after = hist + ((Commit(0, (), None, staged, 0),) if staged else ())
            if not all(not refused(out) or out in (judge(hist, cmd), judge(after, cmd))
                       for cmd, out in results):
                size -= 1
                break
    return run(group[:size]) + (size,)


# --- Effects and checks ----------------------------------------------------


def fail(s, message):
    return s._replace(bad=s.bad + (message,))


def audit(s):
    """Checks that follow every change of the store or of the promises made."""
    selected = resolve(s.head, s.slots)
    if selected is None:
        return fail(s, "P5 a slot still needed by HEAD was replaced")
    kept = {cmd[0] for commit in selected for cmd in commit.cmds}
    if any(key not in kept for key, _, _ in s.acks):
        return fail(s, "P1 an acknowledged write was lost")
    if [(c.rev, c.cmds) for c in selected] != [(c.rev, c.cmds) for c in s.truth]:
        return fail(s, "P2 two writers committed: a landed write is outside the history")
    keys = [cmd[0] for commit in s.truth for cmd in commit.cmds]
    if len(keys) != len(set(keys)):
        return fail(s, "P1 one command took effect twice")
    if s.head.root != last_root(s.truth[:len(s.head.hist)]) and s.head.hist:
        if s.head.root != last_root(s.head.hist):
            return fail(s, "P9 HEAD lost the digest of the folded log")
    return s


def commit_lands(s, commit):
    s = s._replace(truth=s.truth + (commit,))
    # Moving the position itself is the revoker's own authority.
    if commit.perm < s.confirmed:
        s = fail(s, "P7 a write approved before a confirmed revoke committed")
    return s


def land(s, req, rules):
    """Apply one storage request atomically; None if its condition fails."""
    if isinstance(req, Put):
        if get(s.slots, req.name) is not None:
            return None
        if req.name in s.gone:
            s = fail(s, "P5 a delayed create landed in a used slot name")
        s = s._replace(slots=put(s.slots, req.name, req.value))
        if isinstance(req.value, Commit):
            s = commit_lands(s, req.value)
        return audit(s)
    if req.expected != s.head and (rules.fold_conditional or req.kind != "fold"
                                   or s.head == req.new):
        return None
    if req.version != s.version and rules.fold_conditional:
        s = fail(s, "P2 a superseded HEAD request took effect")
    s = s._replace(head=req.new, version=s.version + 1)
    if req.kind == "direct":
        s = commit_lands(s, req.new.hist[-1])
    if req.kind in ("takeover", "attach"):
        kept = tuple(g for g in s.granted if g[0] != identity(req.new)[:2])
        s = s._replace(granted=kept + ((identity(req.new)[:2], req.by),))
        if req.new.base != len(s.truth):
            s = fail(s, "P3 a stale seal chose where the new epoch begins")
    return audit(s)


def prune(s, rules):
    """Forget requests whose condition can never hold again."""
    live = []
    for req in s.net:
        if isinstance(req, Put):
            dead = rules.used_names != "delete" and get(s.slots, req.name) is not None
        else:
            dead = (rules.counter and req.expected.n != s.head.n
                    and (rules.fold_conditional or req.kind != "fold"))
        if not dead:
            live.append(req)
    return s if len(live) == len(s.net) else s._replace(net=frozenset(live))


def swap(s, i, actor, **changes):
    return s._replace(actors=s.actors[:i] + (actor,) + s.actors[i + 1:], **changes)


def acknowledge(s, results, began):
    for cmd, outcome in results:
        if refused(outcome):
            if not any(judge(s.truth[:r], cmd) == outcome
                       for r in range(began, len(s.truth) + 1)):
                s = fail(s, f"P8 '{outcome}' was not true at any latest revision")
            continue
        for commit in s.truth:
            if cmd in commit.cmds:
                ack = (cmd[0], commit.rev, commit.root)
                if ack not in s.acks:
                    s = s._replace(acks=tuple(sorted(s.acks + (ack,))))
                break
        else:
            s = fail(s, "P1 an acknowledged write was lost")
    return audit(s)


# --- Actors ----------------------------------------------------------------


def successor_head(head, rules, **changes):
    return head._replace(n=head.n + 1 if rules.counter else 0, **changes)


def folded(head, hist, rules, cfg):
    kept = hist
    if not rules.fold_keeps_root:
        kept = head.hist + tuple(c._replace(root=("refolded", c.rev))
                                 for c in hist[len(head.hist):])
    closed = tuple(c for c in head.closed
                   if c[3] > len(hist) or (not rules.drop_empty and c[2] == c[3]))
    return successor_head(
        head, rules, hist=kept, closed=closed,
        root=last_root(kept) if rules.fold_keeps_digest else None,
        packs=head.packs + 1 if cfg.pack_limit else 0,
        perm=position(head, hist) if rules.fold_keeps_perm else head.perm)


def new_epoch(i, a, h, rules, **changes):
    claim = {"attempt": (i, a.attempt), "process": (i, 0), "shared": "x"}[rules.claim]
    new = successor_head(h, rules, mode="log", claim=claim, **changes)
    # Epoch numbers restart in a new incarnation, the harder case for seal reuse.
    return new._replace(epoch=new.n - new.inc if rules.counter else h.epoch + 1)


def finish(a, cfg):
    todo = a.todo[1:]
    if not todo:
        return Actor(a.role, "done")
    phase = "own" if a.mine else "head"
    return a._replace(todo=todo, phase="idle" if cfg.errors else phase, req=None,
                      results=(), then="", lhead=None, lhist=(), looked=False, perm=0, check=0)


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
        yield "command arrives", swap(s, i, a._replace(
            began=len(s.truth), phase="own" if a.mine else "head"))
    elif phase == "head":
        yield "read HEAD", swap(s, i, enter(s, a))
    elif phase == "walk":
        name = locate(h, len(a.hist) + 1)
        value = get(s.slots, name)
        if isinstance(value, Commit):
            nxt = swap(s, i, a._replace(hist=a.hist + (value,)))
            expected = last_root(a.hist) if len(a.hist) > len(h.hist) else h.root
            if value.prev != expected:
                nxt = fail(nxt, "P9 the digest chain is broken at the folded position")
            yield "read slot: commit", nxt
        elif isinstance(value, Seal):
            nxt = swap(s, i, a._replace(phase="sealed", mine=None))
            if value.end != len(a.hist) or value.perm != position(h, a.hist):
                nxt = fail(nxt, "P3 a seal does not match the slots before it")
            yield "read slot: seal", nxt
        elif value == MARKER:
            yield "read slot: marker", swap(s, i, a._replace(phase="head"))
        elif a.mine == identity(h):
            yield "read slot: end, still owner", swap(s, i, a._replace(phase="own"))
        else:
            looked = a.looked
            if not rules.lookup_after_fence and kind == "group":
                looked = all(judge(a.hist, cmd) not in ("replay", "key-reused") for cmd in body)
            yield "read slot: end", swap(s, i, a._replace(phase="seal", looked=looked))
    elif phase == "seal":
        if kind == "attach":
            yield "already attached", swap(s, i, finish(a, cfg))
        elif not (rules.seal and (rules.detach_seals or kind != "detach")):
            yield "skip the seal", swap(s, i, a._replace(phase="sealed", mine=None))
        else:
            seal = Seal(len(a.hist), last_root(a.hist), position(h, a.hist))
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
            commit = a.req.value._replace(root=a.req.value.root + ("again",))
            yield send(s, i, a, Put((inc, epoch, claim, number + 1), commit, a.req.by),
                       "read back: empty, move to the next slot")
        else:
            # A marker does not say whose bytes it replaced; look for a receipt.
            yield "read back: seal or marker", swap(s, i, a._replace(
                phase="head", mine=a.mine if value == MARKER else None))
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
        yield "revoke confirmed", swap(s, i, finish(a, cfg), confirmed=1)
    elif phase.startswith("L-"):
        yield from latest(s, i, a, cfg, rules)


def enter(s, a):
    head = s.head
    return a._replace(head=head, version=s.version, hist=head.hist, results=(), req=None,
                      phase="walk" if head.mode == "log" else "direct",
                      mine=a.mine if a.mine == identity(head) else None)


def answer(s, i, a, cfg):
    nxt = swap(s, i, finish(a, cfg))
    if cfg.perms and a.perm < s.confirmed:
        nxt = fail(nxt, "LIMIT an answer checked before the revoke was sent after it"
                   if a.phase == "send" else "P7 an answer was sent without a final check")
    return "answer the caller", acknowledge(nxt, a.results, a.began)


def request_head(a, i, new, kind):
    return Cas(a.head, new, a.version, (i, a.attempt), kind)


def after_seal(s, i, a, cfg, rules, kind):
    h = a.head
    unfolded = len(a.hist) > len(h.hist)
    full_packs = cfg.pack_limit and h.packs >= cfg.pack_limit

    def fold(why):
        if full_packs and not rules.compact_packs:
            return
        if full_packs:
            new = successor_head(h, rules, packs=1)
            yield send(s, i, a, request_head(a, i, new, "compact"), "merge the full pack list")
        else:
            yield send(s, i, a, request_head(a, i, folded(h, a.hist, rules, cfg), "room"), why)

    if kind == "detach":
        if unfolded:
            yield from fold("fold everything before detach")
        else:
            new = successor_head(h, rules, mode="direct", epoch=0, claim=None, base=0, closed=())
            yield send(s, i, a, request_head(a, i, new, "detach"), "send detach")
        return
    if kind == "attach":
        yield "already attached", swap(s, i, finish(a, cfg))
        return
    empty = h.base == len(a.hist)
    closed = h.closed
    if (not empty and len(a.hist) > len(h.hist)) or (empty and not rules.drop_empty):
        closed += ((h.epoch, h.claim, h.base, len(a.hist)),)
    if len(closed) > cfg.closed_limit:
        if rules.make_room and unfolded:
            yield from fold("fold to make room")
        return
    if a.attempt >= max(cfg.attempts, a.limit):
        return  # bound: servers may otherwise replace each other for ever
    a = a._replace(attempt=a.attempt + 1)
    perm = position(h, a.hist) if rules.takeover_reads_perm else h.perm
    if kind == "revoke":
        perm = 1
    new = new_epoch(i, a, h, rules, base=len(a.hist), closed=closed, perm=perm)
    yield send(s, i, a, request_head(a, i, new, "takeover"), "send takeover")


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
    perm = h.perm if own and not rules.takeover_reads_perm else position(h, a.hist)
    if kind == "attach":
        if own:
            yield "attached", swap(s, i, finish(a, cfg))
        elif a.attempt < cfg.attempts:
            a = a._replace(attempt=a.attempt + 1)
            new = new_epoch(i, a, h, rules, base=len(a.hist))
            yield send(s, i, a, request_head(a, i, new, "attach"), "send attach")
        return
    if kind == "detach":
        yield (("begin detach", swap(s, i, a._replace(phase="seal"))) if own
               else ("detached", swap(s, i, finish(a, cfg))))
        return
    if kind == "restore":
        if own:
            return
        if h.inc:
            yield "restored", swap(s, i, finish(a, cfg))
        else:
            new = successor_head(h, rules)
            yield send(s, i, a, request_head(a, i, new._replace(inc=new.n), "restore"),
                       "send restore")
        return
    if kind == "revoke":
        if perm >= 1:
            yield "revoke is saved", swap(s, i, a._replace(phase="confirm-revoke"))
            return
        results, staged, perm = (), (("revoke", "write", ""),), 1
    else:
        if cfg.perms and perm >= 1:
            yield "refuse: permission revoked", swap(s, i, finish(a, cfg))
            return
        results, staged, size = plan_group(a.hist, body, rules, a.looked)
        if size < len(body):
            a = a._replace(todo=((kind, body[:size]), (kind, body[size:])) + a.todo[1:])
    a = a._replace(results=results, perm=perm if kind == "group" else 0)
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
    prev = last_root(a.hist) if len(a.hist) > len(h.hist) else h.root
    commit = Commit(rev, (rev, i, a.attempt) + tuple(c[0] for c in staged), prev, staged, perm)
    if own:
        yield send(s, i, a, Put(locate(h, rev), commit, (i, a.attempt)), "send slot")
    else:
        new = successor_head(h, rules, hist=a.hist + (commit,), root=commit.root, perm=perm)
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
    if landed is None or req not in s.net:
        return
    if isinstance(req, Put):
        if isinstance(req.value, Commit):
            b = a._replace(phase="saved", hist=a.hist + (req.value,))
            yield "slot saved, reply arrives", swap(landed, i, b)
        else:
            yield "seal saved, reply arrives", swap(landed, i, a._replace(
                phase="sealed", mine=None))
    elif req.kind in ("takeover", "attach"):
        yield f"{req.kind} saved, reply arrives", owns(landed, i, a)
    elif req.kind == "direct":
        yield "direct commit saved, reply arrives", swap(landed, i, a._replace(
            phase="saved", head=req.new, version=landed.version, hist=req.new.hist))
    elif req.kind in ("room", "compact"):
        yield f"{req.kind} saved, reply arrives", swap(landed, i, a._replace(
            phase="sealed", head=req.new, version=landed.version))
    else:
        yield f"{req.kind} saved, reply arrives", swap(landed, i, finish(a, cfg))


def latest(s, i, a, cfg, rules):
    """Latest read, used by readers and by every final check."""
    if a.phase == "L-head":
        h = s.head
        a = a._replace(check=s.confirmed if a.then == "send" else 0)
        if a.then == "send" and rules.final_check == "cached":
            yield "final check: cached position", checked(s, i, a, a.perm, cfg)
            return
        if a.role == "reader" and not rules.fresh_head:
            h = cfg.head
        b = a._replace(lhead=h, lhist=h.hist, saw=(None,) * cfg.parallel, phase="L-walk")
        yield ("latest: read HEAD", swap(s, i, b) if h.mode == "log"
               else found(s, i, b, cfg))
    elif a.phase == "L-seal":
        h = s.head if rules.fresh_head or a.role != "reader" else cfg.head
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
        return swap(s, i, finish(a, cfg))  # withheld; the caller learns nothing
    nxt = swap(s, i, a._replace(phase="send"))
    if a.perm < a.check:
        nxt = fail(nxt, "P7 a check begun after the revoke passed on the old position")
    return nxt


def found(s, i, a, cfg):
    """A latest read finished with a.lhist."""
    perm = position(a.lhead, a.lhist)
    b = a._replace(lhead=None, lhist=(), saw=(), then="")
    if a.then == "confirm":
        same = last_root(a.lhist) == last_root(a.hist)
        return swap(s, i, b._replace(phase="saved") if same else b._replace(
            phase="head", results=()))
    if a.then == "send":
        return checked(s, i, b, perm, cfg)
    if len(a.lhist) < a.began or a.lhist != s.truth[:len(a.lhist)]:
        return fail(swap(s, i, b), "P4 a latest read missed an acknowledged write")
    if cfg.perms and perm == 0:
        return swap(s, i, b._replace(phase="L-head", then="send"))
    return swap(s, i, finish(b, cfg))


def reader(s, i, a, cfg, rules):
    if a.phase == "idle":
        floor = max([rev for _, rev, _ in s.acks], default=0)
        yield "latest read begins", swap(s, i, a._replace(
            phase="L-head", then="result", began=floor))
    elif a.phase == "send":
        yield answer(s, i, a, cfg)
    elif a.phase.startswith("L-"):
        yield from latest(s, i, a, cfg, rules)


def token_reader(s, i, a, cfg, rules):
    if a.phase == "idle":
        for _, rev, root in s.acks:
            yield "token read begins", swap(s, i, a._replace(phase="head", results=(rev, root)))
        return
    if a.phase == "done":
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
    nxt = swap(s, i, Actor(a.role, "idle", runs=a.runs - 1) if a.runs else Actor(a.role, "done"))
    if not isinstance(commit, Commit) or (commit.rev, commit.root) != (rev, root):
        nxt = fail(nxt, "P6 a token no longer names the same revision and root")
    yield where, nxt


def folder(s, i, a, cfg, rules):
    """Slots are immutable, so reading them and HEAD can be one step here."""
    hist = resolve(s.head, s.slots)
    if a.runs and s.head.mode == "log" and hist:
        for size in range(len(s.head.hist) + 1, len(hist) + 1):
            req = Cas(s.head, folded(s.head, hist[:size], rules, cfg), s.version, (i, 0), "fold")
            yield "send fold", swap(s, i, a._replace(runs=a.runs - 1), net=s.net | {req})


def clean(s, rules):
    """Replace folded slots. The write is conditional on the folded bytes."""
    done = [s.head.hist]
    if not rules.marker_after_fold:
        done += [r.new.hist for r in s.net if isinstance(r, Cas) and r.kind == "fold"]
    for name, value in s.slots:
        if value == MARKER:
            continue
        if isinstance(value, Commit):
            ready = any(value.rev <= len(hist) for hist in done)
            # Without the condition, a number worked out from an older epoch's
            # base (0) reaches a live slot of this epoch.
            ready = ready or (not rules.marker_exact and name[:3] == identity(s.head)
                              and name[3] < len(s.head.hist))
        else:
            ready = name[:3] != identity(s.head) and value.end <= len(s.head.hist)
        if ready and rules.used_names == "delete":
            left = tuple(item for item in s.slots if item[0] != name)
            yield "delete a folded slot", s._replace(slots=left, gone=s.gone + (name,))
        elif ready:
            yield "replace a slot with a marker", audit(
                s._replace(slots=put(s.slots, name, MARKER)))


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
                    acks=tuple((c[0], t.rev, t.root) for t in cfg.truth for c in t.cmds),
                    version=cfg.head.n, confirmed=cfg.confirmed)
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
        for state in order:
            if state not in reached:
                stop(state, "P9 the revoke can no longer be confirmed")
    missing = [want for want in cfg.must_see if want not in labels and rules == Rules()]
    assert not missing, f"{cfg.name} never reached {missing}"
    return {"scenario": cfg.name, "states": len(paths), "edges": edges}


# --- Scenarios -------------------------------------------------------------


def write(key):
    return ("group", ((key, "write", ""),))


def log_head(**changes):
    return Head(n=1, mode="log", epoch=1, claim="old")._replace(**changes)


def owner(*todo, head=log_head(), hist=(), runs=0, errors=False):
    return Actor("server", "idle" if errors else "own", todo, head, head.n, hist or head.hist,
                 identity(head), runs=runs)


def process(*todo, errors=False):
    return Actor("server", "idle" if errors else "head", todo)


def saved(rev, key="", op="write", arg="", perm=0, prev=None):
    return Commit(rev, (rev, "setup"), prev, ((key or f"s{rev}", op, arg),), perm)


READER, TOKEN, FOLDER = Actor("reader"), Actor("token"), Actor("folder", runs=1)
ATTACH, DETACH, RESTORE, REVOKE = (("attach", ()), ("detach", ()), ("restore", ()), ("revoke", ()))

X, Y, Z = write("x"), write("y"), write("z")


def full_head(second_perm=0):
    """Two closed epochs, two packs and an active epoch: every list is full."""
    first = saved(1)
    second = saved(2, perm=second_perm, prev=first.root)
    third = saved(3, perm=second_perm, prev=second.root)
    head = log_head(n=3, epoch=3, base=2, packs=2, closed=((1, "a", 0, 1), (2, "b", 1, 2)))
    slots = (((0, 1, "a", 0), first), ((0, 2, "b", 0), second), ((0, 3, "old", 0), third))
    return {"head": head, "slots": slots, "truth": (first, second, third),
            "closed_limit": 2, "pack_limit": 2}


SCENARIOS = {cfg.name: cfg for cfg in (
    # The client retries x elsewhere while the first attempt is still in flight.
    Scenario("retry", (owner(X, runs=1), process(X), FOLDER), log_head(), clean=True,
             must_see=("a commit beat the seal", "crash and return",
                       "read back: seal or marker",
                       "read back: empty, send the same bytes")),
    # The same, when the first attempt is a direct commit and the log is attached.
    Scenario("retry-attach", (process(X), process(ATTACH, X, DETACH), process(X)), Head()),
    Scenario("attach-detach", (process(ATTACH, Y), process(DETACH), process(X)), Head(),
             must_see=("detach saved, reply arrives", "HEAD names this claim")),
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
    Scenario("latest-fold", (owner(X, Y), READER, FOLDER), log_head(), clean=True,
             must_see=("latest: marker, restart",)),
    Scenario("latest-takeover", (owner(X), process(Y), READER, FOLDER), log_head(), clean=True,
             must_see=("latest: sealed, same HEAD", "latest: sealed, HEAD moved")),
    Scenario("latest-parallel", (owner(X, Y), process(Z), READER), log_head(), parallel=2,
             must_see=("latest: slot read completes before a higher one",
                       "latest: slot read completes after a higher one")),
    Scenario("slot-names", (owner(X), process(Y), FOLDER), log_head(), clean=True),
    Scenario("token-takeover", (owner(X), process(Y), TOKEN, FOLDER), log_head(), clean=True,
             must_see=("token: marker, restart", "token: read slot",
                       "token: found in folded history")),
    Scenario("token-detach", (owner(X), process(DETACH), TOKEN, FOLDER), log_head(), clean=True),
    # The revoke is a slot; another server may take over straight after it.
    Scenario("revoke-slot", (owner(X, REVOKE, Y), process(Z), FOLDER), log_head(), perms=True,
             must_see=("refuse: permission revoked", "revoke confirmed")),
    # The revoke is a takeover; the old owner still has answers in memory.
    Scenario("revoke-takeover", (owner(X, Y), process(REVOKE), READER), log_head(), perms=True,
             must_see=("revoke confirmed",)),
    # No reader: only the replaced owner, answering from memory, can fail here.
    Scenario("revoke-old-owner", (owner(X), process(REVOKE)), log_head(), perms=True,
             must_see=("revoke confirmed", "answer the caller")),
    Scenario("revoke-direct", (process(X), process(REVOKE), READER), Head(), perms=True,
             must_see=("revoke confirmed", "refuse: permission revoked")),
    Scenario("full-lists", (owner(X, head=full_head()["head"], hist=full_head()["truth"]),
                            process(REVOKE)._replace(limit=3)),
             goal=True, must_see=("merge the full pack list", "fold to make room"), **full_head()),
    Scenario("full-lists-revoked", (process(Y),), perms=True, confirmed=1, **full_head(1)),
    Scenario("empty-epochs", (process(Y), process(REVOKE)._replace(limit=3)), log_head(),
             closed_limit=1, goal=True),
)}


def group_scenarios():
    """Every group of up to three commands on one table, alone; up to two with a rival."""
    first = saved(1, "k0", "create", "A")
    alphabet = (("k0", "create", "A"), ("k1", "create", "A"), ("k2", "create", "A"),
                ("k3", "drop", "A"), ("k1", "drop", "A"))
    for truth in ((), (first,)):
        head = log_head(hist=truth, base=len(truth), root=last_root(truth))
        for size in (1, 2, 3):
            for group in product(alphabet, repeat=size):
                rivals = [()] + [(process(("group", (cmd,)), errors=True),) for cmd in (
                    ("r1", "create", "A"), ("r2", "drop", "A")) if size < 3]
                for rival in rivals:
                    name = "group " + " ".join(f"{k}:{op}" for k, op, _ in group)
                    name += f" saved={len(truth)}" + (f" rival={rival[0].todo[0][1][0][1]}"
                                                     if rival else "")
                    yield Scenario(name, (owner(("group", group), head=head, errors=True),)
                                   + rival, head, truth=truth, errors=True)


def explore_groups(rules=Rules(), only=None):
    total = {"scenario": "groups", "groups": 0, "states": 0, "edges": 0}
    for cfg in sorted(group_scenarios(), key=lambda cfg: (len(cfg.actors), len(cfg.name))):
        report = explore(cfg, rules, only)
        total["groups"] += 1
        total["states"] += report["states"]
        total["edges"] += report["edges"]
    return total


def run(name, rules=Rules(), only=None):
    if name == "groups":
        return explore_groups(rules, only)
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
    ("latest-fold", {"used_names": "delete"}, "P4"),
    ("latest-fold", {"marker_restarts": False}, "P4"),
    ("latest-parallel", {"wait_for_lower": False}, "P4"),
    ("slot-names", {"used_names": "delete"}, "P5 a delayed create"),
    ("slot-names", {"marker_after_fold": False}, "P5 a slot still needed"),
    ("slot-names", {"marker_exact": False}, "P5 a slot still needed"),
    ("token-takeover", {"fold_keeps_root": False}, "P6"),
    ("token-takeover", {"marker_restarts": False}, "P6"),
    ("revoke-slot", {"takeover_reads_perm": False}, "P7 a write"),
    ("revoke-slot", {"fold_keeps_perm": False}, "P7 a write"),
    ("revoke-takeover", {"final_check": "none"}, "P7 an answer was sent without"),
    ("revoke-takeover", {"final_check": "cached"}, "P7 a check begun after"),
    ("revoke-old-owner", {"final_check": "none"}, "P7 an answer was sent without"),
    ("revoke-old-owner", {"final_check": "cached"}, "P7 a check begun after"),
    ("revoke-direct", {"final_check": "cached"}, "P7 a check begun after"),
    ("groups", {"confirm": "none"}, "P8"),
    ("groups", {"confirm": "all-refused"}, "P8"),
    ("groups", {"end_group_early": False}, "P8"),
    ("groups", {"staged_receipts": False}, "P1 one command took effect twice"),
    ("full-lists", {"make_room": False}, "P9 the revoke can no longer"),
    ("full-lists", {"compact_packs": False}, "P9 the revoke can no longer"),
    ("full-lists", {"fold_keeps_digest": False}, "P9 HEAD lost the digest"),
    ("full-lists-revoked", {"fold_keeps_perm": False}, "P7 a write"),
    ("empty-epochs", {"drop_empty": False}, "P9 the revoke can no longer"),
)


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
        for name in (*SCENARIOS, "groups"):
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
        self.assertEqual(used, set(Rules._fields))

    def test_known_limit_a_checked_answer_may_follow_the_revoke(self):
        # Not a rule failure: the check passed first, and nothing can recall an
        # answer that has started. Direct mode has the same limit.
        for name in ("revoke-takeover", "revoke-direct"):
            with self.subTest(scenario=name):
                with self.assertRaises(Broken) as caught:
                    run(name, only="LIMIT")
                trace = str(caught.exception)
                steps = trace.splitlines()
                confirmed = next(k for k, step in enumerate(steps) if "revoke confirmed" in step)
                sender = steps[-1].split(". ", 1)[1].split(": ", 1)[0]
                before = [step for step in steps[1:-1] if sender in step]
                self.assertIn("answer the caller", steps[-1])
                self.assertLess(steps.index(before[-1]), confirmed)
                self.limits.append(trace)

    def test_a_refusal_undone_by_the_next_command_ends_the_group(self):
        # Table A exists. The second drop is "missing" only between the drops
        # and the create, so the create must start the next group.
        truth = (saved(1, "k0", "create", "A"),)
        group = (("k1", "drop", "A"), ("k2", "drop", "A"), ("k3", "create", "A"))
        self.assertEqual(plan_group(truth, group, Rules(), False)[2], 2)
        self.assertEqual(plan_group(truth, group, Rules(end_group_early=False), False)[2], 3)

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
        "model": "attached-log-bounded-v2",
        "scope": "abstract atomic store; no liveness, clocks, real storage or digests",
        "exploration": Contract.reports, "broken_variants_caught": Contract.caught,
        "known_limits": [trace.splitlines()[0] for trace in Contract.limits],
        "seconds": round(time.monotonic() - started, 1)}, indent=1))
