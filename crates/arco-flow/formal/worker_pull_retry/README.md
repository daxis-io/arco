# Worker-pull retry state machine: TLA+ model

`WorkerPullRetry.tla` is a bounded model of the local worker-pull retry, receipt,
and wake state machine in `crates/arco-flow/src/orchestration/worker_pull*`. It
checks safety exhaustively under its finite configuration and checks liveness
under explicit fairness. It is a model of the real code, not a proof of it. The
abstraction and its limits are listed below, and the mapping from each action
to source lines is in the module header.

The Rust test for the same recovery schedule is
`crates/arco-flow/src/orchestration/worker_pull/tests/retry_recovery.rs`
(`lost_retry_wake_readback_dispatches_one_attempt_and_replays_the_old_completion`).

## Scope

- One accepted frozen run, one task, one execution permit, attempts 1 and 2.
- Two overlapping invocation slots (`Slots == {1, 2}` in the module).
- Attempt 1 is claimed and started when the model begins. The model covers its
  retryable failed completion, the retry wake that dispatches attempt 2 at the
  persisted deadline, the attempt-2 claim, and replays of a completion or wake.
- Storage faults use the same three shapes as the Rust fault harness
  (`tests.rs`, `FaultBackend`): the write is lost before the pointer CAS
  (`Fault::Before`), the CAS succeeds but the caller sees an error
  (`Fault::After`), or the CAS succeeds and the readback of the selected pointer
  fails (`Fault::ReadBack`). Stale proposals are refused by the pointer CAS.
- Cold reopens drop a slot's in-flight proposal. Authority lives only in the
  selected state, so a reopen cannot change it.

## Pinned tools

| Tool | Version / artifact | Verification |
|---|---|---|
| Specular Lite | v1.7.1, commit `c13474a3c2bc0ac1b8bdc9aaccf770e51b04300d`, `skills/specular-lite/references/scripts.md` | Doc and `scripts/prepare.py` read from that commit |
| Java | Temurin OpenJDK `21.0.12.1+1` JRE, the artifact Specular's `prepare.py` pins | archive SHA-256 `dec50fc6f9fcd4fe3ae8cabf5a5fa68f6afc48841f7698e468e9aa5d54beed84` (matches pin) |
| TLC | `tla2tools.jar` v1.8.0 (`tlaplus/tlaplus` release `v1.8.0`), reports `TLC2 Version 2026.12.16.022133 (rev: 7c00e6c)` | SHA-256 `b6cd3c359d6b9f5ee8af6699fb8e0e87606cbbff644954fbe79fd8f4b68da6f7`. No upstream pin exists; the hash was recorded at fetch time. |
| CommunityModules | `202505152026`, `CommunityModules-deps.jar` | SHA-256 `044e8ecdfbca92d51d7eb4469422c2a7da1fe25dc8ad39c4a90e6622d6da4d99` (matches pin). Not imported by this model; on the classpath as Specular's runner does. |

The local Homebrew OpenJDK 17 was not used because Specular requires Java 21 or
later.

Specular's `scripts/tlc.py` wrapper was not used. It calls `prepare.py`, which
downloads a Temurin JRE into the user cache and also needs `assets/shared.zip`.
This model was run with `java -cp <tla2tools>:<CommunityModules> tlc2.TLC`
directly, with the same flags the wrapper uses: `-workers 1`, `-dumptrace json`
for counterexamples, and a fresh log per run.

## Running

Set paths to the pinned artifacts above (`JAVA`, `TLA2TOOLS`, `COMMUNITY`), then
run from a scratch directory. TLC writes side files (`states/`,
`*_TTrace_*.tla`) next to the module when it reports an error, so do not run it
inside the repository.

```bash
RUN=$(mktemp -d)   # scratch directory outside the repository
MODEL=crates/arco-flow/formal/worker_pull_retry   # from the repository root
cp "$MODEL"/WorkerPullRetry.tla "$MODEL"/WorkerPullRetry.cfg "$RUN"/
cd "$RUN"
"$JAVA" -Xmx4g -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 \
  -metadir ./meta -config WorkerPullRetry.cfg \
  -dumptrace json ./safety.trace.json WorkerPullRetry.tla > safety.log 2>&1
echo "exit $?"   # 0 = no error found in the finite configuration
```

Each configuration is a separate file:

| Config | Purpose | Expected exit |
|---|---|---|
| `WorkerPullRetry.cfg` | Exhaustive safety and action properties | 0 |
| `WorkerPullRetry.large.cfg` | Same, with a larger clock and budgets (sensitivity) | 0 |
| `WorkerPullRetryLive.cfg` | Liveness under `FairSpec` | 0 |
| `WorkerPullRetry.nofair.cfg` | Control: liveness without fairness | 13 (temporal violation) |
| `WorkerPullRetry.witness-*.cfg` | Reachability witnesses | 12 (invariant violated, by design) |

Exit 12 is an invariant violation and 13 is a temporal or action-property
violation. The witness configs are expected to be violated; each counterexample
is a trace to the state named in the config's comment. Run the witness configs
the same way with their file names. Run a configuration only once with
`-workers 1` so the reported state counts are reproducible. Treat a run that
stops early or reports a sample as inconclusive.

### Early-retry mutation

To check that the safety config can catch an early retry, copy the module to a
scratch directory, replace the line tagged `DEADLINE-GUARD` in `BeginWake` with
`/\ TRUE`, and run the safety config there. The expected result is
`Invariant NoEarlyRetry is violated`, with a counterexample in which a wake
commits at the completion time, before the persisted deadline. Set `ROOT` to the
repository root (`ROOT=$(git rev-parse --show-toplevel)`), with `JAVA`,
`TLA2TOOLS` and `COMMUNITY` set as in "Running". Each block starts from `ROOT`:

```bash
cd "$ROOT"
MODEL=crates/arco-flow/formal/worker_pull_retry
NC=$(mktemp -d)                              # scratch directory outside the repository
sed '/DEADLINE-GUARD/s/.*/    \/\\ TRUE/' "$MODEL"/WorkerPullRetry.tla > "$NC"/WorkerPullRetry.tla
cp "$MODEL"/WorkerPullRetry.cfg "$NC"/
cd "$NC"
"$JAVA" -Xmx4g -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 \
  -metadir ./meta-early -config WorkerPullRetry.cfg \
  -dumptrace json ./early.trace.json WorkerPullRetry.tla > early.log 2>&1
echo "exit $?"   # expect 12: Invariant NoEarlyRetry is violated
```

### Duplicate-dispatch negative control

`AtMostOnce` has to be able to see a second committed attempt-2 dispatch. This
control checks that it can. The scratch copy below lets a stale wake proposal
commit, so two wake proposals built on the same snapshot can both be selected.
Only the guard of `CommitOK` changes, and only for `wake`. Completion and claim
proposals still need the snapshot. Set `ROOT` to the repository root
(`ROOT=$(git rev-parse --show-toplevel)`), with `JAVA`, `TLA2TOOLS` and
`COMMUNITY` set as in "Running". Each block starts from `ROOT`.

Altered copy and safety config:

```bash
cd "$ROOT"
MODEL=crates/arco-flow/formal/worker_pull_retry
NC=$(mktemp -d)                              # altered scratch copy
cp "$MODEL"/WorkerPullRetry.tla "$MODEL"/WorkerPullRetry.cfg "$NC"/
python3 - "$NC/WorkerPullRetry.tla" <<'PY'
import sys
p = sys.argv[1]
text = open(p).read()
old = 'CommitOK(s) ==\n    /\\ pc[s] = "pending"\n    /\\ ver = snap[s]\n'
new = 'CommitOK(s) ==\n    /\\ pc[s] = "pending"\n    /\\ (ver = snap[s] \\/ op[s] = "wake")\n'
assert text.count(old) == 1, text.count(old)     # exactly one CommitOK guard
open(p, "w").write(text.replace(old, new))
PY
cd "$NC"
"$JAVA" -Xmx4g -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 \
  -metadir ./meta-a -config WorkerPullRetry.cfg \
  -dumptrace json ./neg-a.trace.json WorkerPullRetry.tla > neg-a.log 2>&1
echo "exit $?"   # expect 12: Invariant AtMostOnce is violated
```

The counterexample in `neg-a.log` has nine states. The actions are
`BeginComplete(1)`, `Tick`, `Tick`, `CommitOK(1)` (attempt-1 failure, deadline
2), `BeginWake(1)` and `BeginWake(2)` (both on snapshot version 2),
`CommitOK(1)` (`nDisp2 = 1`, version 3), and `CommitOK(2)`, the stale second
selection (`nDisp2 = 2`, version 4).

Confirm that no other invariant or property is the cause. Remove only the
`AtMostOnce` line from the config and rerun the same altered module. Every other
invariant and property holds on the whole altered graph:

```bash
grep -v '^    AtMostOnce$' WorkerPullRetry.cfg > WorkerPullRetry.noAtMostOnce.cfg
"$JAVA" -Xmx4g -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 \
  -metadir ./meta-b -config WorkerPullRetry.noAtMostOnce.cfg \
  -dumptrace json ./neg-b.trace.json WorkerPullRetry.tla > neg-b.log 2>&1
echo "exit $?"   # expect 0: 2937188 generated, 512445 distinct, depth 29
```

Masking control: the same mutation on the module as merged in #748, which
counts each attempt-2 dispatch when its proposal is built. Both committed wakes
record `nDisp2 = 1`, so `AtMostOnce` does not fire. Run it (it starts from `ROOT`):

```bash
cd "$ROOT"
OLD=$(mktemp -d)
git show 15c4aa74e57f8be934cb58f5215aff61d1dee0f1:"$MODEL"/WorkerPullRetry.tla > "$OLD"/WorkerPullRetry.tla
cp "$MODEL"/WorkerPullRetry.cfg "$OLD"/
python3 - "$OLD/WorkerPullRetry.tla" <<'PY'
import sys
p = sys.argv[1]
text = open(p).read()
old = 'CommitOK(s) ==\n    /\\ pc[s] = "pending"\n    /\\ ver = snap[s]\n'
new = 'CommitOK(s) ==\n    /\\ pc[s] = "pending"\n    /\\ (ver = snap[s] \\/ op[s] = "wake")\n'
assert text.count(old) == 1, text.count(old)
open(p, "w").write(text.replace(old, new))
PY
cd "$OLD"
"$JAVA" -Xmx4g -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 \
  -metadir ./meta-c -config WorkerPullRetry.cfg \
  -dumptrace json ./neg-c.trace.json WorkerPullRetry.tla > neg-c.log 2>&1
echo "exit $?"   # expect 0: the duplicate selection is masked
```

The masking run explores the same 2937188 states and 512445 distinct states as
the run above. The two graphs differ only in the counter values recorded on
stale-selected states, and `ver` and `pc` keep those states distinct in both
runs. The state count therefore does not show the masking. The invariant does:
only the counting rule differs between the two runs, and only the revised rule
records a second dispatch.

`TypeOK` gives each counter the range `0..2`, so a second dispatch is reported
by `AtMostOnce` and not as a type error. No precondition restricts the
selection rule in the altered copy.

## Results (final configuration, bounded)

Configuration `MaxTime = 4, Backoff = 2, FaultBudget = 2, ReopenBudget = 2`.
Counts come from one TLC run per configuration with one worker. These rows are
from the module revised for the duplicate-dispatch count (counters bumped at
commit). The safety, larger-bounds, liveness and early-retry counts equal the
#748 counts, because legal runs visit the same states.

| Run | Result | States generated / distinct | Depth |
|---|---|---|---|
| Safety (`WorkerPullRetry.cfg`) | No error; invariants `TypeOK`, `PermitConsistent`, `StateShape`, `NoEarlyRetry`, `AtMostOnce`, `ReceiptIdentity` and properties `RetryDeadlinePersistent`, `ReplayNoOp` hold on the complete graph | 1,223,240 / 219,513 | 27 |
| Larger bounds (`MaxTime = 6, FaultBudget = 3, ReopenBudget = 3`) | No error, same properties | 19,012,137 / 3,209,696 | 33 |
| Liveness (`WorkerPullRetryLive.cfg`, `FairSpec`) | `EventualDispatch`, `EventualClaim` hold on the complete graph (temporal check over 439,026 distinct states, tableau-expanded) | 1,223,240 / 219,513 | 27 |
| Control: liveness without fairness | `EventualDispatch` violated (stuttering behavior) | 520,339 / 112,390 before violation (the count before a violation varies between runs; #748 recorded 549,684 / 117,475) | - |
| Mutation: retry wake without the deadline guard | `NoEarlyRetry` violated after four steps (`BeginComplete(1)`, `CommitOK(1)`, `BeginWake(1)`, `CommitOK(1)`, all at time 0, deadline 2) | 180 / 123 | - |
| Mutation: pointer CAS ignores snapshot | `RetryDeadlinePersistent` violated: a stale second completion (`BeginComplete(2)` built at time 1) overwrote the persisted deadline from 2 to 3 while in `RetryWait` | 511 / 270 (#748 run, not rerun for the revision) | - |
| Negative control A: stale wake selected (altered copy, safety config) | `AtMostOnce` violated (exit 12); two wake selections, `nDisp2` 1 then 2 | 6,416 / 2,412 before violation; trace depth 9 | - |
| Negative control B: as A, `AtMostOnce` removed | Every other invariant and property holds (exit 0) | 2,937,188 / 512,445 | 29 |
| Negative control C: as A, counting at proposal time (#748 module) | `AtMostOnce` holds (exit 0): duplicate masked | 2,937,188 / 512,445 | 29 |

### Reachability witnesses

Each witness asserts that a state is impossible. The violation is the evidence
that the state is reachable. Each counterexample ends in the named state. All eight witness configs were
rerun on the revised module, and each reports its named invariant violated
(exit 12).

| Witness | Reached? | Shortest path shown |
|---|---|---|
| Two overlapping proposals on one pointer version, one stale | Yes (`staleCnt = 1`) | `BeginComplete(1)`, `BeginComplete(2)` at the same version, `CommitOK(1)`, `StaleFail(2)` |
| Both slots pending at once | Yes | as above |
| Completion commit with an error to the caller (`lostResp`) | Yes | `BeginComplete`, `Tick`, `Tick`, `CommitLostResp` |
| Wake commit with a failed readback (`readbackFail`) | Yes | `BeginWake`, `CommitReadbackFail` |
| Both uncertain commits in one behavior | Yes | `BeginComplete`, `Tick`, `Tick`, `CommitLostResp`, `BeginWake` (at the deadline, `now = 2`), `CommitReadbackFail` |
| Retry due but not dispatched | Yes | a `RetryWait` state with `now >= retryNB` |
| Attempt 2 claimed | Yes | `BeginClaim` after dispatch |
| Completion replay after an uncertain commit | Yes | `ReplayComplete` after `CommitLostResp` |

## Checked properties

- **Receipt identity** (`ReceiptIdentity`): every completion reply equals the
  committed completion's accepted time.
- **No extra selected revision or permit change on replay**
  (`ReplayNoOp`): `ReplayComplete` and `ReplayWake` leave the selected
  authority and the pointer version unchanged. This holds by construction in
  the model. The Rust test checks the real path.
- **Persisted retry deadline** (`RetryDeadlinePersistent`): the deadline is set
  when the task enters `RetryWait` and does not change while it waits.
- **No early attempt-2 dispatch or claim** (`NoEarlyRetry`): `disAt` and
  `claimAt` are at or after `retryNB`.
- **At most one logical attempt-2 dispatch** (`AtMostOnce`): each count is
  bumped when a commit takes effect (`Bump`), from the selected state at that
  moment. A proposal's snapshot cannot supply the count, so a second committed
  dispatch is visible. The duplicate-dispatch negative control below checks
  this.
- **Stale proposals**: a CAS is accepted only when the pointer version still
  equals the snapshot the proposal was built on. The stale-commit mutation shows
  this guard is load-bearing.

## Liveness

Under `FairSpec` the model assumes:

1. `WF(Tick)`: the clock keeps advancing until `MaxTime`.
2. `WF(\E s : BeginWake(s))`: while a retry is due and undispatched, some
   invocation eventually calls advance. In the real system this is the
   controller or sweeper cadence.
3. `WF(\E s : BeginClaim(s))`: while a dispatch awaits a claim, a worker keeps
   polling.
4. `WF(Settle(s))` for each slot: a pending proposal eventually resolves.
5. Faults and reopens are bounded (`FaultBudget`, `ReopenBudget`).

The control run confirms that the property depends on these assumptions and is
not satisfied vacuously.

**Gate status: incomplete, but it covers the model.** The model shows eventual
dispatch and eventual claim under assumptions 1 to 5 within `MaxTime = 4`. It does
not cover:

- unbounded time. `Quiesce` ends each behavior at the horizon, and completions are
  enabled only when their deadline falls inside the horizon, so the result is a
  finite-horizon guarantee;
- lease expiry, heartbeat, the start lease, the snapshot-hold fence, and
  reclaim of an expired permit, which are all outside this model;
- the lock TTL and its fencing token. The model replaces them with a CAS
  snapshot, which covers more interleavings but does not model lock liveness;
- the anti-entropy sweeper as a concrete process. Assumption 2 stands in for it;
- more than two invocation slots, and more than one task or run.

## Abstractions (where the model is more permissive than the code)

- No distributed lock. Proposals are checked only by the CAS snapshot. The code
  also fences on the lock token, which can only reject more proposals.
- The proposal is computed at `Begin` from the state the slot sees then. The code
  recomputes after a `PULL_RECHECK`; a fresh `Begin` models that.
- The clock is a counter. Lease deadlines and the 24-hour receipt retention are
  assumed to lie beyond `MaxTime`, so replays are always within retention.
- The completion's retry delay is a constant `Backoff`. The code's delay is
  `retry_deadline(event_id, timestamp, attempt)` plus jitter (`fold.rs`),
  or the Rivers profile's delay. The model keeps only "the deadline is persisted
  and enforced", which is what the properties check.

## Source map

| Model | Source (`crates/arco-flow/src/orchestration/`) |
|---|---|
| `BeginComplete`, `ReplayComplete` | `worker_pull/callbacks.rs` `completed()` line 333. Replay returns the stored completion at 365-374; the first completion commits at 415-423. |
| `CommitOK`, `CommitLost*`, `StaleFail` | `worker_pull.rs` `transact()` 1192, `transact_locked()` 1281; `compactor/service.rs` `compact_events_internal` 795 (recheck at 862-871, 1488-1489), `publish_manifest` 2325 (`valid_before` recheck 2401, pointer CAS 2386), readback `read_worker_pull_manifest` 1749 |
| `BeginWake`, `ReplayWake` | `worker_pull/advance.rs` `advance()` 17, `prepare_advance()` 109, `dispatch_due()` 211 (outbox check 226); `controllers/anti_entropy.rs` `due_retry_attempt` 493 (deadline gate) |
| `BeginClaim` | `worker_pull.rs` `prepare_claim()` 857, `eligible()` 943 |
| Retry deadline set on `RetryWait` entry | `compactor/fold.rs` 3003 |
| Authority record | `worker_pull.rs` `Receipt` 221, `PullState` 307 |

Rust tests that exercise the same paths:

- `worker_pull/tests.rs`: `FaultBackend` (`Fault::Before`/`After`/`ReadBack`),
  `ManualClock`, `rivers_retry_replays_a_lost_completion_and_dispatches_only_when_due`
  (adjacent: lost completion and a clean wake),
  `due_wake_requires_selected_readback_even_with_the_folded_successor`
  (readback fault on plan-admission dispatch), and
  `callback_replays_selected_completion_after_readback_failure`.
- `worker_pull/tests/retry_recovery.rs`: the schedule in this README's
  "Schedule" section below, with a failed retry-wake readback.

## Schedule of `lost_retry_wake_readback_dispatches_one_attempt_and_replays_the_old_completion`

1. Admit the Rivers-profile plan, claim and start attempt 1, and fail it as
   retryable. Inject `Fault::After`: the completion CAS takes effect, the caller
   gets 503.
2. Cold reopen. Replay the identical completion: 200, same accepted time, no
   pointer write, same revision.
3. At `deadline - 1`, an advance and an empty claim do nothing.
4. Advance to exactly the persisted deadline. Inject `Fault::ReadBack`: the wake
   CAS takes effect, the caller gets 503.
5. Cold reopen. Replay the wake: one attempt-2 dispatch row, no pointer write.
6. Claim obtains attempt 2; replaying the claim keeps its generation.
7. Replay the old completion after attempt 2 is claimed: same reply, same
   revision, permit still held by attempt 2.

Each injected fault asserts that it was consumed and that exactly one pointer
write took effect.
