# Worker-pull retry state machine: TLA+ model

`WorkerPullRetry.tla` is a bounded model of the local worker-pull retry, receipt,
and wake state machine in `crates/arco-flow/src/orchestration/worker_pull*`. It
models local workflow retries and storage response loss. It checks safety
exhaustively under its finite configuration and checks liveness under explicit
fairness. It is a model of the real code, not a proof of it. The abstraction and
its limits are listed below, and the mapping from each action to source lines is
in the module header.

`WorkerPullRetryMutants.tla` holds the negative controls. It extends the reference
module and replaces one action in each spec. The reference module is not edited
for a control.

The Rust test for the same recovery schedule is
`crates/arco-flow/src/orchestration/worker_pull/tests/retry_recovery.rs`
(`lost_retry_wake_readback_dispatches_one_attempt_and_replays_the_old_completion`).

## Scope

- One accepted frozen run, one task, one execution permit, attempts 1 and 2.
- Two overlapping invocation slots (`Slots == {1, 2}` in the module).
- Attempt 1 is claimed and started when the model begins. The model covers its
  retryable failed completion, the retry wake that dispatches attempt 2 at the
  persisted deadline, the attempt-2 claim, replays of a completion or a wake, and
  cold reopens.
- Each mutation of the selected authority has three phases, in the order of the
  real code (see "Commit phases" below): an immutable candidate write, the
  pointer compare-and-swap (CAS) that selects it, and the caller's readback and
  answer.
- Storage faults: the candidate write is lost (`WriteLostBefore`), the CAS is lost
  before it takes effect (`CasLostBefore`), the CAS takes effect but the caller
  sees an error (`CasLostResp`, `Fault::After` in `tests.rs`), or the CAS takes
  effect and the readback fails (`ReadFail`, `Fault::ReadBack`). A proposal whose
  snapshot is stale is refused (`Stale`).
- The retry deadline is anchored at the selected retryable completion (`anc`).
  Wake and claim proposals copy the selected deadline but cannot set the anchor.
- Replays are identified by a step label, and each replay returns an outcome that
  is checked on that step (see "Labels and replies").

## Commit phases

| Phase | Model action | Real code | Authority |
|---|---|---|---|
| proposed | `Begin*` | the proposal is built from the selected state under the lock | none |
| written | `WriteOK`, `WriteLostBefore` | immutable candidate at a new path (`put_raw` with `DoesNotExist`) | none: the pointer has not moved (`CandidateGrantsNothing`) |
| selected | `CasOK`, `CasLostResp` (took effect); `CasLostBefore` (did not) | pointer put with `MatchesVersion` on the snapshot | the new state is selected only when the CAS took effect; `Bump` counts it (#753) |
| answered | `ReadOK`, `ReadFail` | readback of the selected pointer, then the reply | none: it only reports the outcome |

A cold reopen (`Reopen`) can happen in any phase. It drops the in-flight proposal.
A reopen after selection (`pc = selected`) leaves the selected state unchanged, so
the next replay answers from it.

## Authority, labels and replies

- `auth` is the selected authority: the state, permit, deadline `retryNB`, the
  completion and dispatch and claim times, and the counters. `ver` is the pointer
  version. `ver` moves exactly when `auth` changes, and then by one
  (`SelectionByCASOnly`, a biconditional; see "Checked properties").
- `anc` is the deadline anchor. A selected completion sets it to the deadline it
  proposed. No wake or claim changes it. `DeadlineAnchored` requires
  `auth.retryNB = anc` while the task is in `RetryWait`, `Dispatched2`, or
  `Claimed2`.
- `lbl` is the label of the last step. A completion replay sets
  `<<"rC", s, "complete">>`, a wake replay sets `<<"rW", s, "wake">>`, and a reopen
  of a selected slot sets `<<"reopenSel", s, op>>`. Every other step sets
  `NoLbl`. A mutant that changes what a replay does is still a replay, so the
  check fires.
- `out` is the outcome the current step returns. Every step sets it:
  - a completion replay returns the stored completion's **accepted time**,
    `auth.compAt`. The stored `Completion` record (`worker_pull.rs` 213) also holds
    `digest` and `state`. This model fixes those two and carries only the accepted
    time as the modeled outcome,
  - a wake replay returns the **successful no-advance reply**: `advance()` returns
    early at `advance.rs` 34-42 with `advanced = 0` and `observed_revision` equal to
    the selected manifest's revision (`AdvanceReply`, `worker_pull.rs` 192). In the
    model, the observed revision is `ver`. The wake reply is not a dispatch time,
  - every other step returns `NoOut`.
- `lastRep[s]` is the slot's memory of the outcome its last replay returned. The
  reference model never reads it to decide an outcome. The suppression controls use
  it to decide their mutation.

`ReplayNoOp` checks `out` on every replay step. A repeated replay of the same slot,
which can only be a step that leaves the state unchanged in the reference model, is
therefore checked too. A replay that returns no outcome, or a wrong one, is caught on
that step, even when the same slot's earlier replay returned the right value.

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
directly, with the flags below. TLC's log reports `1 worker on 16 cores`, and
`-workers 1` keeps the reported counts reproducible.

## Running

Set paths to the pinned artifacts above (`JAVA`, `TLA2TOOLS`, `COMMUNITY`). The
runs reported here used `-Xmx8g` for the standard and negative-control bounds, and
`-Xmx12g` for the larger bounds. The `-Dtlc2.tool.queue.IStateQueue=tlc2.tool.queue.MemStateQueue`
flag keeps the state queue in memory; TLC still spills to the metadir when the heap
fills, so a larger bound needs free disk as well. TLC writes side files
(`states/`, `*_TTrace_*.tla`, the metadir) next to the module when it runs or
reports an error. Run from a scratch directory, never inside the repository.

Each configuration is a separate file and is run from a fresh scratch copy:

```bash
ROOT=$(git rev-parse --show-toplevel)
MODEL=$ROOT/crates/arco-flow/formal/worker_pull_retry
# run_tlc NAME CFG ROOT_MODULE [PATCH_SCRIPT]
#   Copies the model into a new scratch directory, applies an optional Python patch
#   to the root module (negative controls only), runs TLC once with one worker, and
#   prints the exit code. The log is in the scratch directory.
run_tlc() {
  local d; d=$(mktemp -d)
  cp "$MODEL"/*.tla "$d"/ && cp "$MODEL"/"$2" "$d"/ || return 1
  if [ -n "${4:-}" ]; then python3 -I "$4" "$d/$3" || return 1; fi
  (cd "$d" && "$JAVA" -Xmx8g -Dtlc2.tool.queue.IStateQueue=tlc2.tool.queue.MemStateQueue \
     -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 -metadir ./meta -config "$2" \
     -dumptrace json ./trace.json "$3" > ./tlc.log 2>&1; echo "$1 exit $?"; echo "log $d/tlc.log")
}
run_tlc safety WorkerPullRetry.cfg WorkerPullRetry.tla
```

Exit codes: 0 means no error was found in the finite configuration. 12 is an
invariant violation, and 13 is a temporal or action-property violation. Reachability
witnesses and the negative controls are expected to be violated, so their expected
exit is named in the table.

| Config | Root module | Checks | Expected exit |
|---|---|---|---|
| `WorkerPullRetry.cfg` | `WorkerPullRetry.tla` | Exhaustive safety, invariants and action properties | 0 |
| `WorkerPullRetry.intermediate.cfg` | `WorkerPullRetry.tla` | Same checks, clock 0..5, fault and reopen budgets 2 (the checked larger bound) | 0 |
| `WorkerPullRetry.large.cfg` | `WorkerPullRetry.tla` | Same checks, clock 0..5, fault and reopen budgets 3 (see "Results") | 0 |
| `WorkerPullRetryLive.cfg` | `WorkerPullRetry.tla` | Liveness under `FairSpec` | 0 |
| `WorkerPullRetry.nofair.cfg` | `WorkerPullRetry.tla` | Control: liveness without fairness | 13 |
| `WorkerPullRetry.witness-*.cfg` (13 invariant witnesses) | `WorkerPullRetry.tla` | Invariant witnesses, including the two consecutive same-slot replay witnesses | 12 |
| `WorkerPullRetry.witness-wake-recovery-after-reopen.cfg` | `WorkerPullRetry.tla` | Action-property witness | 13 |
| `WorkerPullRetry.mutant-replay-revision.cfg` | `WorkerPullRetryMutants.tla` | Control: a replay changes the revision | 13 |
| `WorkerPullRetry.mutant-suppress-complete.cfg` | `WorkerPullRetryMutants.tla` | Control: the repeat of a completion replay returns no outcome | 13 |
| `WorkerPullRetry.mutant-suppress-wake.cfg` | `WorkerPullRetryMutants.tla` | Control: the repeat of a wake replay returns no observed revision | 13 |
| `WorkerPullRetry.mutant-early-rewrite.cfg` | `WorkerPullRetryMutants.tla` | Control: early wake that rewrites the deadline, checked by `NoEarlyRetry` | 12 |
| `WorkerPullRetry.mutant-early-rewrite-anchored.cfg` | `WorkerPullRetryMutants.tla` | Same mutant, checked by `DeadlineAnchored` | 12 |
| `WorkerPullRetry.mutant-early-rewrite-blind.cfg` | `WorkerPullRetryMutants.tla` | Same mutant, checked by the old check `OldNoEarlyRetry`, which holds (it is blind) | 0 |
| `WorkerPullRetry.mutant-cas-ignores-snapshot.cfg` | `WorkerPullRetry.tla` (altered copy) | Control: CAS ignores the snapshot | 13 |
| `WorkerPullRetry.control-no-atmostonce.cfg` | `WorkerPullRetry.tla` (altered copy) | Control B: duplicate, with `AtMostOnce` removed; every other check holds | 0 |

Run a configuration once with `-workers 1`. A run that stops early or reports a
sample is inconclusive.

### Negative controls

Each control changes the code under test in a scratch copy only. The reference
module in the repository is not changed. Every patch is a small Python script
that is run with `python3 -I` on the scratch root module. Write them to a scratch
directory first:

```bash
SCRIPTS=$(mktemp -d)
cat > "$SCRIPTS/early_guard.py" <<'PY'
import sys
# Early-retry control: remove the deadline guard in BeginWake (the DEADLINE-GUARD line).
p = sys.argv[1]
lines = open(p).read().split("\n")
hits = [i for i, l in enumerate(lines) if "DEADLINE-GUARD" in l]
assert len(hits) == 1, len(hits)
lines[hits[0]] = "    /\\ TRUE"
open(p, "w").write("\n".join(lines))
PY
cat > "$SCRIPTS/dup_cas_wake.py" <<'PY'
import sys
# Duplicate-dispatch control: a wake may commit against a moved pointer (CasOK only).
p = sys.argv[1]
text = open(p).read()
old = 'CasOK(s) ==\n    /\\ pc[s] = "written"\n    /\\ ver = snap[s]\n'
new = 'CasOK(s) ==\n    /\\ pc[s] = "written"\n    /\\ (ver = snap[s] \\/ op[s] = "wake")\n'
assert text.count(old) == 1, text.count(old)
open(p, "w").write(text.replace(old, new))
PY
cat > "$SCRIPTS/dup_commit_wake.py" <<'PY'
import sys
# Same control on the #748 module, whose pointer step is named CommitOK.
p = sys.argv[1]
text = open(p).read()
old = 'CommitOK(s) ==\n    /\\ pc[s] = "pending"\n    /\\ ver = snap[s]\n'
new = 'CommitOK(s) ==\n    /\\ pc[s] = "pending"\n    /\\ (ver = snap[s] \\/ op[s] = "wake")\n'
assert text.count(old) == 1, text.count(old)
open(p, "w").write(text.replace(old, new))
PY
cat > "$SCRIPTS/cas_ignores_snapshot.py" <<'PY'
import sys
# Previous deadline control: the pointer CAS ignores the snapshot (every operation).
p = sys.argv[1]
text = open(p).read()
old = 'CasOK(s) ==\n    /\\ pc[s] = "written"\n    /\\ ver = snap[s]\n'
new = 'CasOK(s) ==\n    /\\ pc[s] = "written"\n    /\\ TRUE\n'
assert text.count(old) == 1, text.count(old)
open(p, "w").write(text.replace(old, new))
PY
```

**Early retry** (`NoEarlyRetry` must catch it). The wake has no deadline guard:

```bash
run_tlc early WorkerPullRetry.cfg WorkerPullRetry.tla "$SCRIPTS/early_guard.py"   # expect 12: NoEarlyRetry
```

**Early wake that rewrites the deadline.** `WorkerPullRetryMutants.tla` has
`MutBeginWake`, which has no guard and sets the selected deadline to the dispatch
time. The deadline anchor still holds the completion's value, so the early
dispatch is caught by `NoEarlyRetry` and by `DeadlineAnchored`. The old check
compares against the selected deadline, which the mutant has rewritten, so it
cannot see the early dispatch:

```bash
run_tlc mutant-early-rewrite WorkerPullRetry.mutant-early-rewrite.cfg WorkerPullRetryMutants.tla          # expect 12: NoEarlyRetry
run_tlc mutant-anchored WorkerPullRetry.mutant-early-rewrite-anchored.cfg WorkerPullRetryMutants.tla      # expect 12: DeadlineAnchored
run_tlc mutant-blind WorkerPullRetry.mutant-early-rewrite-blind.cfg WorkerPullRetryMutants.tla            # expect 0: OldNoEarlyRetry holds
```

**Replay that changes the revision.** `MutReplayComplete` returns the same accepted
time as the real replay, but advances the pointer version. `ReplayNoOp` must be
violated:

```bash
run_tlc mutant-replay WorkerPullRetry.mutant-replay-revision.cfg WorkerPullRetryMutants.tla            # expect 13: ReplayNoOp
```

**Replay that drops its reply on a repeat.** The first replay of a slot is
correct. A repeat of the same slot's replay returns no outcome (`out = NoOut`), and
the slot's memory (`lastRep`) keeps the earlier correct value, so the stored state
would still look right. `MutSuppressComplete` and `MutSuppressWake` make this
change for completion and for wake. The counterexample shows the same slot twice in a
row (`MutSuppressComplete(2)`, `MutSuppressComplete(2)`), with no selection between:

```bash
run_tlc mutant-suppress-complete WorkerPullRetry.mutant-suppress-complete.cfg WorkerPullRetryMutants.tla   # expect 13: ReplayNoOp
run_tlc mutant-suppress-wake WorkerPullRetry.mutant-suppress-wake.cfg WorkerPullRetryMutants.tla           # expect 13: ReplayNoOp
```

**Duplicate dispatch: competing wakes** (the #753 control). The altered copy lets
a stale wake commit: only `CasOK` changes, and only for `wake`. Control A keeps
`AtMostOnce`, and control B removes it:

```bash
run_tlc dup-A WorkerPullRetry.cfg WorkerPullRetry.tla "$SCRIPTS/dup_cas_wake.py"                                             # expect 12: AtMostOnce
run_tlc dup-B WorkerPullRetry.control-no-atmostonce.cfg WorkerPullRetry.tla "$SCRIPTS/dup_cas_wake.py"                      # expect 0
```

Control B is what shows that `AtMostOnce` is the only check that sees the
duplicate. A replay reply is the selected revision at the time of the replay, so
the stale wake does not make an earlier reply inconsistent. (The earlier
revision's wake reply was a dispatch time, and the duplicate made it fail. That is no
longer the case, and it is why the earlier control B1 failed on
`WakeReceiptIdentity` and is removed.)

**Masking control** (the module as merged in #748, which counted attempt-2
dispatches when the proposal was built). It is the same duplicate mutation, on
the pre-#753 module. Both committed wakes record `nDisp2 = 1`, so `AtMostOnce`
does not fire. The #748 module is byte-identical at `62677c42` and `15c4aa74`
(SHA-256 `000acf16d3a2090fba960b947af3f461053135a49ad524a594e9afc78bcb3af6`):

```bash
MASK=$(mktemp -d)
git -C "$ROOT" show 15c4aa74e57f8be934cb58f5215aff61d1dee0f1:crates/arco-flow/formal/worker_pull_retry/WorkerPullRetry.tla > "$MASK"/WorkerPullRetry.tla
git -C "$ROOT" show 15c4aa74e57f8be934cb58f5215aff61d1dee0f1:crates/arco-flow/formal/worker_pull_retry/WorkerPullRetry.cfg > "$MASK"/WorkerPullRetry.cfg
python3 -I "$SCRIPTS/dup_commit_wake.py" "$MASK"/WorkerPullRetry.tla
(cd "$MASK" && "$JAVA" -Xmx8g -cp "$TLA2TOOLS:$COMMUNITY" tlc2.TLC -workers 1 -metadir ./meta \
   -config WorkerPullRetry.cfg -dumptrace json ./trace.json WorkerPullRetry.tla > ./tlc.log 2>&1; echo "masking exit $?")   # expect 0: duplicate masked
```

**Previous deadline control: CAS ignores the snapshot.** The stale completion
overwrites the persisted deadline while attempt 1 waits. TLC reports the violated
action property by its source line, 529-530 (`RetryDeadlinePersistent`), so the line
number is the evidence:

```bash
run_tlc cas-ignores-snapshot WorkerPullRetry.mutant-cas-ignores-snapshot.cfg WorkerPullRetry.tla "$SCRIPTS/cas_ignores_snapshot.py"   # expect 13
```

## Results (bounded)

Configuration `MaxTime = 4, Backoff = 2, FaultBudget = 2, ReopenBudget = 2` unless
a row says otherwise. Counts come from one TLC run per configuration with one
worker. "Generated" and "distinct" are TLC's final counts. Depth is the length of
the longest shortest path in the complete graph. A violated run reports the
counts up to the violation.

These results are for the module in this commit. The receipts (command, exit code,
log, and SHA-256 of every input file) are in the evidence folder, as `runs/v2-*`, and
are summarized in `summary-v2.md`. Earlier receipts for the previous module, where
the wake's reply was a dispatch time and `ReplayNoOp` read a per-slot memory, are
kept in the same folder, not under `v2-` names, and are superseded. No gate here
reuses them.

| Run | Exit / result | Generated / distinct | Depth |
|---|---|---|---|
| Safety (`WorkerPullRetry.cfg`): `TypeOK`, `PermitConsistent`, `StateShape`, `NoEarlyRetry`, `DeadlineAnchored`, `AtMostOnce`, `ReceiptIdentity`, `WakeReceiptIdentity`; properties `RetryDeadlinePersistent`, `ReplayNoOp`, `SelectionByCASOnly`, `CandidateGrantsNothing` | 0, no error | 11,504,380 / 2,185,499 | 32 |
| Checked larger bound (`WorkerPullRetry.intermediate.cfg`, `MaxTime = 5, FaultBudget = 2, ReopenBudget = 2`), same checks | 0, no error | 30,388,995 / 5,799,478 | 33 |
| Larger bound, budgets 3 (`WorkerPullRetry.large.cfg`, `MaxTime = 5, FaultBudget = 3, ReopenBudget = 3`), same checks | 0, no error (complete: 0 states left on the queue) | 76,751,640 / 13,752,487 | 36 |
| Original bound (`MaxTime = 6, FaultBudget = 3, ReopenBudget = 3`) | **Untested.** Not attempted in this revision, and not claimed | - | - |
| Liveness (`WorkerPullRetryLive.cfg`, `FairSpec`): `EventualDispatch`, `EventualClaim` | 0, no error (temporal check over 4,370,998 tableau-expanded distinct states) | 11,504,380 / 2,185,499 | 32 |
| Control: liveness without fairness (`WorkerPullRetry.nofair.cfg`) | 13: `EventualDispatch` violated by stuttering | 409,523 / 119,920 before violation (54,091 left on queue) | 16 |
| Control: replay changes the revision (`mutant-replay-revision`) | 13: `ReplayNoOp` violated | 134 / 78 | 5 |
| Control: repeat of a completion replay returns no outcome (`mutant-suppress-complete`) | 13: `ReplayNoOp` violated on the second replay of slot 2 | 399 / 205 | 6 |
| Control: repeat of a wake replay returns no observed revision (`mutant-suppress-wake`) | 13: `ReplayNoOp` violated on the second replay of slot 2 | 21,318 / 7,386 | 11 |
| Control: early rewrite, `NoEarlyRetry` | 12: `NoEarlyRetry` violated | 1,255 / 631 | 7 |
| Control: early rewrite, `DeadlineAnchored` | 12: `DeadlineAnchored` violated | 1,255 / 631 | 7 |
| Control: early rewrite, old check `OldNoEarlyRetry` | 0: holds on the whole mutant graph (blind) | 61,629,247 / 11,808,876 | 32 |
| Control: CAS ignores the snapshot | 13: `RetryDeadlinePersistent` violated (TLC reports line 529) | 2,403 / 1,049 before violation | 8 |
| Control A: duplicate, `AtMostOnce` | 12: `AtMostOnce` violated | 42,371 / 13,838 before violation | 12 |
| Control B: duplicate, `AtMostOnce` removed | 0: every other check holds on the altered graph | 46,952,698 / 8,927,921 | 37 |
| Masking (#748 module, duplicate mutation) | 0: `AtMostOnce` holds, duplicate masked | 2,937,188 / 512,445 | 29 |

### Reachability witnesses

Each invariant witness asserts that a state is impossible. The violation is the
evidence that the state is reachable. Each counterexample ends in the named state.
The action sequence is the shortest path TLC found, with `Initial` as state 1.

| Witness | Exit | Shortest path |
|---|---|---|
| `WitnessNoOverlap`: both slots pending | 12 | `BeginComplete(1)`, `BeginComplete(2)` |
| `WitnessNoCompetingStale`: a stale proposal | 12 | `BeginComplete(1)`, `WriteOK(1)`, `BeginComplete(2)`, `CasOK(1)`, `WriteOK(2)`, `Stale(2)` |
| `WitnessNoUncertainComplete`: completion with a lost response | 12 | `BeginComplete(1)`, `WriteOK(1)`, `CasLostResp(1)` |
| `WitnessNoUncertainWake`: wake with a lost response | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)`, `CasLostResp(2)` |
| `WitnessNoBothUncertain`: combined response loss (completion `lostResp` and wake `readbackFail` in one behavior) | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasLostResp(1)`, `BeginWake(1)`, `WriteOK(1)`, `CasOK(1)`, `ReadFail(1)` |
| `WitnessNoRetryDue`: retry due but not dispatched | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)` |
| `WitnessNoClaim2`: attempt 2 claimed | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)`, `CasLostResp(2)`, `BeginClaim(2)`, `WriteOK(2)`, `CasOK(2)` |
| `WitnessNoReplayAfterUncertain`: completion replay after an uncertain commit | 12 | `BeginComplete(1)`, `WriteOK(1)`, `CasLostResp(1)`, `ReplayComplete(1)` |
| `WitnessNoConsecutiveSameSlotCompletionReplay`: a state reached by a completion replay in which the same slot's next completion replay is enabled, with no selection between (the repeat is idempotent in the reference) | 12 | `BeginComplete(1)`, `WriteOK(1)`, `CasOK(1)`, `ReplayComplete(2)` |
| `WitnessNoConsecutiveSameSlotWakeReplay`: the same for wake replays | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)`, `CasLostResp(2)`, `ReplayWake(2)` |
| `WitnessNoWakeCandidateWritten`: a wake candidate is written before selection, and the pointer still names `RetryWait` (no dispatch authority) | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)` |
| `WitnessNoWakeReopenedBeforeAnswer`: a cold reopen after the wake CAS selected it and before its answer | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)`, `CasOK(2)`, `Reopen(2)` |
| `WitnessNoWakeReplay`: a wake replay answered from the selected state (visible in traces) | 12 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)`, `CasLostResp(2)`, `ReplayWake(2)` |
| `WitnessNoWakeRecoveryAfterSelectedReopen` (action property, exit 13): the same slot's next step after a reopen of a selected wake is a wake replay | 13 | `BeginComplete(1)`, `Tick`, `Tick`, `WriteOK(1)`, `CasOK(1)`, `BeginWake(2)`, `WriteOK(2)`, `CasOK(2)`, `Reopen(2)`, `ReplayWake(2)`; `nDisp2` stays 1 |

The recovery witness shows the reopened slot answering from the selected dispatch
without a second dispatch. The `AtMostOnce` and `NoEarlyRetry` checks hold on the
same graph.

The suppression controls show the consecutive same-slot pattern on a changed
outcome: `MutSuppressComplete(2)`, `MutSuppressComplete(2)` after `CasOK(1)`, and
`MutSuppressWake(2)`, `MutSuppressWake(2)` after the wake's CAS took effect and its
response was lost (`CasLostResp(2)`). In both, the second replay's outcome differs from the expected outcome, so
`ReplayNoOp` is violated.

## Checked properties

- **Completion replay outcome** (`ReceiptIdentity`, state form; `ReplayNoOp`,
  step form): a completion replay returns the committed completion's accepted time.
- **Wake replay outcome** (`WakeReceiptIdentity`, state form; `ReplayNoOp`, step
  form): a wake replay returns the successful no-advance reply, the selected
  revision, with the dispatch committed.
- **Replay leaves the selected receipt, revision and permit unchanged**
  (`ReplayNoOp`): a step labeled as a replay keeps the pointer version, the
  selected authority (permit, state and all counters) and the anchor, and it
  returns its outcome in the same step. The check is on every replay step, so a
  repeat of a replay in the same slot is checked too. The negative controls
  "replay changes the revision" and "repeat returns no outcome" show the check
  fires.
- **Selection moves the pointer by one, and only by CAS** (`SelectionByCASOnly`).
  This is a biconditional: the authority changes exactly when the pointer version
  advances by one. Every committed CAS changes the authority (its state or counters
  always differ from the state it replaces), and no other step changes either. The
  property constrains the observable step, and it does not constrain the code path
  of a CAS.
- **A written candidate grants nothing** (`CandidateGrantsNothing`): the write
  step leaves the pointer version and the selected authority unchanged.
- **Persisted retry deadline** (`RetryDeadlinePersistent`): the deadline is set
  when the task enters `RetryWait` and does not change while it waits.
- **Anchored deadline** (`DeadlineAnchored`): the anchor equals the completion's
  deadline (`compAt + Backoff`), and the selected deadline equals the anchor while
  attempt 2 is waiting, dispatched, or claimed.
- **No early attempt-2 dispatch or claim** (`NoEarlyRetry`): the dispatch and claim
  times are at or after the anchor, not the selected deadline. A wake that rewrites
  the selected deadline cannot hide an early dispatch from this check.
- **At most one logical attempt-2 dispatch** (`AtMostOnce`): each counter is
  bumped when a commit takes effect (`Bump`), from the selected state at that
  moment. A proposal's snapshot cannot supply the count, so a second committed
  dispatch is counted as 2. Control A checks this.
- **Stale proposals**: a CAS is accepted only when the pointer version still
  equals the snapshot the proposal was built on. The snapshot-ignoring control
  shows this guard is load-bearing.

## Liveness

Under `FairSpec` the model assumes:

1. `WF(Tick)`: the clock keeps advancing until `MaxTime`.
2. `WF(\E s : BeginWake(s))`: while a retry is due and undispatched, some
   invocation eventually calls advance. In the real system this is the
   controller or sweeper cadence.
3. `WF(\E s : BeginClaim(s))`: while a dispatch awaits a claim, a worker keeps
   polling.
4. `WF(Settle(s))` for each slot: an in-flight proposal eventually moves forward
   (written, selected, answered, or refused). `Settle` covers every phase step.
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
  recomputes after a `PULL_RECHECK`; a fresh `Begin` models that. The `valid_before`
  recheck in `publish_manifest` (`compactor/service.rs` 2394-2403) is modeled only
  this way.
- The candidate write is immutable and is not selected until the CAS. An orphaned
  candidate (written, never selected) is not a state variable. Nothing reads an
  unselected candidate, so it is equivalent to an idle slot.
- The readback in `read_worker_pull_manifest` is modeled as an outcome (`ReadOK`,
  `ReadFail`) after selection. It cannot change the selected state, so a readback
  failure is an error to the caller and not a change of authority.
- Replies are scalars. A completion returns the accepted time. A wake returns the
  observed revision, as the successful no-advance `AdvanceReply` does. The stored
  `Completion`'s `digest` and `state` are fixed in the model. `AdvanceReply`'s
  `advanced` count (0 on a replay), `immediate_work` (false on a replay) and
  `next_deadline` are not modeled.
- The per-slot memory `lastRep` exists only so the suppression control can name a
  repeat. The reference model's reply does not read it. The real code's replay reads
  the stored completion (callbacks.rs 365-374) or the selected manifest.
- Visible durability only. The `Persisted` mode (`PersistedNotVisible` on a lost
  CAS) is not modeled. Production compaction defaults to `Visible`
  (`service.rs` 396).
- The legacy mirror write after the CAS (`arco-core/src/publish.rs` 512-514) is not
  modeled. A failure there only sets `repair_pending`, and it cannot change the
  selected authority.
- The completion's retry deadline is a constant `Backoff` added to the completion
  time. The code derives it at fold time from the server event
  (`compactor/fold.rs` 2878 and 3006, through `retry_deadline(event_id, timestamp,
  attempt)`, with jitter). The fold-time value is replay-stable, so the model
  treats the value selected by the completion's CAS as the anchor. The model keeps
  only "the deadline is persisted, anchored and enforced", which is what the
  properties check.
- The anchor is set by the completion's CAS, and the code's deadline is set when
  the fold applies the completion. The model does not represent the fold itself.
- The model always has a persisted deadline in `RetryWait`. The legacy
  missing-deadline bootstrap in `due_retry_attempt` (`controllers/anti_entropy.rs`
  497-500) is out of scope.
- Lease deadlines, heartbeats, the start lease, the snapshot-hold fence and native
  Delta publication are out of scope. Their time bounds are assumed to be beyond
  `MaxTime`.
- Replays are modeled only within retention (receipts are kept for
  `DEDUP_HORIZON`, 24 hours, which is beyond the bounded horizon). A replay is a
  step with a label; the model does not infer replay from effects.
- The clock is a bounded counter (0..MaxTime). Completions are enabled only when
  their retry deadline falls inside the horizon, so liveness is not confounded by
  deadlines the clock cannot reach.
- Two invocation slots are modeled. The claim and completion callbacks come from
  one worker session in the real test.
- The reachability witness `WitnessNoWakeRecoveryAfterSelectedReopen` is an action
  property. Its violation is a step pair, so it is a property and not a state
  invariant.

## Source map

Line numbers are at the pinned base `6ebdf873`, under
`crates/arco-flow/src/orchestration/` unless a path is given.

| Model | Source |
|---|---|
| `BeginComplete`, `ReplayComplete` (replay label `rC`, outcome `compAt`) | `worker_pull/callbacks.rs` `completed()` 333. Replay returns the stored `Completion` at 365-374 (`Decision::unchanged`). `Completion` is `worker_pull.rs` 213 (`digest`, `state`, `accepted_at`). The first completion caps the deadline at 399, releases at 415, and returns `Decision::changed` with `valid_before` at 423. |
| `WriteOK`, `WriteLostBefore` (written) | `worker_pull.rs` `transact()` 1188; the PULL_RECHECK retry loop is 1220-1223; `transact_locked()` 1277 with `decide` at 1299; `compact_worker_pull` call 1327-1334. `compactor/service.rs` `publish_manifest()` 2318. `arco-core/src/publish.rs` `publish_snapshot_pointer_transaction()` 469: candidate `put_raw` with `DoesNotExist` at 484. |
| `CasOK`, `CasLostResp`, `CasLostBefore` (selected) | `arco-core/src/publish.rs` pointer `put_raw` with `MatchesVersion` at 503-506, after the pre-pointer hook at 499. The `valid_before` recheck is `compactor/service.rs` 2394-2403. `Stale` is the refused-CAS branch (PULL_RECHECK, 1220-1223). |
| `ReadOK`, `ReadFail` (answered) | `compactor/service.rs` `read_worker_pull_manifest()` 1742; called from `transact_locked` at `worker_pull.rs` 1337; receipt check 1342-1357 |
| `BeginWake`, `ReplayWake` (replay label `rW`, outcome `ver`) | `worker_pull/advance.rs` `advance()` 17; the not-due early return 34-42 builds `AdvanceReply` with `advanced = 0` and the selected revision, with no transact. `AdvanceReply` is `worker_pull.rs` 192. `prepare_advance()` 109; `dispatch_due()` 211 (outbox check 222-228: an existing dispatch row returns None, so the replay advances nothing). `controllers/anti_entropy.rs` `due_retry_attempt()` 493 (deadline gate 501-502) |
| `BeginClaim` | `worker_pull.rs` `prepare_claim()` 853, `eligible()` 939 |
| `anc` and `auth.retryNB` (retry deadline) | `compactor/fold.rs` `retry_deadline()` 2878 and the fold-time assignment at 3003-3008 |
| Authority record | `worker_pull.rs` `Receipt` 220, `PullState` 305 |
| Reopen | Cold reopen of the process; the selected state is durable in the pointer |

Rust tests that exercise the same paths (names checked at `6ebdf873`):

- `worker_pull/tests.rs`: `Fault` enum (`Before`, `After`, `ReadBack`, lines
  489-500), `ManualClock`, `rivers_retry_replays_a_lost_completion_and_dispatches_only_when_due`
  (adjacent: lost completion and a clean wake),
  `due_wake_requires_selected_readback_even_with_the_folded_successor`
  (readback fault on plan-admission dispatch), and
  `callback_replays_selected_completion_after_readback_failure`.
- `worker_pull/tests/retry_recovery.rs`:
  `lost_retry_wake_readback_dispatches_one_attempt_and_replays_the_old_completion`,
  the schedule below.

## Schedule of `lost_retry_wake_readback_dispatches_one_attempt_and_replays_the_old_completion`

1. Admit the Rivers-profile plan, claim and start attempt 1, and fail it as
   retryable. Inject `Fault::After`: the completion CAS takes effect, the caller
   gets 503. (`CasLostResp` for the completion.)
2. Cold reopen. Replay the identical completion: 200, same accepted time, no
   pointer write, same revision. (`ReplayComplete`, label `rC`, outcome `compAt`.)
3. At `deadline - 1`, an advance and an empty claim do nothing.
4. Advance to exactly the persisted deadline. Inject `Fault::ReadBack`: the wake
   CAS takes effect, the caller gets 503. (`CasOK` for the wake, then `ReadFail`.)
5. Cold reopen. Replay the wake: the successful no-advance reply with the observed
   revision, one attempt-2 dispatch row, no pointer write. (`ReplayWake`, label `rW`,
   after `Reopen`.)
6. Claim obtains attempt 2; replaying the claim keeps its generation.
7. Replay the old completion after attempt 2 is claimed: same reply, same
   revision, permit still held by attempt 2.

Each injected fault asserts that it was consumed and that exactly one pointer
write took effect.

## Changes in this revision

- Blocker fix (independent review): a replay's outcome is now a per-step variable
  `out`, and `ReplayNoOp` checks `out` on every replay step. Before, the check read
  a per-slot memory, so a later replay that omitted its reply still passed. The
  suppression controls (`mutant-suppress-complete`, `mutant-suppress-wake`) drop the
  reply on a same-slot repeat and are caught.
- The completion reply is the stored accepted time. The wake reply is the observed
  selected revision, the successful no-advance `AdvanceReply`. It is no longer a
  dispatch time. `lastWake` and the `WakeReceiptIdentity` clause that compared it
  with the dispatch time are removed.
- `SelectionByCASOnly` is now a biconditional. It requires the version to move by one
  exactly when the authority changes, in both directions, not only one way.
- Consecutive same-slot replays are witnessed (`WitnessNoConsecutiveSameSlot...`),
  and the suppression controls show the repeat on a changed outcome.
- Duplicate-dispatch controls: control B now removes `AtMostOnce` only. The earlier
  B1/B2 split was a symptom of the wake reply's dispatch-time semantics, which is
  gone. The masking control is unchanged, and its counts match.
- Earlier changes, retained: the three commit phases (written, selected,
  answered); the retry deadline anchored at the selected completion; labeled
  replays and reopens; `ReceiptIdentity` and `WakeReceiptIdentity` as state
  invariants; `WitnessNoWakeCandidateWritten` in place of the earlier
  past-deadline candidate witness; the visible wake replay and reopen witnesses;
  and the recovery witness as an action property.
- Larger configurations: `intermediate` (clock 0..5, budgets 2) and `large` (clock
  0..5, budgets 3) both complete with exit 0 on this module. The earlier run of the
  `large` configuration, on the previous module, was stopped by the disk guard and
  has no result; this revision reruns it. The original `MaxTime = 6, FaultBudget =
  3, ReopenBudget = 3` bound is untested in this revision and is not claimed.
