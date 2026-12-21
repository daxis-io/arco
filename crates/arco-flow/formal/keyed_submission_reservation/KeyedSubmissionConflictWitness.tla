---------------------- MODULE KeyedSubmissionConflictWitness ----------------------
(*
Reachability witness for KeyedSubmissionConflict. NoWitness is the negation of the
schedule below, so TLC must reach it and report a violation. That violation trace is the
witness. The companion module is unchanged and is extended here.

Schedule (A = 1, B = 2, both with the same run key and different bodies):
  1. B preflights (sees no reservation), freezes its plan, and parks at its write.
  2. A preflights, freezes, and wins the create-only write (reservation committed).
  3. A's pointer selection is refused before it applies: 503, nothing selected.
  4. B's write now loses to A's reservation: 409, while no plan is selected.
  5. A resends; its preflight sees its own reservation; the replay selects A's binding
     and answers 200 with A's identity.
*)
EXTENDS KeyedSubmissionConflict

NoWitness ==
    ~(marks = Marks
      /\ rep[2] = "r409"
      /\ rep[1] = "r200"
      /\ resv = 1
      /\ sel = 1
      /\ tries[1] = 2
      /\ tries[2] >= 1)

=============================================================================
