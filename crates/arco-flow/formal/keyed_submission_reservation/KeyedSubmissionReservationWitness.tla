---------------------- MODULE KeyedSubmissionReservationWitness ----------------------
(*
Reachability witnesses for KeyedSubmissionReservation. Each invariant below is the
negation of a schedule that the model must reach. TLC reports a violation, and that
trace is the witness. The reference module is unchanged and is extended here.
*)
EXTENDS KeyedSubmissionReservation

\* The exact schedule: a reservation commits with its acknowledgement lost, nothing is
\* selected, the deployment is B, the client reopens, and the replay selects the frozen
\* A plan and answers 200 with the committed identity.
NotLostAckReplayedUnderB ==
    ~(step = "replaySelect" /\ dep = "B" /\ reopens = 1 /\ resv = 1 /\ sel = 1
      /\ reply = "r200" /\ replyRun = 1)

\* Before-write, then a fresh request after the deployment is B: rejected, with no
\* reservation committed.
NotBeforeWriteThenBRejected ==
    ~(step = "freshRejectedB" /\ frozen # {} /\ resv = 0)

\* A fresh request under B is rejected with 400.
NoFreshRejectedB ==
    ~(step = "freshRejectedB")

\* The reference path: acknowledged reservation, selected plan, 201.
NoAckedReference ==
    ~(step = "commitAckedA" /\ reply = "r201" /\ sel = 1)

=============================================================================
