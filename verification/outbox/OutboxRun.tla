----------------------------- MODULE OutboxRun -----------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Expiry, Crash, LostAck, Stop, Bug, Slots, MaxClaims

D == {"d1", "d2"}
M == {1, 2, 3}
Key(m) == IF m = 3 THEN "k2" ELSE "k1"

VARIABLES db, tok, exp, gen, sending, finished, storing, inRound,
          lastFailed, stopping, returned, wire, stale, afterStop

vars == <<db, tok, exp, gen, sending, finished, storing, inRound,
          lastFailed, stopping, returned, wire, stale, afterStop>>

Init ==
  /\ db = [m \in M |-> "ready"]
  /\ tok = [m \in M |-> 0]
  /\ exp = [m \in M |-> FALSE]
  /\ gen = [m \in M |-> 0]
  /\ sending = [d \in D |-> {}]
  /\ finished = [d \in D |-> {}]
  /\ storing = [d \in D |-> {}]
  /\ inRound = [d \in D |-> FALSE]
  /\ lastFailed = [d \in D |-> FALSE]
  /\ stopping = [d \in D |-> FALSE]
  /\ returned = [d \in D |-> FALSE]
  /\ wire = <<>>
  /\ stale = FALSE
  /\ afterStop = FALSE

Free(d) ==
  IF stopping[d] /\ Bug # "claimWhileStopping" THEN 0
  ELSE IF Bug = "overClaim" THEN Slots
  ELSE Slots - Cardinality(sending[d])

Results(S, m) == {r \in S : r[1] = m}
Matching(S, m) == {r \in Results(S, m) : db[m] = "leased" /\ tok[m] = r[2]}
Applied(S, m) ==
  IF Matching(S, m) # {} THEN Matching(S, m)
  ELSE IF Bug = "skipToken" /\ db[m] # "gone" /\ Results(S, m) # {}
       THEN {CHOOSE r \in Results(S, m) : TRUE}
  ELSE {}
After(r) ==
  IF r[3] \/ Bug = "advanceOnFailure" THEN "gone" ELSE "ready"
Db1(S) == [m \in M |-> IF Applied(S, m) = {} THEN db[m]
                       ELSE After(CHOOSE r \in Applied(S, m) : TRUE)]
Tok1(S) == [m \in M |-> IF Applied(S, m) = {} THEN tok[m] ELSE 0]
Exp1(S) == [m \in M |-> IF Applied(S, m) = {} THEN exp[m] ELSE FALSE]
Stale1(S) == \E m \in M : \E r \in Applied(S, m) : r[2] # tok[m]

Heads(dbx, expx) ==
  {m \in M : /\ (dbx[m] = "ready" \/ (dbx[m] = "leased" /\ expx[m]))
             /\ gen[m] < MaxClaims
             /\ \A n \in M : (Key(n) = Key(m) /\ n < m) => dbx[n] = "gone"}

Begin(d) ==
  /\ ~returned[d] /\ ~inRound[d]
  /\ finished[d] # {} \/ Free(d) > 0
  /\ inRound' = [inRound EXCEPT ![d] = TRUE]
  /\ storing' = [storing EXCEPT ![d] = finished[d]]
  /\ UNCHANGED <<db, tok, exp, gen, sending, finished, lastFailed,
                 stopping, returned, wire, stale, afterStop>>

Store(d, acknowledged) ==
  LET S == storing[d]
      dbx == Db1(S)
      expx == Exp1(S)
  IN \E C \in SUBSET Heads(dbx, expx) :
       /\ Cardinality(C) <= Free(d)
       /\ gen' = [m \in M |-> IF m \in C THEN gen[m] + 1 ELSE gen[m]]
       /\ db' = [m \in M |-> IF m \in C THEN "leased" ELSE dbx[m]]
       /\ tok' = [m \in M |-> IF m \in C THEN gen[m] + 1 ELSE Tok1(S)[m]]
       /\ exp' = [m \in M |-> IF m \in C THEN FALSE ELSE expx[m]]
       /\ stale' = (stale \/ Stale1(S))
       /\ afterStop' = (afterStop \/ (stopping[d] /\ C # {}))
       /\ inRound' = [inRound EXCEPT ![d] = FALSE]
       /\ storing' = [storing EXCEPT ![d] = {}]
       /\ IF acknowledged
          THEN /\ sending' = [sending EXCEPT ![d] =
                    @ \cup {<<m, gen[m] + 1>> : m \in C}]
               /\ finished' = [finished EXCEPT ![d] =
                    IF Bug = "dropMeanwhile" THEN {} ELSE @ \ S]
               /\ lastFailed' = [lastFailed EXCEPT ![d] = FALSE]
          ELSE /\ UNCHANGED <<sending, finished>>
               /\ lastFailed' = [lastFailed EXCEPT ![d] = TRUE]
       /\ UNCHANGED <<stopping, returned, wire>>

Commit(d) == inRound[d] /\ Store(d, TRUE)

LoseAck(d) == LostAck /\ inRound[d] /\ Store(d, FALSE)

Abort(d) ==
  /\ inRound[d]
  /\ inRound' = [inRound EXCEPT ![d] = FALSE]
  /\ storing' = [storing EXCEPT ![d] = {}]
  /\ lastFailed' = [lastFailed EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<db, tok, exp, gen, sending, finished, stopping, returned,
                 wire, stale, afterStop>>

Send(d, c, ok) ==
  /\ c \in sending[d]
  /\ sending' = [sending EXCEPT ![d] = @ \ {c}]
  /\ finished' = [finished EXCEPT ![d] = @ \cup {<<c[1], c[2], ok>>}]
  /\ wire' = IF ok THEN Append(wire, c[1]) ELSE wire
  /\ UNCHANGED <<db, tok, exp, gen, storing, inRound, lastFailed, stopping,
                 returned, stale, afterStop>>

Expire(m) ==
  /\ Expiry /\ db[m] = "leased" /\ ~exp[m]
  /\ exp' = [exp EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<db, tok, gen, sending, finished, storing, inRound,
                 lastFailed, stopping, returned, wire, stale, afterStop>>

CrashOf(d) ==
  /\ Crash /\ ~returned[d]
  /\ sending[d] # {} \/ finished[d] # {} \/ inRound[d]
  /\ sending' = [sending EXCEPT ![d] = {}]
  /\ finished' = [finished EXCEPT ![d] = {}]
  /\ storing' = [storing EXCEPT ![d] = {}]
  /\ inRound' = [inRound EXCEPT ![d] = FALSE]
  /\ lastFailed' = [lastFailed EXCEPT ![d] = FALSE]
  /\ UNCHANGED <<db, tok, exp, gen, stopping, returned, wire, stale, afterStop>>

StopOf(d) ==
  /\ Stop /\ ~stopping[d]
  /\ stopping' = [stopping EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<db, tok, exp, gen, sending, finished, storing, inRound,
                 lastFailed, returned, wire, stale, afterStop>>

Return(d) ==
  /\ stopping[d] /\ ~returned[d] /\ ~inRound[d] /\ sending[d] = {}
  /\ finished[d] = {} \/ lastFailed[d]
  /\ returned' = [returned EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<db, tok, exp, gen, sending, finished, storing, inRound,
                 lastFailed, stopping, wire, stale, afterStop>>

Next ==
  \/ \E d \in D : Begin(d) \/ Commit(d) \/ LoseAck(d) \/ Abort(d)
                  \/ CrashOf(d) \/ StopOf(d) \/ Return(d)
  \/ \E d \in D : \E c \in sending[d] : Send(d, c, TRUE) \/ Send(d, c, FALSE)
  \/ \E m \in M : Expire(m)

Capacity == \A d \in D : Cardinality(sending[d]) <= Slots
FenceSafe == ~stale
HeadSafe ==
  \A m \in M : db[m] = "leased" =>
    \A n \in M : (Key(n) = Key(m) /\ n < m) => db[n] = "gone"
DeleteSafe == \A m \in M : db[m] = "gone" => \E i \in DOMAIN wire : wire[i] = m
StopSafe == \A d \in D : returned[d] => sending[d] = {}
Tracked ==
  \A m \in M : db[m] = "leased" =>
    \E d \in D : /\ ~returned[d]
                 /\ \/ <<m, tok[m]>> \in sending[d]
                    \/ <<m, tok[m], TRUE>> \in finished[d]
                    \/ <<m, tok[m], FALSE>> \in finished[d]
OrderedOnce ==
  \A i, j \in DOMAIN wire :
    i < j => (wire[i] # wire[j] /\ (Key(wire[i]) = Key(wire[j]) => wire[i] < wire[j]))
Ordered ==
  \A i, j \in DOMAIN wire :
    (i < j /\ Key(wire[i]) = Key(wire[j])) => wire[i] <= wire[j]
NoClaimAfterStop == ~afterStop
NeverDrain == ~(\A m \in M : db[m] = "gone")
=============================================================================
