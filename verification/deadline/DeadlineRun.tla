---- MODULE DeadlineRun ----
EXTENDS Naturals, FiniteSets

CONSTANTS ND, NW, Batch, MaxAttempts, MaxClaims, Expiry, Extension, Cancel, Bug

Ds == 1..ND
Workers == 1..NW

VARIABLES rows, claims, pc, tok, mine, alone, cur, done, cancelled,
          ranOverMax, lateEffect

vars == <<rows, claims, pc, tok, mine, alone, cur, done, cancelled, ranOverMax, lateEffect>>

Init ==
    /\ rows = [d \in Ds |-> [present |-> TRUE, token |-> 0, expired |-> FALSE,
                              attempts |-> 0, failed |-> FALSE]]
    /\ claims = 0
    /\ pc = [w \in Workers |-> "idle"]
    /\ tok = [w \in Workers |-> 0]
    /\ mine = [w \in Workers |-> [d \in Ds |-> 0]]
    /\ alone = [w \in Workers |-> {}]
    /\ cur = [w \in Workers |-> 0]
    /\ done = [d \in Ds |-> 0]
    /\ cancelled = {}
    /\ ranOverMax = FALSE
    /\ lateEffect = FALSE

Claimable(d) ==
    rows[d].present /\ ~rows[d].failed /\ (rows[d].token = 0 \/ rows[d].expired)

Held(w, d) == rows[d].present /\ rows[d].token = tok[w]

Claimed(w) == {d \in Ds : mine[w][d] # 0}

Spent(w) == {d \in Claimed(w) : mine[w][d] > MaxAttempts}

Claim(w) ==
    /\ pc[w] = "idle"
    /\ claims < MaxClaims
    /\ \E S \in SUBSET {d \in Ds : Claimable(d)} :
        /\ S # {}
        /\ Cardinality(S) <= Batch
        /\ rows' = [d \in Ds |-> IF d \in S
                                 THEN [rows[d] EXCEPT !.token = claims + 1, !.expired = FALSE,
                                                      !.attempts = @ + 1]
                                 ELSE rows[d]]
        /\ mine' = [mine EXCEPT ![w] = [d \in Ds |-> IF d \in S THEN rows[d].attempts + 1 ELSE 0]]
        /\ LET spent == {d \in S : rows[d].attempts + 1 > MaxAttempts}
               live == S \ spent
           IN /\ pc' = [pc EXCEPT ![w] = IF Cardinality(live) > 1 THEN "batch" ELSE "alone"]
              /\ alone' = [alone EXCEPT ![w] = IF Cardinality(live) > 1 THEN spent ELSE S]
    /\ tok' = [tok EXCEPT ![w] = claims + 1]
    /\ claims' = claims + 1
    /\ UNCHANGED <<cur, done, cancelled, ranOverMax, lateEffect>>

Live(w) == Claimed(w) \ Spent(w)

BatchFails(w) ==
    /\ pc[w] = "batch"
    /\ pc' = [pc EXCEPT ![w] = "alone"]
    /\ alone' = [alone EXCEPT ![w] = @ \cup {d \in Live(w) : Held(w, d)}]
    /\ UNCHANGED <<rows, claims, tok, mine, cur, done, cancelled, ranOverMax, lateEffect>>

BatchCommits(w) ==
    /\ pc[w] = "batch"
    /\ \A d \in Live(w) : Held(w, d)
    /\ rows' = [d \in Ds |-> IF d \in Live(w) THEN [rows[d] EXCEPT !.present = FALSE] ELSE rows[d]]
    /\ done' = [d \in Ds |-> IF d \in Live(w) THEN done[d] + 1 ELSE done[d]]
    /\ lateEffect' = (lateEffect \/ Live(w) \cap cancelled # {})
    /\ pc' = [pc EXCEPT ![w] = "alone"]
    /\ UNCHANGED <<claims, tok, mine, alone, cur, cancelled, ranOverMax>>

BatchPartial(w) ==
    /\ Bug = "batchPartial"
    /\ pc[w] = "batch"
    /\ ~\A d \in Live(w) : Held(w, d)
    /\ rows' = [d \in Ds |-> IF d \in Live(w) /\ Held(w, d)
                             THEN [rows[d] EXCEPT !.present = FALSE] ELSE rows[d]]
    /\ done' = [d \in Ds |-> IF d \in Live(w) THEN done[d] + 1 ELSE done[d]]
    /\ lateEffect' = (lateEffect \/ Live(w) \cap cancelled # {})
    /\ pc' = [pc EXCEPT ![w] = "alone"]
    /\ UNCHANGED <<claims, tok, mine, alone, cur, cancelled, ranOverMax>>

Drop(w, d) == alone' = [alone EXCEPT ![w] = @ \ {d}]

FailSpent(w, d) ==
    /\ pc[w] = "alone"
    /\ d \in alone[w]
    /\ mine[w][d] > MaxAttempts
    /\ Bug # "noAttempts"
    /\ rows' = IF Held(w, d)
               THEN [rows EXCEPT ![d] = [@ EXCEPT !.failed = TRUE, !.token = 0]]
               ELSE rows
    /\ Drop(w, d)
    /\ UNCHANGED <<claims, pc, tok, mine, cur, done, cancelled, ranOverMax, lateEffect>>

Run(w, d) ==
    /\ pc[w] = "alone"
    /\ d \in alone[w]
    /\ mine[w][d] <= MaxAttempts \/ Bug = "noAttempts"
    /\ ranOverMax' = (ranOverMax \/ mine[w][d] > MaxAttempts)
    /\ pc' = [pc EXCEPT ![w] = "ran"]
    /\ cur' = [cur EXCEPT ![w] = d]
    /\ Drop(w, d)
    /\ UNCHANGED <<rows, claims, tok, mine, done, cancelled, lateEffect>>

Retry(w, d) ==
    /\ pc[w] = "alone"
    /\ d \in alone[w]
    /\ mine[w][d] <= MaxAttempts
    /\ rows' = IF Held(w, d)
               THEN IF mine[w][d] >= MaxAttempts
                    THEN [rows EXCEPT ![d] = [@ EXCEPT !.failed = TRUE, !.token = 0]]
                    ELSE [rows EXCEPT ![d] = [@ EXCEPT !.token = 0]]
               ELSE rows
    /\ Drop(w, d)
    /\ UNCHANGED <<claims, pc, tok, mine, cur, done, cancelled, ranOverMax, lateEffect>>

LeaveIt(w, d) ==
    /\ pc[w] = "alone"
    /\ d \in alone[w]
    /\ mine[w][d] <= MaxAttempts
    /\ rows' = IF Held(w, d)
               THEN [rows EXCEPT ![d] = [@ EXCEPT !.token = 0, !.attempts = @ - 1]]
               ELSE rows
    /\ Drop(w, d)
    /\ UNCHANGED <<claims, pc, tok, mine, cur, done, cancelled, ranOverMax, lateEffect>>

Commit(w) ==
    /\ pc[w] = "ran"
    /\ LET d == cur[w]
       IN IF Held(w, d) \/ Bug = "noFence"
          THEN /\ rows' = [rows EXCEPT ![d] = [@ EXCEPT !.present = FALSE]]
               /\ done' = [done EXCEPT ![d] = @ + 1]
               /\ lateEffect' = (lateEffect \/ d \in cancelled)
          ELSE UNCHANGED <<rows, done, lateEffect>>
    /\ pc' = [pc EXCEPT ![w] = "alone"]
    /\ UNCHANGED <<claims, tok, mine, alone, cur, cancelled, ranOverMax>>

Finish(w) ==
    /\ pc[w] = "alone"
    /\ alone[w] = {}
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ mine' = [mine EXCEPT ![w] = [d \in Ds |-> 0]]
    /\ tok' = [tok EXCEPT ![w] = 0]
    /\ cur' = [cur EXCEPT ![w] = 0]
    /\ UNCHANGED <<rows, claims, alone, done, cancelled, ranOverMax, lateEffect>>

Crash(w) ==
    /\ pc[w] # "idle"
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ alone' = [alone EXCEPT ![w] = {}]
    /\ mine' = [mine EXCEPT ![w] = [d \in Ds |-> 0]]
    /\ tok' = [tok EXCEPT ![w] = 0]
    /\ cur' = [cur EXCEPT ![w] = 0]
    /\ UNCHANGED <<rows, claims, done, cancelled, ranOverMax, lateEffect>>

CancelIt(d) ==
    /\ Cancel
    /\ rows[d].present
    /\ rows' = [rows EXCEPT ![d] = [@ EXCEPT !.present = FALSE]]
    /\ cancelled' = cancelled \cup {d}
    /\ UNCHANGED <<claims, pc, tok, mine, alone, cur, done, ranOverMax, lateEffect>>

Working(w) ==
    CASE pc[w] = "batch" -> Live(w)
      [] pc[w] = "alone" -> alone[w]
      [] pc[w] = "ran" -> alone[w] \cup {cur[w]}
      [] OTHER -> {}

Extend(w) ==
    /\ Extension # "none"
    /\ \E d \in Working(w) : Held(w, d) /\ rows[d].expired
    /\ rows' = [d \in Ds |-> IF d \in Working(w) /\ Held(w, d)
                             THEN [rows[d] EXCEPT !.expired = FALSE] ELSE rows[d]]
    /\ UNCHANGED <<claims, pc, tok, mine, alone, cur, done, cancelled, ranOverMax, lateEffect>>

Expire(d) ==
    /\ Expiry
    /\ Extension = "inTime" => ~\E w \in Workers : d \in Working(w) /\ Held(w, d)
    /\ rows[d].present
    /\ rows[d].token # 0
    /\ ~rows[d].expired
    /\ rows' = [rows EXCEPT ![d] = [@ EXCEPT !.expired = TRUE]]
    /\ UNCHANGED <<claims, pc, tok, mine, alone, cur, done, cancelled, ranOverMax, lateEffect>>

Next ==
    \/ \E w \in Workers :
        \/ Claim(w) \/ BatchFails(w) \/ BatchCommits(w) \/ BatchPartial(w)
        \/ Extend(w) \/ Commit(w) \/ Finish(w) \/ Crash(w)
        \/ \E d \in Ds : FailSpent(w, d) \/ Run(w, d) \/ Retry(w, d) \/ LeaveIt(w, d)
    \/ \E d \in Ds : CancelIt(d) \/ Expire(d)

HandledOnce == \A d \in Ds : done[d] <= 1

NothingAfterCancel == ~lateEffect

RunsWithinAttempts == ~ranOverMax

OneRunner ==
    \A v, w \in Workers : v # w => Working(v) \cap Working(w) = {}

Settled == \A d \in Ds : done[d] = 1 \/ rows[d].failed \/ d \in cancelled

NeverSettles == ~(Settled /\ \E d \in Ds : done[d] = 1)

FailsOnlySpent == \A d \in Ds : rows[d].failed => rows[d].attempts >= MaxAttempts
====
