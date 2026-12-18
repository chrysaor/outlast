---- MODULE SagaRun ----
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS NC, NW, NM, MaxDeliveries, MaxDeadlines, MaxClaims, Expiry, Bug

Callers == 1..NC
Workers == NC + 1..NC + NW
Msgs == 1..NM
Choices == {"keep", "set", "clear", "end"}

VARIABLES inst, inbox, held, deadlines, nextDeadline, claims,
          pc, msg, readAt, wd, wtoken, history, deliveries,
          lostUpdate, staleTimeout, afterEnd

vars == <<inst, inbox, held, deadlines, nextDeadline, claims, pc, msg, readAt,
          wd, wtoken, history, deliveries, lostUpdate, staleTimeout, afterEnd>>

Init ==
    /\ inst = [exists |-> FALSE, ended |-> FALSE, deadline |-> 0, version |-> 0, locker |-> 0]
    /\ inbox = {}
    /\ held = [m \in Msgs |-> 0]
    /\ deadlines = {}
    /\ nextDeadline = 1
    /\ claims = 0
    /\ pc = [p \in Callers \cup Workers |-> "idle"]
    /\ msg = [c \in Callers |-> 0]
    /\ readAt = [p \in Callers \cup Workers |-> inst]
    /\ wd = [w \in Workers |-> 0]
    /\ wtoken = [w \in Workers |-> 0]
    /\ history = <<>>
    /\ deliveries = 0
    /\ lostUpdate = FALSE
    /\ staleTimeout = FALSE
    /\ afterEnd = FALSE

Locks == Bug # "noLock"

Free(p) == ~Locks \/ inst.locker = 0

Take(p) == IF Locks THEN p ELSE inst.locker

Without(id) == IF Bug = "noCancel" THEN deadlines ELSE {d \in deadlines : d.id # id}

Step(current, choice) ==
    LET kept == IF choice = "keep" THEN current ELSE 0
        cancelled == IF current # 0 /\ choice # "keep" THEN Without(current) ELSE deadlines
        fresh == choice = "set"
    IN [deadline |-> IF fresh THEN nextDeadline ELSE kept,
        deadlines |-> IF fresh THEN cancelled \cup {[id |-> nextDeadline, token |-> 0, expired |-> FALSE]}
                      ELSE cancelled,
        next |-> IF fresh THEN nextDeadline + 1 ELSE nextDeadline]

CanStep(choice) == choice # "set" \/ nextDeadline <= MaxDeadlines

Deliver(c, m) ==
    /\ pc[c] = "idle"
    /\ deliveries < MaxDeliveries
    /\ held[m] = 0
    /\ deliveries' = deliveries + 1
    /\ IF m \in inbox /\ Bug # "noInbox"
       THEN UNCHANGED <<inst, held, pc, msg, readAt>>
       ELSE /\ Free(c)
            /\ inst' = [inst EXCEPT !.locker = Take(c)]
            /\ held' = [held EXCEPT ![m] = c]
            /\ pc' = [pc EXCEPT ![c] = "locked"]
            /\ msg' = [msg EXCEPT ![c] = m]
            /\ readAt' = [readAt EXCEPT ![c] = inst]
    /\ UNCHANGED <<inbox, deadlines, nextDeadline, claims, wd, wtoken, history,
                   lostUpdate, staleTimeout, afterEnd>>

Release(p) == IF inst.locker = p THEN 0 ELSE inst.locker

Received(c) ==
    /\ inbox' = inbox \cup {msg[c]}
    /\ held' = [held EXCEPT ![msg[c]] = 0]
    /\ pc' = [pc EXCEPT ![c] = "idle"]

Handle(c, choice) ==
    /\ pc[c] = "locked"
    /\ readAt[c].exists
    /\ ~readAt[c].ended
    /\ CanStep(choice)
    /\ LET s == Step(readAt[c].deadline, choice)
       IN /\ inst' = [inst EXCEPT !.deadline = IF choice = "end" THEN 0 ELSE s.deadline,
                                  !.ended = choice = "end",
                                  !.version = readAt[c].version + 1,
                                  !.locker = Release(c)]
          /\ deadlines' = s.deadlines
          /\ nextDeadline' = s.next
    /\ history' = Append(history, <<"message", msg[c]>>)
    /\ lostUpdate' = (lostUpdate \/ readAt[c].version # inst.version)
    /\ Received(c)
    /\ afterEnd' = (afterEnd \/ inst.ended)
    /\ UNCHANGED <<claims, msg, readAt, wd, wtoken, deliveries, staleTimeout>>

Start(c, choice) ==
    /\ pc[c] = "locked"
    /\ ~readAt[c].exists
    /\ choice # "end"
    /\ CanStep(choice)
    /\ LET s == Step(0, choice)
       IN /\ inst' = [inst EXCEPT !.exists = TRUE, !.deadline = s.deadline,
                                  !.version = readAt[c].version + 1, !.locker = Release(c)]
          /\ deadlines' = s.deadlines
          /\ nextDeadline' = s.next
    /\ history' = Append(history, <<"message", msg[c]>>)
    /\ lostUpdate' = (lostUpdate \/ readAt[c].version # inst.version)
    /\ Received(c)
    /\ UNCHANGED <<claims, msg, readAt, wd, wtoken, deliveries, staleTimeout, afterEnd>>

Dropped(c) ==
    /\ pc[c] = "locked"
    /\ readAt[c].ended \/ ~readAt[c].exists
    /\ inst' = [inst EXCEPT !.locker = Release(c)]
    /\ Received(c)
    /\ UNCHANGED <<deadlines, nextDeadline, claims, msg, readAt, wd, wtoken, history,
                   deliveries, lostUpdate, staleTimeout, afterEnd>>

Rollback(c) ==
    /\ pc[c] = "locked"
    /\ inst' = [inst EXCEPT !.locker = Release(c)]
    /\ held' = [held EXCEPT ![msg[c]] = 0]
    /\ pc' = [pc EXCEPT ![c] = "idle"]
    /\ UNCHANGED <<inbox, deadlines, nextDeadline, claims, msg, readAt, wd, wtoken,
                   history, deliveries, lostUpdate, staleTimeout, afterEnd>>

Claim(w) ==
    /\ pc[w] = "idle"
    /\ claims < MaxClaims
    /\ \E d \in deadlines :
        /\ d.token = 0 \/ d.expired
        /\ deadlines' = (deadlines \ {d}) \cup {[d EXCEPT !.token = claims + 1, !.expired = FALSE]}
        /\ wd' = [wd EXCEPT ![w] = d.id]
    /\ wtoken' = [wtoken EXCEPT ![w] = claims + 1]
    /\ claims' = claims + 1
    /\ pc' = [pc EXCEPT ![w] = "claimed"]
    /\ UNCHANGED <<inst, inbox, held, nextDeadline, msg, readAt, history, deliveries,
                   lostUpdate, staleTimeout, afterEnd>>

Lock(w) ==
    /\ pc[w] = "claimed"
    /\ Free(w)
    /\ inst' = [inst EXCEPT !.locker = Take(w)]
    /\ readAt' = [readAt EXCEPT ![w] = inst]
    /\ pc' = [pc EXCEPT ![w] = "locked"]
    /\ UNCHANGED <<inbox, held, deadlines, nextDeadline, claims, msg, wd, wtoken, history,
                   deliveries, lostUpdate, staleTimeout, afterEnd>>

Holds(w) == \E d \in deadlines : d.id = wd[w] /\ d.token = wtoken[w]

Gone(w, D) == {d \in D : d.id # wd[w]}

Fire(w, choice) ==
    /\ pc[w] = "locked"
    /\ Holds(w) \/ Bug = "noFence"
    /\ IF readAt[w].exists /\ ~readAt[w].ended
       THEN /\ CanStep(choice)
            /\ LET pending == IF readAt[w].deadline = wd[w] /\ Bug # "keepFired" THEN 0 ELSE readAt[w].deadline
                   s == Step(pending, choice)
               IN /\ inst' = [inst EXCEPT !.deadline = IF choice = "end" THEN 0 ELSE s.deadline,
                                          !.ended = choice = "end",
                                          !.version = readAt[w].version + 1,
                                          !.locker = Release(w)]
                  /\ deadlines' = Gone(w, s.deadlines)
                  /\ nextDeadline' = s.next
            /\ history' = Append(history, <<"timeout", wd[w]>>)
            /\ lostUpdate' = (lostUpdate \/ readAt[w].version # inst.version)
            /\ staleTimeout' = (staleTimeout \/ inst.deadline # wd[w])
            /\ afterEnd' = (afterEnd \/ inst.ended)
       ELSE /\ choice = "keep"
            /\ inst' = [inst EXCEPT !.locker = Release(w)]
            /\ deadlines' = Gone(w, deadlines)
            /\ UNCHANGED <<nextDeadline, history, lostUpdate, staleTimeout, afterEnd>>
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<inbox, held, claims, msg, readAt, wd, wtoken, deliveries>>

Fenced(w) ==
    /\ pc[w] = "locked"
    /\ ~Holds(w)
    /\ Bug # "noFence"
    /\ inst' = [inst EXCEPT !.locker = Release(w)]
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<inbox, held, deadlines, nextDeadline, claims, msg, readAt, wd, wtoken,
                   history, deliveries, lostUpdate, staleTimeout, afterEnd>>

Stop(w) ==
    /\ pc[w] # "idle"
    /\ inst' = [inst EXCEPT !.locker = Release(w)]
    /\ pc' = [pc EXCEPT ![w] = "idle"]
    /\ UNCHANGED <<inbox, held, deadlines, nextDeadline, claims, msg, readAt, wd, wtoken,
                   history, deliveries, lostUpdate, staleTimeout, afterEnd>>

Expire ==
    /\ Expiry
    /\ \E d \in deadlines :
        /\ d.token # 0
        /\ ~d.expired
        /\ deadlines' = (deadlines \ {d}) \cup {[d EXCEPT !.expired = TRUE]}
    /\ UNCHANGED <<inst, inbox, held, nextDeadline, claims, pc, msg, readAt, wd, wtoken,
                   history, deliveries, lostUpdate, staleTimeout, afterEnd>>

Next ==
    \/ \E c \in Callers, m \in Msgs : Deliver(c, m)
    \/ \E c \in Callers, x \in Choices : Handle(c, x) \/ Start(c, x)
    \/ \E c \in Callers : Dropped(c) \/ Rollback(c)
    \/ \E w \in Workers : Claim(w) \/ Lock(w) \/ Fenced(w) \/ Stop(w)
    \/ \E w \in Workers, x \in Choices : Fire(w, x)
    \/ Expire

NoLostUpdate == ~lostUpdate

TimeoutCurrent == ~staleTimeout

MessageOnce ==
    \A i, j \in 1..Len(history) :
        i # j /\ history[i][1] = "message" => history[i] # history[j]

TimeoutOnce ==
    \A i, j \in 1..Len(history) :
        i # j /\ history[i][1] = "timeout" => history[i] # history[j]

OneDeadline ==
    {d.id : d \in deadlines} = IF inst.deadline = 0 THEN {} ELSE {inst.deadline}

NothingAfterEnd == ~afterEnd

NeverEnds == ~inst.ended
====
