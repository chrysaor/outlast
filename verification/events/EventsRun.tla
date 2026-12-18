---- MODULE EventsRun ----
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS NW, Streams, NR, MaxAppends, Limit, Together, Expiry, Crash, Bug

Writers == 1..NW
Runners == 1..NR
Start == <<0, 0>>

VARIABLES wstate, xid, appends, rows, nextXid, nextPos,
          proj, applied, rpc, rtoken, rat, page, nextToken

writerVars == <<wstate, xid, appends, rows, nextXid, nextPos>>
runnerVars == <<proj, applied, rpc, rtoken, rat, page, nextToken>>
vars == <<writerVars, runnerVars>>

Key(r) == IF Bug = "naive" THEN <<0, r.pos>> ELSE <<r.tid, r.pos>>
Less(a, b) == a[1] < b[1] \/ (a[1] = b[1] /\ a[2] < b[2])
Min(S) == CHOOSE m \in S : \A x \in S : m <= x

Init ==
    /\ wstate = [w \in Writers |-> "idle"]
    /\ xid = [w \in Writers |-> 0]
    /\ appends = [w \in Writers |-> 0]
    /\ rows = {}
    /\ nextXid = 1
    /\ nextPos = 1
    /\ proj = [token |-> 0, expired |-> FALSE, at |-> Start]
    /\ applied = <<>>
    /\ rpc = [r \in Runners |-> "idle"]
    /\ rtoken = [r \in Runners |-> r]
    /\ rat = [r \in Runners |-> Start]
    /\ page = [r \in Runners |-> <<>>]
    /\ nextToken = NR + 1

Visible(w, s) == {r \in rows : r.s = s /\ (r.committed \/ r.w = w)}
Top(S) == CHOOSE r \in S : \A q \in S : q.v <= r.v

AppendTo(w, s) ==
    /\ wstate[w] \in {"idle", "open"}
    /\ appends[w] < MaxAppends
    /\ ~\E r \in rows : r.s = s /\ ~r.committed /\ r.w # w
    /\ LET x == IF xid[w] = 0 THEN nextXid ELSE xid[w]
           vis == Visible(w, s)
           lastV == IF vis = {} THEN 0 ELSE Top(vis).v
           lastT == IF vis = {} THEN 0 ELSE Top(vis).tid
           t == IF Bug = "ownXid" \/ lastT < x THEN x ELSE lastT
       IN /\ xid' = [xid EXCEPT ![w] = x]
          /\ nextXid' = IF xid[w] = 0 THEN nextXid + 1 ELSE nextXid
          /\ rows' = rows \cup {[w |-> w, s |-> s, v |-> lastV + 1, tid |-> t,
                                 pos |-> nextPos, committed |-> FALSE]}
    /\ nextPos' = nextPos + 1
    /\ wstate' = [wstate EXCEPT ![w] = "open"]
    /\ appends' = [appends EXCEPT ![w] = @ + 1]
    /\ UNCHANGED runnerVars

Commit(w) ==
    /\ wstate[w] \in {"idle", "open"}
    /\ rows' = {IF r.w = w THEN [r EXCEPT !.committed = TRUE] ELSE r : r \in rows}
    /\ wstate' = [wstate EXCEPT ![w] = "done"]
    /\ UNCHANGED <<xid, appends, nextXid, nextPos, runnerVars>>

Abort(w) ==
    /\ wstate[w] = "open"
    /\ rows' = {r \in rows : r.w # w}
    /\ wstate' = [wstate EXCEPT ![w] = "done"]
    /\ UNCHANGED <<xid, appends, nextXid, nextPos, runnerVars>>

Xmin ==
    LET open == {xid[w] : w \in {u \in Writers : wstate[u] = "open" /\ xid[u] # 0}}
    IN IF open = {} THEN nextXid ELSE Min(open)

Readable(at) ==
    {r \in rows : r.committed /\ Less(at, Key(r))
                  /\ (Bug \in {"noXmin", "naive"} \/ r.tid < Xmin)}

RECURSIVE Sorted(_, _)
Sorted(S, n) ==
    IF S = {} \/ n = 0 THEN <<>>
    ELSE LET m == CHOOSE r \in S : \A q \in S : q = r \/ Less(Key(r), Key(q))
         IN <<m>> \o Sorted(S \ {m}, n - 1)

Seen(e) == [s |-> e.s, v |-> e.v, pos |-> e.pos]

Fenced(r) ==
    Bug # "noFence" /\ (proj.token # rtoken[r] \/ proj.at # rat[r])

Claim(r) ==
    /\ rpc[r] = "idle"
    /\ proj.token \in {0, rtoken[r]} \/ proj.expired
    /\ proj' = [proj EXCEPT !.token = rtoken[r], !.expired = FALSE]
    /\ rat' = [rat EXCEPT ![r] = proj.at]
    /\ rpc' = [rpc EXCEPT ![r] = "claimed"]
    /\ UNCHANGED <<writerVars, applied, rtoken, page, nextToken>>

Read(r) ==
    /\ rpc[r] = "claimed"
    /\ LET p == Sorted(Readable(rat[r]), Limit)
       IN /\ page' = [page EXCEPT ![r] = p]
          /\ rpc' = [rpc EXCEPT ![r] = IF p = <<>> THEN "idle" ELSE "read"]
    /\ UNCHANGED <<writerVars, proj, applied, rtoken, rat, nextToken>>

ApplyAll(r) ==
    /\ Together
    /\ rpc[r] = "read"
    /\ IF Fenced(r)
       THEN UNCHANGED <<proj, applied>>
       ELSE LET last == page[r][Len(page[r])]
            IN /\ applied' = applied \o [i \in 1..Len(page[r]) |-> Seen(page[r][i])]
               /\ proj' = [proj EXCEPT !.at = Key(last), !.expired = FALSE]
    /\ rpc' = [rpc EXCEPT ![r] = "idle"]
    /\ page' = [page EXCEPT ![r] = <<>>]
    /\ UNCHANGED <<writerVars, rtoken, rat, nextToken>>

ApplyOne(r) ==
    /\ ~Together
    /\ rpc[r] = "read"
    /\ LET e == Head(page[r])
       IN IF Fenced(r)
          THEN /\ rpc' = [rpc EXCEPT ![r] = "idle"]
               /\ page' = [page EXCEPT ![r] = <<>>]
               /\ UNCHANGED <<proj, applied, rat>>
          ELSE /\ applied' = Append(applied, Seen(e))
               /\ proj' = [proj EXCEPT !.at = Key(e), !.expired = FALSE]
               /\ rat' = [rat EXCEPT ![r] = Key(e)]
               /\ page' = [page EXCEPT ![r] = Tail(page[r])]
               /\ rpc' = [rpc EXCEPT ![r] = IF Len(page[r]) = 1 THEN "idle" ELSE "read"]
    /\ UNCHANGED <<writerVars, rtoken, nextToken>>

Expire ==
    /\ Expiry
    /\ proj.token # 0
    /\ ~proj.expired
    /\ proj' = [proj EXCEPT !.expired = TRUE]
    /\ UNCHANGED <<writerVars, applied, rpc, rtoken, rat, page, nextToken>>

CrashOf(r) ==
    /\ Crash
    /\ nextToken <= NR + 1
    /\ rpc' = [rpc EXCEPT ![r] = "idle"]
    /\ page' = [page EXCEPT ![r] = <<>>]
    /\ rtoken' = [rtoken EXCEPT ![r] = nextToken]
    /\ nextToken' = nextToken + 1
    /\ UNCHANGED <<writerVars, proj, applied, rat>>

Next ==
    \/ \E w \in Writers, s \in Streams : AppendTo(w, s)
    \/ \E w \in Writers : Commit(w) \/ Abort(w)
    \/ \E r \in Runners : Claim(r) \/ Read(r) \/ ApplyAll(r) \/ ApplyOne(r) \/ CrashOf(r)
    \/ Expire

Spec == Init /\ [][Next]_vars

AppliedOnce ==
    \A i, j \in 1..Len(applied) : i # j => applied[i].pos # applied[j].pos

StreamOrder ==
    \A i, j \in 1..Len(applied) :
        i < j /\ applied[i].s = applied[j].s => applied[i].v < applied[j].v

NoneSkipped ==
    \A r \in rows :
        r.committed /\ ~Less(proj.at, Key(r)) => \E i \in 1..Len(applied) : applied[i].pos = r.pos

OnlyCommitted ==
    \A i \in 1..Len(applied) : \E r \in rows : r.pos = applied[i].pos /\ r.committed

NeverDrain ==
    ~(/\ \A w \in Writers : wstate[w] = "done"
      /\ rows # {}
      /\ {r.pos : r \in rows} = {applied[i].pos : i \in 1..Len(applied)})
====
