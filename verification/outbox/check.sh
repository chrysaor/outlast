#!/bin/sh
set -eu

jar=${TLA2TOOLS:?set TLA2TOOLS to the path of tla2tools.jar}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$here/OutboxRun.tla" "$work/"
safe="Capacity FenceSafe HeadSafe DeleteSafe StopSafe NoClaimAfterStop"

check() {
    name=$1 consts=$2 invariants=$3 expected=$4
    printf 'CONSTANTS %s\nINIT Init\nNEXT Next\nINVARIANT %s\n' "$consts" "$invariants" > "$work/$name.cfg"
    set +e
    (cd "$work" && java -Xmx2g -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
        -workers auto -deadlock -config "$name.cfg" OutboxRun) > "$work/$name.log" 2>&1
    code=$?
    set -e
    if [ "$expected" = complete ]; then
        if [ $code -ne 0 ] || ! grep -q "No error has been found" "$work/$name.log"; then
            cat "$work/$name.log"; echo "$name: expected no violation"; exit 1
        fi
    elif [ $code -ne 12 ] || ! grep -q "Error: Invariant $expected is violated." "$work/$name.log"; then
        cat "$work/$name.log"; echo "$name: expected $expected to be violated"; exit 1
    fi
    echo "$name: $expected, $(grep 'distinct states found' "$work/$name.log" | tail -1)"
}

with() {
    echo "Expiry = $1 Crash = $2 LostAck = $3 Stop = $4 Bug = \"$5\" Slots = $6 MaxClaims = 2"
}

check normal "$(with FALSE FALSE FALSE FALSE none 2)" "$safe Tracked OrderedOnce" complete
check crash "$(with FALSE TRUE FALSE FALSE none 2)" "$safe OrderedOnce" complete
check lost-ack "$(with FALSE FALSE TRUE FALSE none 2)" "$safe OrderedOnce" complete
check stop "$(with FALSE FALSE FALSE TRUE none 2)" "$safe OrderedOnce" complete
check drain "$(with FALSE FALSE FALSE FALSE none 2)" "$safe NeverDrain" NeverDrain
check late-send "$(with TRUE FALSE FALSE FALSE none 2)" "$safe Ordered" Ordered
grep -q "wire = <<1, 2, 1>>" "$work/late-send.log" || { echo "late-send: expected 1, 2, 1"; exit 1; }
check failed-final-write "$(with FALSE FALSE FALSE TRUE none 2)" "$safe Tracked" Tracked
check bug-skip-token "$(with TRUE FALSE FALSE FALSE skipToken 2)" "$safe" FenceSafe
check bug-advance-on-failure "$(with FALSE FALSE FALSE FALSE advanceOnFailure 2)" "$safe" DeleteSafe
check bug-drop-meanwhile "$(with FALSE FALSE FALSE FALSE dropMeanwhile 2)" "$safe Tracked" Tracked
check bug-over-claim "$(with FALSE FALSE FALSE FALSE overClaim 1)" "$safe" Capacity
check bug-claim-while-stopping "$(with FALSE FALSE FALSE TRUE claimWhileStopping 2)" "$safe" NoClaimAfterStop
if [ "${FULL:-}" = 1 ]; then
    check expiry "$(with TRUE FALSE FALSE FALSE none 2)" "$safe" complete
fi
