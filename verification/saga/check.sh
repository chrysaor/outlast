#!/bin/sh
set -eu

jar=${TLA2TOOLS:?set TLA2TOOLS to the path of tla2tools.jar}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$here/SagaRun.tla" "$work/"
safe="NoLostUpdate TimeoutCurrent MessageOnce TimeoutOnce OneDeadline NothingAfterEnd"

check() {
    name=$1 consts=$2 invariants=$3 expected=$4
    printf 'CONSTANTS %s\nINIT Init\nNEXT Next\nINVARIANT %s\n' "$consts" "$invariants" > "$work/$name.cfg"
    set +e
    (cd "$work" && java -Xmx2g -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
        -workers auto -deadlock -config "$name.cfg" SagaRun) > "$work/$name.log" 2>&1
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
    echo "NC = $1 NW = $2 NM = $3 MaxDeliveries = $4 MaxDeadlines = $5 MaxClaims = $6 Expiry = $7 Bug = \"$8\""
}

check messages "$(with 2 1 2 3 2 2 FALSE none)" "$safe" complete
check timeouts "$(with 1 2 1 2 3 3 FALSE none)" "$safe" complete
check takeover "$(with 1 2 1 2 2 3 TRUE none)" "$safe" complete
check both "$(with 2 2 2 3 2 3 TRUE none)" "$safe" complete
check ends "$(with 2 1 2 3 2 2 FALSE none)" "$safe NeverEnds" NeverEnds
check bug-no-lock "$(with 2 1 2 3 2 2 FALSE noLock)" "$safe" NoLostUpdate
check bug-no-inbox "$(with 2 1 1 2 2 1 FALSE noInbox)" "$safe" MessageOnce
check bug-no-fence "$(with 1 1 2 2 2 1 FALSE noFence)" "$safe" TimeoutCurrent
check bug-no-cancel "$(with 1 1 2 2 2 1 FALSE noCancel)" "$safe" OneDeadline
check bug-keep-fired "$(with 1 1 1 1 2 1 FALSE keepFired)" "$safe" OneDeadline
