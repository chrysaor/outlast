#!/bin/sh
set -eu

jar=${TLA2TOOLS:?set TLA2TOOLS to the path of tla2tools.jar}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$here/EventsRun.tla" "$work/"
safe="AppliedOnce StreamOrder NoneSkipped OnlyCommitted"

check() {
    name=$1 consts=$2 invariants=$3 expected=$4
    printf 'CONSTANTS %s\nINIT Init\nNEXT Next\nINVARIANT %s\n' "$consts" "$invariants" > "$work/$name.cfg"
    set +e
    (cd "$work" && java -Xmx2g -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
        -workers auto -deadlock -config "$name.cfg" EventsRun) > "$work/$name.log" 2>&1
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
    echo "NW = $1 Streams = {\"s\", \"t\"} NR = $2 MaxAppends = $3 Limit = $4 Together = $5 Expiry = $6 Crash = $7 Bug = \"$8\""
}

check together "$(with 3 1 2 2 TRUE FALSE FALSE none)" "$safe" complete
check one-by-one "$(with 3 1 2 2 FALSE FALSE FALSE none)" "$safe" complete
check pages-of-one "$(with 3 1 2 1 TRUE FALSE FALSE none)" "$safe" complete
check takeover "$(with 2 2 2 2 TRUE TRUE TRUE none)" "$safe" complete
check takeover-one-by-one "$(with 2 2 2 2 FALSE TRUE TRUE none)" "$safe" complete
check drain "$(with 3 1 2 2 TRUE FALSE FALSE none)" "$safe NeverDrain" NeverDrain
check bug-own-xid "$(with 2 1 2 2 TRUE FALSE FALSE ownXid)" "$safe" StreamOrder
check bug-no-xmin "$(with 2 1 1 2 TRUE FALSE FALSE noXmin)" "$safe" NoneSkipped
check bug-naive "$(with 2 1 1 2 TRUE FALSE FALSE naive)" "$safe" NoneSkipped
check bug-no-fence "$(with 2 2 1 2 TRUE TRUE FALSE noFence)" "$safe" AppliedOnce
