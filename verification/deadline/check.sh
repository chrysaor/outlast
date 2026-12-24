#!/bin/sh
set -eu

jar=${TLA2TOOLS:?set TLA2TOOLS to the path of tla2tools.jar}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$here/DeadlineRun.tla" "$work/"
safe="HandledOnce NothingAfterCancel RunsWithinAttempts FailsOnlySpent"

check() {
    name=$1 consts=$2 invariants=$3 expected=$4
    printf 'CONSTANTS %s\nINIT Init\nNEXT Next\nINVARIANT %s\n' "$consts" "$invariants" > "$work/$name.cfg"
    set +e
    (cd "$work" && java -Xmx2g -XX:+UseParallelGC -cp "$jar" tlc2.TLC \
        -workers auto -deadlock -config "$name.cfg" DeadlineRun) > "$work/$name.log" 2>&1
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
    echo "ND = $1 NW = $2 Batch = $3 MaxAttempts = $4 MaxClaims = $5 Expiry = $6 Cancel = $7 Bug = \"$8\" Extension = \"${9:-none}\""
}

check one-by-one "$(with 2 2 1 2 4 TRUE TRUE none)" "$safe" complete
check batches "$(with 2 2 2 2 3 TRUE TRUE none)" "$safe" complete
check attempts "$(with 1 2 1 2 5 TRUE FALSE none)" "$safe" complete
check extended "$(with 2 2 2 2 3 TRUE TRUE none inTime)" "$safe OneRunner" complete
check extended-late "$(with 2 2 2 2 3 TRUE TRUE none late)" "$safe" complete
check not-extended "$(with 1 2 1 2 2 TRUE FALSE none)" "$safe OneRunner" OneRunner
check extended-too-late "$(with 1 2 1 2 2 TRUE FALSE none late)" "$safe OneRunner" OneRunner
check settles "$(with 2 1 2 2 3 FALSE FALSE none)" "$safe NeverSettles" NeverSettles
check bug-no-fence "$(with 1 2 1 2 3 TRUE FALSE noFence)" "$safe" HandledOnce
check bug-no-fence-cancel "$(with 1 1 1 2 2 FALSE TRUE noFence)" "$safe" NothingAfterCancel
check bug-batch-partial "$(with 2 1 2 2 2 FALSE TRUE batchPartial)" "$safe" NothingAfterCancel
check bug-no-attempts "$(with 1 2 1 1 3 TRUE FALSE noAttempts)" "$safe" RunsWithinAttempts
