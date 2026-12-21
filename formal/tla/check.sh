#!/usr/bin/env bash
# check.sh translates each module's PlusCal and runs TLC on each config.
#
# The shipped design must pass every config that names it. Each earlier
# design must fail with the property it is known to break, and each finding
# config must fail with the property its finding breaks, so a model that
# stops telling them apart fails the check.
#
# Usage: check.sh [config ...]   (default: every config below)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

find_jar() {
    local jar
    for jar in "${TLA2TOOLS:-}" "$HOME/tools/tla2tools.jar" \
        "$HOME/.local/share/tlaplus/tla2tools.jar"; do

        if [[ -n "$jar" && -f "$jar" ]]; then
            echo "$jar"
            return
        fi
    done
    echo "Error: tla2tools.jar not found; set TLA2TOOLS" >&2
    exit 1
}

if ! java -version >/dev/null 2>&1; then
    echo "Error: java does not run" >&2
    exit 1
fi

JAR="$(find_jar)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

cp "$SCRIPT_DIR"/*.tla "$SCRIPT_DIR"/*.cfg "$WORK/"

# Each committed module carries its translation. Translate again and fail if
# the PlusCal and the TLA+ have drifted apart.
for module in ForkSelect TipRead; do
    (cd "$WORK" && java -cp "$JAR" pcal.trans -nocfg "$module.tla" >/dev/null)
    if ! diff -q "$SCRIPT_DIR/$module.tla" "$WORK/$module.tla" >/dev/null; then
        echo "FAIL: $module.tla's translation is stale; run" \
            "java -cp $JAR pcal.trans -nocfg $module.tla" >&2
        exit 1
    fi
done

# Each entry is a config and what TLC must report for it: "pass", or the
# text of the violation it must find. A config is checked against
# ForkSelect.tla unless it names its module as Module:Config.
INV_PUNISHED="Invariant NoHonestPunished is violated"
INV_REJECTED="Invariant NoHonestAnchorRejected is violated"
LIVENESS="Temporal properties were violated"
INV_NO_ERROR="Invariant NoError is violated"
INV_SOUND="Invariant BestBlockSound is violated"
INV_DURABLE="Invariant PublishedDurable is violated"

CHECKS=(
    "Fixed|pass"
    "FixedLive|pass"
    "FixedLate|pass"
    "FixedStacked|pass"
    "FixedStackedLive|pass"
    "FixedOrphanExtension|pass"
    "FixedOrphanAnchor|pass"
    "Master|$LIVENESS"
    "FullLocatorDrop|$LIVENESS"
    "MasterBogus|$LIVENESS"
    "NoAnchorLocator|$LIVENESS"
    "StartOnlyDispute|$LIVENESS"
    "NoDisputeCheck|$INV_REJECTED"
    "AllAnchorLocator|$LIVENESS"
    "NoStaleOnReject|$INV_PUNISHED"
    "NoStopCascade|$INV_PUNISHED"
    "NoReorgRewind|$INV_PUNISHED"
    "NoReorgRewindAnchor|$INV_PUNISHED"
    "FindingStaleSlot|$INV_PUNISHED"
    "FindingLongOrphan|$LIVENESS"
    "TipRead:TipReadFixed|pass"
    "TipRead:TipReadMaster|$INV_NO_ERROR"
    "TipRead:TipReadStoresTorn|$INV_SOUND"
    "TipRead:TipReadDeleteFirst|$INV_DURABLE"
)

if [[ $# -gt 0 ]]; then
    wanted=" $* "
else
    wanted=""
fi

failed=0
for entry in "${CHECKS[@]}"; do
    cfg="${entry%%|*}"
    expect="${entry#*|}"
    module="ForkSelect"
    if [[ "$cfg" == *:* ]]; then
        module="${cfg%%:*}"
        cfg="${cfg#*:}"
    fi
    if [[ -n "$wanted" && "$wanted" != *" $cfg "* ]]; then
        continue
    fi

    start=$(date +%s)
    out="$(cd "$WORK" && java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC \
        -workers auto -config "$cfg.cfg" -metadir "$WORK/states-$cfg" \
        "$module.tla" 2>&1 || true)"
    secs=$(( $(date +%s) - start ))
    states="$(grep -Eo '[0-9]+ distinct states found' <<<"$out" | tail -1 |
        awk '{print $1}')"

    if [[ "$expect" == "pass" ]]; then
        if grep -q "No error has been found" <<<"$out"; then
            printf 'ok    %-24s %10s states %5ss  no violation\n' \
                "$cfg" "${states:-?}" "$secs"
            continue
        fi
    elif grep -q "$expect" <<<"$out"; then
        printf 'ok    %-24s %10s states %5ss  found: %s\n' \
            "$cfg" "${states:-?}" "$secs" "$expect"
        continue
    fi

    printf 'FAIL  %-24s expected %s\n' "$cfg" "$expect"
    grep -E "Error|violated|exception" <<<"$out" | head -5
    failed=1
done

exit "$failed"
