#!/usr/bin/env bash
# check.sh runs both formal models of header sync's fork selection:
#
#   1. The Lean model builds, which checks every proof, and the vectors it
#      emits match the ones committed for the Go test.
#   2. The Go test replays those vectors against the real code.
#   3. TLC checks the TLA+ model: the shipped design passes, and each earlier
#      design and each finding fails with the property it is known to break.
#
# Pass TLC config names to check only those.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"
VECTORS="$REPO_ROOT/headersync/testdata/fork_select_vectors.json"

echo "=== Lean: proofs and vectors ==="
fresh="$(mktemp)"
trap 'rm -f "$fresh"' EXIT
"$SCRIPT_DIR/gen-vectors.sh" "$fresh" >/dev/null
if ! cmp -s "$fresh" "$VECTORS"; then
    echo "FAIL: $VECTORS is stale; run formal/gen-vectors.sh" >&2
    exit 1
fi
echo "ok    proofs check, vectors are current"

echo ""
echo "=== Go: vectors against the code ==="
(cd "$REPO_ROOT" && go test ./headersync -run TestForkSelectVectors -count=1)

echo ""
echo "=== TLA+: TLC ==="
"$SCRIPT_DIR/tla/check.sh" "$@"
