#!/usr/bin/env bash
# gen-vectors.sh builds the Lean model and writes the test vectors that
# headersync's TestForkSelectVectors replays against the Go code.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$SCRIPT_DIR")"
OUT="${1:-$REPO_ROOT/headersync/testdata/fork_select_vectors.json}"

export PATH="$HOME/.elan/bin:$PATH"

cd "$SCRIPT_DIR/lean"
lake build >/dev/null
lake exe forkselect-vectors > "$OUT"
echo "wrote $OUT"
