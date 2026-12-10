#!/usr/bin/env bash
# check_formal.sh runs the TLA+ and Lean models of fork selection, which
# extend the P model in neutrinoforkselect. See formal/README.md.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$(dirname "$SCRIPT_DIR")")"

exec "$REPO_ROOT/formal/check.sh" "$@"
