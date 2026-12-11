#!/usr/bin/env bash
# Run the neutrino P models.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
REPO_ROOT="$(dirname "$PROJECT_DIR")"
BUILD_DIR="${REPO_ROOT}/PGenerated/PChecker/net8.0"

SCHEDULES="${SCHEDULES:-50}"
MAX_STEPS="${MAX_STEPS:-300}"
TIMEOUT="${TIMEOUT:-120}"

cd "$REPO_ROOT"

echo "=== P Neutrino Model Checking ==="
echo "Bounds:"
echo "  SCHEDULES: $SCHEDULES"
echo "  MAX_STEPS: $MAX_STEPS"
echo "  TIMEOUT: ${TIMEOUT}s"
echo ""

if ! command -v p >/dev/null 2>&1; then
    echo "Error: P compiler not found"
    echo "Install with: dotnet tool install --global P --version 3.0.4"
    exit 1
fi

EXPECTED_P_VERSION="3.0.4"
P_VERSION="$(p --version 2>/dev/null | awk '{print $NF}')"
case "$P_VERSION" in
    "${EXPECTED_P_VERSION}"|"${EXPECTED_P_VERSION}".*)
        ;;
    *)
        echo "Warning: expected P ${EXPECTED_P_VERSION}, got ${P_VERSION:-unknown}"
        ;;
esac

# check_model runs one test case and prints the checker's output. Callers read
# the checker's verdict from that output rather than its exit status, which
# differs between P versions when a bug is found.
check_model() {
    local name="$1"
    local project="$2"
    local dll="$3"
    local testcase="$4"

    echo "" >&2
    echo "=== Checking ${name} ===" >&2

    rm -rf "${REPO_ROOT}/PGenerated" "${REPO_ROOT}/PCheckerOutput"
    p compile -pp "$project" >&2

    timeout "$TIMEOUT" p check "${BUILD_DIR}/${dll}" \
        --testcase "$testcase" \
        --schedules "$SCHEDULES" \
        --max-steps "$MAX_STEPS" | tee /dev/stderr || true
}

# run_model fails unless the test case finds no bug.
run_model() {
    local out

    out="$(check_model "$@")"
    if ! grep -q "Found [0-9]* bug" <<<"$out"; then
        echo "FAIL: $1 gave no verdict within ${TIMEOUT}s" >&2
        exit 1
    fi
    if ! grep -q "Found 0 bugs" <<<"$out"; then
        echo "FAIL: $1 found a bug" >&2
        exit 1
    fi
}

# run_model_expect_bug fails unless the test case finds a bug whose trace
# contains the given text. It's for the configurations that run a rule we know
# is wrong, so the model is shown able to tell the difference, and the text
# makes sure it's the bug we expect rather than any assertion.
run_model_expect_bug() {
    local expect="$1"
    local out

    shift
    out="$(check_model "$@")"
    if ! grep -q "Found 1 bug" <<<"$out"; then
        echo "FAIL: $1 found no bug, expected one" >&2
        exit 1
    fi
    if ! grep -qs "$expect" \
        "${REPO_ROOT}"/PCheckerOutput/BugFinding/*.txt; then

        echo "FAIL: $1 found a bug other than: $expect" >&2
        exit 1
    fi
}

run_model \
    "query scheduler" \
    "${PROJECT_DIR}/neutrinoquery/infra.pproj" \
    "NeutrinoQueryModels.dll" \
    "tcQueryScheduler"

run_model \
    "header sync" \
    "${PROJECT_DIR}/neutrinoheadersync/infra.pproj" \
    "NeutrinoHeaderSyncModels.dll" \
    "tcHeaderSync"

for testcase in tcFilterTipQuorum2v1 tcFilterTipQuorum3v2; do
    run_model "filter tip ${testcase}" \
        "${PROJECT_DIR}/neutrinofiltertip/infra.pproj" \
        "NeutrinoFilterTipModels.dll" "$testcase"
done

for testcase in tcFilterTipAnyReply tcFilterTipNoHold \
    tcFilterTipForgetDropped tcFilterTipNoRenew tcFilterTipLag; do

    run_model_expect_bug "wrote forged filter header" \
        "filter tip ${testcase}" \
        "${PROJECT_DIR}/neutrinofiltertip/infra.pproj" \
        "NeutrinoFilterTipModels.dll" "$testcase"
done

run_model "fork select tcForkFixed" \
    "${PROJECT_DIR}/neutrinoforkselect/infra.pproj" \
    "NeutrinoForkSelectModels.dll" "tcForkFixed"

for testcase in tcForkMasterOrphan tcForkFullLocatorOrphan tcForkMasterBogus \
    tcForkNoAnchorLocator tcForkStartOnlyDispute; do

    run_model_expect_bug "stalled at stored tip" \
        "fork select ${testcase}" \
        "${PROJECT_DIR}/neutrinoforkselect/infra.pproj" \
        "NeutrinoForkSelectModels.dll" "$testcase"
done

run_model_expect_bug "rejected honest anchor" \
    "fork select tcForkNoDisputeCheck" \
    "${PROJECT_DIR}/neutrinoforkselect/infra.pproj" \
    "NeutrinoForkSelectModels.dll" "tcForkNoDisputeCheck"

run_model \
    "header sync exploration" \
    "${PROJECT_DIR}/neutrinoheadersync/infra.pproj" \
    "NeutrinoHeaderSyncModels.dll" \
    "tcHeaderSyncExplore"
for testcase in tcBasicSync tcAddWatchRewind tcRewindComplete tcSubLifecycle \
    tcBatchBoundary tcStopInit tcChainExtension tcRewindWithinRewind \
    tcRapidRewindCycles tcSelfTellInterleaving tcSubscriptionNewBlocks \
    tcConcurrentAddWatch tcRewindToGenesis tcSubscriptionClosureRecovery \
    tcSubscriptionDisconnectReattach tcStopCurrent tcNoOpRewindCurrent \
    tcReplayCurrentTipAfterRecovery tcInitializingRewind; do
    run_model "rescan ${testcase}" "${PROJECT_DIR}/rescan.pproj" \
        "RescanFSMModels.dll" "$testcase"
done
