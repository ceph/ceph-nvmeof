#!/bin/bash
#
# tests/teuthology_runner/run.sh -- entry point for teuthologyRunner suites.
#
# Usage:
#     ./tests/teuthology_runner/run.sh              # every suite
#     ./tests/teuthology_runner/run.sh <suite>      # one suite
#     ./tests/teuthology_runner/run.sh <suite>/NNN_name.sh
#
# These run on the teuthology-server self-hosted runner. They do not start a
# compose cluster; that is gh_runner's job.
#
set -u -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HERE="$ROOT/tests/teuthology_runner"

# shellcheck source=tests/gh_runner/lib/common.sh
source "$ROOT/tests/gh_runner/lib/common.sh"

timestamp_wrapper "$@"

usage() {
    echo "usage: $0 [<suite>[/<script>]] ..." >&2
    echo >&2
    echo "available targets:" >&2
    local suite
    for suite in "$HERE"/*/; do
        [ -d "$suite" ] || continue
        echo "  $(basename "$suite")" >&2
    done
    exit 2
}

cd "$ROOT" || die "cannot cd to $ROOT"

SCRIPTS=()

add_scripts_from_dir() {
    local dir="$1" found=0 script
    while IFS= read -r script; do
        SCRIPTS+=("$script")
        found=1
    done < <(find "$dir" -maxdepth 1 -name '*.sh' -type f | sort)
    [ "$found" -eq 1 ] || die "no test scripts under $dir"
}

if [ $# -eq 0 ]; then
    for suite_dir in "$HERE"/*/; do
        [ -d "$suite_dir" ] || continue
        add_scripts_from_dir "${suite_dir%/}"
    done
else
    for target in "$@"; do
        target="${target#tests/teuthology_runner/}"
        target="${target%/}"
        if [ -d "$HERE/$target" ]; then
            add_scripts_from_dir "$HERE/$target"
        elif [ -f "$HERE/$target" ]; then
            SCRIPTS+=("$HERE/$target")
        else
            usage
        fi
    done
fi

[ "${#SCRIPTS[@]}" -gt 0 ] || die "nothing to run"

section "teuthology_runner: ${#SCRIPTS[@]} script(s)"
for script in "${SCRIPTS[@]}"; do
    echo "  ${script#"$HERE"/}"
done

PASSED=()
FAILED=()
GH_RUNNER_RESULTS="$(mktemp)"
export GH_RUNNER_RESULTS

for script in "${SCRIPTS[@]}"; do
    name="${script#"$HERE"/}"
    section "Running $name"
    lines_before=$(wc -l < "$GH_RUNNER_RESULTS")
    if bash "$script"; then
        PASSED+=("$name")
    else
        FAILED+=("$name")
        lines_after=$(wc -l < "$GH_RUNNER_RESULTS")
        if [ "$lines_after" -eq "$lines_before" ]; then
            printf '%s\tfailed\texited without a recorded check\n' \
                "$name" >> "$GH_RUNNER_RESULTS"
        fi
    fi
done

section "teuthology_runner summary"
echo "passed: ${#PASSED[@]}"
for name in "${PASSED[@]}"; do echo "  ✅ $name"; done
echo "failed: ${#FAILED[@]}"
for name in "${FAILED[@]}"; do echo "  ❌ $name"; done

if [ "${#FAILED[@]}" -eq 0 ]; then
    echo "✅ all suites passed"
else
    echo "❌ ${#FAILED[@]} suite(s) failed"
fi
print_results_table
rm -f "$GH_RUNNER_RESULTS"

[ "${#FAILED[@]}" -eq 0 ] || exit 1
