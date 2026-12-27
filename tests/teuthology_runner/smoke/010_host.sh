#!/bin/bash
#
# teuthology_runner/smoke/010_host.sh
#
# Confirm the job is on the teuthology-server runner, in cephnvme's home,
# with the GitHub actions-runner checkout present.
#
#     pwd
#     hostname
#     ls -lta
#
set -u -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
# shellcheck source=tests/gh_runner/lib/common.sh
source "$ROOT/tests/gh_runner/lib/common.sh"

SUITE_NAME="smoke/010_host"
trap suite_exit EXIT

# ---------------------------------------------------------------------------
section "teuthology-server host"
# ---------------------------------------------------------------------------

cd "$HOME" || die "cannot cd to $HOME"

log_cmd pwd
PWD_OUT="$(pwd)"
printf '%s\n' "$PWD_OUT"
assert_eq "/home/cephnvme" "$PWD_OUT" "pwd is /home/cephnvme"

log_cmd hostname
HOST_OUT="$(hostname)"
printf '%s\n' "$HOST_OUT"
assert_eq "teuthology-server" "$HOST_OUT" "hostname is teuthology-server"

log_cmd "ls -lta"
LS_OUT="$(ls -lta)"
printf '%s\n' "$LS_OUT"
assert_contains "$LS_OUT" "actions-runner" "home contains the actions-runner directory"
