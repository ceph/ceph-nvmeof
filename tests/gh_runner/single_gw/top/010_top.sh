#!/bin/bash
#
# single_gw/top/010_top.sh
#
#     ceph nvmeof top io --nqn [--sort-by] [--summary] [--no-header] ...
#     ceph nvmeof top cpu [--sort-by] [--no-header] ...
#     ceph nvmeof top connection --nqn --host-nqn [--sort-by] ...
#
# These are registered with poll=True, so the ceph client re-runs them every
# --period seconds (1 by default) and never returns on its own: the loop in
# ceph.in's do_command() only ends on an error, on Ctrl-C, or when the period
# is not positive. There is no --count or --once. So every call here goes
# through `timeout`, and the command being killed at the end of that window
# is the normal outcome -- top_cmd() below treats the resulting exit 124 as
# success and the checks read the frames the command printed before it was
# killed.
#
# stdout is a pipe (`docker compose exec -T`, then command substitution), so
# Python block-buffers and SIGTERM from `timeout` discards the frames.
# PYTHONUNBUFFERED=1 is what actually makes a frame show up in the log.
#
# `top io` requires --nqn (same as `top connection`).
#
# Current dashboard `collect_io_data` always calls get_lbg_gws_map(service),
# which uses the orchestrator (`nvmeof.rbd`). A vstart cluster has no orch, so
# the command prints ENOENT / "Failed to retrieve load balancing group mapping"
# and never emits a table. The image-row check is skipped in that case.
#
# --sort-by takes a column *title* rather than a field name, and the command
# validates it. A wrong one prints EINVAL on stderr. The ceph.in poll=True
# loop still exits 0 (it takes abs(ret) and never sets final_ret), so those
# checks match the message, not the status.
#
set -u -o pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=tests/gh_runner/lib/common.sh
source "$HERE/lib/common.sh"
# shellcheck source=tests/gh_runner/lib/cluster.sh
source "$HERE/lib/cluster.sh"

suite_begin "top/010_top"

suite_cleanup() {
    suite_cleanup_subsystems
    suite_cleanup_images
}
trap suite_exit EXIT

NQN="$(suite_nqn top)"
IMAGE="$(suite_image top)"
GW_LBG="$(nvmeof_json gateway info | json_get '.load_balancing_group')"
HOST="nqn.2014-08.org.nvmexpress:uuid:$(uuidgen 2>/dev/null ||
    echo 11111111-2222-3333-4444-555555555555)"
# A few seconds is enough for several frames; the command is a stream, so
# the only thing a longer window buys is a longer suite.
TOP_TIMEOUT=5

#
# `ceph nvmeof top ...`, never allowed to run longer than TOP_TIMEOUT.
#
# `timeout` reports 124 when it had to kill the command, which for a poll
# command is what a healthy run looks like: it streamed until the window
# closed. Report that as success, so the checks below are about the output
# and the argument handling rather than about a command that was never going
# to exit by itself.
#
top_cmd() {
    local rc=0
    _ceph_exec env PYTHONUNBUFFERED=1 timeout "$TOP_TIMEOUT" ceph nvmeof top "$@" \
        --server-address "$NVMEOF_TARGET_ADDRESS" || rc=$?
    [ "$rc" -eq 124 ] && rc=0
    return "$rc"
}

# poll=True errors print EINVAL on stderr, but ceph.in still exits 0. Match
# the message until that poll-loop exit status is fixed.
top_rejects() {
    local desc="$1" needle="$2" err
    shift 2
    "$@" || true
    err="$LAST_ERR"
    assert_contains "$err" "$needle" "$desc"
}

# ---------------------------------------------------------------------------
section "Setup"
# ---------------------------------------------------------------------------

assert_ok "subsystem add" nvmeof_cmd subsystem add --nqn "$NQN" --no-group-append
assert_ok "namespace add" \
    nvmeof_cmd namespace add --nqn "$NQN" --rbd-image-name "$IMAGE" \
        --create-image=true --rbd-image-size 10MB \
        --load-balancing-group "$GW_LBG"
assert_ok "host add" nvmeof_cmd host add --nqn "$NQN" --host-nqn "$HOST"

# ---------------------------------------------------------------------------
section "nvmeof top io"
# ---------------------------------------------------------------------------

top_rejects "top io requires --nqn" "Required argument '--nqn' missing" \
    top_cmd io
assert_ok "top io --nqn" top_cmd io --nqn "$NQN"
assert_ok "top io --summary" top_cmd io --nqn "$NQN" --summary=true
assert_ok "top io --no-header" top_cmd io --nqn "$NQN" --no-header=true
assert_ok "top io --with-timestamp" top_cmd io --nqn "$NQN" --with-timestamp=true
assert_ok "top io --sort-by NSID" top_cmd io --nqn "$NQN" --sort-by NSID
assert_ok "top io --descending" top_cmd io --nqn "$NQN" --sort-by NSID --descending=true

# The namespace created above has to show up in the IO view when the dashboard
# can resolve LBG mapping. vstart has no orchestrator, so that lookup fails.
top_cmd io --nqn "$NQN" || true
io_out="$(recall_last OUT)"
io_err="$(recall_last ERR)"
if [[ "$io_err" == *"load balancing group mapping"* ]]; then
    warn "top io table skipped: dashboard needs orchestrator for $NVMEOF_SERVICE_NAME (vstart has none)"
else
    assert_contains "$io_out" "$IMAGE" "top io lists the namespace's image"
fi

top_rejects "top io rejects a sort column that does not exist" "Invalid sort-by" \
    top_cmd io --nqn "$NQN" --sort-by NoSuchColumn

# ---------------------------------------------------------------------------
section "nvmeof top cpu"
# ---------------------------------------------------------------------------

assert_ok "top cpu" top_cmd cpu
assert_ok "top cpu --no-header" top_cmd cpu --no-header=true
assert_ok "top cpu --sort-by 'Thread Name'" top_cmd cpu --sort-by "Thread Name"
assert_ok "top cpu --descending" top_cmd cpu --descending=true

top_rejects "top cpu rejects a sort column that does not exist" "Invalid sort-by" \
    top_cmd cpu --sort-by NoSuchColumn

# ---------------------------------------------------------------------------
section "nvmeof top connection"
# ---------------------------------------------------------------------------

assert_ok "top connection" top_cmd connection --nqn "$NQN" --host-nqn "$HOST"
assert_ok "top connection --no-header" \
    top_cmd connection --nqn "$NQN" --host-nqn "$HOST" --no-header=true

# Both are checked by the command itself rather than by the argument parser,
# so the message is its own rather than ceph's "missing required parameter".
top_rejects "top connection requires --nqn" "Required argument '--nqn' missing" \
    top_cmd connection --host-nqn "$HOST"
top_rejects "top connection requires --host-nqn" "Required argument '--host-nqn' missing" \
    top_cmd connection --nqn "$NQN"

top_rejects "top connection rejects a sort column that does not exist" "Invalid sort-by" \
    top_cmd connection --nqn "$NQN" --host-nqn "$HOST" --sort-by NoSuchColumn
