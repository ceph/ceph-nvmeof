#!/bin/bash
#
# single_gw/namespace/060_rbd_layout.sh
#
#     ceph nvmeof namespace add --rados-namespace
#     ceph nvmeof namespace add --rbd-data-pool
#
# --rados-namespace names an RBD namespace inside --rbd-pool; the image is
# then pool/ns/image rather than pool/image, so the same image name in two
# namespaces is two different images. --rbd-data-pool is the optional data
# pool on create (erasure-coded in production; a second replicated pool is
# enough to prove the option is applied).
#
set -u -o pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=tests/gh_runner/lib/common.sh
source "$HERE/lib/common.sh"
# shellcheck source=tests/gh_runner/lib/cluster.sh
source "$HERE/lib/cluster.sh"

suite_begin "namespace/060_rbd_layout"

DATA_POOL=""
RADOS_NS=""

suite_cleanup() {
    suite_cleanup_subsystems
    if [ -n "$RADOS_NS" ]; then
        log "cleanup: removing images in rados namespace $RADOS_NS"
        rbd_cmd --namespace "$RADOS_NS" -p "$RBD_POOL" rm "$(suite_image rados)" \
            > /dev/null 2>&1 || true
        rbd_cmd namespace remove "${RBD_POOL}/${RADOS_NS}" > /dev/null 2>&1 ||
            warn "cleanup: could not remove rados namespace $RADOS_NS"
    fi
    suite_cleanup_images
    if [ -n "$DATA_POOL" ]; then
        log "cleanup: deleting data pool $DATA_POOL"
        ceph_cmd osd pool delete "$DATA_POOL" "$DATA_POOL" \
            --yes-i-really-really-mean-it > /dev/null 2>&1 ||
            warn "cleanup: could not delete pool $DATA_POOL"
    fi
}
trap suite_exit EXIT

NQN="$(suite_nqn layout)"
IMAGE_RADOS="$(suite_image rados)"
IMAGE_DATA="$(suite_image data)"
RADOS_NS="$(suite_image rns)"
DATA_POOL="$(suite_image datapool)"

ns_field() {
    nvmeof_json namespace get --nqn "$NQN" --nsid "$1" | json_get ".namespaces[0].$2"
}

# ---------------------------------------------------------------------------
section "Setup"
# ---------------------------------------------------------------------------

assert_ok "subsystem add" nvmeof_cmd subsystem add --nqn "$NQN" --no-group-append

assert_ok "rbd namespace create" \
    rbd_cmd namespace create "${RBD_POOL}/${RADOS_NS}"

assert_ok "osd pool create for --rbd-data-pool" \
    ceph_cmd osd pool create "$DATA_POOL" 8
assert_ok "enable the rbd application on the data pool" \
    ceph_cmd osd pool application enable "$DATA_POOL" rbd

# ---------------------------------------------------------------------------
section "namespace add --rados-namespace"
# ---------------------------------------------------------------------------

assert_fails "namespace add rejects a rados namespace that does not exist" \
    nvmeof_cmd namespace add --nqn "$NQN" --rbd-image-name "$IMAGE_RADOS" \
        --create-image=true --rbd-image-size 10MB \
        --rados-namespace no-such-rns

NSID_RADOS="$(nvmeof_json namespace add --nqn "$NQN" --rbd-image-name "$IMAGE_RADOS" \
    --create-image=true --rbd-image-size 10MB \
    --rados-namespace "$RADOS_NS" | json_get '.nsid')"
assert_ge "$NSID_RADOS" 1 "namespace in a rados namespace created"
assert_eq "$RADOS_NS" "$(ns_field "$NSID_RADOS" rados_namespace_name)" \
    "--rados-namespace was applied"
assert_eq "$RBD_POOL" "$(ns_field "$NSID_RADOS" rbd_pool_name)" \
    "the image still lives in $RBD_POOL"
assert_contains "$(rbd_cmd --namespace "$RADOS_NS" -p "$RBD_POOL" ls)" "$IMAGE_RADOS" \
    "the image is in the rados namespace, not the pool root"

# ---------------------------------------------------------------------------
section "namespace add --rbd-data-pool"
# ---------------------------------------------------------------------------

assert_fails "namespace add rejects a data pool that does not exist" \
    nvmeof_cmd namespace add --nqn "$NQN" --rbd-image-name "$IMAGE_DATA" \
        --create-image=true --rbd-image-size 10MB \
        --rbd-data-pool no-such-pool

NSID_DATA="$(nvmeof_json namespace add --nqn "$NQN" --rbd-image-name "$IMAGE_DATA" \
    --create-image=true --rbd-image-size 10MB \
    --rbd-data-pool "$DATA_POOL" | json_get '.nsid')"
assert_ge "$NSID_DATA" 1 "namespace with a data pool created"
assert_eq "$DATA_POOL" "$(ns_field "$NSID_DATA" rbd_data_pool_name)" \
    "--rbd-data-pool was applied"
assert_eq "$RBD_POOL" "$(ns_field "$NSID_DATA" rbd_pool_name)" \
    "metadata stays in $RBD_POOL"
assert_eq "$DATA_POOL" "$(rbd_cmd -p "$RBD_POOL" info "$IMAGE_DATA" --format json |
    json_get '.data_pool')" \
    "rbd info reports the data pool on the image"
