#!/bin/bash
#
# namespace_encryption/namespace/010_kmip_encryption.sh
#
# Same scenario as ceph-nvmeof-atom tests/nvmeof_tests.py::test_kmip_namespace_encryption,
# on the gh_runner compose cluster:
#
#   1. kmip-cli create-passphrase, keep the uuid
#   2. subsystem add with a DH-HMAC-CHAP key
#   3. subsystem add_kmip_server_endpoint for local-kmip on 127.0.0.1:5696
#      (KMIP shares the gateway container's network, so 127.0.0.1 matches the
#      baked-in server cert SAN)
#   4. listener add, host add with DH-CHAP
#   5. namespace add LUKS1 / aes256 / that key id, creating the image
#   6. namespace add of a plain image on the same load-balancing group
#   7. nvme connect with DH-CHAP, match devices by size
#   8. write + rbd du + blkdiscard on the encrypted device (USED unchanged)
#   9. write + rbd du + blkdiscard on the plain device (USED back to 0)
#
set -u -o pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=tests/gh_runner/lib/common.sh
source "$HERE/lib/common.sh"
# shellcheck source=tests/gh_runner/lib/cluster.sh
source "$HERE/lib/cluster.sh"

suite_begin "namespace/010_kmip_encryption"

SUFFIX="$(date +%s)"
BASE_NQN="nqn.2016-06.io.spdk:kmipenc${SUFFIX}"
IMAGE="kmipenc${SUFFIX}"
PLAIN_IMAGE="kmipplain${SUFFIX}"
PASSPHRASE_NAME="kmipenc${SUFFIX}"
KMIP_SERVER_NAME="local-kmip"
KMIP_PORT=5696
KMIP_ADDR="127.0.0.1"
LUKS1_BYTES=130023424
PLAIN_BYTES=134217728
KMIP_CONTAINER="gh-kmip-server"
# Same DH-HMAC-CHAP key tests/test_dhchap.py and the secure shape use.
DHCHAP_KEY="DHHC-1:00:MWPqcx1Ug1debg8fPIGpkqbQhLcYUt39k7UWirkblaKEH1kE:"
TRSVCID=4420
FULL_NQN=""
ENC_NSID=""
PLAIN_NSID=""
CONNECTED_NQN=""
HOST_OUT=""

suite_cleanup() {
    if [ -n "${CONNECTED_NQN:-}" ]; then
        sudo nvme disconnect -n "$CONNECTED_NQN" >/dev/null 2>&1 || true
    fi
    if [ -n "${FULL_NQN:-}" ]; then
        if [ -n "${PLAIN_NSID:-}" ]; then
            nvmeof_cmd namespace del --nqn "$FULL_NQN" --nsid "$PLAIN_NSID" >/dev/null 2>&1 || true
        fi
        if [ -n "${ENC_NSID:-}" ]; then
            nvmeof_cmd namespace del --nqn "$FULL_NQN" --nsid "$ENC_NSID" >/dev/null 2>&1 || true
        fi
        nvmeof_cmd subsystem del --nqn "$FULL_NQN" --force=true >/dev/null 2>&1 || true
    fi
    rbd_cmd -p "$RBD_POOL" rm "$PLAIN_IMAGE" >/dev/null 2>&1 || true
    rbd_cmd -p "$RBD_POOL" rm "$IMAGE" >/dev/null 2>&1 || true
    docker rm -f "$KMIP_CONTAINER" >/dev/null 2>&1 || true
    sudo rm -rf "/etc/kmip/$KMIP_SERVER_NAME" || true
}
trap suite_exit EXIT

atom_banner() {
    echo "$BOBBAR"
    echo "$*"
    echo "$BOBBAR"
}

say() {
    echo "==> ASSERT: $*"
}

host_run() {
    local rc=0
    log_cmd "$*"
    HOST_OUT="$(bash -c "$*" 2>&1)" || rc=$?
    printf '%s\n' "$HOST_OUT"
    record_last "$*" "$HOST_OUT" "" "$rc"
    return "$rc"
}

kmip_cli() {
    local -a argv=(docker run --rm --user root \
        --network "container:$NVMEOF_TARGET_CONTAINER" \
        kmip-cli:latest "$@")
    local rc=0
    log_cmd "$(shell_quote "${argv[@]}")"
    HOST_OUT="$("${argv[@]}" 2>&1)" || rc=$?
    printf '%s\n' "$HOST_OUT"
    record_last "$(shell_quote "${argv[@]}")" "$HOST_OUT" "" "$rc"
    return "$rc"
}

ns_field() {
    local image="$1" expr="$2"
    json_get "[.namespaces[] | select(.rbd_image_name == \"$image\")] | first | $expr"
}

rbd_du_used_bytes() {
    local image="$1" value unit
    local out
    out="$(rbd_cmd -p "$RBD_POOL" du "$image")"
    read -r value unit < <(printf '%s\n' "$out" |
        awk -v img="$image" '$1 == img { print $(NF-1), $NF }')
    [ -n "${value:-}" ] || { echo 0; return 1; }
    case "$unit" in
        B)   echo "${value%.*}" ;;
        KiB) echo "$((${value%.*} * 1024))" ;;
        MiB) echo "$((${value%.*} * 1024 * 1024))" ;;
        GiB) echo "$((${value%.*} * 1024 * 1024 * 1024))" ;;
        *)   echo 0; return 1 ;;
    esac
}

provision_kmip() {
    local tmp cid
    command -v docker >/dev/null || die "docker is required for KMIP"
    docker image inspect kmip-server:latest >/dev/null 2>&1 ||
        die "kmip-server:latest is not loaded; CI must download kmip_images"
    docker image inspect kmip-cli:latest >/dev/null 2>&1 ||
        die "kmip-cli:latest is not loaded"
    [ -n "${NVMEOF_TARGET_CONTAINER:-}" ] || die "NVMEOF_TARGET_CONTAINER is not set"

    tmp="$(mktemp -d)"
    cid="$(docker create kmip-cli:latest)"
    docker cp "$cid:/kmip/certs/." "$tmp/"
    docker rm "$cid" >/dev/null
    run sudo mkdir -p "/etc/kmip/$KMIP_SERVER_NAME"
    run sudo cp "$tmp/client_cert.pem" "$tmp/client_key.pem" "$tmp/ca_cert.pem" \
        "/etc/kmip/$KMIP_SERVER_NAME/"
    rm -rf "$tmp"

    docker rm -f "$KMIP_CONTAINER" >/dev/null 2>&1 || true
    run docker run -d --network "container:$NVMEOF_TARGET_CONTAINER" \
        --name "$KMIP_CONTAINER" kmip-server:latest ||
        die "could not start $KMIP_CONTAINER"
    if ! wait_until 30 docker exec "$KMIP_CONTAINER" \
            python3 -c "import socket; s=socket.socket(); s.settimeout(1); s.connect(('127.0.0.1', $KMIP_PORT)); s.close()"; then
        docker logs --tail 80 "$KMIP_CONTAINER" || true
        die "KMIP server did not listen on ${KMIP_PORT}"
    fi
}

nvme_ns_devices() {
    local d
    shopt -s nullglob
    for d in /dev/nvme*n*; do
        [ -b "$d" ] || continue
        printf '%s\n' "$d"
    done
    shopt -u nullglob
}

# ---------------------------------------------------------------------------
atom_banner "KMIP NAMESPACE ENCRYPTION"
# ---------------------------------------------------------------------------

echo "Installer ${NVMEOF_TARGET_ADDRESS}, pool ${RBD_POOL}, CLI ceph nvmeof"

provision_kmip

kmip_cli create-passphrase --name "$PASSPHRASE_NAME" --value passwd
KEY_ID="$(printf '%s\n' "$HOST_OUT" | sed -n 's/^[[:space:]]*uuid:[[:space:]]*//p' | head -1 | tr -d '[:space:]')"
assert_ne "" "$KEY_ID" "kmip-cli returned a uuid"
say "passphrase $PASSPHRASE_NAME is active with uuid $KEY_ID"

ADD_OUT="$(nvmeof_cmd subsystem add --nqn "$BASE_NQN" --dhchap-key "$DHCHAP_KEY")"
FULL_NQN="$(printf '%s\n' "$ADD_OUT" | sed -n 's/^Adding subsystem \(.*\): Successful$/\1/p')"
[ -n "$FULL_NQN" ] || FULL_NQN="$BASE_NQN"
assert_contains "$ADD_OUT" "Successful" "subsystem add"
say "subsystem $FULL_NQN was created"

assert_ok "add_kmip_server_endpoint" \
    nvmeof_cmd subsystem add_kmip_server_endpoint --nqn "$FULL_NQN" \
        --server-name "$KMIP_SERVER_NAME" --address "$KMIP_ADDR" --port "$KMIP_PORT"

EP_LIST="$(nvmeof_cmd subsystem list_kmip_server_endpoints)"
assert_contains "$EP_LIST" "$FULL_NQN" "endpoint list has the subsystem"
assert_contains "$EP_LIST" "$KMIP_SERVER_NAME" "endpoint list has the server name"
assert_contains "$EP_LIST" "$KMIP_ADDR" "endpoint list has the address"
assert_contains "$EP_LIST" "$KMIP_PORT" "endpoint list has the port"
say "$FULL_NQN points at $KMIP_SERVER_NAME ${KMIP_ADDR}:${KMIP_PORT}"

nvmeof_json subsystem list >/dev/null

GW_NAME="$(gateway_hostname "$NVMEOF_TARGET_CONTAINER")"
TRADDR="$NVMEOF_TARGET_ADDRESS"

assert_ok "listener add" \
    nvmeof_cmd listener add --nqn "$FULL_NQN" --host-name "$GW_NAME" \
        --traddr "$TRADDR" --trsvcid "$TRSVCID"
say "listener on $GW_NAME ${TRADDR}:${TRSVCID}"

HOST_NQN="$(tr -d '\r\n' < /etc/nvme/hostnqn 2>/dev/null || true)"
if [ -z "$HOST_NQN" ]; then
    sudo mkdir -p /etc/nvme
    HOST_NQN="nqn.2014-08.org.nvmexpress:uuid:$(uuidgen)"
    echo "$HOST_NQN" | sudo tee /etc/nvme/hostnqn >/dev/null
fi
host_run "cat /etc/nvme/hostnqn"

assert_ok "host add" \
    nvmeof_cmd host add --nqn "$FULL_NQN" --host-nqn "$HOST_NQN" \
        --dhchap-key "$DHCHAP_KEY"
say "host access granted on $FULL_NQN"

assert_ok "encrypted namespace add" \
    nvmeof_cmd namespace add --nqn "$FULL_NQN" --rbd-pool "$RBD_POOL" \
        --rbd-image-name "$IMAGE" --rbd-image-size 128MB --create-image=true \
        --encryption-format luks1 --encryption-algorithm aes256 --key-id "$KEY_ID"

NS_JSON="$(nvmeof_json namespace list --nqn "$FULL_NQN")"
ENC_FMT="$(ns_field "$IMAGE" '.encryption_entries[0].format' <<< "$NS_JSON")"
ENC_KID="$(ns_field "$IMAGE" '.encryption_entries[0].key_id' <<< "$NS_JSON")"
ENC_DEG="$(ns_field "$IMAGE" '.degraded | tostring' <<< "$NS_JSON")"
ENC_SIZE="$(ns_field "$IMAGE" '.rbd_image_size' <<< "$NS_JSON")"
LB_GROUP="$(ns_field "$IMAGE" '.load_balancing_group' <<< "$NS_JSON")"
ENC_NSID="$(ns_field "$IMAGE" '.nsid' <<< "$NS_JSON")"

assert_eq "luks1" "$ENC_FMT" "encryption format is luks1"
assert_eq "$KEY_ID" "$ENC_KID" "key id matches the KMIP uuid"
assert_eq "false" "$ENC_DEG" "encrypted namespace is not degraded"
assert_eq "$LUKS1_BYTES" "$ENC_SIZE" "LUKS1 image size is 128MiB minus 4MiB header"
assert_ne "" "$LB_GROUP" "encrypted namespace has a load-balancing group"
say "$IMAGE is LUKS1 with key id $KEY_ID, not degraded, image size $LUKS1_BYTES"

assert_ok "plain namespace add" \
    nvmeof_cmd namespace add --nqn "$FULL_NQN" --rbd-pool "$RBD_POOL" \
        --rbd-image-name "$PLAIN_IMAGE" --rbd-image-size 128MB --create-image=true \
        --load-balancing-group "$LB_GROUP"

NS_JSON="$(nvmeof_json namespace list --nqn "$FULL_NQN")"
PLAIN_ENTRIES="$(ns_field "$PLAIN_IMAGE" '.encryption_entries | length' <<< "$NS_JSON")"
PLAIN_SIZE="$(ns_field "$PLAIN_IMAGE" '.rbd_image_size' <<< "$NS_JSON")"
PLAIN_LBG="$(ns_field "$PLAIN_IMAGE" '.load_balancing_group' <<< "$NS_JSON")"
PLAIN_NSID="$(ns_field "$PLAIN_IMAGE" '.nsid' <<< "$NS_JSON")"

assert_eq "0" "$PLAIN_ENTRIES" "plain namespace has no encryption_entries"
assert_eq "$PLAIN_BYTES" "$PLAIN_SIZE" "plain image is the full 128MiB"
assert_eq "$LB_GROUP" "$PLAIN_LBG" "plain namespace is on the same load-balancing group"
say "$PLAIN_IMAGE has no encryption, image size $PLAIN_BYTES, load balancing group $LB_GROUP"

run sudo /sbin/modprobe nvme-tcp
run sudo nvme disconnect-all || true
BEFORE="$(nvme_ns_devices | tr '\n' ' ')"

CONNECT="nvme connect -t tcp --traddr $TRADDR -s $TRSVCID -n $FULL_NQN --dhchap-secret $DHCHAP_KEY --dhchap-ctrl-secret $DHCHAP_KEY -l 3600"
log_cmd "$CONNECT"
host_run "sudo $CONNECT"
CONNECTED_NQN="$FULL_NQN"

ENC_DEV=""
PLAIN_DEV=""
for _ in $(seq 30); do
    while IFS= read -r d; do
        [ -n "$d" ] || continue
        case " $BEFORE " in *" $d "*) continue ;; esac
        sz="$(sudo blockdev --getsize64 "$d" 2>/dev/null || true)"
        [ "$sz" = "$LUKS1_BYTES" ] && ENC_DEV="$d"
        [ "$sz" = "$PLAIN_BYTES" ] && PLAIN_DEV="$d"
    done < <(nvme_ns_devices)
    [ -n "$ENC_DEV" ] && [ -n "$PLAIN_DEV" ] && break
    sleep 1
done

if [ -z "$ENC_DEV" ] || [ -z "$PLAIN_DEV" ]; then
    host_run "sudo nvme list"
    host_run "sudo nvme list-subsys"
    echo "nvme namespace sizes:"
    while IFS= read -r d; do
        [ -n "$d" ] || continue
        echo "  $d $(sudo blockdev --getsize64 "$d" 2>/dev/null || echo '?')"
    done < <(nvme_ns_devices)
    sudo dmesg -T | tail -40 || true
fi

assert_ne "" "$ENC_DEV" "encrypted nvme device appeared"
assert_ne "" "$PLAIN_DEV" "plain nvme device appeared"

if [ -z "$ENC_DEV" ] || [ -z "$PLAIN_DEV" ]; then
    atom_banner "KMIP NAMESPACE ENCRYPTION FAILED: nvme devices did not appear after connect"
else
    host_run "sudo blockdev --getsize64 $ENC_DEV"
    host_run "sudo blockdev --getsize64 $PLAIN_DEV"
    say "connected to $FULL_NQN, encrypted device $ENC_DEV, plain device $PLAIN_DEV"

    host_run "sudo dd if=/dev/random of=$ENC_DEV bs=1M count=20 conv=fsync; sync"
    USED_BEFORE="$(rbd_du_used_bytes "$IMAGE")"
    assert_ge "$USED_BEFORE" 1 "encrypted image used bytes after write"
    say "$IMAGE used $USED_BEFORE bytes after the write"

    host_run "sudo blkdiscard $ENC_DEV; echo RC=\$?"
    assert_contains "$HOST_OUT" "RC=0" "blkdiscard on the encrypted device returned 0"
    say "blkdiscard $ENC_DEV returned 0"

    USED_AFTER="$(rbd_du_used_bytes "$IMAGE")"
    assert_eq "$USED_BEFORE" "$USED_AFTER" "encrypted USED unchanged after blkdiscard"
    assert_ge "$((LUKS1_BYTES - USED_AFTER))" 1 \
        "encrypted USED stayed under the full image size"
    say "$IMAGE USED stayed at $USED_AFTER bytes after blkdiscard (did not grow toward the full ${LUKS1_BYTES}-byte image)"

    host_run "sudo dd if=/dev/random of=$PLAIN_DEV bs=1M count=20 conv=fsync; sync"
    PLAIN_USED_BEFORE="$(rbd_du_used_bytes "$PLAIN_IMAGE")"
    assert_ge "$PLAIN_USED_BEFORE" 1 "plain image used bytes after write"
    say "$PLAIN_IMAGE used $PLAIN_USED_BEFORE bytes after the write"

    host_run "sudo blkdiscard $PLAIN_DEV; echo RC=\$?"
    assert_contains "$HOST_OUT" "RC=0" "blkdiscard on the plain device returned 0"
    say "blkdiscard $PLAIN_DEV returned 0"

    PLAIN_USED_AFTER="$(rbd_du_used_bytes "$PLAIN_IMAGE")"
    assert_eq "0" "$PLAIN_USED_AFTER" "plain USED is 0 after blkdiscard"
    say "$PLAIN_IMAGE USED is 0 after blkdiscard"

    atom_banner "KMIP NAMESPACE ENCRYPTION PASSED"
fi
