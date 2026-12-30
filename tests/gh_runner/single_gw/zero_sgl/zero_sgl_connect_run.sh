#!/bin/bash
#
# zero_sgl_connect_run
#
# Reproduces a field issue: a Fabric Connect command on the admin queue
# carrying a zero-length SGL (data length 0) must be rejected cleanly by the
# target, not crash it. This test brings up a real connection with the
# kernel initiator (nvme connect), then opens a second, raw TCP connection
# straight to the gateway and hand-crafts two more Connect commands on it --
# one well-formed, one with the SGL length forced to 0 -- and checks that the
# gateway is still running and still serving the kernel connection afterwards.
#
# Flow:
#   1. verify exactly one gateway is running and serving
#   2. create a subsystem, listener and host
#   3. nvme connect with the kernel initiator (the normal path)
#   4. send a well-formed raw Connect over a second TCP connection
#   5. send a raw Connect with SGL length 0 over a third TCP connection
#   6. verify the gateway is still running, still answers gRPC, and the
#      kernel-initiated connection from step 3 is still alive
#
# Start the environment with a single gateway before running this:
#     ./tests/ha/start_up.sh 1 && ./tests/ha/wait_gateways.sh 1
#
# Must run on a host with nvme-cli, docker, python3, and the nvme-tcp module
# loadable.
#
set -e

if [ -z "${SGL_TS_WRAPPED:-}" ]; then
    export SGL_TS_WRAPPED=1
    set +e              # never abort the wrapper, always report the real status
    set -o pipefail
    bash "$0" "$@" 2>&1 | while IFS= read -r line; do
        printf '%(%b%d %H:%M:%S)T - %s\n' -1 "$line"
    done
    exit "${PIPESTATUS[0]}"
fi

NQN="nqn.2016-06.io.spdk:cnode1"
TRSVCID="${NVMEOF_IO_PORT:-4420}"
CLIENT_SCRIPT="/tmp/nvmf_connect_zero_sgl_client.py"

printf -v _bar '%130s' ''
BANNER=${_bar// /=}
SECBAR=${_bar// /#}
unset _bar

#
# Echo a command, then run it.
#
run() {
    echo "$BANNER"
    echo "$*"
    echo "$BANNER"
    "$@"
}

section() {
    echo "$SECBAR"
    echo "### $*"
    echo "$SECBAR"
}

#
# Names of the running nvmeof gateway containers (excludes cli / discovery).
#
running_gateways() {
    docker ps --format '{{.ID}}\t{{.Names}}' |
        awk '$2 ~ /nvmeof/ && $2 !~ /cli/ && $2 !~ /discovery/ {print $1}'
}

#
# Look for the gateway's own SIGCHLD-handler log lines (control/server.py),
# which it writes right before exiting because its SPDK subprocess died.
# `docker logs` still works after the container has exited, as long as it was
# not removed, so this pinpoints "the SPDK subprocess crashed" as opposed to
# some other reason the gateway is unreachable.
#
diagnose_crash() {
    local hits
    hits="$(docker logs --tail 200 "$GW1_NAME" 2>&1 |
            grep -E "SIGCHLD received|Gateway subprocess terminated" || true)"
    if [ -n "$hits" ]; then
        echo "   ROOT CAUSE: the gateway's SPDK subprocess died and the gateway exited:"
        awk '{print "   " $0}' <<< "$hits"
    else
        echo "   no SIGCHLD/subprocess-exit log lines found; dumping the last 50 log lines:"
        run docker logs --tail 50 "$GW1_NAME"
    fi
}

#
# Wait until the gateway answers gRPC, or fail.
#
wait_for_grpc() {
    local ready=""
    for _ in $(seq 30); do
        if "${CLI1[@]}" subsystem list > /dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 2
        printf .
    done
    echo
    [ -n "$ready" ]
}

cleanup() {
    local rc=$?
    set +e

    section "Cleanup"
    run sudo nvme disconnect-all
    rm -f "$CLIENT_SCRIPT"

    if [ $rc -eq 0 ]; then
        echo "✅ zero_sgl_connect_run passed"
    else
        echo "❌ zero_sgl_connect_run failed with exit code $rc"
    fi
    exit $rc
}
trap cleanup EXIT

section "Discovering the gateway"
# Despite the name, this is the container ID (awk prints field 1, the .ID, after
# matching on field 2, the .Names) -- kept so a crash-and-recreate changes it,
# which "Verifying the gateway survived" below checks for directly.
GW1_NAME=$(docker ps --format '{{.ID}}\t{{.Names}}' | grep -v discovery |
           awk '$2 ~ /nvmeof/ && $2 ~ /1/ {print $1}')
GW1_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$GW1_NAME")"
echo "ℹ️  gateway: container $GW1_NAME ip $GW1_IP"
run docker ps --format '{{.ID}}\t{{.Names}}\t{{.Status}}'

CLI1=(docker compose run --rm nvmeof-cli --server-address "$GW1_IP" --server-port 5500)

section "Verifying exactly one gateway is running"

count=$(running_gateways | wc -l)
if [ "$count" -ne 1 ]; then
    echo "❌ expected exactly 1 running nvmeof gateway, found $count"
    echo "   this test must be started with: ./tests/ha/start_up.sh 1"
    run docker ps --format '{{.ID}}\t{{.Names}}\t{{.Status}}'
    exit 1
fi

echo "ℹ️  waiting for the gateway to answer gRPC"
if ! wait_for_grpc; then
    echo "❌ gateway $GW1_NAME did not answer gRPC"
    run docker logs --tail 50 "$GW1_NAME"
    exit 1
fi
echo "✅ exactly one gateway ($GW1_NAME) is running and answering gRPC"

section "Setup: subsystem, listener and host"

run "${CLI1[@]}" subsystem add --subsystem "$NQN" --no-group-append
run "${CLI1[@]}" listener add --subsystem "$NQN" --host-name "$GW1_NAME" \
    --traddr "$GW1_IP" --trsvcid "$TRSVCID"
run "${CLI1[@]}" host add --subsystem "$NQN" --host-nqn "*"

run "${CLI1[@]}" subsystem list
run "${CLI1[@]}" listener list --subsystem "$NQN"

section "Connecting with the kernel initiator"

run sudo modprobe nvme-tcp
run sudo nvme disconnect-all
run sudo nvme connect -t tcp -a "$GW1_IP" -s "$TRSVCID" -n "$NQN"

echo "waiting for the kernel connection to show up"
connected=""
for _ in $(seq 15); do
    if sudo nvme list-subsys | grep -q "$NQN"; then
        connected=1
        break
    fi
    sleep 1
    printf .
done
echo
if [ -z "$connected" ]; then
    echo "❌ kernel initiator did not connect to $NQN"
    run sudo nvme list-subsys
    exit 1
fi
echo "✅ kernel initiator connected to $NQN"
run sudo nvme list-subsys

section "Writing the raw Fabric-Connect client"

cat > "$CLIENT_SCRIPT" << 'PYEOF'
import socket, struct, sys, time

mode = sys.argv[1]  # zero | normal
host = sys.argv[2] if len(sys.argv) > 2 else "127.0.0.1"
port = int(sys.argv[3]) if len(sys.argv) > 3 else 4420
# used only in "normal" mode
subsys_nqn = sys.argv[4] if len(sys.argv) > 4 else "nqn.2016-06.io.spdk:cnode1.mygroup1"

s = socket.create_connection((host, port), timeout=5)

# ICReq
icreq = struct.pack("<BBBBI", 0, 0, 128, 0, 128) + struct.pack("<HBBI", 0, 0, 0, 0) + b"\0" * (128 - 8 - 8)
s.sendall(icreq)
r = s.recv(256)
print("ICResp bytes:", len(r), "type", r[0] if r else None)

# Connect SQE (opc 0x7f fabrics, fctype Connect)
sqe = bytearray(64)
sqe[0] = 0x7f
struct.pack_into("<H", sqe, 2, 1)  # cid
sqe[4] = 1                         # fctype = Connect

if mode == "zero":
    struct.pack_into("<Q", sqe, 24, 0x400)  # SGL address (from cores)
    struct.pack_into("<I", sqe, 32, 0)      # length 0  <-- triggers abort
    sqe[39] = 0x01
else:
    struct.pack_into("<Q", sqe, 24, 0)
    struct.pack_into("<I", sqe, 32, 1024)
    sqe[39] = 0x01

struct.pack_into("<H", sqe, 40, 0)       # recfmt
struct.pack_into("<H", sqe, 42, 0)       # qid (admin)
struct.pack_into("<H", sqe, 44, 0x1f)    # sqsize
struct.pack_into("<I", sqe, 48, 0x1d4c0) # kato

if mode == "zero":
    pdu = struct.pack("<BBBBI", 4, 0, 72, 0, 72) + bytes(sqe)
else:
    data = bytearray(1024)
    nqn_h = b"nqn.2014-08.org.nvmexpress:uuid:11111111-2222-3333-4444-555555555555"
    nqn_s = subsys_nqn.encode()
    data[0:16] = b"\x11" * 16
    struct.pack_into("<H", data, 16, 0xffff)
    data[256:256 + len(nqn_s)] = nqn_s
    data[512:512 + len(nqn_h)] = nqn_h
    pdu = struct.pack("<BBBBI", 4, 0, 72, 72, 72 + 1024) + bytes(sqe) + bytes(data)

s.sendall(pdu)
time.sleep(1)
try:
    r = s.recv(256)
    print("reply bytes:", len(r), "pdu type", r[0] if r else None)
except Exception as e:
    print("recv:", e)
PYEOF

section "normal mode: a second, well-formed raw Connect"
run python3 "$CLIENT_SCRIPT" normal "$GW1_IP" "$TRSVCID" "$NQN"

section "zero mode: a Connect with SGL length 0"
run python3 "$CLIENT_SCRIPT" zero "$GW1_IP" "$TRSVCID"

section "Verifying the gateway survived"

count=$(running_gateways | wc -l)
if [ "$count" -ne 1 ]; then
    echo "❌ expected exactly 1 running nvmeof gateway after the zero-SGL connect, found $count"
    run docker ps --format '{{.ID}}\t{{.Names}}\t{{.Status}}'
    diagnose_crash
    exit 1
fi

# A container ID that changed, even with the same name and State.Status back
# to "running", means this is a *new* container -- the old one crashed and got
# recreated. docker-compose.yaml sets no restart policy today, so this should
# never trigger, but it catches that mode of masking a crash if one is ever
# added.
CURRENT_GW_ID=$(running_gateways)
if [ "$CURRENT_GW_ID" != "$GW1_NAME" ]; then
    echo "❌ the gateway container id changed from $GW1_NAME to $CURRENT_GW_ID after the zero-SGL connect -- it was recreated"
    run docker ps --format '{{.ID}}\t{{.Names}}\t{{.Status}}'
    exit 1
fi

state=$(docker inspect -f '{{.State.Status}}' "$GW1_NAME")
if [ "$state" != "running" ]; then
    echo "❌ gateway $GW1_NAME is in state '$state' after the zero-SGL connect, expected 'running'"
    diagnose_crash
    exit 1
fi

echo "ℹ️  waiting for the gateway to answer gRPC"
if ! wait_for_grpc; then
    echo "❌ gateway $GW1_NAME did not answer gRPC after the zero-SGL connect"
    diagnose_crash
    exit 1
fi
echo "✅ gateway $GW1_NAME is still running and answering gRPC"

if ! sudo nvme list-subsys | grep -q "$NQN"; then
    echo "❌ the earlier kernel-initiator connection to $NQN did not survive"
    run sudo nvme list-subsys
    exit 1
fi
echo "✅ the earlier kernel-initiator connection to $NQN is still alive"
