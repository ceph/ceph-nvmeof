#!/bin/bash
#
# qos_fio_run
#
# Reproduces a field issue: a gateway with initiators connected using
# different IO queue counts and a very short nvme_core io_timeout, then a
# "bully" (4k qd32) and a "victim" (16k qd16) fio job hammering every
# connected device at once.
#
# The field issue needs two *distinct* NVMe hosts hitting the same
# QOS-limited namespaces concurrently, each with a different queue count. By
# default this test only has the GH runner itself as an initiator, connected
# with $NR_IO_QUEUES queues; set INITIATOR2_HOST (an ssh destination, e.g.
# "user@10.1.2.3" or an ssh-config alias) to recruit a second real machine as
# a second initiator over ssh, connected with $NR_IO_QUEUES2 queues. Both
# initiators run the identical bully+victim fio workload, against their own
# connected devices -- the queue count is the only thing that differs between
# them. With INITIATOR2_HOST unset the test runs exactly as before, entirely
# on this VM.
#
# Flow:
#   1. verify exactly one gateway is running and serving
#   2. create a subsystem with two auto-visible namespaces and set QOS limits
#   3. nvme disconnect-all, set io_timeout=5, connect every subsystem --
#      --nr-io-queues=$NR_IO_QUEUES here, --nr-io-queues=$NR_IO_QUEUES2 on
#      initiator2 if configured
#   4. sequential-write every namespace so RBD objects exist (a fresh thin
#      image completes reads locally and never reaches Ceph)
#   5. clear dmesg, launch 2 bully and 2 victim fio processes on every
#      initiator
#   6. soak, then check nvme list / fio liveness / dmesg on every initiator
#   7. killall -9 fio everywhere
#
# The test FAILS if dmesg grows any error/fail/timeout/block/disconnect line
# on any initiator after the connections were established.
#
# Start the environment with a single gateway before running this:
#     ./tests/ha/start_up.sh 1 && ./tests/ha/wait_gateways.sh 1
#
# Must run on a host with nvme-cli, docker, fio, and the nvme-tcp module loadable.
# If INITIATOR2_HOST is set, this host must already have passwordless ssh set
# up to it, and it must have the same tooling installed.
#
set -e

if [ -z "${QOS_TS_WRAPPED:-}" ]; then
    export QOS_TS_WRAPPED=1
    set +e              # never abort the wrapper, always report the real status
    set -o pipefail
    bash "$0" "$@" 2>&1 | while IFS= read -r line; do
        printf '%(%b%d %H:%M:%S)T - %s\n' -1 "$line"
    done
    exit "${PIPESTATUS[0]}"
fi

NQN="nqn.2016-06.io.spdk:cnode1"
DISCOVERY_NQN="nqn.2014-08.org.nvmexpress.discovery"
POOL="${RBD_POOL:-rbd}"
IMAGE1="qos_image1"
IMAGE2="qos_image2"
IMAGE_SIZE="${IMAGE_SIZE:-200MB}"
TRSVCID="${NVMEOF_IO_PORT:-4420}"

# QOS limit for this runner. Bandwidth limits are left unset.
QOS_RW_IOPS="${QOS_RW_IOPS:-150}"
IO_TIMEOUT="${IO_TIMEOUT:-5}"
NR_IO_QUEUES="${NR_IO_QUEUES:-3}"      # this VM's connections
NR_IO_QUEUES2="${NR_IO_QUEUES2:-1}"    # initiator2's connections, if configured
FIO_RUNTIME="${FIO_RUNTIME:-1800}"            # 30 minutes of IO 
FIO_PER_KIND="${FIO_PER_KIND:-2}"
FIO_SOAK="${FIO_SOAK:-$((FIO_RUNTIME - 60))}"
DMESG_FAIL_PATTERN="${DMESG_FAIL_PATTERN:-error|fail|timeout|block|disconnect}"
DMESG_IGNORE_PATTERN="${DMESG_IGNORE_PATTERN:-veth|br-[0-9a-f]+: port|entered (blocking|forwarding|disabled|listening) state|promiscuous mode}"

INITIATOR2_HOST="${INITIATOR2_HOST:-}"
INITIATOR2_SSH_OPTS="${INITIATOR2_SSH_OPTS:--o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10}"
RUNNER_ADDR="${RUNNER_ADDR:-$(hostname -I 2>/dev/null | awk '{print $1}')}"

ORIG_IO_TIMEOUT=$(cat /sys/module/nvme_core/parameters/io_timeout 2>/dev/null || echo 30)
ORIG_IO_TIMEOUT2=""
DMESG_DUMPED=""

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

ssh2_out() {
    sudo ssh $INITIATOR2_SSH_OPTS "$INITIATOR2_HOST" "$@"
}

run2() {
    echo "$BANNER"
    echo "[initiator2] $*"
    echo "$BANNER"
    ssh2_out "$@"
}

#
# Launch a command on initiator2 that must keep running after this ssh
# session closes (the fio soak jobs). nohup ignores the hangup signal and
# disown drops it from the remote shell's job table.
#
remote_bg() {
    local cmd="$1"
    echo "$BANNER"
    echo "[initiator2] $cmd &"
    echo "$BANNER"
    sudo ssh $INITIATOR2_SSH_OPTS "$INITIATOR2_HOST" "nohup $cmd </dev/null >/dev/null 2>&1 & disown"
}

NVME_LIST_DEVS_SNIPPET='for d in /dev/nvme*n*; do [ -b "$d" ] || continue; case "$d" in *c[0-9]*n[0-9]*) continue ;; esac; printf "%s\n" "$d"; done | sort'

list_nvme_blockdevs() {
    eval "$NVME_LIST_DEVS_SNIPPET"
}

#
# Names of the running nvmeof gateway containers (excludes cli / discovery).
#
running_gateways() {
    docker ps --format '{{.ID}}\t{{.Names}}' |
        awk '$2 ~ /nvmeof/ && $2 !~ /cli/ && $2 !~ /discovery/ {print $1}'
}

cleanup() {
    local rc=$?
    set +e

    section "Cleanup"
    run sudo killall -9 fio
    run sudo nvme disconnect-all
    echo "$BANNER"
    echo "echo $ORIG_IO_TIMEOUT > /sys/module/nvme_core/parameters/io_timeout"
    echo "$BANNER"
    echo "$ORIG_IO_TIMEOUT" | sudo tee /sys/module/nvme_core/parameters/io_timeout

    if [ -n "$INITIATOR2_HOST" ]; then
        run2 sudo killall -9 fio
        run2 sudo nvme disconnect-all
        run2 "echo ${ORIG_IO_TIMEOUT2:-30} | sudo tee /sys/module/nvme_core/parameters/io_timeout"
    fi

    if [ -z "$DMESG_DUMPED" ]; then
        section "dmesg -T (kernel log since the connections were established)"
        echo "$BANNER"
        echo "sudo dmesg -T"
        echo "$BANNER"
        sudo dmesg -T
        if [ -n "$INITIATOR2_HOST" ]; then
            run2 sudo dmesg -T
        fi
    fi

    if [ $rc -eq 0 ]; then
        echo "✅ qos_fio_run passed"
    else
        echo "❌ qos_fio_run failed with exit code $rc"
    fi
    exit $rc
}
trap cleanup EXIT

section "Discovering the gateway"
GW1_NAME=$(docker ps --format '{{.ID}}\t{{.Names}}' | grep -v discovery |
           awk '$2 ~ /nvmeof/ && $2 ~ /1/ {print $1}')
GW1_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$GW1_NAME")"
echo "ℹ️  gateway: container $GW1_NAME ip $GW1_IP"
run docker ps --format '{{.ID}}\t{{.Names}}\t{{.Status}}'

CLI1=(docker compose run --rm nvmeof-cli --server-address "$GW1_IP" --server-port 5500)
CLI1_JSON=(docker compose run --rm nvmeof-cli --server-address "$GW1_IP" --server-port 5500
           --output stdio --format json)

RUNNER_IO_PORT=""
if [ -n "$INITIATOR2_HOST" ]; then
    section "Checking initiator2 ($INITIATOR2_HOST)"

    RUNNER_IO_PORT=$(docker port "$GW1_NAME" "${TRSVCID}/tcp" | head -n1 | sed 's/.*://')
    if [ -z "$RUNNER_IO_PORT" ]; then
        echo "❌ could not find the published host port for the gateway's IO port ($TRSVCID/tcp)"
        exit 1
    fi
    echo "ℹ️  gateway $TRSVCID/tcp is published on this runner as $RUNNER_ADDR:$RUNNER_IO_PORT"

    if ! run2 true; then
        echo "❌ cannot reach initiator2 ($INITIATOR2_HOST) over ssh"
        exit 1
    fi
    run2 sudo modprobe nvme-tcp
    run2 nvme version
    run2 fio --version
    echo "✅ initiator2 is reachable and has the required tooling"
fi

section "Verifying exactly one gateway is running"

count=$(running_gateways | wc -l)
if [ "$count" -ne 1 ]; then
    echo "❌ expected exactly 1 running nvmeof gateway, found $count"
    echo "   this test must be started with: ./tests/ha/start_up.sh 1"
    run docker ps --format '{{.ID}}\t{{.Names}}\t{{.Status}}'
    exit 1
fi

state=$(docker inspect -f '{{.State.Status}}' "$GW1_NAME")
if [ "$state" != "running" ]; then
    echo "❌ gateway $GW1_NAME is in state '$state', expected 'running'"
    exit 1
fi

# A container that is up is not the same as a gateway that answers gRPC.
echo "ℹ️  waiting for the gateway to answer gRPC"
gw_ready=""
for _ in $(seq 30); do
    # each attempt also spends a second or two starting the cli container
    if "${CLI1[@]}" subsystem list > /dev/null 2>&1; then
        gw_ready=1
        break
    fi
    sleep 2
    printf .
done
echo
if [ -z "$gw_ready" ]; then
    echo "❌ gateway $GW1_NAME did not answer gRPC"
    run docker logs --tail 50 "$GW1_NAME"
    exit 1
fi
echo "✅ exactly one gateway ($GW1_NAME) is running and answering gRPC"

run "${CLI1[@]}" gateway info

section "Setup: subsystem, namespaces, listener and host"

run "${CLI1[@]}" subsystem add --subsystem "$NQN" --no-group-append

run "${CLI1[@]}" namespace add --subsystem "$NQN" --rbd-pool "$POOL" \
    --rbd-image "$IMAGE1" --size "$IMAGE_SIZE" --rbd-create-image \
    --load-balancing-group 1

run "${CLI1[@]}" namespace add --subsystem "$NQN" --rbd-pool "$POOL" \
    --rbd-image "$IMAGE2" --size "$IMAGE_SIZE" --rbd-create-image \
    --load-balancing-group 1

run "${CLI1[@]}" listener add --subsystem "$NQN" --host-name "$GW1_NAME" \
    --traddr "$GW1_IP" --trsvcid "$TRSVCID"

run "${CLI1[@]}" host add --subsystem "$NQN" --host-nqn "*"

#
# QOS - read/write IOPS only, applied to both namespaces.
#
section "Applying QOS limits (rw-ios/s=$QOS_RW_IOPS)"

for nsid in 1 2; do
    run "${CLI1[@]}" namespace set_qos --subsystem "$NQN" --nsid "$nsid" \
        --rw-ios-per-second "$QOS_RW_IOPS"
done

section "Gateway configuration"

run "${CLI1[@]}" gateway info
run "${CLI1[@]}" subsystem list
run "${CLI1[@]}" namespace list --subsystem "$NQN"
run "${CLI1[@]}" listener list --subsystem "$NQN"
run "${CLI1[@]}" host list --subsystem "$NQN"

#
# Initiator side.
#
section "Preparing the initiators"

run sudo modprobe nvme-tcp
run sudo nvme disconnect-all

echo "$BANNER"
echo "echo $IO_TIMEOUT > /sys/module/nvme_core/parameters/io_timeout"
echo "$BANNER"
echo "$IO_TIMEOUT" | sudo tee /sys/module/nvme_core/parameters/io_timeout
echo "ℹprevious io_timeout was $ORIG_IO_TIMEOUT"

if [ -n "$INITIATOR2_HOST" ]; then
    ORIG_IO_TIMEOUT2=$(ssh2_out "cat /sys/module/nvme_core/parameters/io_timeout" 2>/dev/null || echo 30)
    run2 sudo nvme disconnect-all
    run2 "echo $IO_TIMEOUT | sudo tee /sys/module/nvme_core/parameters/io_timeout"
    echo "ℹ️  initiator2 previous io_timeout was $ORIG_IO_TIMEOUT2"
fi

section "Connecting every subsystem with --nr-io-queues=$NR_IO_QUEUES"

echo "$BANNER"
echo "${CLI1_JSON[*]} subsystem list | jq -r '.subsystems[].nqn'"
echo "$BANNER"
SUBSYSTEMS=$("${CLI1_JSON[@]}" subsystem list | jq -r '.subsystems[].nqn' |
             grep -v "^${DISCOVERY_NQN}$" || true)
if [ -z "$SUBSYSTEMS" ]; then
    echo "❌ no subsystems reported by the gateway"
    exit 1
fi
echo "subsystems to connect:"
echo "$SUBSYSTEMS"

for nqn in $SUBSYSTEMS; do
    run sudo nvme connect -t tcp -a "$GW1_IP" -s "$TRSVCID" -n "$nqn" \
        --nr-io-queues="$NR_IO_QUEUES"
done

if [ -n "$INITIATOR2_HOST" ]; then
    section "initiator2: connecting every subsystem with --nr-io-queues=$NR_IO_QUEUES2"
    for nqn in $SUBSYSTEMS; do
        run2 "sudo nvme connect -t tcp -a $RUNNER_ADDR -s $RUNNER_IO_PORT -n $nqn --nr-io-queues=$NR_IO_QUEUES2"
    done
fi

echo "waiting for namespace block devices to appear"
for _ in $(seq 30); do
    mapfile -t DEVICES < <(list_nvme_blockdevs)
    [ "${#DEVICES[@]}" -eq 2 ] && break
    sleep 1
    printf .
done
echo

mapfile -t DEVICES < <(list_nvme_blockdevs)
if [ "${#DEVICES[@]}" -ne 2 ]; then
    echo "❌ expected 2 namespace block devices after connecting, found ${#DEVICES[@]}"
    run sudo nvme list-subsys
    exit 1
fi
echo "✅ connected devices: ${DEVICES[*]}"

run sudo nvme list
run sudo nvme list-subsys

ndev=${#DEVICES[@]}

REMOTE_DEVICES=()
if [ -n "$INITIATOR2_HOST" ]; then
    echo "waiting for initiator2 namespace block devices to appear"
    for _ in $(seq 30); do
        n=$(ssh2_out "$NVME_LIST_DEVS_SNIPPET" | wc -l)
        [ "${n:-0}" -eq 2 ] && break
        sleep 1
        printf .
    done
    echo

    mapfile -t REMOTE_DEVICES < <(ssh2_out "$NVME_LIST_DEVS_SNIPPET")
    if [ "${#REMOTE_DEVICES[@]}" -ne 2 ]; then
        echo "❌ expected 2 namespace block devices on initiator2, found ${#REMOTE_DEVICES[@]}"
        run2 sudo nvme list-subsys
        exit 1
    fi
    echo "✅ initiator2 connected devices: ${REMOTE_DEVICES[*]}"
    run2 sudo nvme list
    run2 sudo nvme list-subsys
fi
rdev=${#REMOTE_DEVICES[@]}

section "Filling each namespace so later reads reach the RBDs"

idx=0
for dev in "${DEVICES[@]}"; do
    idx=$((idx + 1))
    echo "$BANNER"
    echo "sudo fio --name=fill${idx} --filename=${dev} --ioengine=libaio --direct=1 --rw=write --bs=1M --iodepth=16 --size=100% --buffer_pattern=0x55"
    echo "$BANNER"
    if ! sudo fio --name="fill${idx}" --filename="$dev" --ioengine=libaio --direct=1 \
        --rw=write --bs=1M --iodepth=16 --size=100% --buffer_pattern=0x55; then
        echo "❌ sequential fill failed; later reads would not reach the RBD objects"
        exit 1
    fi
done
echo "✅ filled ${#DEVICES[@]} namespace(s); RBD objects now exist for read IO"

if [ -n "$INITIATOR2_HOST" ]; then
    idx=0
    for dev in "${REMOTE_DEVICES[@]}"; do
        idx=$((idx + 1))
        if ! run2 "sudo fio --name=fill2_${idx} --filename=${dev} --ioengine=libaio --direct=1 --rw=write --bs=1M --iodepth=16 --size=100% --buffer_pattern=0x55"; then
            echo "❌ sequential fill failed on initiator2; later reads would not reach the RBD objects"
            exit 1
        fi
    done
    echo "✅ filled ${#REMOTE_DEVICES[@]} namespace(s) on initiator2"
fi

#
# Clear the kernel ring buffer so the post-run scan only sees messages
# produced while fio was running. Each initiator has its own kernel, so
# clear dmesg on every one of them.
#
section "Clearing dmesg now that all connections are established"
run sudo dmesg -C
run sudo dmesg -T
if [ -n "$INITIATOR2_HOST" ]; then
    run2 sudo dmesg -C
    run2 sudo dmesg -T
fi

EXPECTED_FIO_LOCAL=$((FIO_PER_KIND * 2))
EXPECTED_FIO_REMOTE=0
if [ -n "$INITIATOR2_HOST" ]; then
    EXPECTED_FIO_REMOTE=$((FIO_PER_KIND * 2))
    section "Launching fio: ${FIO_PER_KIND} bullies + ${FIO_PER_KIND} victims here, and the same on initiator2"
else
    section "Launching fio: ${FIO_PER_KIND} bullies + ${FIO_PER_KIND} victims across ${#DEVICES[@]} device(s)"
fi
EXPECTED_FIO=$((EXPECTED_FIO_LOCAL + EXPECTED_FIO_REMOTE))

start_fio_jobs() {
    local kind="$1" bs="$2" iodepth="$3"
    local idx dev
    for idx in $(seq 1 "$FIO_PER_KIND"); do
        dev="${DEVICES[$(( (idx - 1) % ndev ))]}"
        echo "$BANNER"
        echo "nohup sudo fio --thread --name=${kind}${idx} --filename=${dev} --ioengine=libaio --direct=1 --rw=read --bs=${bs} --iodepth=${iodepth} --numjobs=1 --time_based --runtime=${FIO_RUNTIME} >/dev/null 2>&1 &"
        echo "$BANNER"
        # --thread keeps this job inside one process. Without it fio forks a
        # second process with the same command line.
        nohup sudo fio --thread --name="${kind}${idx}" --filename="$dev" --ioengine=libaio --direct=1 \
            --rw=read --bs="$bs" --iodepth="$iodepth" --numjobs=1 \
            --time_based --runtime="$FIO_RUNTIME" >/dev/null 2>&1 &
    done
}

start_remote_fio_jobs() {
    local kind="$1" bs="$2" iodepth="$3"
    local idx dev
    for idx in $(seq 1 "$FIO_PER_KIND"); do
        dev="${REMOTE_DEVICES[$(( (idx - 1) % rdev ))]}"
        # --thread keeps this job inside one process (see start_fio_jobs).
        remote_bg "sudo fio --thread --name=${kind}${idx} --filename=${dev} --ioengine=libaio --direct=1 --rw=read --bs=${bs} --iodepth=${iodepth} --numjobs=1 --time_based --runtime=${FIO_RUNTIME}"
    done
}

sudo killall -9 fio >/dev/null 2>&1 || true
[ -n "$INITIATOR2_HOST" ] && { run2 "sudo killall -9 fio" || true; }

start_fio_jobs bully 4k 32
start_fio_jobs victim 16k 16
if [ -n "$INITIATOR2_HOST" ]; then
    start_remote_fio_jobs bully 4k 32
    start_remote_fio_jobs victim 16k 16
fi

echo "ℹ️  waiting for exactly $EXPECTED_FIO fio processes (local=$EXPECTED_FIO_LOCAL remote=$EXPECTED_FIO_REMOTE)"
ready=""
for _ in $(seq 12); do
    fio_now=$(pgrep -c -x fio || true)
    fio_now=${fio_now:-0}
    remote_fio_now=0
    if [ -n "$INITIATOR2_HOST" ]; then
        remote_fio_now=$(ssh2_out "pgrep -c -x fio" || true)
        remote_fio_now=${remote_fio_now:-0}
    fi
    total=$((fio_now + remote_fio_now))
    if [ "$total" -eq "$EXPECTED_FIO" ]; then
        ready=1
        break
    fi
    if [ "$total" -gt "$EXPECTED_FIO" ]; then
        echo "❌ $total fio processes started (local=$fio_now remote=$remote_fio_now); expected exactly $EXPECTED_FIO"
        pgrep -ax fio || true
        [ -n "$INITIATOR2_HOST" ] && run2 "pgrep -ax fio"
        exit 1
    fi
    sleep 5
done
if [ -z "$ready" ]; then
    echo "❌ fio did not start"
    pgrep -ax fio || true
    [ -n "$INITIATOR2_HOST" ] && run2 "pgrep -ax fio"
    exit 1
fi
echo "ℹ️  exactly $EXPECTED_FIO fio processes are running (runtime ${FIO_RUNTIME}s)"
echo "ℹ️  soaking for ${FIO_SOAK}s before checking"

soaked=0
while [ "$soaked" -lt "$FIO_SOAK" ]; do
    sleep 30
    soaked=$((soaked + 30))
    echo "ℹ️  soaking... ${soaked}/${FIO_SOAK}s elapsed"
done

#
# Post-soak checks, run while fio is still going.
#
section "Post-soak checks"

run sudo nvme list
echo "$BANNER"
echo "nvme list | wc -l"
echo "$BANNER"
sudo nvme list | wc -l

echo "$BANNER"
echo "pgrep -ax fio"
echo "$BANNER"
pgrep -ax fio || true

echo "$BANNER"
echo "pgrep -c -x fio"
echo "$BANNER"
pgrep -c -x fio || true

# Count only processes named fio. The expected jobs must still be the only
# ones, on every initiator.
fio_now=$(pgrep -c -x fio || true)
fio_now=${fio_now:-0}
remote_fio_now=0
if [ -n "$INITIATOR2_HOST" ]; then
    run2 sudo nvme list
    remote_fio_now=$(ssh2_out "pgrep -c -x fio" || true)
    remote_fio_now=${remote_fio_now:-0}
    run2 "pgrep -ax fio" || true
fi
total_fio=$((fio_now + remote_fio_now))
if [ "$total_fio" -ne "$EXPECTED_FIO" ]; then
    echo "❌ $total_fio fio processes (local=$fio_now remote=$remote_fio_now); expected exactly $EXPECTED_FIO"
    FIO_DEAD=1
else
    echo "ℹ️  exactly $total_fio fio processes still running (local=$fio_now remote=$remote_fio_now)"
    FIO_DEAD=0
fi

section "dmesg -T (kernel log since the connections were established)"
echo "$BANNER"
echo "sudo dmesg -T"
echo "$BANNER"
sudo dmesg -T
if [ -n "$INITIATOR2_HOST" ]; then
    run2 sudo dmesg -T
fi
DMESG_DUMPED=1

#
# Verdict.
#
section "Verdict"

FAILURES=$(sudo dmesg -T |
           grep -iE "$DMESG_FAIL_PATTERN" |
           grep -viE "$DMESG_IGNORE_PATTERN" || true)

if [ -n "$INITIATOR2_HOST" ]; then
    REMOTE_FAILURES=$(ssh2_out sudo dmesg -T |
                       grep -iE "$DMESG_FAIL_PATTERN" |
                       grep -viE "$DMESG_IGNORE_PATTERN" || true)
    if [ -n "$REMOTE_FAILURES" ]; then
        FAILURES="${FAILURES}
${REMOTE_FAILURES}"
    fi
fi

if [ -n "$FAILURES" ]; then
    echo "❌ dmesg reported failures after the connections were established:"
    echo "$BANNER"
    echo "$FAILURES"
    echo "$BANNER"
    echo "   (matched /$DMESG_FAIL_PATTERN/i, ignoring /$DMESG_IGNORE_PATTERN/i)"
    exit 1
fi
echo "✅ dmesg is clean - no error/fail/timeout/block/disconnect lines"

if [ "$FIO_DEAD" -ne 0 ]; then
    echo "❌ expected exactly $EXPECTED_FIO fio processes when the soak ended"
    exit 1
fi
echo "✅ exactly $EXPECTED_FIO fio processes are still running"
