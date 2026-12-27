set -xe
. "${GITHUB_WORKSPACE:-.}/tests/ha/ana_polling.sh"
nqn=nqn.2016-06.io.spdk:cnode1

#
# Active/Active variant of state_transitions.sh. Started by
# start_up_state_transitions_a_a.sh (the monitor's default Active/Active mode).
#
# In Active/Passive every gateway is optimized only for the ANA group it owns,
# and a failover moves the failed gateway's group to the survivor. In
# Active/Active every gateway has exactly one Active group and it is the same
# group on all the gateways ("nvme-gw show": 1: Active, 2: Standby), so
# stopping a gateway does not change what the survivor reports.
#
ACTIVE_GROUP=1

# GW name by index
gw_name() {
  i=$1
  docker ps --all --format '{{.ID}}\t{{.Names}}' | awk '$2 ~ /nvmeof/ && $2 ~ /'$i'/ {print $1}'
}

# verify that the only optimized ANA group is ACTIVE_GROUP
verify_active_group() {
    group=$1
    if [ "$group" = "$ACTIVE_GROUP" ]; then
        echo "Verified: the optimized ANA group is $group"
    else
        echo "Invalid optimized ANA group: '$group', expected $ACTIVE_GROUP"
        exit 1
    fi
}

#
# MAIN
#
GW1_NAME=$(gw_name 1)
GW2_NAME=$(gw_name 2)

#
# Step 1 both gateways are optimized for the same single ANA group
#
GW1_OPTIMIZED=$(expect_optimized "$GW1_NAME" 1 "$nqn" "$GW2_NAME")
verify_active_group "$GW1_OPTIMIZED"

GW2_OPTIMIZED=$(expect_optimized "$GW2_NAME" 1 "$nqn" "$GW1_NAME")
verify_active_group "$GW2_OPTIMIZED"

#
# Step 2 failover - the surviving gateway keeps the same optimized group
#
echo "Stop gw $GW2_NAME"
docker stop $GW2_NAME

docker ps

GW1_FAILOVER_OPTIMIZED=$(expect_optimized "$GW1_NAME" 1 "$nqn")
verify_active_group "$GW1_FAILOVER_OPTIMIZED"

#
# Step 3 failback - both gateways are optimized for the same group again
#
echo "Start gw $GW2_NAME"
docker start $GW2_NAME

docker ps

GW1_OPTIMIZED=$(expect_optimized "$GW1_NAME" 1 "$nqn" "$GW2_NAME")
verify_active_group "$GW1_OPTIMIZED"

GW2_OPTIMIZED=$(expect_optimized "$GW2_NAME" 1 "$nqn" "$GW1_NAME")
verify_active_group "$GW2_OPTIMIZED"
