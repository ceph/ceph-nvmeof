#!/bin/bash

BUSY_FILE='/home/cephnvme/busyServer.txt'
ACTION_URL="${ACTION_URL:-${1:-}}"
# Must match clusterBuildTestsRun.sh defaults / overrides.
ATOM_ENV="${ATOM_ENV:-m7_rocky10}"
ATOM_ARTIFACT_DIR="multiIBMCloudServers_${ATOM_ENV}"

owns_busy_file() {
    local busy_file=$1
    local action_url=$2

    [ -n "$action_url" ] || return 1
    [ -f "$busy_file" ] || return 1
    grep -qxF "$action_url" "$busy_file"
}

process_artifacts() {
    local artifact_dir=$1
    local backup_dir=$2
    local tar_file=$3
    local busy_file=$4

    sudo rm -rf "${artifact_dir:?}"/*
    sudo ls -lta "$artifact_dir"

    sudo rm -rf "$tar_file"
    sudo ls -lta "$(dirname "$artifact_dir")"
    sudo cp -r "$backup_dir" "$artifact_dir"
    sudo ls -lta "$artifact_dir"

    sudo tar -czf "$tar_file" -C "$artifact_dir" .
    sudo ls -lta "$artifact_dir"
    sudo ls -lta "$(dirname "$artifact_dir")"
    sudo chmod +rx "$tar_file"
    sudo rm -rf "$busy_file"
}

if owns_busy_file "$BUSY_FILE" "$ACTION_URL"; then
    process_artifacts \
        "/home/cephnvme/artifact_m7" \
        "/root/.ssh/atom_backup/artifact/${ATOM_ARTIFACT_DIR}" \
        "/home/cephnvme/artifact_m7.tar.gz" \
        "$BUSY_FILE"
else
    echo "Skipping artifact cleanup and busy file removal;" \
         "busyServer.txt is not owned by this job (ACTION_URL=${ACTION_URL:-unset})"
fi
