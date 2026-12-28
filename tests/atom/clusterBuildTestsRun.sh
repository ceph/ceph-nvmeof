#!/bin/bash

# if a command fails (returns a non-zero exit code), terminate immediately
# the exit code will be the same as the exit code of the failed command.
# see https://github.com/ceph/ceph-nvmeof/actions/runs/11928539421/job/33246031083
set -e
set -o pipefail

ceph_repo_arch() {
    case "$(uname -m)" in
        amd64|x86_64) echo x86_64 ;;
        aarch64|arm64) echo arm64 ;;
        *) uname -m ;;
    esac
}

quay_ceph_ci_tag_exists() {
    local sha="$1" n
    n=$(curl -sS --max-time 15 \
        "https://quay.ceph.io/api/v1/repository/ceph-ci/ceph/tag/?specificTag=${sha}&onlyActiveTags=true" \
        | jq -r '.tags | length')
    [ -n "$n" ] && [ "$n" != "0" ] && [ "$n" != "null" ]
}

quay_ceph_release_tag_exists() {
    local tag="$1" n
    n=$(curl -sS --max-time 15 \
        "https://quay.io/api/v1/repository/ceph/ceph/tag/?specificTag=${tag}&onlyActiveTags=true" \
        | jq -r '.tags | length')
    [ -n "$n" ] && [ "$n" != "0" ] && [ "$n" != "null" ]
}

# Newest ready Shaman SHA for distro that still exists on quay.ceph.io.
# Prints the SHA to stdout, or nothing if none of the candidates have a tag.
sha_from_shaman_distro() {
    local branch="$1" distro="$2" arch url json sha
    arch=$(ceph_repo_arch)
    url="https://shaman.ceph.com/api/search/?status=ready&project=ceph&ref=${branch}&flavor=default&distros=${distro}/${arch}"
    echo "  Shaman ${distro}/${arch}: $url" >&2
    json=$(curl -fsS "$url")
    if ! printf '%s' "$json" | jq -e 'type == "array" and length > 0' >/dev/null 2>&1; then
        echo "  no ready ${distro} repo for branch=${branch}" >&2
        return 1
    fi
    while IFS= read -r sha; do
        [ -n "$sha" ] && [ "$sha" != "null" ] || continue
        echo "  checking quay.ceph.io/ceph-ci/ceph:${sha} (${distro})" >&2
        if quay_ceph_ci_tag_exists "$sha"; then
            echo "  using ${sha} (${distro}, tag exists on quay)" >&2
            printf '%s' "$sha"
            return 0
        fi
        echo "  skip ${sha} (no quay tag)" >&2
    done < <(printf '%s' "$json" | jq -r 'sort_by(.modified) | reverse | .[].sha1')
    return 1
}

# Map CLUSTER_NODES_OS to the shaman distro used for CEPH_SHA=latest.
# Inventory groups are multiIBMCloudServers_${ATOM_ENV} (e.g. m7_centos9 / m7_rocky10).
shaman_distro_for_os() {
    case "$1" in
        CentOS9)  echo "centos/9" ;;
        CentOS10) echo "centos/10" ;;
        ROCKY10)  echo "rocky/10" ;;
        *)
            echo "ERROR: unsupported CLUSTER_NODES_OS=$1 (expected CentOS9, CentOS10, or ROCKY10)" >&2
            return 1
            ;;
    esac
}

# SHA must have a ready shaman repo for the selected cluster OS and a quay.ceph.io tag.
resolve_ceph_sha() {
    local branch="$1" ref="$2" sha tag distro
    distro=$(shaman_distro_for_os "$CLUSTER_NODES_OS") || exit 1
    if [ "$ref" != "latest" ]; then
        # Release tag (e.g. "20.2.1" or "v20.2.1"): these live on quay.io/ceph/ceph,
        # never on quay.ceph.io/ceph-ci/ceph, so checking quay_ceph_ci_tag_exists would
        # always miss and silently fall back to a "latest" build instead of the
        # release the caller explicitly asked for. Validate against the release repo
        # and fail loudly rather than substituting a different build.
        if echo "$ref" | grep -qE '^[vV]?[0-9]+\.[0-9]+\.[0-9]+$'; then
            tag="v$(echo "$ref" | sed 's/^[vV]//')"
            if quay_ceph_release_tag_exists "$tag"; then
                printf '%s' "$tag"
                return
            fi
            echo "ERROR: CEPH_SHA=${ref} is a release tag but ${tag} was not found on quay.io/ceph/ceph" >&2
            exit 1
        fi
        if quay_ceph_ci_tag_exists "$ref"; then
            printf '%s' "$ref"
            return
        fi
        echo "ERROR: CEPH_SHA=${ref} was not found on quay.ceph.io/ceph-ci/ceph" >&2
        exit 1
    fi
    echo "Resolving CEPH_SHA=latest from shaman ${distro} (must exist on quay)" >&2
    sha=$(sha_from_shaman_distro "$branch" "$distro" || true)
    if [ -n "$sha" ]; then
        printf '%s' "$sha"
        return
    fi
    echo "ERROR: no ${distro} SHA for branch=${branch} has a quay.ceph.io/ceph-ci/ceph tag" >&2
    exit 1
}

if [ -f .env ]; then
    set -a
    # shellcheck disable=SC1091
    . .env
    set +a
fi

VERSION="${1:-${NVMEOF_VERSION:-}}"
CEPH_BRANCH="${2:-${CEPH_BRANCH:-}}"
CEPH_SHA_ARG="${3:-${CEPH_SHA:-latest}}"
ACTION_URL="${4:-}"

# m7 inventory was split into OS-specific groups. This branch defaults to
# centos9; for rocky10 set ATOM_ENV=m7_rocky10 CLUSTER_NODES_OS=ROCKY10.
ATOM_ENV="${ATOM_ENV:-m7_centos9}"
CLUSTER_NODES_OS="${CLUSTER_NODES_OS:-CentOS9}"
ATOM_ARTIFACT_DIR="multiIBMCloudServers_${ATOM_ENV}"

if [ -z "$CEPH_BRANCH" ]; then
    echo "ERROR: CEPH_BRANCH is empty (pass \$2 or set CEPH_BRANCH in .env)"
    exit 1
fi

CEPH_SHA=$(resolve_ceph_sha "$CEPH_BRANCH" "$CEPH_SHA_ARG")
if [ -z "$CEPH_SHA" ]; then
    echo "ERROR: CEPH_SHA is empty (arg was '${CEPH_SHA_ARG}')"
    exit 1
fi

BUSY_FILE='/home/cephnvme/busyServer.txt'
ATOM_IMAGE_FILE='/home/cephnvme/ghAtomImage.txt'

if [ ! -r "$ATOM_IMAGE_FILE" ]; then
    echo "ERROR: $ATOM_IMAGE_FILE is missing or not readable on this runner."
    echo "       It must hold the atom test framework image, for example:"
    echo "       echo 'quay.io/<namespace>/nvmeof_atom:latest_gh' > $ATOM_IMAGE_FILE"
    exit 1
fi
ATOM_IMAGE=$(tr -d '[:space:]' < "$ATOM_IMAGE_FILE")
if [ -z "$ATOM_IMAGE" ]; then
    echo "ERROR: $ATOM_IMAGE_FILE is empty, it must hold an atom container image reference."
    exit 1
fi

echo "CEPH_SHA found is: $CEPH_SHA"
echo "ATOM_IMAGE is: $ATOM_IMAGE"
echo "ATOM_ENV is: $ATOM_ENV"
echo "CLUSTER_NODES_OS is: $CLUSTER_NODES_OS"
echo "ATOM_ARTIFACT_DIR is: $ATOM_ARTIFACT_DIR"
# Choose the Ceph image based on the CEPH_SHA format:
# - release tag ("20.2.2" or "v20.2.1") -> official quay.io/ceph/ceph, tag always prefixed with "v"
# - otherwise ("latest"-resolved or raw commit SHA) -> ceph-ci build image
if echo "$CEPH_SHA" | grep -qE '^[vV]?[0-9]+\.[0-9]+\.[0-9]+$'; then
    CEPH_IMG="quay.io/ceph/ceph:v$(echo "$CEPH_SHA" | sed 's/^[vV]//')"
else
    CEPH_IMG="quay.ceph.io/ceph-ci/ceph:$CEPH_SHA"
fi
echo "CEPH_IMG to be used is: $CEPH_IMG"

check_cluster_busy() {
    local busy_file=$1
    local action_url=$2

    while true; do
        if [ -f "$busy_file" ]; then
            echo "The server is busy with another GitHub Action job, please wait..."
            sleep 90
        else
            echo "The server is available for use!"
            echo "$action_url" > "$busy_file"
            chmod +rx "$busy_file"
            break
        fi
    done
}

hostname
check_cluster_busy "$BUSY_FILE" "$ACTION_URL"
sudo mkdir -p "/root/.ssh/atom_backup/artifact/${ATOM_ARTIFACT_DIR}"
sudo rm -rf "/root/.ssh/atom_backup/artifact/${ATOM_ARTIFACT_DIR}"/*
sudo ls -lta "/root/.ssh/atom_backup/artifact/${ATOM_ARTIFACT_DIR}"

for i in 1 2 3; do
    echo "Attempt $i to pull $ATOM_IMAGE..."
    sudo docker pull "$ATOM_IMAGE" && break
    if [ "$i" = 3 ]; then
        echo "ERROR: failed to pull $ATOM_IMAGE after 3 attempts"
        exit 1
    fi
    echo "Pull failed. Retrying in $((i * 10))s..."
    sleep $((i * 10))
done

ATOM_IMAGE_DIGEST=$(sudo docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{end}}' "$ATOM_IMAGE" 2>/dev/null || true)
echo "Atom image in use: $ATOM_IMAGE (digest: ${ATOM_IMAGE_DIGEST:-unknown})"

set -x
# Create a temporary file to capture output and exit status
TEMP_OUTPUT="/tmp/docker_output_$$"
sudo docker run \
    -v /etc/localtime:/etc/localtime:ro \
    -v /root/.ssh:/root/.ssh \
    -e PYTHONUNBUFFERED=1 \
    -e CLUSTER_NODES_OS="$CLUSTER_NODES_OS" \
    "$ATOM_IMAGE" \
    bash -c "python3 atom_main.py \
    --project=nvmeof \
    --ceph-img="$CEPH_IMG" \
    --ceph-branch="$CEPH_BRANCH" \
    --gw-img=quay.io/ceph/nvmeof:"$VERSION" \
    --cli-img=quay.io/ceph/nvmeof-cli:"$VERSION" \
    --container-runtime docker \
    --initiators=1 \
    --gw-group-num=1 \
    --gw-num=2 \
    --gw-to-stop-num=1 \
    --subsystem-num=2 \
    --ns-num=4 \
    --subsystem-max-ns-num=2048 \
    --failover-num=2 \
    --failover-num-after-upgrade=2 \
    --rbd-size=200M \
    --seed=0 \
    --vhosts=4 \
    --fio-devices-num=1 \
    --lb-timeout=20 \
    --config-dbg-mon=10 \
    --config-dbg-ms=0 \
    --nvmeof-daemon-stop \
    --nvmeof-systemctl-stop \
    --mon-client-kill \
    --nvmeof-daemon-remove \
    --redeploy-gws \
    --github-action-deployment \
    --mtls \
    --journalctl-to-console \
    --dont-power-off-cloud-vms \
    --skip-lb-group-change-test \
    --skip-gw-failover-latency-test \
    --skip-get-subsystems-latency-test \
    --skip-block-list-test \
    --skip-reservations-basic-test \
    --skip-cross-namespace-copy-test \
    --skip-controller-get-io-statistics-test \
    --skip-kmip-ns-encryption-test \
    --ibm-cloud-key=nokey \
    --github-nvmeof-token=nokey \
    --check-vms-stage \
    --ceph-deploy-stage \
    --nvmeof-setup-stage \
    --initiator-setup-stage \
    --nvmeof-tests-stage \
    --teardown-stage \
    --env=${ATOM_ENV}; exit \$?" 2>&1 | tee "$TEMP_OUTPUT"
DOCKER_EXIT_STATUS=$?

# Read the output from the temporary file
DOCKER_OUTPUT=$(cat "$TEMP_OUTPUT")
rm -f "$TEMP_OUTPUT"

set +x

# Check for test failures even if Docker exit status is 0
if [ $DOCKER_EXIT_STATUS -eq 0 ]; then
    echo "Atom docker run completed successfully"
    # Additional check: look for pytest failure indicators in the captured output
    # Check if any test failed based on common pytest failure patterns
    echo "DEBUG: Checking for test failure patterns..."
    if echo "$DOCKER_OUTPUT" | grep -E "(failed.*passed|FAILED.*test|_pytest\.outcomes\.Exit.*failure)" > /dev/null; then
        echo "Tests failed despite successful Docker run - forcing failure"
        echo "DEBUG: Found failure patterns in output"
        exit 1
    else
        echo "DEBUG: No failure patterns found in output"
        echo "DEBUG: Docker exit status was 0, considering this a success"
    fi
else
    echo "Atom docker run failed with exit code: $DOCKER_EXIT_STATUS"
    exit $DOCKER_EXIT_STATUS
fi
