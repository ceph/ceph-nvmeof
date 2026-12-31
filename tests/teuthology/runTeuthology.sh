#!/usr/bin/env bash
# Usage: runTeuthology.sh <image-tag> <ceph-branch> <ceph-sha> <images-dir>
# Suite settings come from the environment (see .github/workflows/teuthology.yml);
# REGISTRY, MACHINE_TYPE and OVERRIDES from /etc/nvmeof-teuthology-ci.conf.
set -euo pipefail

TAG=$1 CEPH_BRANCH=$2 CEPH_SHA=$3 IMAGES_DIR=$4
. /etc/nvmeof-teuthology-ci.conf

[[ $TAG =~ ^[0-9a-f]{40}$ ]] || { echo "bad tag: $TAG"; exit 2; }
[[ $CEPH_BRANCH =~ ^[A-Za-z0-9._][A-Za-z0-9._/-]*$ ]] || { echo "bad ceph branch: $CEPH_BRANCH"; exit 2; }

if [ "$CEPH_SHA" = latest ]; then
    CEPH_SELECT="--newest 100"
elif [[ $CEPH_SHA =~ ^[0-9a-f]{40}$ ]]; then
    CEPH_SELECT="-S $CEPH_SHA"
else
    echo "bad ceph sha: $CEPH_SHA"; exit 2
fi

CEPH_REPO=https://github.com/ceph/ceph-ci.git
for b in $CEPH_STABLE_BRANCHES; do
    if [ "$CEPH_BRANCH" = "$b" ]; then
        CEPH_REPO=https://github.com/ceph/ceph.git
    fi
done

for name in nvmeof nvmeof-cli; do
    src=$(podman load -i "$IMAGES_DIR/$name.tar" | awk '/Loaded image/ {print $NF}')
    podman tag "$src" "$REGISTRY/$name:$TAG"
    podman push "$REGISTRY/$name:$TAG"
    podman rmi "$src" "$REGISTRY/$name:$TAG"
done

IMAGES_YAML=$(mktemp --suffix=.yaml)
trap 'rm -f "$IMAGES_YAML"' EXIT
cat > "$IMAGES_YAML" <<EOF
overrides:
  nvmeof:
    gw_image: $REGISTRY/nvmeof:$TAG
    gateway_config:
      cli_image: $REGISTRY/nvmeof-cli:$TAG
EOF

~/src/teuthology_main/virtualenv/bin/teuthology-suite -vv -s nvmeof -m "$MACHINE_TYPE" \
    -c "$CEPH_BRANCH" $CEPH_SELECT --ceph-repo "$CEPH_REPO" \
    --suite-repo "$SUITE_REPO" --suite-branch "$SUITE_BRANCH" \
    -p "$PRIORITY" --limit "$SUITE_LIMIT" --filter "$SUITE_FILTER" --kernel none \
    --wait "$OVERRIDES" "$IMAGES_YAML"
