#!/bin/sh

set -ex

# Check if GITHUB_WORKSPACE is defined
if [ -n "$GITHUB_WORKSPACE" ]; then
    test_dir="$GITHUB_WORKSPACE/tests/ha"
else
    test_dir=$(dirname $0)
fi

# Active/Active is the monitor default: tell start_up.sh not to change the
# HA mode (it sets legacy Active/Passive otherwise).
export KEEP_DEFAULT_HA_MODE=1
$test_dir/start_up.sh
