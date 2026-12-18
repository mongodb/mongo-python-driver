#!/bin/bash
# The WAN wire-savings read for the compressed wire protocol
# (PYTHON-6301): create an EPHEMERAL Atlas cluster (the same scripts the
# faas/lambda tests use), run the perf script's Atlas branch against it
# with COMPRESSORS=zstd, and ALWAYS destroy the cluster — the failed
# runs must not leak deployments. The dev cluster behind ATLAS_SRV_REPL
# is read-only for these tests (its disk threshold blocked the write
# rows once already).
#
# Requires the AWS session for the secrets vault: the task's pre-block
# runs the assume-ec2-role function (${aws_test_secrets_role}) before
# this script.
#
# Knobs (the env): COMPRESSORS (default zstd), BENCH_FILTER (default
# "TestLargeDoc or TestFindManyAndEmptyCursor" — the write rows are the
# wire-savings target, the cursor rows are the read-side companion),
# MONGODB_VERSION (default 8.0), CLUSTER_PREFIX (default dbx-python-perf).
set -euo pipefail

SCRIPT_DIR=$(dirname "${BASH_SOURCE:-$0}")
SCRIPT_DIR="$(cd "$SCRIPT_DIR" > /dev/null 2>&1 && pwd)"
ROOT_DIR="$(dirname "$(dirname "$SCRIPT_DIR")")"
cd "$ROOT_DIR"

. "$SCRIPT_DIR/setup-dev-env.sh"

# Provision the perf environment (the venv, the data, test-env.sh) — the
# perf script's own provisioning would run inside it, but the cluster
# should exist by the time the (long) perf script starts.
bash "$SCRIPT_DIR/setup-tests.sh" perf "${SUITE:-sync}"
if [ -f "$SCRIPT_DIR/test-env.sh" ]; then
  . "$SCRIPT_DIR/test-env.sh"
fi

ATLAS_DIR="${DRIVERS_TOOLS}/.evergreen/atlas"

# Pull the drivers/atlas-qa secrets (the Atlas API keys) from the vault
# under the task's assumed AWS role. NO vault argument: the default IS
# drivers/atlas-qa (the setup script prepends "drivers/" itself — a
# "drivers/atlas-qa" argument doubles it).
bash "$ATLAS_DIR/setup-secrets.sh"
# shellcheck disable=SC1091
source "$ATLAS_DIR/secrets-export.sh"

export MONGODB_VERSION="${MONGODB_VERSION:-8.0}"
export CLUSTER_PREFIX="${CLUSTER_PREFIX:-dbx-python-perf}"

cleanup() {
  echo "=== Destroying the ephemeral Atlas cluster ==="
  bash "$ATLAS_DIR/teardown-atlas-cluster.sh" \
    || echo "WARNING: the cluster teardown failed - check the Atlas project for a leaked deployment"
}
trap cleanup EXIT

echo "=== Creating the ephemeral Atlas cluster ==="
bash "$ATLAS_DIR/setup-atlas-cluster.sh"

# The setup script appends the generated variables to its
# secrets-export.sh; re-source for MONGODB_URI and CLUSTER_NAME.
# shellcheck disable=SC1091
source "$ATLAS_DIR/secrets-export.sh"
echo "Cluster: $CLUSTER_NAME"

export DB_IP="$MONGODB_URI"
export COMPRESSORS="${COMPRESSORS:-zstd}"
export BENCH_FILTER="${BENCH_FILTER:-TestLargeDoc or TestFindManyAndEmptyCursor}"

echo "Benchmark knobs: COMPRESSORS=$COMPRESSORS BENCH_FILTER=$BENCH_FILTER"
bash .evergreen/scripts/native_stack_full_perf.sh
