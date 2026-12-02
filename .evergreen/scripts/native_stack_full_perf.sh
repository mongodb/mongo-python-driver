#!/bin/bash
# Full-length performance runs for the PYTHON-6301 native Rust stack.
#
# Runs both performance suites (sync and async) for both arms — the
# current driver and the native Rust stack — in swapped order (base,
# native, native, base), merges each swapped-order pair to the
# per-benchmark mean (cancelling thermal drift over the window), and
# prints the comparison tables.
#
# Requires the MongoDB server started (the perf tests' setUpClass
# connects); the Evergreen task runs `run server` first. Locally:
#   TOPOLOGY=replica_set MONGODB_VERSION=8.0 just run-server
#
# The FFI source comes from the fork branch below. Override at patch time
# with -v FFI_REPO=... -v FFI_BRANCH=... if the branch moves.
set -euo pipefail

FFI_REPO="${FFI_REPO:-https://github.com/blink1073/mongo-rust-driver.git}"
FFI_BRANCH="${FFI_BRANCH:-ffi-python-6301}"

SCRIPT_DIR=$(dirname "${BASH_SOURCE:-$0}")
SCRIPT_DIR="$(cd "$SCRIPT_DIR" > /dev/null 2>&1 && pwd)"
ROOT_DIR="$(dirname "$(dirname "$SCRIPT_DIR")")"
cd "$ROOT_DIR"

# Source (not execute) so the exports apply: this puts the pinned uv
# (required-version in pyproject.toml) first on PATH and ensures it is
# installed. Sources env.sh/test-env.sh and runs install-dependencies.sh
# (idempotent; 'setup system' already ran it).
. "$SCRIPT_DIR/setup-dev-env.sh"

# Provision the perf environment: venv, benchmark data, test-env.sh.
bash "$SCRIPT_DIR/setup-tests.sh" perf sync

# Source the env written by setup_tests.py (TEST_PATH, UV_ARGS, ...).
if [ -f "$SCRIPT_DIR/test-env.sh" ]; then
  . "$SCRIPT_DIR/test-env.sh"
fi

# Ensure a Rust toolchain. Evergreen sets CARGO_HOME to
# $DRIVERS_TOOLS/.cargo (via env.sh from configure-env.sh); rustup defaults
# to $HOME/.cargo elsewhere — source the env from wherever it installed so
# cargo is on PATH.
if ! command -v cargo > /dev/null 2>&1; then
  echo "Installing Rust toolchain..."
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
fi
_cargo_env="${CARGO_HOME:-$HOME/.cargo}/env"
if [ -f "$_cargo_env" ]; then
  # shellcheck disable=SC1090  # the env file's location depends on CARGO_HOME
  . "$_cargo_env"
fi
if ! command -v cargo > /dev/null 2>&1; then
  echo "cargo is not on PATH after the Rust toolchain setup" >&2
  exit 1
fi

# Sync the venv BEFORE the codec build: uv sync prunes locally-installed
# packages that are not in uv.lock.
uv sync ${UV_ARGS:-}

# cffi is required by pymongo.native_bindings (and by the rbson
# pointer-array tests) but is not part of the perf venv's dependency set.
echo "=== Installing cffi and maturin ==="
uv pip install cffi maturin

echo "=== Building _rbson (Rust BSON codec) ==="
# Target the building machine's CPU (this task builds with `maturin
# develop` on the host that benchmarks): cargo only discovers a
# crate-local .cargo/config.toml from the invocation directory upward,
# which maturin (run from the checkout root) would miss — set RUSTFLAGS.
export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C target-cpu=native"
.venv/bin/maturin develop --release -m rust/bson/Cargo.toml

echo "=== Differential codec suite (gate) ==="
.venv/bin/python -m pytest rust/bson/tests/test_rbson.py \
  --junitxml=xunit-results/TEST-rbson.xml -q

echo "=== Building libmongodb (FFI driver core) ==="
FFI_DIR="$PWD/../mongo-rust-driver-ffi"
if [ ! -d "$FFI_DIR" ]; then
  git clone --depth 1 -b "$FFI_BRANCH" "$FFI_REPO" "$FFI_DIR"
fi
cd "$FFI_DIR"
git fetch --depth 1 origin "$FFI_BRANCH" 2>/dev/null || true
git checkout "$FFI_BRANCH"
cargo build --release --features ffi -p mongodb
export LIBMONGODB_PATH="$(pwd)/target/release/libmongodb.so"
echo "LIBMONGODB_PATH=$LIBMONGODB_PATH"
cd "$ROOT_DIR"

mkdir -p results

# Full-length runs (NUM_ITERATIONS=100; no FASTBENCH): eight passes in
# swapped order — base, native, native, base — per suite. Each pass takes
# roughly half an hour; the task's exec timeout covers the whole window.
run_pass() {
  local suite=$1 output=$2 native=$3
  local envs=()
  if [ "$native" = "native" ]; then
    envs+=(PYMONGO_NATIVE=1 BSON_IMPL=rust)
  fi
  echo "=== PASS $output ==="
  env "${envs[@]}" TEST_PATH="$TEST_PATH" LIBMONGODB_PATH="$LIBMONGODB_PATH" \
    OUTPUT_FILE="results/$output" \
    .venv/bin/python -m pytest "test/performance/$suite" -m perf -q
}

run_pass perf_test.py     results_base_sync_a.json     base
run_pass perf_test.py     results_native_sync_a.json   native
run_pass perf_test.py     results_native_sync_b.json   native
run_pass perf_test.py     results_base_sync_b.json     base

run_pass async_perf_test.py results_base_async_a.json   base
run_pass async_perf_test.py results_native_async_a.json native
run_pass async_perf_test.py results_native_async_b.json native
run_pass async_perf_test.py results_base_async_b.json   base

echo "=== Merging swapped-order pairs ==="
.venv/bin/python tools/merge_perf_results.py \
  results/results_base_sync_a.json results/results_base_sync_b.json \
  results/results_base_sync.json
.venv/bin/python tools/merge_perf_results.py \
  results/results_native_sync_a.json results/results_native_sync_b.json \
  results/results_native_sync.json
.venv/bin/python tools/merge_perf_results.py \
  results/results_base_async_a.json results/results_base_async_b.json \
  results/results_base_async.json
.venv/bin/python tools/merge_perf_results.py \
  results/results_native_async_a.json results/results_native_async_b.json \
  results/results_native_async.json

echo "=== Comparison tables ==="
# The table's column headers are labeled C/Rust from the codec spike; the
# columns here are base/native.
.venv/bin/python tools/compare_bson_perf.py \
  results/results_base_sync.json results/results_native_sync.json \
  | tee results/native_stack_comparison_sync.md
.venv/bin/python tools/compare_bson_perf.py \
  results/results_base_async.json results/results_native_async.json \
  | tee results/native_stack_comparison_async.md

# Archive the raw pass files alongside the merged results.
tar czf results/results_raw_passes.tgz -C results \
  results_base_sync_a.json results_base_sync_b.json \
  results_native_sync_a.json results_native_sync_b.json \
  results_base_async_a.json results_base_async_b.json \
  results_native_async_a.json results_native_async_b.json

echo "=== Full-length runs complete ==="
