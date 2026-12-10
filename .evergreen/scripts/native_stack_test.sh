#!/bin/bash
# Build and exercise the native Rust stack (PYTHON-6314): the PyO3
# bindings to the Rust driver (_rdriver) plus the Rust-backed BSON codec
# (_rbson).
#
# Provisions the perf test environment, builds _rdriver and _rbson with
# maturin, runs the differential codec suite and the native-stack
# functional tests against the replica set the task started, then
# FASTBENCH-smokes both performance suites in both arms.
#
# Requires the MongoDB server started (the functional tests' setUpClass
# connects; transactions require the replica set). The Evergreen task runs
# `run server` first with TOPOLOGY=replica_set. Locally:
#   TOPOLOGY=replica_set MONGODB_VERSION=8.0 just run-server
set -euo pipefail

SCRIPT_DIR=$(dirname "${BASH_SOURCE:-$0}")
SCRIPT_DIR="$(cd "$SCRIPT_DIR" > /dev/null 2>&1 && pwd)"
ROOT_DIR="$(dirname "$(dirname "$SCRIPT_DIR")")"
cd "$ROOT_DIR"

# Source (not execute) so the exports apply: this puts the pinned uv
# (required-version in pyproject.toml) first on PATH and ensures it is
# installed. Sources env.sh/test-env.sh and runs install-dependencies.sh
# (idempotent; 'setup system' already ran it).
. "$SCRIPT_DIR/setup-dev-env.sh"

# Provision the perf environment: venv, benchmark data (the FASTBENCH
# smoke of the perf suites needs TEST_PATH), test-env.sh.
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

# maturin builds the extension modules; cffi is gone from this branch.
echo "=== Installing maturin ==="
uv pip install maturin

echo "=== Building _rbson (Rust BSON codec) ==="
# Target the building machine's CPU: cargo only discovers a crate-local
# .cargo/config.toml from the invocation directory upward, which maturin
# (run from the checkout root) would miss — set RUSTFLAGS.
export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C target-cpu=native"
.venv/bin/maturin develop --release -m rust/bson/Cargo.toml

echo "=== Differential codec suite ==="
# Compares the Rust codec against the C extension (the behavioral
# reference) value for value: a fast but incorrect codec fails here
# instead of producing a green native stack.
.venv/bin/python -m pytest rust/bson/tests/test_rbson.py \
  --junitxml=xunit-results/TEST-rbson.xml -q

echo "=== Building _rdriver (PyO3 bindings to the Rust driver) ==="
.venv/bin/maturin develop --release -m rust/driver/Cargo.toml

echo "=== Native stack functional tests (replica set) ==="
# Lifecycle, CRUD, sessions, transactions, cursors — sync and async.
.venv/bin/python -m pytest \
  test/test_native_pyo3_sync.py --junitxml=xunit-results/TEST-native-sync.xml -q
.venv/bin/python -m pytest \
  test/test_native_pyo3_async.py --junitxml=xunit-results/TEST-native-async.xml -q

echo "=== FASTBENCH smoke: both perf suites, both arms ==="
# The functional proof for the benchmark harness: the base arms must pass
# fully; the native arms pass the driver-level benchmarks and record the
# documented skips (GridFS).
FASTBENCH=1 TEST_PATH="$TEST_PATH" .venv/bin/python -m pytest \
  test/performance/perf_test.py -m perf -q
FASTBENCH=1 TEST_PATH="$TEST_PATH" .venv/bin/python -m pytest \
  test/performance/async_perf_test.py -m perf -q
FASTBENCH=1 TEST_PATH="$TEST_PATH" \
  PYMONGO_NATIVE=1 BSON_IMPL=rust .venv/bin/python -m pytest \
  test/performance/perf_test.py -m perf -q
FASTBENCH=1 TEST_PATH="$TEST_PATH" \
  PYMONGO_NATIVE=1 BSON_IMPL=rust .venv/bin/python -m pytest \
  test/performance/async_perf_test.py -m perf -q

echo "=== Native stack task complete ==="
