#!/bin/bash
# Full-length performance runs for the PYTHON-6301 native Rust stack —
# one suite per task (SUITE=sync|async selects which).
#
# Runs one performance suite for both arms — the current driver and the
# native Rust stack — in swapped order (base, native, native, base) on
# this host, merges each swapped-order pair to the per-benchmark mean
# (cancelling thermal drift over the window), and writes the comparison
# table. The sync and async tasks run in parallel on separate hosts; each
# suite's comparison stays on one host, which is what the arm comparison
# requires.
#
# Requires the MongoDB server started (the perf tests' setUpClass
# connects); the Evergreen task runs `run server` first. Locally:
#   TOPOLOGY=replica_set MONGODB_VERSION=8.0 just run-server
#
# The FFI source comes from the fork branch below. Override at patch time
# with --param FFI_REPO=... --param FFI_BRANCH=... if the branch moves.
set -euo pipefail

SUITE="${SUITE:?SUITE must be 'sync' or 'async'}"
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

# Clear stale in-place C artifacts BEFORE anything builds or syncs:
# build_ext reuses them by mtime, and the Evergreen source cache can
# carry .so files from a different host or interpreter (the sanitizer
# task does the same). Both arms import from this tree: the base arm
# needs _cbson, the native arm needs the tree clean so _rbson's editable
# install is the only codec shadowing bson.
rm -rf build
for pkg in bson pymongo; do
  rm -f "$pkg"/*.so
done

# Fail loudly if the C extension build fails: _setup.py otherwise warns
# and continues pure-Python, which surfaces later as a confusing
# "_cbson import" failure in the differential gate (seen on the 314t arm,
# PYTHON-6301). Exported before setup-tests.sh so the first uv run/sync —
# which populates uv's wheel cache — also honors it.
export PYMONGO_C_EXT_MUST_BUILD=1

# Provision the perf environment: venv, benchmark data, test-env.sh.
bash "$SCRIPT_DIR/setup-tests.sh" perf "$SUITE"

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
# setuptools: _setup.py (the explicit in-place C build below) imports it,
# and the perf venv's dependency set does not carry it.
uv pip install --python .venv/bin/python cffi maturin setuptools

echo "=== Building the C extension in-place (both arms import _cbson) ==="
# The hatch hook normally compiles _cbson during uv sync, but uv's wheel
# cache can serve a pure-Python pymongo built by an earlier uv run/sync
# (observed on the 314t arm, PYTHON-6301). Build it explicitly with the
# final venv interpreter; PYMONGO_C_EXT_MUST_BUILD makes any failure
# fatal instead of a silent pure-Python fallback.
.venv/bin/python _setup.py build_ext -i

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
LIBMONGODB_PATH="$(pwd)/target/release/libmongodb.so"
export LIBMONGODB_PATH
echo "LIBMONGODB_PATH=$LIBMONGODB_PATH"
cd "$ROOT_DIR"

PERF_SUITE="perf_test.py"
if [ "$SUITE" = "async" ]; then
  PERF_SUITE="async_perf_test.py"
fi

# PYTHON-6301 handoff micro-check (param AFFINITY_MICRO=1): time the
# inline-routed ops (run_command, find_one) under the three handoff
# modes — multi (spawn + park), spin (spawn + busy-poll), affinity
# (inline block_on) — instead of the four full passes. The suite itself
# cannot run under the current-thread runtime: callback-based ops
# (drop_database, insert_many, ...) deadlock because nothing polls the
# spawned tasks (see FINDINGS).
if [ "${AFFINITY_MICRO:-}" = "1" ]; then
  echo "=== FFI handoff micro-check: multi / spin / affinity ==="
  export PYMONGO_NATIVE=1 BSON_IMPL=rust
  micro_arm() {
    echo "--- arm: $1 ---"
    env "${@:2}" MICRO_ARM="$1" LIBMONGODB_PATH="$LIBMONGODB_PATH" \
      .venv/bin/python test/performance/ffi_affinity_microbench.py
  }
  micro_arm "base (C driver)" -u PYMONGO_NATIVE -u BSON_IMPL -u LIBMONGODB_PATH
  micro_arm "multi (spawn + park)"
  micro_arm "spin (spawn + busy-poll)" MONGODB_FFI_SPIN=1
  micro_arm "affinity (inline block_on)" MONGODB_FFI_CURRENT_THREAD_RUNTIME=1
  micro_arm "block_on (caller-driven, no spawn)" MONGODB_FFI_SYNC_BLOCK_ON=1
  micro_arm "spin20 (hybrid 20us spin then park)" MONGODB_FFI_SYNC_SPIN_US=20
  micro_arm "fast (raw blocking socket)" MONGODB_FFI_SYNC_FAST=1
  micro_arm "fast (raw blocking socket)" MONGODB_FFI_SYNC_FAST=1
  echo "=== Affinity micro-check complete ==="
  exit 0
fi

mkdir -p results

# The perf suites' four knobs are environment-overridable (defaults: 100
# iterations, 30/60s floors, 10000 docs). The task passes them through so
# a patch can run a quick approximation tier (--param NUM_ITERATIONS=10
# --param MIN_ITERATION_TIME=3 --param MAX_ITERATION_TIME=6); unset means
# the full-length defaults. BENCH_FILTER narrows the suite to matching
# benchmarks (a pytest -k expression, e.g. BENCH_FILTER=TestRunCommand
# also matches TestRunCommand8Threads); unset means the whole suite.
echo "Benchmark knobs: NUM_ITERATIONS=${NUM_ITERATIONS:-unset(default)} MIN_ITERATION_TIME=${MIN_ITERATION_TIME:-unset(default)} MAX_ITERATION_TIME=${MAX_ITERATION_TIME:-unset(default)} NUM_DOCS=${NUM_DOCS:-unset(default)} BENCH_FILTER=${BENCH_FILTER:-unset(all benchmarks)}"

# The patch-param chain strips a URI's query string (everything from the
# first `?` onward — the Atlas +srv run proved it: the URI arrived as
# scheme://user:pass@host/db, so authSource fell back to the path database
# and auth failed with code 18). Rebuild the query here from the
# DB_AUTH_SOURCE variable, which rides the task's include list and defaults
# to admin on the Atlas variant. Skipped when the URI already carries a
# query string. (replicaSet is deliberately not restored: the client
# discovers the replica set from the SRV seeds without it.)
if [ -n "${DB_IP:-}" ] && [[ "$DB_IP" == mongodb*://* && "$DB_IP" != *\?* ]]; then
  if [ -n "${DB_AUTH_SOURCE:-}" ]; then
    DB_IP="${DB_IP}?authSource=${DB_AUTH_SOURCE}"
    export DB_IP
    echo "Rebuilt URI query from DB_AUTH_SOURCE (authSource=${DB_AUTH_SOURCE})"
  fi
fi

# The remote-target diagnostic: when DB_IP is a URI, print its SHAPE —
# scheme, username, database, the password's length and character
# classes — never the password itself. Auth failures against a remote
# target are usually the URI mangled in the submission chain (the
# agent's expansion rendering eats $ and friends); this shows it.
if [ -n "${DB_IP:-}" ] && [[ "$DB_IP" == *"://"* ]]; then
  SCHEME="${DB_IP%%://*}"
  URI_REST="${DB_IP#*://}"
  URI_USERPASS="${URI_REST%%@*}"
  URI_USER="${URI_USERPASS%%:*}"
  URI_HAS_PASS=0
  case "$URI_USERPASS" in *:*) URI_HAS_PASS=1 ;; esac
  URI_DBPATH="${URI_REST#*/}"
  URI_DB="${URI_DBPATH%%\?*}"
  PW="${URI_USERPASS#*:}"
  [ "$URI_HAS_PASS" = "1" ] || PW=""
  PW_SPECIALS=0
  case "$PW" in *[!A-Za-z0-9]*) PW_SPECIALS=1 ;; esac
  URI_AUTHSOURCE=""
  case "$DB_IP" in *\?*authSource=*)
    URI_AUTHSOURCE="${DB_IP#*\?*authSource=}"
    URI_AUTHSOURCE="${URI_AUTHSOURCE%%&*}"
    ;; esac
  echo "Target diagnostic: scheme=$SCHEME user=$URI_USER password_len=${#PW} password_has_specials=$PW_SPECIALS database=${URI_DB:-<none>} hosts=${URI_REST#*@} authSource=${URI_AUTHSOURCE:-<unset>}"
fi

# Pre-flight auth A/B: one getCmdLineOpts over the same URI with the base
# stack (plain pymongo) and the native stack (the FFI core active).
# getCmdLineOpts requires authentication on a secured server (a ping does
# not), so this probes the CREDENTIALS, not just connectivity.
# Distinguishes a credentials/IP rejection at the server (both arms fail —
# nothing in this repo can fix that) from an FFI auth bug (only the native
# arm fails). Runs before the passes so the read-out is one line per arm
# instead of four pytest tracebacks.
if [ -n "${DB_IP:-}" ] && [[ "$DB_IP" == mongodb*://* ]]; then
  for ARM in base native; do
    ARM_ENV=()
    [ "$ARM" = "native" ] && ARM_ENV=(PYMONGO_NATIVE=1 BSON_IMPL=rust)
    if env "${ARM_ENV[@]}" LIBMONGODB_PATH="$LIBMONGODB_PATH" .venv/bin/python - <<PY
import os
from pymongo import MongoClient
from pymongo.errors import PyMongoError
try:
    c = MongoClient(os.environ["DB_IP"], serverSelectionTimeoutMS=15000)
    c.admin.command("getCmdLineOpts")
    c.close()
except PyMongoError as exc:
    print(f"pre-flight auth FAILED: {type(exc).__name__} code={getattr(exc, 'code', None)}", flush=True)
    raise SystemExit(1)
PY
    then
      echo "AUTH-OK arm=$ARM"
    else
      echo "AUTH-FAIL arm=$ARM"
    fi
  done
fi

# Full-length runs (four passes in swapped order — base, native, native,
# base — on this host. Each pass takes roughly half an hour at the
# defaults.
run_pass() {
  local output=$1 native=$2
  local envs=()
  # The command-monitoring tax A/B (MONGODB_FFI_EVENTS=1) applies to
  # BOTH arms: the base routes pymongo's own monitoring, the native
  # arm routes the FFI's MongoCommandEventHandler.
  [ -n "${MONGODB_FFI_EVENTS:-}" ] && envs+=(MONGODB_FFI_EVENTS="$MONGODB_FFI_EVENTS")
  if [ "$native" = "native" ]; then
    envs+=(PYMONGO_NATIVE=1 BSON_IMPL=rust)
    # The async bridge mode (PYTHON-6301 F4's waker prototype): the
    # completion schedules the loop and the BSON decode runs in the
    # awaiting coroutine's thread instead of GIL-held on a worker.
    [ -n "${MONGODB_FFI_ASYNC_BRIDGE:-}" ] && envs+=(MONGODB_FFI_ASYNC_BRIDGE="$MONGODB_FFI_ASYNC_BRIDGE")
    # --param RUST_LOG=... (e.g. mongodb=debug) rides through to the core's
    # tracing for connect-path diagnostics.
    [ -n "${RUST_LOG:-}" ] && envs+=(RUST_LOG="$RUST_LOG")
  fi
  echo "=== PASS $output${BENCH_FILTER:+ (filter: $BENCH_FILTER)} ==="
  env "${envs[@]}" TEST_PATH="$TEST_PATH" LIBMONGODB_PATH="$LIBMONGODB_PATH" \
    OUTPUT_FILE="results/$output" \
    .venv/bin/python -m pytest "test/performance/$PERF_SUITE" -m perf ${BENCH_FILTER:+-k "$BENCH_FILTER"} -q
}

run_pass "results_base_${SUITE}_a.json" base
run_pass "results_native_${SUITE}_a.json" native
run_pass "results_native_${SUITE}_b.json" native
run_pass "results_base_${SUITE}_b.json" base

echo "=== Merging swapped-order pairs ==="
.venv/bin/python tools/merge_perf_results.py \
  "results/results_base_${SUITE}_a.json" "results/results_base_${SUITE}_b.json" \
  "results/results_base_${SUITE}.json"
.venv/bin/python tools/merge_perf_results.py \
  "results/results_native_${SUITE}_a.json" "results/results_native_${SUITE}_b.json" \
  "results/results_native_${SUITE}.json"

echo "=== Comparison table ==="
# The table's column headers are labeled C/Rust from the codec spike; the
# columns here are base/native.
.venv/bin/python tools/compare_bson_perf.py \
  "results/results_base_${SUITE}.json" "results/results_native_${SUITE}.json" \
  | tee "results/native_stack_comparison_${SUITE}.md"

echo "=== Resource footprint (base vs native, mean over passes) ==="
# Memory / sockets / threads per benchmark: the runtime's standing cost
# that the MB/s table cannot show. peak_rss_mb is the per-test high-water
# mark (the harness resets VmHWM before each test); thread and socket
# counts are end-of-test samples (start values in the JSONs give the
# deltas).
.venv/bin/python - <<'PY'
import json
import os

SUITE = os.environ["SUITE"]


def load(path):
    rows = {}
    with open(path) as fid:
        for record in json.load(fid):
            name = record["info"]["test_name"]
            metrics = {m["name"]: m["value"] for m in record["metrics"] if m["value"] is not None}
            rows.setdefault(name, []).append(metrics)
    averaged = {}
    for name, records in rows.items():
        averaged[name] = {
            key: sum(r.get(key, 0) for r in records) / len(records)
            for key in ("peak_rss_mb", "thread_count", "socket_count")
        }
        # The thread-name histogram rides the last pass (the end state;
        # the string is not averagable).
        if records[-1].get("thread_names"):
            averaged[name]["thread_names"] = records[-1]["thread_names"]
    return averaged


base = load(f"results/results_base_{SUITE}.json")
native = load(f"results/results_native_{SUITE}.json")
print(
    f"{'Benchmark':32s} {'threads b/n':>14s} {'sockets b/n':>14s} "
    f"{'peak RSS MB b/n':>18s}"
)
for name in sorted(set(base) & set(native)):
    b, n = base[name], native[name]
    print(
        f"{name:32s} {b['thread_count']:6.0f}/{n['thread_count']:<6.0f} "
        f"{b['socket_count']:6.0f}/{n['socket_count']:<6.0f} "
        f"{b['peak_rss_mb']:8.0f}/{n['peak_rss_mb']:<8.0f}"
    )
    b_names = b.get("thread_names", "")
    n_names = n.get("thread_names", "")
    if b_names or n_names:
        print(f"{'':32s} b: {b_names}")
        print(f"{'':32s} n: {n_names}")
PY

# Archive the raw pass files alongside the merged results.
tar czf "results/results_raw_passes_${SUITE}.tgz" -C results \
  "results_base_${SUITE}_a.json" "results_base_${SUITE}_b.json" \
  "results_native_${SUITE}_a.json" "results_native_${SUITE}_b.json"

echo "=== Full-length $SUITE runs complete ==="
