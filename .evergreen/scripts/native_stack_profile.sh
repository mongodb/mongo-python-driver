#!/bin/bash
# py-spy profiles for the PYTHON-6314 native stack's hot benchmarks.
#
# Builds the stack exactly like the full-perf task (the rbson differential
# suite gates the build), then profiles a focused set of sync-suite
# benchmarks in both arms (base and native): FindOneByID (the small
# single-shot op), RunCommand (the sub-millisecond op),
# FindManyAndEmptyCursor (the amortized win path), LargeDocInsertOne (the
# one unattributed 3.14t row), and FindManyAndEmptyCursor8Threads (the
# sharded key cache's free-threaded confirmation). On the async suite it
# profiles the high-concurrency find (FindManyAndEmptyCursor80Tasks)
# against its 1-task contrast. Each (benchmark, arm) pair is profiled
# twice — collapsed stacks (raw) for scripted analysis and speedscope JSON
# for interactive viewing — and a leaf-frame analysis of each profile is
# printed into the task log.
#
# Profiles sample with --idle and --native: the question these profiles
# answer is where the working threads spend the benchmark's time — in the
# native arm that is parked in native code with the GIL released (or, on
# free-threaded CPython, contending on shared runtime state). Without
# --native that parked time is one opaque "no Python frames" bucket (it
# was 80%+ of the local profile); with --native it resolves to _rdriver /
# _rbson / libpython frames — which is why the Rust builds below keep
# their debug symbols.
#
# The interpreter comes from UV_PYTHON in the variant expansions (the
# profile-314t variant profiles the managed free-threaded build; py-spy
# 0.4.4+ reads free-threaded interpreters).
#
# Requires the MongoDB server started; the Evergreen task runs `run
# server` first. Locally:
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

# Provision the perf environment: venv, benchmark data, test-env.sh.
bash "$SCRIPT_DIR/setup-tests.sh" perf sync

# Source the env written by setup_tests.py (TEST_PATH, UV_ARGS, ...).
if [ -f "$SCRIPT_DIR/test-env.sh" ]; then
  . "$SCRIPT_DIR/test-env.sh"
fi

# Ensure a Rust toolchain (same handling as the other native tasks).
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

# Sync the venv BEFORE the builds: uv sync prunes locally-installed
# packages that are not in uv.lock.
uv sync ${UV_ARGS:-}

echo "=== Installing maturin, py-spy ==="
# setuptools: _setup.py (the explicit in-place C build below) imports it,
# and the perf venv's dependency set does not carry it.
uv pip install --python .venv/bin/python maturin py-spy setuptools

echo "=== Building the C extension in-place (both arms import _cbson) ==="
# Fail loudly instead of the pure-Python fallback; build explicitly so
# uv's wheel cache cannot serve a pure-Python pymongo (observed on the
# 314t arm).
export PYMONGO_C_EXT_MUST_BUILD=1
.venv/bin/python _setup.py build_ext -i

echo "=== Building _rbson (Rust BSON codec) ==="
# py-spy --native resolves frames from the ELF symbol tables, and release
# builds strip debuginfo by default (Cargo >= 1.77), which would leave
# the native stacks as bare addresses. Keep symbols in both Rust builds
# (_rbson and _rdriver): debuginfo does not change codegen, so the
# machine code still matches the full-perf task's builds. Target the
# building machine's CPU like the perf task does (RUSTFLAGS, because
# cargo only discovers a crate-local config from the invocation directory
# upward, which maturin from the checkout root would miss).
export CARGO_PROFILE_RELEASE_DEBUG=1
export CARGO_PROFILE_RELEASE_STRIP=none
export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C target-cpu=native"
.venv/bin/maturin develop --release -m rust/bson/Cargo.toml

echo "=== Differential codec suite (gate) ==="
# A subtly wrong (rather than subtly slow) codec would poison the
# attribution; the suite is seconds.
.venv/bin/python -m pytest rust/bson/tests/test_rbson.py \
  --junitxml=xunit-results/TEST-rbson.xml -q

echo "=== Building _rdriver (PyO3 bindings to the Rust driver) ==="
.venv/bin/maturin develop --release -m rust/driver/Cargo.toml

# Enough iterations for good sample counts, short enough to keep the
# whole task quick. (~2,000-4,000 samples per profile at 200 Hz.)
# Overridable at patch time like the full-perf task's knobs.
export NUM_ITERATIONS="${NUM_ITERATIONS:-20}"
export MIN_ITERATION_TIME="${MIN_ITERATION_TIME:-5}"
export MAX_ITERATION_TIME="${MAX_ITERATION_TIME:-10}"

SYNC_BENCHMARKS=(
  "TestFindOneByID and not Threads"
  "TestRunCommand and not Threads"
  "TestFindManyAndEmptyCursor and not Threads"
  "TestLargeDocInsertOne and not Threads"
  "TestFindManyAndEmptyCursor8Threads"
)

# Async-suite targets (the PYTHON-6301 rerun's pattern): the
# high-concurrency async find is the contrast pair for bridge-vs-runtime
# questions. MAX_ITERATION_TIME caps 80-task iterations, so each pass
# yields 2-3 iterations (~6k+ samples at 200 Hz) while keeping the task
# quick.
ASYNC_BENCHMARKS=(
  "TestFindManyAndEmptyCursor80Tasks"
  "TestFindManyAndEmptyCursor and not Tasks"
)

# Start from a clean slate so a local re-run never archives stale
# profiles from a previous run.
rm -rf profiles
mkdir -p profiles

profile_one() {
  local suite=$1 bench=$2 arm=$3
  local short=$(echo "$bench" | cut -d' ' -f1)
  local envs=()
  if [ "$arm" = "native" ]; then
    envs+=(PYMONGO_NATIVE=1 BSON_IMPL=rust)
  fi
  local module="test/performance/perf_test.py"
  if [ "$suite" = "async" ]; then
    module="test/performance/async_perf_test.py"
  fi
  echo "=== Profiling $suite/$short ($arm arm) ==="
  env "${envs[@]}" TEST_PATH="$TEST_PATH" \
    .venv/bin/py-spy record --format raw --native -r 200 -i \
    -o "profiles/${short}_${arm}.raw.txt" \
    -- .venv/bin/python -m pytest "$module" -m perf -k "$bench" -q
  env "${envs[@]}" TEST_PATH="$TEST_PATH" \
    .venv/bin/py-spy record --format speedscope --native -r 200 -i \
    -o "profiles/${short}_${arm}.speedscope.json" \
    -- .venv/bin/python -m pytest "$module" -m perf -k "$bench" -q
}

for bench in "${SYNC_BENCHMARKS[@]}"; do
  for arm in base native; do
    profile_one sync "$bench" "$arm"
  done
done

# Async suite: provision the async test env (idempotent) and profile the
# high-concurrency find. Same raw + speedscope pair per arm.
echo "=== Provisioning the async suite env ==="
bash "$SCRIPT_DIR/setup-tests.sh" perf async
if [ -f "$SCRIPT_DIR/test-env.sh" ]; then
  . "$SCRIPT_DIR/test-env.sh"
fi
for bench in "${ASYNC_BENCHMARKS[@]}"; do
  for arm in base native; do
    profile_one async "$bench" "$arm"
  done
done

echo "=== Leaf-frame analysis (self time per profile) ==="
.venv/bin/python - <<'PY'
import collections
import glob
import os
import re


def load(path):
    leaf = collections.Counter()
    mods = collections.Counter()
    total = 0
    for line in open(path):
        line = line.strip()
        if not line or line.endswith(":py-spy"):
            continue
        stack, _, count = line.rpartition(" ")
        try:
            count = int(count)
        except ValueError:
            continue
        total += count
        frame = stack.split(";")[-1]
        leaf[frame] += count
        # Native frames look like "func (/abs/path/libfoo.so)" or
        # "unknown (/abs/path/libfoo.so + 0x1234)". Attribute every
        # sample to its module so the log shows the Rust-vs-Python split
        # directly. An empty leaf frame means the thread had no frames
        # at all — in the native arm that is a thread parked in native
        # code that even --native could not resolve.
        m = re.search(r"\((/[^()]+?\.so)", frame)
        if m:
            mods[os.path.basename(m.group(1))] += count
        elif not frame or frame.startswith("process "):
            mods["(no frames - blocked in native code)"] += count
        else:
            mods["(python)"] += count
    return total, leaf, mods


for path in sorted(glob.glob("profiles/*.raw.txt")):
    total, leaf, mods = load(path)
    if not total:
        print(f"\n## {path} (EMPTY - no samples)")
        continue
    print(f"\n## {path} ({total} samples)")
    for frame, count in leaf.most_common(12):
        # An empty leaf or py-spy's process pseudo-frame means the
        # sampled thread had no frames at all (with --native and the
        # symbol-preserving builds above, threads parked in native code
        # should resolve to their .so frames instead). NOTE: a stripped
        # libpython resolves frames to the NEAREST exported symbol, which
        # can misname interpreter-internal frames (e.g. "_sre_compile" on
        # the 3.14t builds) — read those as "libpython internals", not
        # literally.
        if not frame or frame.startswith("process "):
            frame = "(no frames at all)"
        print(f"  {count * 100.0 / total:5.1f}%  {frame}")
    print("  module attribution (all samples):")
    for mod, count in mods.most_common():
        print(f"    {count * 100.0 / total:5.1f}%  {mod}")
PY

# Write the archive outside the directory being archived (GNU tar sees
# its own output change under itself and exits non-zero otherwise), then
# move it in for the upload.
tar czf pyspy_profiles.tgz -C profiles .
mv pyspy_profiles.tgz profiles/pyspy_profiles.tgz

echo "=== Profiling complete ==="
