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

# Cap glibc's malloc arenas: the many-core hosts spawn ~40 tokio
# workers in the native arm, each churning the ~600KB batch buffers
# through its own arena, and the arenas retain freed pages (~1.7GB at
# the async 80-task row; malloc_trim released 1.4GB). 2 arenas bound
# the retention; overridable at patch time for A/Bs.
export MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-2}"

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
# RDRIVER_JEMALLOC=1 routes the extension's Rust allocations through
# jemalloc (the high-task memory caveat's allocator-level lever); the
# A/B is the same task with the knob unset.
JEM_FEATURE=""
if [ "${RDRIVER_JEMALLOC:-0}" = "1" ]; then
  JEM_FEATURE="--features jemalloc"
fi
.venv/bin/maturin develop --release $JEM_FEATURE -m rust/driver/Cargo.toml

# Enough iterations for good sample counts, short enough to keep the
# whole task quick. (~1,000-2,500 samples per profile at 25 Hz.)
# Overridable at patch time like the full-perf task's knobs.
#
# Why 25 Hz: the sampler stops every thread each round (SIGSTOP, read,
# SIGCONT), and with the tokio runtime's per-core workers plus the
# benchmark's threads a round costs ~10ms on the perf hosts — at 200 Hz
# that is a ~70% stop-the-world duty cycle: the sampler falls minutes
# behind ("305s behind in sampling", the run this knob fixes) and the
# pauses distort the run being profiled. 25 Hz is 4x inside the
# sampler's capacity; the longer window below holds the sample count.
export NUM_ITERATIONS="${NUM_ITERATIONS:-50}"
export MIN_ITERATION_TIME="${MIN_ITERATION_TIME:-8}"
export MAX_ITERATION_TIME="${MAX_ITERATION_TIME:-15}"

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
  # The suite name must be part of the filename: the sync and async
  # suites can profile the same benchmark name ("TestFindManyAndEmptyCursor"
  # with different -k qualifiers), and without the prefix the async
  # section silently overwrites the sync profile (as in run 6b216e5c,
  # where the sync single-thread cursor profile was lost and the final
  # analysis printed async data under the sync row's name).
  echo "=== Profiling $suite/$short ($arm arm) ==="
  # --threads: keep thread ids in the raw stacks so the analysis can
  # split the benchmark's main thread from the background monitor /
  # runtime threads — their idle park otherwise dominates process-wide
  # shares and hides the main thread's story.
  #
  # --nonblocking at 25 Hz: the default stop-the-world sampler pauses
  # every thread per round, and with the tokio runtime's per-core
  # workers plus the benchmark's own threads a round costs more than
  # the 5ms budget at 200 Hz — the sampler falls minutes behind ("305s
  # behind in sampling" on the 314t task) and the profile misses the
  # benchmark. Non-blocking reads never pause the target, so the
  # sampler keeps up and the pauses stop distorting the measured run.
  # Occasional torn stacks are noise across thousands of samples.
  env "${envs[@]}" TEST_PATH="$TEST_PATH" \
    OUTPUT_FILE="profiles/${suite}_${short}_${arm}.resources.json" \
    .venv/bin/py-spy record --format raw --native --threads -r 25 -i \
    -o "profiles/${suite}_${short}_${arm}.raw.txt" \
    -- .venv/bin/python -m pytest "$module" -m perf -k "$bench" -q
  env "${envs[@]}" TEST_PATH="$TEST_PATH" \
    .venv/bin/py-spy record --format speedscope --native --threads -r 25 -i \
    -o "profiles/${suite}_${short}_${arm}.speedscope.json" \
    -- .venv/bin/python -m pytest "$module" -m perf -k "$bench" -q \
    || echo "NOTE: speedscope record failed for $suite/$short/$arm (the raw profile above is the evidence; this only loses the interactive view)"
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

# Frames the symbol lookup cannot name: a stripped libpython resolves
# interpreter-internal frames to the NEAREST exported symbol (observed:
# "_sre_compile", "unicode_find", "gc_propagate_alive_prefetch" on the
# 3.14t builds). Read them as "libpython internals", not literally.
_PYINTERNALS = {
    "_sre_compile", "unicode_find", "gc_propagate_alive_prefetch",
    "_PyEval_EvalFrameDefault", "_PyObject_MakeTpCall", "PyObject_Vectorcall",
}

def classify(frame):
    if not frame or frame.startswith("process "):
        return "(no frames at all)"
    if frame in _PYINTERNALS or frame.endswith("(python3.14t)") or frame.endswith("(python3.11)"):
        return "(libpython internals)"
    return frame

def load(path):
    per_thread = collections.Counter()
    main_leaf = collections.Counter()
    main_mods = collections.Counter()
    total = 0
    main_total = 0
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
        parts = stack.split(";")
        # With --threads the first segment names the thread. The
        # benchmark's work runs in the MAIN thread; identify it by the
        # unittest frames only that thread carries (the frames carry
        # file:line suffixes, so match by substring).
        is_main = any(
            ("runTest" in s or "_callTestMethod" in s or "do_task" in s)
            for s in parts
        )
        tname = parts[0] if parts[0].lower().startswith("thread") else "thread (?)"
        per_thread[tname] += count
        if is_main:
            main_total += count
            frame = parts[-1]
            main_leaf[classify(frame)] += count
            # The module path may be an .so (absolute or relative —
            # maturin's symbol paths are relative) or a .c source path
            # with a line suffix (the C extensions' debuginfo:
            # "bson/_cbsonmodule.c:2973"). Prefer the .so match: a lazy
            # combined alternation would stop at the ".c" inside
            # ".cpython-314t" and truncate Rust .so names.
            m = re.search(r"\(([^()]*?\.so)", frame) or re.search(
                r"\(([^()]*?\.c)", frame
            )
            if m:
                main_mods[os.path.basename(m.group(1))] += count
            elif not frame or frame.startswith("process "):
                main_mods["(no frames - blocked in native code)"] += count
            else:
                main_mods["(python/libpython)"] += count
    return total, per_thread, main_total, main_leaf, main_mods

for path in sorted(glob.glob("profiles/*.raw.txt")):
    total, per_thread, main_total, main_leaf, main_mods = load(path)
    if not total:
        print(f"\n## {path} (EMPTY - no samples)")
        continue
    print(f"\n## {path} ({total} samples)")
    print("  thread shares (top 8):")
    for t, count in per_thread.most_common(8):
        print(f"    {count * 100.0 / total:5.1f}%  {t}")
    if not main_total:
        print("  (no main-thread/do_task samples matched — stacks may lack thread ids)")
        continue
    print(f"  MAIN THREAD (do_task) — {main_total} samples, top leaf frames:")
    for frame, count in main_leaf.most_common(12):
        print(f"    {count * 100.0 / main_total:5.1f}%  {frame}")
    print("  main-thread module attribution:")
    for mod, count in main_mods.most_common():
        print(f"    {count * 100.0 / main_total:5.1f}%  {mod}")
PY

echo "=== Resource footprint (base vs native, per profile) ==="
# The profile runs carry the harness's resource metrics (peak RSS per
# test, end-of-test thread/socket counts) in the OUTPUT_FILE JSONs; one
# benchmark per file, base vs native by filename.
.venv/bin/python - <<'PY'
import glob
import json
import os


def load(path):
    with open(path) as fid:
        records = json.load(fid)
    metrics = {}
    for record in records:
        for metric in record["metrics"]:
            if metric["name"] != "megabytes_per_sec" and metric["value"] is not None:
                metrics[metric["name"]] = metric["value"]
    return metrics


rows = {}
for path in sorted(glob.glob("profiles/*.resources.json")):
    parts = os.path.basename(path).split("_")
    suite = parts[0]
    arm = "native" if "native" in path else "base"
    name = f"{suite}_{parts[1]}"
    rows.setdefault(name, {})[arm] = load(path)

print(
    f"{'Benchmark':40s} {'threads b/n':>14s} {'sockets b/n':>14s} "
    f"{'peak RSS MB b/n':>18s}"
)
for name in sorted(rows):
    pair = rows[name]
    if "base" not in pair or "native" not in pair:
        continue
    b, n = pair["base"], pair["native"]
    print(
        f"{name:40s} {b.get('thread_count', 0):6.0f}/{n.get('thread_count', 0):<6.0f} "
        f"{b.get('socket_count', 0):6.0f}/{n.get('socket_count', 0):<6.0f} "
        f"{b.get('peak_rss_mb', 0):8.0f}/{n.get('peak_rss_mb', 0):<8.0f}"
    )
PY

# Write the archive outside the directory being archived (GNU tar sees
# its own output change under itself and exits non-zero otherwise), then
# move it in for the upload.
tar czf pyspy_profiles.tgz -C profiles .
mv pyspy_profiles.tgz profiles/pyspy_profiles.tgz

echo "=== Profiling complete ==="
