# Rust Core Spike (PYTHON-6301): reproducible setup

This branch combines the two Rust prototypes and runs the standard
PyMongo benchmark suites against the fully Rust-backed stack: the FFI
driver core (`libmongodb`) and the Rust-backed BSON codec (`_rbson`).
No C extensions are used on the native path. See `BENCHMARK_RESULTS.md`
for the methodology, the native-arm coverage, the measured FFI call
overhead, and the go/no-go plan.

The FFI branch is pushed to the fork, so the merge replay below is
historical. `NATIVE_STACK_README.md` is the current reproduction guide
for the combined prototype: it clones the branch directly and covers
the build, the functional tests, the benchmarks, and the Evergreen
tasks.

**Where the numbers come from:** the full-length benchmark runs
(`NUM_ITERATIONS=100`) need a host with more memory than the sandbox
this spike was built in. The sandbox has 3 GB, and the MongoDB server
was OOM-killed twice under the full-length load. The full runs execute
in Evergreen against the same branch, and the commands below are what
the Evergreen task runs.

## Branch layout

- **This branch** (`PYTHON-6301`): PyMongo with `pymongo/native_bindings/`
  (cffi bindings to `libmongodb`) and `rust/bson/` (`_rbson`, PyO3). The
  batch BSON hot paths are rebound from the earlier prototype's
  `pymongo/_cnativemodule.c` to `_rbson`.
- **Rust FFI branch**:
  [`ffi-python-6301`](https://github.com/blink1073/mongo-rust-driver/tree/ffi-python-6301)
  on the driver repo. It replays the experimental FFI (`abr-egn/mongo-rust-driver@ffi`, tip 477b595) replayed
  onto `mongodb/mongo-rust-driver` main (3.10.1) plus
  `abr-egn@ffi-trampoline` (7f6272e8, callback dispatch). Built here as
  `/tmp/opencode/mongo-rust-driver-ffi`.

## Toolchain

- Rust through rustup (built with 1.100.1), Python 3.11, `uv`, `maturin`.
- Linux aarch64 sandbox, 3 GB RAM (the artifacts are named `.so` here;
  on macOS the same steps produce `.dylib`).

## Step 1: Build `libmongodb` (FFI driver core)

```
git clone https://github.com/blink1073/mongo-rust-driver.git && cd mongo-rust-driver
git remote add upstream https://github.com/mongodb/mongo-rust-driver.git
git remote add abr https://github.com/abr-egn/mongo-rust-driver.git
git fetch upstream main && git fetch abr ffi ffi-trampoline
git checkout -b ffi-python-6301 abr/ffi
git merge upstream/main          # resolve the three Cargo.toml conflicts:
                                 #  - keep main's version/edition/rust-version
                                 #  - keep crate-type = ["lib", "cdylib"]
                                 #  - keep the ffi = ["bson-3"] feature
                                 #  - DROP the [patch] of bson3 (ffi compiles
                                 #    against current bson-rust main)
git merge abr/ffi-trampoline     # resolve driver/src/ffi* conflicts
```

Add the microbenchmark exports to `driver/src/ffi/utils.rs` (see the
branch's commit history), then:

```
cargo build --release --features ffi -p mongodb
cargo install cbindgen
cbindgen --config cbindgen.toml --crate mongodb --output mongodb.h
nm -gU target/release/libmongodb.so | grep ' T ' > ffi-exports.txt
```

Artifacts: `target/release/libmongodb.so`, `mongodb.h`, `ffi-exports.txt`.

## Step 2: Build the spike branch and `_rbson`

```
uv sync
uv pip install maturin
RUSTFLAGS="-C target-cpu=native" uv run maturin develop --release -m rust/bson/Cargo.toml
```

(Re-run `maturin develop` after any `uv sync`, which prunes the
maturin-installed module.)

## Environment variables

| Variable | Meaning |
|---|---|
| `LIBMONGODB_PATH` | Path to `libmongodb.so`/`.dylib`. Required for the native stack. |
| `BSON_IMPL` | `c` (default; plain checkout behavior) or `rust` (rebind BSON entry points to `_rbson`). |
| `PYMONGO_NATIVE` | `1` swaps `pymongo.MongoClient`/`AsyncMongoClient` for the native-FFI clients in the perf harness; forces `BSON_IMPL=rust`. |
| `TEST_PATH` | Benchmark data directory (Step 3). |
| `OUTPUT_FILE` | Where the benchmark suite writes its JSON results. |
| `FASTBENCH` | `1` = 2 iterations, for iteration only; never for reported numbers. |

## Step 3: Provision the benchmark data

```
git clone --depth 1 https://github.com/mongodb/specifications.git /tmp/specifications
(cd /tmp/specifications/source/benchmarking/data && tar xf extended_bson.tgz && tar xf parallel.tgz && tar xf single_and_multi_document.tgz)
export TEST_PATH=/tmp/specifications/source/benchmarking/data
```

## Step 4: Functional tests (replica set required)

```
TOPOLOGY=replica_set MONGODB_VERSION=8.0 just run-server
LIBMONGODB_PATH=$LIBMONGODB_PATH BSON_IMPL=rust .venv/bin/python -m pytest test/test_native_ffi_sync.py test/test_native_ffi_async.py -q
```

74 tests: client lifecycle, CRUD (insert/find/update/replace/delete/
bulk_write/aggregate/count/distinct), sessions, transactions (commit and
abort), and cursors (multi-batch getMore, mid-iteration close) for both
the sync and async native clients. Without `LIBMONGODB_PATH` they skip.

## Step 5: Benchmarks

Or run either stage as one Evergreen patch build:

```
# Functional proof + FASTBENCH smokes (~10 minutes):
evergreen patch --project mongo-python-driver --variants native-rust-stack --tasks native-stack-test

# Full-length runs (NUM_ITERATIONS=100, four swapped-order passes per
# suite; two parallel patch-only variants, ~2.5h sync / ~4.5-5.5h async):
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync,native-rust-stack-perf-async \
  --tasks native-stack-perf-sync,native-stack-perf-async
```

(The FFI branch must be pushed to the fork first.
`BENCHMARK_RESULTS.md`'s runbook has the `--param` overrides.)

For the local/manual path, each arm runs twice in swapped order
(base, native, native, base) and each benchmark merges to the mean of
its two runs, to cancel thermal drift:

```
# sync, base
TEST_PATH=$TEST_PATH OUTPUT_FILE=results/results_base_sync_a.json \
  .venv/bin/python -m pytest test/performance/perf_test.py -m perf -q
# sync, native
TEST_PATH=$TEST_PATH LIBMONGODB_PATH=$LIBMONGODB_PATH PYMONGO_NATIVE=1 BSON_IMPL=rust OUTPUT_FILE=results/results_native_sync_a.json \
  .venv/bin/python -m pytest test/performance/perf_test.py -m perf -q
TEST_PATH=$TEST_PATH LIBMONGODB_PATH=$LIBMONGODB_PATH PYMONGO_NATIVE=1 BSON_IMPL=rust OUTPUT_FILE=results/results_native_sync_b.json \
  .venv/bin/python -m pytest test/performance/perf_test.py -m perf -q
TEST_PATH=$TEST_PATH OUTPUT_FILE=results/results_base_sync_b.json \
  .venv/bin/python -m pytest test/performance/perf_test.py -m perf -q

# async: the same four commands with async_perf_test.py and *_async_* names
```

`-m perf` is required (the repo's addopts default to
`-m "default or default_async"`). In the native arm, six benchmarks skip:
the four mp.Pool parallel benchmarks (forked children deadlock in the
Rust runtime init, a fork-safety gap) and the two GridFS benchmarks
(GridFSBucket requires a real pymongo Database).

## Step 6: Compare

```
.venv/bin/python tools/merge_perf_results.py \
  results/results_base_sync_a.json results/results_base_sync_b.json \
  results/results_base_sync.json
.venv/bin/python tools/merge_perf_results.py \
  results/results_native_sync_a.json results/results_native_sync_b.json \
  results/results_native_sync.json
tools/compare_bson_perf.py results/results_base_sync.json results/results_native_sync.json
```

(and the async pairs the same way). See `BENCHMARK_RESULTS.md` for the
resulting tables and analysis. The merge tool is pinned by
`tools/test_merge_perf_results.py`.
