# Native Rust stack prototype (PYTHON-6314)

Build, test, and benchmark the prototype from a clean clone of this
branch. The stack runs the standard PyMongo benchmark suites entirely
on native PyO3 bindings to the Rust driver:

- **Rust driver core over PyO3:** `rust/driver/` builds `_rdriver`,
  which wraps the released [mongodb Rust
  crate](https://github.com/mongodb/mongo-rust-driver) (3.10.1, the
  same core the PYTHON-6301 FFI replay used). Connection pooling,
  server selection, the wire protocol, sessions, transactions, and
  cursors run in Rust. The sync API blocks on the crate's global
  fork-aware tokio runtime with the GIL released; the async API bridges
  asyncio through pyo3-async-runtimes.
- **Rust BSON codec over PyO3:** `rust/bson/` builds `_rbson`, which
  replaces the C codec (`_cbson`) on the batch encode and decode hot
  paths. A differential suite checks it against `_cbson` byte for byte.

No cffi, no `libmongodb`, no `_cnative`. The Python boundary speaks raw
BSON bytes: `_rbson` encodes and decodes them, `_rdriver` hands BSON
bytes back, and results are decoded once in Python.

`PYMONGO_NATIVE=1` swaps the native clients in before the benchmarks
import `pymongo`, and forces `BSON_IMPL=rust`. Defaults are untouched: a
plain checkout behaves exactly like `main`.

Read `BENCHMARK_RESULTS.md` for the results, the regression analysis,
and the go/no-go verdict. `RUST_CORE_SPIKE.md` records the codec spike
this branch builds on.

## Prerequisites

- Rust through rustup (the branch built with 1.100.1). After installing
  rustup, put cargo on PATH in each new shell: `source
  "$HOME/.cargo/env"`.
- Python 3.11 and uv (pyproject.toml pins the uv version). `just
  install` provisions them plus the pre-commit hooks.
- A MongoDB 8.0 deployment. Sessions and transactions need a replica
  set; the run-server recipe below starts one.
- Linux or macOS.

## Build

From the checkout root:

```
# Pinned uv on PATH, python dependencies, benchmark data.
. .evergreen/scripts/setup-dev-env.sh
bash .evergreen/scripts/setup-tests.sh perf sync
. .evergreen/scripts/test-env.sh
uv sync ${UV_ARGS:-}

# Python-side C extensions (the base arm imports _cbson).
uv pip install --python .venv/bin/python maturin setuptools
export PYMONGO_C_EXT_MUST_BUILD=1
.venv/bin/python _setup.py build_ext -i

# _rbson and _rdriver, targeted at this machine's CPU.
export RUSTFLAGS="-C target-cpu=native"
.venv/bin/maturin develop --release -m rust/bson/Cargo.toml
.venv/bin/maturin develop --release -m rust/driver/Cargo.toml
```

`PYMONGO_C_EXT_MUST_BUILD=1` makes a failed C extension build fatal.
Set it every time: `uv sync` can serve a cached pure-Python pymongo
wheel, and a missing `_cbson` surfaces later as a confusing
differential-gate failure.

## Test

Start a replica set (sessions and transactions require one):

```
TOPOLOGY=replica_set MONGODB_VERSION=8.0 just run-server
```

The one-command path builds the stack, runs the differential codec
gate, the native functional tests, and FASTBENCH smokes of both perf
suites in both arms:

```
bash .evergreen/scripts/native_stack_test.sh
```

Manual equivalents:

```
# Differential codec suite: _rbson against _cbson.
.venv/bin/python -m pytest rust/bson/tests/test_rbson.py -q

# Native functional tests: lifecycle, CRUD, sessions, transactions,
# and cursors, sync and async.
.venv/bin/python -m pytest \
  test/test_native_pyo3_sync.py test/test_native_pyo3_async.py -q
```

## Benchmark

The base arm runs plain PyMongo. The native arm adds the selector
variables (no library path — the extension modules are installed in the
venv):

```
# Base arm
TEST_PATH="$TEST_PATH" .venv/bin/python -m pytest \
  test/performance/perf_test.py -m perf -q

# Native arm
PYMONGO_NATIVE=1 BSON_IMPL=rust \
  TEST_PATH="$TEST_PATH" .venv/bin/python -m pytest \
  test/performance/perf_test.py -m perf -q
```

`FASTBENCH=1` cuts each benchmark to two iterations for a smoke run.
Full length means `NUM_ITERATIONS=100` with the 30/60s floors (the
default), roughly 25 minutes per pass and four passes per suite. The
swapped-order methodology (base, native, native, base, merged to
per-benchmark means) is automated by the Evergreen tasks and described
in `BENCHMARK_RESULTS.md`. Use `async_perf_test.py` for the async
suite.

TLS smoke: point `MONGODB_TLS_URI` at a TLS-enabled server (certificates
live in `test/certificates/`) and run
`pytest test/test_native_pyo3_sync.py -k TLS`.

## Evergreen

The patch-only variants run all of the above on the perf hosts:

```
# Functional proof: build, differential gate, functional tests,
# FASTBENCH smokes.
evergreen patch -p mongo-python-driver -v native-rust-stack \
  -t all -f -y

# Full-length performance tables (sync, async, and the 3.14t arm).
evergreen patch -p mongo-python-driver \
  -v native-rust-stack-perf-sync -v native-rust-stack-perf-async \
  -v native-rust-stack-perf-sync-314t -t all -f -y

# py-spy native profiles of the hot sync benchmarks.
evergreen patch -p mongo-python-driver -v native-rust-stack-profile \
  -t all -f -y
```

`evergreen` needs `~/.evergreen.yml` (an Evergreen API key). Each patch
prints the UI link; the perf tasks run roughly 2.5 hours (sync) and 4.5
to 5.5 hours (async) at the full-length defaults.

## Stack layout

- `rust/bson/` — `_rbson`, the Rust BSON codec (from PYTHON-6301).
- `rust/driver/` — `_rdriver`, the PyO3 bindings: a global fork-aware
  tokio runtime, the sync and async client surfaces, and the raw-BSON
  boundary (`run_command`, CRUD, cursors, sessions, transactions, client
  bulk write).
- `pymongo/native_bindings/` — the client shells: option marshalling
  (`_marshalling.py`, kwargs to a connection string), error mapping
  (`_errors.py`, `_rdriver.RDriverError` BSON payloads to pymongo
  exceptions), and the sync/async client classes.
- `test/performance/` — the selector (`native_select.py`) and the perf
  suites; `test/test_native_pyo3_{sync,async}.py` are the functional
  suites.
