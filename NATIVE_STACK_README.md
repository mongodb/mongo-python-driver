# Native Rust stack prototype (PYTHON-6301)

Build, test, and benchmark the prototype from a clean clone of this
branch. The stack has two Rust parts behind the existing PyMongo API:

- **Rust driver core over cffi:** `pymongo/native_bindings/` drives
  `libmongodb`, built from the `ffi-python-6301` branch of
  [mongodb/mongo-rust-driver](https://github.com/mongodb/mongo-rust-driver).
  Connection pooling, server selection, the wire protocol, sessions,
  transactions, and cursors run in Rust.
- **Rust BSON codec over PyO3:** `rust/bson/` builds `_rbson`, which
  replaces the C codec (`_cbson`) on the batch encode and decode hot
  paths. A differential suite checks it against `_cbson` byte for byte.

`PYMONGO_NATIVE=1` swaps the native clients in before the benchmarks
import `pymongo`, and forces `BSON_IMPL=rust`. Defaults are untouched: a
plain checkout behaves exactly like `main`.

Read `BENCHMARK_RESULTS.md` for the full-length Evergreen results, the
regression analysis, and the go/no-go verdict. `RUST_CORE_SPIKE.md`
records the codec spike this branch builds on.

## Prerequisites

- Rust through rustup (the branch built with 1.100.x). After installing
  rustup, put cargo on PATH in each new shell: `source
  "$HOME/.cargo/env"`.
- Python 3.11 and uv (pyproject.toml pins the uv version). `just
  install` provisions them plus the pre-commit hooks.
- A MongoDB 8.0 deployment. Sessions and transactions need a replica
  set; the run-server recipe below starts one.
- Linux or macOS. The FFI artifact is `libmongodb.so` on Linux and
  `libmongodb.dylib` on macOS.
- The `drivers-evergreen-tools` submodule (the setup scripts and the
  run-server recipe use it): `git submodule update --init --depth 1`.

## Build

From the checkout root:

```
# Pinned uv on PATH, python dependencies, benchmark data.
. .evergreen/scripts/setup-dev-env.sh
bash .evergreen/scripts/setup-tests.sh perf sync
. .evergreen/scripts/test-env.sh
uv sync ${UV_ARGS:-}

# Python-side extensions.
uv pip install --python .venv/bin/python cffi maturin setuptools
export PYMONGO_C_EXT_MUST_BUILD=1
.venv/bin/python _setup.py build_ext -i

# _rbson, targeted at this machine's CPU.
export RUSTFLAGS="-C target-cpu=native"
.venv/bin/maturin develop --release -m rust/bson/Cargo.toml
```

`PYMONGO_C_EXT_MUST_BUILD=1` makes a failed C extension build fatal.
Set it every time: `uv sync` can serve a cached pure-Python pymongo
wheel, and a missing `_cbson` surfaces later as a confusing
differential-gate failure.

Then build the FFI driver core (a shallow clone, about two minutes):

```
git clone --depth 1 -b ffi-python-6301 \
  https://github.com/blink1073/mongo-rust-driver.git \
  ../mongo-rust-driver-ffi
cd ../mongo-rust-driver-ffi
cargo build --release --features ffi -p mongodb
export LIBMONGODB_PATH="$PWD/target/release/libmongodb.so"
cd -
```

`LIBMONGODB_PATH` is how every command below finds the driver core.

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
LIBMONGODB_PATH="$LIBMONGODB_PATH" .venv/bin/python -m pytest \
  test/test_native_ffi_sync.py test/test_native_ffi_async.py -q
```

### TLS

The functional tests above run plaintext. TLS is verified separately
against a `requireTLS` replica set using the repo's test
certificates (`test/certificates/`):

```
rm -rf /tmp/opencode/tlsrs0 && mkdir -p /tmp/opencode/tlsrs0
mongod --replSet tlsrs --port 27777 --bind_ip localhost \
  --dbpath /tmp/opencode/tlsrs0 \
  --tlsMode requireTLS --tlsCertificateKeyFile test/certificates/server.pem \
  --tlsCAFile test/certificates/ca.pem \
  --tlsAllowConnectionsWithoutCertificates \
  --fork --logpath /tmp/opencode/tlsrs0/mongod.log
mongosh "mongodb://localhost:27777/?tls=true&tlsCAFile=test/certificates/ca.pem" \
  --quiet --eval 'rs.initiate({_id:"tlsrs", members:[{_id:0, host:"localhost:27777"}]})'
```

Then exercise the native clients with the camelCase TLS kwargs this
layer maps (`tls`, `tlsCAFile`, `tlsCertificateKeyFile`,
`tlsAllowInvalidCertificates`): ping, insert/find, a multi-batch
cursor, and a committed transaction over TLS for both the sync and
async clients; plus the negative checks — an untrusted CA must fail
closed with `ServerSelectionTimeoutError`, and
`tlsAllowInvalidCertificates=true` must bypass it. Verified
2026-12-15 against mongod 8.0.40 (5/5 checks) with rustls inside
`libmongodb`. Known TLS gaps, matching the core-owned-I/O model: no
`ssl.SSLContext` injection, no OCSP or CRL, and the FFI's
`tlsAllowInvalidHostnames` field is only expressible when the core is
built with `openssl-tls`.

## Benchmark

The base arm runs plain PyMongo. The native arm adds the selector
variables and `LIBMONGODB_PATH`:

```
# Base arm
TEST_PATH="$TEST_PATH" .venv/bin/python -m pytest \
  test/performance/perf_test.py -m perf -q

# Native arm
PYMONGO_NATIVE=1 BSON_IMPL=rust LIBMONGODB_PATH="$LIBMONGODB_PATH" \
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

Two micro-benchmarks measure single-operation costs:

```
# FFI call overhead. No server needed.
LIBMONGODB_PATH="$LIBMONGODB_PATH" .venv/bin/python \
  test/performance/ffi_overhead_microbench.py

# Handoff decomposition: run_command and find_one under the three
# runtime modes. Needs the server. The multi and spin arms work with
# the default build; the affinity arm needs libmongodb built from the
# ffi-thread-affinity branch.
PYMONGO_NATIVE=1 BSON_IMPL=rust LIBMONGODB_PATH="$LIBMONGODB_PATH" \
  .venv/bin/python test/performance/ffi_affinity_microbench.py
```

The runtime modes are env-gated: the default build is the multi arm,
`MONGODB_FFI_SPIN=1` selects the spin arm, and
`MONGODB_FFI_CURRENT_THREAD_RUNTIME=1` selects the affinity arm.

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

# Handoff micro-check (multi, spin, and affinity arms, ~15 min).
evergreen patch -p mongo-python-driver -v native-rust-stack-perf-sync \
  -t all -f -y --param FFI_BRANCH=ffi-thread-affinity \
  --param AFFINITY_MICRO=1

# py-spy native profiles of the hot sync benchmarks.
evergreen patch -p mongo-python-driver -v native-rust-stack-profile \
  -t all -f -y
```

The sync and async full-length tasks run in parallel on separate hosts
and take roughly 2.5 and 5.5 hours. Benchmark knobs override the
defaults at patch time, so `--param NUM_ITERATIONS=10 --param
MIN_ITERATION_TIME=3 --param MAX_ITERATION_TIME=6` produces a quick
approximation tier.

## Selector semantics and known gaps

`PYMONGO_NATIVE=1` replaces `pymongo.MongoClient` and
`pymongo.AsyncMongoClient` with the native implementations at import
time and forces `BSON_IMPL=rust`; it refuses `BSON_IMPL=c`. With the
selector off, the checkout behaves byte-for-byte like `main`.

Known gaps, each with a drafted RUST ticket: fork-safety (the mp.Pool
benchmarks skip on the native arm), GridFS (the FFI surface has none),
the result-lifetime contract, InsertMany error mapping, and command
monitoring. CSOT is not supported: the `timeout=` operation deadline
is a design non-goal for a Rust-backed driver, and the native methods
currently swallow it silently (fail-fast planned for PYTHON-6162);
connectTimeoutMS, socketTimeoutMS, and serverSelectionTimeoutMS stay
wired. Client-level and collection-level `bulk_write` run mixed,
cross-namespace operation mixes through the server-side `bulkWrite`
command (MongoDB 8.0+) in one round trip, ordered or unordered;
ordered all-insert batches keep the batched insert_many path.
`BENCHMARK_RESULTS.md` lists the measured impact and the ticket list.
