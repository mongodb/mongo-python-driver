# PYTHON-6301 benchmark results: methodology, coverage, and go/no-go plan

**Status:** the implementation and functional proof are complete on this
branch; the full-length performance runs execute in Evergreen (this
host's 3 GB sandbox OOM-killed the MongoDB server under the full-length
load — twice — so the numbers cannot be produced here). This document
fixes the methodology, records what was measured on this host, and
defines exactly how the numbers will be produced and judged. The
comparison tables and the final go/no-go recommendation land here once
the Evergreen runs complete.

## What the combined stack is

- **Rust driver core over cffi:** `pymongo/native_bindings/` (ported from
  the `jyemin/mongo-python-driver@native-driver` prototype) drives a
  rebuilt `libmongodb` (FFI branch replayed onto driver main 3.10.1,
  plus the ffi-trampoline callback dispatch). Connection pooling, server
  selection, wire protocol, sessions, transactions, and cursors all run
  in Rust.
- **Rust BSON codec over PyO3:** `rust/bson/` (`_rbson`) replaces
  `_cbson` on the batch hot paths. The prototype's `_cnativemodule.c`
  is gone: `_encode_docs_contiguous` and
  `_decode_all_from_ptrs` (BsonArray pointer-array batch decode) now
  live in `_rbson`.
- **Selector:** `PYMONGO_NATIVE=1` in `test/performance/` swaps the
  native clients in before the perf modules import `pymongo`, forcing
  `BSON_IMPL=rust`. Defaults are untouched: `BSON_IMPL` defaults to `c`,
  `PYMONGO_NATIVE` defaults to off, and a plain checkout behaves exactly
  like `main`.

## Methodology (fixed before the runs)

- Full-length runs: `NUM_ITERATIONS=100` (no `FASTBENCH`).
- Swapped-order arms from the codec spike: each arm runs twice in
  alternation (base, native, native, base); each benchmark merges to the
  mean of its two runs to cancel thermal drift.
- Same host for both arms (Evergreen distro), server pinned to one
  replica set, suite run serially.
- Comparison via `tools/compare_bson_perf.py` on the merged means;
  percent delta per benchmark. Raw and merged JSON are committed next to
  this file under `results/`.

## What already ran on this host (FASTBENCH smoke, both arms)

Functional smoke at `FASTBENCH=1` (2 iterations) — the point is the
surface, not the numbers:

- `perf_test.py` base arm: **34/34 passed**.
- `perf_test.py` native arm: **28 passed, 6 skipped** — the four
  mp.Pool parallel benchmarks (fork-safety gap below) and the two
  GridFS benchmarks (GridFSBucket requires a real `pymongo.Database`).
- `async_perf_test.py` base arm: **25/25 passed**.
- `async_perf_test.py` native arm: **23 passed, 2 skipped** (GridFS).

## FFI call-overhead microbenchmark (measured on this host)

`test/performance/ffi_overhead_microbench.py`, 1,000,000 iterations,
best of 5 (Linux aarch64 sandbox):

| Path | ns/call |
|---|---|
| cffi `mongo_noop()` | ~114 |
| cffi `mongo_noop_callback(cb, None)` (callback round trip) | ~410 |
| PyO3 `_rbson._noop()` | ~16 |

Bounds for the integration-model question (PYTHON-6162): a PyO3 driver
wrapper would shed roughly 100 ns per operation call and roughly 400 ns
per operation callback round trip relative to the cffi bridge. Against
per-operation costs in the tens of microseconds, both are noise; this
discharges the constraint that the results must hold under either
integration model.

## March-regression watchlist (explicit)

The March `_cnative` experiment lost: **16%** LargeDocInsertOne, **12%**
SmallDocBulkInsert, **6%** LargeDocBulkInsert, **3%**
FindManyAndEmptyCursor. The combined stack replaces `_cnative` with
`_rbson` (the codec spike measured it at 1.02x-1.71x against C) and
rebatches the encode path. For each watchlist benchmark, the Evergreen
results table states whether the gap closed; any regression beyond the
noise floor gets a profile (`py-spy record` on the single test) and an
attribution to codec, FFI overhead (microbenchmark above), or the Rust
core.

## Go/no-go threshold proposal

**Go requires parity:** every reported benchmark within **±3%** of base
(the observed run-to-run noise after swapped-order merging), with an
explicitly listed accepted-regression set for anything outside that
band, each individually justified. The microbenchmark bounds how the
numbers shift if the wrapper moves from cffi to PyO3, so the verdict
does not depend on which integration model wins.

## Known gaps (each filed as a RUST ticket, label `rust-core`)

1. **Fork-safety:** a process holding a live Rust runtime cannot
   `fork()` — the mp.Pool parallel benchmarks deadlock in forked
   children (global runtime init). Blocks four benchmarks in the native
   arm and any forking deployment.
2. **GridFS:** the FFI surface has no GridFS; `GridFSBucket` requires a
   real `pymongo.Database`. Blocks two benchmarks in the native arm.
3. **`RawElement::value_bytes`** no longer exists in bson-rust main; the
   FFI works around it by slicing a wrapper document. Upstream should
   re-expose a value-bytes accessor.
4. **Result-lifetime contract:** FFI result/error structs live in the
   async task's frame; reading them after the callback returns reads
   freed memory. Needs a documented contract or heap-boxed results.
5. **InsertMany error mapping:** duplicate-key insert-many errors
   surface as `BulkWriteError` with empty `writeErrors` on the Python
   side (Rust maps `ErrorKind::InsertMany`; the Python `_errors.py`
   reads the wrong union branch/fields).
6. **Command monitoring:** the command event handler parameter is
   passed NULL (documented in the prototype as unimplemented; the
   benchmark suite does not exercise it).

## Evergreen runbook

**One-command path (preferred):** the `native-rust-stack` patch-only
variant runs the whole flow — build `libmongodb` and `_rbson`, the
differential codec suite, the functional tests on a replica set, and the
FASTBENCH smokes of both perf suites in both arms:

```
evergreen patch --variant native-rust-stack --task native-stack-test
```

(Prerequisite: the FFI branch must be pushed to the fork —
`blink1073/mongo-rust-driver` branch `ffi-python-6301`; override the
clone source at patch time with `-v FFI_REPO=... -v FFI_BRANCH=...`.)

For the full-length performance numbers (the go/no-go evidence), run the
eight passes on an Evergreen host:

1. Provision: build `libmongodb` per `RUST_CORE_SPIKE.md` Step 1 in the
   task setup, `maturin develop` per Step 2, `TEST_PATH` data per
   Step 3, replica set via `TOPOLOGY=replica_set MONGODB_VERSION=8.0
   just run-server` (or the distro's mongod).
2. Run the eight passes (four sync, four async) exactly as listed in
   `RUST_CORE_SPIKE.md` Step 5.
3. Merge pairs: `.venv/bin/python tools/merge_perf_results.py
   results/results_base_sync_a.json results/results_base_sync_b.json
   results/results_base_sync.json` (and the native/async pairs).
4. Tables: `.venv/bin/python tools/compare_bson_perf.py
   results/results_base_sync.json results/results_native_sync.json`
   (and async); paste into this file and finish the regression analysis
   and the go/no-go verdict.
5. One-time control: FASTBENCH comparison of `main` vs this branch with
   selectors off, confirming the default path did not move.
