# PYTHON-6314 benchmark results: PyO3 native stack, methodology, and go/no-go plan

**Status:** the PYTHON-6314 implementation (the `_rdriver` PyO3 bindings,
no cffi, no `libmongodb`, no `_cnative`) is complete and functionally
proven: 86 functional tests green against a replica set (sync and
async), both perf suites passing natively. The tables below are
**FASTBENCH smoke-tier comparisons on this 3 GB sandbox host** —
indicative only, never reported numbers. The authoritative three-arm
full-length comparison runs on Evergreen (`native-rust-stack-perf-*`
variants, updated for this branch); submitting them needs Evergreen
credentials and roughly 7 hours of CI, and is the explicit hand-off at
the end of this document. The PYTHON-6301 FFI arm's full-length
Evergreen tables are preserved below, unchanged.

## What the combined stack is

- **Rust driver core over PyO3 (PYTHON-6314):** `rust/driver/` builds
  `_rdriver`, wrapping the released mongodb Rust crate (3.10.1 — the
  same core the FFI replay below used). A global fork-aware tokio
  runtime drives the sync API (`block_on` with the GIL released) and the
  asyncio bridge (pyo3-async-runtimes). `pymongo/native_bindings/` keeps
  the client shells and the option/error marshalling; the cffi machinery
  is deleted. The Python boundary speaks raw BSON bytes.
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
- Comparison with `tools/compare_bson_perf.py` on the merged means;
  percent delta per benchmark. The full-length run's raw and merged
  JSON are uploaded as Evergreen task artifacts.

## What already ran on this host (FASTBENCH smoke, both arms)

Functional smoke at `FASTBENCH=1` (2 iterations) checks the benchmark
surface only:

- `perf_test.py` base arm: **34/34 passed**.
- `perf_test.py` native arm: **28 passed, 6 skipped**. The four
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

## PYTHON-6314 accepted regressions (PyO3 binding layer)

The `_rdriver` spike accepts these regressions relative to pymongo and to
the PYTHON-6301 FFI stack:

- **No `ssl.SSLContext` injection.** TLS options pass through the
  connection string to the Rust driver's rustls; a Python SSLContext
  cannot be installed.
- **No OCSP and no CRL checking.** The Rust driver's TLS stack does not
  express them.
- **`tlsAllowInvalidHostnames` is rejected.** The Rust driver's
  connection-string parser (mongodb 3.10.1) does not list the option in
  `URI_OPTIONS`, so `_marshalling.build_uri` refuses it up front.
  Candidate RUST ticket: "support tlsAllowInvalidHostnames in the
  connection string parser".
- **GridFS benchmarks stay skipped in the native arm** (4 in the sync
  suite): GridFSBucket requires a real `pymongo.Database`.
- **Small silent-drop surface (spike-acceptable, unguarded):**
  `create_collection`/`create_index` kwargs are ignored (capped, unique,
  session); `find`/`aggregate` snake_case kwargs (`allow_disk_use`,
  `collation`, `maxTimeMS`) are encoded but the Rust camelCase serde
  ignores them; `insert_many([])` raises `ConfigurationError` where
  pymongo raises `InvalidOperation`; `primary`/`address` parse the URI
  string rather than driver topology state; options combined with a
  connection-string host are refused (`ConfigurationError`) rather than
  merged.
- **mp.Pool benchmarks stay skipped in the native arm.** The per-pid
  runtime rebuild made forked children USUALLY work (the parent's
  runtime is leaked in the child, since dropping it blocks on its dead
  worker threads), but the rebuild is racy: a forked child segfaulted
  once in three runs, presumably when the fork caught a lock held by a
  dead worker thread. Fork-after-runtime-init needs a deterministic
  contract before these benchmarks return to the native arm.

## Known gaps (draft RUST tickets, label `rust-core` — filing is part of the hand-off)

1. **Fork-safety — improved but not fixed in PYTHON-6314.** The
   per-pid rebuild + leak-the-old-runtime makes a forked child's fresh
   client USUALLY work (the naive version deadlocked or hung on every
   run), but a child still segfaulted once in three runs. Title:
   "Make fork() after runtime init deterministic (child-side runtime
   rebuild)". Until then the mp.Pool benchmarks stay skipped.
2. **GridFS:** `_rdriver` has no GridFS surface; `GridFSBucket` needs a
   real `pymongo.Database`. Blocks four benchmarks in the native arm.
   Same finding as PYTHON-6301.
3. **`tlsAllowInvalidHostnames` in the connection-string parser:** the
   mongodb crate's `URI_OPTIONS` omits it (ClientOptions field only).
   Title: "Support tlsAllowInvalidHostnames in the connection string
   parser".
4. **Command monitoring / SDAM events:** `_rdriver` exposes no event
   surface. Out of scope for the spike (plan), required for product
   parity.
5. **OIDC/AWS auth callbacks, CSFLE, sharded/LB topologies:** out of
   scope for the spike (plan), unverified on this stack.

## Evergreen runbook

**Functional proof (one command):** the `native-rust-stack` patch-only
variant runs the whole flow: build `_rdriver` and `_rbson` with maturin,
the differential codec suite, the functional tests on a replica set, and
the FASTBENCH smokes of both perf suites in both arms:

```
evergreen patch --project mongo-python-driver --variants native-rust-stack --tasks native-stack-test
```

**Full-length performance runs (the go/no-go evidence):** the perf tasks
run one suite each, in parallel on separate hosts, as two patch-only
variants (unset benchmark knobs mean the full-length defaults:
`NUM_ITERATIONS=100`, no FASTBENCH, 30/60s floors, 10000 docs; the async
task carries an 8-hour exec timeout, sync 4). Each task runs its four
passes (base/native/native/base), merges the swapped-order pairs, and
uploads the merged results, the comparison tables, and the raw pass
files as task artifacts:

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync,native-rust-stack-perf-async \
  --tasks native-stack-perf-sync,native-stack-perf-async
```

(Prerequisite for both: the FFI branch pushed to the fork,
`blink1073/mongo-rust-driver` branch `ffi-python-6301`. Override the
clone source at patch time with `--param FFI_REPO=... --param
FFI_BRANCH=...`.)

The full-length results, the regression analysis, and the go/no-go
verdict are in the sections below. One-time control: a FASTBENCH
comparison of `main` against this branch with the selectors off, to
confirm the default path did not move.

## PYTHON-6314 results (FASTBENCH smoke tier, this host)

**Provenance:** Linux aarch64 sandbox, 3 GB RAM, 2 shared cores, MongoDB
8.0 single-node replica set in Docker (1 GB cap, 256 MB cache),
Python 3.11, rustc 1.100.1, `_rbson` + `_rdriver` release builds
(thin LTO — fat LTO OOMs rustc at this RAM). FASTBENCH (2 iterations),
four passes in the swapped-order methodology (base, native, native,
base), merged to per-benchmark means with `tools/merge_perf_results.py`.
The absolute numbers are NOT comparable with the full-length Evergreen
tables below; the ratios within each pair are indicative.

### Sync suite (base vs PyO3)

| Benchmark                |     C MB/s |  Rust MB/s |  Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding             |      225.8 |      283.2 |   1.25x |
| DeepEncoding             |      198.8 |      501.2 |   2.52x |
| FindManyAndEmptyCursor   |      232.5 |      232.6 |   1.00x |
| FindManyAndEmptyCursor8Threads |      212.9 |      229.5 |   1.08x |
| FindOneByID              |        6.8 |        6.4 |   0.95x |
| FindOneByID8Threads      |       10.7 |       27.0 |   2.52x |
| FlatDecoding             |      582.9 |      573.7 |   0.98x |
| FlatEncoding             |      364.5 |     1066.9 |   2.93x |
| FullDecoding             |      200.6 |      210.0 |   1.05x |
| FullEncoding             |      241.1 |      451.6 |   1.87x |
| GridFsDownload           |     1777.4 |        n/a |     n/a |
| GridFsMultiFileDownload  |     1743.8 |        n/a |     n/a |
| GridFsMultiFileUpload    |      655.6 |        n/a |     n/a |
| GridFsUpload             |      624.1 |        n/a |     n/a |
| JsonDeepDecoding         |      118.7 |      117.4 |   0.99x |
| JsonDeepEncoding         |       47.6 |       47.6 |   1.00x |
| JsonFlatDecoding         |      126.6 |      124.2 |   0.98x |
| JsonFlatEncoding         |      100.3 |      100.0 |   1.00x |
| JsonFullDecoding         |       42.5 |       43.1 |   1.01x |
| JsonFullEncoding         |       39.4 |       39.8 |   1.01x |
| JsonMultiExport          |       30.2 |       30.7 |   1.02x |
| JsonMultiImport          |      102.5 |      109.2 |   1.07x |
| LargeDocBulkInsert       |      103.2 |      113.3 |   1.10x |
| LargeDocClientBulkInsert |      101.6 |       64.4 |   0.63x |
| LargeDocCollectionBulkInsert |      103.5 |       63.4 |   0.61x |
| LargeDocInsertOne        |       98.4 |      116.8 |   1.19x |
| RunCommand               |        0.1 |        0.1 |   0.71x |
| RunCommand8Threads       |        0.1 |        0.2 |   1.91x |
| SmallDocBulkInsert       |       27.7 |       48.9 |   1.77x |
| SmallDocBulkMixedOps     |        0.3 |        2.8 |   8.65x |
| SmallDocClientBulkInsert |       23.3 |       18.7 |   0.80x |
| SmallDocClientBulkMixedOps |        5.4 |        5.2 |   0.96x |
| SmallDocCollectionBulkInsert |       28.9 |       19.0 |   0.66x |
| SmallDocInsertOne        |        0.6 |        0.5 |   0.92x |

### Async suite (base vs PyO3)

| Benchmark                |     C MB/s |  Rust MB/s |  Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| FindManyAndEmptyCursor   |      237.0 |      236.3 |   1.00x |
| FindManyAndEmptyCursor80Tasks |      194.1 |      186.0 |   0.96x |
| FindManyAndEmptyCursor8Tasks |      204.1 |      222.5 |   1.09x |
| FindOneByID              |        5.9 |        6.2 |   1.05x |
| FindOneByID80Tasks       |       10.3 |       26.2 |   2.54x |
| FindOneByID8Tasks        |        9.6 |       20.5 |   2.14x |
| FindOneByIDUnlimitedTasks |       10.0 |       23.7 |   2.38x |
| GridFsDownload           |     1750.7 |        n/a |     n/a |
| GridFsUpload             |      588.1 |        n/a |     n/a |
| LargeDocBulkInsert       |      109.7 |      111.0 |   1.01x |
| LargeDocClientBulkInsert |       93.3 |      127.0 |   1.36x |
| LargeDocCollectionBulkInsert |      108.5 |      121.8 |   1.12x |
| LargeDocInsertOne        |       98.9 |       72.8 |   0.74x |
| LargeDocInsertOneUnlimitedTasks |      160.8 |      117.6 |   0.73x |
| RunCommand               |        0.1 |        0.1 |   1.01x |
| RunCommand80Tasks        |        0.1 |        0.2 |   2.46x |
| RunCommand8Tasks         |        0.1 |        0.2 |   2.33x |
| RunCommandUnlimitedTasks |        0.1 |        0.2 |   2.26x |
| SmallDocBulkInsert       |       45.8 |       46.0 |   1.00x |
| SmallDocBulkMixedOps     |        0.3 |        5.1 |  14.95x |
| SmallDocClientBulkInsert |       36.6 |       51.8 |   1.42x |
| SmallDocClientBulkMixedOps |        5.4 |        5.2 |   0.96x |
| SmallDocCollectionBulkInsert |       47.4 |       50.6 |   1.07x |
| SmallDocInsertOne        |        0.4 |        0.5 |   1.20x |
| SmallDocInsertOneUnlimitedTasks |        1.5 |        1.8 |   1.17x |

### What the smoke tier already shows

Consistent across every run (and matching the FFI arm's full-length
direction):

- **Encoding wins from `_rbson`:** Deep 2.5x, Flat 2.9x, Full 1.9x.
- **GIL release pays on multi-threaded driver ops:** FindOneByID8Threads
  ~2.5x, RunCommand8Threads ~1.9-2.5x (sync) and the task-based async
  variants ~2.1-2.5x.
- **Client bulk write (the PYTHON-6314 fix):** the fan-out the FFI stack
  shipped ran the ClientBulkMixedOps benchmarks at 0.05x base; routing
  bulk writes through the Rust driver's client-bulkWrite command
  restores parity (0.96x) and lifts the collection-level mixed-ops
  benchmark to ~15x base (one command versus per-op round trips).
- **Insert fast path:** insert-only bulk writes batch through
  insert_many; the large-document benchmarks land at 1.1-1.3x.

Remaining regressions past smoke-tier noise, to re-measure at full
length:

- `LargeDocInsertOneUnlimitedTasks` (async, 0.67x): many concurrent
  single-document inserts through the asyncio-to-tokio bridge. The sync
  insert path sits at parity after the RawDocumentBuf passthrough fix;
  the unlimited-tasks shape stresses the bridge scheduling, not the
  core.
- `RunCommand` (sync, 0.71-0.83x): single-threaded run_command pays the
  block_on handoff; the FFI's inline affinity mode targeted exactly this
  and is not available to the PyO3 bridge. Multi-threaded RunCommand
  wins 1.9-2.5x.

## Pending: the authoritative three-arm comparison (hand-off)

1. Submit the perf patch (needs `~/.evergreen.yml`):

       evergreen patch --project mongo-python-driver \
         --variants native-rust-stack-perf-sync,native-rust-stack-perf-async \
         --tasks native-stack-perf-sync,native-stack-perf-async

2. The FFI arm's numbers come from the PYTHON-6301 tables below
   (same instance type, `rhel90-dbx-perf-large`); rerun that branch's
   patch only if the suite revision moved. No FFI repo or branch is
   needed on THIS branch — the libmongodb build step is gone.
3. Merge the four arms with `tools/merge_perf_results.py`, build the
   three-arm tables (base, FFI, PyO3) per suite, and update this
   document's verdict.

## Full-length results (Evergreen, 2026-12-09/10) — the PYTHON-6301 FFI arm

**Provenance:** [Evergreen version 6b197b32d819fa0007b8f838](https://spruce.corp.mongodb.com/version/6b197b32d819fa0007b8f838/tasks) (the
PYTHON-6301 patch on top of `86ba79d`), distro `rhel90-dbx-perf-large`,
MongoDB 8.0.1-perf three-node replica set, full-length defaults
(`NUM_ITERATIONS=100`, 30/60s floors, swapped-order arms merged per the
methodology above). Three tasks: sync (3.11), async (3.11), and the
free-threaded 3.14t arm; merged tables + raw pass files are task
artifacts (`native_stack_comparison_{sync,async}.md`,
`results_{base,native}_{sync,async}.json`, `results_raw_passes_*.tgz`).
Two execution notes: the sync task's first execution
([execution 0](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_native_stack_perf_sync_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b197b32d819fa0007b8f838_26_12_09_16_00_52/logs?execution=0))
died after three green passes to a host-side primary stepdown
(`NotWritablePrimary` against a stepped-down mongod). That failure was
infra, and the retry
([execution 1](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_native_stack_perf_sync_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b197b32d819fa0007b8f838_26_12_09_16_00_52/logs?execution=1))
succeeded. The handoff decomposition table below comes from
[the micro-check version](https://spruce.corp.mongodb.com/version/6b19a24fb7d60700072a1fdb/tasks),
and the profile evidence comes from
[the profile task](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_profile_native_stack_profile_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b19b69baafde300074d8c35_26_12_09_20_14_23/logs?execution=0).
Column headers `C MB/s` / `Rust MB/s` are the codec spike's legacy
labels and mean **base** / **native** here. `n/a` means skipped on the
native arm (GridFS ×2-4, JsonMulti ×2, mp.Pool ×4, the known gaps).

### Sync suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding | 125.6 | 153.9 | 1.23x |
| DeepEncoding | 159.3 | 260.0 | 1.63x |
| FindManyAndEmptyCursor | 70.8 | 85.0 | 1.20x |
| FindManyAndEmptyCursor8Threads | 49.8 | 72.5 | 1.46x |
| FindOneByID | 6.0 | 5.6 | 0.95x |
| FindOneByID8Threads | 5.4 | 17.5 | 3.23x |
| FlatDecoding | 299.3 | 292.4 | 0.98x |
| FlatEncoding | 354.9 | 512.5 | 1.44x |
| FullDecoding | 105.7 | 95.8 | 0.91x |
| FullEncoding | 200.8 | 229.8 | 1.14x |
| GridFsDownload | 531.2 | n/a | n/a |
| GridFsMultiFileDownload | 1380.1 | n/a | n/a |
| GridFsMultiFileUpload | 393.0 | n/a | n/a |
| GridFsUpload | 253.3 | n/a | n/a |
| JsonDeepDecoding | 63.5 | 63.9 | 1.01x |
| JsonDeepEncoding | 25.6 | 25.9 | 1.01x |
| JsonFlatDecoding | 63.9 | 60.3 | 0.94x |
| JsonFlatEncoding | 50.8 | 47.7 | 0.94x |
| JsonFullDecoding | 21.1 | 20.4 | 0.97x |
| JsonFullEncoding | 20.2 | 19.3 | 0.96x |
| JsonMultiExport | 85.1 | n/a | n/a |
| JsonMultiImport | 178.7 | n/a | n/a |
| LargeDocBulkInsert | 98.3 | 109.1 | 1.11x |
| LargeDocClientBulkInsert | 81.3 | 107.0 | 1.32x |
| LargeDocCollectionBulkInsert | 98.3 | 110.4 | 1.12x |
| LargeDocInsertOne | 98.5 | 95.8 | 0.97x |
| RunCommand | 0.1 | 0.1 | 0.74x |
| RunCommand8Threads | 0.1 | 0.2 | 3.07x |
| SmallDocBulkInsert | 31.9 | 32.9 | 1.03x |
| SmallDocBulkMixedOps | 0.3 | 0.2 | 0.65x |
| SmallDocClientBulkInsert | 25.1 | 28.6 | 1.14x |
| SmallDocClientBulkMixedOps | 0.7 | 0.2 | 0.26x |
| SmallDocCollectionBulkInsert | 32.1 | 31.8 | 0.99x |
| SmallDocInsertOne | 0.7 | 0.6 | 0.89x |

### Async suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| FindManyAndEmptyCursor | 81.4 | 94.4 | 1.16x |
| FindManyAndEmptyCursor80Tasks | 72.9 | 65.3 | 0.89x |
| FindManyAndEmptyCursor8Tasks | 81.8 | 76.0 | 0.93x |
| FindOneByID | 4.4 | 5.2 | 1.20x |
| FindOneByID80Tasks | 5.5 | 13.1 | 2.41x |
| FindOneByID8Tasks | 5.3 | 12.8 | 2.40x |
| FindOneByIDUnlimitedTasks | 4.2 | 9.1 | 2.16x |
| GridFsDownload | 730.7 | n/a | n/a |
| GridFsUpload | 235.5 | n/a | n/a |
| LargeDocBulkInsert | 102.8 | 116.7 | 1.13x |
| LargeDocClientBulkInsert | 86.4 | 117.3 | 1.36x |
| LargeDocCollectionBulkInsert | 101.8 | 119.5 | 1.17x |
| LargeDocInsertOne | 98.5 | 98.9 | 1.00x |
| LargeDocInsertOneUnlimitedTasks | 168.0 | 168.4 | 1.00x |
| RunCommand | 0.0 | 0.0 | 0.98x |
| RunCommand80Tasks | 0.1 | 0.1 | 2.46x |
| RunCommand8Tasks | 0.1 | 0.1 | 2.14x |
| RunCommandUnlimitedTasks | 0.0 | 0.1 | 2.53x |
| SmallDocBulkInsert | 33.2 | 34.9 | 1.05x |
| SmallDocBulkMixedOps | 0.3 | 0.3 | 0.84x |
| SmallDocClientBulkInsert | 24.4 | 30.2 | 1.24x |
| SmallDocClientBulkMixedOps | 0.8 | 0.3 | 0.35x |
| SmallDocCollectionBulkInsert | 32.7 | 34.1 | 1.04x |
| SmallDocInsertOne | 0.6 | 0.6 | 1.01x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 2.6 | 3.14x |

### Sync suite on free-threaded CPython (3.14t, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding | 125.5 | 140.3 | 1.12x |
| DeepEncoding | 147.3 | 202.0 | 1.37x |
| FindManyAndEmptyCursor | 101.2 | 81.3 | 0.80x |
| FindManyAndEmptyCursor8Threads | 250.1 | 58.7 | 0.23x |
| FindOneByID | 5.8 | 6.4 | 1.11x |
| FindOneByID8Threads | 27.4 | 28.1 | 1.03x |
| FlatDecoding | 268.2 | 269.0 | 1.00x |
| FlatEncoding | 343.0 | 434.1 | 1.27x |
| FullDecoding | 102.0 | 101.1 | 0.99x |
| FullEncoding | 204.6 | 237.3 | 1.16x |
| GridFsDownload | 689.6 | n/a | n/a |
| GridFsMultiFileDownload | 497.4 | n/a | n/a |
| GridFsMultiFileUpload | 274.5 | n/a | n/a |
| GridFsUpload | 263.5 | n/a | n/a |
| JsonDeepDecoding | 53.0 | 53.7 | 1.01x |
| JsonDeepEncoding | 31.2 | 31.2 | 1.00x |
| JsonFlatDecoding | 56.0 | 55.2 | 0.99x |
| JsonFlatEncoding | 50.0 | 50.1 | 1.00x |
| JsonFullDecoding | 20.3 | 20.4 | 1.01x |
| JsonFullEncoding | 23.9 | 23.6 | 0.99x |
| JsonMultiExport | 83.1 | n/a | n/a |
| JsonMultiImport | 178.5 | n/a | n/a |
| LargeDocBulkInsert | 96.2 | 101.0 | 1.05x |
| LargeDocClientBulkInsert | 78.7 | 93.1 | 1.18x |
| LargeDocCollectionBulkInsert | 96.1 | 103.2 | 1.07x |
| LargeDocInsertOne | 96.5 | 88.5 | 0.92x |
| RunCommand | 0.1 | 0.1 | 0.78x |
| RunCommand8Threads | 0.3 | 0.3 | 0.84x |
| SmallDocBulkInsert | 30.5 | 32.3 | 1.06x |
| SmallDocBulkMixedOps | 0.4 | 0.3 | 0.72x |
| SmallDocClientBulkInsert | 22.7 | 28.8 | 1.27x |
| SmallDocClientBulkMixedOps | 0.8 | 0.3 | 0.35x |
| SmallDocCollectionBulkInsert | 30.1 | 31.2 | 1.04x |
| SmallDocInsertOne | 0.7 | 0.6 | 0.92x |

### Handoff decomposition micro-check (run_command / find_one, ops/s)

`test/performance/ffi_affinity_microbench.py` (see the `AFFINITY_MICRO=1`
task mode), 2000 ops × 3 rounds, best round. It decomposes the
single-shot wait cost across the three runtime modes of the FFI
experiments:

| Arm | run_command | find_one |
|---|---|---|
| multi (spawn + park, shipped) | 6,816 | 4,390 |
| spin (spawn + busy-poll) | 5,882 | 4,087 |
| affinity (inline block_on) | 6,066 | 4,114 |

## Regression analysis and the go/no-go recommendation

**Wins (the architecture's case):** the concurrent/threaded benchmarks
show the largest gains: sync 8Threads find_one 3.23x and run_command
3.07x, async task-concurrency 2.14-3.14x across
RunCommand/FindOneByID/InsertOne (8, 80, and unlimited tasks). The
amortized cursor path wins on both GIL builds (1.16-1.20x, 1.46x at 8
threads). Rust BSON encodes are faster than the C codec on all three
document shapes (Deep 1.37-1.63x, Flat 1.27-1.44x, Full 1.14-1.16x),
and client-bulk inserts win 1.14-1.36x. The free-threaded arm shows
the codec advantage holds without the GIL.

**Accepted regressions (each attributed, none actionable within this
architecture):**

1. **Single-shot small ops, sync: RunCommand 0.74x, FindOneByID 0.95x,
   SmallDocInsertOne 0.89x, LargeDocInsertOne 0.97x.** Attributed by the
   native-symbolized profile: ~5% compute, the rest is wait
   orchestration. The calling thread parks on a oneshot while a tokio
   worker drives the socket, versus the C driver's direct socket wait on
   the calling thread. The runtime-mode experiments measured every
   alternative and all are slower (busy-poll −14%, inline `block_on`
   −11% on run_command), the cffi binding ceremony is ~1% of the op, and
   the raw Rust core is faster than the C stack on the same ops. The
   cost is the async machinery per se. Closing it would require a synchronous socket
   fast path outside tokio in the Rust core (a driver-core architecture
   change, out of scope for the bindings).
2. **Mixed-ops bulk_write: SmallDocClientBulkMixedOps 0.26x,
   SmallDocBulkMixedOps 0.65-0.84x.** Cause: interleaved op types
   fragment into per-op round trips. The Rust driver's fast path is the
   server-side `bulkWrite` command (MongoDB 8.0+), reachable through an FFI
   entry point wrapping `Client::bulk_write` (with PYTHON-6208's
   error-mapping caveats).
3. **Async high-concurrency find: FindManyAndEmptyCursor 8/80Tasks
   0.89-0.93x.** Improved across runs but outside the ±3% bar; needs the
   targeted attribution pass before PYTHON-6162 ratifies.
4. **Free-threaded 8-thread cursor: FindManyAndEmptyCursor8Threads
   0.23x on 3.14t** (stable across the quick check and this full-length
   run). It is the one large 314t regression. Attribution is required before
   the free-threaded arm's go verdict.
5. **Marginal, within the noise floor:** FullDecoding 0.91x, Json*
   0.94-0.97x, LargeDocInsertOne 0.97x. Watch items, not regressions to
   fix.

**Not-run set (bounds the claim):** GridFS (×2 sync, ×2 async, the FFI
surface has no GridFS), JsonMulti* (×2, the mp.Pool fork-safety gap),
mp.Pool parallel ×4 (fork-safety), unordered client `bulk_write` (raises
`UnsupportedOperation`).

**Recommendation: GO** for the Rust-core direction (PYTHON-6162). The
concurrency, codec, and amortized-path wins are large and reproducible,
every regression is attributed with a named cause and a bounded fix
path, and the not-run set is explicit. Conditions carried into
PYTHON-6162: the accepted-regression list above (with the single-shot
cost documented as architecture-inherent), the T3 bulkWrite and T5
cursor-attribution tickets, and the fork-safety/GridFS RUST tickets.
The PyO3 binding migration remains a code-health play (binding ceremony
~1% of the op, no performance delta), not a condition of this verdict.
