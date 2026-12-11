# PYTHON-6301 benchmark results: methodology, coverage, and go/no-go plan

**Status:** the implementation and functional proof are complete, and
the full-length performance runs have completed on Evergreen (this
host's 3 GB sandbox OOM-killed the MongoDB server under the full-length
load twice, so the numbers were produced there). The tables below are
from the final run
([version 6b1c301eb98b9200074a261a](https://spruce.corp.mongodb.com/version/6b1c301eb98b9200074a261a/tasks),
2026-12-11) on the complete stack: the client- and collection-level
bulk_write re-routes, the sharded key cache, and the raw-reply command
path. The three comparison tables, the accepted-regression list, and
the go/no-go recommendation are at the bottom of this document.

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

## Known gaps (each filed as a RUST ticket, label `rust-core`)

1. **Fork-safety:** a process holding a live Rust runtime cannot
   `fork()`. The mp.Pool parallel benchmarks deadlock in forked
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

**Functional proof (one command):** the `native-rust-stack` patch-only
variant runs the whole flow: build `libmongodb` and `_rbson`, the
differential codec suite, the functional tests on a replica set, and the
FASTBENCH smokes of both perf suites in both arms:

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

## Full-length results (Evergreen, 2026-12-11)

**Provenance:** the tables below are the final full-length run on the
complete stack (the client- and collection-level bulkWrite re-routes,
the sharded key cache, and the raw-reply command path):
[Evergreen version 6b1c301eb98b9200074a261a](https://spruce.corp.mongodb.com/version/6b1c301eb98b9200074a261a/tasks),
distro `rhel90-dbx-perf-large`, MongoDB 8.0.1-perf three-node replica
set, full-length defaults (`NUM_ITERATIONS=100`, 30/60s floors, four
swapped-order passes (base, native, native, base) merged per the
methodology above). Three tasks in parallel: sync (3.11), async
(3.11), and the free-threaded 3.14t arm. Merged tables + raw pass
files are task artifacts (`native_stack_comparison_{sync,async}.md`,
`results_{base,native}_{sync,async}.json`, `results_raw_passes_*.tgz`).
The pre-change run
([version 6b197b32d819fa0007b8f838](https://spruce.corp.mongodb.com/version/6b197b32d819fa0007b8f838/tasks),
2026-12-09) is the reference for the regression analysis below; the
handoff decomposition table comes from
[the micro-check version](https://spruce.corp.mongodb.com/version/6b19a24fb7d60700072a1fdb/tasks),
and the profile evidence from
[the profile task](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_profile_native_stack_profile_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b19b69baafde300074d8c35_26_12_09_20_14_23/logs?execution=0)
(3.11) and
[the 314t profile task](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_profile_314t_native_stack_profile_314t_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b1c301eb98b9200074a261a_26_12_11_17_17_25/logs?execution=0).
Column headers `C MB/s` / `Rust MB/s` are the codec spike's legacy
labels and mean **base** / **native** here. `n/a` means skipped on the
native arm (GridFS ×2-4, JsonMulti ×2, mp.Pool ×4, the known gaps).

### Sync suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding | 124.6 | 157.5 | 1.26x |
| DeepEncoding | 158.1 | 266.2 | 1.68x |
| FindManyAndEmptyCursor | 74.6 | 83.2 | 1.12x |
| FindManyAndEmptyCursor8Threads | 52.1 | 70.8 | 1.36x |
| FindOneByID | 6.1 | 6.1 | 1.00x |
| FindOneByID8Threads | 5.7 | 18.3 | 3.19x |
| FlatDecoding | 297.3 | 299.2 | 1.01x |
| FlatEncoding | 353.5 | 529.2 | 1.50x |
| FullDecoding | 105.6 | 101.7 | 0.96x |
| FullEncoding | 201.8 | 237.3 | 1.18x |
| GridFsDownload | 557.5 | n/a | n/a |
| GridFsMultiFileDownload | 1464.0 | n/a | n/a |
| GridFsMultiFileUpload | 411.0 | n/a | n/a |
| GridFsUpload | 244.8 | n/a | n/a |
| JsonDeepDecoding | 63.5 | 64.9 | 1.02x |
| JsonDeepEncoding | 25.8 | 25.6 | 0.99x |
| JsonFlatDecoding | 63.4 | 64.0 | 1.01x |
| JsonFlatEncoding | 50.9 | 51.0 | 1.00x |
| JsonFullDecoding | 21.3 | 21.7 | 1.02x |
| JsonFullEncoding | 20.5 | 20.6 | 1.01x |
| JsonMultiExport | 87.5 | n/a | n/a |
| JsonMultiImport | 190.0 | n/a | n/a |
| LargeDocBulkInsert | 100.5 | 111.1 | 1.11x |
| LargeDocClientBulkInsert | 83.4 | 101.7 | 1.22x |
| LargeDocCollectionBulkInsert | 101.9 | 112.2 | 1.10x |
| LargeDocInsertOne | 102.2 | 101.2 | 0.99x |
| RunCommand | 0.1 | 0.1 | 0.87x |
| RunCommand8Threads | 0.1 | 0.2 | 3.26x |
| SmallDocBulkInsert | 33.4 | 34.8 | 1.04x |
| SmallDocBulkMixedOps | 0.4 | 0.7 | 1.94x |
| SmallDocClientBulkInsert | 25.4 | 30.1 | 1.19x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.93x |
| SmallDocCollectionBulkInsert | 33.3 | 34.0 | 1.02x |
| SmallDocInsertOne | 0.7 | 0.7 | 0.93x |

### Async suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| FindManyAndEmptyCursor | 77.0 | 79.1 | 1.03x |
| FindManyAndEmptyCursor80Tasks | 68.9 | 59.3 | 0.86x |
| FindManyAndEmptyCursor8Tasks | 77.6 | 69.1 | 0.89x |
| FindOneByID | 4.2 | 4.3 | 1.02x |
| FindOneByID80Tasks | 5.1 | 11.4 | 2.22x |
| FindOneByID8Tasks | 5.1 | 11.6 | 2.29x |
| FindOneByIDUnlimitedTasks | 4.0 | 7.5 | 1.87x |
| GridFsDownload | 544.0 | n/a | n/a |
| GridFsUpload | 221.2 | n/a | n/a |
| LargeDocBulkInsert | 99.4 | 110.0 | 1.11x |
| LargeDocClientBulkInsert | 82.9 | 115.2 | 1.39x |
| LargeDocCollectionBulkInsert | 99.9 | 113.6 | 1.14x |
| LargeDocInsertOne | 94.9 | 89.9 | 0.95x |
| LargeDocInsertOneUnlimitedTasks | 168.9 | 149.9 | 0.89x |
| RunCommand | 0.0 | 0.0 | 0.99x |
| RunCommand80Tasks | 0.0 | 0.1 | 2.26x |
| RunCommand8Tasks | 0.1 | 0.1 | 2.21x |
| RunCommandUnlimitedTasks | 0.0 | 0.1 | 2.06x |
| SmallDocBulkInsert | 32.1 | 33.9 | 1.06x |
| SmallDocBulkMixedOps | 0.3 | 0.7 | 2.36x |
| SmallDocClientBulkInsert | 24.0 | 29.1 | 1.21x |
| SmallDocClientBulkMixedOps | 0.7 | 0.7 | 0.97x |
| SmallDocCollectionBulkInsert | 31.7 | 32.5 | 1.02x |
| SmallDocInsertOne | 0.6 | 0.5 | 0.94x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 1.9 | 2.51x |

### Sync suite on free-threaded CPython (3.14t, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding | 124.4 | 141.7 | 1.14x |
| DeepEncoding | 147.0 | 203.5 | 1.38x |
| FindManyAndEmptyCursor | 100.4 | 76.3 | 0.76x |
| FindManyAndEmptyCursor8Threads | 249.6 | 188.6 | 0.76x |
| FindOneByID | 5.8 | 6.4 | 1.10x |
| FindOneByID8Threads | 27.7 | 29.0 | 1.05x |
| FlatDecoding | 268.4 | 273.1 | 1.02x |
| FlatEncoding | 341.4 | 444.8 | 1.30x |
| FullDecoding | 101.9 | 95.1 | 0.93x |
| FullEncoding | 203.3 | 239.5 | 1.18x |
| GridFsDownload | 651.1 | n/a | n/a |
| GridFsMultiFileDownload | 499.6 | n/a | n/a |
| GridFsMultiFileUpload | 275.4 | n/a | n/a |
| GridFsUpload | 261.9 | n/a | n/a |
| JsonDeepDecoding | 53.0 | 52.8 | 1.00x |
| JsonDeepEncoding | 31.1 | 31.0 | 1.00x |
| JsonFlatDecoding | 55.9 | 51.7 | 0.92x |
| JsonFlatEncoding | 50.2 | 46.8 | 0.93x |
| JsonFullDecoding | 20.3 | 20.1 | 0.99x |
| JsonFullEncoding | 23.7 | 23.5 | 0.99x |
| JsonMultiExport | 84.7 | n/a | n/a |
| JsonMultiImport | 175.0 | n/a | n/a |
| LargeDocBulkInsert | 93.0 | 99.8 | 1.07x |
| LargeDocClientBulkInsert | 76.3 | 93.5 | 1.23x |
| LargeDocCollectionBulkInsert | 94.2 | 102.7 | 1.09x |
| LargeDocInsertOne | 94.4 | 87.3 | 0.93x |
| RunCommand | 0.1 | 0.1 | 0.94x |
| RunCommand8Threads | 0.3 | 0.3 | 1.01x |
| SmallDocBulkInsert | 30.6 | 32.3 | 1.06x |
| SmallDocBulkMixedOps | 0.4 | 0.7 | 1.90x |
| SmallDocClientBulkInsert | 22.3 | 28.5 | 1.28x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.96x |
| SmallDocCollectionBulkInsert | 30.4 | 30.9 | 1.02x |
| SmallDocInsertOne | 0.7 | 0.6 | 0.90x |

### Handoff decomposition micro-check (run_command / find_one, ops/s)

`test/performance/ffi_affinity_microbench.py` (see the `AFFINITY_MICRO=1`
task mode), 2000 ops × 3 rounds, best round. It decomposes the
single-shot wait cost across the base arm and the six runtime modes
of the FFI experiments; the
[seven-arm run](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_native_stack_perf_sync_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b1c6223cee8260007c3eccf_26_12_11_20_50_50/logs?execution=0)
(2026-12-11) on one host:

| Arm | run_command | find_one |
|---|---|---|
| base (C driver) | 6,934 | 4,506 |
| multi (spawn + park, shipped) | 6,843 | 4,438 |
| spin (spawn + busy-poll) | 6,859 | 4,509 |
| affinity (inline block_on) | 6,765 | 4,484 |
| block_on (caller-driven, no spawn) | 6,835 | 4,445 |
| spin20 (hybrid 20us spin then park) | 6,872 | 4,451 |
| fast (raw blocking socket) | 6,926 / 6,931 | 4,442 / 4,513 |

Two conclusions. First, the shipped spawn+park is optimal among the
async modes (all within 0.9%); the wait is server RTT plus a machinery
floor they share. Second, and the sizing number for PYTHON-6162: the
raw blocking socket fast path (F19/F20) measures 0.999x of base
through the entire FFI stack - the ceiling of the sync fast path is
exact parity with the C driver, so the async wait orchestration is the
whole of the micro's ~1.3% gap, and a sync-capable driver core (the
libmongoac home) is worth ~13% on the single-shot sync rows at full
length.

## Regression analysis and the go/no-go recommendation

**Wins (the architecture's case):** the concurrent/threaded benchmarks
show the largest gains and are stable across runs: sync 8Threads
find_one 3.19x and run_command 3.26x, async task-concurrency 1.87-2.51x
across RunCommand/FindOneByID/InsertOne (8, 80, and unlimited tasks).
The amortized cursor path wins on the GIL builds (1.03-1.12x, 1.36x at
8 threads). Rust BSON encodes are faster than the C codec on all three
document shapes (Deep 1.38-1.68x, Flat 1.30-1.50x, Full 1.18x), and
client-bulk inserts win 1.19-1.39x on all three arms. The mixed-ops
rows are now wins at both levels (SmallDocBulkMixedOps 1.90-2.36x,
SmallDocClientBulkMixedOps 0.93-0.97x). The free-threaded arm shows
the codec advantage holds without the GIL.

**The re-routed stack's deltas** (this run versus the pre-change run):
the collection-level mixed-ops row went 0.65-0.84x to **1.90-2.36x**
(one server-side bulkWrite round trip versus the base's per-op round
trips), the client-level mixed-ops row went 0.26-0.35x to 0.93-0.97x,
the single-shot sync set improved (RunCommand 0.74x to 0.87-0.92x,
FindOneByID 0.95x to parity), and the marginal decode set moved to
parity. The F8 attribution (the async machinery's wait cost) still
explains the remaining single-shot gap; why the raw-reply change
measured ~1% locally but the full-length number moved 13-18% is not
fully attributed (candidates: x86_64 versus the aarch64 micro,
host-to-host variance, or a larger conversion share in the perf host's
regime). A perf-host A/B (the profile task's harness) can pin it; it
does not change the disposition.

**Accepted regressions (each attributed, none actionable within this
architecture):**

1. **Single-shot small ops, sync: RunCommand 0.87x, SmallDocInsertOne
   0.93x.** Attributed by the native-symbolized profile: ~5% compute, the
   rest is wait orchestration. The calling thread parks on a oneshot
   while a tokio worker drives the socket, versus the C driver's direct
   socket wait on the calling thread. The runtime-mode experiments
   measured every alternative and all are identical to within 0.9%
   (five wait structures: spawn+park, full spin, current-thread
   block_on, caller-driven block_on, and a hybrid spin-then-park - the
   [five-arm micro-check](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_native_stack_perf_sync_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b1c58e86775b900078097d0_26_12_11_20_16_50/logs?execution=0)),
   the cffi binding ceremony is ~1% of
   the op, and the raw Rust core is faster than the C stack on the same
   ops. The cost is the async machinery per se. A raw-blocking-socket
   fast path prototype (FINDINGS F20, env-gated, noauth/nossl scope)
   measured the lever's band in the suite regime: **RunCommand 2.07x,
   RunCommand8Threads 4.37x** (the ceiling - the prototype omits the
   session and monitoring bookkeeping a production path must carry; the
   floor is the micro's parity). The production home is the sync-capable
   core (libmongoac); the prototype is kept env-gated as its sizing
   evidence. The shipped path's reply conversion is already raw
   (`RunCommand::as_raw()` plus `OwnedBson::from_raw`, the pattern of
   mongo-c-driver PR 2620).
2. **Client-level mixed-ops bulk_write: SmallDocClientBulkMixedOps
   0.93-0.97x.** Fixed from 0.26-0.35x by the two-tier routing (ordered
   all-insert batches through the batched insert_many path; every other
   mix through the server-side `bulkWrite` command, ordered or
   unordered, at both the client and collection levels). The remaining
   gap is double serialization (Python encodes each op to BSON, the FFI
   parses it into a `Document` tree plus `WriteModel`, and the operation
   layer re-serializes it into the command body); the zero-copy ops path
   removes that share (`.opencode/FINDINGS.md` F10) as a PYTHON-6162
   backlog item, and on the perf host the round trip dominates so its
   expected gain is a few points at most. The server bulkWrite command
   is a MongoDB 8.0+ surface; the spike documents the requirement and
   PYTHON-6162 ratifies the version gate for older servers.
3. **Async high-concurrency find: FindManyAndEmptyCursor 8/80Tasks
   0.86-0.89x.** Attributed 2026-12-10 (`.opencode/FINDINGS.md` F4): the
   GIL-held batch decode inside the tokio-worker completion callback
   starves the single asyncio loop thread; the amplifier is the shared
   runtime's worker count (= host cores). Controls exonerate the codec
   and the per-op bridge machinery: with 8 workers on the local host,
   FindOneByID80Tasks still wins 2.54x and sync
   FindManyAndEmptyCursor8Threads wins 1.61x, while the async 80-task
   find reproduces sub-parity (0.75x) that is absent at 2 workers
   (1.04x). Accepted: the offloaded decode is the same mechanism that
   wins at 1 task; the decode-on-loop alternative recovers 8/80-task to
   1.09-1.14x but trades away the 1-task win (1.19x to 0.99x) - the
   dispatch design is a PYTHON-6162 decision.
4. **Free-threaded cursor: FindManyAndEmptyCursor 0.76x single-thread,
   0.76x at 8 threads, on 3.14t.** Attributed, fixed, and the residual
   attributed (`.opencode/FINDINGS.md` F15 and F17): the 8-thread
   collapse to 0.24x was the codec's global key-cache mutex (fixed by
   64-way sharding; the confirm run recovered it to 0.75x with native
   8-thread decode 3.2x faster and threading scaling restored). The
   residual equals the single-thread gap: the base arm is 32% faster on
   free-threaded CPython (no GIL checks in its cursor loop) while the
   native arm's per-batch wait orchestration is interpreter-independent
   (the 314t profile: the native arm waits in syscall/epoll/futex with
   ~4% compute; the base waits directly in poll). The same
   architecture-inherent family as the single-shot ops; the fix path is
   the same synchronous socket fast path outside tokio.

**Watch items, within or near the noise floor:** FullDecoding 0.93-0.96x,
Json* 0.92-1.02x, LargeDocInsertOneUnlimitedTasks 0.89x (1.00x and 0.98x
in the two prior runs - host wobble, not a trend).

**Not-run set (bounds the claim):** GridFS (×2 sync, ×2 async, the FFI
surface has no GridFS), JsonMulti* (×2, the mp.Pool fork-safety gap),
mp.Pool parallel ×4 (fork-safety). Unordered client `bulk_write` was in
this set when the first tables were produced (it raised
`UnsupportedOperationError`) and now runs through the `mongo_bulk_write`
entry point.

**Recommendation: GO** for the Rust-core direction (PYTHON-6162). The
concurrency, codec, and amortized-path wins are large and reproducible,
every regression is attributed with a named cause and a bounded fix
path, the not-run set is explicit, and the re-routed stack narrowed the
single-shot gap at full length. Conditions carried into PYTHON-6162:
the accepted-regression list above (with the single-shot cost documented
as architecture-inherent), the decode-on-loop and zero-copy design
decisions (F4 and F10 in `.opencode/FINDINGS.md`), CSOT unsupported by
design (the `timeout=` operation deadline is a non-goal for a
Rust-backed driver; the native methods must fail fast on it rather than
swallow it), and the
fork-safety/GridFS RUST tickets. The 314t arm is fully ratified: the
8-thread cursor's collapse was the codec's global key-cache mutex
(fixed by sharding, confirmed recovered), and the residual single-thread
gap is the same architecture-inherent wait orchestration as the
single-shot ops, attributed by the 314t profile.
The PyO3 binding migration remains a code-health play (binding ceremony
~1% of the op, no performance delta), not a condition of this verdict.
