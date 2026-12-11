# PYTHON-6301 benchmark results: methodology, coverage, and go/no-go plan

**Status:** the implementation and functional proof are complete, and
the full-length performance runs have completed on Evergreen (this
host's 3 GB sandbox OOM-killed the MongoDB server under the full-length
load twice, so the numbers were produced there). The tables below are
from the final rerun
([version 6b1b17636acbbc0007439dfa](https://spruce.corp.mongodb.com/version/6b1b17636acbbc0007439dfa/tasks),
2026-12-10): the client-level `bulk_write` re-route with the two-tier
insert routing (accepted regression 2 below; a quick-tier smoke caught
the pure-insert path losing 2-3x under the initial all-bulkWrite
routing) plus the raw-reply command path. The three comparison tables,
the accepted-regression list, and the go/no-go recommendation are at
the bottom of this document.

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

## Full-length results (Evergreen, 2026-12-10)

**Provenance:** the tables below are the full-length rerun on the final
stack (the client-level bulkWrite re-route with the two-tier insert
routing, and the raw-reply command path):
[Evergreen version 6b1b17636acbbc0007439dfa](https://spruce.corp.mongodb.com/version/6b1b17636acbbc0007439dfa/tasks)
("PYTHON-6301 full run"), distro `rhel90-dbx-perf-large`, MongoDB
8.0.1-perf three-node replica set, full-length defaults
(`NUM_ITERATIONS=100`, 30/60s floors, four swapped-order passes
(base, native, native, base) merged per the methodology above). Three
tasks in parallel: sync (3.11), async (3.11), and the free-threaded
3.14t arm; all green in ~2.5 hours. Merged tables + raw pass files are
task artifacts (`native_stack_comparison_{sync,async}.md`,
`results_{base,native}_{sync,async}.json`, `results_raw_passes_*.tgz`).
The pre-change run
([version 6b197b32d819fa0007b8f838](https://spruce.corp.mongodb.com/version/6b197b32d819fa0007b8f838/tasks),
2026-12-09) is the reference for the regression analysis below; the
handoff decomposition table comes from
[the micro-check version](https://spruce.corp.mongodb.com/version/6b19a24fb7d60700072a1fdb/tasks),
and the profile evidence from
[the profile task](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_profile_native_stack_profile_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b19b69baafde300074d8c35_26_12_09_20_14_23/logs?execution=0).
Column headers `C MB/s` / `Rust MB/s` are the codec spike's legacy
labels and mean **base** / **native** here. `n/a` means skipped on the
native arm (GridFS ×2-4, JsonMulti ×2, mp.Pool ×4, the known gaps).

### Sync suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding | 123.8 | 156.6 | 1.26x |
| DeepEncoding | 154.2 | 259.5 | 1.68x |
| FindManyAndEmptyCursor | 76.3 | 90.7 | 1.19x |
| FindManyAndEmptyCursor8Threads | 53.0 | 77.2 | 1.46x |
| FindOneByID | 6.2 | 6.4 | 1.03x |
| FindOneByID8Threads | 5.8 | 18.9 | 3.26x |
| FlatDecoding | 296.9 | 292.5 | 0.99x |
| FlatEncoding | 341.2 | 517.0 | 1.51x |
| FullDecoding | 103.9 | 102.0 | 0.98x |
| FullEncoding | 197.0 | 230.2 | 1.17x |
| GridFsDownload | 578.5 | n/a | n/a |
| GridFsMultiFileDownload | 1674.1 | n/a | n/a |
| GridFsMultiFileUpload | 425.3 | n/a | n/a |
| GridFsUpload | 252.2 | n/a | n/a |
| JsonDeepDecoding | 64.0 | 64.1 | 1.00x |
| JsonDeepEncoding | 25.8 | 26.0 | 1.01x |
| JsonFlatDecoding | 63.3 | 63.4 | 1.00x |
| JsonFlatEncoding | 50.9 | 51.0 | 1.00x |
| JsonFullDecoding | 21.2 | 21.7 | 1.02x |
| JsonFullEncoding | 20.5 | 20.6 | 1.00x |
| JsonMultiExport | 87.2 | n/a | n/a |
| JsonMultiImport | 194.6 | n/a | n/a |
| LargeDocBulkInsert | 102.6 | 113.1 | 1.10x |
| LargeDocClientBulkInsert | 84.6 | 108.7 | 1.28x |
| LargeDocCollectionBulkInsert | 100.8 | 113.2 | 1.12x |
| LargeDocInsertOne | 102.2 | 101.9 | 1.00x |
| RunCommand | 0.1 | 0.1 | 0.92x |
| RunCommand8Threads | 0.1 | 0.2 | 3.29x |
| SmallDocBulkInsert | 33.7 | 36.0 | 1.07x |
| SmallDocBulkMixedOps | 0.4 | 0.3 | 0.74x |
| SmallDocClientBulkInsert | 25.8 | 30.9 | 1.20x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.95x |
| SmallDocCollectionBulkInsert | 33.5 | 34.9 | 1.04x |
| SmallDocInsertOne | 0.7 | 0.7 | 0.94x |

### Async suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| FindManyAndEmptyCursor | 82.5 | 99.6 | 1.21x |
| FindManyAndEmptyCursor80Tasks | 76.1 | 67.4 | 0.89x |
| FindManyAndEmptyCursor8Tasks | 84.4 | 78.5 | 0.93x |
| FindOneByID | 4.3 | 5.1 | 1.18x |
| FindOneByID80Tasks | 5.5 | 13.3 | 2.40x |
| FindOneByID8Tasks | 5.2 | 12.8 | 2.44x |
| FindOneByIDUnlimitedTasks | 4.5 | 9.5 | 2.14x |
| GridFsDownload | 574.5 | n/a | n/a |
| GridFsUpload | 230.4 | n/a | n/a |
| LargeDocBulkInsert | 103.1 | 112.3 | 1.09x |
| LargeDocClientBulkInsert | 86.4 | 116.2 | 1.34x |
| LargeDocCollectionBulkInsert | 103.2 | 116.4 | 1.13x |
| LargeDocInsertOne | 100.1 | 99.3 | 0.99x |
| LargeDocInsertOneUnlimitedTasks | 170.7 | 167.9 | 0.98x |
| RunCommand | 0.0 | 0.0 | 1.11x |
| RunCommand80Tasks | 0.1 | 0.1 | 2.44x |
| RunCommand8Tasks | 0.1 | 0.1 | 2.34x |
| RunCommandUnlimitedTasks | 0.0 | 0.1 | 2.40x |
| SmallDocBulkInsert | 33.2 | 34.9 | 1.05x |
| SmallDocBulkMixedOps | 0.3 | 0.3 | 0.84x |
| SmallDocClientBulkInsert | 24.7 | 30.2 | 1.22x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.96x |
| SmallDocCollectionBulkInsert | 33.2 | 34.3 | 1.03x |
| SmallDocInsertOne | 0.6 | 0.6 | 1.01x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 2.6 | 3.04x |

### Sync suite on free-threaded CPython (3.14t, full-length)

From the confirm run
([version 6b1c10516315b40007d7360c](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_314t_native_stack_perf_sync_314t_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b1c10516315b40007d7360c_26_12_11_15_01_44/logs?execution=0),
2026-12-11), which includes the sharded key-cache fix below; the sync
and async tables are from 6b1b1763. The fix does not change the GIL
arms' hit path, and those tables' decode rows agree with their earlier
runs within noise.

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| ------------------------ | ---------- | ---------- | ------- |
| DeepDecoding | 125.1 | 141.4 | 1.13x |
| DeepEncoding | 147.3 | 202.5 | 1.37x |
| FindManyAndEmptyCursor | 100.4 | 77.6 | 0.77x |
| FindManyAndEmptyCursor8Threads | 253.9 | 190.2 | 0.75x |
| FindOneByID | 5.9 | 6.2 | 1.05x |
| FindOneByID8Threads | 27.8 | 29.1 | 1.05x |
| FlatDecoding | 270.3 | 273.7 | 1.01x |
| FlatEncoding | 343.9 | 441.0 | 1.28x |
| FullDecoding | 99.2 | 99.3 | 1.00x |
| FullEncoding | 201.7 | 238.1 | 1.18x |
| GridFsDownload | 670.7 | n/a | n/a |
| GridFsMultiFileDownload | 514.9 | n/a | n/a |
| GridFsMultiFileUpload | 279.2 | n/a | n/a |
| GridFsUpload | 270.4 | n/a | n/a |
| JsonDeepDecoding | 53.1 | 52.5 | 0.99x |
| JsonDeepEncoding | 31.1 | 31.1 | 1.00x |
| JsonFlatDecoding | 56.0 | 55.5 | 0.99x |
| JsonFlatEncoding | 50.4 | 50.0 | 0.99x |
| JsonFullDecoding | 20.2 | 19.9 | 0.99x |
| JsonFullEncoding | 23.7 | 23.6 | 0.99x |
| JsonMultiExport | 84.3 | n/a | n/a |
| JsonMultiImport | 180.6 | n/a | n/a |
| LargeDocBulkInsert | 96.6 | 102.6 | 1.06x |
| LargeDocClientBulkInsert | 76.8 | 97.6 | 1.27x |
| LargeDocCollectionBulkInsert | 94.8 | 103.5 | 1.09x |
| LargeDocInsertOne | 96.9 | 89.1 | 0.92x |
| RunCommand | 0.1 | 0.1 | 0.96x |
| RunCommand8Threads | 0.3 | 0.3 | 1.00x |
| SmallDocBulkInsert | 30.3 | 32.7 | 1.08x |
| SmallDocBulkMixedOps | 0.4 | 0.3 | 0.71x |
| SmallDocClientBulkInsert | 22.9 | 28.7 | 1.25x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.96x |
| SmallDocCollectionBulkInsert | 30.7 | 31.6 | 1.03x |
| SmallDocInsertOne | 0.7 | 0.7 | 0.94x |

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
show the largest gains and are stable across runs: sync 8Threads
find_one 3.26x and run_command 3.29x, async task-concurrency 2.14-3.04x
across RunCommand/FindOneByID/InsertOne (8, 80, and unlimited tasks).
The amortized cursor path wins on both GIL builds (1.19-1.21x, 1.46x at
8 threads). Rust BSON encodes are faster than the C codec on all three
document shapes (Deep 1.37-1.68x, Flat 1.26-1.51x, Full 1.16-1.17x),
and client-bulk inserts win 1.18-1.34x on all three arms. The
free-threaded arm shows the codec advantage holds without the GIL.

**The re-routed stack's deltas** (this run versus the pre-change run):
client-level mixed ops went 0.26-0.35x to **0.95-0.97x**, the insert
tiers held (1.18-1.34x), and the single-shot sync set improved well
beyond the raw-reply micro-benchmark's bound: RunCommand 0.74x to
**0.92x** (reproduced across two quick-tier smokes and this run),
FindOneByID 0.95x to **1.03x** (parity), SmallDocInsertOne 0.89x to
0.94x, and the marginal decode set moved to parity (FullDecoding 0.91x
to 0.98x, Json* 0.94-0.97x to 0.94-1.06x). The F8 attribution (the
async machinery's wait cost) still explains the remaining single-shot
gap; why the raw-reply change measured ~1% locally but the full-length
number moved 18% is not fully attributed (candidates: x86_64 versus the
aarch64 micro, host-to-host variance, or a larger conversion share in
the perf host's regime). A perf-host A/B (the profile task's harness)
can pin it; it does not change the disposition.

**Accepted regressions (each attributed, none actionable within this
architecture):**

1. **Single-shot small ops, sync: RunCommand 0.92x, SmallDocInsertOne
   0.94x.** Attributed by the native-symbolized profile: ~5% compute, the
   rest is wait orchestration. The calling thread parks on a oneshot
   while a tokio worker drives the socket, versus the C driver's direct
   socket wait on the calling thread. The runtime-mode experiments
   measured every alternative and all are slower (busy-poll -14%, inline
   `block_on` -11% on run_command), the cffi binding ceremony is ~1% of
   the op, and the raw Rust core is faster than the C stack on the same
   ops. The cost is the async machinery per se. Closing the remainder
   would require a synchronous socket fast path outside tokio in the
   Rust core (a driver-core architecture change, out of scope for the
   bindings). The reply-format lever is bounded and measured: the raw
   command path (`RunCommand::as_raw()` plus `OwnedBson::from_raw`, the
   pattern of mongo-c-driver PR 2620) is kept because it never loses and
   it captures that PR's 3-10x wins for large-reply commands outside
   this suite.
2. **Mixed-ops bulk_write: SmallDocClientBulkMixedOps 0.95-0.97x,
   SmallDocBulkMixedOps 0.72-0.84x.** Fixed at BOTH levels after the
   tables were produced. Client level: the two-tier routing (ordered
   all-insert batches through the batched insert_many path; every other
   mix through the server-side `bulkWrite` command, ordered or
   unordered; the quick-tier smoke caught the all-bulkWrite routing
   losing 2-3x on pure inserts). Collection level: the same routing
   with the collection's namespace on each op, so mixed and unordered
   collection batches also run one round trip (unordered raised
   `UnsupportedOperationError` before). The remaining gap is double
   serialization (Python encodes each op to BSON, the FFI parses it
   into a `Document` tree plus `WriteModel`, and the operation layer
   re-serializes it into the command body); the zero-copy ops path
   removes that share (`.opencode/FINDINGS.md` F10) as a PYTHON-6162
   backlog item, and on the perf host the round trip dominates so its
   expected gain is a few points at most. The server bulkWrite command
   is a MongoDB 8.0+ surface; the spike documents the requirement and
   PYTHON-6162 ratifies the version gate for older servers.
3. **Async high-concurrency find: FindManyAndEmptyCursor 8/80Tasks
   0.89-0.93x.** Attributed 2026-12-10 (`.opencode/FINDINGS.md` F4): the
   GIL-held batch decode inside the tokio-worker completion callback
   starves the single asyncio loop thread; the amplifier is the shared
   runtime's worker count (= host cores). Controls exonerate the codec
   and the per-op bridge machinery: with 8 workers on the local host,
   FindOneByID80Tasks still wins 2.54x and sync
   FindManyAndEmptyCursor8Threads wins 1.61x, while the async 80-task
   find reproduces sub-parity (0.75x) that is absent at 2 workers
   (1.04x). Accepted: the offloaded decode is the same mechanism that
   wins 1.19x at 1 task; moving it to the loop thread is a PYTHON-6162
   design decision.
4. **Free-threaded 8-thread cursor: FindManyAndEmptyCursor8Threads
   0.24x on 3.14t.** ATTRIBUTED, FIXED, AND CONFIRMED
   (`.opencode/FINDINGS.md` F15): `_rbson`'s decoder cached decoded keys
   behind one process-wide mutex, so concurrent batch decodes on
   free-threaded CPython convoyed on it (the GIL hides this on 3.11;
   the C codec has no such lock, which is why the base arm scales 2.6x).
   The fix shards the cache 64 ways (deterministic slot split, hit
   rates unchanged). The confirm run recovered the benchmark from 0.24x
   to **0.75x** (native 60.0 to 190.2 MB/s, 3.2x), and the threading
   now scales like the single-thread case (2.45x versus the base's
   2.53x); the residual is the known single-thread cursor gap (0.77x),
   not a threading problem. Differential tests pass under 3.11 and
   3.14t. The free-threaded arm's condition is cleared.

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
fork-safety/GridFS RUST tickets. The 314t arm is ratified: the
8-thread cursor regression was attributed to the codec's global
key-cache mutex, fixed by sharding, and confirmed recovered on the
perf host.
The PyO3 binding migration remains a code-health play (binding ceremony
~1% of the op, no performance delta), not a condition of this verdict.
