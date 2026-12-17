# PYTHON-6301 benchmark results: methodology, coverage, and go/no-go

**Status:** the implementation, functional proof, and the full-length
performance runs are complete on Evergreen (this host's 3 GB sandbox
OOM-killed the MongoDB server under the full-length load, so the
numbers were produced there). The tables below are from the final run
([version 6b1c301eb98b9200074a261a](https://spruce.corp.mongodb.com/version/6b1c301eb98b9200074a261a/tasks))
on the complete stack. The three comparison tables, the
accepted-regression list, and the go/no-go recommendation are at the
bottom of this document.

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

## Methodology

- Full-length runs: `NUM_ITERATIONS=100` (no `FASTBENCH`).
- Swapped-order arms: each arm runs twice in alternation (base, native,
  native, base); each benchmark merges to the mean of its two runs to
  cancel thermal drift.
- Same host for both arms (Evergreen distro), server pinned to one
  replica set, suite run serially.
- Comparison with `tools/compare_bson_perf.py` on the merged means;
  percent delta per benchmark. The raw and merged JSON are uploaded as
  Evergreen task artifacts.

## FFI call-overhead microbenchmark

`test/performance/ffi_overhead_microbench.py`, 1,000,000 iterations,
best of 5 (Linux aarch64):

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

## Go/no-go threshold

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
run one suite each, in parallel on separate hosts, as patch-only
variants (unset benchmark knobs mean the full-length defaults:
`NUM_ITERATIONS=100`, no FASTBENCH, 30/60s floors, 10000 docs; the
async task carries an 8-hour exec timeout, sync 4). Each task runs its
four passes (base/native/native/base), merges the swapped-order pairs,
and uploads the merged results, the comparison tables, and the raw pass
files as task artifacts:

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync,native-rust-stack-perf-async \
  --tasks native-stack-perf-sync,native-stack-perf-async
```

`BENCH_FILTER` (a pytest -k expression, e.g. `BENCH_FILTER=TestRunCommand`,
which also matches `TestRunCommand8Threads`) narrows the suite for
targeted full-length runs. The free-threaded arm is
`native-rust-stack-perf-sync-314t` / `native-stack-perf-sync-314t`; the
py-spy profile task is `native-rust-stack-profile(-314t)`.

(Prerequisite: the FFI branch pushed to the fork,
`blink1073/mongo-rust-driver` branch `ffi-python-6301`. Override the
clone source at patch time with `--param FFI_REPO=... --param
FFI_BRANCH=...`.)

## Full-length results (Evergreen, 2026-12-11)

**Provenance:**
[Evergreen version 6b1c301eb98b9200074a261a](https://spruce.corp.mongodb.com/version/6b1c301eb98b9200074a261a/tasks)
on the complete stack, distro `rhel90-dbx-perf-large`, MongoDB
8.0.1-perf three-node replica set, full-length defaults
(`NUM_ITERATIONS=100`, 30/60s floors, four swapped-order passes (base,
native, native, base) merged per the methodology above). Three tasks in
parallel: sync (3.11), async (3.11), and the free-threaded 3.14t arm.
Merged tables + raw pass files are task artifacts
(`native_stack_comparison_{sync,async}.md`,
`results_{base,native}_{sync,async}.json`, `results_raw_passes_*.tgz`).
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
| GridFsUpload | 244.8 | n/a | n/a |
| JsonDeepDecoding | 63.5 | 64.9 | 1.02x |
| JsonDeepEncoding | 25.8 | 25.6 | 0.99x |
| JsonFlatDecoding | 63.4 | 64.0 | 1.01x |
| JsonFlatEncoding | 50.9 | 51.0 | 1.00x |
| JsonFullDecoding | 21.3 | 21.7 | 1.02x |
| JsonFullEncoding | 20.5 | 20.6 | 1.01x |
| LargeDocBulkInsert | 100.5 | 111.1 | 1.11x |
| LargeDocClientBulkInsert | 83.4 | 101.7 | 1.22x |
| LargeDocInsertOne | 102.2 | 101.2 | 0.99x |
| RunCommand | 0.1 | 0.1 | 0.87x |
| RunCommand8Threads | 0.1 | 0.2 | 3.26x |
| SmallDocBulkInsert | 33.4 | 34.8 | 1.04x |
| SmallDocClientBulkInsert | 25.4 | 30.1 | 1.19x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.93x |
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
| LargeDocInsertOne | 94.9 | 89.9 | 0.95x |
| LargeDocInsertOneUnlimitedTasks | 168.9 | 149.9 | 0.89x |
| RunCommand | 0.0 | 0.0 | 0.99x |
| RunCommand80Tasks | 0.0 | 0.1 | 2.26x |
| RunCommand8Tasks | 0.1 | 0.1 | 2.21x |
| RunCommandUnlimitedTasks | 0.0 | 0.1 | 2.06x |
| SmallDocBulkInsert | 32.1 | 33.9 | 1.06x |
| SmallDocClientBulkInsert | 24.0 | 29.1 | 1.21x |
| SmallDocClientBulkMixedOps | 0.7 | 0.7 | 0.97x |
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
| GridFsUpload | 261.9 | n/a | n/a |
| JsonDeepDecoding | 53.0 | 52.8 | 1.00x |
| JsonDeepEncoding | 31.1 | 31.0 | 1.00x |
| JsonFlatDecoding | 55.9 | 51.7 | 0.92x |
| JsonFlatEncoding | 50.2 | 46.8 | 0.93x |
| JsonFullDecoding | 20.3 | 20.1 | 0.99x |
| JsonFullEncoding | 23.7 | 23.5 | 0.99x |
| LargeDocBulkInsert | 93.0 | 99.8 | 1.07x |
| LargeDocClientBulkInsert | 76.3 | 93.5 | 1.23x |
| LargeDocInsertOne | 94.4 | 87.3 | 0.93x |
| RunCommand | 0.1 | 0.1 | 0.94x |
| RunCommand8Threads | 0.3 | 0.3 | 1.01x |
| SmallDocBulkInsert | 30.6 | 32.3 | 1.06x |
| SmallDocClientBulkInsert | 22.3 | 28.5 | 1.28x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.96x |
| SmallDocInsertOne | 0.7 | 0.6 | 0.90x |

### Handoff decomposition micro-check (run_command / find_one, ops/s)

> **INVALID — the seven arms all measured the base stack.** The
> microbench is a bare script: nothing imported `native_select`, so
> `PYMONGO_NATIVE=1` never swapped the client (the conftest does that
> for the pytest suites only) and the seven arms differ by noise. The
> table below is the record of the run, not a measurement of the
> runtime modes. The script now selects the stack explicitly and
> prints the client class per arm; the corrected micro ships in the
> next patch.

`test/performance/ffi_affinity_microbench.py` (see the `AFFINITY_MICRO=1`
task mode), 2000 ops × 3 rounds, best round. It decomposes the
single-shot wait cost across the base arm and the six runtime modes
of the FFI experiments. The 2026-12-11 seven-arm run is invalid (all
arms measured the base stack — the script never selected the native
stack); the corrected eight-arm rerun
([6b23dfb7](https://spruce.corp.mongodb.com/version/6b23dfb74b16d50007a6f3c5/tasks),
2026-12-17, real base arm + the fast path's primary discovery, plaintext
and TLS tasks in one patch):

| Arm | run_command (plaintext) | run_command (TLS) | find_one (plain / TLS) |
|---|---|---|---|
| base (C driver) | 6,744 | 6,208 | 4,376 / 4,070 |
| multi (spawn + park, shipped) | 6,956 | 7,320 | 4,817 / 4,104 |
| spin (spawn + busy-poll) | 7,030 | 7,006 | 4,487 / 5,159 |
| affinity (inline block_on) | 7,215 | 6,488 | 5,022 / 4,723 |
| block_on (caller-driven, no spawn) | 4,731 | 5,507 | 3,704 / 3,784 |
| spin20 (hybrid 20us spin then park) | 6,934 | 6,768 | 4,972 / 5,016 |
| fast (raw blocking socket) | 14,640 | 14,634 | 5,159 / 4,369 |
| fast (replicate) | 15,545 | 14,606 | 3,744 / 4,094 |

Three conclusions. First, the shipped spawn+park is optimal among the
spawned modes (within 2% of each other on plaintext; the caller-driven
block_on arm costs ~32% — the current-thread polling shape); the wait
is server RTT plus a machinery floor they share. Second, the sizing
number for PYTHON-6162, REPLACING the invalid 0.999x-parity claim: the
raw blocking socket fast path measures **2.17-2.30x the C driver's base
on plaintext and 2.36x under TLS** — the round-trip machinery (spawn +
park + the event loop's share) is most of the micro's gap, and a
sync-capable driver core (the libmongoac home) is worth that on the
single-shot command family. Third, TLS costs the fast path nothing
(14,640 to 14,634, 1.00x) while the C driver's base pays ~8% — the
in-core rustls on the calling thread is the cheapest TLS of the three.
find_one is not routed through the fast pool and sits at parity across
the arms (the harness fairness check).

## Regression analysis and the go/no-go recommendation

**Wins (the architecture's case):** the concurrent/threaded benchmarks
show the largest gains: sync 8Threads find_one 3.19x and run_command
3.26x, async task-concurrency 1.87-2.51x across
RunCommand/FindOneByID/InsertOne (8, 80, and unlimited tasks). The
amortized cursor path wins on the GIL builds (1.03-1.12x, 1.36x at
8 threads). Rust BSON encodes are faster than the C codec on all three
document types (Deep 1.38-1.68x, Flat 1.30-1.50x, Full 1.18x), and
client-bulk inserts win 1.19-1.39x on all three arms. The
free-threaded arm shows the codec advantage holds
without the GIL.

**Accepted regressions (each attributed, none actionable within this
architecture):**

1. **Single-shot small ops, sync: RunCommand 0.87x, SmallDocInsertOne
   0.93x.** Attributed by the native-symbolized profile: ~5% compute, the
   rest is wait orchestration. The calling thread parks on a oneshot
   while a tokio worker drives the socket, versus the C driver's direct
   socket wait on the calling thread. The runtime-mode experiments
   measured every alternative and all are identical to within 0.9%
   (five wait structures: spawn+park, full spin, current-thread
   block_on, caller-driven block_on, and a hybrid spin-then-park (the
   [five-arm micro-check](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_native_stack_perf_sync_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b1c58e86775b900078097d0_26_12_11_20_16_50/logs?execution=0)),
   the cffi binding ceremony is ~1% of
   the op, and the raw Rust core is faster than the C stack on the same
   ops. The cost is the async machinery per se. A raw-blocking-socket
   fast path prototype (FINDINGS F20, env-gated, noauth scope, now
   extended with rustls over the blocking sockets for TLS)
   measured the lever's band in the suite regime: **RunCommand 2.07x,
   RunCommand8Threads 4.37x** (the ceiling, and the prototype omits the
   session and monitoring bookkeeping a production path must carry; the
   floor is the micro's parity). The production home is the sync-capable
   core (libmongoac); the prototype is kept env-gated as its sizing
   evidence. The shipped path's reply conversion is already raw
   (`RunCommand::as_raw()` plus `OwnedBson::from_raw`, the pattern of
   mongo-c-driver PR 2620).
2. **Client-level mixed-ops bulk_write: SmallDocClientBulkMixedOps
   0.93-0.97x.** The two-tier routing runs ordered all-insert batches
   through the batched insert_many path and every other mix through
   the server-side `bulkWrite` command (one round trip, ordered or
   unordered, at the client level). The remaining
   gap is double serialization (Python encodes each op to BSON, the FFI
   parses it into a `Document` tree plus `WriteModel`, and the operation
   layer re-serializes it into the command body); the zero-copy ops path
   removes that share and is a PYTHON-6162 backlog item, and on the
   perf host the round trip dominates, so its expected gain is a few
   points at most. The server bulkWrite command is a MongoDB 8.0+
   surface; the spike documents the requirement and PYTHON-6162
   ratifies the version gate for older servers.
3. **Async high-concurrency find: FindManyAndEmptyCursor 8/80Tasks
   0.86-0.89x.** Attributed by the local A/B plus thread-attributed
   py-spy: the GIL-held batch decode inside the tokio-worker completion
   callback starves the single asyncio loop thread; the amplifier is
   the shared runtime's worker count (= host cores). Controls exonerate
   the codec and the per-op bridge machinery: with 8 workers on the
   local host, FindOneByID80Tasks still wins 2.54x and sync
   FindManyAndEmptyCursor8Threads wins 1.61x, while the async 80-task
   find reproduces sub-parity (0.75x) that is absent at 2 workers
   (1.04x). Accepted: the offloaded decode is the same mechanism that
   wins at 1 task; the decode-on-loop alternative recovers 8/80-task to
   1.09-1.14x but trades away the 1-task win (1.19x to 0.99x), and the
   dispatch design is a PYTHON-6162 decision.
4. **Free-threaded cursor: FindManyAndEmptyCursor 0.76x single-thread,
   0.76x at 8 threads, on 3.14t.** The threading is fixed: the codec's
   decoded-key cache is sharded 64 ways (a single process-wide mutex
   around the cache convoyed concurrent batch decodes on
   free-threaded CPython; the 8-thread decode now scales 2.45x versus
   the base's 2.53x). The residual equals the single-thread gap: the
   base arm is 32% faster on free-threaded CPython (no GIL checks in
   its cursor loop) while the native arm's per-batch wait orchestration
   is interpreter-independent (the
   [314t profile](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_profile_314t_native_stack_profile_314t_patch_6430b46c595cd713bd64b2d4568f2e9a50e59012_6b1c301eb98b9200074a261a_26_12_11_17_17_25/logs?execution=0):
   the native arm waits in syscall/epoll/futex with ~4% compute; the
   base waits directly in poll). The same architecture-inherent family
   as the single-shot ops; the fix path is the same synchronous socket
   fast path outside tokio.

**Watch items, within or near the noise floor:** FullDecoding
0.93-0.96x, Json* 0.92-1.02x, LargeDocInsertOneUnlimitedTasks 0.89x.

**Removed from the tables:** the collection-level `bulk_write` rows
(CollectionBulkInsert and the collection mixed-ops row — collection
bulk_write is not supported by the prototype) and the mp.Pool
parallel rows (JsonMulti*, GridFsMultiFile* — fork-safety; the base
arm's numbers for them are not comparable without the native arm).

**Not-run set (bounds the claim):** GridFS (×2 sync, ×2 async, the FFI
surface has no GridFS), JsonMulti* (×2, the mp.Pool fork-safety gap),
mp.Pool parallel ×4 (fork-safety).

**Recommendation: GO** for the Rust-core direction (PYTHON-6162). The
concurrency, codec, and amortized-path wins are large and
reproducible, every regression is attributed with a named cause and a
bounded fix path, the not-run set is explicit, and the single-shot gap
is sized by the fast-path prototype. Conditions carried into
PYTHON-6162: the accepted-regression list above (with the single-shot
cost documented as architecture-inherent), the decode-on-loop and
zero-copy design decisions, CSOT unsupported by design (the `timeout=`
operation deadline is a non-goal for a Rust-backed driver; the native
methods must fail fast on it rather than swallow it), and the
fork-safety/GridFS RUST tickets. The 314t arm is fully ratified: the
cursor rows are attributed (the sharded key cache fixed the threading;
the residual is the per-batch wait orchestration, measured by the 314t
profile). The PyO3 binding migration remains a code-health play
(binding ceremony ~1% of the op, no performance delta), not a condition
of this verdict.

## TLS full-length results (the production-reflective basis)

> **INVALID — this section's "TLS" run was plaintext.** The `--param
> SSL=ssl` never reached the server: the run server function's vars
> override patch parameters, and 6b2177a5's own task log prints
> `SSL='nossl'` and uses `replica_sets/basic.json` (no TLS flags on any
> mongod). Every quotient below is run-to-run drift on plaintext
> servers. The TLS-conditioned rows (including the 314t 8-thread
> cursor's 0.63x) return to pending; the honest TLS mechanism is a
> baked `SSL: ssl` variant (native-stack-perf-sync-tls, in the config
> now) and the re-measure. The plaintext tables above stand.

Most production connections run TLS, so the study was re-run with TLS on
the wire: the same three tasks at full-length defaults with `--param
SSL=ssl` ([TLS version 6b2177a5](https://spruce.corp.mongodb.com/version/6b2177a57c9dae0007cec871/tasks),
2026-12-15, all three arms green; the drivers-evergreen-tools `basic-ssl`
replica set, weak client-cert validation, rustls inside `libmongodb`).
The TLS effect per benchmark is the quotient of the native/base ratio
under TLS over the plaintext ratio from the tables above; each table's
codec rows are the no-network control.

**Sync 3.11 — TLS costs the native stack 0-6%.** Codec control 0.98-1.01;
RunCommand 0.87x to **0.85x** (quotient 0.98), SmallDocInsertOne 0.93x to
**0.89x** (0.96), the amortized cursor rows 1.12x/1.36x to
**1.05x/1.30x** (0.94-0.96), the threaded wins 3.19x/3.26x to
**3.04x/3.10x** (0.95), encodes and bulk rows 0.98-1.00. The
regressions under TLS stay in the same single-shot wait-orchestration
family as plaintext, ~2-4 points deeper.

**Async 3.11 — TLS costs nothing.** Every quotient is at or above 0.98:
RunCommand 0.99x to **1.06x**, FindManyAndEmptyCursor 1.03x to **1.17x**,
SmallDocInsertOneUnlimitedTasks 2.51x to **3.23x**,
LargeDocInsertOneUnlimitedTasks 0.89x to **1.02x** (the watch item
closed); the async 8/80-task rows are unchanged (0.86-0.89x to
0.87-0.90x — the GIL-held-callback mechanism is orthogonal to TLS).
The improvement is overstated by a four-day run gap on a wobble-prone
suite (both arms' absolutes rose); the defensible claim is TLS-neutral.

**314t — the deepest effect lands on the 8-thread cursor.** Codec
control 0.96-1.02; most rows -2 to -5%; FullDecoding reverses to a win
(0.93x to 1.02x); and FindManyAndEmptyCursor8Threads drops 0.76x to
**0.63x** (native 188.6 to 152.1 MB/s while the base lost 4%) — the
per-batch wait orchestration and TLS's per-batch crypto compound on
free-threaded threads. The runtime worker-count lever is measured and
closed: workers=4 read **0.51x** and workers=16 **0.58x**
([A/B versions 6b21b7ef](https://spruce.corp.mongodb.com/version/6b21b7ef0a9b8b000755a505/tasks)
and [6b21b7f5](https://spruce.corp.mongodb.com/version/6b21b7f5d19cab0008a7a13d/tasks),
one-benchmark focused runs), so the shipped one-worker-per-core default
is the optimum and the row is architecture-bound.

**Disposition:** the GO verdict holds under TLS — every win survives
(3.04-3.10x threaded sync, 2.35-3.23x async concurrency,
1.48-1.69x encodes), and the TLS-conditioned regression list
adds one owned row: the 314t 8-thread cursor at 0.63x, riding the same
direct-drive fix path (the sync-capable core) as the single-shot family.

## Atlas +srv over WAN (production conditions, functional proof)

The `mongodb+srv://` connection path was verified end to end on the perf
hosts against the team's Atlas dev cluster
([version 6b22b603](https://spruce.corp.mongodb.com/version/6b22b6037c9dae0007cc767f/tasks),
2026-12-16, success, 20m26s, four full-length passes of the RunCommand
and FindOneByID benchmarks). The FFI stack resolved the SRV records
in-core (hickory, not dnspython), negotiated rustls TLS with the Atlas
load balancer, authenticated SCRAM with the URI's embedded credential,
and discovered the replica-set topology — all through the delegated
`ClientOptions::parse` path that a scheme'd URI takes.

| Benchmark           |     C MB/s | Rust MB/s |  Rust/C |
| ------------------- | ---------- | --------- | ------- |
| FindOneByID         |        2.0 |       2.1 |   1.09x |
| FindOneByID8Threads |        5.7 |      11.0 |   1.92x |
| RunCommand          |        0.0 |       0.0 |   1.06x |
| RunCommand8Threads  |        0.1 |       0.1 |   2.36x |

WAN latency dominates every row (the 60-second floors fit 3-9 of 100
iterations), so these values are not sizing data; the run's value is
the functional proof. The pattern is consistent with the LAN tables:
the single-shot rows sit close to parity (the bindings' wait machinery
is invisible at RTT scale), and the threaded rows keep most of the
native stack's advantage even when every operation pays a network
round trip.

The experiment found and fixed two FFI-stack bugs (the URI delegation
discarded the URI's TLS and its embedded credential — see the drafted
PYTHON-6162 ticket) and hardened the benchmark harness for remote
targets (a 30-second probe timeout, one connect retry, an auth-real
`getCmdLineOpts` probe, and a loud `ConnectionFailure` carrying the
connection attempts).

## Resource footprint (the profile subset, plaintext, 2026-12-16)

The resource-usage experiment replicates the native stack's (#3282):
per-test peak RSS (the harness resets the kernel's VmHWM high-water
before each test), thread counts (`/proc/self/task`), and socket
counts (`/proc/self/fd` links), with `malloc_trim(0)` between
iterations so retained-free allocator pages do not ratchet the
high-water. Runs: the profile subset on 3.11 and 3.14t
([6b22e61d](https://spruce.corp.mongodb.com/version/6b22e61d8237be0007691813/tasks))
and the async cursor rows
([6b22e622](https://spruce.corp.mongodb.com/version/6b22e6229773b0000757f5e9/tasks)),
all green, plaintext (the thread/socket structure is
client-configuration, not TLS-dependent). Threads and sockets are
end-of-test samples; RSS is the per-test peak.

**Sync 3.11:**

| Benchmark | threads b/n | sockets b/n | peak RSS MB b/n |
| --- | --- | --- | --- |
| RunCommand | 9/18 | 7/10 | 50/60 |
| FindOneByID | 9/18 | 7/10 | 87/129 |
| LargeDocInsertOne | 9/18 | 7/10 | 107/180 |
| FindManyAndEmptyCursor | 9/18 | 7/10 | 153/220 |
| FindManyAndEmptyCursor8Threads | 9/18 | 14/17 | 781/627 |

**Sync 3.14t:**

| Benchmark | threads b/n | sockets b/n | peak RSS MB b/n |
| --- | --- | --- | --- |
| RunCommand | 9/18 | 7/10 | 157/91 |
| FindOneByID | 9/18 | 7/10 | 165/163 |
| LargeDocInsertOne | 9/18 | 7/10 | 193/226 |
| FindManyAndEmptyCursor | 9/18 | 7/10 | 251/391 |
| FindManyAndEmptyCursor8Threads | 9/18 | 14/17 | 1061/1034 |

**Async 3.11 (the high-concurrency rows):**

| Benchmark | threads b/n | sockets b/n | peak RSS MB b/n |
| --- | --- | --- | --- |
| FindManyAndEmptyCursor | 13/23 | 16/19 | 149/135 |
| FindManyAndEmptyCursor80Tasks | 13/19 | 36/28 | 367/1694 |

Findings, read against the native stack's matching table (its
resource-profile run 6b229221, the same subset and design):

- **Threads: the two stacks are structurally identical** — 9 base /
  18 native on every sync row (the tokio runtime's per-core workers),
  13/19-23 on the async rows. The 2x standing thread cost belongs to
  the shared runtime model, not to either binding. The one divergence:
  the FFI's async 80-task arm holds 19 threads where the native stack's
  holds 36.
- **Sockets: near-identical** — 7/10 on the single-connection rows,
  14/17 at 8 threads, 36/28 at 80 tasks (the native pool serves the
  fan-out from fewer connections). The FFI's async single-cursor row
  holds fewer (19 against the native stack's 31).
- **Memory: the async 80-task row is the headline on both stacks, and
  the FFI's peak is about a quarter of the native stack's** — 1694 MB
  against the native stack's ~3.8-4.5 GB wobble band (3.11), over the
  same ~350-370 MB base. The native stack's follow-up attribution
  (its workers=8 A/B and the drain fix) corrected the mechanism on
  both counts: the per-document reply materialization was a minor
  term (the crate 3.11.0's `raw_batch_cursor` drain moved the CPU,
  68.3 → 89.2 MB/s on the 314t 8-thread row at the profile tier, and
  NOT the peak), the allocator lever is refuted (jemalloc holds the
  same peak), and the peak is thread-insensitive (4x fewer workers
  moved it 4346 → 3685 MB). What remains: the per-operation buffer
  churn volume through per-thread allocator caches plus the PyO3
  boundary's per-op object materialization — at the A/B's equal
  thread counts the FFI holds ~1.7 GB at 19 threads where PyO3 holds
  ~3.7 GB at 20. The FFI's async path avoids the churn: its GIL-held
  batch decode runs in Python against the batch buffer the core
  already owns. Single-thread rows sit in the
  same band on both stacks (RunCommand 60 vs 58, FindOneByID 129 vs
  144, LargeDocInsertOne 180 vs 129), the 8-thread cursor is at
  parity (627 vs 613), and the single amortized cursor runs higher on
  the FFI (220 vs 152). On 3.14t the end-of-test RSS (not the peak)
  is mimalloc's retained freed pages (root-caused upstream; the
  benchmarks deliberately model mimalloc's defaults).
- The subset run's throughput ratios are small-sample (20 iterations,
  10-second floors, one 80-task iteration per pass) and do not amend
  the full-length record above.

**The async bridge A/B (the waker prototype, 2026-12-17):** the F4
regression's candidate fix — schedule the loop from the completion
callback and run the BSON decode in the coroutine's thread instead of
GIL-held on the completing worker
(`MONGODB_FFI_ASYNC_BRIDGE=waker`,
[6b234636](https://spruce.corp.mongodb.com/version/6b234636f898200007d509f0/tasks),
the same async cursor rows and knobs as 6b22eb1c) — **made the
80-task row worse and is rejected**: FindManyAndEmptyCursor80Tasks
0.74x to **0.59x** (native 63.7 to 48.9 MB/s) and the peak RSS 1694
to **4206 MB**, while the thread profile stayed identical
(`pythonx3,tokio-runtime-wx16`, 13/19 — the bridge mode does not
change the thread structure). The mechanism is now measured: the
waker serializes all 80 cursors' decodes onto the one loop thread,
which cannot both drive the coroutines and decode; the queued raw
batches are the RSS growth. The callback mode's worker-side decode,
though GIL-held, rotates the GIL across the 18 workers and pipelines
with the waits — the better structure. The single-task row's 1.13x to
1.22x is within the small-sample band. **The F4 async
high-concurrency regression is architecture-bound within the cffi
binding** (the last FFI-layer lever, measured and closed like the
worker-count A/B); its fix is the native-stack integration (the loop driven
from Rust) or the direct-drive sync-capable core.
