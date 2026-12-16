# PYTHON-6314 benchmark results: PyO3 native stack, current numbers, and verdict

**Status:** the PYTHON-6314 implementation (the `_rdriver` PyO3 bindings,
no cffi, no `libmongodb`, no `_cnative`) is complete and functionally
proven: 87 functional tests green against a replica set (sync and
async; 2 TLS-environment skips), both perf suites passing natively on
3.11 and free-threaded 3.14t. The tables below are the **current
full-length Evergreen numbers** for the PyO3 arm, all from the full
perf re-price of the current tree
([version 6b219becd19cab0008a51de2](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks),
2026-12-15; sync execution 1 after an infrastructure heartbeat
timeout killed execution 0, async and 314t execution 0 — all
187/178/187 tests green). The FFI comparison arm is tracked separately.
Verdict in one line: **go on all three arms** — the 3.11 sync and
async arms under the ±3% parity threshold with the explicit
accepted-regression list, and the 3.14t arm now clean of regressions
of its own: the full perf re-price of the current tree
([6b219becd19cab0008a51de2](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks),
2026-12-15, key cache at 2048 slots per thread throughout) re-measures
the two 314t cursor rows that regressed at 64 slots as wins
(FindManyAndEmptyCursor 1.17x, 8 threads 1.16x), and the decode rows
hold parity (FlatDecoding 1.01x, FullDecoding 0.99x). The earlier
attributions stand as mechanism knowledge: the decode-path rows'
0.66x/0.79x were the key-cache stripe capacity, and the cursor rows'
0.87x/0.92x carried the binding's per-document batch drain (RUST gap
7) — priced by the fixed-sampling profile runs
([6b216e5c7c9dae0007ce62ef](https://spruce.corp.mongodb.com/version/6b216e5c7c9dae0007ce62ef/tasks)
+ re-run
[6b217941c8b5790007f91995](https://spruce.corp.mongodb.com/version/6b217941c8b5790007f91995/tasks))
and now lifted past parity by the capacity fix; closing the drain
itself needs the crate-level batch-drain API (a driver-core change).

## What the combined stack is

- **Rust driver core over PyO3 (PYTHON-6314):** `rust/driver/` builds
  `_rdriver`, wrapping the released mongodb Rust crate (3.11.0). A
  global fork-aware tokio runtime drives the sync API (`block_on` with
  the GIL released) and the asyncio bridge (pyo3-async-runtimes).
  `pymongo/native_bindings/` keeps the client shells and the
  option/error marshalling. The Python boundary speaks raw BSON bytes:
  commands go out and replies come back as raw documents end to end
  (`run_raw_command` / `.as_raw()`), and `insert_many` walks the
  caller's encoded stream as borrowed views (`PyBackedBytes` +
  `stream_docs`) with the crate's conversion as the only copy.
- **Rust BSON codec over PyO3:** `rust/bson/` (`_rbson`) replaces
  `_cbson` on the batch hot paths, with a per-thread-sharded decoded-key
  cache (see the regression analysis) and raw `PyDict_Next` encode
  iteration matching the C extension's contract.
- **Selector:** `PYMONGO_NATIVE=1` in `test/performance/` swaps the
  native clients in before the perf modules import `pymongo`, forcing
  `BSON_IMPL=rust`. Defaults are untouched: `BSON_IMPL` defaults to `c`,
  `PYMONGO_NATIVE` defaults to off, and a plain checkout behaves exactly
  like `main`.

## Methodology

- Full-length runs: `NUM_ITERATIONS=100` (no `FASTBENCH`).
- Swapped-order arms: each arm runs twice in alternation (base, native,
  native, base); each benchmark merges to the mean of its two runs to
  cancel thermal drift. The merged results, comparison tables, and raw
  pass files upload as Evergreen task artifacts.
- Same host for both arms (Evergreen `rhel90-dbx-perf-large`), server
  pinned to one replica set (MongoDB 8.0.1-perf, three nodes), suite
  run serially.
- Comparison with `tools/compare_bson_perf.py` on the merged means.
- The profile tasks sample with py-spy (`--native --threads`, 25 Hz
  non-blocking — the stop-the-world 200 Hz sampler fell minutes behind
  on the free-threaded hosts and distorted the profiled run; symbols
  kept in both Rust builds) and print a leaf-frame analysis into the
  task log. Profile filenames carry the suite prefix so the sync and
  async suites cannot overwrite each other's files.

## March-regression watchlist (explicit)

The March `_cnative` experiment lost: **16%** LargeDocInsertOne, **12%**
SmallDocBulkInsert, **6%** LargeDocBulkInsert, **3%**
FindManyAndEmptyCursor. The combined stack replaces `_cnative` with
`_rbson` (the codec spike measured it at 1.02x-1.71x against C) and
rebatches the encode path. **Current outcome:** FindManyAndEmptyCursor
at 1.17-1.23x is **closed** (well past its 0.97x March loss);
LargeDocInsertOne reads 0.92-1.03x across the arms — parity on async,
the accepted wait/assembly causes on sync and 314t (attributed by the
314t profile, item 2 below); the bulk rows carry the crate-ingest
floor (accepted regressions below).

## Go/no-go threshold

**Go requires parity:** every reported benchmark within **±3%** of base
(the observed run-to-run noise after swapped-order merging), with an
explicitly listed accepted-regression set for anything outside that
band, each individually justified.

## Full-length results (Evergreen re-price, 2026-12-15)

**Provenance:** the full perf re-price of the current tree (version
[6b219becd19cab0008a51de2](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks):
sync execution 1 (execution 0 died at 31 minutes on an agent heartbeat
timeout — the same infrastructure mode as the December 11 run's first
314t attempt — and the retry is clean), async 2h25m, 314t 1h46m, all
187/178/187 tests green), on `rhel90-dbx-perf-large`, MongoDB
8.0.1-perf three-node replica set, full-length defaults
(NUM_ITERATIONS=100), key cache at 2048 slots per thread throughout.
Every ratio pairs the arms on the same host against the same replica
set. `n/a` marks the known native-arm skips (GridFS ×2-4, JsonMulti
×2).

### Sync suite (3.11): base vs PyO3

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| DeepDecoding | 127.1 | 1.30x |
| DeepEncoding | 159.4 | 1.68x |
| FindManyAndEmptyCursor | 72.8 | 1.20x |
| FindManyAndEmptyCursor8Threads | 50.9 | 1.51x |
| FindOneByID | 6.2 | 0.92x |
| FindOneByID8Threads | 5.6 | 4.00x |
| FlatDecoding | 301.0 | 0.99x |
| FlatEncoding | 354.1 | 1.50x |
| FullDecoding | 104.4 | 1.00x |
| FullEncoding | 197.2 | 1.20x |
| GridFsDownload | 551.6 | n/a |
| GridFsMultiFileDownload | 1367.8 | n/a |
| GridFsMultiFileUpload | 399.2 | n/a |
| GridFsUpload | 242.7 | n/a |
| JsonDeepDecoding | 63.2 | 1.01x |
| JsonDeepEncoding | 25.6 | 1.02x |
| JsonFlatDecoding | 59.0 | 1.07x |
| JsonFlatEncoding | 47.4 | 1.07x |
| JsonFullDecoding | 19.9 | 1.02x |
| JsonFullEncoding | 20.2 | 0.96x |
| JsonMultiExport | 87.7 | n/a |
| JsonMultiImport | 184.0 | n/a |
| LargeDocBulkInsert | 101.4 | 0.75x |
| LargeDocClientBulkInsert | 82.7 | 0.95x |
| LargeDocCollectionBulkInsert | 100.0 | 0.80x |
| LargeDocInsertOne | 100.2 | 0.96x |
| RunCommand | 0.1 | 0.83x |
| RunCommand8Threads | 0.1 | 4.16x |
| SmallDocBulkInsert | 32.9 | 0.81x |
| SmallDocBulkMixedOps | 0.3 | 2.03x |
| SmallDocClientBulkInsert | 25.2 | 1.11x |
| SmallDocClientBulkMixedOps | 0.8 | 0.92x |
| SmallDocCollectionBulkInsert | 32.3 | 0.86x |
| SmallDocInsertOne | 0.7 | 0.87x |


### Async suite (3.11): base vs PyO3

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| FindManyAndEmptyCursor | 83.2 | 1.23x |
| FindManyAndEmptyCursor80Tasks | 76.1 | 1.07x |
| FindManyAndEmptyCursor8Tasks | 84.4 | 0.99x |
| FindOneByID | 4.3 | 1.10x |
| FindOneByID80Tasks | 5.5 | 3.47x |
| FindOneByID8Tasks | 5.2 | 2.72x |
| FindOneByIDUnlimitedTasks | 4.4 | 3.17x |
| GridFsDownload | 584.3 | n/a |
| GridFsUpload | 230.5 | n/a |
| LargeDocBulkInsert | 104.1 | 0.88x |
| LargeDocClientBulkInsert | 87.2 | 1.13x |
| LargeDocCollectionBulkInsert | 104.2 | 0.95x |
| LargeDocInsertOne | 98.0 | 1.03x |
| LargeDocInsertOneUnlimitedTasks | 170.8 | 1.06x |
| RunCommand | 0.0 | 1.15x |
| RunCommand80Tasks | 0.1 | 3.35x |
| RunCommand8Tasks | 0.1 | 2.68x |
| RunCommandUnlimitedTasks | 0.0 | 2.84x |
| SmallDocBulkInsert | 33.1 | 0.88x |
| SmallDocBulkMixedOps | 0.3 | 2.29x |
| SmallDocClientBulkInsert | 24.3 | 1.25x |
| SmallDocClientBulkMixedOps | 0.8 | 0.95x |
| SmallDocCollectionBulkInsert | 32.7 | 0.94x |
| SmallDocInsertOne | 0.6 | 0.94x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 2.77x |


### Sync suite on free-threaded CPython (3.14t): base vs PyO3

From the same re-price run
([6b219becd19cab0008a51de2](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks),
2026-12-15: 1h46m, 187 tests, 0 failures) — the current tree's first
full-length 314t column, and the first at 2048 slots per thread: the
two cursor rows that regressed at 64 slots (0.92x / 0.87x on the
per-thread-stripe run
[6b1c5f8dd0447b000786b40e, execution 1](https://spruce.corp.mongodb.com/version/6b1c5f8dd0447b000786b40e/tasks),
2026-12-12) re-measure as wins here. Both columns come from this run:
its base arm is its own control (same host, same replica set), so the
ratios pair within the run.

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| DeepDecoding | 124.2 | 1.13x |
| DeepEncoding | 149.2 | 1.76x |
| FindManyAndEmptyCursor | 100.5 | 1.17x |
| FindManyAndEmptyCursor8Threads | 251.4 | 1.16x |
| FindOneByID | 5.8 | 1.03x |
| FindOneByID8Threads | 27.5 | 1.15x |
| FlatDecoding | 265.9 | 1.01x |
| FlatEncoding | 338.2 | 1.47x |
| FullDecoding | 101.9 | 0.99x |
| FullEncoding | 200.9 | 1.32x |
| GridFsDownload | 774.5 | n/a |
| GridFsMultiFileDownload | 505.5 | n/a |
| GridFsMultiFileUpload | 274.5 | n/a |
| GridFsUpload | 266.0 | n/a |
| JsonDeepDecoding | 51.4 | 1.01x |
| JsonDeepEncoding | 30.8 | 1.00x |
| JsonFlatDecoding | 54.7 | 1.02x |
| JsonFlatEncoding | 50.6 | 0.99x |
| JsonFullDecoding | 19.6 | 1.02x |
| JsonFullEncoding | 23.3 | 1.01x |
| JsonMultiExport | 86.8 | n/a |
| JsonMultiImport | 181.5 | n/a |
| LargeDocBulkInsert | 97.1 | 0.88x |
| LargeDocClientBulkInsert | 79.1 | 1.14x |
| LargeDocCollectionBulkInsert | 97.5 | 0.95x |
| LargeDocInsertOne | 99.8 | 0.92x |
| RunCommand | 0.1 | 0.89x |
| RunCommand8Threads | 0.3 | 1.11x |
| SmallDocBulkInsert | 31.2 | 0.89x |
| SmallDocBulkMixedOps | 0.4 | 1.93x |
| SmallDocClientBulkInsert | 22.6 | 1.31x |
| SmallDocClientBulkMixedOps | 0.8 | 0.97x |
| SmallDocCollectionBulkInsert | 30.6 | 0.98x |
| SmallDocInsertOne | 0.7 | 0.91x |


### TLS quick tier (3.11 sync, 2026-12-15): base vs PyO3, both over TLS

The first TLS measurement. Run
[6b21907a2277a900085b8847](https://spruce.corp.mongodb.com/version/6b21907a2277a900085b8847/tasks)
(patch `native-stack-perf-sync-tls`, task `native-stack-perf-sync-tls`
— success, 187 tests, 4 passes): the server started with TLS
(`--sslOnNormalPorts`, `test/certificates/server.pem`, the
`basic-ssl.json` orchestration) and both arms connected with
`tls=true` + the client cert (`tlsAllowInvalidCertificates=true`; no
`tlsAllowInvalidHostnames` needed — the cert's SAN covers
localhost/127.0.0.1/::1, so the PyO3 stack's refusal of that option
never bites). Quick-tier knobs (NUM_ITERATIONS=10, MIN=3, MAX=6);
swap-merged C/Rust ratios under TLS read like the plaintext
full-length ratios from the re-price run (DeepDecoding 1.34x vs 1.30x,
DeepEncoding 1.74x vs 1.68x, FlatEncoding 1.59x vs 1.50x,
FindOneByID8Threads 4.18x vs 4.00x, RunCommand8Threads 4.35x vs
4.16x) — the PyO3 advantage holds under TLS.

TLS overhead (base pymongo's C column, this run vs the plaintext
quick tier's C column — same suite, knobs, instance, and server; the
plaintext reference is the 6301-line run
[6b216e8ed3925200077d5c2c](https://spruce.corp.mongodb.com/version/6b216e8ed3925200077d5c2c/tasks),
whose base arm is the same plain pymongo):

| Band | Rows | TLS/plaintext |
| --- | --- | --- |
| Compute-bound (loopback, decode-bound) | codec + JSON rows | 0.97-1.03x — TLS-free |
| Op-latency-bound | FindOneByID 0.89x, SmallDocInsertOne ~0.9x, LargeDocInsertOne 0.92x, LargeDoc bulk 0.93-0.96x | ~5-10% under TLS |
| Chunk-streaming | GridFsDownload 0.76x, GridFsMultiFileDownload 0.70x, GridFsUpload 0.79x | ~20-30% under TLS |

Caveats: quick-tier numbers are 10-iteration, single-host, one run —
the plaintext tier's GridFsMultiFileUpload (163.0 vs the 428 full-length)
and this run's FindManyAndEmptyCursor8Threads C value (76.6 vs 53.6
plaintext — which deflates that row's ratio to 1.17x) show the noise
floor; only the banding above is safe, not individual cells. The Rust
column's TLS-vs-plaintext pairing is missing (no PyO3 plaintext quick
tier exists; the FFI line's plaintext Rust column is a different
stack) — a plaintext `native-rust-stack-perf-sync` quick tier on this
branch completes the pairing if needed.

## Profile attributions (the current profile tasks)

The profile tasks sample the hot rows with py-spy
(`--native --threads`, 25 Hz non-blocking after the fixed-sampling
change — the first 314t attempt at 200 Hz stop-the-world fell "305s
behind in sampling" and distorted the profiled run; debuginfo kept in
both Rust builds). The RunCommand/FindOneByID/LargeDocInsertOne
single-shot profiles are from the verification run
(6b1c326d, 2026-12-11); the cursor-pair and 314t profiles are from the
2026-12-15 fixed-sampling runs — all on the perf hosts.
Findings:

- **Single-shot wait orchestration (RunCommand, the accepted 0.89x
  sync cost):** on the perf host the native arm parks **~61%** of the
  benchmark's time on the `block_on` condvar handoff vs the base arm's
  **~36%** direct socket `poll`, with compute ~6% either way. The
  binding models differ by ~1% of the op; the wait is the architecture.
- **LargeDocInsertOne 3.14t:** the native arm
  parks ~40% on the condvar (base ~27% poll) and spends ~19% in the
  crate's command-assembly `memmove` (base ~8%, inside its own
  slower-but-single-pass encode at ~60%). Same two causes.
- **The key cache's two iterations:** the 3.14t 8-thread cursor
  collapse (0.23-0.24x) was the decode key cache's single process-wide
  mutex — every key of every document became lock ping-pong once
  free-threaded threads decode in parallel. Key-hash sharding broke
  the serialization, but the profile exposed a residual 22% convoy:
  all threads decoding the same key set hit the same stripes. The
  cache's stripes are now **per thread**
  (assigned once, memoized in a Python-reference-free thread-local) —
  cross-thread contention zero by construction. The stripe run priced
  the fix on the 64-slot build: FindOneByID8Threads 1.18x (33.0 vs
  27.9 MB/s) and FindManyAndEmptyCursor8Threads 0.87x — the
  0.23-0.24x collapse is
  gone; the cursor row's residual is the per-document batch drain
  (next bullet), and the re-price run re-measures both rows as wins
  once the stripe capacity lands (2048 slots — see the next bullet
  and the cursor bullet's outcome).
- **The key cache's third iteration (stripe capacity):** the per-thread
  stripe shipped at 64 direct-mapped slots, which collapsed a decoder's
  hit rate on the micro-benchmark documents (flat 145 keys, full 91:
  ~2.3 keys contend per slot, ~10% hits vs ~98% at the FFI branch's
  8,192-slot hash-sharded geometry) — miss-heavy decode pays a fresh
  string, a second UTF-8 walk, a store, and a lock per key, and
  free-threaded dict insertion amplifies it: FlatDecoding 0.66x,
  FullDecoding 0.79x on 3.14t (the same code also read ~0.76x/0.87x
  locally on 3.11 — the 3.11 table above predates the stripe change).
  Attributed by A/B: the FFI branch runs the same `_rbson` decode with
  the old geometry and measured 1.02x/0.93x on the same hosts, and a
  local 3.14t rebuild swapping only the geometry moved the rows
  0.62x→0.87x / 0.79x→0.98x. The fix keeps the per-thread stripes and
  sizes them for the single-thread case — `KEY_CACHE_STRIPE_SLOTS`
  64→2048 (~250KB per decoding thread; the local 8-thread decode probe
  shows no convoy return, and flat throughput at 8 threads improves
  47% over 64 slots, from fewer misses). The follow-up run prices it
  on the perf hosts: FlatDecoding 1.02x / FullDecoding 0.99x on 3.14t
  and 1.01x / 1.01x on 3.11; the re-price run confirms every row of
  the current tables on the 2048-slot build.
- **The 314t cursor pair (post-stripe profile):** on the 64-slot build
  the rows read FindManyAndEmptyCursor
  0.92x and 8 threads 0.87x. A py-spy `--native --threads` profile of
  the single-thread row (local 3.14t, profile-tier knobs, warmed
  server) shows BOTH arms decode-bound on the main thread: the base
  arm's main thread spends ~55% of its samples in `_cbson` batch decode
  and ~17% in interpreter internals with only ~3% socket wait; the
  native arm's main thread spends ~73% in `_rbson` decode + drain
  (`get_value_with_raw_array` 24%, `elements_to_dict` 24%,
  `decode_key` 9%, `from_utf8` 8%) with ~8% wait. The extra share is
  the binding's batch path: `next_batch` drains the crate's cursor ONE
  document at a time (`advance().await` + `extend_from_slice` per doc)
  to assemble the contiguous buffer Python decodes — the read-side twin
  of the crate-assembly floor in RUST gap 6 — while the C driver decodes
  straight off the wire reply. The rows read as 314t-specific because
  the BASE arm's decode + iteration gets faster under free-threading
  (the 3.14t base cursor row is ~21% faster than the 3.11 base) while
  the native arm's Rust-side drain does not. The pure codec is not the
  cause: `_decode_all` on the benchmark's own tweet batches measures
  0.95x (rust/c) locally on 3.14t. Closing the gap needs a crate-level
  batch-drain API (hand out the raw getMore reply without per-document
  Rust awaits) — a driver-core change, recorded as RUST gap 7. The
  post-stripe Evergreen run
  ([6b216e5c7c9dae0007ce62ef](https://spruce.corp.mongodb.com/version/6b216e5c7c9dae0007ce62ef/tasks),
  2026-12-15, fixed sampling: 25 Hz non-blocking `--threads`, zero
  sampler-lag events, py-spy errors ≤9 per record) prices the pair on
  the perf hosts:
  - **8 threads** (the row's own profile): both arms are park-bound,
    not decode-bound — futex-wait is the top leaf at 42.9% (base) /
    39.0% (native) of `do_task` samples. The native delta is the
    drain's allocation and locking, not decode compute: Rust futex
    lock/unlock 9.5%, allocator churn (mprotect 3.8% + sysmalloc 2.6%
    + memmove 3.1%), `_rbson` decode self 7.1%, against base's 41.5%
    interpreter internals + 4.9% `_cbson` + 4.6% memset. Same root
    cause as the local attribution — the per-document drain allocates
    and takes locks per doc — surfacing as allocator/lock overhead
    under contention.
  - **Single thread**: the first run's sync profile was lost — the
    script derived output filenames from the benchmark name alone, and
    the async suite profiles the same benchmark, so the async files
    overwrote the sync ones (fixed: filenames now carry the suite
    prefix). The re-run
    ([6b217941c8b5790007f91995](https://spruce.corp.mongodb.com/version/6b217941c8b5790007f91995/tasks),
    2026-12-15) took the sync row's own profile and confirms the local
    attribution in kind: the native arm's main thread is
    decode+drain-bound — `_rbson` decode self 12.9% + driver/pyo3
    8.5%, inclusive `elements_to_dict` 27.4%,
    `get_value_with_raw_array` 18.9%, `decode_key` 17.4%
    (`decode_key_cached` 16.9%), with ~17% socket wait — against the
    base arm's 74.8% interpreter internals + ~8% `_cbson` + ~10% wait
    (the C batch decode `elements_to_dict` 69.2% inclusive). Both arms
    compute-bound with modest wait, the native arm's identifiable cost
    concentrated in the per-document drain — matching the local
    profile's shape at the perf hosts' sample counts. The async rows
    in the same runs carry the same signature (`get_value_with_raw_array`
    31-43% inclusive), so the attribution is consistent across the
    suite, the concurrency levels, and both runs. Outcome: the
    full-length re-price (2026-12-15) re-measures both cursor rows as
    wins on the same 2048-slot build (1.17x single-thread, 1.16x at 8
    threads — the capacity fix lifted the native cursor decode; at 64
    slots the same rows read 0.92x/0.87x). The drain is real and
    remains the lever — closing it (RUST gap 7) pushes the rows
    higher — but no longer burdens either row below parity.

## Regression analysis and the go/no-go recommendation

*(All ratios are the current full-length numbers from the tables
above.)*

**Wins (the architecture's case):** the concurrent/threaded benchmarks
show the largest gains: sync 8Threads find_one 4.00x and run_command
4.16x, async task-concurrency 2.68-3.47x across RunCommand/FindOneByID
and 2.77x on SmallDocInsertOne unlimited.
The amortized cursor path wins on both GIL builds (1.20x, 1.51x at
8 threads on 3.11; 1.17x / 1.16x on 3.14t). Rust BSON encodes are
faster than the C codec on all three document shapes on both
integrations (Deep 1.68-1.76x, Flat 1.47-1.50x, Full 1.20-1.32x), and
DeepDecoding wins 1.30x on 3.11 (FlatDecoding 0.99x, FullDecoding
1.00x — parity). The client-`bulkWrite` insert rows win on the small
documents (1.11-1.31x) and on async/314t large docs (1.13x / 1.14x),
and mixed-ops `bulk_write` is a 1.93-2.29x (collection path) /
0.92-0.97x (client path) outcome after the routing fix. On 3.14t the
encodes lead further (Deep 1.76x, Flat 1.47x, Full 1.32x, against the
FFI stack's 1.38x / 1.30x / 1.18x), FindOneByID8Threads is a 1.15x
win, and the arm has no regressions of its own.

**Accepted regressions (each attributed):**

1. **Legacy `insert_many` bulk ingest: sync LargeDocBulkInsert 0.75x,
   LargeDocCollectionBulkInsert 0.80x, SmallDocBulkInsert 0.81x,
   SmallDocCollectionBulkInsert 0.86x, LargeDocClientBulkInsert 0.95x;
   async 0.88x / 0.95x / 0.88x / 0.94x (client path 1.13x / 1.25x).**
   The remaining cost is the crate's own per-document
   conversion plus its OP_MSG command assembly — the zero-copy
   prototype (`PyBackedBytes` + borrowed `RawDocument` views) already
   removed the binding-side copy (+1 to +5 points on the verification
   rerun, matching the profile arithmetic), and what is left cannot be
   skipped through the crate's public API. Closing it fully means a
   driver-core change (accept pre-encoded command bodies) — out of
   scope for the bindings; recorded as RUST gap 6.
2. **Single-shot small ops: sync RunCommand 0.83x, SmallDocInsertOne
   0.87x, FindOneByID 0.92x, LargeDocInsertOne 0.96x, and
   SmallDocClientBulkMixedOps 0.92x; async SmallDocInsertOne 0.94x /
   SmallDocClientBulkMixedOps 0.95x; 3.14t LargeDocInsertOne 0.92x /
   RunCommand 0.89x / SmallDocInsertOne 0.91x.** Attributed by the
   profile: ~6% compute, the rest is wait
   orchestration — the calling thread parks on the `block_on` handoff
   while a tokio worker drives the socket, versus the C driver's
   direct socket wait on the calling thread (61% vs 36% park share on
   the perf host; the FindOneByID native profile is syscall-wait
   dominated at ~68-77% leaves; the LargeDocInsertOne 314t profile
   adds the crate's command-assembly memmove at ~19%, the two accepted
   causes). The runtime-mode experiments measured
   every alternative and all are slower; the raw end-to-end command
   path (raw request, raw reply) is already in. The cost is the async
   machinery per se; closing it would require a synchronous socket
   fast path outside tokio in the Rust core (a driver-core
   architecture change, out of scope for the bindings). (JsonFullEncoding
   sync reads 0.96x this run against 1.01-1.06x on async/3.14t and
   1.02x in the two prior runs — single-cell noise, not a pattern.)
3. **Free-threaded arm (3.14t): RESOLVED — no regressions of its own.**
   Every below-parity row on the arm carries the accepted 3.11 causes
   (wait orchestration, crate-ingest floor): RunCommand 0.89x,
   LargeDocBulkInsert 0.88x, LargeDocInsertOne 0.92x, SmallDocInsertOne
   0.91x, LargeDocCollectionBulkInsert 0.95x. The two rows that used to
   head this list are fixed and re-measured as wins:
   - **Cursor rows:** FindManyAndEmptyCursor8Threads 0.87x and
     FindManyAndEmptyCursor 0.92x (the 64-slot stripe run) re-measure
     at 1.16x / 1.17x on the re-price run — the key-cache stripe
     capacity was the binding-side cause (the cursor documents'
     distinct keys overflowed 64 direct-mapped slots; at 2048 the
     native cursor decode hits cache). The profiles attributed the
     64-slot residual to the per-document batch drain
     (`advance().await` + assembly copy per doc — read-side twin of
     RUST gap 6; the 8-thread row park-bound on both arms with the
     native delta in drain allocator + locking, the single-thread row
     decode+drain-bound) — that mechanism stands, and closing it (the
     crate-level batch-drain API, RUST gap 7, a driver-core change)
     is the lever to push the rows higher, not a parity condition.
   - **Decode rows:** FlatDecoding/FullDecoding at parity (1.01x /
     0.99x) — the stripe capacity, see the profile attributions.
   - **Stripe-lock convoy:** priced and closed — after the
     per-thread-stripe fix, FindOneByID8Threads is a 1.15x win (from
     0.23-0.24x before sharding), and the cursor-thread rows above
     agree.

**Not-run set (bounds the claim):** GridFS via the `_GRIDFS_TESTS` guard
(GridFsUpload/GridFsDownload — ×2 sync, ×2 async; the native surface
has no GridFS) plus the GridFsMultiFile* rows under the mp.Pool guard
(counted in the mp.Pool ×4 below, which is why the sync table shows
four GridFS-named n/a rows), JsonMulti* (×2, same mp.Pool fork-safety
gap), mp.Pool parallel ×4 (fork-safety), unordered client `bulk_write`
(raises `UnsupportedOperation`).

**Recommendation: GO for the Rust-core direction (PYTHON-6162) on all
three arms.** The concurrency, codec, client-bulkWrite,
and amortized-path wins are large and reproducible on both integration
models; every regression is attributed with a named cause and a bounded
fix path; the not-run set is explicit. **The 3.14t arm is priced clean:**
the full re-price (2026-12-15) re-measures the arm with no regressions
of its own — the encodes lead (Deep 1.76x, Flat 1.47x, Full 1.32x,
against the FFI stack's 1.38x / 1.30x / 1.18x), FindOneByID8Threads is
a 1.15x win, and the two cursor rows crossed from regressions to wins
(1.17x / 1.16x, from 0.92x / 0.87x at 64 slots). The trail that got
there: two decode rows first read as regressions — FlatDecoding 0.66x,
FullDecoding 0.79x — and turned out to be a codec-branch artifact: the
per-thread stripes shipped at 64 direct-mapped slots, and the spec
documents (145 and 91 keys) overflow them, ~2.3 keys contending per
slot for a ~10% hit rate against the FFI branch's ~98% at its
8,192-slot hash-sharded geometry. The A/B localized the cause (the FFI
branch runs the same `_rbson` decode at 1.02x / 0.93x on the same
hosts; a local 3.14t rebuild swapping only the geometry moved the rows
0.62x to 0.87x and 0.79x to 0.98x), and the fix sizes the stripes for
the single-thread case at 2,048 slots per thread. The cursor rows'
64-slot residual was attributed by the fixed-sampling profile runs
([6b216e5c7c9dae0007ce62ef](https://spruce.corp.mongodb.com/version/6b216e5c7c9dae0007ce62ef/tasks)
+ the re-run
[6b217941c8b5790007f91995](https://spruce.corp.mongodb.com/version/6b217941c8b5790007f91995/tasks),
2026-12-15) to the binding's per-document batch drain (RUST gap 7 —
the 8-thread row park-bound on both arms with the native delta in
drain allocation + locking, the single-thread row decode+drain-bound);
at 2048 slots the rows re-measure as wins, and the drain remains the
named lever (RUST gap 7) rather than a parity condition. Conditions
carried into PYTHON-6162: the accepted-regression list above (the
crate-ingest floor, RUST gap 6 — a driver-core change to lift; the
single-shot wait family), the cursor batch-drain API (RUST gap 7 —
lifts the cursor rows further; not a parity condition), the T3
bulkWrite and T5 cursor-attribution tickets, and the
fork-safety/GridFS/TLS RUST tickets.

## PYTHON-6314 accepted regressions (PyO3 binding layer)

The `_rdriver` spike accepts these regressions relative to pymongo:

- **No `ssl.SSLContext` injection.** TLS options pass through the
  connection string to the Rust driver's rustls; a Python SSLContext
  cannot be installed.
- **No OCSP and no CRL checking.** The Rust driver's TLS stack does not
  express them.
- **`tlsAllowInvalidHostnames` is rejected.** The Rust driver's
  connection-string parser (mongodb 3.11.0) does not list the option in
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
6. **Crate-ingest floor for `insert_many`:** the mongodb crate's
   `insert_many` eagerly converts every document
   (`to_raw_document_buf`) and re-assembles the command — the binding
   cannot skip those copies through the public API (the borrowed-views
   prototype already removed the binding-side copy; the verification
   rerun prices the floor at 0.81-0.94x). Title: "Accept pre-encoded
   command bodies for batched writes (zero-copy ingest in the core)".
7. **Crate batch-drain API for cursors:** the binding's `next_batch`
   drains the crate's cursor one document at a time
   (`advance().await` + copy per doc) to assemble the contiguous BSON
   buffer `_rbson` decodes — the read-side twin of gap 6. The 314t
   cursor rows price the floor at 0.87-0.92x (the local post-stripe
   profile shows the native arm's main thread decode/drain-bound at
   ~73% vs the base arm's ~55% decode; the perf-host profile runs
   confirm the same shape). Title: "Surface a raw getMore batch
   (contiguous buffer) on Cursor / Cursor stream".

## Evergreen runbook

**Functional proof (one command):** the `native-rust-stack` patch-only
variant runs the whole flow: build `_rdriver` and `_rbson` with maturin,
the differential codec suite, the functional tests on a replica set, and
the FASTBENCH smokes of both perf suites in both arms:

```
evergreen patch --project mongo-python-driver --variants native-rust-stack --tasks native-stack-test
```

**Full-length performance runs (the go/no-go evidence):** the perf tasks
run one suite each, in parallel on separate hosts, as patch-only
variants (unset benchmark knobs mean the full-length defaults:
`NUM_ITERATIONS=100`, no FASTBENCH, 30/60s floors, 10000 docs; the async
task carries an 8-hour exec timeout, sync 4). Each task runs its four
passes (base/native/native/base), merges the swapped-order pairs, and
uploads the merged results, the comparison tables, and the raw pass
files as task artifacts:

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync,native-rust-stack-perf-async,native-rust-stack-perf-sync-314t \
  --tasks native-stack-perf-sync,native-stack-perf-async,native-stack-perf-sync-314t \
  --description "PYTHON-6314 full verification" \
  --uncommitted
```

(No FFI prerequisite: this branch builds `_rdriver` with maturin — the
libmongodb build step and the FFI clone are gone.)

The runs above were submitted exactly this way on 2026-12-11/12 and
2026-12-15. To rerun after a code change,
submit the same patch and compare against the merged artifacts of
[version 6b219becd19cab0008a51de2](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks)
(sync execution 1, async execution 0, 314t execution 0 — the current
tables' source).

**py-spy profiles (attribution, the rerun's companions):** the
`native-rust-stack-profile` and `native-rust-stack-profile-314t`
patch-only variants profile the hot rows on the perf host —
FindOneByID/RunCommand/FindManyAndEmptyCursor (the single-shot and
amortized contrasts), LargeDocInsertOne (the 3.14t wait/assembly
attribution), FindManyAndEmptyCursor8Threads (the key cache's 3.14t
confirmation), and the async 80-task/1-task contrast — in both arms,
with the same build path as the perf tasks (symbols kept for
`--native`):

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-profile,native-rust-stack-profile-314t \
  --tasks native-stack-profile,native-stack-profile-314t \
  --description "PYTHON-6314 profiles" \
  --uncommitted
```

The profile tasks' leaf-frame analysis prints into the task log; the
raw collapsed stacks and speedscope JSONs upload as the
`pyspy_profiles.tgz` artifact. Read the `_sre_compile`-style leaves on
stripped libpython builds as "interpreter internals" (nearest-symbol
attribution), not literally.
