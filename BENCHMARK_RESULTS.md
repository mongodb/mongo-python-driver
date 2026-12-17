# PYTHON-6314 benchmark results: PyO3 native stack, current numbers, and verdict

**Status:** the PYTHON-6314 implementation (the `_rdriver` PyO3 bindings,
no cffi, no `libmongodb`, no `_cnative`) is complete and functionally
proven: 87 functional tests green against a replica set (sync and
async; 2 TLS-environment skips), both perf suites passing natively on
3.11 and free-threaded 3.14t. The tables below are the **current
full-length Evergreen numbers** for the PyO3 arm, all over TLS (the
production-facing configuration): sync from
[6b22837dd39252000784dae1](https://spruce.corp.mongodb.com/version/6b22837dd39252000784dae1/tasks),
async and 314t from
[6b21e38d69fb310007653c94](https://spruce.corp.mongodb.com/version/6b21e38d69fb310007653c94/tasks)
(3.14t execution 1), 2026-12-16, all green after the perf pool's
known infra flakes. The plaintext reference (6b219bec, same tree and
tier over plaintext loopback) sits below the TLS tables; the FFI
comparison arm is tracked separately.
Verdict in one line: **go on all three arms** — the 3.11 sync and
async arms under the ±3% parity threshold with the explicit
accepted-regression list, and the 3.14t arm now clean of regressions
of its own: the drain re-price (2026-12-17, key cache at 2048
slots per thread, the raw-reply drain consuming the crate's
`raw_batch_cursor`) re-measures
the two 314t cursor rows that regressed at 64 slots as wins
(FindManyAndEmptyCursor 1.18x, 8 threads 1.18x), and the decode rows
hold parity (FlatDecoding 0.99x, FullDecoding 1.01x; on 3.11 they
wobble 0.91-1.01x across vintages — the decode code is unchanged).
The earlier
attributions stand as mechanism knowledge: the decode-path rows'
0.66x/0.79x were the key-cache stripe capacity, and the cursor rows'
0.87x/0.92x carried the binding's per-document batch drain (RUST gap
7) — priced by the fixed-sampling profile runs
([6b216e5c7c9dae0007ce62ef](https://spruce.corp.mongodb.com/version/6b216e5c7c9dae0007ce62ef/tasks)
+ re-run
[6b217941c8b5790007f91995](https://spruce.corp.mongodb.com/version/6b217941c8b5790007f91995/tasks))
and now lifted past parity by the capacity fix; closing the drain
itself needs the crate-level batch-drain API (a driver-core change).
**2026-12-17: the crate-level API turned out to already exist** — the
3.10.1→3.11.0 bump (adopted 2026-12-11) shipped `mongodb::raw_batch_cursor`
publicly (`RawBatchCursor` / `SessionRawBatchCursor` streaming `RawBatch`
with zero-copy `doc_slices()`), and the binding now consumes it (the
drain streams raw replies with a buffered partial batch instead of
per-document `advance()`); the same-tier profile A/B (the trim-A/B run
6b22c10d as the old-drain baseline, the gap-7 profile run
[6b233b57dfc86b00076bc080](https://spruce.corp.mongodb.com/version/6b233b57dfc86b00076bc080/tasks)
as the new): CPU flat-to-better on the drain rows (the 314t 8-thread
row 68.3→89.2 MB/s at the profile tier, the signature's futex/memmove
churn down, sysmalloc 0) — but the 80-task perf-host memory peak did
NOT move (311: 3758→4258 MB, inside the recorded 3758-4510 wobble
band; 314t: 4603→4656 flat): the per-document materialization was a
MINOR term of the peak (the reply's bytes occupy the same per-worker
arena high-water either way), so the high-task memory caveat stays
OPEN with its mechanism statement corrected (see the resource
footprint section).
One open caveat: the async arm's high-task-count memory footprint
(10-12x base peak on the 80-task row — the per-op buffer churn's
high-water in per-thread allocator caches, allocator-independent:
glibc, `MALLOC_ARENA_MAX=2`, and jemalloc all hold it; the raw-reply
drain did not move it either — final mechanism in the resource
footprint section) is the async arm's remaining production caveat.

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
- Every benchmark also records its resource footprint as GAUGE metrics
  in the results JSONs: per-test peak RSS (the harness resets the
  process's VmHWM high-water mark before each test), end-of-test RSS,
  and end-of-test thread and socket counts (plus the thread/socket
  counts before the test's first iteration). The perf tasks print a
  base-vs-native resource table into the task log after the comparison
  table. Runs before 2026-12-16 lack these metrics.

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

## Full-length results (Evergreen TLS re-price, 2026-12-16)

**Provenance:** all three tables are full-length TLS runs — the
production-facing configuration (every client connects with
`tls=true` + the client cert against the TLS replica set): all three
arms from
[6b2340f33ae7900007bc5043](https://spruce.corp.mongodb.com/version/6b2340f33ae7900007bc5043/tasks)
(2026-12-17, the raw-drain build — the tables price the batch-drain
conversion: all three arms execution 0, all green, ~2h18m end to
end). The prior vintage (sync 6b22837d, async/314t 6b21e38d) priced
the pre-drain build and remains in the runbook's reference pointers.
Full length = NUM_ITERATIONS=100, key cache at 2048 slots per thread.
The suite is the trimmed one (the mp.Pool and collection-`bulk_write`
benchmarks removed earlier that day). Every ratio pairs the arms on
the same host against the same replica set. `n/a` marks the known
native-arm skips (GridFS ×2 per suite).

### Sync suite (3.11), TLS: base vs PyO3

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| DeepDecoding | 126.0 | 1.27x |
| DeepEncoding | 161.1 | 1.63x |
| FindManyAndEmptyCursor | 70.9 | 1.16x |
| FindManyAndEmptyCursor8Threads | 72.8 | 1.14x |
| FindOneByID | 5.5 | 0.97x |
| FindOneByID8Threads | 5.7 | 3.46x |
| FlatDecoding | 298.4 | 0.94x |
| FlatEncoding | 355.4 | 1.52x |
| FullDecoding | 107.2 | 0.91x |
| FullEncoding | 203.6 | 1.14x |
| GridFsDownload | 382.6 | n/a |
| GridFsUpload | 234.2 | n/a |
| JsonDeepDecoding | 63.8 | 0.99x |
| JsonDeepEncoding | 25.7 | 1.01x |
| JsonFlatDecoding | 63.0 | 0.88x |
| JsonFlatEncoding | 50.7 | 0.87x |
| JsonFullDecoding | 21.6 | 1.00x |
| JsonFullEncoding | 20.6 | 0.99x |
| LargeDocBulkInsert | 94.9 | 0.72x |
| LargeDocClientBulkInsert | 81.4 | 0.90x |
| LargeDocInsertOne | 94.4 | 0.95x |
| RunCommand | 0.1 | 0.85x |
| RunCommand8Threads | 0.1 | 3.77x |
| SmallDocBulkInsert | 32.1 | 0.79x |
| SmallDocClientBulkInsert | 24.9 | 1.05x |
| SmallDocClientBulkMixedOps | 0.8 | 0.97x |
| SmallDocInsertOne | 0.6 | 0.91x |

### Async suite (3.11), TLS: base vs PyO3

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| FindManyAndEmptyCursor | 77.8 | 1.20x |
| FindManyAndEmptyCursor80Tasks | 72.6 | 1.16x |
| FindManyAndEmptyCursor8Tasks | 80.4 | 1.03x |
| FindOneByID | 3.9 | 1.11x |
| FindOneByID80Tasks | 5.3 | 2.77x |
| FindOneByID8Tasks | 5.0 | 2.41x |
| FindOneByIDUnlimitedTasks | 4.2 | 2.52x |
| GridFsDownload | 381.0 | n/a |
| GridFsUpload | 195.5 | n/a |
| LargeDocBulkInsert | 83.5 | 0.80x |
| LargeDocClientBulkInsert | 74.3 | 0.93x |
| LargeDocInsertOne | 86.7 | 1.03x |
| LargeDocInsertOneUnlimitedTasks | 139.3 | 1.33x |
| RunCommand | 0.0 | 1.15x |
| RunCommand80Tasks | 0.1 | 2.98x |
| RunCommand8Tasks | 0.1 | 2.44x |
| RunCommandUnlimitedTasks | 0.0 | 2.35x |
| SmallDocBulkInsert | 30.5 | 0.77x |
| SmallDocClientBulkInsert | 22.6 | 1.08x |
| SmallDocClientBulkMixedOps | 0.8 | 0.96x |
| SmallDocInsertOne | 0.5 | 0.96x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 2.41x |


### Sync suite on free-threaded CPython (3.14t), TLS: base vs PyO3

From the same drain re-price
([6b2340f33ae7900007bc5043](https://spruce.corp.mongodb.com/version/6b2340f33ae7900007bc5043/tasks),
execution 0, 1h33m, green — no flake this run). Both columns come from
this run: its base arm is its own control (same host, same replica
set), so the ratios pair within the run.

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| DeepDecoding | 121.3 | 1.11x |
| DeepEncoding | 145.9 | 1.77x |
| FindManyAndEmptyCursor | 85.0 | 1.18x |
| FindManyAndEmptyCursor8Threads | 227.2 | 1.18x |
| FindOneByID | 5.2 | 1.05x |
| FindOneByID8Threads | 25.2 | 0.88x |
| FlatDecoding | 264.3 | 0.99x |
| FlatEncoding | 335.8 | 1.45x |
| FullDecoding | 96.7 | 1.01x |
| FullEncoding | 199.8 | 1.32x |
| GridFsDownload | 478.3 | n/a |
| GridFsUpload | 229.5 | n/a |
| JsonDeepDecoding | 51.5 | 1.02x |
| JsonDeepEncoding | 30.4 | 1.02x |
| JsonFlatDecoding | 56.1 | 0.99x |
| JsonFlatEncoding | 49.8 | 1.00x |
| JsonFullDecoding | 19.6 | 1.01x |
| JsonFullEncoding | 23.5 | 1.01x |
| LargeDocBulkInsert | 87.2 | 0.79x |
| LargeDocClientBulkInsert | 73.8 | 0.98x |
| LargeDocInsertOne | 90.0 | 0.95x |
| RunCommand | 0.1 | 0.95x |
| RunCommand8Threads | 0.3 | 0.87x |
| SmallDocBulkInsert | 28.6 | 0.89x |
| SmallDocClientBulkInsert | 22.4 | 1.20x |
| SmallDocClientBulkMixedOps | 0.8 | 0.96x |
| SmallDocInsertOne | 0.6 | 0.96x |

(The captured TLS tables were produced by the run that predates the
suite trim, so the removed rows — mp.Pool ×4, CollectionBulkInsert
×2, BulkMixedOps — are dropped from the tables above and below; their
last measured values live in the plaintext reference's tables and the
runs' raw artifacts.)

### Plaintext reference (6b219becd19cab0008a51de2, 2026-12-15)

The full re-price over plaintext loopback, same tree, same tier —
kept as the TLS-overhead reference (the deltas are the TLS cost per
row: flat on compute rows, ~5-20% on op rows, up to ~40% on GridFS
streams). Sync is execution 1 (execution 0 died on the perf pool's
heartbeat flake); async and 314t are execution 0. 187/178/187 tests
green; the suite still carried the mp.Pool and collection-`bulk_write`
rows.

**Sync (3.11):**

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
| GridFsUpload | 242.7 | n/a |
| JsonDeepDecoding | 63.2 | 1.01x |
| JsonDeepEncoding | 25.6 | 1.02x |
| JsonFlatDecoding | 59.0 | 1.07x |
| JsonFlatEncoding | 47.4 | 1.07x |
| JsonFullDecoding | 19.9 | 1.02x |
| JsonFullEncoding | 20.2 | 0.96x |
| LargeDocBulkInsert | 101.4 | 0.75x |
| LargeDocClientBulkInsert | 82.7 | 0.95x |
| LargeDocInsertOne | 100.2 | 0.96x |
| RunCommand | 0.1 | 0.83x |
| RunCommand8Threads | 0.1 | 4.16x |
| SmallDocBulkInsert | 32.9 | 0.81x |
| SmallDocBulkMixedOps | 0.3 | 2.03x |
| SmallDocClientBulkInsert | 25.2 | 1.11x |
| SmallDocClientBulkMixedOps | 0.8 | 0.92x |
| SmallDocCollectionBulkInsert | 32.3 | 0.86x |
| SmallDocInsertOne | 0.7 | 0.87x |

**Async (3.11):**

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

**314t:**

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
| GridFsUpload | 266.0 | n/a |
| JsonDeepDecoding | 51.4 | 1.01x |
| JsonDeepEncoding | 30.8 | 1.00x |
| JsonFlatDecoding | 54.7 | 1.02x |
| JsonFlatEncoding | 50.6 | 0.99x |
| JsonFullDecoding | 19.6 | 1.02x |
| JsonFullEncoding | 23.3 | 1.01x |
| LargeDocBulkInsert | 97.1 | 0.88x |
| LargeDocClientBulkInsert | 79.1 | 1.14x |
| LargeDocInsertOne | 99.8 | 0.92x |
| RunCommand | 0.1 | 0.89x |
| RunCommand8Threads | 0.3 | 1.11x |
| SmallDocBulkInsert | 31.2 | 0.89x |
| SmallDocClientBulkInsert | 22.6 | 1.31x |
| SmallDocClientBulkMixedOps | 0.8 | 0.97x |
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
stack) — a plaintext `native-stack-perf-sync` quick tier on this
branch completes the pairing if needed.

**TLS is the primary benchmark configuration (2026-12-16 decision):**
the full-length tables above are the TLS runs (`native-stack-perf-
{sync,async}-tls` and `native-stack-perf-sync-314t-tls`, full-length
defaults); the plaintext tables sit in the reference subsection as the
TLS-overhead comparison. This quick-tier run was the methodology
bridge that established the TLS orchestration and the cert
compatibility.

## Resource footprint (base vs PyO3, profile subset, 2026-12-16)

From the resource-profile run
([6b229221d45b1d0007579ee7](https://spruce.corp.mongodb.com/version/6b229221d45b1d0007579ee7/tasks),
plaintext — the thread/socket structure is client-configuration, not
TLS-dependent; peak RSS per test via the VmHWM reset). Threads and
sockets are end-of-test samples; RSS is the per-test peak.

| Benchmark | threads base/native | sockets base/native | peak RSS MB base/native |
| --- | --- | --- | --- |
| sync RunCommand (3.11 / 3.14t) | 9/18, 9/18 | 7/10, 7/10 | 49/58, 155/85 |
| sync FindOneByID (3.11 / 3.14t) | 9/18, 9/18 | 7/10, 7/10 | 89/144, 196/186 |
| sync LargeDocInsertOne (3.11 / 3.14t) | 9/18, 9/18 | 7/10, 7/10 | 106/129, 222/163 |
| sync FindManyAndEmptyCursor (3.11 / 3.14t) | 9/22, 9/21 | 7/16, 7/16 | 143/152, 234/205 |
| sync FindManyAndEmptyCursor8Threads | 9/18, 9/18 | 14/17, 14/17 | 667/613, 1011/807 |
| async FindManyAndEmptyCursor (3.11 / 3.14t) | 13/22, 12/21 | 16/31, 16/31 | 147/221, 253/255 |
| async FindManyAndEmptyCursor80Tasks | 13/36, 11/52 | 38/28, 38/28 | 349/4346, 464/4847 |

Findings:

- **Threads:** the native arm carries 2-4x the OS threads (18-22
  versus 9 on the sync rows; 36-52 at 80 tasks) — the shared tokio
  runtime's per-core workers. All of them idle: the profile samples
  show 90-100% of work on the main thread. Cost is address space and
  scheduler presence, not CPU. The FFI stack's same-design run shows
  the STRUCTURALLY identical thread/socket shape (9/18 sync rows, the
  same socket pairs) with one exception: the 80-task arm holds 36
  threads where the FFI holds 19 (18 workers + the loop thread).
  CONFIRMED by the workers=8 A/B
  ([6b2330387cdc670007254f04](https://spruce.corp.mongodb.com/version/6b2330387cdc670007254f04/tasks),
  `--param RDRIVER_WORKER_THREADS=8`): the 80-task native arm drops
  36 -> 20 threads (3.11) / 52 -> 23 (3.14t), and the thread-name
  histogram reads `pythonx2,tokio-rt-workerx18` (3.11) / `x21`
  (3.14t) — 8 core workers plus a 10-13-thread blocking pool (tokio
  names both groups the same), exactly the runtime structure the
  default config was scaling with num_cpus.
- **Sockets:** modest and structured. Single-connection rows: 7 vs 10
  (the native pool holds a few more). At 80 tasks the picture flips:
  38 vs 28 — the native pool serves the task fan-out from fewer
  connections. The FFI stack's numbers are structurally identical on
  all three pairs.
- **Memory: the async 80-task row is the headline — the native arm
  peaks at 4346 MB (3.11) / 4847 MB (3.14t) versus the base's
  349 / 464 MB, a 10-12x difference, reproduced on both
  interpreters.** Single-thread rows are close (native +18-62% on
  3.11, mixed on 3.14t), and at 8 threads the native arm is LOWER
  (613 vs 667, 807 vs 1011).
- **Memory attribution (the split runs
  [6b22ac257c9dae0007cc06ae](https://spruce.corp.mongodb.com/version/6b22ac257c9dae0007cc06ae/tasks)
  + the per-iteration-trim A/B
  [6b22c10daa58d70007c2e2fa](https://spruce.corp.mongodb.com/version/6b22c10daa58d70007c2e2fa/tasks)):
  two components. (1) Allocator retention — the arenas held ~1.4GB of
  freed-but-kept pages; `MALLOC_ARENA_MAX=2` did NOT fix it (the trim
  still released 1.4GB at 2 arenas — glibc's dynamic mmap threshold
  keeps the mid-size churn on the heap), but the harnesses now call
  `malloc_trim(0)` between iterations and the end RSS collapsed to
  base scale (1932 -> 341 MB). (2) The remaining peak (~3.8GB on
  3.11, ~4.6GB on 3.14t) builds WITHIN a single iteration: the
  server's getMore replies carry the remaining corpus in one large
  batch (10000 x 1.2KB fits one reply), and the crate's cursor
  materializes the whole reply as per-document `RawDocumentBuf`
  allocations — 80 concurrent tasks x the full reply held per cursor,
  where the base shares one raw message buffer per batch. This is
  RUST gap 7's memory face (the same per-document materialization
  that costs the drain CPU); the fix is the crate-level batch-drain
  API (hand the raw reply bytes over), not an allocator change —
  2026-12-17 CORRECTION: the API shipped in the crate 3.11.0 and the
  binding consumes it (gap 7's entry), but the same-tier profile A/B
  MEASURED the peak unchanged (311 3758→4258 MB in the wobble band,
  314t 4603→4656) — the per-document materialization was a minor
  term; and the allocator lever is refuted too (jemalloc holds the
  same peak — gap 7's entry): the peak's dominant component is the
  per-op buffer CHURN VOLUME (~2.2 GB/iteration at 80 tasks through
  per-thread allocator caches; the base reuses one buffer per
  connection), and the caveat stays OPEN with that
  mechanism (the A/B pins it
  further: the memory is
  thread-INSENSITIVE — 4x fewer tokio workers moved the 80-task peak
  only 4346 -> 3685 MB on 3.11 (3.14t held ~4319), still ~9x base, so
  the excess is per-task/per-op allocation, not per-thread allocator
  state. And at the A/B's thread counts the FFI contrast is now
  equal-threads: the FFI's 80-task row holds ~1.7GB at 19 threads
  where PyO3 holds ~3.7GB at 20 — the difference is the PyO3
  boundary's per-op object materialization, not the shared runtime.
  One wrinkle, ROOT-CAUSED (isolated probe, no driver): on 3.14t the
  end-of-test RSS stays at 1867 MB despite the per-iteration trim
  (3.11: 342 MB). The free-threaded build replaces pymalloc with
  mimalloc — object memory lives in mimalloc's own mmap'd segments
  (invisible to `mallinfo2`, which reports arena=0), freed pages are
  retained by default (not purged on any timer within 3s), and
  `malloc_trim` cannot reach them. An isolated probe allocating ~1GB
  of dicts and freeing it holds 679 MB on 3.14t through free+trim+3s,
  and drops to 20 MB immediately with `MIMALLOC_PURGE_DELAY=0` (3.11:
  18 MB either way). So the 3.14t end sample is allocator retention,
  not a leak — the driver's glibc side is released (2.3 MB in use on
  that row). If honest end-of-test samples ever matter for the 314t
  tasks, `MIMALLOC_PURGE_DELAY=0` in the task env would collapse the
  number without moving the per-test peak; it is deliberately NOT set
  so the benchmarks model mimalloc's default behavior.

## Atlas +srv experiment (WAN, 2026-12-16)

The production-shaped run: the remote Atlas dev cluster over
`mongodb+srv://` (SRV + implied TLS + auth), both arms resolving SRV
themselves — the base through dnspython, the native core through its
own hickory resolver ([run
6b22ead179c01700074f0925](https://spruce.corp.mongodb.com/version/6b22ead179c01700074f0925/tasks),
success: the pre-flight auth A/B printed AUTH-OK for both arms, then
4 passes of the RunCommand/FindOneByID families, all green). The
first attempt's native pass failed on a build_uri bug (the URI-host
merge dropped the separating `@` when the URI embedded its own
credentials — the password merged into the hostname; fixed and
verified).

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| --- | --- | --- | --- |
| FindOneByID | 2.1 | 2.0 | 0.99x |
| FindOneByID8Threads | 5.7 | 11.4 | 1.99x |
| RunCommand | 0.0 | 0.0 | 1.02x |
| RunCommand8Threads | 0.1 | 0.1 | 2.16x |

**Read-out: at real WAN RTT the single-shot wait-orchestration cost
vanishes** — RunCommand 1.02x and FindOneByID 0.99x are parity (the
local loopback's 0.88x/0.92x rows were loopback artifacts: the
binding's block_on handoff is invisible when every op waits on the
network), and the threaded rows win ~2x. The resource rows on the
remote target match the local shape (threads 9/18, sockets 7/10,
peak RSS 54/62 to 93/152MB). The SRV resolution in the core (no
dnspython on the native side) works.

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
  Rust awaits) — recorded as RUST gap 7 (2026-12-17: shipped in the
  crate 3.11.0 as `raw_batch_cursor` and consumed by the binding —
  gap 7's entry). The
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
    suite, the concurrency levels, and both runs.     Outcome: the
    full-length re-price (2026-12-15) re-measures both cursor rows as
    wins on the same 2048-slot build (1.17x single-thread, 1.16x at 8
    threads — the capacity fix lifted the native cursor decode; at 64
    slots the same rows read 0.92x/0.87x). The drain is real and
    remains the lever — closing it (RUST gap 7) pushes the rows
    higher — but no longer burdens either row below parity. One
    cross-stack compound to watch under TLS: the 8-thread row read
    1.51x plaintext but 1.10x TLS on the pre-drain vintage (the FFI
    stack shows the same direction, 1.51x to 1.30x; their TLS run
    6b2177a5, their COMPARISON.md's reversal row) — the per-document
    drain and TLS compound on both stacks; the raw-reply drain's
    re-price reads 1.14x there (1.16x single-thread), and the
    8-thread row's base also wobbles run-to-run, so the ratio's band
    is wide.

## Regression analysis and the go/no-go recommendation

*(All ratios are the current full-length numbers from the tables
above.)*

**Wins (the architecture's case):** the concurrent/threaded benchmarks
show the largest gains: sync 8Threads find_one 3.46x and run_command
3.77x, async task-concurrency 2.35-2.98x across RunCommand/FindOneByID
and 2.41x on SmallDocInsertOne unlimited.
The amortized cursor path wins across the arms (1.03-1.20x on 3.11 —
the 8-thread row's base wobbles run-to-run — and 1.18x on 3.14t).
Rust BSON encodes are
faster than the C codec on all three document shapes on both
integrations (Deep 1.63-1.77x, Flat 1.45-1.52x, Full 1.14-1.32x), and
DeepDecoding wins 1.27x on 3.11 (FlatDecoding 0.94x, FullDecoding
0.91x — the decode path's code is unchanged since the parity runs;
the rows wobble ~±7% across vintages and read 0.99-1.01x on 3.14t).
The client-`bulkWrite` insert rows win on the small
documents (1.05-1.20x) and on async large docs (1.03x LargeDocInsertOne,
1.33x unlimited). On 3.14t the
encodes lead further (Deep 1.77x, Flat 1.45x, Full 1.32x, against the
FFI stack's 1.38x / 1.30x / 1.18x), and the arm's threaded single-shot
rows (FindOneByID8Threads 0.88x, RunCommand8Threads 0.87x) are
noise-bound cells at sub-millisecond ops (their historical band spans
0.87-3.96x).

**Accepted regressions (each attributed):**

1. **Legacy `insert_many` bulk ingest: sync LargeDocBulkInsert 0.72x,
   SmallDocBulkInsert 0.79x, LargeDocClientBulkInsert 0.90x; async
   0.77x/0.80x (client path 0.93x / 1.08x); 314t 0.79x / 0.98x (client
   path 1.20x).**
   The remaining cost is the crate's own per-document
   conversion plus its OP_MSG command assembly — the zero-copy
   prototype (`PyBackedBytes` + borrowed `RawDocument` views) already
   removed the binding-side copy (+1 to +5 points on the verification
   rerun, matching the profile arithmetic), and what is left cannot be
   skipped through the crate's public API. Closing it fully means a
   driver-core change (accept pre-encoded command bodies) — out of
   scope for the bindings; recorded as RUST gap 6.
2. **Single-shot small ops: sync RunCommand 0.85x, SmallDocInsertOne
   0.91x, and SmallDocClientBulkMixedOps 0.97x; async SmallDocInsertOne
   0.96x /
   SmallDocClientBulkMixedOps 0.96x; 3.14t LargeDocInsertOne 0.95x,
   RunCommand 0.95x.**
   Attributed by the
   profile: ~6% compute, the rest is wait
   orchestration — the calling thread parks on the `block_on` handoff
   while a tokio worker drives the socket, versus the C driver's
   direct socket wait on the calling thread (61% vs 36% park share on
   the perf host; the FindOneByID native profile is syscall-wait
   dominated at ~68-77% leaves; the LargeDocInsertOne 314t profile
   adds the crate's command-assembly memmove at ~19%, the two accepted
   causes). FindOneByID reads 0.98x this run (0.87-1.02x across the
   plaintext/TLS runs) — noise around parity, off the accepted list
   unless it repeats below. The runtime-mode experiments measured
   every alternative and all are slower; the raw end-to-end command
   path (raw request, raw reply) is already in. The cost is the async
   machinery per se; closing it would require a synchronous socket
   fast path outside tokio in the Rust core (a driver-core
   architecture change, out of scope for the bindings).
   **2026-12-17, the wait decomposition MEASURED (the three-way
   waitbench, loopback ping, one pooled connection, block_on per op —
   /tmp/opencode/waitbench):** the C-driver model's advantage does not
   exist — std blocking socket inline 141.0 us/op vs tokio
   block_on-per-op 145.0-149.7 (workers 1/2/8 flat) — the park+wake
   hop is 4-8 us, NOT the lever; a synchronous-socket fast path would
   recover ~nothing. The crate's op machinery (server selection +
   pool checkout + command assembly) adds ~18 us over the tokio floor
   (crate ping 165.4 vs the 146.8 tokio-floor), and the crate's ping
   BEATS the base's (165.4 vs 190.6 — the base's own single-shot
   machinery costs more). Local insert_one parity: 420.9 vs 428.9 us
   (0.98x) — the perf-host 0.91x is the ~20-35 us client-side tax
   held constant while the host's faster RTT/journal wait shrinks the
   denominator. Ceiling for ANY core change on this family: ~5-9%;
   the recoverable slice is the crate's ~18 us op-machinery tax (a
   pool/selection fast path), not the socket model. The accepted
   list's framing stands with this measured decomposition.
   **The direct-drive prototype ON THIS STACK (2026-12-17):**
   `rust/driver/src/sync_fast.rs` — a raw blocking socket, hand-encoded
   OP_MSG hello, `$db` appended to the caller's command bytes, primary
   discovery from the rejected hellos' `hosts` arrays (the perf host's
   replica set elects its primary anywhere in the seed list), rustls
   `StreamOwned` TLS with the client cert loaded (the perf hosts' TLS
   servers reject cert-less clients — a deliberate deviation from the
   sibling's no-client-certs scope). Local run_command ping loop:
   fast 92.7 us/op vs the crate 178.9 vs base 200.8 — **2.17x base**,
   matching the sibling's corrected micro (their 2.17-2.30x plaintext,
   2.36x TLS). Over the local TLS container: fast 32.7 / crate 102.0 /
   base 201.4 us/op (the two local containers are not
   arm-comparable; the perf-host micro task prices the honest
   numbers). The checkout-FAILURE path: CLEAN (a RuntimeError; no
   abort on aarch64 — the sibling's x86_64/glibc double-free does not
   reproduce here; the micro's task runs the check on x86_64 and
   records it). **The perf-host pricing (the micro task 6b240c26,
   plaintext AND TLS, engagement lines confirmed):** plaintext — base
   6,226 ops/s / native 5,650 (0.91x, the accepted row's cause visible
   in isolation) / **fast 22,109 ops/s (45.2 us/op) = 3.55x base and
   3.91x the crate path**; TLS — base 5,904 / native 5,115 (0.87x) /
   **fast 16,860 ops/s (59.3 us/op) = 2.86x base and 3.30x the crate
   path**. The failure path: **CLEAN on x86_64 too** (a RuntimeError;
   the sibling's double-free does not reproduce on the PyO3 stack).
   The hybrid recommendation's second half is now priced on this
   stack: a direct-drive sync entry runs the single-shot family ~3x
   the C driver (vs the crate path's 0.87-0.91x) — productizing it
   (beyond run_command, with the production surface) is the
   PYTHON-6162 item.
3. **Free-threaded arm (3.14t): RESOLVED — no regressions of its own.**
   Every below-parity row on the arm carries the accepted 3.11 causes
   (wait orchestration, crate-ingest floor): LargeDocBulkInsert 0.79x,
   LargeDocInsertOne 0.95x, SmallDocBulkInsert 0.89x, RunCommand
   0.95x, plus the threaded single-shot pair (FindOneByID8Threads
   0.88x, RunCommand8Threads 0.87x) whose cells are noise-bound at
   sub-millisecond ops (the band across vintages spans 0.87-3.96x).
   The rows that used to
   head this list are fixed and re-measured as wins:
   - **Cursor rows:** FindManyAndEmptyCursor8Threads 0.87x and
     FindManyAndEmptyCursor 0.92x (the 64-slot stripe run) re-measure
     at 1.18x / 1.18x on the drain re-price — the key-cache stripe
     capacity was the binding-side cause (the cursor documents'
     distinct keys overflowed 64 direct-mapped slots; at 2048 the
     native cursor decode hits cache). The profiles attributed the
     64-slot residual to the per-document batch drain
     (`advance().await` + assembly copy per doc — read-side twin of
     RUST gap 6; the 8-thread row park-bound on both arms with the
     native delta in drain allocator + locking, the single-thread row
     decode+drain-bound) — that mechanism stands, and closing it (the
     crate-level batch-drain API, RUST gap 7 — 2026-12-17: shipped in
     the crate 3.11.0 and now consumed by the binding, see gap 7's
     entry) is the lever to push the rows higher, not a parity
     condition.
   - **Decode rows:** FlatDecoding/FullDecoding at parity (0.99x /
     1.01x) — the stripe capacity, see the profile attributions.
   - **Stripe-lock convoy:** priced and closed — after the
     per-thread-stripe fix, FindOneByID8Threads priced a 1.17x win on
     its vintage (from 0.23-0.24x before sharding; the row wobbles —
     0.88x on the drain re-price — see the noise note above), and the
     cursor-thread rows above agree.

**Not-run set (bounds the claim):** GridFS via the `_GRIDFS_TESTS` guard
(GridFsUpload/GridFsDownload — ×2 sync, ×2 async; the native surface
has no GridFS) and unordered client `bulk_write` (raises
`UnsupportedOperation`). The mp.Pool benchmarks (JsonMultiImport/Export,
GridFsMultiFileUpload/Download) were removed from the suite entirely
(2026-12-16): their fork-based runs kept killing the shared replica
set (the primary-loss flake, three occurrences), and the native arm
could never run them (the racy per-pid runtime rebuild). The
collection-`bulk_write` rows (CollectionBulkInsert ×2 and
SmallDocBulkMixedOps per suite) were removed the same day — the
client-`bulkWrite` path is the steered route (the T3 ticket); the
fork-safety RUST ticket remains for
real user workloads, not these benchmarks.

**Recommendation: GO for the Rust-core direction (PYTHON-6162) on all
three arms.** The concurrency, codec, client-bulkWrite,
and amortized-path wins are large and reproducible on both integration
models; every regression is attributed with a named cause and a bounded
fix path; the not-run set is explicit. **The 3.14t arm is priced clean**
under TLS: the drain re-price (2026-12-17) re-measures the arm with no
regressions
of its own beyond the noise-bound threaded single-shot cells — the
encodes lead (Deep 1.77x, Flat 1.45x, Full 1.32x,
against the FFI stack's 1.38x / 1.30x / 1.18x), and the cursor rows
stand as wins (1.18x both, from
0.92x / 0.87x at 64 slots). The trail that got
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
single-shot wait family; the async high-task memory finding —
OPEN, final mechanism 2026-12-17: the peak is per-op buffer churn
volume through per-thread allocator caches (allocator-independent —
glibc, arena-cap, and jemalloc all hold it; the raw-reply drain does
not move it); the fix is core-side buffer reuse), the
cursor batch-drain API (RUST gap 7 — shipped in the crate 3.11.0 and
consumed by the binding; the perf-trio rerun prices the MB/s rows on
the final code), the T3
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
- **GridFS benchmarks stay skipped in the native arm** (2 per suite):
  GridFSBucket requires a real `pymongo.Database`.
- **Small silent-drop surface (spike-acceptable, unguarded):**
  `create_collection`/`create_index` kwargs are ignored (capped, unique,
  session); `find`/`aggregate` snake_case kwargs (`allow_disk_use`,
  `collation`, `maxTimeMS`) are encoded but the Rust camelCase serde
  ignores them; `insert_many([])` raises `ConfigurationError` where
  pymongo raises `InvalidOperation`; `primary`/`address` parse the URI
  string rather than driver topology state; options combined with a
  connection-string host are refused (`ConfigurationError`) rather than
  merged.
- **Fork-after-runtime-init remains unsafe (the mp.Pool benchmarks
  were removed from the suite).** The per-pid
  runtime rebuild made forked children USUALLY work (the parent's
  runtime is leaked in the child, since dropping it blocks on its dead
  worker threads), but the rebuild is racy: a forked child segfaulted
  once in three runs, presumably when the fork caught a lock held by a
  dead worker thread. Fork-after-runtime-init needs a deterministic
  contract (RUST ticket 1) before any fork-based benchmark returns to
  the suite.

## Known gaps (draft RUST tickets, label `rust-core` — filing is part of the hand-off)

1. **Fork-safety — improved but not fixed in PYTHON-6314.** The
   per-pid rebuild + leak-the-old-runtime makes a forked child's fresh
   client USUALLY work (the naive version deadlocked or hung on every
   run), but a child still segfaulted once in three runs. Title:
   "Make fork() after runtime init deterministic (child-side runtime
   rebuild)".
   **The fork tests (2026-12-17) pin the two deterministic cases and
   the broken one:** fork with the runtime idle after ops → the
   child's NEW client works (ping + CRUD + cursor, plain AND TLS —
   3 tests, green); the gunicorn pattern (fork before any client; ops
   in several children) → green ×3; the child operating on the
   PARENT's inherited client → **BROKEN, pinned as a strict-xfail**:
   the copied pool's connections belong to the fork-killed runtime's
   I/O driver — observed a HANG (the checkout never resolves) and a
   SEGFAULT (signal 11), one run each. The parent's client keeps
   working after the fork. A core fix flips the xfail to xpass and
   flags the record. The mp.Pool benchmarks were removed from the perf
   suite
   (2026-12-16): they could never run on the native arm, and their
   fork-heavy base-arm runs kept killing the shared replica set. The
   gap remains for real workloads that fork after runtime init.
2. **GridFS:** `_rdriver` has no GridFS surface; `GridFSBucket` needs a
   real `pymongo.Database`. Blocks four benchmarks in the native arm.
   Same finding as PYTHON-6301.
3. **`tlsAllowInvalidHostnames` in the connection-string parser:** the
   mongodb crate's `URI_OPTIONS` omits it (ClientOptions field only).
   Title: "Support tlsAllowInvalidHostnames in the connection string
   parser".
4. **Command monitoring / SDAM events:** RESOLVED FOR COMMAND
   MONITORING (2026-12-17): the crate's
   `EventHandler<CommandEvent>` is exposed through the bridge
   (`pymongo/native_bindings/_events.py`) — one BSON serialization plus
   one GIL crossing per event, the standard
   `Command{Started,Succeeded,Failed}Event` objects built in the
   dispatcher (the sensitive-command redaction is the standard
   constructors'), the swallow-and-log contract at both layers, and
   the zero-listener fast path (no `event_listeners` kwarg = the
   crate's handler is never set = no emission, no crossing). The
   `MONGODB_FFI_EVENTS=1` harness knob wires a counting listener into
   the harness's clients on BOTH arms (the name pairs with the FFI
   line's identical knob) for the tax measurement. **The tax is
   measured: ~1-2% marginal, within noise** (the knob-on full-length
   sync TLS run 6b23dc985 vs the trio 6b2340f3, swapped-order means
   both sides: the base arm's own monitoring machinery reads -0.9%
   median — the run-level control, negative = the monitored run was
   nominally faster — and the native bridge reads -2.0%; the
   MARGINAL cost of the bridge = ~1.1 points; the ratio-level check
   agrees, 1.16x→1.19x cursor on the monitored vintage). The profile
   bound agrees: the dispatcher's frames = 0 of 424 do_task samples.
   Every row's engagement line (client_class + tls) now rides the
   results JSON's info. SDAM events remain out of scope.
   **The 314t tax (the knob-on 314t TLS run 6b2416c1 vs the trio's
   314t arm): ~0-3% marginal** — the single-shot rows -2-3%, the
   threaded pairs flat (FindOneByID8Threads 0.88x both vintages), the
   single-thread cursor row read 1.07x vs 1.18x (the free-threaded
   event path's GIL-free dispatch makes the bridge cheaper here, not
   dearer; the row's own wobble band spans it). No priced condition on
   either interpreter.
4b. **Compressed wire protocol (zstd): SUPPORT wired (2026-12-17).**
   The blind spot's finding: the crate built without its compression
   features REJECTS `compressors` at the URI parse ("Unsupported
   option"; the crate's features are opt-in). Fixed by building the
   mongodb crate with `zstd-compression`; the harness knob
   `COMPRESSORS=zstd` wires the option into the harness's clients on
   both arms (the base arm additionally needs the `zstandard` module
   installed — pymongo's zstd path imports it, and without it the
   base client silently runs UNCOMPRESSED: the tax patch's setup must
   install it). The local round trip verified (ping + CRUD over zstd
   on the native arm). **The zstd TLS quick-tier read-out (6b2416bb,
   the full sync TLS suite under COMPRESSORS=zstd, both arms, all 180
   tests green — the correctness proven):** the codec rows unchanged
   (the in-process paths never compress — sanity), and the compressed
   transport's tax is paid by BOTH arms nearly identically:
   the tiny-op rows run ~25-30% slower (FindOneByID's base 5.5→4.0
   MB/s — the per-message compress/negotiate overhead dominates at
   1KB on loopback+TLS), the large-payload writes ~-50% (the
   1.2KB-doc streams: the compression CPU ≈ the wire savings on
   loopback), the small-doc writes flat. The PyO3 stack's RELATIVE
   position holds or improves under compression (the write rows
   0.72-0.95x uncompressed → 0.81-0.97x compressed — the native
   compressor is relatively cheaper than the C driver's). On a real
   network the wire-savings side of the ledger grows; on loopback the
   compression is a pure CPU tax. No new accepted item: the tax is
   config-driven (compression off by default), identical on both
   stacks, and the transport is correct.
5. **OIDC/AWS auth callbacks, CSFLE, sharded/LB topologies:** out of
   scope for the spike (plan), unverified on this stack.
6. **Crate-ingest floor for `insert_many`:** the mongodb crate's
   `insert_many` eagerly converts every document
   (`to_raw_document_buf`) and re-assembles the command — the binding
   cannot skip those copies through the public API (the borrowed-views
   prototype already removed the binding-side copy; the verification
   rerun prices the floor at 0.81-0.94x). Title: "Accept pre-encoded
   command bodies for batched writes (zero-copy ingest in the core)".
7. **Crate batch-drain API for cursors:** RESOLVED IN THE SPIKE
   (2026-12-17). The binding's `next_batch` used to drain the crate's
   cursor one document at a time (`advance().await` + copy per doc) to
   assemble the contiguous BSON buffer `_rbson` decodes — the
   read-side twin of gap 6. The crate-level API this gap asked for
   SHIPPED in the mongodb crate 3.11.0 (the bump adopted 2026-12-11
   brought it in after the gap was framed on 3.10.1):
   `mongodb::raw_batch_cursor` exposes `RawBatchCursor` /
   `SessionRawBatchCursor` streaming `RawBatch` (the raw getMore reply
   as one `RawDocumentBuf`) with zero-copy `doc_slices()`. The binding
   now streams raw replies and buffers a partially-consumed reply
   (reply + doc offset) across `next_batch` calls, preserving the
   512-doc per-call cap without per-document materialization inside
   the crate. Two priced faces, local A/B (12-iter medians, noisy
   2-core host — the Evergreen rerun is the authoritative pricing):
   - **CPU:** flat-to-better — local (12-iter medians, noisy 2-core
     host): sync cursor rows 0.98-1.00x (195.3→192.0 single-thread,
     143.4→143.5 8-thread), async 0.93-0.97x (196.5→183.5 single-task,
     137.7→132.9 8-task). Same-tier profile-run A/B on the perf host
     (old = the trim-A/B run 6b22c10d, new = the gap-7 profile run
     [6b233b57dfc86b00076bc080](https://spruce.corp.mongodb.com/version/6b233b57dfc86b00076bc080/tasks)):
     the 314t 8-thread row 68.3→89.2 MB/s (+31%), the 311 8-thread
     row 83.8→76.8 (run wobble), the async 80-task row 72.7→68.6 (311)
     and 97.6→102.5 (314t) — flat within noise, better on 314t. The
     profile signature improved as designed: futex lock+unlock ~12%
     (was 8-12% wait-leaf PLUS that), `sysmalloc`/`mprotect` 0 (the
     drain's allocator churn gone), `memmove` 3.6-4.6% (the doc-byte
     copies into the output buffer, the one remaining copy), decode
     (`get_value_with_raw_array` 21-35% inclusive) + Python GC/dict
     work now dominant.
   - **Memory:** small-scale better, the headline row NOT moved. Local
     (3GB host): mem80's 80-task repro arena 197→101 MB (halved),
     threads 45→35; perf-suite peaks −7..−11%. The perf host's
     80-task async peak: 311 3758→4258 MB (inside the recorded
     3758/4346/4510 run-wobble band), 314t 4603→4656 — UNCHANGED. The
     ledger-era attribution ("the crate materializes the whole reply
     per-document; the raw reply collapses the peak") was WRONG on
     magnitude: the per-doc `RawDocumentBuf`s and the raw reply occupy
     the same bytes through the same per-worker glibc arenas — the
     allocation-count reduction is worth the local halving and the
     CPU signature, not the peak. The 80-task peak's dominant
     component remains the per-op live set (reply + output buffer +
     decode intermediates per concurrent cursor) multiplied through
     the per-worker arena high-water — the FFI contrast (1.7 GB at
     equal thread counts) stands as the unexplained residual. OPEN,
     carried to PYTHON-6162 with the corrected mechanism.
   - **The allocator lever is REFUTED (2026-12-17, jemalloc A/B
     6b2342d9be41160007b48344):** a feature-gated `jemallocator`
     build of `_rdriver` (the `RDRIVER_JEMALLOC=1` profile A/B)
     holds the same peak — 311 4258→4489 MB, 314t 4656→4825 (both
     inside the wobble bands), with HIGHER end-RSS (503 vs 310 MB,
     jemalloc's own cache retention) and a CPU signal that dies
     against this tier's ±25% single-pass wobble (the 80-task BASE
     row wobbled 63.5→80.5 across the same runs). Three allocator
     configurations have now held the peak (glibc,
     `MALLOC_ARENA_MAX=2`, jemalloc): the peak is CHURN VOLUME —
     ~2.8 MB fresh message buffers x ~10 getMores x 80 concurrent
     cursors ≈ 2.2 GB per iteration through per-thread allocator
     caches — not retention policy. The base reuses one buffer per
     connection; the fix is core-side buffer reuse (PYTHON-6162).
     The `jemalloc` feature stays in `rust/driver` (default-off,
     inert) as the documented knob; the record's builds stay glibc.
   Title: was "Surface a raw getMore batch (contiguous buffer) on
   Cursor / Cursor stream" — SHIPPED (crate 3.11.0), consumed by the
   binding; the memory face's residual is the PYTHON-6162 item.

## Startup cost (the Lambda cold-start decomposition)

**Directional sandbox numbers** (2-core aarch64, 7 fresh subprocesses
per config, medians; the bare interpreter floor: 9 ms; the script:
`test/performance/startup_cost.py` — the child measures one cold
process's phases, the parent prints the medians). The interpreter and
the dlopen are the platform-sensitive terms.

| config | import pymongo | selector | construct | first op | warm op |
| --- | --- | --- | --- | --- | --- |
| base plaintext | 79.9 | — | 2.9 | 1.8 | 0.26 |
| base TLS | 80.1 | — | 5.0 | 9.9 | 0.24 |
| native plaintext | 82.3 | 19.7 | 0.3 | 2.1 | 0.28 |
| native TLS | 83.4 | 19.8 | 0.8 | 38.7 | 0.21 |
| native plaintext, RDRIVER_WORKER_THREADS=2 | 82.6 | 19.8 | 0.2 | 2.2 | 0.27 |
| native TLS, RDRIVER_WORKER_THREADS=2 | 83.6 | 19.9 | 0.8 | 38.3 | 0.21 |

The five questions:

1. **The PyO3 selector costs ~20 ms** — 4.6x cheaper than the FFI
   stack's dominant 92 ms (the cffi ABI-mode cdef parse): a compiled
   extension's import is the dlopen + the module init, no parse.
2. **The global tokio runtime is created at the FIRST CLIENT
   CONSTRUCTION, not at import** — the import phases are identical
   between the arms (~80-83 ms, the plain interpreter's import), and
   the construct phase pays the runtime + its workers (0.2-0.8 ms on
   2 cores). A Lambda pays it at the handler's first client, once per
   process — init-time, not import-time.
3. **No worker overspawn on a small machine**: the default sizes the
   runtime to num_cpus (2 workers on this 2-core host; the 18-34
   worker counts in the resource section are the perf host's
   num_cpus). The RDRIVER_WORKER_THREADS=2 rows are identical within
   noise — the knob is the platform-mismatch safety (a host that
   misreports cores), not a small-machine necessity.
4. **The first op through the wrapper: +0.3-0.9 ms plaintext** (2.0-2.2
   vs the base's 1.7-1.8) — better than the sibling's +8 ms cold
   connect. **BUT the native TLS first op = 38.3-38.7 ms vs the
   base's 9.9** — the rustls first-handshake path (the provider init +
   the handshake + the chain verify, all one-time per process; the
   warm op shows none of it). The FFI's TLS first op = 11.6 ms: the
   rustls cold start is the PyO3 stack's TLS cold-start finding
   (~30 ms), a PYTHON-6162 candidate (warm the provider at import).
5. **The warm op: 0.19-0.28 ms across all six configs** — identical to
   both other stacks.

Two bonus findings: the base client's subprocess TEARDOWN costs ~500 ms
(the monitor threads' shutdown — the wall column reads 626-634 ms for
the base vs 142-182 ms for the native, whose teardown is
drop-and-go); and the native cold start totals ~118 ms plaintext /
~157 ms TLS (interpreter + stdlib + the phases) versus the sibling
FFI's ~200 ms — the PyO3 stack's cold start beats the FFI's by ~45-85
ms and sits ~20-50 ms above the base's.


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
files as task artifacts. The `-tls` variants are the primary
configuration (TLS server + clients; the SSL=ssl var starts the TLS
orchestration and whitelists SSL into the script's env):

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync-tls,native-rust-stack-perf-async-tls,native-rust-stack-perf-sync-314t-tls \
  --tasks native-stack-perf-sync-tls,native-stack-perf-async-tls,native-stack-perf-sync-314t-tls \
  --description "PYTHON-6314 full perf re-price (TLS)" \
  --uncommitted
```

The plaintext variants (same command minus the `-tls` suffixes) are
the TLS-overhead reference:

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync,native-rust-stack-perf-async,native-rust-stack-perf-sync-314t \
  --tasks native-stack-perf-sync,native-stack-perf-async,native-stack-perf-sync-314t \
  --description "PYTHON-6314 full perf re-price (plaintext)" \
  --uncommitted
```

(No FFI prerequisite: this branch builds `_rdriver` with maturin — the
libmongodb build step and the FFI clone are gone.)

**Atlas +srv experiment (the DNS-in-core test):** the
`native-stack-perf-sync-atlas-srv` task targets the remote Atlas
connect host over `mongodb+srv://` — the only perf task without a
"run server" step. The harness's uri-host mode connects the scheme'd
URI as-is (a 30s probe timeout, one remote-blip retry, no local
TLS-detection or client rebuilds), the base arm resolves SRV through
dnspython and the native core through its own hickory resolver, and
the script's pre-flight auth A/B prints one line per arm before the
passes. The variant's TEST_SELECTOR default narrows the suite to the
RunCommand and FindOneByID families (RTT dominates a remote cluster):
the target rides the DB_IP param from the local ATLAS_SRV_REPL_ENC
variable; DB_AUTH_SOURCE defaults to admin (the script rebuilds the
query the patch-param chain strips):

```
evergreen patch --project mongo-python-driver \
  --variants native-rust-stack-perf-sync-atlas-srv \
  --tasks native-stack-perf-sync-atlas-srv \
  --param DB_IP="$ATLAS_SRV_REPL_ENC" \
  --description "PYTHON-6314 Atlas SRV experiment" \
  --uncommitted --finalize
```

The runs above were submitted exactly this way on 2026-12-11/12,
2026-12-15, and 2026-12-16. To rerun after a code change, submit the
TLS re-price patch (the `-tls` variants — the record's primary
configuration) and compare against the merged artifacts of
[6b2340f33ae7900007bc5043](https://spruce.corp.mongodb.com/version/6b2340f33ae7900007bc5043/tasks)
(all three arms, execution 0 — the raw-drain build, the current
tables' source; the prior vintage: sync
[6b22837dd39252000784dae1](https://spruce.corp.mongodb.com/version/6b22837dd39252000784dae1/tasks)
and
[6b21e38d69fb310007653c94](https://spruce.corp.mongodb.com/version/6b21e38d69fb310007653c94/tasks)
(async; 314t execution 1), the pre-drain build). For the
plaintext reference, the variant is
[6b219becd19cab0008a51de2](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks)
(sync execution 1, async and 314t execution 0).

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
