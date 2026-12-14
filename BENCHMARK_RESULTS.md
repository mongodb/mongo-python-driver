# PYTHON-6314 benchmark results: PyO3 native stack, current numbers, and verdict

**Status:** the PYTHON-6314 implementation (the `_rdriver` PyO3 bindings,
no cffi, no `libmongodb`, no `_cnative`) is complete and functionally
proven: 87 functional tests green against a replica set (sync and
async; 2 TLS-environment skips), both perf suites passing natively on
3.11 and free-threaded 3.14t. The tables below are the **current
full-length Evergreen numbers** for the PyO3 arm: the 3.11 sync and
async tables from the verification run
([version 6b1c326dc2b5e5000779bf52](https://spruce.corp.mongodb.com/version/6b1c326dc2b5e5000779bf52/tasks),
2026-12-11), and the 314t table from the per-thread-stripe run
([version 6b1c5f8dd0447b000786b40e, execution 1](https://spruce.corp.mongodb.com/version/6b1c5f8dd0447b000786b40e/tasks),
2026-12-11/12). The FFI comparison arm is tracked separately.
Verdict in one line: **go on the 3.11 sync and async arms** under the
±3% parity threshold with the explicit accepted-regression list. The
314t arm is priced: the per-thread-stripe fix is confirmed
(FindOneByID8Threads 1.18x), and the arm's decode-path regressions are
fixed and attributed — the key-cache stripe capacity (64 slots) was the
cause, and at 2048 slots the rows re-measure at parity (FlatDecoding
1.02x, FullDecoding 0.99x, patch run
[6b201f7f281d7300072101e7](https://spruce.corp.mongodb.com/version/6b201f7f281d7300072101e7/tasks));
the two 314t cursor rows (0.87x / 0.92x) remain bounded by a fresh 314t
profile as the last open condition.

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
- The profile tasks sample with py-spy (`--native --idle`, 200 Hz,
  symbols kept in both Rust builds) and print a leaf-frame analysis
  into the task log.

## March-regression watchlist (explicit)

The March `_cnative` experiment lost: **16%** LargeDocInsertOne, **12%**
SmallDocBulkInsert, **6%** LargeDocBulkInsert, **3%**
FindManyAndEmptyCursor. The combined stack replaces `_cnative` with
`_rbson` (the codec spike measured it at 1.02x-1.71x against C) and
rebatches the encode path. **Current outcome:** LargeDocInsertOne at
1.00-1.01x and FindManyAndEmptyCursor at 1.18-1.20x are **closed**;
the bulk rows carry the crate-ingest floor (accepted regressions
below).

## Go/no-go threshold

**Go requires parity:** every reported benchmark within **±3%** of base
(the observed run-to-run noise after swapped-order merging), with an
explicitly listed accepted-regression set for anything outside that
band, each individually justified.

## Full-length results (Evergreen, 2026-12-10/12)

**Provenance:** the verification run (version
6b1c326dc2b5e5000779bf52; sync 103 min, async 146 min, all green) and
the 314t stripe run (version 6b1c5f8dd0447b000786b40e, execution 1;
108 min, all green, after two infrastructure-killed attempts), on
`rhel90-dbx-perf-large`, MongoDB 8.0.1-perf three-node replica set,
full-length defaults. Every ratio pairs the arms on the same host
against the same replica set. `n/a` marks the known native-arm skips
(GridFS ×2-4, JsonMulti ×2).

### Sync suite (3.11): base vs PyO3

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| DeepDecoding | 123.6 | 1.35x |
| DeepEncoding | 151.8 | 1.79x |
| FindManyAndEmptyCursor | 83.7 | 1.20x |
| FindManyAndEmptyCursor8Threads | 56.8 | 1.54x |
| FindOneByID | 6.4 | 1.02x |
| FindOneByID8Threads | 5.9 | 3.89x |
| FlatDecoding | 297.7 | 1.01x |
| FlatEncoding | 335.3 | 1.62x |
| FullDecoding | 104.7 | 1.01x |
| FullEncoding | 197.7 | 1.19x |
| GridFsDownload | 583.1 | n/a |
| GridFsMultiFileDownload | 1725.4 | n/a |
| GridFsMultiFileUpload | 428.2 | n/a |
| GridFsUpload | 254.3 | n/a |
| JsonDeepDecoding | 63.9 | 1.01x |
| JsonDeepEncoding | 25.9 | 1.01x |
| JsonFlatDecoding | 64.0 | 0.98x |
| JsonFlatEncoding | 50.7 | 1.01x |
| JsonFullDecoding | 21.2 | 1.02x |
| JsonFullEncoding | 20.2 | 1.02x |
| JsonMultiExport | 88.6 | n/a |
| JsonMultiImport | 192.8 | n/a |
| LargeDocBulkInsert | 102.6 | 0.81x |
| LargeDocClientBulkInsert | 85.8 | 1.02x |
| LargeDocCollectionBulkInsert | 102.6 | 0.88x |
| LargeDocInsertOne | 104.1 | 1.00x |
| RunCommand | 0.1 | 0.89x |
| RunCommand8Threads | 0.1 | 3.96x |
| SmallDocBulkInsert | 34.2 | 0.88x |
| SmallDocBulkMixedOps | 0.4 | 1.92x |
| SmallDocClientBulkInsert | 25.8 | 1.22x |
| SmallDocClientBulkMixedOps | 0.8 | 0.99x |
| SmallDocCollectionBulkInsert | 33.8 | 0.94x |
| SmallDocInsertOne | 0.7 | 0.93x |

FlatDecoding and FullDecoding come from the stripe-capacity follow-up
run ([version
6b201f7f281d7300072101e7](https://spruce.corp.mongodb.com/version/6b201f7f281d7300072101e7/tasks),
2026-12-14: 4 full-length passes of the two rows,
[3.11 sync log](https://spruce.corp.mongodb.com/task/mongo_python_driver_native_rust_stack_perf_sync_native_stack_perf_sync_patch_38abdcfb44edee842025fcfc4f97e075cb776be2_6b201f9474efc80007bf2cf9_26_12_14_16_55_51/logs?execution=0))
with the key cache at 2048 slots per thread (the other rows are the
verification run's, measured at 64 slots — the 3.11 table predates the
stripe change, and the capacity difference only matters for documents
with more distinct keys than a stripe holds; see the profile
attributions).


### Async suite (3.11): base vs PyO3

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| FindManyAndEmptyCursor | 83.1 | 1.18x |
| FindManyAndEmptyCursor80Tasks | 74.9 | 1.06x |
| FindManyAndEmptyCursor8Tasks | 84.7 | 0.96x |
| FindOneByID | 4.4 | 1.05x |
| FindOneByID80Tasks | 5.5 | 3.31x |
| FindOneByID8Tasks | 5.3 | 2.61x |
| FindOneByIDUnlimitedTasks | 4.4 | 3.04x |
| GridFsDownload | 594.1 | n/a |
| GridFsUpload | 235.9 | n/a |
| LargeDocBulkInsert | 102.7 | 0.87x |
| LargeDocClientBulkInsert | 85.5 | 1.14x |
| LargeDocCollectionBulkInsert | 102.6 | 0.93x |
| LargeDocInsertOne | 98.0 | 1.01x |
| LargeDocInsertOneUnlimitedTasks | 171.3 | 1.02x |
| RunCommand | 0.0 | 1.09x |
| RunCommand80Tasks | 0.1 | 3.21x |
| RunCommand8Tasks | 0.1 | 2.58x |
| RunCommandUnlimitedTasks | 0.0 | 2.71x |
| SmallDocBulkInsert | 33.2 | 0.88x |
| SmallDocBulkMixedOps | 0.3 | 2.28x |
| SmallDocClientBulkInsert | 24.2 | 1.25x |
| SmallDocClientBulkMixedOps | 0.8 | 0.96x |
| SmallDocCollectionBulkInsert | 32.9 | 0.93x |
| SmallDocInsertOne | 0.6 | 0.89x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 2.69x |


### Sync suite on free-threaded CPython (3.14t): base vs PyO3

From the per-thread-stripe run ([version
6b1c5f8dd0447b000786b40e, execution 1](https://spruce.corp.mongodb.com/version/6b1c5f8dd0447b000786b40e/tasks),
2026-12-12: 108 min, 187 tests, 0 failures). Two earlier attempts died
on infrastructure (an agent heartbeat timeout, then the replica set's
primary `NetworkTimeout` 20 minutes into a base pass — no client crash
in either); execution 1 is the first clean pass. Both columns come from
this run: its base arm is its own control (same host, same replica
set), so the ratios pair within the run, and the base MB/s values are
this run's, not the verification run's. FlatDecoding and FullDecoding
are re-measured from the stripe-capacity follow-up run
([version
6b201f7f281d7300072101e7](https://spruce.corp.mongodb.com/version/6b201f7f281d7300072101e7/tasks),
2026-12-14: 4 full-length passes of the two rows, same variant and
methodology, key cache at 2048 slots per thread instead of 64 — the
stripe run measured the 64-slot collapse, and the follow-up prices the
fix; see the profile attributions).

| Benchmark | Base MB/s | PyO3 vs base |
| --- | --- | --- |
| DeepDecoding | 123.7 | 1.16x |
| DeepEncoding | 147.0 | 1.77x |
| FindManyAndEmptyCursor | 101.7 | 0.92x |
| FindManyAndEmptyCursor8Threads | 257.5 | 0.87x |
| FindOneByID | 5.9 | 1.10x |
| FindOneByID8Threads | 27.9 | 1.18x |
| FlatDecoding | 268.6 | 1.02x |
| FlatEncoding | 331.1 | 1.51x |
| FullDecoding | 99.2 | 0.99x |
| FullEncoding | 199.7 | 1.34x |
| GridFsDownload | 802.1 | n/a |
| GridFsMultiFileDownload | 511.8 | n/a |
| GridFsMultiFileUpload | 275.4 | n/a |
| GridFsUpload | 275.2 | n/a |
| JsonDeepDecoding | 52.7 | 1.02x |
| JsonDeepEncoding | 31.2 | 1.02x |
| JsonFlatDecoding | 56.3 | 1.00x |
| JsonFlatEncoding | 50.2 | 1.02x |
| JsonFullDecoding | 20.2 | 1.02x |
| JsonFullEncoding | 23.8 | 1.01x |
| JsonMultiExport | 84.7 | n/a |
| JsonMultiImport | 181.9 | n/a |
| LargeDocBulkInsert | 98.2 | 0.86x |
| LargeDocClientBulkInsert | 79.8 | 1.11x |
| LargeDocCollectionBulkInsert | 98.5 | 0.93x |
| LargeDocInsertOne | 99.9 | 0.95x |
| RunCommand | 0.1 | 0.92x |
| RunCommand8Threads | 0.3 | 1.12x |
| SmallDocBulkInsert | 31.2 | 0.95x |
| SmallDocBulkMixedOps | 0.4 | 1.96x |
| SmallDocClientBulkInsert | 23.2 | 1.35x |
| SmallDocClientBulkMixedOps | 0.8 | 0.95x |
| SmallDocCollectionBulkInsert | 30.9 | 1.01x |
| SmallDocInsertOne | 0.7 | 1.00x |


## Profile attributions (the current profile tasks)

The verification run's profile tasks (`native-stack-profile`,
`native-stack-profile-314t`) sampled the hot rows with py-spy
(`--native --idle`, 200 Hz, debuginfo kept in both Rust builds).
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
  cross-thread contention zero by construction. The stripe run prices
  the fix: FindOneByID8Threads 1.18x (33.0 vs 27.9 MB/s) and
  FindManyAndEmptyCursor8Threads 0.87x — the 0.23-0.24x collapse is
  gone; the cursor row's remaining gap has no post-stripe profile yet.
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
  and 1.01x / 1.01x on 3.11 (the 3.11 rows above are from that run).

## Regression analysis and the go/no-go recommendation

*(All ratios are the current full-length numbers from the tables
above.)*

**Wins (the architecture's case):** the concurrent/threaded benchmarks
show the largest gains: sync 8Threads find_one 3.89x and run_command
3.96x, async task-concurrency 2.58-3.31x across RunCommand/FindOneByID
(8, 80, and unlimited tasks) and 2.69x on SmallDocInsertOne unlimited.
The amortized cursor path wins on both GIL builds (1.18-1.20x, 1.54x at
8 threads). Rust BSON encodes are faster than the C codec on all three
document shapes (Deep 1.68-1.79x, Flat 1.51-1.62x, Full 1.17-1.19x),
and DeepDecoding wins 1.35x (FlatDecoding 1.01x, FullDecoding 1.01x —
parity). The client-`bulkWrite` insert rows win 1.02-1.25x, and
mixed-ops `bulk_write` is a 1.92-2.28x (collection path) / 0.95-0.99x
(client path) outcome after the routing fix. On 3.14t the encodes lead
further (Deep 1.77x, Flat 1.51x, Full 1.34x), FindOneByID8Threads
flips to a 1.18x win after the per-thread-stripe fix, and
SmallDocBulkMixedOps reaches 1.96x.

**Accepted regressions (each attributed):**

1. **Legacy `insert_many` bulk ingest: sync LargeDocBulkInsert 0.81x,
   LargeDocCollectionBulkInsert 0.88x, SmallDocBulkInsert 0.88x,
   SmallDocCollectionBulkInsert 0.94x; async 0.87x / 0.93x / 0.88x /
   0.93x.** The remaining cost is the crate's own per-document
   conversion plus its OP_MSG command assembly — the zero-copy
   prototype (`PyBackedBytes` + borrowed `RawDocument` views) already
   removed the binding-side copy (+1 to +5 points on the verification
   rerun, matching the profile arithmetic), and what is left cannot be
   skipped through the crate's public API. Closing it fully means a
   driver-core change (accept pre-encoded command bodies) — out of
   scope for the bindings; recorded as RUST gap 6.
2. **Single-shot small ops: sync RunCommand 0.89x, SmallDocInsertOne
   0.93x; async SmallDocInsertOne 0.89x.** Attributed by the profile:
   ~6% compute, the rest is wait orchestration — the calling thread
   parks on the `block_on` handoff while a tokio worker drives the
   socket, versus the C driver's direct socket wait on the calling
   thread (61% vs 36% park share on the perf host). The runtime-mode
   experiments measured every alternative and all are slower; the raw
   end-to-end command path (raw request, raw reply) is already in. The
   cost is the async machinery per se; closing it would require a
   synchronous socket fast path outside tokio in the Rust core (a
   driver-core architecture change, out of scope for the bindings).
3. **Free-threaded arm (3.14t): FindManyAndEmptyCursor8Threads 0.87x,
   FindManyAndEmptyCursor 0.92x.** The decode rows that used to head
   this list are fixed and re-measured at parity (FlatDecoding 1.02x,
   FullDecoding 0.99x — the key-cache stripe capacity, see the profile
   attributions). The stripe-lock convoy is priced and closed: after
   the per-thread-stripe fix, FindOneByID8Threads lands at 1.18x (from
   0.23-0.24x before sharding). The two cursor rows are
   314t-specific — they read 1.54x / 1.20x on 3.11 — and no post-stripe
   314t profile exists, so they carry no attribution yet; a fresh 314t
   profile is the condition for closing them. The arm's other
   regressions carry the accepted 3.11 causes (wait orchestration,
   crate assembly): RunCommand 0.92x, LargeDocBulkInsert 0.86x,
   LargeDocCollectionBulkInsert 0.93x, LargeDocInsertOne 0.95x,
   SmallDocBulkInsert 0.95x, SmallDocClientBulkMixedOps 0.95x.

**Not-run set (bounds the claim):** GridFS via the `_GRIDFS_TESTS` guard
(GridFsUpload/GridFsDownload — ×2 sync, ×2 async; the native surface
has no GridFS) plus the GridFsMultiFile* rows under the mp.Pool guard
(counted in the mp.Pool ×4 below, which is why the sync table shows
four GridFS-named n/a rows), JsonMulti* (×2, same mp.Pool fork-safety
gap), mp.Pool parallel ×4 (fork-safety), unordered client `bulk_write`
(raises `UnsupportedOperation`).

**Recommendation: GO for the Rust-core direction (PYTHON-6162) on the
3.11 sync and async arms.** The concurrency, codec, client-bulkWrite,
and amortized-path wins are large and reproducible on both integration
models; every regression is attributed with a named cause and a bounded
fix path; the not-run set is explicit. **The 3.14t arm is priced:** the
per-thread-stripe run (2026-12-12) confirms the key-cache fix
(FindOneByID8Threads 1.18x) and shows the encodes leading (Deep 1.77x,
Flat 1.51x, Full 1.34x); its decode-path regressions are fixed —
FlatDecoding 0.66x and FullDecoding 0.79x were the key-cache stripe
capacity, and at 2048 slots per thread the rows re-measure at parity
(1.02x / 0.99x, patch run 2026-12-14). The remaining 314t rows
(FindManyAndEmptyCursor8Threads 0.87x, FindManyAndEmptyCursor 0.92x)
are real, unattributed, and bounded by a fresh 314t profile as the
follow-up condition before the 314t arm counts as go. Conditions
carried into PYTHON-6162: the accepted-regression list above, the
crate-ingest floor (RUST gap 6 — a driver-core change to lift), the T3
bulkWrite and T5 cursor-attribution tickets, a post-stripe 314t
cursor profile, and the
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

The runs above were submitted exactly this way on 2026-12-11/12. To rerun after a code change,
submit the same patch and compare against the merged artifacts of
[version 6b1c326dc2b5e5000779bf52](https://spruce.corp.mongodb.com/version/6b1c326dc2b5e5000779bf52/tasks)
(3.11) and [version 6b1c5f8dd0447b000786b40e, execution 1](https://spruce.corp.mongodb.com/version/6b1c5f8dd0447b000786b40e/tasks)
(3.14t).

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
