# Integration model comparison: the FFI stack and the native PyO3 stack

Two spikes measured the same Rust-core direction under two
integration models:

- **PYTHON-6301, the FFI stack** ([PR
  3275](https://github.com/mongodb/mongo-python-driver/pull/3275)):
  cffi bindings call a rebuilt `libmongodb` through its C ABI. The
  core is a custom FFI branch of the Rust driver (`ffi-python-6301`:
  the experimental `abr-egn@ffi` surface replayed onto driver main
  3.10.1, plus the `ffi-trampoline` callback dispatch).
- **PYTHON-6314, the native stack** ([PR
  3282](https://github.com/mongodb/mongo-python-driver/pull/3282)):
  a PyO3 extension (`_rdriver`) wraps the released mongodb Rust crate
  (3.11.0), replacing the cffi and `libmongodb` path.

For Python, the initiative's candidate list is a C-ABI FFI, a
translation layer written in C, or a translation layer written in
Rust. The two spikes measured the first and the third. The March
`_cnative` experiment measured the second. Both stacks share the Rust
BSON codec (`_rbson` over PyO3) and the `PYMONGO_NATIVE=1` selector,
and both ran the same methodology: full-length runs
(`NUM_ITERATIONS=100`), swapped-order arms merged to means, one host
per pair (`rhel90-dbx-perf-large`), a MongoDB 8.0.1-perf three-node
replica set, and the ±3% parity threshold. This document answers the
initiative's integration-model question for Python: what the two
models are, what the latest benchmarks say about each, and how their
risks and maintenance costs compare. The full per-benchmark tables
are in each spike's `BENCHMARK_RESULTS.md`. This document cites the
rows that differentiate the models.

## Binding mechanism

| | FFI stack (PYTHON-6301) | Native stack (PYTHON-6314) |
|---|---|---|
| Boundary | cffi calls the `libmongodb` C ABI | `_rdriver`, a PyO3/maturin extension |
| Core artifact | Custom branch, built from source | Released mongodb crate 3.11.0 |
| Interface contract | C header (`cbindgen`) plus an exported symbol list | The crate's Rust API, type-checked at compile time |
| Python side | `pymongo/native_bindings/` client shells | The same client shells plus option/error marshalling |
| Build prerequisites | Clone the FFI branch, replay conflicts, `cargo build --features ffi`, `cbindgen`, symbol audit (~2 min) | `maturin develop -m rust/driver/Cargo.toml` |

The C translation layer is already priced out: the March `_cnative`
experiment lost 16% on LargeDocInsertOne, 12% on SmallDocBulkInsert,
6% on LargeDocBulkInsert, and 3% on FindManyAndEmptyCursor against
base. Both spikes replaced it with `_rbson`, and the row returned to
parity (LargeDocInsertOne 1.00x and 1.01x on the native sync and
async arms, 0.99x on the FFI sync arm).

The difference the benchmarks price is who owns the core's API
surface. The FFI surface was built for PyMongo: the core accepts
pre-encoded BSON bodies and raw replies (`RunCommand::as_raw()` plus
`OwnedBson::from_raw`). The native stack consumes the crate's public
API, which eagerly converts every inserted document and re-assembles
the OP_MSG command, and the binding cannot skip those copies. The
legacy `insert_many` bulk rows carry that crate-ingest floor: sync
LargeDocBulkInsert 0.81x and SmallDocBulkInsert 0.88x on the native
stack, against 1.11x and 1.04x on the FFI stack. Lifting the floor
needs a core change (accepting pre-encoded command bodies, draft
RUST gap 6).

## Threading and event-loop model

- **FFI:** `libmongodb` runs a tokio multi-thread runtime. Results
  cross back through C callback function pointers dispatched by the
  ffi-trampoline. The contract is unsafe on both sides and carries a
  documented hazard: the FFI result and error structs are allocated
  in the async task's frame, so reading them after the callback
  returns reads freed memory (draft RUST gap 4).
- **Native:** a global fork-aware tokio runtime runs both APIs. The
  sync surface runs `block_on` with the GIL released. The asyncio
  bridge is pyo3-async-runtimes, which hands Rust futures to the
  Python event loop as awaited coroutines.

## How completions enter the language runtime

The FFI path enters Python through Rust-side callbacks: the core
invokes a C function pointer, the trampoline re-enters the
interpreter, and Python runs with the GIL re-acquired inside a tokio
worker. The native path enters through awaits: pyo3-async-runtimes
converts the core's futures into asyncio coroutines, so completion
runs on the Python event loop's thread rather than inside a worker.

One accepted regression of the FFI stack disappears with that
difference. On the FFI stack, async high-concurrency find regressed
to 0.86-0.89x: the GIL-held batch decode ran inside the tokio-worker
completion callback and blocked the single asyncio loop thread. On
the native stack the same rows read 0.96x (8 tasks) and 1.06x (80
tasks), and the regression leaves the accepted list.

## Interpreter-lock and scheduler handling

Both stacks release the GIL for the core's wait and re-acquire for
decode and marshalling. The free-threaded 3.14t arm stress-tested the
decode cache in both spikes: a process-wide mutex convoyed parallel
batch decodes (0.23x collapse), fixed first by 64-way hash sharding
(FFI stack, 8-thread cursor to 1.05x) and then by per-thread stripes
(native stack, to 1.18x). The lesson for PYTHON-6162 is the same
under either model: shared mutable caches need a no-GIL concurrency
design from the start, and enough capacity to keep their hit rates
(the native stack's decode rows later traced to stripe capacity, not
contention, and 2,048-slot stripes re-measure at parity).

## Fork safety with prefork servers

Neither stack is fork-safe today. On the FFI stack, a forked child of
a process holding the runtime deadlocks, so the four mp.Pool
benchmarks skip. On the native stack, the per-pid runtime rebuild
makes a forked child's fresh client usually work, but the rebuild is
racy: a child segfaulted once in three runs, presumably when the fork
caught a lock held by a dead worker thread. Both spikes skip the same
four benchmarks, and the draft RUST ticket is shared: make fork()
after runtime init deterministic (child-side runtime rebuild). For
prefork deployments (a gunicorn-style worker fork), the deterministic
contract is a product requirement, not a benchmark detail.

## Benchmark comparison (the PYTHON-6314 runs)

> **BASIS BROKEN — the FFI side's "TLS" run was plaintext.** The FFI's
> 6b2177a5 was submitted with `--param SSL=ssl`, but the run server
> function's vars override patch parameters: its task log prints
> `SSL='nossl'` and uses `replica_sets/basic.json` — plaintext
> servers. The native stack's TLS tables (6b22837d / 6b21e38d, the
> baked -tls variants) are real TLS. The cross-spike tables below are
> TLS-versus-plaintext for the FFI side and read as if the FFI carried
> a TLS tax it has not been measured under; the FFI's TLS rows are
> pending the re-measure on the baked `native-stack-perf-sync-tls`
> variant. The plaintext-vs-plaintext comparisons elsewhere in this
> document are unaffected.

Both stacks' comparison basis is TLS: the native stack's full-length
TLS tables
([6b22837d](https://spruce.corp.mongodb.com/version/6b22837dd39252000784dae1/tasks)
sync 3.11 and
[6b21e38d](https://spruce.corp.mongodb.com/version/6b21e38d69fb310007653c94/tasks)
async 3.11 + 314t, 2026-12-16, the current tree at 2048 slots per
thread, TLS replica sets throughout; the plaintext re-price
[6b219bec](https://spruce.corp.mongodb.com/version/6b219becd19cab0008a51de2/tasks)
is kept as the TLS-overhead reference) read against the FFI stack's
full-length TLS run
([6b2177a5](https://spruce.corp.mongodb.com/version/6b2177a57c9dae0007cec871/tasks),
2026-12-15). The two spikes ran on the same build variant
(`rhel90-dbx-perf-large`), the same replica set spec (MongoDB
8.0.1-perf, three nodes), and the same methodology, but not in the
same paired passes (the TLS runs are a day apart), so treat
cross-spike deltas within about twice the ±3% noise band as
indicative. The base arms agree closely across runs, which makes the
larger deltas trustworthy.

**Binding overhead (micro, 1M iterations, best of 5):** a cffi call
costs ~114 ns and a cffi callback round trip ~410 ns. A PyO3 call
costs ~16 ns. The PyO3 wrapper sheds about 100 ns per operation call
and 400 ns per callback round trip. Against per-operation costs in
the tens of microseconds, both are noise. The wait orchestration is
the architecture. The boundary contributes about 1%. On the perf
host the native arm parks ~61% of a single-shot command on the
`block_on` handoff versus the base arm's ~36% direct socket poll,
with compute ~6% either way.
**Rows the native stack improved beyond noise (3.11, the TLS tables):**

| Benchmark | FFI TLS ratio | Native TLS ratio |
|---|---|---|
| Async FindOneByID80Tasks | 0.87-0.90x | 3.70x |
| Async FindOneByIDUnlimitedTasks | ~1.85x | 3.16x |
| Async RunCommand80Tasks | 0.87-0.90x | 3.53x |
| Sync FindOneByID8Threads | 3.04-3.10x | 3.90x |
| Sync RunCommand8Threads | 3.04-3.10x | 3.95x |
| Sync DeepDecoding | ~1.26x | 1.31x |
| Sync DeepEncoding | 1.67x | 1.67x |
| Sync FlatEncoding | 1.50x | 1.50x |
| Async FindManyAndEmptyCursor | 1.17x | 1.22x |
| Async FindManyAndEmptyCursor80Tasks | 0.87-0.90x | 1.26x (regression gone) |
| Async LargeDocInsertOneUnlimitedTasks | 1.02x | 1.16x |
| Sync FindManyAndEmptyCursor | 1.05x | 1.18x |

**Rows it regressed:**

| Benchmark | FFI TLS ratio | Native TLS ratio |
|---|---|---|
| Sync LargeDocBulkInsert | ~1.1x | 0.77x (crate-ingest floor) |
| Sync SmallDocBulkInsert | ~1.04x | 0.85x |
| Sync LargeDocClientBulkInsert | ~1.22x | 0.94x (sub-parity) |
| Async LargeDocBulkInsert | ~1.11x | 0.90x |
| Sync FindManyAndEmptyCursor8Threads | 1.30x | 1.10x (TLS compounds the drain) |

TLS narrows the single-shot family on the native stack less than on
the FFI stack (sync RunCommand 0.88x native against 0.85x FFI;
SmallDocInsertOne 0.91x against 0.89x), and it reverses one row:
the sync 8-thread amortized cursor, where the FFI's batch-level
drain (1.30x) holds up under TLS better than the native stack's
per-document drain (1.10x from 1.51x plaintext — RUST gap 7 and
TLS's per-batch crypto compound there too). The ingest floor is
unchanged by TLS (0.77-0.90x).
**Free-threaded 3.14t:** the native stack's encodes lead further
(Deep 1.76x, Flat 1.47x, Full 1.32x, against the FFI stack's 1.38x /
1.30x / 1.18x), and the re-priced run re-measures the arm's whole
regression set as closed: the decode rows hold parity (FlatDecoding
1.01x, FullDecoding 0.99x) and the cursor rows are wins
(FindManyAndEmptyCursor 1.17x, 8 threads 1.16x) on the 2048-slot
build. Two attributions behind those rows are recorded as mechanism
knowledge: the stripe capacity (the per-thread stripes shipped at 64
direct-mapped slots, which the spec documents' key counts — flat 145,
full 91 — overflowed to a ~10% hit rate against the FFI branch's ~98%
at its 8,192-slot hash-sharded geometry; localized by an A/B against
the FFI branch's 1.02x/0.93x, fixed at 2,048 slots per thread, priced
at parity in [6b201f7f](https://spruce.corp.mongodb.com/version/6b201f7f281d7300072101e7/tasks))
and the binding's per-document cursor drain (RUST gap 7: `next_batch`
advances the crate's cursor one document at a time to assemble the
contiguous buffer Python decodes — the read-side twin of the
crate-ingest floor; the py-spy profiles put both arms park-bound at
8 threads and the native arm decode+drain-bound single-thread, while
the pure codec decodes at 0.95x). Under TLS the 314t arm re-measures
the same wins (the cursor pair 1.16x each, FindOneByID8Threads
1.17x, from the 6b21e38d TLS run). The native stack's verdict now
reads **go on all three arms**.

**The raw Rust driver's own numbers.** The rust-driver benchmarking
project runs the same spec BSON documents through criterion
benchmarks of the `bson` crate's plain API
([version 8fbcff69e](https://spruce.corp.mongodb.com/version/mongo_rust_driver_benchmarking_8fbcff69e629b964403ea8b0d99f8f67d79dad75/tasks),
2026-12-14, on `rhel90-dbx-perf-large`: the build variant every
performance number in this document uses). Its 10,000
iterations per pass match the PyMongo suite's `NUM_DOCS`, so MB/s
derives with the same formula (encoded document size times 10,000
over the median iteration time; document sizes: deep 2,286 B, flat
6,046 B, full 4,026 B). The comparison is between different projects
and harnesses, so treat it as indicative:

| Benchmark (3.11 sync) | Raw bson crate | `_cbson` base | `_rbson` (FFI stack) | `_rbson` (native stack) |
|---|---|---|---|---|
| Deep encode | 538 | 159 | 266 | 268 |
| Flat encode | 1,075 | 354 | 529 | 531 |
| Full encode | 478 | 197 | 237 | 237 |
| Deep decode | 53 | 127 | 158 | 165 |
| Flat decode | 161 | 301 | 299 | 298 |
| Full decode | 102 | 104 | 102 | 104 |

On decode, the crate's plain API is not the ceiling for the spike
codecs: `Document::from_reader` materializes an ordered map
per document, and the raw crate decodes Deep at 53 MB/s and Flat at
161 MB/s, well below `_cbson`'s straight-to-Python C decoder (127 and
301 MB/s) and 2-3x below `_rbson`'s batch pointer-array decode with
the key cache (158-165 and 298-299 MB/s). The spikes' decode gains
come from custom paths that already outrun the crate's general API.
On encode, the picture inverts: the crate's plain encode outruns
everything through Python by about 2x (538-1,075 MB/s against
202-543 MB/s). It serializes its own `Document` to bytes with no
interpreter in the loop, while every Python-side path pays the dict
walk, the GIL, and the call boundary. That share is the zero-copy and
direct-walk design space PYTHON-6162 prices, and it bounds what a
better Python encode path could recover.

**TLS is the production-reflective basis, and both stacks now carry TLS
data.** Most production connections run TLS, so the TLS numbers are the
comparison's primary basis; the plaintext full-length tables remain the
go/no-go record and the tier-matched pairing.

- **The FFI stack over TLS (full length, all three arms):** [version
  6b2177a5](https://spruce.corp.mongodb.com/version/6b2177a57c9dae0007cec871/tasks),
  2026-12-15. Sync 3.11 costs 0-6% (RunCommand 0.87x to 0.85x,
  SmallDocInsertOne 0.93x to 0.89x, the amortized cursor rows 1.12x to
  1.05x and 1.36x to 1.30x, the threaded wins 3.19-3.26x to
  3.04-3.10x; the codec control 0.98-1.01). Async 3.11 costs nothing
  (every quotient at or above 0.98: RunCommand 0.99x to 1.06x,
  FindManyAndEmptyCursor 1.03x to 1.17x, SmallDocInsertOneUnlimitedTasks
  2.51x to 3.23x; the 8/80-task rows unchanged — the GIL-held-callback
  mechanism is orthogonal to TLS). 314t costs 2-5% broadly, FullDecoding
  reverses to a win (0.93x to 1.02x), and the 8-thread cursor drops
  0.76x to **0.63x** — the per-batch wait orchestration and TLS's
  per-batch crypto compound on free-threaded threads. The runtime
  worker-count lever is measured and closed (workers=4: 0.51x,
  workers=16: 0.58x — the shipped one-worker-per-core default is the
  optimum), so the row is architecture-bound; its fix is the same
  direct-drive sync-capable core, whose payoff on this row TLS widened
  from ~24% to ~37%.
- **The native stack over TLS (full length, all three arms):** sync
  [6b22837d](https://spruce.corp.mongodb.com/version/6b22837dd39252000784dae1/tasks)
  (1h29m), async and 314t
  [6b21e38d](https://spruce.corp.mongodb.com/version/6b21e38d69fb310007653c94/tasks)
  (2h25m and 1h44m; the 314t task on execution 1 after the perf pool's
  primary-loss flake killed its first attempt), 2026-12-16 — the same
  TLS replica-set design as the FFI stack's run. The sync ratios read
  like the plaintext re-price (FindOneByID8Threads 3.90x,
  RunCommand8Threads 3.95x, DeepDecoding 1.31x, DeepEncoding 1.67x,
  FlatEncoding 1.50x, the ingest floor 0.77-0.85x), the async surface
  holds its wins (RunCommand80Tasks 3.53x, FindOneByID80Tasks 3.70x,
  SmallDocInsertOneUnlimitedTasks 2.98x), and the 314t cursor rows
  re-measure as wins under TLS (1.16x each, FindOneByID8Threads
  1.17x). The earlier quick tier
  ([6b21907a](https://spruce.corp.mongodb.com/version/6b21907a2277a900085b8847/tasks))
  keeps the base arm's TLS-overhead bands (its own C column, TLS
  against plaintext at matched knobs): compute-bound rows TLS-free
  (0.97-1.03x), op-latency-bound rows ~5-10%, chunk-streaming rows
  ~20-30%.

The TLS basis is complete: both stacks carry full-length TLS tables on
all three arms, tier-matched. The honest cross-stack statement: both
integrations ride the same core TLS (rustls in the core, no Python TLS
objects), the FFI stack's full-length TLS cost (0-6% sync, nothing
async, the 314t cursor outlier) and the native stack's full-length TLS
ratios (at plaintext parity, with the sync 8-thread amortized cursor
narrowing 1.51x to 1.10x) are consistent with each other, and TLS
changes no stack or integration-model decision.

**Resource footprint (threads, sockets, memory — the FFI stack's
replication of the native stack's experiment, 2026-12-16, and the
native stack's follow-up attribution, 2026-12-17):** both
spikes measured per-test peak RSS, thread counts, and socket counts
over the same plaintext profile subset (the FFI run
[6b22e61d](https://spruce.corp.mongodb.com/version/6b22e61d8237be0007691813/tasks)
/ [6b22e622](https://spruce.corp.mongodb.com/version/6b22e6229773b0000757f5e9/tasks);
the native stack's 6b229221 and its workers=8 A/B
[6b233038](https://spruce.corp.mongodb.com/version/6b2330387cdc670007254f04/tasks)).
The standing costs are the same model on
both stacks: 2x the OS threads on the native arm (9/18 on every sync
row — the tokio per-core workers, idle in the profiles), near-identical
socket counts (7/10 single-connection, 14/17 at 8 threads, 36/28 at 80
tasks), and single-thread RSS in the same band. The 80-task thread
difference is attributed and knob-tunable: the native arm's 36 (3.11)
/ 52 (3.14t) are the per-core workers plus a 10-13-thread tokio
blocking pool — the workers=8 A/B drops them to 20/23 with the
histogram reading `pythonx2,tokio-rt-workerx18`; the FFI's 19 are 18
workers plus the loop thread (the histograms:
`pythonx3,tokio-runtime-wx16`, no blocking-pool growth — and the
waker-bridge A/B proved the bridge mode does not change it).

**Memory: the async 80-task headline, with the mechanism now pinned by
both sides' A/Bs.** The native arm peaks at ~3.8-4.5 GB (3.11, the
wobble band) / ~4.6-4.8 GB (3.14t) over the same ~350-460 MB base;
the FFI arm holds ~1.7 GB. Three candidate mechanisms are
refuted: the per-document reply materialization (the crate 3.11.0's
`raw_batch_cursor` drained the raw reply and the peak did not move —
the CPU side of the drain gap closed with it, the 314t 8-thread row
68.3 → 89.2 MB/s at the profile tier), the allocator (jemalloc holds
the same peak), and per-thread allocator state (4x fewer workers
moved the peak only 4346 → 3685 MB). What remains, thread-insensitive
and allocator-independent: the **per-operation buffer churn volume**
(~2.2 GB/iteration at 80 tasks through per-thread allocator caches,
where the base reuses one buffer per connection) plus the **PyO3
boundary's per-op object materialization** — at the A/B's equal thread
counts the FFI holds ~1.7 GB at 19 threads where PyO3 holds ~3.7 GB
at 20. On 3.14t the end-of-test RSS (not the peak) is mimalloc's
retained freed pages, root-caused with an isolated probe and
deliberately not purged (the benchmarks model mimalloc's defaults).
For PYTHON-6162 this prices the high-concurrency memory caveat as
the PyO3 boundary's churn, open, with the FFI's callback path as the
measured contrast.

**The async bridge A/B — the F4 fix path measured and closed
(2026-12-17):** the candidate fix for the FFI's async
high-concurrency regression (the 8/80-task rows at 0.87-0.90x full
length) — schedule the loop from the completion callback and decode
in the coroutine's thread (`MONGODB_FFI_ASYNC_BRIDGE=waker`) — made
the 80-task row **worse** (0.74x to 0.59x, the peak RSS 1694 to 4206
MB, the thread profile identical:
[6b234636](https://spruce.corp.mongodb.com/version/6b234636f898200007d509f0/tasks)
against 6b22eb1c). The waker serializes all 80 cursors' decodes onto
the one loop thread; the callback mode's worker-side decode rotates
the GIL across 18 workers and pipelines with the waits. The FFI's
async row is architecture-bound within cffi — the same conclusion as
the native stack's sync 8-thread cursor: the fix is the other
integration's model or the direct-drive sync-capable core, not a
bridge tweak.

**Atlas +srv over WAN — the experiment both stacks ran, with
converging results.** Each spike ran the RunCommand/FindOneByID
families against the team's Atlas dev cluster over `mongodb+srv://`
(SRV + implied TLS + auth, each arm resolving SRV itself — the base
through dnspython, the cores through their own hickory resolvers):
the FFI run
[6b22b603](https://spruce.corp.mongodb.com/version/6b22b6037c9dae0007cc767f/tasks)
(the native arm needed the URI delegation's TLS/credential overlay
guarded), the native stack's run
[6b22ead1](https://spruce.corp.mongodb.com/version/6b22ead179c01700074f0925/tasks)
(its native pass needed a `build_uri` fix — the URI-host merge dropped
the separating `@` on embedded credentials; a third instance of the
URI-handling bug class). The readings agree: the single-shot rows are
at parity (FFI 1.06-1.09x, native 0.99-1.02x), the threaded rows win
about 2x (FFI 1.92/2.36x, native 1.99/2.16x), and the resource rows
hold the local profile (9/18 threads, 7/10 sockets, same RSS bands).
**The loopback single-shot regressions are loopback artifacts**: the
block_on handoff that costs ~1% of an operation on loopback is
invisible when every operation waits on the network — the
production read of the single-shot family is parity on both stacks.

**Verdict:** both spikes return GO for the Rust-core direction on
3.11 with attributed regressions, and the native stack reads go on
all three arms on the full-length TLS basis. The TLS-conditioned
regressions are owned on both stacks and ride the same direct-drive
fix path: the FFI stack's 314t 8-thread cursor (0.63x) and the
native stack's sync 8-thread amortized cursor (1.10x from 1.51x,
the per-document drain and TLS compounding) — both attributed, both
narrowing to the sync-capable-core agenda.

## The pluggable I/O model (wrapper supplies sockets, TLS, and DNS)

Both spikes put I/O in the core (tokio owns the sockets), so both
change the same Python-visible network behavior:

- **TLS configuration and trust stores.** Today PyMongo accepts an
  `ssl.SSLContext`, defaults the trust store to certifi, and supports
  OCSP stapling and `tlsCRLFile` through Python's ssl/OpenSSL. On the
  native stack, TLS options pass through the connection string to the
  crate's rustls: no SSLContext injection, no OCSP, no CRL, and
  `tlsAllowInvalidHostnames` is rejected by the crate's URI parser
  (draft RUST gap 3). The FFI spike's TLS was verified by a functional
  smoke (2026-12-15, a requireTLS replica set): server verification
  through `tlsCAFile`, fail-closed on an untrusted CA, and the
  invalid-certificate bypass all work through the same rustls path,
  so the two stacks share the same TLS behavior. The trust store would
  move from certifi and the system store to
  rustls's roots (implied by rustls, confirmed by the smoke's
  fail-closed behavior).
- **DNS resolution.** PyMongo resolves `mongodb+srv://` through
  dnspython in Python. With core-owned I/O, resolution moves into
  the core (the crate parses connection strings itself). Neither
  spike verified SRV behavior end to end. Record it as an open
  verification item.
- **Proxies.** PyMongo has no proxy support today, so nothing
  changes on either stack.

Could the runtime supply I/O through hooks instead? A protocol-only
core with a transport trait (the wrapper provides sockets and TLS,
the core keeps pooling, selection, and the wire protocol) would keep
the Python TLS and DNS behavior unchanged. The costs: the core's
executor must be driven by the wrapper's event loop, so every
readiness event and every chunk read or write crosses the binding
(16-410 ns each, per the micro) with GIL handoffs on the hot path;
TLS in the wrapper means the core sees plaintext streams and each
host language reimplements the TLS layer; and the concurrency gains
(2.68-4.16x on the threaded rows) depend on the core's current wait
structure, which a wrapper-owned loop would have to reproduce. Two
measurements keep the hooked design open: the raw blocking-socket
fast path reached **2.17-2.30x the C driver plaintext and 2.36x under
TLS** through the entire FFI stack on the corrected micro
([6b23dfb7](https://spruce.corp.mongodb.com/version/6b23dfb74b16d50007a6f3c5/tasks);
the earlier 0.999x-parity read was an invalid run — all seven arms
measured the base stack), and the single-shot
gap is all wait orchestration, not boundary crossings. Nothing in
either spike measured the hooked-I/O design itself. It is a
PYTHON-6162 design decision, and the priced alternative is to keep
core-owned I/O and port the missing TLS behavior into the core's TLS
stack (`tlsAllowInvalidHostnames`, OCSP, CRL) while treating
SSLContext injection as an accepted break.

## Runtime model: the C driver, the Python driver, and the tokio arms

The discussion above names "the C driver's approach". Three runtime
models appear across the two spikes and the base, and the
benchmark documents' shorthand blurs two of them.

**The Mongo C driver (libmongoc) is not the benchmark's base arm.**
The base column in every table is PyMongo: the driver logic, meaning
pooling, server selection, SDAM, the wire protocol, and auth, runs
in Python. C appears as two leaf accelerators, `_cbson` (the BSON
codec) and `_cmessage` (command message assembly). The network stack
is Python's `socket` and `ssl` modules. libmongoc, the actual Mongo
C driver, puts all of that in C and is absent from these benchmarks.
No spike measured it.

**The base arm's runtime model is the C driver's anyway.** Its sync
path has no runtime and no completion callback: the calling thread
sends on the socket, waits in `wait_for_read` (a `select` loop that
polls in slices of up to 500 ms so Ctrl-C and cancellation stay
responsive), and receives directly. CPython's socket module releases
the GIL around the blocking syscall. PyMongo's C extensions never do
(`_cbsonmodule.c` contains no `Py_BEGIN_ALLOW_THREADS` block), which
is why decode runs on the calling thread and why SDAM needs one
heartbeat thread per server. Direct drive, driver logic in the host
language, C for the hot leaves: the same runtime model as libmongoc's
sync API with different machinery underneath. This is what the fast
path's 2.17-2.30x micro read measures against, and it is why the base
arm runs the mp.Pool rows the native arms must skip.

**The native arms run a third model.** The Rust core runs a tokio
multi-thread runtime. The calling thread hands the operation over
(`block_on`, GIL released) and parks while a worker handles the
socket. The completion re-enters Python through callbacks (the FFI
stack) or awaited futures (the native stack).

The tradeoff between the second and third models, measured:

| | Direct drive (the C driver's model; the base arm) | Tokio multi-thread runtime (both native arms) |
|---|---|---|
| Sync path | The calling thread waits on the socket; no crossing, no contract | The calling thread parks on the handoff; a worker handles the socket |
| Single-shot sync rows | The reference: the direct-drive prototype reached 2.17-2.30x base / 2.36x TLS in the corrected micro, 2.07x and 4.37x in the suite regime (F20, RunCommand only, production bookkeeping omitted) | 0.87-0.94x, the accepted ~13% wait cost; the spawned wait structures measured within 2% of each other in the corrected micro (F7/F18), so the hop itself is the cost |
| Threaded and concurrent rows | The base, 1.0x by construction; no direct-drive Rust measurement exists on these rows | The architecture's case: 2.68-4.16x |
| asyncio surface | None in the core; the Python driver builds asyncio on Python sockets | Native: the pyo3-async-runtimes bridge, or the FFI callback path |
| Fork safety | No worker threads to hold locks at fork; the base arm runs the mp.Pool rows | The RUST gap 1 class; the per-pid runtime rebuild is racy (one segfault in three runs) |
| Result contract | The return value is the result | Callbacks (the ~410 ns round trip plus the result-lifetime hazard) or futures |
| 314t cursor residual | The direct-drive path keeps the base arm's free-threading gain | 0.87-0.92x: the per-batch wait machinery is interpreter-independent |
| Production semantics | To build: TLS, handshakes, monitoring, and auth in a sync core (F19 sizes it as a multi-week, architectural change against the async-only crate) | Present: the crate and the runtime carry them |

The runtime model is a core decision, and it is the higher-stakes
one: the binding models differ by about 1% of an operation, the
runtime models differ by about 13% on the single-shot sync rows, and
the concurrent gains come from the runtime. The recommendation that
follows is hybrid: keep the tokio runtime for the asyncio surface and
the concurrent rows, and give the sync surface a direct-drive entry
in the model the C driver and the Python driver's base arm already
share. The sync-capable core (the libmongoac agenda) is where
PYTHON-6162 carries that work.

## Risk comparison

**Short-term (taking either stack from spike to product):**

| Risk | FFI stack | Native stack |
|---|---|---|
| Core artifact | Custom branch must track driver main; each replay resolves Cargo and FFI conflicts | Released crate, but behavior pinned to its public API and 3.11.0 |
| Memory safety | Documented result-lifetime hazard at the C ABI (freed-memory read) | Borrow-checked boundary; PyO3 converts panics to Python exceptions |
| Behavioral correctness | InsertMany duplicate-key errors map to the wrong union branch; command-monitoring handler passed NULL; snake_case TLS kwargs (`tls_ca_file`) silently dropped by the kwargs mapping; `tlsCertificateKeyFile` populates an FFI field the core drops (presents no client certificate) | Silent-drop surface: `create_collection`/`create_index` kwargs and `find`/`aggregate` snake_case kwargs are ignored; `insert_many([])` raises the wrong error; option-plus-host combinations refused rather than merged |
| TLS | Exercised by a functional smoke: server verification, fail-closed, and the invalid-cert bypass work; client-cert presentation broken (field mapping); `tlsAllowInvalidHostnames` accepted but unexpressable by the core (openssl-tls only) | TLS exercised (the smoke plus 2 environment skips), with the rustls regressions listed above |
| Attribution completeness | 314t arm fully attributed | Attributed: the 314t decode rows were stripe capacity (fixed) and the cursor pair carries the per-document drain (RUST gap 7); the re-price reads no 314t regressions of its own |
| Functional coverage | 74 tests green | 87 tests green, including the TLS smoke |

The native stack's silent-drop surface is the most serious
short-term hazard: silently ignoring user options is a correctness
failure mode that benchmarks do not catch, and it must fail fast or
be merged before any production claim.

**Long-term (PYTHON-6162 and beyond):**

- Both models need the same core capabilities, so the core agenda
  does not change with the binding: the synchronous socket fast path
  (measured at 2.17-2.30x base / 2.36x TLS in the corrected micro; it
  recovers the ~13%
  single-shot sync gap at full length), zero-copy ingest for batched
  writes, deterministic fork behavior, GridFS, command monitoring and
  SDAM events, OIDC and AWS auth callbacks, CSFLE, and the CSOT
  policy (the `timeout=` deadline is a non-goal; the native methods
  must fail fast rather than swallow it).
- **FFI:** the boundary is a fork-maintained ABI. Every core rebase
  re-runs the replay, the header regeneration, and the symbol audit,
  and the unsafe result-lifetime contract persists until heap-boxed
  or documented away. The compensating upside is that the FFI
  surface accepts what the driver needs: pre-encoded bodies, raw
  replies, and micro-benchmark entry points are already in, so the
  core can take fixes without an upstream release.
- **Native:** the boundary tracks a released crate. Upgrades are a
  dependency bump instead of a replay, and PyO3's type checking
  catches drift at compile time. The cost is that the crate-ingest
  floor and any sync fast path require upstream core changes (draft
  RUST gap 6 and the libmongoac agenda), so the binding's ceiling is
  the crate's release cadence and API surface.

## Maintainability

- **Build and CI:** the native stack removed the FFI clone, the
  replay, `cbindgen`, and `LIBMONGODB_PATH`. A maturin build against
  a pinned crate version replaced them. The same Evergreen harness
  runs both stacks unchanged.
- **Boundary code:** cffi bindings are stringly-typed C ABI calls
  with manual struct lifetimes. PyO3 bindings are Rust with
  compile-time type checks and owned lifetimes. The FFI path's
  freed-memory hazard has no PyO3 equivalent.
- **Debuggability:** the FFI path spans four runtimes (Python, cffi,
  the C ABI, and tokio), which makes stack traces and symbolication
  harder. The native path spans two (Python and the PyO3 extension).
  Both spikes' py-spy native profiling worked identically.
- **The shared codec:** `_rbson` is the same code on both branches
  (the stripe scheme aside), so its maintenance does not depend on
  the integration-model choice.
- **Net:** the native stack is the cheaper boundary to maintain, and
  its costs are of a different kind: roadmap dependencies rather
  than code hazards.

## Summary

The two integration models are within about 1% of each other at the
boundary, and both carry the same architecture-inherent single-shot
cost on loopback — which the Atlas +srv runs show is a loopback
artifact: at real WAN RTT both stacks' single-shot rows are at parity
— so the Rust-core verdict does not depend on the choice.
Elsewhere the data separates them, on the full-length TLS basis both
spikes now carry. The native stack is ahead on concurrency (3.90-3.95x
versus 3.04-3.10x on the threaded sync rows, 2.53-3.70x versus
0.87-0.90x on the async task rows where the FFI stack's
GIL-held-callback regression does not appear), on encodes, and on
boundary safety and build simplicity. It is behind on the legacy
`insert_many` bulk rows (the crate's ingest floor, 0.77-0.90x versus
the FFI stack's ~1.0-1.1x), on the high-concurrency memory face (the
80-task peak ~3.8-4.5 GB versus the FFI's ~1.7 GB — the per-op buffer
churn plus the boundary's per-op materialization, pinned by the A/Bs,
and knob-tunable only in part), and on TLS expressiveness until the
core's rustls gains the missing options. Under TLS one row reverses:
the sync 8-thread amortized cursor narrows to 1.10x (from 1.51x) while
the FFI stack's batch-level drain holds 1.30x. Its 314t arm carries
no regressions of its own (the cursor rows are 1.16-1.17x wins under
TLS); the cursor drain's CPU share is closed (the crate 3.11.0's
`raw_batch_cursor` is consumed), leaving the batch-level drain's
shape advantage as the lever that pushes the cursor rows higher. The
FFI stack's costs are a maintained fork, an unsafe ABI contract, and
a replay cost on every core rebase, plus its own async
high-concurrency regression (architecture-bound: the waker-bridge A/B
closed the last binding-layer lever). For
PYTHON-6162, the native PyO3 model is the recommendation, with the
crate-ingest floor and the high-concurrency memory churn as its two
priced core changes.
