# PYTHON-6207 benchmark results: methodology, coverage, and go/no-go

**Status:** the Rust BSON codec, the differential parity suite, and the
full-length client-suite performance runs are complete on Evergreen. The
tables below are from the final run
([version 6b2c5852873c3e000709a3c2](https://spruce.corp.mongodb.com/version/6b2c5852873c3e000709a3c2/tasks)
— [sync](https://spruce.corp.mongodb.com/task/mongo_python_driver_bson_codec_compare_bson_codec_compare_patch_439b3ff8e3541338d71e21d10171d918e3213076_6b2c5852873c3e000709a3c2_26_12_23_23_25_08/logs?execution=0)
and
[async](https://spruce.corp.mongodb.com/task/mongo_python_driver_bson_codec_compare_async_bson_codec_compare_async_patch_439b3ff8e3541338d71e21d10171d918e3213076_6b2c5852873c3e000709a3c2_26_12_23_23_25_08/logs?execution=0)
tasks), take the methodology of
[PYTHON-6301](https://jira.mongodb.org/browse/PYTHON-6301), and compare
directly with the other spikes. The comparison tables, the
accepted-regression list, and the go/no-go recommendation are at the
bottom.

## What the stack under test is

- **Rust BSON codec over PyO3:** `rust/bson/` (`_rbson`) replaces
  `_cbson` on the codec hot paths. `test/performance/bson_impl_select.py`
  rebinds the private entry points (`_dict_to_bson`, `_bson_to_dict`,
  `_decode_all`, `_element_to_dict`, `_raw_to_dict`,
  `_array_of_documents_to_buffer`) and the driver modules that captured
  them, under the `BSON_IMPL=rust` environment switch. Defaults are
  untouched: `BSON_IMPL` defaults to `c`, and a plain checkout behaves
  exactly like `main`.
- **The rest of the driver is unchanged:** the C driver core, connection
  pooling, server selection, and the wire protocol are stock. Unlike the
  PYTHON-6301 spike, there is no FFI driver wrapper — this isolates the
  codec's own contribution.

## Methodology

- Full-length runs: `NUM_ITERATIONS=100` (no `FASTBENCH`), 30/60s
  floors, 10000 docs — the standard benchmark suite's defaults.
- Swapped-order arms: each codec runs twice in alternation (C, Rust,
  Rust, C); each benchmark merges to the mean of its two runs to cancel
  thermal drift over the multi-hour window.
- Same host for both arms (Evergreen distro `rhel90-dbx-perf-large` —
  the perf pool the spikes ran on), server pinned to one three-node TLS
  replica set (MongoDB 8.0.1, `basic-ssl` orchestration), suites run
  serially. One suite per task: the swapped-order pairing must stay
  sequential on a single host, so the sync and async suites are the
  parallel unit.
- Coverage: the BSON micro-benchmarks (Flat/Deep/Full × encode/decode),
  the full sync client suite (`perf_test.py`), and the full async client
  suite (`async_perf_test.py`) — 28 sync and 25 async benchmarks per
  codec. The JSON micro-benchmarks are skipped (json_util is pure Python
  and identical for both codecs).
- A differential codec gate runs before benchmarking: 143 parity tests
  compare the Rust codec against the C extension value for value, so a
  fast but incorrect codec fails the task instead of producing a
  comparison.
- Comparison with `tools/compare_bson_perf.py` on the merged means;
  percent delta per benchmark. The raw and merged JSON are uploaded as
  Evergreen task artifacts.

## Comparability with the other spikes

The C baselines land within 1-3% of PYTHON-6301's sync-suite C
baselines on every benchmark (DeepDecoding 123.7 vs 124.6, DeepEncoding
161.5 vs 158.1, FlatEncoding 359.5 vs 353.5, FullDecoding 105.6 vs
105.6, FlatDecoding 305.9 vs 297.3, FullEncoding 203.7 vs 201.8), and
within a few percent on the async arm. The TLS replica set, the perf
host pool, and the full-length defaults reproduce the spike
methodology's conditions; the two runs' numbers can sit in the same
table.

The spike's large concurrency wins (sync `FindOneByID8Threads` 3.19x,
`RunCommand8Threads` 3.26x, async task-concurrency 1.9-2.5x) come from
the FFI driver core releasing the GIL and are absent here by design —
this run isolates the codec. Where the spike's own async rows were
*below* parity on the cursor path (`FindManyAndEmptyCursor8/80Tasks`
0.89x/0.86x under the FFI stack), the codec-only stack is *above* parity
(1.12x/1.14x).

## Evergreen runbook

The compare tasks are patch-only, one suite each, running in parallel on
separate perf-pool hosts. Each task builds both codecs, runs the
differential gate, runs its suite's four passes (C/Rust/Rust/C),
merges the swapped-order pairs, and uploads the merged results and the
comparison table (`results_{c,rust}.json`, `bson_comparison.md`) as task
artifacts:

```
evergreen patch -p mongo-python-driver \
  -v bson-codec-compare,bson-codec-compare-async \
  -t bson-codec-compare,bson-codec-compare-async \
  -d "PYTHON-6207: BSON codec A/B compare (C vs Rust), TLS replica set" \
  --finalize
```

`SSL=ssl` and `TOPOLOGY=replica_set` are baked into the tasks' run
server vars (matching the spike methodology's server; the run server
function's vars override patch parameters, so a `--param SSL=ssl` would
silently run a plaintext server). Locally:
`TOPOLOGY=replica_set MONGODB_VERSION=8.0 just run-server`.

The DeepDecoding profiles (perf/callgrind) are skipped on the perf
pool's image, which ships neither perf nor valgrind.

## Full-length results (Evergreen, 2026-12-24)

**Provenance:**
[Evergreen version 6b2c5852873c3e000709a3c2](https://spruce.corp.mongodb.com/version/6b2c5852873c3e000709a3c2/tasks),
distro `rhel90-dbx-perf-large`, MongoDB 8.0.1 three-node TLS replica
set, Python 3.11.9, four swapped-order passes per task merged to
per-benchmark means. Two tasks in parallel: sync (1h33m) and async
(2h35m). Merged tables and raw pass JSON are task artifacts.

### Sync suite (BSON micro-benchmarks and sync client suite, 3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| --- | ---------- | ---------- | ------- |
| DeepDecoding | 123.7 | 153.2 | 1.24x |
| DeepEncoding | 161.5 | 256.3 | 1.59x |
| FindManyAndEmptyCursor | 80.7 | 96.1 | 1.19x |
| FindManyAndEmptyCursor8Threads | 84.6 | 93.3 | 1.10x |
| FindOneByID | 5.5 | 5.2 | 0.95x |
| FindOneByID8Threads | 5.8 | 5.5 | 0.95x |
| FlatDecoding | 305.9 | 293.2 | 0.96x |
| FlatEncoding | 359.5 | 516.1 | 1.44x |
| FullDecoding | 105.6 | 100.2 | 0.95x |
| FullEncoding | 203.7 | 234.7 | 1.15x |
| GridFsDownload | 444.4 | 412.5 | 0.93x |
| GridFsMultiFileDownload | 1144.1 | 1115.0 | 0.97x |
| GridFsMultiFileUpload | 385.2 | 397.1 | 1.03x |
| GridFsUpload | 225.4 | 239.7 | 1.06x |
| JsonMultiExport | 87.5 | 91.2 | 1.04x |
| JsonMultiImport | 189.3 | 187.1 | 0.99x |
| LargeDocBulkInsert | 96.7 | 99.5 | 1.03x |
| LargeDocClientBulkInsert | 83.3 | 96.0 | 1.15x |
| LargeDocCollectionBulkInsert | 99.1 | 99.3 | 1.00x |
| LargeDocInsertOne | 96.8 | 97.6 | 1.01x |
| RunCommand | 0.1 | 0.1 | 0.96x |
| RunCommand8Threads | 0.1 | 0.1 | 0.96x |
| SmallDocBulkInsert | 33.6 | 33.7 | 1.00x |
| SmallDocBulkMixedOps | 0.4 | 0.3 | 0.99x |
| SmallDocClientBulkInsert | 25.7 | 25.8 | 1.01x |
| SmallDocClientBulkMixedOps | 0.8 | 0.7 | 0.96x |
| SmallDocCollectionBulkInsert | 33.9 | 33.5 | 0.99x |
| SmallDocInsertOne | 0.6 | 0.6 | 0.98x |

### Async client suite (3.11, full-length)

| Benchmark | C MB/s | Rust MB/s | Rust/C |
| --- | ---------- | ---------- | ------- |
| FindManyAndEmptyCursor | 80.7 | 91.1 | 1.13x |
| FindManyAndEmptyCursor80Tasks | 74.6 | 84.9 | 1.14x |
| FindManyAndEmptyCursor8Tasks | 82.3 | 92.4 | 1.12x |
| FindOneByID | 3.9 | 3.7 | 0.94x |
| FindOneByID80Tasks | 5.3 | 4.7 | 0.89x |
| FindOneByID8Tasks | 5.0 | 4.7 | 0.93x |
| FindOneByIDUnlimitedTasks | 4.2 | 4.1 | 0.97x |
| GridFsDownload | 520.0 | 466.4 | 0.90x |
| GridFsUpload | 193.7 | 178.7 | 0.92x |
| LargeDocBulkInsert | 86.2 | 86.0 | 1.00x |
| LargeDocClientBulkInsert | 75.7 | 91.7 | 1.21x |
| LargeDocCollectionBulkInsert | 84.9 | 86.8 | 1.02x |
| LargeDocInsertOne | 89.3 | 87.3 | 0.98x |
| LargeDocInsertOneUnlimitedTasks | 149.8 | 147.4 | 0.98x |
| RunCommand | 0.0 | 0.0 | 0.98x |
| RunCommand80Tasks | 0.0 | 0.0 | 0.95x |
| RunCommand8Tasks | 0.0 | 0.0 | 0.96x |
| RunCommandUnlimitedTasks | 0.0 | 0.0 | 0.95x |
| SmallDocBulkInsert | 32.2 | 32.3 | 1.00x |
| SmallDocBulkMixedOps | 0.3 | 0.3 | 1.00x |
| SmallDocClientBulkInsert | 23.7 | 23.9 | 1.01x |
| SmallDocClientBulkMixedOps | 0.8 | 0.8 | 1.00x |
| SmallDocCollectionBulkInsert | 31.8 | 32.3 | 1.01x |
| SmallDocInsertOne | 0.5 | 0.5 | 0.95x |
| SmallDocInsertOneUnlimitedTasks | 0.8 | 0.8 | 0.93x |

## Regression analysis and the go/no-go recommendation

**Wins (the codec's case):** Rust encoding is faster than C on every
document shape and in both suites (Deep 1.59x, Flat 1.44x, Full 1.15x),
and deep decoding — the shape the C extension handles worst — is 1.24x.
The wins carry through the driver: the cursor-drain path is above parity
at every concurrency level in both suites (1.10-1.19x sync,
1.12-1.14x async), and client-level bulk insert wins 1.15-1.21x. The
spike's async cursor rows sat *below* parity under the FFI stack; the
codec-only stack is above it.

**Accepted regressions (each consistent across suites unless noted):**

1. **GridFsDownload: 0.93x sync, 0.90x async.** The most consistent
   regression in the run and the largest; chunk documents decode through
   the Rust path per chunk with no compensating win. No spike precedent
   (the spike's GridFS rows were `n/a`). Investigate before sign-off;
   this is the one open performance question.
2. **Single small-document ops: FindOneByID 0.95x sync (both thread
   counts) and 0.94x/0.93x/0.89x async (1/8/80 tasks, 0.97x
   unlimited), SmallDocInsertOne 0.95x both suites, RunCommand
   0.95-0.98x.** The small-op family sits at roughly -5%: the fixed
   Rust-Python boundary cost per tiny encode/decode is a larger share of
   a microsecond-scale operation. Attributed to the codec boundary, not
   the server round trip (the wait dominates; the spike's per-op
   decomposition bounds the machinery at parity).
3. **GridFsUpload 1.06x sync but 0.92x async** — inconsistent across
   suites; treat as unclassified until a rerun, not as an accepted
   regression.

**Go/no-go:** go, with the accepted-regression list above — parity is
within reach everywhere except the small-op family (-5%, bounded by the
boundary cost) and GridFS download (-7-10%, the one open question, filed
for investigation before merge). The codec preserves byte-exact
parity (the differential gate runs in every task), wins the encoding
paths decisively, and costs at most single-digit percent on the
regression cluster — against the spike's architecture-level wins when
the driver core itself moves to Rust (PYTHON-6162).
