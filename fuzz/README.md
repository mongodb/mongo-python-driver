# BSON fuzz tests

Coverage-guided fuzz tests for the `bson` package, built on
[atheris](https://github.com/google/atheris) (PYTHON-4232).

"Coverage-guided" means the fuzzer records which code paths each input
reaches and steers mutations toward untested code; it does not enumerate
the API surface.

Each target runs the C extension and the pure-Python implementation and
compares their results when both are present.

## Fuzz targets

| File | What it tests |
|---|---|
| `fuzz_decode.py` | round-trip `bson.decode()` + `encode()` |
| `fuzz_decode_all.py` | `bson.decode_all()` + per-document `encode()` |
| `fuzz_is_valid.py` | `bson.is_valid()` and the invariant that `is_valid() == True` implies `decode()` succeeds |

## Running

Atheris is a `uv` dependency group. Run targets from the repository root:

```bash
uv run --group fuzz python fuzz/fuzz_decode.py fuzz/regression/*
```

The latest atheris publishes CPython 3.12 to 3.14 wheels for Linux x86_64
only, so the `fuzz` group may not install on other interpreters or platforms.
Pin a compatible interpreter where one is available, and run in a Linux x86_64
container otherwise:

```bash
uv run --group fuzz --python 3.13 python fuzz/fuzz_decode.py fuzz/regression/*
```

The Evergreen fuzz tasks pin Linux CPython 3.13 and are unaffected.

### Regression inputs (deterministic)

`regression/` holds reproducers for known bugs. The native runs seed
them into the corpus, so every PR and daily run replays them under ASan.
A local replay against the uninstrumented targets is:

```bash
uv run --group fuzz python fuzz/fuzz_decode.py fuzz/regression/* -atheris_runs=3
uv run --group fuzz python fuzz/fuzz_decode_all.py fuzz/regression/* -atheris_runs=3
uv run --group fuzz python fuzz/fuzz_is_valid.py fuzz/regression/* -atheris_runs=3
```

When a target finds a bug, create a new ticket, add the reproducer as a new
file in `fuzz/regression/`, and fix the bug in the same PR.

### Seed corpus (discovery fuzzing)

The seed corpus is generated at build time from the vendored BSON spec corpus
(`../test/bson_corpus`), mirroring the Go driver's build-oss-fuzz-corpus:

```bash
uv run python fuzz/build_corpus.py /tmp/fuzz-seed.zip --data-dir test/bson_corpus
uv run python -m zipfile -e /tmp/fuzz-seed.zip /tmp/fuzz-corpus
```

The builder also synthesizes seeds the spec corpus lacks: boundary-value
documents and a ~500 KB stress document. Without a large seed, libFuzzer's
default mutation cap of 4096 bytes would keep the nightly away from
long-string and many-field code paths.

Run the targets against the corpus. Time-boxed runs suit CI; this runs on
Evergreen as the `fuzz` sub-test, daily. The nightly `fuzz` task is crash
discovery only; the weekly `fuzz-capture` task fuzzes and captures the
corpus (below):

```bash
just setup-tests fuzz fuzz
FUZZ_MAX_TIME=300 just run-tests
```

Or without the justfile:

```bash
uv run --group fuzz python fuzz/fuzz_decode.py /tmp/fuzz-corpus -max_total_time=60
```

Pass any [libFuzzer flags](https://llvm.org/docs/LibFuzzer.html#options)
after the corpus directory. The `Failed to find function __sanitizer_*`
startup warnings are benign libFuzzer symbol probes on uninstrumented runs;
for instrumented native runs see "Native ASan fuzzing" below.

### Captured corpus (weekly)

The weekly capture run seeds from the spec seed corpus plus every unit in
`corpus/`, and libFuzzer writes each coverage-increasing ("interesting")
input it discovers back into its corpus directory. After the targets
finish, the `fuzz-capture` task captures those new units, replays them
through every target once so a unit that fails any target is never
published (it stays in `fuzz-scratch/` for triage), and opens an automated
"[Fuzz Corpus]" PR against main (PYTHON-6178). Later weeks
build on prior discoveries instead of restarting from the spec seeds.

Growth is bounded by per-unit and per-run caps, overridable on Evergreen:

- `FUZZ_CORPUS_MAX_UNIT_BYTES` (default 65536): skip units larger than this.
- `FUZZ_CORPUS_MAX_UNITS` (default 50): keep at most this many new units
  per run, smallest first.

Units over a cap are discarded, not deferred: they are never persisted, so
the fuzzer may re-derive them on later nights. A run that finds nothing new
opens no PR. The capture deduplicates against `main` only, so while a
`[Fuzz Corpus]` PR is open, later weeks can re-capture its still-pending
units and the PRs overlap until one merges (digest-named files keep that
conflict-free). Crashing inputs are excluded:
they land in `fuzz-scratch/` as `crash-*` artifacts and follow the
`regression/` triage flow above. Corpus entries are fuzzer-generated
inputs, not code: skim the PR for size and for inputs that look like a
bug rather than a plain coverage gain before merging.

## Coverage report

Measure which lines the seed corpus reaches:

```bash
uv run --group fuzz --group coverage python -m coverage run fuzz/fuzz_decode.py /tmp/fuzz-corpus/* \
    -atheris_runs=$(( $(ls /tmp/fuzz-corpus | wc -l) ))
uv run --group coverage python -m coverage html
```

The run count equals the file count: replaying individual files (not a corpus
directory) performs no empty-input warmup, and letting the budget reach zero
gives atheris a graceful exit so coverage.py can flush its report.

## Native ASan fuzzing (PYTHON-6169)

Atheris instruments only Python code, so memory-safety bugs in
`bson/_cbsonmodule.c` are invisible to it. Rebuild the C extensions with
ASan and run the same three targets under libFuzzer. Requires Linux x86_64
with a preinstalled clang (atheris ships Linux x86_64 wheels only); no
packages are installed:

```bash
bash fuzz/build_native.sh                # instrumented build into the project venv
FUZZ_MAX_TIME=60 bash fuzz/run_native.sh # time-boxed run over the seed corpus
FUZZ_MAX_TIME=0 bash fuzz/run_native.sh fuzz-scratch/corpus # replay a corpus, no mutation
```

The runner sets `FUZZ_NATIVE=1` (the targets skip atheris's own
libFuzzer), `LD_PRELOAD`s atheris's `asan_with_fuzzer.so`, and sets
`PYTHONMALLOC=malloc` so ASan has per-object redzones. Inputs are also
decoded through a sentinel-free `array.array`: `bytes` ends in CPython's
hidden NUL sentinel, which hides over-reads from ASan (the PYTHON-6110
masking). Leak detection is off (`ASAN_OPTIONS=detect_leaks=0`), the
same as the sanitizer tests (PYTHON-6048). Like the weekly capture run,
the corpus seeds from the spec seed corpus plus the committed `corpus/`
and `regression/` units, replaying every known reproducer under ASan.

Five Evergreen tasks run these scripts in one Fuzzing variant. On every
PR it replays the reproducers through the atheris targets
(`fuzz-python-regression`) and the whole corpus natively
(`fuzz-native-regression`, `FUZZ_MAX_TIME=0`: each unit runs once,
without mutation). On mainline it runs the full time-boxed flows daily
(`fuzz-python-full`, `fuzz-native-full`). The `fuzz-corpus-capture`
task runs weekly, fuzzing natively into `fuzz-scratch/corpus` and
replaying the coverage-increasing inputs under ASan before opening the
automated [Fuzz Corpus] PR. Crash artifacts under `fuzz-scratch/` upload
as task artifacts, so an ASan finding keeps its reproducer.
`build_native.sh` installs pymongo non-editably so the targets load the
instrumented venv copy after the in-tree cleanup. A developer's `.venv`
stays non-editable until the next plain `uv sync`.

## Files

```
build_corpus.py     Seed corpus builder (mirrors the Go driver's build-oss-fuzz-corpus)
build_native.sh     Rebuild the C extensions with ASan + libFuzzer instrumentation
capture_corpus.py   Weekly capture of new coverage-increasing inputs (PYTHON-6178)
fuzz_decode.py      Fuzz target: bson.decode()
fuzz_decode_all.py  Fuzz target: bson.decode_all()
fuzz_is_valid.py    Fuzz target: bson.is_valid()
fuzz_shared.py      Code shared by the fuzz targets
run_native.sh       Run the targets against an instrumented build under libFuzzer
corpus/             Captured coverage-increasing inputs; grown by automated weekly PRs
regression/         Known bug reproducers; run with the seed corpus on PRs
```
