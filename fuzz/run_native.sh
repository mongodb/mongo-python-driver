#!/bin/bash
# Run the BSON fuzz targets against an ASan-instrumented build under
# libFuzzer (PYTHON-6169). Expects fuzz/build_native.sh to have run.
#
# Optional argument: the corpus directory (default fuzz-scratch/
# native-corpus, rebuilt from seeds each run; an explicit directory is
# kept, with the seeds added to it). The weekly capture passes
# fuzz-scratch/corpus, which capture_corpus.py harvests.
#
# FUZZ_MAX_TIME seconds per target, default 300. 0 replays every corpus
# unit once without mutating (the PR flow). Run from the repository root:
#   bash fuzz/run_native.sh
set -euo pipefail

# Canonical root: the containment check below compares real paths, so a
# symlinked checkout must resolve first.
ROOT=$(cd "$(git rev-parse --show-toplevel)" && pwd -P)
cd "$ROOT"

PYTHON=".venv/bin/python"
SCRATCH="$ROOT/fuzz-scratch"
CORPUS="${1:-$SCRATCH/native-corpus}"
MAX_TIME="${FUZZ_MAX_TIME:-300}"

# Relative arguments resolve against the repository root, the script's cwd.
case "$CORPUS" in
    /*) ;;
    *) CORPUS="$ROOT/$CORPUS" ;;
esac

if [ ! -x "$PYTHON" ]; then
    echo "ERROR: $PYTHON not found. Run fuzz/build_native.sh first." >&2
    exit 1
fi

# The venv's pymongo must be the instrumented one. The symbol pattern covers
# both instrumentation shapes: undefined/embedded __asan references and the
# .check_load_add/.check_store_add local labels clang emits for inline ASan
# checks (PYTHON-6169). grep without -q: with pipefail, grep -q's early exit
# SIGPIPEs nm on a large symbol table and the pipeline fails even on a match.
SO=$(ls .venv/lib/python3.*/site-packages/bson/_cbson*.so)
PATTERN="__asan|__sanitizer_cov|check_load_add|check_store_add"
if ! nm "$SO" 2>/dev/null | grep -E "$PATTERN" > /dev/null; then
    echo "ERROR: $SO is not ASan-instrumented. Run fuzz/build_native.sh first." >&2
    exit 1
fi

# Canonicalize the corpus path (symlinks and ..) before any deletion: the
# containment check must see where the path really resolves (PYTHON-6169).
CORPUS=$("$PYTHON" -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$CORPUS")
case "$CORPUS" in
    "$ROOT"/*) ;;
    *)
        echo "ERROR: corpus directory must live inside the repository." >&2
        exit 1
        ;;
esac
# Managed seed sources: copying the seeds into them would collide with
# themselves.
case "$CORPUS" in
    "$ROOT"/fuzz/corpus | "$ROOT"/fuzz/regression)
        echo "ERROR: pass a corpus directory, not a seed source." >&2
        exit 1
        ;;
esac

# Build the seed corpus from the vendored spec data. build_corpus.py forces
# the pure-Python implementation, so it is safe under an instrumented venv.
# The default corpus is rebuilt from seeds every run; an explicit corpus is
# preserved, with the seeds added to it, so replaying never deletes locally
# discovered inputs.
mkdir -p "$CORPUS" "$SCRATCH"
if [ "$#" -eq 0 ]; then
    # The reset is scoped to the scratch area: a symlink at the default
    # corpus path must not redirect the deletion into tracked sources
    # (PYTHON-6169).
    case "$CORPUS" in
        "$SCRATCH"/*) rm -rf "$CORPUS" ;;
        *)
            echo "ERROR: the default corpus path resolved outside fuzz-scratch." >&2
            echo "Remove the symlink or pass the corpus directory explicitly." >&2
            exit 1
            ;;
    esac
    mkdir -p "$CORPUS"
fi
ZIP="$SCRATCH/native-corpus-seed.zip"
"$PYTHON" fuzz/build_corpus.py "$ZIP" --data-dir test/bson_corpus
"$PYTHON" -m zipfile -e "$ZIP" "$CORPUS"
rm "$ZIP"
# Seed from the committed corpus and the regression reproducers too: the
# spec seeds, prior discoveries, and a deterministic ASan replay of every
# known bug (setup_tests.py seeds the other runs the same way).
for unit in "$ROOT"/fuzz/corpus/* "$ROOT"/fuzz/regression/*; do
    if [ -f "$unit" ]; then
        cp "$unit" "$CORPUS/"
    fi
done
if [ -z "$(ls -A "$CORPUS")" ]; then
    echo "ERROR: no seed corpus built in $CORPUS." >&2
    exit 1
fi

# Baseline manifest: capture_corpus.py treats these digests as
# already-known, so only units discovered during the run get captured
# (setup_tests.py writes the same manifest for the atheris runs).
MANIFEST="$(dirname "$CORPUS")/baseline.txt"
for unit in "$CORPUS"/*; do
    sha256sum "$unit"
done | awk '{print $1}' > "$MANIFEST"

# FUZZ_NATIVE=1: the targets read it and skip atheris's own libFuzzer,
# which comes preloaded below. PYTHONMALLOC=malloc: ASan needs per-object
# redzones and pymalloc has none, so the array.array over-reads are
# invisible under pymalloc. detect_leaks=0: LSan reports the targets'
# live objects as leaks (PYTHON-6048).
export FUZZ_NATIVE=1
export PYTHONMALLOC=malloc
export ASAN_OPTIONS="detect_leaks=0"
ATHERIS_RUNTIME="$($PYTHON -c 'import atheris; print(atheris.path())')/asan_with_fuzzer.so"
export LD_PRELOAD="$ATHERIS_RUNTIME"

# Write libFuzzer crash artifacts under the scratch dir.
for target in fuzz_decode fuzz_decode_all fuzz_is_valid; do
    if [ "$MAX_TIME" -gt 0 ]; then
        "$PYTHON" "fuzz/$target.py" "$CORPUS" \
            "-artifact_prefix=$SCRATCH/" \
            "-max_total_time=$MAX_TIME" -max_len=1048576 -print_final_stats=1
    else
        # Replay-only (FUZZ_MAX_TIME=0, the PR flow): pass every corpus
        # unit as a file argument, so libFuzzer runs each exactly once
        # and exits.
        "$PYTHON" "fuzz/$target.py" "$CORPUS"/* \
            "-artifact_prefix=$SCRATCH/"
    fi
done
