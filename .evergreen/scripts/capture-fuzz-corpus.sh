#!/bin/bash
# PYTHON-6178: capture coverage-increasing inputs from a fuzz run and open
# an automated PR growing fuzz/corpus/. Runs as the last command of the
# weekly fuzz-corpus-capture task, whose fuzzing run is native
# (PYTHON-6169). Manual `evergreen patch --variant fuzzing-capture-rhel8
# --task fuzz-corpus-capture` runs capture too.
set -eu

# No new units means no PR, and the github secrets flow is never touched.
# The venv python directly: `uv run` re-syncs, which would clobber the
# instrumented extensions the replay validates against. capture_corpus.py
# is stdlib-only, so the venv needs nothing extra.
.venv/bin/python fuzz/capture_corpus.py
if [ -z "$(ls -A fuzz-scratch/capture 2>/dev/null || true)" ]; then
    echo "No new fuzz corpus units; nothing to do."
    exit 0
fi

# Replay the captured units natively: each unit as a file argument, so
# libFuzzer runs each exactly once under ASan. Same environment as
# run_native.sh.
ATHERIS_RUNTIME=$(.venv/bin/python -c 'import atheris; print(atheris.path())')/asan_with_fuzzer.so
replay=(fuzz-scratch/capture/*)
for target in fuzz_decode fuzz_decode_all fuzz_is_valid; do
    echo "Replaying captured units against ${target}..."
    if ! FUZZ_NATIVE=1 PYTHONMALLOC=malloc ASAN_OPTIONS="detect_leaks=0" \
            LD_PRELOAD="$ATHERIS_RUNTIME" \
            .venv/bin/python "fuzz/${target}.py" "${replay[@]}" \
            -artifact_prefix="$PWD/fuzz-scratch/"
    then
        echo "Captured unit fails ${target}; no corpus PR." >&2
        exit 1
    fi
done

bash .evergreen/scripts/create-fuzz-corpus-pr.sh \
    fuzz-scratch/capture fuzz-scratch/capture-summary.md
