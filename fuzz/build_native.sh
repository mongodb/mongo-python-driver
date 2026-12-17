#!/bin/bash
# Rebuild the C extensions with ASan + libFuzzer instrumentation and install
# the instrumented package into the project venv (PYTHON-6169).
#
# Requires Linux x86_64 (atheris wheel constraint) and a preinstalled clang.
# This script does not install packages. Run from the repository root:
#   bash fuzz/build_native.sh
set -euo pipefail

ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"

PYVER="${FUZZ_NATIVE_PYTHON:-3.13}"

# Task commands run in fresh shells: source the bootstrap's env.sh to find
# uv. Guarded: a local run without Evergreen setup skips it.
if [ -f .evergreen/scripts/env.sh ]; then
    . .evergreen/scripts/env.sh
fi

if [ "$(uname -s)" != "Linux" ] || [ "$(uname -m)" != "x86_64" ]; then
    echo "ERROR: native fuzzing requires Linux x86_64 (atheris wheel constraint)." >&2
    exit 1
fi

CC="${CC:-clang}"
if ! command -v "$CC" > /dev/null 2>&1; then
    echo "ERROR: clang not found ('$CC'). Native fuzzing needs a clang toolchain." >&2
    echo "Install clang on the host or image. This script does not install packages." >&2
    exit 1
fi

if ! command -v uv > /dev/null 2>&1; then
    echo "ERROR: uv not found. Install uv or add its bin dir (PYMONGO_BIN_DIR," >&2
    echo '$HOME/.local/bin on Evergreen hosts) to PATH.' >&2
    exit 1
fi

# Sync the venv: atheris plus a non-editable pymongo install. Non-editable
# keeps the cleanup below from leaving the targets on the pure-Python
# fallback (PYTHON-6169).
uv sync --no-editable --group fuzz --python "$PYVER"

# setuptools for the direct build_ext invocation below (uv venvs omit it).
uv pip install --python ".venv/bin/python" setuptools

# Clear stale C artifacts: build_ext reuses them by mtime, and a plain
# same-version CPython build shares the ABI tag (as in PYTHON-6048).
rm -rf build
rm -f bson/*.so pymongo/*.so

# Compile the extensions instrumented, directly and visibly: uv builds
# directory sources from a cached copy of the tree that contains the .so
# files built during `uv sync`, so a `uv pip install` can package the
# non-instrumented extensions without invoking the compiler (PYTHON-6169).
# Build failures and flag mismatches are then visible in the log.
export CC
export CFLAGS="-fsanitize=address,fuzzer-no-link -fno-omit-frame-pointer -g -O1"
export LDFLAGS="-fsanitize=address,fuzzer-no-link"
export LDSHARED="$CC -shared"
export PYMONGO_C_EXT_MUST_BUILD=1
.venv/bin/python _setup.py build_ext -i

# Overwrite the venv's C extensions with the instrumented ones, bypassing
# uv's wheel build and its cached, non-instrumented copy.
SITE_PACKAGES=$(ls -d .venv/lib/python3.*/site-packages)
cp -f bson/*.so "$SITE_PACKAGES/bson/"
cp -f pymongo/*.so "$SITE_PACKAGES/pymongo/"

# The smoke import only proves the extension loads under the preloaded
# runtime; the nm symbol check is the instrumentation proof, demoted to a
# warning because -shared -fsanitize=address can hide __asan symbols from
# nm depending on linker mode. run_native.sh hard-fails on the same grep.
SO=$(ls "$SITE_PACKAGES"/bson/_cbson*.so)

ATHERIS_DIR=$(.venv/bin/python -c 'import atheris; print(atheris.path())')
if [ ! -f "$ATHERIS_DIR/asan_with_fuzzer.so" ]; then
    echo "ERROR: $ATHERIS_DIR/asan_with_fuzzer.so is missing. atheris could" >&2
    echo "not provide the runtime." >&2
    exit 1
fi

# Smoke: the instrumented extension must import under the preloaded runtime.
if ! FUZZ_NATIVE=1 LD_PRELOAD="$ATHERIS_DIR/asan_with_fuzzer.so" \
        ASAN_OPTIONS="detect_leaks=0" \
        .venv/bin/python -c "import bson; assert bson.has_c()"; then
    echo "ERROR: the instrumented extension failed to import under the ASan runtime." >&2
    exit 1
fi

PATTERN="__asan|__sanitizer_cov|check_load_add|check_store_add"
if ! nm "$SO" 2>/dev/null | grep -E "$PATTERN" > /dev/null; then
    echo "WARNING: $SO shows no ASan/sancov symbols with nm. The smoke import" >&2
    echo "passed, so the extension works, but instrumentation is unproven." >&2
    echo "--- diagnostics:" >&2
    file "$SO" >&2 || true
    sha256sum "$SO" bson/_cbson*.so >&2 || true
    nm "$SO" 2>&1 | head -40 >&2 || true
    readelf -d "$SO" 2>&1 | head -15 >&2 || true
fi

# Remove the in-tree copies: an instrumented extension here would break a
# plain `import bson` from the repo root (the targets load the site-packages
# copies). Left in place on an early exit above, where they help debugging.
rm -f bson/*.so pymongo/*.so

# Smoke from a neutral cwd: with the in-tree copies gone, only the venv's
# site-packages copy can satisfy `bson.has_c()` (PYTHON-6169).
if ! (cd /tmp && FUZZ_NATIVE=1 LD_PRELOAD="$ATHERIS_DIR/asan_with_fuzzer.so" \
        ASAN_OPTIONS="detect_leaks=0" \
        "$ROOT/.venv/bin/python" -c "import bson; assert bson.has_c()"); then
    echo "ERROR: post-cleanup import did not load the instrumented extension." >&2
    exit 1
fi

echo "Instrumented build installed: $SO"
echo "Preload runtime: $ATHERIS_DIR/asan_with_fuzzer.so"
