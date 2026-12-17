#!/bin/bash
# The sync-entry sizing micro for the PYTHON-6314 native stack: three
# arms (base / native / native+fast) of the run_command ping loop.
#
# The direct-drive question's measurement: base = pymongo.MongoClient
# (the C driver); native = NativeSyncMongoClient (the PyO3 crate path,
# spawn+park per op); fast = _rdriver.SyncFastClient (the direct-drive
# prototype: a raw blocking socket, hand-encoded OP_MSG, no runtime).
# The SSL=ssl run-server var (the -tls variant) switches the target to
# TLS; the micro's URI then carries tls=true + the test certs' CA +
# client cert (the perf hosts' TLS servers reject cert-less clients).
#
# The script also runs the fast arm's checkout-FAILURE path in a
# subprocess and records whether it aborts (the sibling spike's
# x86_64/glibc double-free in the tagged-union Error's Drop; not
# reproducible on aarch64).
set -euo pipefail

export MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-2}"

SCRIPT_DIR=$(dirname "${BASH_SOURCE:-$0}")
SCRIPT_DIR="$(cd "$SCRIPT_DIR" > /dev/null 2>&1 && pwd)"
ROOT_DIR="$(dirname "$(dirname "$SCRIPT_DIR")")"
cd "$ROOT_DIR"

. "$SCRIPT_DIR/setup-dev-env.sh"

# Clear stale in-place C artifacts (the perf script's rationale).
rm -rf build
for pkg in bson pymongo; do
  rm -f "$pkg"/*.so
done
export PYMONGO_C_EXT_MUST_BUILD=1

bash "$SCRIPT_DIR/setup-tests.sh" perf sync
if [ -f "$SCRIPT_DIR/test-env.sh" ]; then
  . "$SCRIPT_DIR/test-env.sh"
fi

if ! command -v cargo > /dev/null 2>&1; then
  echo "Installing Rust toolchain..."
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
fi
_cargo_env="${CARGO_HOME:-$HOME/.cargo}/env"
if [ -f "$_cargo_env" ]; then
  # shellcheck disable=SC1090  # the env file's location depends on CARGO_HOME
  . "$_cargo_env"
fi

uv sync ${UV_ARGS:-}
uv pip install --python .venv/bin/python maturin setuptools
.venv/bin/python _setup.py build_ext -i

export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C target-cpu=native"
echo "=== Building _rbson (Rust BSON codec) ==="
.venv/bin/maturin develop --release -m rust/bson/Cargo.toml

echo "=== Differential codec suite (gate) ==="
.venv/bin/python -m pytest rust/bson/tests/test_rbson.py \
  --junitxml=xunit-results/TEST-rbson.xml -q

echo "=== Building _rdriver (PyO3 bindings + the direct-drive entry) ==="
.venv/bin/maturin develop --release -m rust/driver/Cargo.toml

TLS_PARAMS=""
if [ "${SSL:-nossl}" = "ssl" ]; then
  CERTS="$ROOT_DIR/test/certificates"
  TLS_PARAMS="?tls=true&tlsCAFile=$CERTS/ca.pem&tlsCertificateKeyFile=$CERTS/client.pem"
  echo "=== TLS arm: the URI carries tls=true + the test certs ==="
fi
export MONGODB_URI="mongodb://localhost:27017/${TLS_PARAMS}"

echo "=== The fast arm's checkout-FAILURE path (a subprocess; the double-free check) ==="
# A dead port: the expected outcome = a clean RuntimeError. An abort
# (the sibling spike's x86_64/glibc double-free in the tagged-union
# Error's Drop) is a FINDING.
set +e
.venv/bin/python - <<'PYEOF' 2>&1
import sys
sys.path.insert(0, ".")
import _rdriver
from bson import encode

client = _rdriver.SyncFastClient("mongodb://localhost:59999/")
try:
    client.run_command("admin", encode({"ping": 1}))
    print("failure path: CLEAN (no error)")
except Exception as exc:
    print(f"failure path: CLEAN ({type(exc).__name__})")
PYEOF
FAST_FAIL_STATUS=$?
set -e
if [ "$FAST_FAIL_STATUS" -ne 0 ]; then
  echo "FAST-FAILURE-PATH: the subprocess ABORTED (exit $FAST_FAIL_STATUS) — the double-free finding reproduces here"
fi

echo "=== The sync-entry micro (three arms) ==="
.venv/bin/python test/performance/sync_entry_micro.py

echo "=== Micro complete ==="
