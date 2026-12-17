"""FFI handoff decomposition micro-check (PYTHON-6301).

Times the inline-routed synchronous operations (run_command, find_one)
against a live server under the three handoff modes of the FFI runtime
experiments (FFI commit 91c90e48):

- ``multi`` (default): spawn onto a multi-thread runtime worker, park
  once on a oneshot — the shipped configuration.
- ``spin`` (``MONGODB_FFI_SPIN=1``): same, but busy-poll the oneshot
  instead of parking — isolates the futex-wake component.
- ``affinity`` (``MONGODB_FFI_CURRENT_THREAD_RUNTIME=1``): the calling
  thread drives the future inline on a current-thread runtime — zero
  cross-thread handoffs (the C-driver model).

Only the inline-routed ops are safe here: callback-based operations
(drop_database, insert_many, cursors, ...) deadlock under the
current-thread runtime (see FINDINGS), so all setup goes through the
routed ``command`` / ``insert_one`` paths.

The mode is process-wide (the runtime is created at first client
creation); the caller runs this script once per arm, e.g.::

    PYMONGO_NATIVE=1 BSON_IMPL=rust LIBMONGODB_PATH=... \
        .venv/bin/python test/performance/ffi_affinity_microbench.py
    MONGODB_FFI_SPIN=1 PYMONGO_NATIVE=1 ... <same command>
    MONGODB_FFI_CURRENT_THREAD_RUNTIME=1 PYMONGO_NATIVE=1 ... <same command>

Requires a live server (MONGO_URI, default localhost:27017). Under
SSL=ssl (the -tls variant) the URI gains tls=true and the host's CA_PEM
— the x509gen certificate the orchestration server presents.
"""

from __future__ import annotations

import itertools
import os
import sys
import time

OPS_PER_ROUND = 2_000
ROUNDS = 3
WARMUP = 200
CORPUS = 100


def _bench(fn, label: str) -> float:
    """Return best ops/s over ROUNDS timed rounds of OPS_PER_ROUND calls."""
    for _ in range(WARMUP):
        fn()
    best = 0.0
    for _ in range(ROUNDS):
        start = time.perf_counter()
        for _ in range(OPS_PER_ROUND):
            fn()
        elapsed = time.perf_counter() - start
        best = max(best, OPS_PER_ROUND / elapsed)
    print(f"  {label:<12} {best:12,.0f} ops/s  ({1e6 / best:8.1f} us/op)")
    return best


def main() -> int:
    native = os.environ.get("PYMONGO_NATIVE", "0") == "1"
    if not native:
        # The base arm: the unmodified client (the C driver + _cbson),
        # measurable in the same task as the native arms so the ratios
        # share one host and process shape.
        pass
    else:
        # Select the native stack EXPLICITLY: this is a bare script, not
        # a pytest run — the conftest that swaps pymongo.MongoClient for
        # the suite never loads here, and a silent no-swap would measure
        # the base stack in every arm (the Atlas pre-flight's false
        # positive, and the seven-arm micro's actual 6b1c6223 result —
        # its "0.999x of base" was base versus base).
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        sys.path.insert(0, root)
        # Importing the module selects the stack (the module-level
        # select_native() call); NATIVE_ACTIVE asserts it worked.
        from test.performance import native_select

        assert native_select.NATIVE_ACTIVE

    import pymongo

    uri = os.environ.get("MONGO_URI") or "mongodb://localhost:27017/?replicaSet=repl0"
    # The -tls variant's server requires TLS (SSL is the evergreen
    # expansion driving the orchestration file; CA_PEM is the host's
    # generated CA, written by setup_tests.py). The orchestration
    # config's ports/topology match the default URI's.
    if os.environ.get("SSL", "").lower() not in ("", "nossl") and "tls=true" not in uri:
        ca_file = os.environ.get("CA_PEM", "test/certificates/ca.pem")
        uri += f"&tls=true&tlsCAFile={ca_file}"
    client = pymongo.MongoClient(uri)
    db = client.perftest
    # Affinity-safe setup: command and insert_one are inline-routed
    # (mongo_run_command_sync / mongo_insert_one_sync); everything else
    # (drop_database, insert_many, cursors) deadlocks under the
    # current-thread runtime.
    db.command("dropDatabase")
    corpus = db.corpus
    inserted = [
        corpus.insert_one({"_id": i, "payload": "x" * 100}).inserted_id for i in range(CORPUS)
    ]

    print(
        f"arm: {os.environ.get('MICRO_ARM', 'native' if native else 'base')} "
        f"client={type(client).__name__} "
        f"tls={'tls=true' in uri} "
        f"({OPS_PER_ROUND} ops x {ROUNDS} rounds, best round)"
    )
    rc = _bench(lambda: db.command("ping"), "run_command")
    id_cycle = itertools.cycle(inserted)
    fo = _bench(lambda: corpus.find_one({"_id": next(id_cycle)}), "find_one")

    import json

    print(
        "RESULT "
        + json.dumps(
            {
                "arm": os.environ.get("MICRO_ARM", "native" if native else "base"),
                "native": native,
                "stack": type(client).__name__,
                "tls": "tls=true" in uri,
                "run_command_ops_per_s": rc,
                "find_one_ops_per_s": fo,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
