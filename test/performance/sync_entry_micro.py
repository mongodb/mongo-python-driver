"""The sync-entry sizing micro: base / native / native+fast, run_command.

The direct-drive question's measurement (PYTHON-6314): the sync entry's
per-op cost under three models —
- ``base``:  ``pymongo.MongoClient`` (the C driver);
- ``native``: ``NativeSyncMongoClient`` (the PyO3 crate path: py.detach
  + block_on per op — the spawn+park model);
- ``fast``: ``_rdriver.SyncFastClient`` (the direct-drive prototype: a
  raw blocking socket, hand-encoded OP_MSG, no runtime).

Each arm prints its engagement line (``client=<class> tls=<bool>``) and
its rate; the log's table is the read-out. Env knobs: ``MONGODB_URI``
(the target; append the TLS params for a TLS target), ``NUM_OPS`` (the
measured ops per arm, default 5000), ``ARMS`` (a comma list, default
``base,native,fast``), ``OUTPUT_FILE`` (a json sidecar).
"""

from __future__ import annotations

import json
import os
import sys
import time

# The repo root (three levels up from this file); the extensions and
# the bson/pymongo sources resolve from there.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))


def _rate(fn, n: int, warmup: int = 300) -> float:
    for _ in range(warmup):
        fn()
    start = time.perf_counter()
    for _ in range(n):
        fn()
    return n / (time.perf_counter() - start)


def main() -> None:
    uri = os.environ.get("MONGODB_URI", "mongodb://localhost:27017/")
    n_ops = int(os.environ.get("NUM_OPS", "5000"))
    arms = os.environ.get("ARMS", "base,native,fast").split(",")
    tls = "tls=true" in uri
    results = {}

    from bson import encode

    ping = encode({"ping": 1})

    for arm in arms:
        arm = arm.strip()
        if arm == "base":
            import pymongo

            client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=30000)
            cmd = lambda: client["admin"].command({"ping": 1})
        elif arm == "native":
            from pymongo.native_bindings import NativeSyncMongoClient

            client = NativeSyncMongoClient(uri)
            cmd = lambda: client["admin"].command({"ping": 1})
        elif arm == "fast":
            import _rdriver

            client = _rdriver.SyncFastClient(uri)
            cmd = lambda: client.run_command("admin", ping)
        else:
            raise ValueError(f"unknown arm {arm!r}")

        rate = _rate(cmd, n_ops)
        klass = type(client).__name__
        print(
            f"client={klass} tls={str(tls).lower()} rate={rate:.0f} ops/s ({1e6 / rate:.1f} us/op)"
        )
        results[arm] = {
            "client": klass,
            "tls": tls,
            "ops_per_sec": rate,
        }
        client.close()

    print("| arm | client | tls | ops/s | us/op |")
    print("| --- | --- | --- | --- | --- |")
    for arm, r in results.items():
        print(
            f"| {arm} | {r['client']} | {str(r['tls']).lower()} "
            f"| {r['ops_per_sec']:.0f} | {1e6 / r['ops_per_sec']:.1f} |"
        )

    if os.environ.get("OUTPUT_FILE"):
        with open(os.environ["OUTPUT_FILE"], "w") as opf:
            json.dump(results, opf, indent=2)


if __name__ == "__main__":
    main()
