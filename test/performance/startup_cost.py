"""The startup-cost micro: the Lambda cold-start decomposition.

One cold process's cost from interpreter start to the first successful
operation, phase-decomposed. The parent runs each config 7 times in
fresh subprocesses and prints medians; the child measures, in ONE
process:

    import pymongo -> the stack selector -> the client construct
    -> the first ping -> the second ping

The selector on THIS branch is ``test/performance/native_select.py``
(PYMONGO_NATIVE=1 swaps the client classes at its import; the BASE arm
has no selector phase). The selector's import also loads the
extension(s) — the phase prices the dlopen + module init (the sibling
FFI stack's selector was its dominant 92 ms: the cffi cdef parse).

Configs: base plaintext/TLS, native plaintext/TLS, and the native pair
again under ``RDRIVER_WORKER_THREADS=2`` (the Lambda-cores question:
the runtime's default spawns per-core workers; a Lambda has 1-2 cores).

Every arm prints its engagement line (``client=<class> tls=<bool>``).
Env knobs: ``MONGODB_URI_PLAIN`` / ``MONGODB_URI_TLS`` (the targets),
``REPS`` (the parent's subprocess count, default 7).
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

CERTS = os.path.join(REPO_ROOT, "test", "certificates")
DEFAULT_PLAIN = "mongodb://localhost:27017/"
DEFAULT_TLS = (
    "mongodb://localhost:27018/?tls=true"
    f"&tlsCAFile={CERTS}/ca.pem&tlsCertificateKeyFile={CERTS}/client.pem"
)


def child(config: str) -> None:
    """One cold process: the phase-decomposed measurement."""
    sys.path.insert(0, REPO_ROOT)

    tls_uri = os.environ["MONGODB_URI_TLS"]
    native = config.startswith("native")
    is_tls = "tls" in config.split("-")

    phases = {}

    t0 = time.perf_counter()
    import pymongo

    phases["import_pymongo"] = (time.perf_counter() - t0) * 1000

    if native:
        # The selector's import runs select_native() (the class swap)
        # and loads the extension(s) — the dlopen + module init.
        t0 = time.perf_counter()
        import test.performance.native_select

        phases["selector"] = (time.perf_counter() - t0) * 1000
        client_cls = pymongo.MongoClient
        use_uri = tls_uri if is_tls else os.environ["MONGODB_URI_PLAIN"]
    else:
        phases["selector"] = None
        client_cls = pymongo.MongoClient
        use_uri = tls_uri if is_tls else os.environ["MONGODB_URI_PLAIN"]

    t0 = time.perf_counter()
    client = client_cls(use_uri, serverSelectionTimeoutMS=30000)
    phases["construct"] = (time.perf_counter() - t0) * 1000

    t0 = time.perf_counter()
    result = client["admin"].command({"ping": 1})
    phases["first_op"] = (time.perf_counter() - t0) * 1000
    assert result.get("ok") == 1.0, result

    t0 = time.perf_counter()
    client["admin"].command({"ping": 1})
    phases["warm_op"] = (time.perf_counter() - t0) * 1000

    print(
        f"client={type(client).__name__} tls={str('tls=true' in use_uri).lower()}"
        f" threads={len(os.listdir('/proc/self/task'))}"
    )
    print("PHASES " + json.dumps(phases))
    client.close()


def parent() -> None:
    reps = int(os.environ.get("REPS", "7"))
    plain = os.environ.get("MONGODB_URI_PLAIN", DEFAULT_PLAIN)
    tls = os.environ.get("MONGODB_URI_TLS", DEFAULT_TLS)
    configs = {
        "base-plain": {"MONGODB_URI_PLAIN": plain, "MONGODB_URI_TLS": tls},
        "base-tls": {"MONGODB_URI_PLAIN": plain, "MONGODB_URI_TLS": tls},
        "native-plain": {
            "MONGODB_URI_PLAIN": plain,
            "MONGODB_URI_TLS": tls,
            "PYMONGO_NATIVE": "1",
            "BSON_IMPL": "rust",
        },
        "native-tls": {
            "MONGODB_URI_PLAIN": plain,
            "MONGODB_URI_TLS": tls,
            "PYMONGO_NATIVE": "1",
            "BSON_IMPL": "rust",
        },
        "native-plain-w2": {
            "MONGODB_URI_PLAIN": plain,
            "MONGODB_URI_TLS": tls,
            "PYMONGO_NATIVE": "1",
            "BSON_IMPL": "rust",
            "RDRIVER_WORKER_THREADS": "2",
        },
        "native-tls-w2": {
            "MONGODB_URI_PLAIN": plain,
            "MONGODB_URI_TLS": tls,
            "PYMONGO_NATIVE": "1",
            "BSON_IMPL": "rust",
            "RDRIVER_WORKER_THREADS": "2",
        },
    }
    phase_names = ["import_pymongo", "selector", "construct", "first_op", "warm_op"]
    # The interpreter-start baseline (the cold process's floor, outside
    # every phase the child measures).
    interp = []
    for _ in range(3):
        t0 = time.perf_counter()
        subprocess.run([sys.executable, "-c", "pass"], capture_output=True)
        interp.append((time.perf_counter() - t0) * 1000)
    interp_ms = statistics.median(interp)
    medians = {}
    for name, env in configs.items():
        rows = []
        for _ in range(reps):
            child_env = dict(os.environ, **env)
            t0 = time.perf_counter()
            out = subprocess.run(
                [sys.executable, os.path.abspath(__file__), "--child", name],
                capture_output=True,
                text=True,
                env=child_env,
                cwd=REPO_ROOT,
            )
            wall = (time.perf_counter() - t0) * 1000
            if out.returncode != 0:
                print(f"{name}: CHILD FAILED\n{out.stderr[-400:]}")
                break
            phases = {}
            for line in out.stdout.splitlines():
                if line.startswith("PHASES "):
                    phases = json.loads(line.split(" ", 1)[1])
                if line.startswith("client="):
                    engagement = line
            rows.append((wall, phases, engagement))
        if not rows:
            continue
        medians[name] = {
            "wall_ms": statistics.median(r[0] for r in rows),
            **{
                p: statistics.median(r[1][p] for r in rows if r[1].get(p) is not None)
                if any(r[1].get(p) is not None for r in rows)
                else None
                for p in phase_names
            },
            "engagement": rows[0][2],
        }

    print(
        f"\nStartup cost ({reps} fresh subprocesses per config, medians, ms; "
        f"the bare interpreter floor: {interp_ms:.0f} ms):"
    )
    print("| config | wall | import pymongo | selector | construct | first op | warm op |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for name, m in medians.items():
        sel = f"{m['selector']:.1f}" if m["selector"] is not None else "—"
        print(
            f"| {name} | {m['wall_ms']:.0f} | {m['import_pymongo']:.1f} | {sel} "
            f"| {m['construct']:.1f} | {m['first_op']:.1f} | {m['warm_op']:.2f} |"
        )
        print(f"    {m['engagement']}")


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--child":
        child(sys.argv[2])
    else:
        parent()
