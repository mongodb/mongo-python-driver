"""FFI call-overhead microbenchmark (PYTHON-6301).

Times three call paths and reports nanoseconds per call:

- ``lib.mongo_noop()``: a bare cffi FFI call into the Rust library.
- ``lib.mongo_noop_callback(cb, None)``: a cffi call plus a Python
  callback round trip through the cffi trampoline.
- ``_rbson._noop()``: a PyO3 call into the Rust codec module.

The callback number minus the PyO3 number bounds the per-operation
overhead difference between the two Python-integration models (cffi for
the driver FFI, PyO3 for the BSON codec). Run directly::

    LIBMONGODB_PATH=... .venv/bin/python test/performance/ffi_overhead_microbench.py
"""

from __future__ import annotations

import timeit


def _bench(label: str, fn, iterations: int) -> float:
    # Warm up, then time in chunks so the clock overhead amortizes.
    for _ in range(1000):
        fn()
    per_call = min(timeit.repeat(fn, number=iterations, repeat=5)) / iterations
    ns = per_call * 1e9
    print(f"{label}: {ns:8.1f} ns/call  ({1 / per_call:,.0f} calls/s)")
    return ns


def main() -> None:
    import _rbson

    from pymongo.native_bindings._ffi import ffi, get_lib

    lib = get_lib()

    @ffi.callback("void(void*)")
    def callback(userdata):
        pass

    ITERATIONS = 1_000_000

    print(f"iterating {ITERATIONS:,} times per measurement, best of 5")
    noop = _bench("cffi mongo_noop           ", lib.mongo_noop, ITERATIONS)
    callback_ns = _bench(
        "cffi mongo_noop_callback  ",
        lambda: lib.mongo_noop_callback(callback, ffi.NULL),
        ITERATIONS,
    )
    pyo3 = _bench("pyo3 _rbson._noop         ", _rbson._noop, ITERATIONS)

    print()
    print(f"cffi noop -> pyo3 noop delta:          {noop - pyo3:8.1f} ns")
    print(f"cffi callback round trip -> pyo3 noop: {callback_ns - pyo3:8.1f} ns")


if __name__ == "__main__":
    main()
