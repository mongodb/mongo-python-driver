"""Selects the native Rust-FFI driver stack for the performance benchmarks.

PYMONGO_NATIVE=1 replaces pymongo.MongoClient and pymongo.AsyncMongoClient
with the native-FFI implementations before the perf modules import pymongo.
The native stack is all-Rust: it requires BSON_IMPL=rust (Task 2 selector),
which this module forces when unset and refuses to override when set to c.
"""

from __future__ import annotations

import os


def select_native() -> bool:
    if os.environ.get("PYMONGO_NATIVE", "0").strip().lower() not in ("1", "true"):
        return False
    impl = os.environ.get("BSON_IMPL", "").strip().lower()
    if impl == "c":
        raise ValueError(
            "PYMONGO_NATIVE=1 requires the Rust codec; unset BSON_IMPL or set BSON_IMPL=rust"
        )
    os.environ["BSON_IMPL"] = "rust"
    from test.performance import bson_impl_select  # applies the codec selection

    from pymongo.native_bindings import (
        NativeAsyncMongoClient,
        NativeSyncMongoClient,
        is_available,
    )

    if not is_available():
        raise RuntimeError(
            "PYMONGO_NATIVE=1 but libmongodb was not found; set LIBMONGODB_PATH"
        )
    import pymongo

    pymongo.MongoClient = NativeSyncMongoClient  # type: ignore[misc]
    pymongo.AsyncMongoClient = NativeAsyncMongoClient  # type: ignore[misc]
    return True


NATIVE_ACTIVE = select_native()
