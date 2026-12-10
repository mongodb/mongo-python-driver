# Copyright 2024-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Native bindings to the Rust MongoDB driver through the ``_rdriver`` PyO3 module.

``NativeSyncMongoClient`` and ``NativeAsyncMongoClient`` wrap the Rust
driver's own client: no cffi, no ``libmongodb``, no ``_cnative``. The
Python boundary speaks raw BSON bytes; ``_rbson`` encodes and decodes
them.

``is_available()`` reports whether the ``_rdriver`` extension module is
importable.
"""

from __future__ import annotations

from typing import Any

# Client classes live in submodules that import _rdriver at load time.
# Import them lazily so `import pymongo.native_bindings` succeeds (and
# is_available() can report False) when _rdriver is not built.
_LAZY_EXPORTS = {
    "NativeAsyncCollection": "async_client",
    "NativeAsyncCursor": "async_client",
    "NativeAsyncDatabase": "async_client",
    "NativeAsyncMongoClient": "async_client",
    "NativeAsyncSession": "async_client",
    "NativeSyncCollection": "sync_client",
    "NativeSyncCursor": "sync_client",
    "NativeSyncDatabase": "sync_client",
    "NativeSyncMongoClient": "sync_client",
    "NativeSyncSession": "sync_client",
    "UnsupportedOperationError": "sync_client",
}


def is_available() -> bool:
    try:
        import _rdriver  # noqa: F401

        return True
    except ImportError:
        return False


def __getattr__(name: str) -> Any:
    submodule = _LAZY_EXPORTS.get(name)
    if submodule is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    import importlib

    module = importlib.import_module(f"pymongo.native_bindings.{submodule}")
    return getattr(module, name)


def __dir__() -> list[str]:
    return sorted(globals().keys() | _LAZY_EXPORTS.keys())


__all__ = [
    "NativeAsyncCollection",
    "NativeAsyncCursor",
    "NativeAsyncDatabase",
    "NativeAsyncMongoClient",
    "NativeAsyncSession",
    "NativeSyncCollection",
    "NativeSyncCursor",
    "NativeSyncDatabase",
    "NativeSyncMongoClient",
    "NativeSyncSession",
    "UnsupportedOperationError",
    "is_available",
]
