from __future__ import annotations

import pytest

# Selects the BSON codec implementation (BSON_IMPL=c|rust) before the perf
# test modules run (side effect; see bson_impl_select.py).
# Selects the native Rust-FFI driver stack when PYMONGO_NATIVE=1, before the
# perf modules import pymongo; must follow the codec selection (side effect;
# see native_select.py).
from test.performance import (
    bson_impl_select,
    native_select,
)

# The native arm cannot run these benchmarks. GridFSBucket requires a real
# pymongo Database (PYTHON-6301, PYTHON-6314).
_GRIDFS_TESTS = (
    "TestGridFsUpload",
    "TestGridFsDownload",
)


def pytest_collection_modifyitems(config, items):
    if not native_select.NATIVE_ACTIVE:
        return
    skip_gridfs = pytest.mark.skip(
        reason="GridFSBucket requires a pymongo Database; "
        "unsupported in the native arm (PYTHON-6301, PYTHON-6314)"
    )
    for item in items:
        if item.cls is None:
            continue
        if item.cls.__name__ in _GRIDFS_TESTS:
            item.add_marker(skip_gridfs)
