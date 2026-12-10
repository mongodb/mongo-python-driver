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
# pymongo Database (PYTHON-6301, PYTHON-6314). The mp.Pool-based parallel
# benchmarks fork a process holding a live Rust runtime: the PYTHON-6314
# per-pid runtime rebuild makes forked children USUALLY work but the
# rebuild is racy (a forked child segfaulted once in three runs when the
# fork caught a dead thread's lock), so the skips stay until fork safety
# is deterministic (PYTHON-6314).
_MP_BASED_TESTS = (
    "TestJsonMultiImport",
    "TestJsonMultiExport",
    "TestGridFsMultiFileUpload",
    "TestGridFsMultiFileDownload",
)
_GRIDFS_TESTS = (
    "TestGridFsUpload",
    "TestGridFsDownload",
)


def pytest_collection_modifyitems(config, items):
    if not native_select.NATIVE_ACTIVE:
        return
    skip_mp = pytest.mark.skip(
        reason="mp.Pool forks a process holding a live Rust runtime; "
        "the per-pid rebuild is racy (PYTHON-6314)"
    )
    skip_gridfs = pytest.mark.skip(
        reason="GridFSBucket requires a pymongo Database; "
        "unsupported in the native arm (PYTHON-6301, PYTHON-6314)"
    )
    for item in items:
        if item.cls is None:
            continue
        if item.cls.__name__ in _MP_BASED_TESTS:
            item.add_marker(skip_mp)
        elif item.cls.__name__ in _GRIDFS_TESTS:
            item.add_marker(skip_gridfs)
