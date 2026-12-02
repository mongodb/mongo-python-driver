from __future__ import annotations

# Selects the BSON codec implementation (BSON_IMPL=c|rust) before the perf
# test modules run (side effect; see bson_impl_select.py).
from test.performance import bson_impl_select  # noqa: F401

# Selects the native Rust-FFI driver stack when PYMONGO_NATIVE=1, before the
# perf modules import pymongo; must follow the codec selection (side effect;
# see native_select.py).
from test.performance import native_select  # noqa: F401

import pytest

# The native arm cannot run these benchmarks: GridFSBucket requires a real
# pymongo Database, and the mp.Pool-based parallel benchmarks fork a process
# holding a live Rust runtime (the forked children deadlock in the driver's
# global runtime init). Skips are findings, not blockers (PYTHON-6301).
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
        "unsupported in the native arm (PYTHON-6301)"
    )
    skip_gridfs = pytest.mark.skip(
        reason="GridFSBucket requires a pymongo Database; "
        "unsupported in the native arm (PYTHON-6301)"
    )
    for item in items:
        if item.cls is None:
            continue
        if item.cls.__name__ in _MP_BASED_TESTS:
            item.add_marker(skip_mp)
        elif item.cls.__name__ in _GRIDFS_TESTS:
            item.add_marker(skip_gridfs)
