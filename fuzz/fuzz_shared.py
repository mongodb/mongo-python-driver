#!/usr/bin/env python3
"""Code shared by the BSON fuzz targets."""

from __future__ import annotations

import array
import math
import os
import struct
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator


def load_pure_python_bson():
    """Re-import bson with the C extension blocked, then restore sys.modules.

    Raises RuntimeError if the pure-Python implementation cannot be loaded.
    """
    saved = {
        k: sys.modules.pop(k) for k in list(sys.modules) if k == "bson" or k.startswith("bson.")
    }
    sys.modules["bson._cbson"] = None  # type: ignore[assignment]

    try:
        import bson as pure_bson
    except Exception as exc:
        raise RuntimeError("Could not load pure-Python bson for cross-checking") from exc
    finally:
        for k in list(sys.modules):
            if k == "bson" or k.startswith("bson."):
                del sys.modules[k]
        sys.modules.update(saved)

    return pure_bson


# InvalidBSON is excluded: each bson module has its own class, caught as
# bson_mod.InvalidBSON. RecursionError is defensive: decode() rewraps
# all exceptions into InvalidBSON.
OTHER_ERRORS = (
    ValueError,
    struct.error,
    UnicodeDecodeError,
    OverflowError,
    KeyError,
    RecursionError,
)


def normalize(obj: object) -> object:
    """Return a comparable form of a decoded document.

    The two bson handles are separate module instances, so bson type classes
    (ObjectId, Timestamp, ...) never compare equal across handles. Reduce
    leaves to "type-name:repr"; NaN never compares equal to itself.
    """
    if isinstance(obj, dict):
        return [(k, normalize(v)) for k, v in obj.items()]
    if isinstance(obj, (list, tuple)):
        return [normalize(v) for v in obj]
    if isinstance(obj, float) and math.isnan(obj):
        return "nan"
    if type(obj).__name__ == "Regex":
        # int() canonicalizes the C extension's plain int flags and pure
        # Python's re.RegexFlag.
        return f"Regex:{obj.pattern!r}:{int(obj.flags)}"
    return f"{type(obj).__name__}:{obj!r}"


def input_views(data: bytes) -> Iterator[object]:
    """Yield the buffer views to decode for one fuzz input.

    Always yields the raw bytes. With FUZZ_NATIVE=1 (native ASan fuzzing,
    PYTHON-6169) it also yields a sentinel-free array.array copy: bytes
    ends in CPython's hidden NUL sentinel, which hides an over-read past
    the buffer from ASan (the PYTHON-6110 masking). The array copy has no
    sentinel and is exact-sized (a bare array.array(bytes) overallocates),
    so the same over-read triggers ASan's redzone check.
    """
    yield data
    if os.environ.get("FUZZ_NATIVE") == "1":
        # array.array(bytes) overallocates its buffer, leaving short
        # over-reads inside addressable memory. A full slice of it
        # allocates exactly len(data), putting the redzone right after.
        yield array.array("B", data)[:]


def main(test_one_input) -> None:
    """Set up atheris for a fuzz target and start fuzzing."""
    # Imported here so fuzz_shared remains importable without atheris, which
    # test/test_fuzz_shared.py relies on. The fuzz targets import atheris
    # themselves before calling main().
    import atheris

    # FUZZ_NATIVE=1: libFuzzer is preloaded externally; skip atheris's own.
    internal_libfuzzer = os.environ.get("FUZZ_NATIVE") != "1"
    atheris.Setup(sys.argv, test_one_input, internal_libfuzzer=internal_libfuzzer)
    atheris.Fuzz()
