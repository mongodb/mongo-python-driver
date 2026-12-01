"""Tests for the BSON fuzz target helpers (PYTHON-6169)."""

from __future__ import annotations

import array
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "fuzz"))

import fuzz_shared  # type: ignore[import-not-found]

# The PYTHON-6110 reproducer: a truncated Regex element whose flags string
# starts one byte past the document.
OVERREAD_INPUT = b"\x08\x00\x00\x00\x0b\x61\x00\x00"


# Explicit "default" markers: the repo's collection hook only auto-marks
# items with no markers, and @pytest.mark.parametrize is a marker, so the
# parametrized tests would otherwise be deselected by the default
# "-m default or default_async" filter.
@pytest.mark.default
@pytest.mark.parametrize("data", [b"", b"\x08\x00\x00\x00\x00", OVERREAD_INPUT])
def test_input_views_bytes_by_default(monkeypatch, data):
    """Without FUZZ_NATIVE, the only view is the raw bytes."""
    monkeypatch.delenv("FUZZ_NATIVE", raising=False)
    views = list(fuzz_shared.input_views(data))
    assert len(views) == 1
    assert type(views[0]) is bytes
    assert views[0] == data


@pytest.mark.default
@pytest.mark.parametrize("data", [b"", b"\x08\x00\x00\x00\x00", OVERREAD_INPUT])
def test_input_views_native_adds_sentinel_free_array(monkeypatch, data):
    """Also decode through a sentinel-free array under FUZZ_NATIVE=1.

    bytes ends in CPython's hidden NUL sentinel, which hides over-reads
    from ASan (the PYTHON-6110 masking). The array copy has none and is
    exact-sized: an overallocating buffer would leave short over-reads
    inside addressable memory, invisible to ASan.
    """
    monkeypatch.setenv("FUZZ_NATIVE", "1")
    views = list(fuzz_shared.input_views(data))
    assert len(views) == 2
    assert type(views[0]) is bytes
    assert type(views[1]) is array.array
    assert views[1].typecode == "B"
    assert views[1].tobytes() == data
    # Exact allocation: array.array(bytes) overallocates its buffer, which
    # masks short over-reads from ASan.
    empty = sys.getsizeof(array.array("B"))
    assert sys.getsizeof(views[1]) == empty + len(data)


def test_array_view_decodes_like_bytes():
    """Test that bson.decode() accepts an array view like bytes.

    The decoded result must equal the bytes result.
    """
    import bson

    doc = bson.encode({"a": "bc", "b": 123})
    assert bson.decode(array.array("B", doc)) == bson.decode(doc)


def test_overread_input_rejected_for_both_views():
    """Reject the PYTHON-6110 reproducer identically through both views.

    The C extension's regex decoder is bounds-checked (PYTHON-6110), so the
    over-read is rejected rather than masked by bytes' hidden NUL sentinel.
    The sentinel-free array view decodes exactly like bytes.
    """
    import bson

    for view in (OVERREAD_INPUT, array.array("B", OVERREAD_INPUT)):
        with pytest.raises(bson.InvalidBSON):
            bson.decode(view)


@pytest.fixture
def fuzz_targets(monkeypatch):
    """Import the fuzz target modules with a no-op atheris shim.

    The targets require atheris at import time, but atheris ships Linux
    x86_64 wheels only, so the real package is unavailable on other
    platforms and interpreters. bson itself is imported normally.
    """
    import contextlib
    import types

    fake_atheris = types.ModuleType("atheris")
    fake_atheris.instrument_imports = contextlib.nullcontext
    fake_atheris.instrument_func = lambda func: func
    monkeypatch.setitem(sys.modules, "atheris", fake_atheris)

    import fuzz_decode  # type: ignore[import-not-found]
    import fuzz_decode_all  # type: ignore[import-not-found]
    import fuzz_is_valid  # type: ignore[import-not-found]

    return fuzz_decode, fuzz_decode_all, fuzz_is_valid


@pytest.mark.default
@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"\x05\x00\x00\x00\x00",  # empty document
        OVERREAD_INPUT,
        bytes(bytearray(range(256))),  # every byte value, all invalid
    ],
)
def test_targets_handle_every_view(fuzz_targets, monkeypatch, data):
    """Run every target's TestOneInput over both views.

    decode and decode_all see both views; fuzz_is_valid keeps is_valid()
    on the raw bytes (it raises TypeError for other buffers) and runs
    only decode() over both views.
    """
    monkeypatch.setenv("FUZZ_NATIVE", "1")
    fuzz_decode, fuzz_decode_all, fuzz_is_valid = fuzz_targets

    fuzz_decode.TestOneInput(data)
    fuzz_decode_all.TestOneInput(data)
    fuzz_is_valid.TestOneInput(data)


def test_targets_accept_valid_documents_in_native_mode(fuzz_targets, monkeypatch):
    """Round-trip a valid document through every view in native mode.

    The targets' consistency assertions must not fail.
    """
    monkeypatch.setenv("FUZZ_NATIVE", "1")
    fuzz_decode, fuzz_decode_all, fuzz_is_valid = fuzz_targets

    import bson

    data = bson.encode({"a": "bc", "b": 123, "c": [1, 2, 3]})
    fuzz_decode.TestOneInput(data)
    fuzz_decode_all.TestOneInput(data)
    fuzz_is_valid.TestOneInput(data)


def test_regression_files_replay_cleanly(fuzz_targets, monkeypatch):
    """Replay every committed reproducer in fuzz/regression/decode__*.

    Each must replay cleanly through both implementations over every input
    view: the C extension and pure-Python must agree, and no exception may
    escape the targets' expected-error handling. Includes the PYTHON-6256
    reproducers for the array-decoding heap-buffer-overflow reads found by
    PYTHON-6169's native ASan fuzzer (the sanitizer replay is covered by
    the fuzz-native task).
    """
    monkeypatch.setenv("FUZZ_NATIVE", "1")
    fuzz_decode, fuzz_decode_all, fuzz_is_valid = fuzz_targets

    regression = Path(__file__).parent.parent / "fuzz" / "regression"
    paths = sorted(regression.glob("decode__*"))
    assert paths, "no regression reproducers found"

    for path in paths:
        data = path.read_bytes()
        fuzz_decode.TestOneInput(data)
        fuzz_decode_all.TestOneInput(data)
        fuzz_is_valid.TestOneInput(data)
