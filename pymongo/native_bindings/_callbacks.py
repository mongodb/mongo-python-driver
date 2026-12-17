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

"""Callback bridges for async and sync operation handling.

The native FFI is callback-based. These bridges convert callbacks to:
- AsyncCallbackBridge: asyncio.Future for async/await usage
- SyncCallbackBridge: threading.Event for blocking usage
"""

from __future__ import annotations

import asyncio
import os
import threading
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from pymongo.native_bindings._errors import convert_error
from pymongo.native_bindings._ffi import ffi

if TYPE_CHECKING:
    from collections.abc import Callable

T = TypeVar("T")

# Bridges whose wait() timed out while their operation was still
# outstanding (PYTHON-6301).
_LEAKED_BRIDGES: list = []

_WAKER_MODE: bool | None = None


def _waker_mode() -> bool:
    """Read the async bridge mode once.

    MONGODB_FFI_ASYNC_BRIDGE=waker routes the operation completion
    through a loop-thread resolve so the BSON decode runs in the
    awaiting coroutine's thread instead of GIL-held on a tokio worker
    (PYTHON-6301 F4).
    """
    global _WAKER_MODE
    if _WAKER_MODE is None:
        _WAKER_MODE = os.environ.get("MONGODB_FFI_ASYNC_BRIDGE", "").strip().lower() == "waker"
    return _WAKER_MODE


class WakerOps:
    """The waker bridge's per-operation pair.

    `raw_capture` runs in the FFI callback on the tokio worker and must be
    cheap — a copy of the raw payload (the FFI's result buffers die with
    the callback). `convert` runs on the event-loop thread when the
    awaiting coroutine resumes; this is where the BSON decode belongs.
    """

    __slots__ = ("convert", "raw_capture")

    def __init__(self, raw_capture: Callable[[Any], Any], convert: Callable[[Any], T]):
        self.raw_capture = raw_capture
        self.convert = convert


class AsyncCallbackBridge(Generic[T]):
    """Bridge that converts FFI callbacks to asyncio Futures.

    Usage:
        bridge = AsyncCallbackBridge(result_converter)
        native_lib.some_operation(..., bridge.callback, bridge.handle)
        result = await bridge.future
    """

    def __init__(
        self,
        result_converter: Callable[[Any], T],
        waker_ops: WakerOps | None = None,
    ):
        """Initialize the bridge.

        Args:
            result_converter: Function to convert the FFI result to Python type.
            waker_ops: The raw-capture/convert pair for the waker bridge.
                Used only when MONGODB_FFI_ASYNC_BRIDGE=waker; without it,
                or when the operation provides no pair, the conversion
                runs in the FFI callback (the callback mode).
        """
        self._loop = asyncio.get_running_loop()
        self._future: asyncio.Future[T] = self._loop.create_future()
        self._result_converter = result_converter
        self._waker = waker_ops if waker_ops is not None and _waker_mode() else None
        # Must keep a strong reference to prevent GC
        self._handle = ffi.new_handle(self)
        # Store references to FFI data that must stay alive until callback
        self._refs: list = []

    def keep_alive(self, *refs) -> AsyncCallbackBridge[T]:
        """Keep references alive until the callback fires.

        Args:
            refs: Objects to keep alive (FFI buffers, structs, etc.)

        Returns:
            self for chaining
        """
        self._refs.extend(refs)
        return self

    @property
    def handle(self):
        """Get the FFI handle to pass as userdata."""
        return self._handle

    @property
    def future(self) -> asyncio.Future[T]:
        """Get the Future to await."""
        return self._future

    def _set_result(self, result: T) -> None:
        """Thread-safe result setter."""
        if not self._future.done():
            self._loop.call_soon_threadsafe(self._future.set_result, result)

    def _set_exception(self, exc: BaseException) -> None:
        """Thread-safe exception setter."""
        if not self._future.done():
            self._loop.call_soon_threadsafe(self._future.set_exception, exc)

    def on_complete(self, result_ptr, error_ptr) -> None:
        """Called by the FFI callback when operation completes.

        Args:
            result_ptr: Pointer to the result struct (or NULL on error),
                or the result tuple for the callbacks that pass one.
            error_ptr: Pointer to the error struct (or NULL on success).
        """
        if self._waker is not None:
            # The waker bridge: this callback runs on a tokio worker with
            # the GIL held, so do cheap work only — capture the raw
            # payload (a copy; the FFI's result buffers die with the
            # callback) and hand the resolve to the event loop, where the
            # conversion (the BSON decode) runs in the awaiting
            # coroutine's thread (PYTHON-6301 F4).
            if error_ptr != ffi.NULL:
                exc = convert_error(error_ptr)
                self._loop.call_soon_threadsafe(self._loop_fail, exc)
            else:
                try:
                    raw = self._waker.raw_capture(result_ptr)
                except Exception as e:
                    self._loop.call_soon_threadsafe(self._loop_fail, e)
                else:
                    self._loop.call_soon_threadsafe(self._loop_apply, raw)
            return
        if error_ptr != ffi.NULL:
            exc = convert_error(error_ptr)
            self._set_exception(exc)
        else:
            try:
                result = self._result_converter(result_ptr)
                self._set_result(result)
            except Exception as e:
                self._set_exception(e)

    def _loop_apply(self, raw: Any) -> None:
        """Run on the event loop: convert the raw payload and resolve."""
        if self._future.done():
            return
        try:
            self._future.set_result(self._waker.convert(raw))
        except Exception as e:
            self._future.set_exception(e)

    def _loop_fail(self, exc: BaseException) -> None:
        """Run on the event loop: fail the future."""
        if not self._future.done():
            self._future.set_exception(exc)


class SyncCallbackBridge(Generic[T]):
    """Bridge that converts FFI callbacks to blocking waits.

    Usage:
        bridge = SyncCallbackBridge(result_converter)
        native_lib.some_operation(..., bridge.callback, bridge.handle)
        result = bridge.wait()
    """

    def __init__(self, result_converter: Callable[[Any], T]):
        """Initialize the bridge.

        Args:
            result_converter: Function to convert the FFI result to Python type.
        """
        self._event = threading.Event()
        self._result: T | None = None
        self._error: BaseException | None = None
        self._result_converter = result_converter
        # Must keep a strong reference to prevent GC
        self._handle = ffi.new_handle(self)
        # Store references to FFI data that must stay alive until callback
        self._refs: list = []

    def keep_alive(self, *refs) -> SyncCallbackBridge[T]:
        """Keep references alive until the callback fires.

        Args:
            refs: Objects to keep alive (FFI buffers, structs, etc.)

        Returns:
            self for chaining
        """
        self._refs.extend(refs)
        return self

    @property
    def handle(self):
        """Get the FFI handle to pass as userdata."""
        return self._handle

    def wait(self, timeout: float | None = None) -> T:
        """Block until the operation completes and return the result.

        Args:
            timeout: Maximum time to wait in seconds, or None for no timeout.

        Returns:
            The converted result.

        Raises:
            PyMongoError: If the operation failed.
            TimeoutError: If the wait timed out.
        """
        if not self._event.wait(timeout):
            # The operation may still complete and invoke the FFI callback
            # (which holds a handle to this bridge). Keep the bridge alive:
            # a GC'd cffi callback aborts the process when invoked
            # (PYTHON-6301).
            _LEAKED_BRIDGES.append(self)
            raise TimeoutError("Operation timed out waiting for callback")

        if self._error is not None:
            raise self._error

        return self._result  # type: ignore

    def on_complete(self, result_ptr, error_ptr) -> None:
        """Called by the FFI callback when operation completes.

        Args:
            result_ptr: Pointer to the result struct (or NULL on error).
            error_ptr: Pointer to the error struct (or NULL on success).
        """
        if error_ptr != ffi.NULL:
            self._error = convert_error(error_ptr)
        else:
            try:
                self._result = self._result_converter(result_ptr)
            except Exception as e:
                self._error = e

        self._event.set()
