# Copyright 2014-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you
# may not use this file except in compliance with the License.  You
# may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.  See the License for the specific language governing
# permissions and limitations under the License.

"""Run a target function on a background thread."""

from __future__ import annotations

import asyncio
import sys
import threading
import time
import weakref
from typing import Any

from pymongo import _csot, _op_id
from pymongo.lock import _create_condition, _create_lock

_IS_SYNC = False


class AsyncPeriodicExecutor:
    """Run a target function periodically on a background task."""

    def __init__(
        self,
        interval: float,
        min_interval: float,
        target: Any,
        name: str | None = None,
    ):
        """Run a target function periodically on a background task.

        If the target's return value is false, the executor stops.

        :param interval: Seconds between calls to `target`.
        :param min_interval: Minimum seconds between calls if `wake` is
            called very often.
        :param target: A function.
        :param name: A name to give the underlying task.
        """
        self._event = False
        self._interval = interval
        self._min_interval = min_interval
        self._target = target
        self._stopped = False
        self._task: asyncio.Task[Any] | None = None
        self._name = name
        self._skip_sleep = False

    def __repr__(self) -> str:
        """Return a string representation."""
        return f"<{self.__class__.__name__}(name={self._name}) object at 0x{id(self):x}>"

    def open(self) -> None:
        """Start. Multiple calls have no effect."""
        self._stopped = False

        if self._task is None or (
            self._task.done() and not self._task.cancelled() and not self._task.cancelling()
        ):
            self._task = asyncio.create_task(self._run(), name=self._name)

    def close(self, dummy: Any = None) -> None:
        """Stop. To restart, call open().

        The dummy parameter allows an executor's close method to be a weakref
        callback; see monitor.py.
        """
        self._stopped = True
        if self._task is None:
            return
        try:
            current = asyncio.current_task()
        except RuntimeError:
            # close() also runs as a weakref callback, off the event loop.
            current = None
        # Never cancel the calling task: self-cancellation aborts close()
        # mid-way and leaves the monitor dead (PYTHON-6226).
        if self._task is not current:
            self._task.cancel()

    async def join(self, timeout: float | None = None) -> None:
        """Wait until the background task has exited."""
        # Waiting on our own task cannot complete. Returning lets the caller
        # finish its shutdown.
        if self._task is not None and self._task is not asyncio.current_task():
            await asyncio.wait([self._task], timeout=timeout)  # type-ignore: [arg-type]

    def wake(self) -> None:
        """Execute the target function soon."""
        self._event = True

    def update_interval(self, new_interval: float) -> None:
        """Update the interval between calls to the target function."""
        self._interval = new_interval

    def skip_sleep(self) -> None:
        """Skip the next sleep between runs of the target function."""
        self._skip_sleep = True

    async def _run(self) -> None:
        # The CSOT and op id contextvars must be cleared inside the executor task before execution
        # begins
        _csot.reset_all()
        _op_id.reset()
        while not self._stopped:
            if self._task and self._task.cancelling():
                raise asyncio.CancelledError
            try:
                if not await self._target():
                    self._stopped = True
                    break
            # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
            except BaseException:
                self._stopped = True
                raise

            if self._skip_sleep:
                self._skip_sleep = False
            else:
                deadline = time.monotonic() + self._interval
                while not self._stopped and time.monotonic() < deadline:
                    await asyncio.sleep(self._min_interval)
                    if self._event:
                        break  # Early wake.

            self._event = False


def _daemon_threads_allowed() -> bool:
    """Whether daemon threads are allowed in the current interpreter.

    Subinterpreters do not allow daemon threads, so a PeriodicExecutor
    there runs on a non-daemon thread instead. _shutdown_executors stops
    and joins it during interpreter shutdown.
    """
    # Python 3.12+ exposes the same check CPython itself uses to enforce
    # the restriction (in the Thread daemon setter), which is reliable in
    # the current interpreter. On older versions daemon threads are
    # always allowed.
    check = getattr(threading, "_daemon_threads_allowed", None)
    if check is not None:
        return check()
    return True


class PeriodicExecutor:
    """Run a target function periodically on a background thread."""

    def __init__(
        self,
        interval: float,
        min_interval: float,
        target: Any,
        name: str | None = None,
    ):
        """Run a target function periodically on a background thread.

        If the target's return value is false, the executor stops.

        :param interval: Seconds between calls to `target`.
        :param min_interval: Minimum seconds between calls if `wake` is
            called very often.
        :param target: A function.
        :param name: A name to give the underlying thread.
        """
        # threading.Event and its internal condition variable are expensive
        # in Python 2, see PYTHON-983. Use a boolean to know when to wake.
        # The executor's design is constrained by several Python issues, see
        # "periodic_executor.rst" in this repository.
        self._event = False
        self._interval = interval
        self._min_interval = min_interval
        self._target = target
        self._stopped = False
        self._thread: threading.Thread | None = None
        self._name = name
        self._skip_sleep = False
        self._thread_will_exit = False
        self._lock = _create_lock()
        # Wakes the run loop immediately on close(). The lock is fork-tracked.
        self._stop_condition = _create_condition(_create_lock())
        # The run-loop thread's ident, to detect a re-entrant close().
        self._run_loop_ident: int | None = None

    def __repr__(self) -> str:
        """Return a string representation."""
        return f"<{self.__class__.__name__}(name={self._name}) object at 0x{id(self):x}>"

    def open(self) -> None:
        """Start. Multiple calls have no effect.

        Not safe to call from multiple threads at once.
        """
        with self._lock:
            if self._thread_will_exit:
                # If the background thread has read self._stopped as True
                # there is a chance that it has not yet exited. The call to
                # join should not block indefinitely because there is no
                # other work done outside the while loop in self._run.
                try:
                    assert self._thread is not None
                    self._thread.join()
                except ReferenceError:
                    # Thread terminated.
                    pass
            self._thread_will_exit = False
            self._stopped = False
        started: Any = False
        try:
            started = self._thread and self._thread.is_alive()
        except ReferenceError:
            # Thread terminated.
            pass

        if not started:
            thread = threading.Thread(target=self._run, name=self._name)
            try:
                # Subinterpreters do not allow daemon threads, so fall back
                # to a non-daemon thread: _shutdown_executors stops and
                # joins it during interpreter shutdown.
                thread.daemon = _daemon_threads_allowed()
            except RuntimeError:
                # The restriction is enforced when the thread is started,
                # handled below.
                pass
            self._thread = weakref.proxy(thread)
            _register_executor(self)
            # Mitigation to RuntimeError firing when thread starts on shutdown
            # https://github.com/python/cpython/issues/114570
            try:
                thread.start()
            except RuntimeError as e:
                if "interpreter shutdown" in str(e) or sys.is_finalizing():
                    self._thread = None
                    return
                if not thread.daemon:
                    raise
                # Some Python versions only enforce the subinterpreter daemon
                # restriction when the thread is started, so fall back to a
                # non-daemon thread as above.
                thread.daemon = False
                thread.start()

    def close(self, dummy: Any = None) -> None:
        """Stop. To restart, call open().

        The dummy parameter allows an executor's close method to be a weakref
        callback; see monitor.py.
        """
        self._stopped = True
        self._wake_waiter()

    def _wake_waiter(self) -> None:
        """Wake a thread waiting in _run() on _stop_condition.

        close() also runs as a weakref callback during garbage collection, so
        this never blocks. The notify is skipped when the lock is held or the
        callback re-enters the waiter's thread, and the waiter notices the
        close at its next poll.
        """
        # A GC callback can run once the interpreter is finalizing, when the
        # threading module's globals are already None: return without
        # blocking.
        ident = threading.get_ident() if threading else None
        if ident is None or self._run_loop_ident == ident:
            return
        if self._stop_condition.acquire(False):
            try:
                self._stop_condition.notify_all()
            finally:
                self._stop_condition.release()

    def join(self, timeout: float | None = None) -> None:
        """Wait until the background thread has exited."""
        if self._thread is not None:
            try:
                self._thread.join(timeout)
            except (ReferenceError, RuntimeError):
                # Thread already terminated, or not yet started.
                pass

    def wake(self) -> None:
        """Execute the target function soon."""
        self._event = True

    def update_interval(self, new_interval: float) -> None:
        """Update the interval between calls to the target function."""
        self._interval = new_interval

    def skip_sleep(self) -> None:
        """Skip the next sleep between runs of the target function."""
        self._skip_sleep = True

    def _should_stop(self) -> bool:
        with self._lock:
            if self._stopped:
                self._thread_will_exit = True
                return True
            return False

    def _run(self) -> None:
        while not self._should_stop():
            try:
                if not self._target():
                    self._stopped = True
                    break
            # Catch KeyboardInterrupt, etc. and cleanup.
            except BaseException:
                with self._lock:
                    self._stopped = True
                    self._thread_will_exit = True

                raise

            if self._skip_sleep:
                self._skip_sleep = False
            else:
                deadline = time.monotonic() + self._interval
                self._run_loop_ident = threading.get_ident()
                try:
                    while not self._stopped and time.monotonic() < deadline:
                        with self._stop_condition:
                            if self._stopped:
                                # close() may run between the loop's
                                # stop-check and this acquisition, so the
                                # wake notify is lost.
                                break
                            self._stop_condition.wait(self._min_interval)
                        if self._event:
                            break  # Early wake.
                finally:
                    self._run_loop_ident = None

            self._event = False


# _EXECUTORS has a weakref to each running PeriodicExecutor. Once started,
# an executor is kept alive by a strong reference from its thread and perhaps
# from other objects. When the thread dies and all other referrers are freed,
# the executor is freed and removed from _EXECUTORS. If any threads are
# running when the interpreter begins to shut down, we try to halt and join
# them to avoid spurious errors.
_EXECUTORS = set()


def _register_executor(executor: PeriodicExecutor) -> None:
    ref = weakref.ref(executor, _on_executor_deleted)
    _EXECUTORS.add(ref)


def _on_executor_deleted(ref: weakref.ReferenceType[PeriodicExecutor]) -> None:
    _EXECUTORS.remove(ref)


def _shutdown_executors() -> None:
    if _EXECUTORS is None:
        return

    # Copy the set. Stopping threads has the side effect of removing executors.
    executors = list(_EXECUTORS)

    # First signal all executors to close...
    for ref in executors:
        executor = ref()
        if executor:
            executor.close()

    # ...then try to join them.
    for ref in executors:
        executor = ref()
        if executor:
            executor.join(1)

    executor = None
