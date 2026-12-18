# Copyright 2026-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for periodic_executor.py."""

from __future__ import annotations

import asyncio
import importlib
import os
import select
import signal
import sys
import textwrap
import threading
import time
import warnings
from typing import Any, Optional
from unittest import mock

_interpreters: Any = None
if sys.version_info >= (3, 14):
    _interpreters = importlib.import_module("concurrent.interpreters")

sys.path[0:0] = [""]

import pymongo
from pymongo.periodic_executor import AsyncPeriodicExecutor
from test.asynchronous import AsyncUnitTest, unittest

_IS_SYNC = False

_PYMONGO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(pymongo.__file__)))


class TestAsyncPeriodicExecutor(AsyncUnitTest):
    def _make_executor(self, interval=30.0, min_interval=0.01, target=None, name="test"):
        if target is None:

            async def target():
                return True

        executor = AsyncPeriodicExecutor(
            interval=interval, min_interval=min_interval, target=target, name=name
        )
        self.addAsyncCleanup(self._close_executor, executor)
        return executor

    async def _close_executor(self, executor):
        executor.close()
        await executor.join(timeout=2)

    async def test_join_without_open_is_safe(self):
        executor = self._make_executor()
        try:
            await executor.join(timeout=0.01)
        except Exception as e:
            self.fail(f"join() raised unexpected Exception {e}")

    async def test_target_returning_false_stops_executor(self):
        if _IS_SYNC:
            ran = threading.Event()
        else:
            ran = asyncio.Event()

        async def target():
            ran.set()
            return False

        executor = self._make_executor(target=target)
        executor.open()
        await executor.join(timeout=2)
        self.assertTrue(ran.is_set(), "target never ran")

    async def test_skip_sleep_flag_skips_interval(self):
        call_times = []

        async def target():
            nonlocal call_times
            call_times.append(time.monotonic())
            if len(call_times) >= 2:
                return False
            return True

        executor = self._make_executor(interval=30.0, min_interval=0.001, target=target)
        executor.skip_sleep()
        executor.open()
        await executor.join(timeout=3)
        self.assertGreaterEqual(len(call_times), 2)
        self.assertLess(call_times[1] - call_times[0], 5.0)

    async def test_wake_causes_early_run(self):
        call_count = 0
        if _IS_SYNC:
            woken = threading.Event()
        else:
            woken = asyncio.Event()

        async def target():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                woken.set()
            return call_count < 2

        executor = self._make_executor(interval=30.0, min_interval=0.01, target=target)
        executor.open()
        if _IS_SYNC:
            woken.wait(timeout=2)
        else:
            assert isinstance(woken, asyncio.Event)
            await asyncio.wait_for(woken.wait(), timeout=2)
        executor.wake()
        await executor.join(timeout=3)
        self.assertGreaterEqual(call_count, 2)

    async def test_update_interval_changes_next_wait(self):
        call_times = []

        async def target():
            nonlocal call_times
            call_times.append(time.monotonic())
            if len(call_times) == 1:
                # Shorten the interval from 30s so the next run happens promptly.
                executor.update_interval(0.05)
                return True
            return False

        executor = self._make_executor(interval=30.0, min_interval=0.01, target=target)
        executor.open()
        await executor.join(timeout=3)
        self.assertGreaterEqual(len(call_times), 2)
        self.assertLess(call_times[1] - call_times[0], 5.0)

    async def test_open_after_target_returns_false(self):
        called = 0

        async def target():
            nonlocal called
            called += 1
            return False

        executor = self._make_executor(target=target)
        executor.open()
        await executor.join(timeout=2)
        executor.open()
        await executor.join(timeout=2)
        self.assertGreaterEqual(called, 2)

    async def test_close_from_own_task_does_not_cancel(self):
        # Closing the executor from its own task must not cancel it
        # (PYTHON-6226).
        runs = 0

        async def target():
            nonlocal runs
            executor.close()
            # Raises CancelledError here if close() cancelled this task.
            await asyncio.sleep(0)
            runs += 1
            return False

        executor = self._make_executor(target=target)
        executor.open()
        await executor.join(timeout=2)
        self.assertEqual(runs, 1, "target did not finish after close() from its own task")
        if not _IS_SYNC:
            assert executor._task is not None
            self.assertFalse(executor._task.cancelled(), "executor task cancelled itself")
        # The executor can be restarted after a self-close.
        executor.open()
        await executor.join(timeout=2)
        self.assertEqual(runs, 2, "executor did not restart after a self-close")

    async def test_join_from_own_task_does_not_stall(self):
        # A heartbeat removing its own server joins its own task. Waiting on
        # the current task cannot complete and would stall for the full
        # timeout (PYTHON-6168).
        elapsed = None

        async def target():
            nonlocal elapsed
            start = time.monotonic()
            await executor.join(timeout=2)
            elapsed = time.monotonic() - start
            return False

        executor = self._make_executor(target=target)
        executor.open()
        await executor.join(timeout=2)
        assert elapsed is not None
        self.assertLess(elapsed, 1.0, "join() from the executor's own task stalled")

    async def test_close_interrupts_wait(self):
        # close() must end the executor's wait immediately: shutdown paths
        # join the executor, and a wait that only ends at the next tick burns
        # up to min_interval of the join budget on every close.
        min_interval = 10.0
        if _IS_SYNC:
            started = threading.Event()
        else:
            started = asyncio.Event()

        async def target():
            started.set()
            return True

        executor = self._make_executor(interval=60.0, min_interval=min_interval, target=target)
        executor.open()
        if _IS_SYNC:
            started.wait(timeout=2)
            settle = threading.Event()
            settle.wait(0.1)  # Let the executor enter its wait.
        else:
            assert isinstance(started, asyncio.Event)
            await asyncio.wait_for(started.wait(), timeout=2)
            await asyncio.sleep(0.1)

        start = time.monotonic()
        executor.close()
        await executor.join(timeout=15)
        elapsed = time.monotonic() - start
        self.assertLess(
            elapsed,
            min_interval / 2,
            "close() did not interrupt the executor's wait",
        )

    @unittest.skipUnless(_IS_SYNC, "The asyncio executor's close cancels the task")
    async def test_close_between_check_and_wait_observed_promptly(self):
        # A stop signaled between the run loop's stop-check and its wait must
        # not cost a full min_interval sleep.
        min_interval = 2.0

        def target():
            return True

        executor = self._make_executor(interval=60.0, min_interval=min_interval, target=target)
        module = importlib.import_module(type(executor).__module__)
        real_time = module.time
        calls = 0

        class StopBetweenCheckAndWait:
            # Fires close() in the worker thread between the run loop's
            # stop-check and the condition acquisition. The reentrancy guard
            # then swallows the wake notify.
            def monotonic(self):
                nonlocal calls
                calls += 1
                if calls == 2:
                    executor.close()
                return real_time.monotonic()

            def __getattr__(self, name):
                return getattr(real_time, name)

        with mock.patch.object(module, "time", StopBetweenCheckAndWait()):
            executor.open()
            start = time.monotonic()
            # A timeout shorter than min_interval: join() only returns early
            # when the worker thread has exited.
            executor.join(timeout=1.0)
            elapsed = time.monotonic() - start

        self.assertLess(
            elapsed,
            min_interval / 2,
            "the worker slept a full min_interval past a stop signaled "
            "between its stop-check and its wait",
        )

    async def test_close_then_reopen_live_thread_respects_interval(self):
        # A live-thread reopen must reset the stop signal, or the target spins.
        if _IS_SYNC:
            entered = threading.Event()
            release = threading.Event()
        else:
            entered = asyncio.Event()
            release = asyncio.Event()
        calls = 0

        async def target():
            nonlocal calls
            calls += 1
            if calls == 1:
                entered.set()
                if _IS_SYNC:
                    release.wait(timeout=5)
                else:
                    assert isinstance(release, asyncio.Event)
                    await asyncio.wait_for(release.wait(), timeout=5)
            return calls < 3

        executor = self._make_executor(interval=60.0, min_interval=0.05, target=target)
        executor.open()
        if _IS_SYNC:
            entered.wait(timeout=2)
        else:
            assert isinstance(entered, asyncio.Event)
            await asyncio.wait_for(entered.wait(), timeout=2)
        # Close and reopen while the target is blocked: the thread is reused.
        executor.close()
        executor.open()
        if _IS_SYNC:
            release.set()
        else:
            release.set()
        await executor.join(timeout=3)
        self.assertEqual(
            calls,
            1,
            "the target did not respect its interval after a live reopen",
        )

    @unittest.skipUnless(
        _IS_SYNC and hasattr(os, "register_at_fork"),
        "fork lock tracking requires the threaded executor and os.register_at_fork",
    )
    def test_close_after_fork_while_notification_lock_held(self):
        # A fork while the notification lock is held inherits it locked in the
        # child: the fork reset frees it and close() must not block. The reset
        # runs in the forked child itself: it releases every tracked lock,
        # which is only safe where no other thread survives.
        from pymongo.lock import _forkable_locks, _release_locks

        executor = self._make_executor(interval=60.0, min_interval=0.05)
        executor.open()
        # The condition's lock participates in the fork reset.
        self.assertIn(executor._stop_condition._lock, _forkable_locks)
        executor._stop_condition.acquire()  # Held across the fork.
        read_fd, write_fd = os.pipe()
        with warnings.catch_warnings():
            # The test forks a multi-threaded process on purpose: the reset
            # exists for production forks of exactly this shape.
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:
            # The child runs the real hook: no other thread survives the
            # fork, the state the reset is designed for.
            outcome = b"ok"
            try:
                _release_locks()  # The after_in_child hook.
                if not executor._stop_condition.acquire(False):
                    outcome = b"locked"
                else:
                    executor._stop_condition.release()
                    executor.close()  # Must not block on the inherited lock.
            except BaseException:
                outcome = b"error"
            os.write(write_fd, outcome)
            os._exit(0)
        try:
            ready, _, _ = select.select([read_fd], [], [], 5)
            if not ready:
                os.kill(pid, signal.SIGKILL)
                self.fail("forked child hung: the reset or close blocked")
            self.assertEqual(os.read(read_fd, 8), b"ok", "the reset did not free the lock")
        finally:
            os.close(read_fd)
            os.close(write_fd)
            os.waitpid(pid, 0)
            executor._stop_condition.release()
        executor.close()
        executor.join(timeout=2)
        self.assertTrue(executor._stopped)

    @unittest.skipUnless(_IS_SYNC, "fork semantics apply to the threaded executor")
    def test_close_reentrant_on_notification_lock(self):
        # A GC callback can re-enter close() on the run-loop's own thread
        # while the notification lock is held: it must not block.
        executor = self._make_executor(interval=60.0, min_interval=0.05)
        executor.open()
        time.sleep(0.2)  # Let the executor's thread enter its wait.
        # Simulate the callback: the run-loop ident, the lock held.
        executor._run_loop_ident = threading.get_ident()
        start = time.monotonic()
        with executor._stop_condition:
            executor.close()
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 2.0, "close() blocked on the notification lock")
        executor.join(timeout=2)
        self.assertTrue(executor._stopped)

    async def test_close_from_thread_without_event_loop(self):
        # close() can run off the event loop as a weakref callback, where
        # asyncio.current_task() raises RuntimeError.
        if _IS_SYNC:
            started = threading.Event()
        else:
            started = asyncio.Event()

        async def target():
            started.set()
            return True

        executor = self._make_executor(min_interval=0.5, target=target)
        executor.open()
        if _IS_SYNC:
            started.wait(timeout=2)
        else:
            assert isinstance(started, asyncio.Event)
            await asyncio.wait_for(started.wait(), timeout=2)

        close_error: BaseException | None = None

        def close_off_loop():
            nonlocal close_error
            try:
                executor.close()
            except BaseException as exc:
                close_error = exc

        real_task: Any = None
        mock_task: Any = None
        if not _IS_SYNC:
            # Cancel a mock off the loop: cancelling the real task from
            # another thread is not thread-safe under asyncio debug mode.
            assert executor._task is not None
            real_task = executor._task
            mock_task = mock.MagicMock()
            mock_task.cancelling.return_value = 0
            executor._task = mock_task
        try:
            thread = threading.Thread(target=close_off_loop)
            thread.start()
            if _IS_SYNC:
                thread.join(timeout=2)
            else:
                # Do not block the event loop while joining the thread.
                await asyncio.to_thread(thread.join, 2)
        finally:
            if not _IS_SYNC:
                executor._task = real_task
        self.assertIsNone(close_error, "close() raised from a thread without a running event loop")
        if not _IS_SYNC:
            assert mock_task is not None and real_task is not None
            mock_task.cancel.assert_called_once()
            # Cancel the real executor on the event loop thread.
            real_task.cancel()
        await executor.join(timeout=2)
        self.assertTrue(executor._stopped)
        if not _IS_SYNC:
            self.assertTrue(real_task.cancelled())

    async def test_target_exception_stops_executor(self):
        call_count = 0

        async def target():
            nonlocal call_count
            call_count += 1
            raise RuntimeError("error")

        executor = self._make_executor(target=target)

        if _IS_SYNC:
            # The exception re-raises on the executor's background thread,
            # which would otherwise trigger threading.excepthook and print a
            # noisy traceback. Swap it for a no-op for the duration of the test.
            original_excepthook = threading.excepthook
            threading.excepthook = lambda args: None
            self.addCleanup(setattr, threading, "excepthook", original_excepthook)

        executor.open()
        await executor.join(timeout=2)
        if not _IS_SYNC and executor._task is not None and executor._task.done():
            # Retrieve the exception to avoid "Task exception was never
            # retrieved" warnings when the task is garbage collected.
            executor._task.exception()
        self.assertEqual(call_count, 1, "target should stop after raising")

        # Re-opening after an exception restarts the executor. For the threaded
        # PeriodicExecutor this also exercises the _thread_will_exit join path
        # in open().
        executor.open()
        await executor.join(timeout=2)
        if not _IS_SYNC and executor._task is not None and executor._task.done():
            executor._task.exception()
        self.assertEqual(call_count, 2, "executor should run again after re-open")

    async def test_open_non_daemon_thread(self):
        # Subinterpreters disallow daemon threads; PeriodicExecutor.open()
        # must fall back to starting the monitor thread as a non-daemon thread.
        from pymongo.periodic_executor import PeriodicExecutor

        def set_daemon(self, value):
            raise RuntimeError("daemon threads are disallowed in subinterpreters")

        daemon = threading.Thread.daemon
        executor = PeriodicExecutor(
            interval=30.0, min_interval=0.01, target=lambda: True, name="non-daemon"
        )
        self.addCleanup(executor.join, 2)
        self.addCleanup(executor.close)
        with mock.patch.object(threading.Thread, "daemon", property(daemon.fget, set_daemon)):
            executor.open()
            thread = executor._thread
            assert thread is not None
            self.assertFalse(thread.daemon, "thread must not be a daemon thread")

    async def test_subinterpreter_shutdown(self):
        if _interpreters is None:
            self.skipTest("concurrent.interpreters requires Python 3.14+")
            return

        root = _PYMONGO_ROOT
        # The async executor's open() starts a task, which requires a running
        # event loop; synchro translates the rest of the block for the sync suite.
        # Windows proactor loops cannot start in subinterpreters (set_wakeup_fd
        # is main-interpreter only), so use a selector loop there.
        run_stmt = (
            "main()"
            if _IS_SYNC
            else "asyncio.run(main(), loop_factory="
            'asyncio.SelectorEventLoop if sys.platform == "win32" else None)'
        )
        # The sync monitor signals its thread through the event; the async
        # monitor yields to its loop instead. Synchro drops the async yield.
        wait_stmt = "assert started.wait(10)" if _IS_SYNC else ""
        code = textwrap.dedent(
            f"""
            import asyncio
            import sys
            import threading
            sys.path.insert(0, {root!r})
            from pymongo.periodic_executor import AsyncPeriodicExecutor

            started = threading.Event()

            async def target():
                started.set()
                return True

            async def main():
                executor = AsyncPeriodicExecutor(
                    interval=30.0, min_interval=0.05, target=target, name="subinterp"
                )
                executor.open()
                {wait_stmt}
                await asyncio.sleep(0)

            {run_stmt}
            """
        )
        interp = _interpreters.create()
        try:
            interp.exec(code)
        finally:
            # Destroying the subinterpreter must not crash or hang.
            interp.close()


if __name__ == "__main__":
    unittest.main()
