# Copyright 2025-present MongoDB, Inc.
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

"""Test that async cancellation performed by users clean up resources correctly."""

from __future__ import annotations

import asyncio
import socket
import sys
import time
import unittest
from unittest.mock import patch

from pymongo.asynchronous.pool import PoolOptions
from pymongo.pool_shared import _async_create_connection
from test.asynchronous.utils import async_get_pool
from test.utils_shared import OvertCommandListener, delay, one

sys.path[0:0] = [""]

from test.asynchronous import (
    AsyncIntegrationTest,
    AsyncPyMongoTestCase,
    async_client_context,
    connected,
)


class TestAsyncCancellation(AsyncIntegrationTest):
    async def test_async_cancellation_closes_connection(self):
        pool = await async_get_pool(self.client)
        await self.client.db.coll.insert_one({"x": 1})
        self.addAsyncCleanup(self.client.db.coll.delete_many, {})

        conn = one(pool.conns)

        async def task():
            await self.client.db.coll.find_one({"$where": delay(0.2)})

        task = asyncio.create_task(task())

        await asyncio.sleep(0.1)

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertTrue(conn.closed)

    @async_client_context.require_transactions
    async def test_async_cancellation_aborts_transaction(self):
        await self.client.db.coll.insert_one({"x": 1})
        self.addAsyncCleanup(self.client.db.coll.delete_many, {})

        session = self.client.start_session()

        async def callback(session):
            await self.client.db.coll.find_one({"$where": delay(0.2)}, session=session)

        async def task():
            await session.with_transaction(callback)

        task = asyncio.create_task(task())

        await asyncio.sleep(0.1)

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertFalse(session.in_transaction)

    @async_client_context.require_failCommand_blockConnection
    async def test_async_cancellation_closes_cursor(self):
        await self.client.db.coll.insert_many([{"x": 1}, {"x": 2}])
        self.addAsyncCleanup(self.client.db.coll.delete_many, {})

        cursor = self.client.db.coll.find({}, batch_size=1)
        await cursor.next()

        # Make sure getMore commands block
        fail_command = {
            "configureFailPoint": "failCommand",
            "mode": "alwaysOn",
            "data": {"failCommands": ["getMore"], "blockConnection": True, "blockTimeMS": 200},
        }

        async def task():
            async with self.fail_point(fail_command):
                await cursor.next()

        task = asyncio.create_task(task())

        await asyncio.sleep(0.1)

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertTrue(cursor._killed)

    @async_client_context.require_failCommand_blockConnection
    async def test_async_cancellation_publishes_command_failed_event(self):
        # PYTHON-6187: a cancelled command must still get its
        # CommandFailedEvent, per the Command Logging and Monitoring spec.
        listener = OvertCommandListener()
        client = await self.async_single_client(event_listeners=[listener])
        await self.client.db.coll.insert_one({"x": 1})
        self.addAsyncCleanup(self.client.db.coll.delete_many, {})

        # Make sure the find blocks.
        fail_command = {
            "configureFailPoint": "failCommand",
            "mode": "alwaysOn",
            "data": {"failCommands": ["find"], "blockConnection": True, "blockTimeMS": 1000},
        }

        def find_started() -> bool:
            return any(e.command_name == "find" for e in listener.started_events)

        async def await_find_started() -> None:
            deadline = time.monotonic() + 10
            while not find_started():
                if time.monotonic() > deadline:
                    self.fail("the find command never started")
                await asyncio.sleep(0.01)

        # Configure the failpoint before the task so the find blocks as soon
        # as it starts.
        async with self.fail_point(fail_command):
            task = asyncio.create_task(client.db.coll.find_one({}))
            try:
                # A fixed sleep cannot confirm the find started, the task
                # first has to connect its client.
                await await_find_started()
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

        started = [e for e in listener.started_events if e.command_name == "find"]
        failed = [e for e in listener.failed_events if e.command_name == "find"]
        self.assertEqual(len(started), 1)
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0].request_id, started[0].request_id)
        self.assertEqual(failed[0].failure["errtype"], "CancelledError")
        self.assertIn("CancelledError", failed[0].failure["errmsg"])

    @async_client_context.require_change_streams
    @async_client_context.require_failCommand_blockConnection
    async def test_async_cancellation_closes_change_stream(self):
        self.addAsyncCleanup(self.client.db.coll.delete_many, {})
        change_stream = await self.client.db.coll.watch(batch_size=2)
        event = asyncio.Event()

        # Make sure getMore commands block
        fail_command = {
            "configureFailPoint": "failCommand",
            "mode": "alwaysOn",
            "data": {"failCommands": ["getMore"], "blockConnection": True, "blockTimeMS": 200},
        }

        async def task():
            async with self.fail_point(fail_command):
                await self.client.db.coll.insert_many([{"x": 1}, {"x": 2}])
                event.set()
                await change_stream.next()

        task = asyncio.create_task(task())

        await event.wait()

        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertTrue(change_stream._closed)


class TestConnectCancellation(AsyncPyMongoTestCase):
    async def _assert_socket_closed_on_cancel(self, address):
        socks = []
        started = asyncio.Event()

        async def hang(sock, address):
            socks.append(sock)
            started.set()
            await asyncio.Event().wait()

        loop = asyncio.get_running_loop()
        options = PoolOptions(connect_timeout=30)
        with patch.object(loop, "sock_connect", hang):
            task = asyncio.ensure_future(_async_create_connection(address, options))
            await started.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertGreaterEqual(len(socks), 1)
        for sock in socks:
            self.assertEqual(sock.fileno(), -1)

    async def test_tcp_socket_closed_when_connect_cancelled(self):
        await self._assert_socket_closed_on_cancel(("127.0.0.1", 27017))

    @unittest.skipUnless(hasattr(socket, "AF_UNIX"), "requires UNIX sockets")
    async def test_unix_socket_closed_when_connect_cancelled(self):
        await self._assert_socket_closed_on_cancel(("/tmp/mongodb-27017.sock", None))
