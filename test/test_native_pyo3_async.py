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

"""Async functional tests for the native PyO3 stack (_rdriver, PYTHON-6314).

Mirrors test_native_pyo3_sync.py with NativeAsyncMongoClient and
IsolatedAsyncioTestCase. Hand-written (no test/asynchronous/ mirror) so
``just synchro`` ignores them. Skips unless _rdriver is built.
"""

from __future__ import annotations

import unittest
import uuid

import _rbson

from bson import CodecOptions, ObjectId
from pymongo.errors import BulkWriteError, DuplicateKeyError
from pymongo.native_bindings import (
    NativeAsyncMongoClient,
    UnsupportedOperationError,
    is_available,
)
from pymongo.native_bindings.sync_client import _encode_bulk_models
from pymongo.operations import (
    DeleteOne,
    InsertOne,
    ReplaceOne,
    UpdateOne,
)

HOST, PORT = "localhost", 27017


def _stack_available() -> bool:
    try:
        import _rbson
        import _rdriver
    except ImportError:
        return False
    return is_available()


def _new_counts():
    return dict.fromkeys(("nInserted", "nMatched", "nModified", "nRemoved", "nUpserted"), 0)


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
class TestNativePyO3AsyncLifecycle(unittest.IsolatedAsyncioTestCase):
    async def test_connect_command_close(self):
        client = NativeAsyncMongoClient(HOST, PORT)
        try:
            result = await client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            await client.close()

    async def test_double_close_is_tolerated(self):
        client = NativeAsyncMongoClient(HOST, PORT)
        await client.close()
        await client.close()

    async def test_reopen_after_close(self):
        client = NativeAsyncMongoClient(HOST, PORT)
        self.assertEqual((await client["admin"].command("ping"))["ok"], 1.0)
        await client.close()
        other = NativeAsyncMongoClient(HOST, PORT)
        try:
            self.assertEqual((await other["admin"].command("ping"))["ok"], 1.0)
        finally:
            await other.close()

    async def test_primary_and_address_are_awaitable(self):
        """Primary and address mirror AsyncMongoClient's async property shape.

        The test harness awaits both in its replica-set branch
        (test/asynchronous/__init__.py), so a sync property here breaks
        every test that awaits them with a TypeError.
        """
        client = NativeAsyncMongoClient(HOST, PORT)
        try:
            self.assertEqual(await client.primary, (HOST, PORT))
            self.assertEqual(await client.address, (HOST, PORT))
        finally:
            await client.close()

    async def test_cancel_mid_operation(self):
        """Cancelling an in-flight awaitable aborts it promptly.

        The operation points at a non-routable address, so it can only
        finish via cancellation; the running loop must be reusable
        afterwards.
        """
        import asyncio
        import time

        stuck = NativeAsyncMongoClient("10.255.255.1", 27017, serverSelectionTimeoutMS=60000)
        good = NativeAsyncMongoClient(HOST, PORT)
        try:
            task = asyncio.create_task(stuck["admin"].command("ping"))
            await asyncio.sleep(0.2)  # let the task reach the driver op
            start = time.monotonic()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertLess(time.monotonic() - start, 5.0)
            result = await good["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            await stuck.close()
            await good.close()


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
class TestNativePyO3AsyncCRUD(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = NativeAsyncMongoClient(HOST, PORT)
        self.db = self.client["test_native_pyo3_async"]
        self.coll = self.db["crud"]
        await self.db.drop()

    async def asyncTearDown(self):
        await self.client.close()

    async def test_insert_one(self):
        result = await self.coll.insert_one({"x": 1})
        self.assertIsInstance(result.inserted_id, ObjectId)
        self.assertTrue(result.acknowledged)

    async def test_insert_many(self):
        result = await self.coll.insert_many([{"x": 1}, {"x": 2}, {"x": 3}])
        self.assertEqual(len(result.inserted_ids), 3)
        self.assertTrue(result.acknowledged)

    async def test_find_one(self):
        await self.coll.insert_one({"name": "Alice", "age": 30})
        doc = await self.coll.find_one({"name": "Alice"})
        self.assertEqual(doc["name"], "Alice")
        self.assertEqual(doc["age"], 30)

    async def test_find_one_not_found(self):
        self.assertIsNone(await self.coll.find_one({"name": "NonExistent"}))

    async def test_find_with_filter(self):
        await self.coll.insert_many([{"x": 1}, {"x": 2}, {"x": 3}])
        docs = await self.coll.find({"x": {"$gt": 1}}).to_list()
        self.assertEqual(len(docs), 2)

    async def test_find_with_projection(self):
        await self.coll.insert_one({"x": 1, "y": 2, "z": 3})
        doc = await self.coll.find_one(projection={"x": 1, "_id": 0})
        self.assertEqual(doc, {"x": 1})

    async def test_find_with_sort_limit_skip(self):
        await self.coll.insert_many([{"x": i} for i in range(10)])
        docs = await self.coll.find(sort=[("x", -1)], limit=3, skip=1).to_list()
        self.assertEqual([d["x"] for d in docs], [8, 7, 6])

    async def test_update_one(self):
        await self.coll.insert_many([{"x": 1}, {"x": 2}])
        result = await self.coll.update_one({"x": 1}, {"$set": {"y": 10}})
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(result.modified_count, 1)
        self.assertEqual((await self.coll.find_one({"x": 1}))["y"], 10)

    async def test_update_many(self):
        await self.coll.insert_many([{"x": 1}, {"x": 1}])
        result = await self.coll.update_many({"x": 1}, {"$set": {"y": 5}})
        self.assertEqual(result.matched_count, 2)
        self.assertEqual(result.modified_count, 2)

    async def test_update_one_upsert(self):
        result = await self.coll.update_one({"x": 99}, {"$set": {"y": 1}}, upsert=True)
        self.assertIsNotNone(result.upserted_id)
        self.assertIsNotNone(await self.coll.find_one({"x": 99}))

    async def test_update_pipeline(self):
        await self.coll.insert_many([{"x": 1}, {"x": 2}])
        result = await self.coll.update_many(
            {}, [{"$set": {"a": 1}}, {"$addFields": {"n": {"$add": ["$x", 10]}}}]
        )
        self.assertEqual(result.matched_count, 2)
        docs = sorted((d["a"], d["n"]) for d in await self.coll.find().to_list())
        self.assertEqual(docs, [(1, 11), (1, 12)])

    async def test_update_pipeline_single_stage(self):
        await self.coll.insert_many([{"x": 1}])
        result = await self.coll.update_many({}, [{"$set": {"a": 1}}])
        self.assertEqual(result.matched_count, 1)
        self.assertEqual((await self.coll.find_one({}))["a"], 1)

    async def test_replace_one(self):
        await self.coll.insert_one({"x": 1, "keep": False})
        doc_id = (await self.coll.find_one({"x": 1}))["_id"]
        result = await self.coll.replace_one({"x": 1}, {"x": 2, "keep": True})
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(result.modified_count, 1)
        self.assertEqual(
            await self.coll.find_one({"_id": doc_id}),
            {"_id": doc_id, "x": 2, "keep": True},
        )

    async def test_delete_one(self):
        await self.coll.insert_many([{"x": 1}, {"x": 2}])
        result = await self.coll.delete_one({"x": 1})
        self.assertEqual(result.deleted_count, 1)
        self.assertEqual(len(await self.coll.find().to_list()), 1)

    async def test_delete_many(self):
        await self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        result = await self.coll.delete_many({"x": 1})
        self.assertEqual(result.deleted_count, 2)
        self.assertEqual(len(await self.coll.find().to_list()), 1)

    async def test_bulk_write(self):
        result = await self.coll.bulk_write(
            [
                InsertOne({"_id": 1, "x": 1}),
                InsertOne({"_id": 2, "x": 2}),
                UpdateOne({"x": 1}, {"$set": {"y": 1}}),
                DeleteOne({"x": 2}),
            ]
        )
        self.assertEqual(result.bulk_api_result["nInserted"], 2)
        self.assertEqual(result.bulk_api_result["nMatched"], 1)
        self.assertEqual(result.bulk_api_result["nRemoved"], 1)
        self.assertEqual(len(await self.coll.find().to_list()), 1)

    async def test_bulk_write_unsupported_op(self):
        with self.assertRaises(UnsupportedOperationError):
            await self.coll.bulk_write([object()])

    async def test_client_bulk_write_requires_namespace(self):
        with self.assertRaises(UnsupportedOperationError):
            await self.client.bulk_write([InsertOne({"x": 1})])

    async def test_duplicate_key_insert_one_raises_duplicate_key_error(self):
        await self.coll.insert_one({"_id": 1})
        with self.assertRaises(DuplicateKeyError):
            await self.coll.insert_one({"_id": 1})

    async def test_duplicate_key_insert_many_raises_bulk_write_error(self):
        """Duplicate-key write errors must surface with their details."""
        await self.coll.insert_one({"_id": 1})
        with self.assertRaises(BulkWriteError) as ctx:
            await self.coll.insert_many([{"_id": 1}])
        write_errors = ctx.exception.details["writeErrors"]
        self.assertEqual(len(write_errors), 1)
        self.assertEqual(write_errors[0]["index"], 0)
        self.assertEqual(write_errors[0]["code"], 11000)

    async def test_count_documents(self):
        await self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        self.assertEqual(await self.coll.count_documents({"x": 1}), 2)

    async def test_distinct(self):
        await self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        self.assertEqual(sorted(await self.coll.distinct("x")), [1, 2])

    async def test_aggregate(self):
        await self.coll.insert_many([{"x": i} for i in range(10)])
        docs = await self.coll.aggregate([{"$match": {"x": {"$gte": 8}}}]).to_list()
        self.assertEqual([d["x"] for d in docs], [8, 9])


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
class TestNativePyO3AsyncCursors(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = NativeAsyncMongoClient(HOST, PORT)
        self.db = self.client["test_native_pyo3_async"]
        self.coll = self.db["cursors"]
        await self.db.drop()

    async def asyncTearDown(self):
        await self.client.close()

    async def test_multi_batch_iteration(self):
        """Cursors must cross at least one getMore boundary."""
        await self.coll.insert_many([{"i": i} for i in range(250)])
        cursor = self.coll.find(batch_size=10)
        count = 0
        async for _ in cursor:
            count += 1
        self.assertEqual(count, 250)

    async def test_cursor_close_mid_iteration(self):
        await self.coll.insert_many([{"i": i} for i in range(250)])
        cursor = self.coll.find(batch_size=10)
        count = 0
        async for _ in cursor:
            count += 1
            if count == 15:
                await cursor.close()
                break
        self.assertEqual(count, 15)
        await cursor.close()  # double close is tolerated

    async def test_to_list(self):
        await self.coll.insert_many([{"x": i} for i in range(5)])
        self.assertEqual(len(await self.coll.find().to_list()), 5)

    async def test_large_multi_batch_iteration(self):
        """10k small documents must stream through many getMores."""
        await self.coll.insert_many([{"i": i, "u": str(uuid.uuid4())} for i in range(10_000)])
        count = 0
        async for _ in self.coll.find():
            count += 1
        self.assertEqual(count, 10_000)


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
class TestNativePyO3AsyncSessions(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = NativeAsyncMongoClient(HOST, PORT)
        result = await self.client["admin"].command("hello")
        if not result.get("setName"):
            await self.client.close()
            raise unittest.SkipTest("Requires a replica set")
        self.db = self.client["test_native_pyo3_async"]
        self.coll = self.db["sessions"]
        await self.db.drop()

    async def asyncTearDown(self):
        await self.client.close()

    async def test_session_scoped_operations(self):
        async with self.client.start_session() as session:
            await self.coll.insert_one({"x": 1}, session=session)
            await self.coll.insert_one({"x": 2}, session=session)
            docs = await self.coll.find(session=session).to_list()
            self.assertEqual(len(docs), 2)
            self.assertEqual(await self.coll.count_documents({}, session=session), 2)

    async def test_transaction_commit(self):
        async with self.client.start_session() as session:
            await session.start_transaction()
            await self.coll.insert_one({"name": "Alice"}, session=session)
            await self.coll.insert_one({"name": "Bob"}, session=session)
            self.assertIsNotNone(await self.coll.find_one({"name": "Alice"}, session=session))
            await session.commit_transaction()
        docs = await self.coll.find().to_list()
        self.assertEqual(len(docs), 2)

    async def test_transaction_abort(self):
        await self.coll.insert_one({"name": "Initial"})
        async with self.client.start_session() as session:
            await session.start_transaction()
            await self.coll.insert_one({"name": "WillBeAborted"}, session=session)
            docs = await self.coll.find(session=session).to_list()
            self.assertEqual(len(docs), 2)
            await session.abort_transaction()
        docs = await self.coll.find().to_list()
        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0]["name"], "Initial")

    async def test_with_transaction(self):
        await self.coll.insert_one({"name": "Seed"})
        async with self.client.start_session() as session:

            async def callback(sess):
                await self.coll.insert_one({"name": "TxInsert"}, session=sess)
                return "done"

            result = await session.with_transaction(callback)
        self.assertEqual(result, "done")
        names = [d["name"] for d in await self.coll.find().to_list()]
        self.assertEqual(names, ["Seed", "TxInsert"])

    async def test_with_transaction_abort_on_error(self):
        await self.coll.insert_one({"name": "Seed"})

        class Boom(Exception):
            pass

        async with self.client.start_session() as session:

            async def callback(sess):
                await self.coll.insert_one({"name": "Boom"}, session=sess)
                raise Boom

            with self.assertRaises(Boom):
                await session.with_transaction(callback)

            # The session must be reusable: the transaction was aborted.
            async def callback2(sess):
                await self.coll.insert_one({"name": "After"}, session=sess)
                return "ok"

            self.assertEqual(await session.with_transaction(callback2), "ok")
        names = [d["name"] for d in await self.coll.find().to_list()]
        self.assertEqual(names, ["Seed", "After"])


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
class TestBulkModelEncodingAsync(unittest.IsolatedAsyncioTestCase):
    """Unit tests for the async bulk_write's model encoding — no server."""

    def test_models_carry_their_namespaces(self):
        op = InsertOne({"x": 1}, namespace="db.coll")
        stream = _encode_bulk_models([op], default_namespace=None, codec_options=CodecOptions())
        models = _rbson._decode_all(stream, CodecOptions())
        self.assertEqual(models[0]["ns"], "db.coll")
        self.assertEqual(models[0]["type"], "insert")

    def test_unsupported_model_rejected(self):
        with self.assertRaises(UnsupportedOperationError):
            _encode_bulk_models([object()], default_namespace=None, codec_options=CodecOptions())


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
class TestNativePyO3AsyncCommandMonitoring(unittest.IsolatedAsyncioTestCase):
    """The command-monitoring bridge (pymongo/native_bindings/_events.py)."""

    async def test_events_fire_and_pair(self):
        import pymongo.monitoring as mon

        events = []

        class Listener(mon.CommandListener):
            def started(self, event):
                events.append(("started", event))

            def succeeded(self, event):
                events.append(("succeeded", event))

            def failed(self, event):
                events.append(("failed", event))

        client = NativeAsyncMongoClient(HOST, PORT, event_listeners=[Listener()])
        try:
            result = await client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            await client.close()
        kinds = [kind for kind, _ in events]
        self.assertIn("started", kinds)
        self.assertIn("succeeded", kinds)
        self.assertEqual(kinds.count("failed"), 0)
        started = next(e for kind, e in events if kind == "started")
        succeeded = next(e for kind, e in events if kind == "succeeded")
        self.assertEqual(started.command_name, "ping")
        self.assertEqual(started.request_id, succeeded.request_id)
        self.assertEqual(started.command["ping"], 1)
        self.assertEqual(started.command["$db"], "admin")
        self.assertIsInstance(started.connection_id, tuple)

    async def test_listener_exception_is_swallowed(self):
        import pymongo.monitoring as mon

        good = []

        class Bad(mon.CommandListener):
            def started(self, event):
                raise RuntimeError("a broken listener must not break ops")

            def succeeded(self, event):
                pass

            def failed(self, event):
                pass

        class Good(mon.CommandListener):
            def started(self, event):
                good.append(event)

            def succeeded(self, event):
                good.append(event)

            def failed(self, event):
                pass

        client = NativeAsyncMongoClient(HOST, PORT, event_listeners=[Bad(), Good()])
        try:
            result = await client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            await client.close()
        self.assertGreater(len(good), 0)
