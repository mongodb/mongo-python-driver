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

"""Async functional tests for the native Rust-FFI stack (PYTHON-6301).

Mirrors test_native_ffi_sync.py with NativeAsyncMongoClient and
IsolatedAsyncioTestCase. Hand-written (no test/asynchronous/ mirror) so
``just synchro`` ignores them. Skips unless libmongodb is available.
"""

from __future__ import annotations

import unittest

from bson import ObjectId
from pymongo.errors import BulkWriteError
from pymongo.native_bindings import (
    NativeAsyncMongoClient,
    UnsupportedOperationError,
    is_available,
)
from pymongo.operations import (
    DeleteOne,
    InsertOne,
    ReplaceOne,
    UpdateOne,
)

HOST, PORT = "localhost", 27017


@unittest.skipIf(not is_available(), "libmongodb not available")
class TestNativeFFIAsyncLifecycle(unittest.IsolatedAsyncioTestCase):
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


@unittest.skipIf(not is_available(), "libmongodb not available")
class TestNativeFFIAsyncCRUD(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = NativeAsyncMongoClient(HOST, PORT)
        self.db = self.client["test_native_ffi_async"]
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


@unittest.skipIf(not is_available(), "libmongodb not available")
class TestNativeFFIAsyncCursors(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = NativeAsyncMongoClient(HOST, PORT)
        self.db = self.client["test_native_ffi_async"]
        self.coll = self.db["cursors"]
        await self.db.drop()

    async def asyncTearDown(self):
        await self.client.close()

    async def test_multi_batch_iteration(self):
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
        await cursor.close()

    async def test_to_list(self):
        await self.coll.insert_many([{"x": i} for i in range(5)])
        self.assertEqual(len(await self.coll.find().to_list()), 5)


@unittest.skipIf(not is_available(), "libmongodb not available")
class TestNativeFFIAsyncSessions(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = NativeAsyncMongoClient(HOST, PORT)
        result = await self.client["admin"].command("hello")
        if not result.get("setName"):
            await self.client.close()
            raise unittest.SkipTest("Requires a replica set")
        self.db = self.client["test_native_ffi_async"]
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


if __name__ == "__main__":
    unittest.main()
