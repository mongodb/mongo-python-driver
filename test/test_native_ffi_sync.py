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

"""Functional tests for the native Rust-FFI stack (PYTHON-6301).

Covers the spike's DoD surface against a replica set: client lifecycle,
CRUD, sessions, transactions, and cursors, for the synchronous client.
These tests are hand-written (not mirrored under test/asynchronous/) so
``just synchro`` ignores them. They skip unless libmongodb is available.
"""

from __future__ import annotations

import unittest

from bson import ObjectId
from pymongo.errors import BulkWriteError
from pymongo.native_bindings import (
    NativeSyncMongoClient,
    NativeSyncSession,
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


def _replica_set(client):
    result = client["admin"].command("hello")
    return bool(result.get("setName"))


class TestNativeFFISyncLifecycle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not is_available():
            raise unittest.SkipTest("libmongodb not available")

    def test_connect_command_close(self):
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            result = client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            client.close()

    def test_double_close_is_tolerated(self):
        client = NativeSyncMongoClient(HOST, PORT)
        client.close()
        client.close()

    def test_reopen_after_close(self):
        client = NativeSyncMongoClient(HOST, PORT)
        self.assertEqual(client["admin"].command("ping")["ok"], 1.0)
        client.close()
        other = NativeSyncMongoClient(HOST, PORT)
        try:
            self.assertEqual(other["admin"].command("ping")["ok"], 1.0)
        finally:
            other.close()


class TestNativeFFISyncCRUD(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not is_available():
            raise unittest.SkipTest("libmongodb not available")
        cls.client = NativeSyncMongoClient(HOST, PORT)
        cls.db = cls.client["test_native_ffi"]
        cls.coll = cls.db["crud"]

    @classmethod
    def tearDownClass(cls):
        cls.db.drop()
        cls.client.close()

    def setUp(self):
        self.coll.drop()

    # -- inserts ---------------------------------------------------------

    def test_insert_one(self):
        result = self.coll.insert_one({"x": 1})
        self.assertIsInstance(result.inserted_id, ObjectId)
        self.assertTrue(result.acknowledged)

    def test_insert_one_with_id(self):
        doc_id = ObjectId()
        result = self.coll.insert_one({"_id": doc_id, "x": 1})
        self.assertEqual(result.inserted_id, doc_id)

    def test_insert_many(self):
        result = self.coll.insert_many([{"x": 1}, {"x": 2}, {"x": 3}])
        self.assertEqual(len(result.inserted_ids), 3)
        self.assertTrue(result.acknowledged)

    # -- queries ----------------------------------------------------------

    def test_find_one(self):
        self.coll.insert_one({"name": "Alice", "age": 30})
        doc = self.coll.find_one({"name": "Alice"})
        self.assertEqual(doc["name"], "Alice")
        self.assertEqual(doc["age"], 30)

    def test_find_one_not_found(self):
        self.assertIsNone(self.coll.find_one({"name": "NonExistent"}))

    def test_find_with_filter(self):
        self.coll.insert_many([{"x": 1}, {"x": 2}, {"x": 3}])
        docs = list(self.coll.find({"x": {"$gt": 1}}))
        self.assertEqual(len(docs), 2)

    def test_find_with_projection(self):
        self.coll.insert_one({"x": 1, "y": 2, "z": 3})
        doc = self.coll.find_one(projection={"x": 1, "_id": 0})
        self.assertEqual(doc, {"x": 1})

    def test_find_with_limit_and_skip(self):
        self.coll.insert_many([{"x": i} for i in range(10)])
        self.assertEqual(len(list(self.coll.find(limit=3))), 3)
        self.assertEqual(len(list(self.coll.find(skip=7))), 3)

    def test_find_with_sort(self):
        self.coll.insert_many([{"x": 3}, {"x": 1}, {"x": 2}])
        docs = list(self.coll.find(sort=[("x", 1)]))
        self.assertEqual([d["x"] for d in docs], [1, 2, 3])

    # -- updates and deletes ----------------------------------------------

    def test_update_one(self):
        self.coll.insert_many([{"x": 1}, {"x": 2}])
        result = self.coll.update_one({"x": 1}, {"$set": {"y": 10}})
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(result.modified_count, 1)
        self.assertEqual(self.coll.find_one({"x": 1})["y"], 10)

    def test_update_many(self):
        self.coll.insert_many([{"x": 1}, {"x": 1}])
        result = self.coll.update_many({"x": 1}, {"$set": {"y": 5}})
        self.assertEqual(result.matched_count, 2)
        self.assertEqual(result.modified_count, 2)

    def test_update_one_upsert(self):
        result = self.coll.update_one({"x": 99}, {"$set": {"y": 1}}, upsert=True)
        self.assertIsNotNone(result.upserted_id)
        self.assertIsNotNone(self.coll.find_one({"x": 99}))

    def test_replace_one(self):
        self.coll.insert_one({"x": 1, "keep": False})
        doc_id = self.coll.find_one({"x": 1})["_id"]
        result = self.coll.replace_one({"x": 1}, {"x": 2, "keep": True})
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(result.modified_count, 1)
        doc = self.coll.find_one({"_id": doc_id})
        self.assertEqual(doc, {"_id": doc_id, "x": 2, "keep": True})

    def test_delete_one(self):
        self.coll.insert_many([{"x": 1}, {"x": 2}])
        result = self.coll.delete_one({"x": 1})
        self.assertEqual(result.deleted_count, 1)
        self.assertEqual(len(list(self.coll.find())), 1)

    def test_delete_many(self):
        self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        result = self.coll.delete_many({"x": 1})
        self.assertEqual(result.deleted_count, 2)
        self.assertEqual(len(list(self.coll.find())), 1)

    def test_bulk_write(self):
        result = self.coll.bulk_write(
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
        self.assertEqual(len(list(self.coll.find())), 1)

    def test_bulk_write_unsupported_op(self):
        with self.assertRaises(UnsupportedOperationError):
            self.coll.bulk_write([object()])

    def test_client_bulk_write_requires_namespace(self):
        with self.assertRaises(UnsupportedOperationError):
            self.client.bulk_write([InsertOne({"x": 1})])

    def test_duplicate_key_insert_many_raises_bulk_write_error(self):
        """Duplicate-key write errors must surface with their details."""
        self.coll.insert_one({"_id": 1})
        with self.assertRaises(BulkWriteError) as ctx:
            self.coll.insert_many([{"_id": 1}])
        write_errors = ctx.exception.details["writeErrors"]
        self.assertEqual(len(write_errors), 1)
        self.assertEqual(write_errors[0]["index"], 0)
        self.assertEqual(write_errors[0]["code"], 11000)

    # -- aggregation and counts -------------------------------------------

    def test_count_documents(self):
        self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        self.assertEqual(self.coll.count_documents({"x": 1}), 2)

    def test_distinct(self):
        self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        self.assertEqual(sorted(self.coll.distinct("x")), [1, 2])

    def test_aggregate(self):
        self.coll.insert_many([{"x": i} for i in range(10)])
        docs = list(self.coll.aggregate([{"$match": {"x": {"$gte": 8}}}]))
        self.assertEqual([d["x"] for d in docs], [8, 9])


class TestNativeFFISyncCursors(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not is_available():
            raise unittest.SkipTest("libmongodb not available")
        cls.client = NativeSyncMongoClient(HOST, PORT)
        cls.db = cls.client["test_native_ffi"]
        cls.coll = cls.db["cursors"]

    @classmethod
    def tearDownClass(cls):
        cls.db.drop()
        cls.client.close()

    def setUp(self):
        self.coll.drop()

    def test_multi_batch_iteration(self):
        """Cursors must cross at least one getMore boundary."""
        self.coll.insert_many([{"i": i} for i in range(250)])
        cursor = self.coll.find(batch_size=10)
        count = 0
        for _ in cursor:
            count += 1
        self.assertEqual(count, 250)

    def test_cursor_close_mid_iteration(self):
        self.coll.insert_many([{"i": i} for i in range(250)])
        cursor = self.coll.find(batch_size=10)
        count = 0
        for _ in cursor:
            count += 1
            if count == 15:
                cursor.close()
                break
        self.assertEqual(count, 15)
        cursor.close()  # double close is tolerated

    def test_to_list(self):
        self.coll.insert_many([{"x": i} for i in range(5)])
        self.assertEqual(len(self.coll.find().to_list()), 5)


class TestNativeFFISyncSessions(unittest.TestCase):
    """Sessions and transactions need a replica set."""

    @classmethod
    def setUpClass(cls):
        if not is_available():
            raise unittest.SkipTest("libmongodb not available")
        cls.client = NativeSyncMongoClient(HOST, PORT)
        if not _replica_set(cls.client):
            cls.client.close()
            raise unittest.SkipTest("Requires a replica set")
        cls.db = cls.client["test_native_ffi"]
        cls.coll = cls.db["sessions"]

    @classmethod
    def tearDownClass(cls):
        cls.db.drop()
        cls.client.close()

    def setUp(self):
        self.coll.drop()

    def test_session_scoped_operations(self):
        with self.client.start_session() as session:
            self.assertIsInstance(session, NativeSyncSession)
            self.coll.insert_one({"x": 1}, session=session)
            self.coll.insert_one({"x": 2}, session=session)
            docs = list(self.coll.find(session=session))
            self.assertEqual(len(docs), 2)
            self.assertEqual(self.coll.count_documents({}, session=session), 2)

    def test_session_end(self):
        session = self.client.start_session()
        session.end_session()
        # A session used after ending is a driver error; just ending twice
        # must not crash.
        session.end_session()

    def test_transaction_commit(self):
        with self.client.start_session() as session:
            session.start_transaction()
            self.coll.insert_one({"name": "Alice"}, session=session)
            self.coll.insert_one({"name": "Bob"}, session=session)
            self.assertIsNotNone(self.coll.find_one({"name": "Alice"}, session=session))
            session.commit_transaction()
        docs = list(self.coll.find())
        self.assertEqual(len(docs), 2)

    def test_transaction_abort(self):
        self.coll.insert_one({"name": "Initial"})
        with self.client.start_session() as session:
            session.start_transaction()
            self.coll.insert_one({"name": "WillBeAborted"}, session=session)
            docs = list(self.coll.find(session=session))
            self.assertEqual(len(docs), 2)
            session.abort_transaction()
        docs = list(self.coll.find())
        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0]["name"], "Initial")


if __name__ == "__main__":
    unittest.main()
