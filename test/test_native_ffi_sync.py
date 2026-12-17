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
from pymongo.operations import (
    DeleteOne,
    InsertOne,
    ReplaceOne,
    UpdateOne,
)

try:
    from pymongo.native_bindings import (
        NativeSyncMongoClient,
        NativeSyncSession,
        UnsupportedOperationError,
        is_available,
    )
    from pymongo.native_bindings.sync_client import _bulk_write

    _NATIVE_IMPORTS = True
except ImportError:
    # cffi is not installed: the native_bindings package cannot load.
    # The whole file must still IMPORT so the default suite (no cffi,
    # no libmongodb) collects it and skips.
    _NATIVE_IMPORTS = False

HOST, PORT = "localhost", 27017


def _stack_available() -> bool:
    if not _NATIVE_IMPORTS:
        return False
    return is_available()


def _skip_without_native_stack():
    if not _stack_available():
        raise unittest.SkipTest("libmongodb not available")


def _new_counts():
    return dict.fromkeys(("nInserted", "nMatched", "nModified", "nRemoved", "nUpserted"), 0)


def _replica_set(client):
    result = client["admin"].command("hello")
    return bool(result.get("setName"))


class TestNativeFFICommandMonitoring(unittest.TestCase):
    """The FFI's MongoCommandEventHandler dispatches to the client's CommandListeners.

    PYTHON-6301 command monitoring prototype.
    """

    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()

    def test_events_reach_listeners(self):
        counts = dict.fromkeys(("started", "succeeded", "failed"), 0)
        seen = []

        class Listener:
            def command_started(self, event):
                counts["started"] += 1
                seen.append(event)

            def command_succeeded(self, event):
                counts["succeeded"] += 1
                self.assertEqual(event.command_name, seen[-1].command_name)

            def command_failed(self, event):
                counts["failed"] += 1

        client = NativeSyncMongoClient(HOST, PORT, event_listeners=[Listener()])
        try:
            result = client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            client.close()
        # The ping plus the client's own establishment commands.
        self.assertGreaterEqual(counts["started"], 1)
        self.assertGreaterEqual(counts["succeeded"], 1)
        self.assertEqual(counts["failed"], 0)
        started = seen[0]
        self.assertEqual(started.command_name, "ping")
        self.assertEqual(started.database_name, "admin")
        self.assertTrue(started.connection_id)


class TestNativeFFISyncLifecycle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()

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
        _skip_without_native_stack()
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

    def test_bulk_write_insert_only_batches(self):
        """Ordered all-insert collection ops keep the insert_many batching path."""
        result = self.coll.bulk_write([InsertOne({"_id": i}) for i in range(3)])
        self.assertEqual(result.bulk_api_result["nInserted"], 3)
        self.assertEqual(self.coll.count_documents({}), 3)

    def test_bulk_write_unordered(self):
        """Unordered collection-level mixed ops run in one bulkWrite round trip."""
        with self.assertRaises(BulkWriteError) as ctx:
            self.coll.bulk_write(
                [
                    InsertOne({"_id": 1, "x": 1}),
                    InsertOne({"_id": 1, "x": 9}),
                    UpdateOne({"x": 1}, {"$set": {"y": 1}}),
                ],
                ordered=False,
            )
        write_errors = ctx.exception.details["writeErrors"]
        self.assertEqual(write_errors[0]["code"], 11000)
        # Unordered semantics: the non-conflicting ops still applied.
        self.assertEqual(self.coll.find_one({"_id": 1}), {"_id": 1, "x": 1, "y": 1})

    def test_client_bulk_write_requires_namespace(self):
        with self.assertRaises(UnsupportedOperationError):
            self.client.bulk_write([InsertOne({"x": 1})])

    def test_client_bulk_write_mixed_ops(self):
        """Mixed cross-namespace client ops run in one server-side bulkWrite."""
        ns = f"{self.db.name}.crud"
        other_ns = f"{self.db.name}.crud_client_other"
        other = self.db["crud_client_other"]
        result = self.client.bulk_write(
            [
                InsertOne({"_id": 1, "x": 1}, namespace=ns),
                UpdateOne({"_id": 1}, {"$set": {"x": 2}}, namespace=ns),
                ReplaceOne({"_id": 2}, {"_id": 2, "y": 9}, upsert=True, namespace=ns),
                InsertOne({"_id": 1, "z": 1}, namespace=other_ns),
                DeleteOne({"_id": 1}, namespace=other_ns),
            ]
        )
        self.assertTrue(result.acknowledged)
        self.assertEqual(result.inserted_count, 2)
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(result.modified_count, 1)
        self.assertEqual(result.upserted_count, 1)
        self.assertEqual(result.deleted_count, 1)
        self.assertEqual(
            sorted(self.coll.find({}, {"_id": 1, "x": 1, "y": 1}), key=lambda d: d["_id"]),
            [{"_id": 1, "x": 2}, {"_id": 2, "y": 9}],
        )
        self.assertEqual(other.count_documents({}), 0)

    def test_client_bulk_write_unordered(self):
        """Unordered client bulk_write routes through the FFI's ordered=False."""
        ns = f"{self.db.name}.crud"
        result = self.client.bulk_write(
            [
                InsertOne({"_id": 1}, namespace=ns),
                InsertOne({"_id": 2}, namespace=ns),
            ],
            ordered=False,
        )
        self.assertEqual(result.inserted_count, 2)
        self.assertEqual(self.coll.count_documents({}), 2)

    def test_client_bulk_write_insert_only_batches(self):
        """Ordered all-insert client ops batch through insert_many (F12)."""
        ns = f"{self.db.name}.crud"
        other_ns = f"{self.db.name}.crud_client_insert_only"
        other = self.db["crud_client_insert_only"]
        result = self.client.bulk_write(
            [InsertOne({"_id": i}, namespace=ns) for i in range(3)]
            + [InsertOne({"_id": 100}, namespace=other_ns)]
        )
        self.assertTrue(result.acknowledged)
        self.assertEqual(result.inserted_count, 4)
        self.assertEqual(self.coll.count_documents({}), 3)
        self.assertEqual(other.count_documents({}), 1)

    def test_client_bulk_write_duplicate_key(self):
        """The bulkWrite error branch surfaces write errors with their details."""
        ns = f"{self.db.name}.crud"
        self.coll.insert_one({"_id": 1})
        with self.assertRaises(BulkWriteError) as ctx:
            self.client.bulk_write(
                [
                    InsertOne({"_id": 2}, namespace=ns),
                    InsertOne({"_id": 1}, namespace=ns),
                ],
                ordered=False,
            )
        write_errors = ctx.exception.details["writeErrors"]
        self.assertTrue(write_errors)
        self.assertEqual(write_errors[0]["code"], 11000)
        # The successful op still applied (unordered semantics).
        self.assertIsNotNone(self.coll.find_one({"_id": 2}))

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
        _skip_without_native_stack()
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
        _skip_without_native_stack()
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


class _BulkResult:
    """Stand-in for the result objects _apply_bulk_op reads counts from."""

    def __init__(self, matched_count, modified_count, upserted_id):
        self.matched_count = matched_count
        self.modified_count = modified_count
        self.upserted_id = upserted_id


class _BulkStubCollection:
    """Records bulk calls instead of talking to a server.

    Full-name attribute shape matches NativeSyncCollection (the batching
    fan-out reads ``coll.full_name`` for collection-level operations).
    """

    def __init__(self, calls, ns):
        self._calls = calls
        self.full_name = ns

    def insert_many(self, docs, **kwargs):
        self._calls.append(("insert_many", self.full_name, len(docs)))

    def replace_one(self, *args, **kwargs):
        self._calls.append(("replace_one", self.full_name))
        return _BulkResult(1, 1, None)


@unittest.skipIf(not _NATIVE_IMPORTS, "pymongo.native_bindings unavailable (cffi not installed)")
class TestBulkWriteBatching(unittest.TestCase):
    """Unit tests for _bulk_write's insert batching — no server needed.

    The client-level bulk_write resolves a FRESH collection object per
    operation, so batching must key on the operation's namespace, not
    collection object identity. Keying on identity made the Evergreen
    approximation run's TestSmallDocClientBulkInsert flush one round
    trip per operation (0.02x base) while the collection-level benchmark
    — whose resolver returns the same object every time — looked fixed.
    """

    def test_same_namespace_batches_into_one_insert_many(self):
        calls = []

        def coll_for_op(op):
            # Client-level shape: a new object per operation.
            return _BulkStubCollection(calls, op._namespace)

        ops = [InsertOne(namespace="perftest.corpus", document={"i": i}) for i in range(50)]
        counts = _new_counts()
        _bulk_write(coll_for_op, ops, counts)
        self.assertEqual(calls, [("insert_many", "perftest.corpus", 50)])
        self.assertEqual(counts["nInserted"], 50)
        self.assertEqual(counts["nMatched"], 0)

    def test_collection_level_batches_into_one_insert_many(self):
        calls = []
        stub = _BulkStubCollection(calls, "perftest.corpus")
        ops = [InsertOne(document={"i": i}) for i in range(50)]
        counts = _new_counts()
        _bulk_write(lambda op: stub, ops, counts)
        self.assertEqual(calls, [("insert_many", "perftest.corpus", 50)])
        self.assertEqual(counts["nInserted"], 50)

    def test_distinct_namespaces_never_merge(self):
        calls = []

        def coll_for_op(op):
            return _BulkStubCollection(calls, op._namespace)

        ops = [InsertOne(namespace=f"perftest.coll{i % 2}", document={"i": i}) for i in range(10)]
        counts = _new_counts()
        _bulk_write(coll_for_op, ops, counts)
        inserts = [call for call in calls if call[0] == "insert_many"]
        self.assertEqual(len(inserts), 10)
        self.assertTrue(all(size == 1 for _, _, size in inserts))

    def test_non_insert_op_flushes_pending_inserts(self):
        calls = []

        def coll_for_op(op):
            return _BulkStubCollection(calls, op._namespace or "perftest.corpus")

        ops = [
            InsertOne(document={"i": 0}),
            ReplaceOne(filter={}, replacement={"r": 1}, upsert=True),
            InsertOne(document={"i": 2}),
        ]
        counts = _new_counts()
        _bulk_write(coll_for_op, ops, counts)
        self.assertEqual(
            calls,
            [
                ("insert_many", "perftest.corpus", 1),
                ("replace_one", "perftest.corpus"),
                ("insert_many", "perftest.corpus", 1),
            ],
        )
        self.assertEqual(counts["nInserted"], 2)
        self.assertEqual(counts["nMatched"], 1)


class TestSyncFFIEntryPoints(unittest.TestCase):
    """The synchronous no-callback entry points (PYTHON-6301)."""

    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()

    def test_run_command_sync_null_client_raises(self):
        # Error-path plumbing without a server: a null client surfaces
        # through out_error as an InvalidArgument PyMongoError, and the
        # out-result is never written.
        from pymongo.errors import PyMongoError
        from pymongo.native_bindings._errors import convert_error
        from pymongo.native_bindings._ffi import ffi, get_lib

        lib = get_lib()
        out_data = ffi.new("const uint8_t **")
        out_len = ffi.new("size_t *")
        out_error = ffi.new("Error **")
        rc = lib.mongo_run_command_sync(
            ffi.NULL, ffi.NULL, ffi.NULL, ffi.NULL, out_data, out_len, out_error
        )
        self.assertEqual(rc, -1)
        self.assertNotEqual(out_error[0], ffi.NULL)
        self.assertEqual(out_data[0], ffi.NULL)
        try:
            with self.assertRaises(PyMongoError):
                raise convert_error(out_error[0])
        finally:
            lib.error_free(out_error[0])

    def test_run_command_sync_ping(self):
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            result = client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            client.close()

    def test_run_command_sync_matches_callback_path(self):
        # The sync entry point must return the same document the callback
        # path returns for the same command.
        import bson

        client = NativeSyncMongoClient(HOST, PORT)
        try:
            db = client["test_native_ffi"]
            via_sync = db.command("buildInfo")
            raw = client._native.run_command_sync("admin", bson.encode({"buildInfo": 1}))
            via_bridge = bson.decode(raw)
            self.assertEqual(via_sync, via_bridge)
        finally:
            client.close()

    def test_insert_one_sync_roundtrip(self):
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            coll = client["test_native_ffi"]["insert_one_sync"]
            coll.drop()
            doc = {"_id": ObjectId(), "value": 42}
            result = coll.insert_one({"_id": doc["_id"], "value": 42})
            self.assertEqual(result.inserted_id, doc["_id"])
            found = coll.find_one({"_id": doc["_id"]})
            self.assertIsNotNone(found)
            self.assertEqual(found["value"], 42)
        finally:
            client.close()

    def test_find_one_sync_found_missing_projection_sort(self):
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            coll = client["test_native_ffi"]["find_one_sync"]
            coll.drop()
            docs = [{"_id": ObjectId(), "key": i, "value": i * 10} for i in range(3)]
            for doc in docs:
                coll.insert_one(doc)

            # Found: by _id (the FindOneByID benchmark shape).
            found = coll.find_one({"_id": docs[1]["_id"]})
            self.assertEqual(found, docs[1])

            # Missing: returns None.
            self.assertIsNone(coll.find_one({"_id": ObjectId()}))

            # Projection: only _id and value come back.
            projected = coll.find_one({"_id": docs[0]["_id"]}, projection={"value": 1})
            self.assertEqual(projected, {"_id": docs[0]["_id"], "value": 0})

            # Sort: last key first.
            sorted_doc = coll.find_one({}, sort=[("key", -1)])
            self.assertEqual(sorted_doc["key"], 2)

            # Null filter matches something.
            self.assertIsNotNone(coll.find_one())
        finally:
            client.close()

    def test_insert_one_sync_duplicate_key_raises_duplicate(self):
        # The Rust insert_one routes through insert_many internally
        # (PYTHON-6208), which flattens the write error; the converter
        # must still surface PyMongo's DuplicateKeyError.
        from pymongo.errors import DuplicateKeyError

        client = NativeSyncMongoClient(HOST, PORT)
        try:
            coll = client["test_native_ffi"]["dupkey"]
            coll.drop()
            coll.insert_one({"_id": 1})
            with self.assertRaises(DuplicateKeyError) as ctx:
                coll.insert_one({"_id": 1})
            self.assertIn("E11000", str(ctx.exception))
        finally:
            client.close()


if __name__ == "__main__":
    unittest.main()
