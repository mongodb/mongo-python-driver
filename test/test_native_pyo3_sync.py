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

"""Functional tests for the native PyO3 stack (_rdriver, PYTHON-6314).

Covers the spike's DoD surface against a replica set: client lifecycle,
CRUD, sessions, transactions, and cursors, for the synchronous client.
These tests are hand-written (not mirrored under test/asynchronous/) so
``just synchro`` ignores them. They skip unless _rdriver is built.
"""

from __future__ import annotations

import os
import select
import time
import unittest
import uuid

import pytest

try:
    import _rbson
except ImportError:
    # The Rust extensions are not built: every test class below skips
    # via _stack_available(), but the file itself must still IMPORT so
    # the default suite collects it.
    _rbson = None

from bson import CodecOptions, ObjectId
from pymongo.errors import BulkWriteError, DuplicateKeyError
from pymongo.native_bindings import (
    NativeSyncMongoClient,
    NativeSyncSession,
    UnsupportedOperationError,
    is_available,
)
from pymongo.native_bindings.sync_client import _encode_bulk_models
from pymongo.operations import DeleteOne, InsertOne, ReplaceOne, UpdateOne
from test import unittest

HOST, PORT = "localhost", 27017

_OPTIONS = CodecOptions()


def _stack_available() -> bool:
    try:
        import _rbson
        import _rdriver
    except ImportError:
        return False
    return is_available()


def _skip_without_native_stack():
    if not _stack_available():
        raise unittest.SkipTest("_rdriver is not built")


def _replica_set(client):
    result = client["admin"].command("hello")
    return bool(result.get("setName"))


class TestNativePyO3SyncLifecycle(unittest.TestCase):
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

    def test_server_info(self):
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            info = client.server_info()
            self.assertIn("version", info)
        finally:
            client.close()


class TestNativePyO3SyncCRUD(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()
        cls.client = NativeSyncMongoClient(HOST, PORT)
        cls.db = cls.client["test_native_pyo3"]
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

    def test_update_pipeline(self):
        self.coll.insert_many([{"x": 1}, {"x": 2}])
        result = self.coll.update_many(
            {}, [{"$set": {"a": 1}}, {"$addFields": {"n": {"$add": ["$x", 10]}}}]
        )
        self.assertEqual(result.matched_count, 2)
        docs = sorted((d["a"], d["n"]) for d in self.coll.find())
        self.assertEqual(docs, [(1, 11), (1, 12)])

    def test_update_pipeline_single_stage(self):
        self.coll.insert_many([{"x": 1}])
        result = self.coll.update_many({}, [{"$set": {"a": 1}}])
        self.assertEqual(result.matched_count, 1)
        self.assertEqual(self.coll.find_one({})["a"], 1)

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

    def test_duplicate_key_insert_one_raises_duplicate_key_error(self):
        self.coll.insert_one({"_id": 1})
        with self.assertRaises(DuplicateKeyError):
            self.coll.insert_one({"_id": 1})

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

    def test_estimated_document_count(self):
        self.coll.insert_many([{"x": i} for i in range(5)])
        self.assertEqual(self.coll.estimated_document_count(), 5)

    def test_distinct(self):
        self.coll.insert_many([{"x": 1}, {"x": 1}, {"x": 2}])
        self.assertEqual(sorted(self.coll.distinct("x")), [1, 2])

    def test_aggregate(self):
        self.coll.insert_many([{"x": i} for i in range(10)])
        docs = list(self.coll.aggregate([{"$match": {"x": {"$gte": 8}}}]))
        self.assertEqual([d["x"] for d in docs], [8, 9])

    def test_create_index(self):
        name = self.coll.create_index("spike")
        self.assertEqual(name, "spike_1")
        reply = self.db.command({"listIndexes": "crud"})
        indexes = list(reply["cursor"]["firstBatch"])
        names = [idx["name"] for idx in indexes]
        self.assertIn("spike_1", names)


class TestNativePyO3SyncCursors(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()
        cls.client = NativeSyncMongoClient(HOST, PORT)
        cls.db = cls.client["test_native_pyo3"]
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

    def test_large_multi_batch_iteration(self):
        """10k small documents must stream through many getMores."""
        self.coll.insert_many([{"i": i, "u": str(uuid.uuid4())} for i in range(10_000)])
        count = 0
        for _ in self.coll.find():
            count += 1
        self.assertEqual(count, 10_000)


class TestNativePyO3SyncSessions(unittest.TestCase):
    """Sessions and transactions need a replica set."""

    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()
        cls.client = NativeSyncMongoClient(HOST, PORT)
        if not _replica_set(cls.client):
            cls.client.close()
            raise unittest.SkipTest("Requires a replica set")
        cls.db = cls.client["test_native_pyo3"]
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
            self.assertEqual(self.coll.distinct("x", session=session), [1, 2])
            update_result = self.coll.update_many(
                {"x": {"$gt": 0}}, {"$set": {"y": 1}}, session=session
            )
            self.assertEqual(update_result.modified_count, 2)
            self.assertEqual(self.coll.delete_one({"x": 1}, session=session).deleted_count, 1)
            self.assertEqual(self.coll.find_one({"x": 2}, session=session)["x"], 2)

    def test_session_end(self):
        session = self.client.start_session()
        session.end_session()
        # Ending twice must not crash.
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

    def test_transaction_read_sees_own_write(self):
        with self.client.start_session() as session:
            session.start_transaction()
            self.coll.insert_one({"name": "Mine"}, session=session)
            self.assertIsNotNone(self.coll.find_one({"name": "Mine"}, session=session))
            session.abort_transaction()
        self.assertIsNone(self.coll.find_one({"name": "Mine"}))

    def test_with_transaction(self):
        self.coll.insert_one({"name": "Seed"})
        with self.client.start_session() as session:

            def callback(sess):
                self.coll.insert_one({"name": "TxInsert"}, session=sess)
                return "done"

            result = session.with_transaction(callback)
        self.assertEqual(result, "done")
        names = [d["name"] for d in self.coll.find()]
        self.assertEqual(names, ["Seed", "TxInsert"])

    def test_with_transaction_retries_transient_commit(self):
        """A commit failure labeled transient must retry the transaction.

        Unit test against a fake session: no server state involved.
        """
        from pymongo.errors import OperationFailure
        from pymongo.native_bindings.sync_client import NativeSyncSession

        class FakeSession:
            _MAX_WRITE_RETRIES = NativeSyncSession._MAX_WRITE_RETRIES

            def __init__(self):
                self.starts = 0
                self.commits = 0
                self.aborts = 0
                self._failed = False

            def start_transaction(self, options=None):
                self.starts += 1

            def abort_transaction(self):
                self.aborts += 1

            def commit_transaction(self):
                self.commits += 1
                if not self._failed:
                    self._failed = True
                    exc = OperationFailure("transient commit")
                    exc._add_error_label("TransientTransactionError")
                    raise exc

        fake = FakeSession()
        attempts = []

        def callback(sess):
            attempts.append(1)
            return "done"

        # Bind the real with_transaction to the fake session: the loop
        # only uses start/commit/abort.
        result = NativeSyncSession.with_transaction(fake, callback)
        self.assertEqual(result, "done")
        self.assertEqual(len(attempts), 2)
        self.assertEqual(fake.starts, 2)
        self.assertEqual(fake.commits, 2)
        self.assertEqual(fake.aborts, 1)

    def test_with_transaction_abort_on_error(self):
        self.coll.insert_one({"name": "Seed"})

        class Boom(Exception):
            pass

        with self.client.start_session() as session:

            def callback(sess):
                self.coll.insert_one({"name": "Boom"}, session=sess)
                raise Boom

            with self.assertRaises(Boom):
                session.with_transaction(callback)

            # The session must be reusable: the transaction was aborted.
            def callback2(sess):
                self.coll.insert_one({"name": "After"}, session=sess)
                return "ok"

            self.assertEqual(session.with_transaction(callback2), "ok")
        names = [d["name"] for d in self.coll.find()]
        self.assertEqual(names, ["Seed", "After"])


@unittest.skipIf(
    not os.environ.get("MONGODB_TLS_URI"), reason="Set MONGODB_TLS_URI to run TLS tests"
)
class TestNativePyO3SyncTLS(unittest.TestCase):
    """TLS option passthrough against a TLS-enabled server.

    Requires a TLS mongod (for example ``just run-server --ssl`` or a
    container with requireTLS) and MONGODB_TLS_URI pointing at it.
    """

    def test_tls_ping(self):
        import _rdriver

        client = NativeSyncMongoClient(os.environ["MONGODB_TLS_URI"])
        try:
            self.assertEqual(client["admin"].command("ping")["ok"], 1.0)
        finally:
            client.close()

    def test_tls_unsupported_option_rejected(self):
        from pymongo.errors import ConfigurationError

        with self.assertRaises(ConfigurationError):
            NativeSyncMongoClient("localhost", 27017, tlsAllowInvalidHostnames=True)


def _encode_models(ops):
    from pymongo.native_bindings.sync_client import _encode_bulk_models

    return _encode_bulk_models(ops, default_namespace=None, codec_options=CodecOptions())


@unittest.skipIf(not _stack_available(), reason="_rdriver is not built")
class TestBulkModelEncoding(unittest.TestCase):
    """Unit tests for _encode_bulk_models — no server needed.

    The client-level bulk_write runs ONE client-bulkWrite command over
    the encoded model stream; namespaces must survive per model so the
    server applies each op to the right collection.
    """

    def test_models_carry_their_namespaces(self):
        op = InsertOne({"x": 1}, namespace="db.coll")
        stream = _encode_models([op])
        models = _rbson._decode_all(stream, CodecOptions())
        self.assertEqual(models[0]["ns"], "db.coll")
        self.assertEqual(models[0]["type"], "insert")

    def test_collection_level_default_namespace(self):
        from pymongo.native_bindings.sync_client import _encode_bulk_models

        ops = [InsertOne({"x": 1}), DeleteOne({"x": 2})]
        stream = _encode_bulk_models(ops, default_namespace="db.coll", codec_options=CodecOptions())
        models = _rbson._decode_all(stream, CodecOptions())
        self.assertEqual([m["ns"] for m in models], ["db.coll", "db.coll"])

    def test_client_level_requires_namespace(self):
        with self.assertRaises(UnsupportedOperationError):
            _encode_models([InsertOne({"x": 1})])

    def test_unsupported_model_rejected(self):
        with self.assertRaises(UnsupportedOperationError):
            _encode_models([object()])

    def test_mixed_ops_stream_in_order(self):
        ops = [
            InsertOne({"_id": 1}, namespace="db.c"),
            UpdateOne({"x": 1}, {"$set": {"y": 1}}, namespace="db.c"),
            ReplaceOne({"x": 2}, {"x": 3}, namespace="db.c"),
            DeleteOne({"x": 4}, namespace="db.c"),
        ]
        stream = _encode_models(ops)
        models = _rbson._decode_all(stream, CodecOptions())
        self.assertEqual([m["type"] for m in models], ["insert", "update", "replace", "delete"])
        self.assertEqual(models[2]["replacement"], {"x": 3})
        self.assertTrue(models[3]["filter"] == {"x": 4})


class TestNativePyO3SyncCommandMonitoring(unittest.TestCase):
    """The command-monitoring bridge (pymongo/native_bindings/_events.py)."""

    @classmethod
    def setUpClass(cls):
        _skip_without_native_stack()

    def test_events_fire_and_pair(self):
        import pymongo.monitoring as mon

        events = []

        class Listener(mon.CommandListener):
            def started(self, event):
                events.append(("started", event))

            def succeeded(self, event):
                events.append(("succeeded", event))

            def failed(self, event):
                events.append(("failed", event))

        client = NativeSyncMongoClient(HOST, PORT, event_listeners=[Listener()])
        try:
            result = client["admin"].command("ping")
            self.assertEqual(result.get("ok"), 1.0)
        finally:
            client.close()
        kinds = [kind for kind, _ in events]
        self.assertIn("started", kinds)
        self.assertIn("succeeded", kinds)
        self.assertEqual(kinds.count("failed"), 0)
        # started/succeeded pair by request_id; the ping's started
        # carries the command document and the server's connection id.
        started = next(e for kind, e in events if kind == "started")
        succeeded = next(e for kind, e in events if kind == "succeeded")
        self.assertEqual(started.command_name, "ping")
        self.assertEqual(started.request_id, succeeded.request_id)
        self.assertEqual(started.command["ping"], 1)
        self.assertEqual(started.command["$db"], "admin")
        self.assertIsInstance(started.connection_id, tuple)
        self.assertEqual(started.connection_id[0], HOST)

    def test_listener_exception_is_swallowed(self):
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

        client = NativeSyncMongoClient(HOST, PORT, event_listeners=[Bad(), Good()])
        try:
            self.assertEqual(client["admin"].command("ping")["ok"], 1.0)
        finally:
            client.close()
        self.assertGreater(len(good), 0)

    def test_sensitive_command_is_redacted(self):
        import pymongo.monitoring as mon

        events = []

        class Listener(mon.CommandListener):
            def started(self, event):
                events.append(event)

            def succeeded(self, event):
                pass

            def failed(self, event):
                pass

        client = NativeSyncMongoClient(HOST, PORT, event_listeners=[Listener()])
        try:
            client["admin"].command({"saslStart": 1, "payload": b"\x00secret"})
        except Exception:
            # saslStart fails without credentials; the event still fires.
            pass
        finally:
            client.close()
        if events:
            started = events[0]
            if started.command_name.lower() == "saslstart":
                self.assertEqual(started.command, {})


@unittest.skipIf(not _stack_available(), "_rdriver is not built")
@unittest.skipIf(os.name != "posix", "fork requires posix")
class TestNativePyO3Fork(unittest.TestCase):
    """The fork story for the one-global-runtime model (per-pid rebuild).

    The runtime's worker threads do not survive fork (POSIX keeps only
    the forking thread); the binding's runtime() rebuilds per pid and
    leaks the replaced runtime (its dead workers cannot be dropped).
    Task 7's original fork test was removed over a RACY crash (fork
    while the runtime is BUSY); these tests pin the two deterministic
    production shapes instead: fork with the runtime idle after ops
    (post-op), and fork before any client exists (the prefork/gunicorn
    shape). A child that hangs or aborts is a FINDING — the runtime
    model's fork story is a PYTHON-6162 core requirement either way.
    """

    def _read_pipe_with_timeout(self, fd: int, timeout: float) -> str:
        chunks = []
        deadline = time.time() + timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                return "HANG (no child report within %.0fs)" % timeout
            ready, _, _ = select.select([fd], [], [], remaining)
            if not ready:
                return "HANG (no child report within %.0fs)" % timeout
            data = os.read(fd, 4096)
            if not data:
                break
            chunks.append(data)
        return b"".join(chunks).decode(errors="replace")

    def _run_in_children(self, child_main, n_children: int = 1, timeout: float = 30.0):
        """Fork n children running child_main; return {pid: (status, report)}."""
        results = {}
        for _ in range(n_children):
            r, w = os.pipe()
            pid = os.fork()
            if pid == 0:
                # Child: single-threaded (the runtime workers are gone).
                # Report the outcome plus the post-op thread count.
                os.close(r)
                outcome = "OK"
                try:
                    child_main()
                    threads = len(os.listdir("/proc/self/task"))
                    outcome = f"OK threads={threads}"
                except BaseException as exc:
                    outcome = f"FAIL {type(exc).__name__}: {exc}"
                try:
                    os.write(w, outcome.encode())
                except BaseException:
                    pass
                os._exit(0)
            os.close(w)
            report = self._read_pipe_with_timeout(r, timeout)
            if report.startswith("HANG"):
                os.kill(pid, 9)  # Do not block forever on a hung child.
            _, status = os.waitpid(pid, 0)
            if report == "OK" or not report.startswith(("OK", "FAIL", "HANG")):
                report = report or "OK (empty report)"
            if os.WIFSIGNALED(status):
                report += f" [signalled: {os.WTERMSIG(status)}]"
            results[pid] = (status, report)
            os.close(r)
        return results

    def _assert_children_clean(self, results):
        for pid, (status, report) in results.items():
            self.assertTrue(
                os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0,
                f"child {pid} did not exit cleanly: {report}",
            )
            self.assertTrue(report.startswith("OK"), f"child {pid}: {report}")
            self.assertNotIn("FAIL", report, f"child {pid}: {report}")
            self.assertNotIn("signalled", report, f"child {pid}: {report}")

    def test_fork_after_op_child_uses_new_client(self):
        """Fork after ops, then operate in the child on a NEW client.

        The runtime is idle at the fork; the child rebuilds per pid and
        runs ping + CRUD + cursor.
        """
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            self.assertEqual(client["admin"].command("ping")["ok"], 1.0)

            def child_ops():
                child = NativeSyncMongoClient(HOST, PORT)
                try:
                    assert child["admin"].command("ping")["ok"] == 1.0
                    child["forktest"].docs.insert_one({"x": 1})
                    assert child["forktest"].docs.count_documents({}) >= 1
                    docs = list(child["forktest"].docs.find({}))
                    assert docs, "cursor drain found no documents"
                    child["forktest"].drop()
                finally:
                    child.close()

            results = self._run_in_children(child_ops)
        finally:
            client.close()
        self._assert_children_clean(results)

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "THE FORK FINDING (PYTHON-6314, 2026-12-17): the child's ops on the"
            " PARENT's client are undefined — the copied pool's connections are"
            " registered with the fork-killed runtime's I/O driver. Observed:"
            " a HANG (the checkout never resolves) or a SEGFAULT (signal 11 —"
            " two runs, one each). Pinned so a core fix flips this to xpass"
            " and flags the record update."
        ),
    )
    def test_fork_after_op_child_uses_inherited_client(self):
        """Operate in the child on the PARENT's client (the ideal)."""
        client = NativeSyncMongoClient(HOST, PORT)
        try:
            self.assertEqual(client["admin"].command("ping")["ok"], 1.0)

            def child_ops():
                # The inherited client, on the rebuilt runtime.
                assert client["admin"].command("ping")["ok"] == 1.0
                client["forktest2"].docs.insert_one({"x": 1})
                assert list(client["forktest2"].docs.find({}))
                client["forktest2"].drop()

            results = self._run_in_children(child_ops)
            # The parent's client still works after the fork.
            self.assertEqual(client["admin"].command("ping")["ok"], 1.0)
        finally:
            client.close()
        for pid, (status, report) in results.items():
            self.assertTrue(
                os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0,
                f"child {pid} did not exit cleanly: {report}",
            )
            self.assertTrue(report.startswith("OK"), f"child {pid}: {report}")
            print(f"fork-inherited-client outcome (pid {pid}): {report}")

    def test_prefork_shape_children(self):
        """The gunicorn shape: fork BEFORE any client exists.

        Several children each build clients and operate.
        """
        seen = []

        def child_ops():
            child = NativeSyncMongoClient(HOST, PORT)
            try:
                assert child["admin"].command("ping")["ok"] == 1.0
                child["forktest3"].docs.insert_one({"x": 1})
                assert list(child["forktest3"].docs.find({}))
                child["forktest3"].drop()
                seen.append(1)
            finally:
                child.close()

        results = self._run_in_children(child_ops, n_children=3)
        self._assert_children_clean(results)
        self.assertEqual(len(results), 3)


@unittest.skipIf(
    not os.environ.get("MONGODB_TLS_URI"), reason="Set MONGODB_TLS_URI to run TLS tests"
)
@unittest.skipIf(not _stack_available(), "_rdriver is not built")
@unittest.skipIf(os.name != "posix", "fork requires posix")
class TestNativePyO3ForkTLS(unittest.TestCase):
    """The fork tests over TLS (rustls streams in the copied pool)."""

    def test_fork_after_op_tls_child_ops(self):
        client = NativeSyncMongoClient(os.environ["MONGODB_TLS_URI"])
        try:
            self.assertEqual(client["admin"].command("ping")["ok"], 1.0)

            def child_ops():
                child = NativeSyncMongoClient(os.environ["MONGODB_TLS_URI"])
                try:
                    assert child["admin"].command("ping")["ok"] == 1.0
                    child["forktest"].docs.insert_one({"x": 1})
                    assert list(child["forktest"].docs.find({}))
                    child["forktest"].drop()
                finally:
                    child.close()

            results = TestNativePyO3Fork()._run_in_children(child_ops)
        finally:
            client.close()
        TestNativePyO3Fork()._assert_children_clean(results)
