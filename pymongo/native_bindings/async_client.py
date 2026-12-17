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

"""Native asynchronous MongoDB client implementation using FFI bindings.

This module provides an AsyncMongoClient-like interface that uses the native
driver library for all operations. Unsupported operations raise
UnsupportedOperationError.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Dict, List, Self

# Rust-backed batch encode/decode hot paths, shared with the sync client
# (PYTHON-6301).
import _rbson

import bson
from bson import ObjectId
from bson.codec_options import DEFAULT_CODEC_OPTIONS, CodecOptions
from pymongo.native_bindings._callbacks import AsyncCallbackBridge
from pymongo.native_bindings._client import NativeClient
from pymongo.native_bindings._ffi import cast_to_int, ffi
from pymongo.native_bindings.sync_client import (
    UnsupportedOperationError,
    _build_bulk_write_ops,
    _build_native_client_kwargs,
    _bulk_write_cb,
    _command_cb,
    _command_waker,
    _convert_bulk_write_result,
    _convert_command,
    _convert_count,
    _convert_delete,
    _convert_distinct,
    _convert_find,
    _convert_insert_one,
    _convert_update,
    _count_cb,
    _delete_cb,
    _distinct_cb,
    _find_cb,
    _find_waker,
    _get_more_cb,
    _get_more_waker,
    _insert_many_cb,
    _insert_one_cb,
    _update_cb,
    _void_cb,
)
from pymongo.operations import DeleteOne, InsertOne, ReplaceOne, UpdateOne
from pymongo.results import InsertManyResult, InsertOneResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


async def _apply_bulk_op(coll, op, counts, bypass_document_validation=False, session=None):
    """Apply one non-insert bulk operation model against a native collection."""
    if isinstance(op, InsertOne):
        raise UnsupportedOperationError("inserts go through the batching fan-out")
    elif isinstance(op, UpdateOne):
        result = await coll._update(
            op._filter,
            op._doc,
            many=False,
            upsert=bool(op._upsert),
            bypass_document_validation=bypass_document_validation,
            session=session,
        )
        counts["nMatched"] += result.matched_count
        counts["nModified"] += result.modified_count
        if result.upserted_id is not None:
            counts["nUpserted"] += 1
    elif isinstance(op, ReplaceOne):
        result = await coll.replace_one(
            op._filter,
            op._doc,
            upsert=bool(op._upsert),
            bypass_document_validation=bypass_document_validation,
            session=session,
        )
        counts["nMatched"] += result.matched_count
        counts["nModified"] += result.modified_count
        if result.upserted_id is not None:
            counts["nUpserted"] += 1
    elif isinstance(op, DeleteOne):
        result = await coll._delete(op._filter, many=False, session=session)
        counts["nRemoved"] += result.deleted_count
    else:
        raise UnsupportedOperationError(
            f"{type(op).__name__} is not supported by native bulk_write"
        )


async def _bulk_write(
    coll_for_op, operations, counts, bypass_document_validation=False, session=None
):
    """Fan out bulk operations, batching consecutive inserts.

    The async twin of sync_client._bulk_write: consecutive InsertOne
    models resolved to the same namespace go through insert_many (one
    batched round trip) rather than one round trip per operation.
    """
    pending: list = []
    pending_ns = None

    async def flush() -> None:
        nonlocal pending, pending_ns, pending_coll
        if pending:
            await pending_coll.insert_many(
                [op._doc for op in pending],
                bypass_document_validation=bypass_document_validation,
                session=session,
            )
            counts["nInserted"] += len(pending)
            pending = []
            pending_ns = None
            pending_coll = None

    for op in operations:
        if isinstance(op, InsertOne):
            coll = coll_for_op(op)
            # Batch on the RESOLVED namespace, not collection object
            # identity: the client-level fan-out resolves a fresh
            # collection object per operation.
            ns = op._namespace or coll.full_name
            if pending and ns != pending_ns:
                await flush()
            pending.append(op)
            pending_ns = ns
            pending_coll = coll
        else:
            await flush()
            await _apply_bulk_op(coll_for_op(op), op, counts, bypass_document_validation, session)
    await flush()


class NativeAsyncMongoClient:
    """Native asynchronous MongoDB client using FFI bindings."""

    def __init__(self, host: str = "localhost", port: int = 27017, **kwargs: Any):
        # If host already has port or is a connection string, use as-is
        if "://" in host or ":" in host:
            hosts = host
        else:
            hosts = f"{host}:{port}"

        # Command monitoring: event_listeners is a pymongo option, not an
        # FFI connection option — extract it before the kwargs filter.
        listeners = kwargs.pop("event_listeners", None)
        self._native = NativeClient(
            hosts, event_listeners=listeners or [], **_build_native_client_kwargs(kwargs)
        )
        self._codec_options = kwargs.get("codec_options", DEFAULT_CODEC_OPTIONS)

    async def close(self) -> None:
        # The blocking destroy wait must not run on the event loop
        # (review finding: close() busy-polls up to 30 s).
        await asyncio.to_thread(self._native.close)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    def __getitem__(self, name: str) -> NativeAsyncDatabase:
        return self.get_database(name)

    def __getattr__(self, name: str) -> NativeAsyncDatabase:
        """Attribute-style database access (``client.db_name``)."""
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_database(name)

    @property
    async def primary(self):
        """Address of the primary as a (host, port) tuple.

        Awaitable like AsyncMongoClient.primary (the async harness awaits
        it). The spike's replica set is single-node, so the seed is the
        primary.
        """
        first = self._native._hosts.split(",")[0]
        host, _, port = first.rpartition(":")
        return (host, int(port))

    @property
    async def address(self):
        """Address of the connected server as a (host, port) tuple."""
        return await self.primary

    @property
    async def secondaries(self):
        """Addresses of the secondaries; none in the spike's single-node replica set."""
        return []

    async def server_info(self) -> Dict[str, Any]:
        """Build the server's buildInfo response (mirrors AsyncMongoClient.server_info)."""
        return await self["admin"].command({"buildInfo": 1})

    async def drop_database(self, name_or_db, session: NativeAsyncSession | None = None) -> None:
        """Drop a database by name (or from a database object)."""
        db_name = name_or_db.name if hasattr(name_or_db, "name") else name_or_db
        session_handle = session._handle if session else None
        bridge = AsyncCallbackBridge(lambda r: None)
        self._native.drop_database(db_name, _void_cb, bridge.handle, session=session_handle)
        await bridge.future

    async def bulk_write(
        self,
        operations: Sequence,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        verbose_results: bool = False,
        **kwargs: Any,
    ):
        """Client-level bulk write across namespaces.

        Ordered all-insert batches go through the batched insert_many
        path: the server-side bulkWrite command loses 2-3x there on
        per-op serialization (PYTHON-6301 smoke, F12). Every other
        operation mix runs as one server-side bulkWrite round trip
        through the mongo_bulk_write FFI entry point (MongoDB 8.0+;
        PYTHON-6301 F3).
        """
        if verbose_results:
            raise UnsupportedOperationError("verbose_results is not supported by the native stack")

        from pymongo.results import ClientBulkWriteResult

        operations = list(operations)
        if ordered and all(isinstance(op, InsertOne) for op in operations):
            counts = dict.fromkeys(
                ("nInserted", "nMatched", "nModified", "nRemoved", "nUpserted"), 0
            )

            def coll_for_op(op):
                ns = getattr(op, "_namespace", None)
                if not ns:
                    raise UnsupportedOperationError(
                        "client bulk_write operations must carry a namespace"
                    )
                db_name, _, coll_name = ns.partition(".")
                return self[db_name].get_collection(coll_name)

            await _bulk_write(coll_for_op, operations, counts, bypass_document_validation, session)
            return ClientBulkWriteResult(counts, acknowledged=True, has_verbose_results=False)

        models = _build_bulk_write_ops(operations)
        bridge = AsyncCallbackBridge(_convert_bulk_write_result)
        refs: list = []
        self._native.bulk_write(
            models,
            _bulk_write_cb,
            bridge.handle,
            refs,
            ordered=ordered,
            bypass_document_validation=bypass_document_validation,
            session=session._handle if session else None,
        )
        bridge._refs.extend(refs)
        counts = await bridge.future
        return ClientBulkWriteResult(counts, acknowledged=True, has_verbose_results=False)

    def get_database(
        self, name: str, codec_options: CodecOptions | None = None
    ) -> NativeAsyncDatabase:
        return NativeAsyncDatabase(self, name, codec_options or self._codec_options)

    def start_session(
        self,
        causal_consistency: bool = True,
        snapshot: bool = False,
        default_transaction_options: Dict[str, Any] | None = None,
    ) -> NativeAsyncSession:
        """Start a new client session."""
        handle = self._native.session_start(
            causal_consistency=causal_consistency,
            snapshot=snapshot,
            default_transaction_options=default_transaction_options,
        )
        return NativeAsyncSession(self, handle)


class NativeAsyncDatabase:
    """Native asynchronous database handle."""

    def __init__(self, client: NativeAsyncMongoClient, name: str, codec_options: CodecOptions):
        self._client = client
        self._name = name
        self._codec_options = codec_options

    @property
    def name(self) -> str:
        return self._name

    @property
    def client(self) -> NativeAsyncMongoClient:
        return self._client

    def __getitem__(self, name: str) -> NativeAsyncCollection:
        return self.get_collection(name)

    def __getattr__(self, name: str) -> NativeAsyncCollection:
        """Attribute-style collection access (``db.collection_name``)."""
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_collection(name)

    def get_collection(
        self, name: str, codec_options: CodecOptions | None = None
    ) -> NativeAsyncCollection:
        return NativeAsyncCollection(self, name, codec_options or self._codec_options)

    async def command(
        self, command: str | Mapping[str, Any], value: Any = None, **kwargs: Any
    ) -> Dict[str, Any]:
        """Run a database command."""
        if isinstance(command, str):
            cmd_doc = {command: value if value is not None else 1, **kwargs}
        else:
            cmd_doc = {**command, **kwargs}
        cmd_bytes = bson.encode(cmd_doc, codec_options=self._codec_options)
        bridge = AsyncCallbackBridge(
            lambda r: _convert_command(r, self._codec_options),
            waker_ops=_command_waker(self._codec_options),
        )
        self._client._native.run_command(self._name, cmd_bytes, _command_cb, bridge.handle)
        return await bridge.future

    async def drop(self) -> None:
        """Drop this database."""
        bridge = AsyncCallbackBridge(lambda r: None)
        self._client._native.drop_database(self._name, _void_cb, bridge.handle)
        await bridge.future

    async def create_collection(self, name: str, **kwargs) -> NativeAsyncCollection:
        """Explicitly create a collection; returns the collection handle."""
        await self.command({"create": name})
        return self.get_collection(name)

    async def drop_collection(
        self, name_or_coll, session: NativeAsyncSession | None = None
    ) -> None:
        """Drop a collection by name (or from a collection object)."""
        coll_name = name_or_coll.name if hasattr(name_or_coll, "name") else name_or_coll
        await self.get_collection(coll_name).drop(session=session)


class NativeAsyncCollection:
    """Native asynchronous collection handle."""

    def __init__(self, database: NativeAsyncDatabase, name: str, codec_options: CodecOptions):
        self._database = database
        self._name = name
        self._codec_options = codec_options

    @property
    def name(self) -> str:
        return self._name

    @property
    def database(self) -> NativeAsyncDatabase:
        return self._database

    @property
    def full_name(self) -> str:
        return f"{self._database.name}.{self._name}"

    async def insert_one(
        self,
        document: Mapping[str, Any],
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ) -> InsertOneResult:
        """Insert a single document."""
        doc = dict(document)
        if "_id" not in doc:
            doc["_id"] = ObjectId()
        doc_bytes = bson.encode(doc, codec_options=self._codec_options)
        session_handle = session._handle if session else None
        bridge = AsyncCallbackBridge(lambda r: _convert_insert_one(r, self._codec_options))
        self._database._client._native.insert_one(
            self._database.name,
            self._name,
            doc_bytes,
            _insert_one_cb,
            bridge.handle,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
        )
        inserted_id = await bridge.future
        return InsertOneResult(inserted_id or doc["_id"], acknowledged=True)

    async def insert_many(
        self,
        documents: Sequence[Mapping[str, Any]],
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ) -> InsertManyResult:
        """Insert multiple documents."""
        # Add _ids if not present (must happen in Python to track inserted_ids)
        documents = list(documents)
        id_list = []
        for doc in documents:
            if "_id" not in doc:
                doc["_id"] = ObjectId()
            id_list.append(doc["_id"])

        # Encode to BSON into one contiguous buffer; derive per-document
        # addresses from the returned offsets (PYTHON-6301).
        buffer, offsets = _rbson._encode_docs_contiguous(documents, self._codec_options)
        base = int(ffi.cast("uintptr_t", ffi.from_buffer("const uint8_t[]", buffer)))
        pointer_list = [base + off for off in offsets]

        session_handle = session._handle if session else None
        bridge = AsyncCallbackBridge(lambda r: None)  # We already have the IDs
        self._database._client._native.insert_many(
            self._database.name,
            self._name,
            buffer,
            pointer_list,
            _insert_many_cb,
            bridge.handle,
            bridge._refs,
            ordered=ordered,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
        )
        await bridge.future
        return InsertManyResult(list(id_list), acknowledged=True)

    async def find_one(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ) -> Dict[str, Any] | None:
        """Find a single document."""
        async for doc in self.find(filter, limit=1, session=session, **kwargs):
            return doc
        return None

    def find(
        self,
        filter: Mapping[str, Any] | None = None,
        projection: Mapping[str, Any] | None = None,
        skip: int = 0,
        limit: int = 0,
        sort: List | None = None,
        batch_size: int = -1,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ) -> NativeAsyncCursor:
        """Find documents matching a filter."""
        filter_bytes = bson.encode(filter or {}, codec_options=self._codec_options)
        proj_bytes = (
            bson.encode(projection, codec_options=self._codec_options) if projection else None
        )
        sort_bytes = (
            bson.encode(
                dict(sort) if isinstance(sort, list) else sort, codec_options=self._codec_options
            )
            if sort
            else None
        )
        session_handle = session._handle if session else None

        return NativeAsyncCursor(
            self._database._client._native,
            self._database.name,
            self._name,
            filter_bytes,
            proj_bytes,
            sort_bytes,
            skip,
            limit,
            batch_size,
            self._codec_options,
            session_handle,
        )

    async def drop(self, session: NativeAsyncSession | None = None) -> None:
        """Drop this collection."""
        session_handle = session._handle if session else None
        bridge = AsyncCallbackBridge(lambda r: None)
        self._database._client._native.drop_collection(
            self._database.name, self._name, _void_cb, bridge.handle, session=session_handle
        )
        await bridge.future

    async def create_index(
        self, keys, session: NativeAsyncSession | None = None, **kwargs: Any
    ) -> str:
        """Create a single index; returns the index name."""
        from bson import SON

        if isinstance(keys, str):
            key_doc = SON([(keys, 1)])
            name = f"{keys}_1"
        else:
            key_doc = SON(keys)
            name = "_".join(f"{k}_{v}" for k, v in keys)
        cmd_doc = SON(
            [
                ("createIndexes", self._name),
                ("indexes", [SON([("key", key_doc), ("name", name)])]),
            ]
        )
        await self._database.command(cmd_doc)
        return name

    # -------------------------------------------------------------------------
    # Update / Delete / Aggregate / Count / Distinct
    # -------------------------------------------------------------------------

    async def update_one(
        self,
        filter=None,
        update=None,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ):
        """Update a single document matching the filter."""
        return await self._update(
            filter,
            update,
            many=False,
            upsert=upsert,
            bypass_document_validation=bypass_document_validation,
            session=session,
        )

    async def update_many(
        self,
        filter=None,
        update=None,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ):
        """Update all documents matching the filter."""
        return await self._update(
            filter,
            update,
            many=True,
            upsert=upsert,
            bypass_document_validation=bypass_document_validation,
            session=session,
        )

    async def _update(self, filter_doc, update, many, upsert, bypass_document_validation, session):
        if isinstance(update, list):
            update_doc = None
            pipeline = [bson.encode(stage, codec_options=self._codec_options) for stage in update]
        else:
            update_doc = bson.encode(update or {}, codec_options=self._codec_options)
            pipeline = []

        filter_bytes = bson.encode(filter_doc or {}, codec_options=self._codec_options)
        session_handle = session._handle if session else None
        keepalive: list = []

        bridge = AsyncCallbackBridge(lambda r: _convert_update(r, self._codec_options))
        self._database._client._native.update(
            self._database.name,
            self._name,
            filter_bytes,
            update_doc,
            pipeline,
            _update_cb,
            bridge.handle,
            many=many,
            upsert=upsert,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
            keepalive=keepalive,
        )
        bridge._refs.extend(keepalive)
        return await bridge.future

    async def replace_one(
        self,
        filter=None,
        replacement=None,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ):
        """Replace a single document matching the filter."""
        filter_bytes = bson.encode(filter or {}, codec_options=self._codec_options)
        replacement_bytes = bson.encode(replacement or {}, codec_options=self._codec_options)
        session_handle = session._handle if session else None

        bridge = AsyncCallbackBridge(lambda r: _convert_update(r, self._codec_options))
        self._database._client._native.replace_one(
            self._database.name,
            self._name,
            filter_bytes,
            replacement_bytes,
            _update_cb,
            bridge.handle,
            upsert=upsert,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
        )
        return await bridge.future

    async def delete_one(self, filter=None, session: NativeAsyncSession | None = None, **kwargs):
        """Delete a single document matching the filter."""
        return await self._delete(filter, many=False, session=session)

    async def delete_many(self, filter=None, session: NativeAsyncSession | None = None, **kwargs):
        """Delete all documents matching the filter."""
        return await self._delete(filter, many=True, session=session)

    async def _delete(self, filter_doc, many, session):
        filter_bytes = bson.encode(filter_doc or {}, codec_options=self._codec_options)
        session_handle = session._handle if session else None

        bridge = AsyncCallbackBridge(lambda r: _convert_delete(r, self._codec_options))
        self._database._client._native.delete(
            self._database.name,
            self._name,
            filter_bytes,
            _delete_cb,
            bridge.handle,
            many=many,
            session=session_handle,
        )
        return await bridge.future

    def aggregate(
        self, pipeline: List, session: NativeAsyncSession | None = None, **kwargs
    ) -> NativeAsyncCursor:
        """Run an aggregation pipeline against this collection."""
        pipeline_bytes = [
            bson.encode(stage, codec_options=self._codec_options) for stage in pipeline
        ]
        session_handle = session._handle if session else None

        return NativeAsyncCursor(
            self._database._client._native,
            self._database.name,
            self._name,
            None,
            None,
            None,
            0,
            0,
            -1,
            self._codec_options,
            session_handle,
            aggregate_pipeline=pipeline_bytes,
        )

    async def count_documents(
        self, filter=None, session: NativeAsyncSession | None = None, **kwargs
    ) -> int:
        """Count documents matching the filter."""
        filter_bytes = bson.encode(filter, codec_options=self._codec_options) if filter else None
        session_handle = session._handle if session else None

        bridge = AsyncCallbackBridge(_convert_count)
        self._database._client._native.count_documents(
            self._database.name,
            self._name,
            filter_bytes,
            _count_cb,
            bridge.handle,
            session=session_handle,
        )
        return await bridge.future

    async def distinct(
        self, key: str, filter=None, session: NativeAsyncSession | None = None, **kwargs
    ) -> list:
        """Find the distinct values of a field."""
        filter_bytes = bson.encode(filter, codec_options=self._codec_options) if filter else None
        session_handle = session._handle if session else None

        bridge = AsyncCallbackBridge(lambda r: _convert_distinct(r, self._codec_options))
        self._database._client._native.distinct(
            self._database.name,
            self._name,
            key,
            filter_bytes,
            _distinct_cb,
            bridge.handle,
            session=session_handle,
        )
        return await bridge.future

    async def bulk_write(
        self,
        operations: Sequence,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeAsyncSession | None = None,
        **kwargs,
    ):
        """Bulk write with mixed operation models.

        Ordered all-insert batches go through the batched insert_many
        path. Every other mix (and unordered batches) runs as one
        server-side bulkWrite round trip through the mongo_bulk_write
        FFI entry point (MongoDB 8.0+), with this collection's
        namespace on each operation.
        """
        from pymongo.results import BulkWriteResult

        operations = list(operations)
        counts = {"nInserted": 0, "nMatched": 0, "nModified": 0, "nRemoved": 0, "nUpserted": 0}
        if ordered and all(isinstance(op, InsertOne) for op in operations):
            await _bulk_write(
                lambda op: self,
                operations,
                counts,
                bypass_document_validation=bypass_document_validation,
                session=session,
            )
            return BulkWriteResult(counts, acknowledged=True)

        models = _build_bulk_write_ops(operations, default_ns=self.full_name)
        bridge = AsyncCallbackBridge(_convert_bulk_write_result)
        refs: list = []
        self._database._client._native.bulk_write(
            models,
            _bulk_write_cb,
            bridge.handle,
            refs,
            ordered=ordered,
            bypass_document_validation=bypass_document_validation,
            session=session._handle if session else None,
        )
        bridge._refs.extend(refs)
        counts = await bridge.future
        return BulkWriteResult(counts, acknowledged=True)


class NativeAsyncCursor:
    """Native asynchronous cursor for iterating find results."""

    def __init__(
        self,
        native_client: NativeClient,
        db_name: str,
        coll_name: str,
        filter_bytes: bytes,
        proj_bytes: bytes | None,
        sort_bytes: bytes | None,
        skip: int,
        limit: int,
        batch_size: int,
        codec_options: CodecOptions,
        session_handle=None,
        aggregate_pipeline: List[bytes] | None = None,
    ):
        self._native = native_client
        self._db_name = db_name
        self._coll_name = coll_name
        self._filter_bytes = filter_bytes
        self._proj_bytes = proj_bytes
        self._sort_bytes = sort_bytes
        self._skip = skip
        self._limit = limit
        self._batch_size = batch_size
        self._codec_options = codec_options
        self._session = session_handle
        self._aggregate_pipeline = aggregate_pipeline
        self._cursor = None
        self._exhausted = False
        self._buffer: List[Dict[str, Any]] = []
        self._index = 0
        self._started = False
        self._closed = False

    async def _start(self) -> None:
        """Execute the find query or aggregation."""
        if self._started:
            return
        self._started = True

        bridge = AsyncCallbackBridge(
            lambda r: _convert_find(r, self._codec_options),
            waker_ops=_find_waker(self._codec_options),
        )
        if self._aggregate_pipeline is not None:
            keepalive: list = []
            self._native.aggregate(
                self._db_name,
                self._coll_name,
                self._aggregate_pipeline,
                _find_cb,
                bridge.handle,
                session=self._session,
                keepalive=keepalive,
            )
            bridge._refs.extend(keepalive)
        else:
            self._native.find(
                self._db_name,
                self._coll_name,
                self._filter_bytes,
                _find_cb,
                bridge.handle,
                projection=self._proj_bytes,
                sort=self._sort_bytes,
                skip=self._skip,
                limit=self._limit,
                batch_size=self._batch_size,
                session=self._session,
            )
        self._cursor, self._exhausted, first_batch = await bridge.future
        self._buffer = first_batch
        self._index = 0

    def __aiter__(self) -> NativeAsyncCursor:
        return self

    async def __anext__(self) -> Dict[str, Any]:
        if not self._started:
            await self._start()

        if self._index < len(self._buffer):
            doc = self._buffer[self._index]
            self._buffer[self._index] = None  # Allow GC
            self._index += 1
            return doc

        if self._exhausted or self._closed:
            raise StopAsyncIteration

        await self._fetch_batch()

        if self._index < len(self._buffer):
            doc = self._buffer[self._index]
            self._buffer[self._index] = None  # Allow GC
            self._index += 1
            return doc
        raise StopAsyncIteration

    async def _fetch_batch(self) -> None:
        """Fetch the next batch from the server."""
        if self._exhausted or self._closed or self._cursor is None or self._cursor == ffi.NULL:
            return

        codec_opts = self._codec_options

        def convert(result):
            exhausted, batch = result
            if batch.data == ffi.NULL or batch.len == 0:
                return exhausted, []

            # Batch decode on the native side (PYTHON-6301).
            data_ptr = cast_to_int(batch.data)
            docs = _rbson._decode_all_from_ptrs(data_ptr, batch.len, codec_opts)
            return exhausted, docs

        bridge = AsyncCallbackBridge(convert, waker_ops=_get_more_waker(codec_opts))
        self._native.cursor_get_more(
            self._cursor, _get_more_cb, bridge.handle, session=self._session
        )
        self._exhausted, new_docs = await bridge.future
        self._buffer = new_docs
        self._index = 0

    async def close(self) -> None:
        """Close the cursor."""
        if not self._closed and self._cursor is not None and self._cursor != ffi.NULL:
            self._native.cursor_close(self._cursor)
            self._closed = True

    async def to_list(self) -> List[Dict[str, Any]]:
        """Return all remaining documents as a list."""
        return [doc async for doc in self]


# =============================================================================
# NativeAsyncSession
# =============================================================================


class NativeAsyncSession:
    """Native asynchronous client session for transactions."""

    def __init__(self, client: NativeAsyncMongoClient, handle):
        self._client = client
        self._handle = handle
        self._ended = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.end_session()

    @property
    def session_id(self):
        return self._handle

    def end_session(self) -> None:
        """End the session."""
        if not self._ended and self._handle is not None:
            self._client._native.session_end(self._handle)
            self._ended = True

    async def start_transaction(self, options: Dict[str, Any] | None = None) -> None:
        """Start a new transaction."""
        from pymongo.native_bindings.sync_client import _txn_cb

        bridge = AsyncCallbackBridge(lambda r: None)
        self._client._native.session_start_transaction(
            self._handle, _txn_cb, bridge.handle, options=options
        )
        await bridge.future

    async def commit_transaction(self) -> None:
        """Commit the current transaction."""
        from pymongo.native_bindings.sync_client import _txn_cb

        bridge = AsyncCallbackBridge(lambda r: None)
        self._client._native.session_commit_transaction(self._handle, _txn_cb, bridge.handle)
        await bridge.future

    async def abort_transaction(self) -> None:
        """Abort the current transaction."""
        from pymongo.native_bindings.sync_client import _txn_cb

        bridge = AsyncCallbackBridge(lambda r: None)
        self._client._native.session_abort_transaction(self._handle, _txn_cb, bridge.handle)
        await bridge.future
