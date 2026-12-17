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

"""Native synchronous MongoDB client implementation using FFI bindings.

This module provides a MongoClient-like interface that uses the native
driver library for all operations. Unsupported operations raise
UnsupportedOperationError.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Self

# Rust-backed batch encode/decode hot paths (PYTHON-6301). The _rbson
# codec provides the batch entry points the prototype got from
# pymongo._cnative: _encode_docs_contiguous, _decode_all_from_ptrs.
import _rbson

import bson
from bson import ObjectId
from bson.codec_options import DEFAULT_CODEC_OPTIONS, CodecOptions
from pymongo.native_bindings._callbacks import SyncCallbackBridge, WakerOps
from pymongo.native_bindings._client import NativeClient
from pymongo.native_bindings._ffi import cast_to_int, ffi
from pymongo.operations import DeleteOne, InsertOne, ReplaceOne, UpdateOne
from pymongo.results import InsertManyResult, InsertOneResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


class UnsupportedOperationError(Exception):
    """Raised when an operation is not supported by the native driver FFI."""


def _read_preference_to_mode(rp) -> int:
    """Convert a ReadPreference to FFI mode integer."""
    if rp is None:
        return 0  # Primary
    if isinstance(rp, int):
        return rp
    # Handle ReadPreference objects
    if hasattr(rp, "mode"):
        return rp.mode
    # Handle string names
    mode_map = {
        "primary": 0,
        "primaryPreferred": 1,
        "secondary": 2,
        "secondaryPreferred": 3,
        "nearest": 4,
    }
    return mode_map.get(str(rp), 0)


def _build_native_client_kwargs(kwargs: Dict[str, Any]) -> Dict[str, Any]:
    """Map PyMongo parameter names to NativeClient parameter names.

    Shared by sync and async client implementations.
    """
    # Handle compressors list -> comma-separated string
    compressors = kwargs.get("compressors")
    if compressors and isinstance(compressors, (list, tuple)):
        compressors = ",".join(compressors)

    return {
        # Connection settings
        "app_name": kwargs.get("appName") or kwargs.get("appname"),
        "compressors": compressors,
        "direct_connection": kwargs.get("directConnection", False),
        "load_balanced": kwargs.get("loadBalanced", False),
        "max_pool_size": kwargs.get("maxPoolSize", -1),
        "min_pool_size": kwargs.get("minPoolSize", -1),
        "max_idle_time_ms": kwargs.get("maxIdleTimeMS", -1),
        "connect_timeout_ms": kwargs.get("connectTimeoutMS", -1),
        "socket_timeout_ms": kwargs.get("socketTimeoutMS", -1),
        "server_selection_timeout_ms": kwargs.get("serverSelectionTimeoutMS", -1),
        "local_threshold_ms": kwargs.get("localThresholdMS", -1),
        "heartbeat_frequency_ms": kwargs.get("heartbeatFrequencyMS", -1),
        "replica_set": kwargs.get("replicaSet"),
        "read_preference_mode": _read_preference_to_mode(kwargs.get("readPreference")),
        "srv_service_name": kwargs.get("srvServiceName"),
        "srv_max_hosts": kwargs.get("srvMaxHosts", -1),
        # Auth settings
        "username": kwargs.get("username"),
        "password": kwargs.get("password"),
        "auth_source": kwargs.get("authSource"),
        "auth_mechanism": kwargs.get("authMechanism"),
        # TLS settings
        "tls": kwargs.get("tls", False),
        "tls_allow_invalid_certificates": kwargs.get("tlsAllowInvalidCertificates", False),
        "tls_allow_invalid_hostnames": kwargs.get("tlsAllowInvalidHostnames", False),
        "tls_ca_file": kwargs.get("tlsCAFile"),
        "tls_cert_file": kwargs.get("tlsCertificateFile"),
        "tls_certificate_key_file": kwargs.get("tlsCertificateKeyFile"),
    }


# =============================================================================
# FFI Callbacks - module level to avoid GC issues
# =============================================================================


# Defined here and imported by async_client (the async client shares the
# callback and converter definitions).


@ffi.callback("void(void*, const InsertOneResult*, const Error*)")
def _insert_one_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, const InsertManyResult*, const Error*)")
def _insert_many_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, const BulkWriteResult*, const Error*)")
def _bulk_write_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, const CursorResult*, const Error*)")
def _find_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, const OwnedBson*, const Error*)")
def _command_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, const Error*)")
def _void_cb(userdata, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(None, error_ptr)


@ffi.callback("void(void*, const UpdateResult*, const Error*)")
def _update_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, const DeleteResult*, const Error*)")
def _delete_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback("void(void*, uint64_t, const Error*)")
def _count_cb(userdata, count, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(count, error_ptr)


@ffi.callback("void(void*, const DistinctResult*, const Error*)")
def _distinct_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


# =============================================================================
# Result Converters (shared with async_client)
# =============================================================================


def _convert_insert_one(result_ptr, codec_options: CodecOptions):
    """Convert FFI InsertOneResult to inserted_id."""
    if result_ptr == ffi.NULL:
        return None
    bv = result_ptr.inserted_id
    if bv.bson_type == 0x07:  # ObjectId
        return ObjectId(ffi.buffer(bv.data, bv.len)[:])
    # Wrap other types in a doc to decode
    data = ffi.buffer(bv.data, bv.len)[:]
    elem = bytes([bv.bson_type]) + b"v\x00" + data
    doc = (4 + len(elem) + 1).to_bytes(4, "little") + elem + b"\x00"
    return bson.decode(doc, codec_options=codec_options).get("v")


def _convert_command(result_ptr, codec_options: CodecOptions) -> Dict[str, Any]:
    """Convert FFI OwnedBson to dict."""
    if result_ptr == ffi.NULL:
        return {}
    return bson.decode(ffi.buffer(result_ptr.data, result_ptr.len)[:], codec_options=codec_options)


# Waker-bridge pairs (PYTHON-6301 F4): the cheap worker-side raw capture
# (a copy — the FFI's result buffers die with the callback) and the
# loop-side conversion for the async ops whose conversion is the expensive
# part (the BSON decode). Only the async client uses these.


def _raw_command(result_ptr) -> bytes:
    if result_ptr == ffi.NULL:
        return b""
    return ffi.buffer(result_ptr.data, result_ptr.len)[:]


def _convert_command_raw(raw: bytes, codec_options: CodecOptions) -> Dict[str, Any]:
    return bson.decode(raw, codec_options=codec_options) if raw else {}


def _raw_find(result_ptr):
    """Capture a CursorResult as (cursor_handle, exhausted, raw batch bytes)."""
    if result_ptr == ffi.NULL:
        return None, True, b""
    cursor = result_ptr.cursor
    exhausted = result_ptr.exhausted
    batch = result_ptr.first_batch
    if batch.data == ffi.NULL or batch.len == 0:
        return cursor, exhausted, b""
    return (
        cursor,
        exhausted,
        _rbson._copy_docs_from_ptrs(cast_to_int(batch.data), batch.len),
    )


def _convert_find_raw(raw, codec_options: CodecOptions):
    cursor, exhausted, buffer = raw
    docs = _rbson._decode_all(buffer, codec_options) if buffer else []
    return cursor, exhausted, docs


def _raw_get_more(result):
    """Capture a getMore callback's (exhausted, BsonArray) as (exhausted, bytes)."""
    exhausted, batch = result
    if batch.data == ffi.NULL or batch.len == 0:
        return exhausted, b""
    return (
        exhausted,
        _rbson._copy_docs_from_ptrs(cast_to_int(batch.data), batch.len),
    )


def _convert_get_more_raw(raw, codec_options: CodecOptions):
    exhausted, buffer = raw
    return exhausted, (_rbson._decode_all(buffer, codec_options) if buffer else [])


def _command_waker(codec_options: CodecOptions) -> WakerOps:
    return WakerOps(_raw_command, lambda raw: _convert_command_raw(raw, codec_options))


def _find_waker(codec_options: CodecOptions) -> WakerOps:
    return WakerOps(_raw_find, lambda raw: _convert_find_raw(raw, codec_options))


def _get_more_waker(codec_options: CodecOptions) -> WakerOps:
    return WakerOps(_raw_get_more, lambda raw: _convert_get_more_raw(raw, codec_options))


def _convert_find(result_ptr, codec_options: CodecOptions):
    """Convert FFI CursorResult to (cursor_handle, exhausted, docs)."""
    if result_ptr == ffi.NULL:
        return None, True, []
    cursor = result_ptr.cursor
    exhausted = result_ptr.exhausted
    batch = result_ptr.first_batch
    docs = []
    if batch.data != ffi.NULL and batch.len > 0:
        # Batch decode on the native side: first_batch.data is an array of
        # per-document pointers (PYTHON-6301).
        data_ptr = cast_to_int(batch.data)
        docs = _rbson._decode_all_from_ptrs(data_ptr, batch.len, codec_options)
    return cursor, exhausted, docs


def _bson_value_to_python(bv, codec_options: CodecOptions) -> Any:
    """Convert an FFI OwnedBsonValue to a Python value."""
    if bv.bson_type == 0:
        return None
    if bv.bson_type == 0x07:
        return ObjectId(ffi.buffer(bv.data, bv.len)[:])
    # Wrap the raw value in a one-element document and decode it.
    data = ffi.buffer(bv.data, bv.len)[:]
    elem = bytes([bv.bson_type]) + b"v\x00" + data
    doc = (4 + len(elem) + 1).to_bytes(4, "little") + elem + b"\x00"
    return bson.decode(doc, codec_options=codec_options).get("v")


def _convert_update(result_ptr, codec_options: CodecOptions):
    """Convert FFI UpdateResult to a pymongo UpdateResult."""
    from pymongo.results import UpdateResult

    if result_ptr == ffi.NULL:
        return UpdateResult({"n": 0, "nModified": 0}, True)
    upserted_id = _bson_value_to_python(result_ptr.upserted_id, codec_options)
    raw = {
        "n": result_ptr.matched_count,
        "nModified": result_ptr.modified_count,
    }
    if upserted_id is not None:
        raw["upserted"] = upserted_id
    return UpdateResult(raw, True)


def _convert_delete(result_ptr, codec_options: CodecOptions):
    """Convert FFI DeleteResult to a pymongo DeleteResult."""
    from pymongo.results import DeleteResult

    if result_ptr == ffi.NULL:
        return DeleteResult({"n": 0}, True)
    return DeleteResult({"n": result_ptr.deleted_count}, True)


def _convert_count(result_ptr) -> int:
    """Convert FFI CountCallback's uint64 to int."""
    return int(result_ptr)


def _convert_distinct(result_ptr, codec_options: CodecOptions) -> list:
    """Convert FFI DistinctResult to a list of values."""
    values = []
    for i in range(result_ptr.len):
        bv = result_ptr.values[i]
        values.append(_bson_value_to_python(bv, codec_options))
    return values


# =============================================================================
# NativeSyncMongoClient
# =============================================================================


class NativeSyncMongoClient:
    """Native synchronous MongoDB client using FFI bindings.

    This client delegates all operations to the native driver library.
    Operations not supported by the FFI raise UnsupportedOperationError.

    Example::

        with NativeSyncMongoClient("localhost", 27017) as client:
            db = client["test"]
            coll = db["my_collection"]
            result = coll.insert_one({"x": 1})
            print(result.inserted_id)
    """

    def __init__(
        self,
        host: str = "localhost",
        port: int = 27017,
        **kwargs: Any,
    ):
        """Create a new native sync MongoDB client.

        Args:
            host: MongoDB host, host:port, or connection string.
            port: MongoDB port (ignored if host contains ":" or "://").
            **kwargs: Connection options (appName, directConnection, tls, etc.)
        """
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

    def close(self) -> None:
        """Close the client and release resources."""
        self._native.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def __getitem__(self, name: str) -> NativeSyncDatabase:
        """Get a database by name. ``client["db"]`` is equivalent to ``client.get_database("db")``."""
        return self.get_database(name)

    def __getattr__(self, name: str) -> NativeSyncDatabase:
        """Attribute-style database access (``client.db_name``)."""
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_database(name)

    @property
    def primary(self):
        """Address of the primary as a (host, port) tuple.

        The spike's replica set is single-node, so the seed is the primary.
        """
        first = self._native._hosts.split(",")[0]
        host, _, port = first.rpartition(":")
        return (host, int(port))

    @property
    def address(self):
        """Address of the connected server as a (host, port) tuple."""
        return self.primary

    def server_info(self) -> Dict[str, Any]:
        """Build the server's buildInfo response (mirrors MongoClient.server_info)."""
        return self["admin"].command({"buildInfo": 1})

    def drop_database(self, name_or_db, session: NativeSyncSession | None = None) -> None:
        """Drop a database by name (or from a database object)."""
        db_name = name_or_db.name if hasattr(name_or_db, "name") else name_or_db
        session_handle = session._handle if session else None
        bridge = SyncCallbackBridge(lambda r: None)
        self._native.drop_database(db_name, _void_cb, bridge.handle, session=session_handle)
        bridge.wait()

    def bulk_write(
        self,
        operations: Sequence,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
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

            _bulk_write(coll_for_op, operations, counts, bypass_document_validation, session)
            return ClientBulkWriteResult(counts, acknowledged=True, has_verbose_results=False)

        models = _build_bulk_write_ops(operations)
        bridge = SyncCallbackBridge(_convert_bulk_write_result)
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
        counts = bridge.wait()
        return ClientBulkWriteResult(counts, acknowledged=True, has_verbose_results=False)

    def get_database(
        self, name: str, codec_options: CodecOptions | None = None
    ) -> NativeSyncDatabase:
        """Get a database by name.

        Args:
            name: Database name.
            codec_options: Optional codec options for encoding/decoding documents.
        """
        return NativeSyncDatabase(self, name, codec_options or self._codec_options)

    def start_session(
        self,
        causal_consistency: bool = True,
        snapshot: bool = False,
        default_transaction_options: Dict[str, Any] | None = None,
    ) -> NativeSyncSession:
        """Start a new client session.

        Args:
            causal_consistency: Enable causal consistency.
            snapshot: Enable snapshot reads.
            default_transaction_options: Default options for transactions.

        Returns:
            A session object that can be used with operations.
        """
        handle = self._native.session_start(
            causal_consistency=causal_consistency,
            snapshot=snapshot,
            default_transaction_options=default_transaction_options,
        )
        return NativeSyncSession(self, handle)


# =============================================================================
# NativeSyncDatabase
# =============================================================================


class NativeSyncDatabase:
    """Native synchronous database handle."""

    def __init__(self, client: NativeSyncMongoClient, name: str, codec_options: CodecOptions):
        self._client = client
        self._name = name
        self._codec_options = codec_options

    @property
    def name(self) -> str:
        """Database name."""
        return self._name

    @property
    def client(self) -> NativeSyncMongoClient:
        """The client that owns this database."""
        return self._client

    def __getitem__(self, name: str) -> NativeSyncCollection:
        """Get a collection by name."""
        return self.get_collection(name)

    def __getattr__(self, name: str) -> NativeSyncCollection:
        """Attribute-style collection access (``db.collection_name``)."""
        if name.startswith("_"):
            raise AttributeError(name)
        return self.get_collection(name)

    def get_collection(
        self, name: str, codec_options: CodecOptions | None = None
    ) -> NativeSyncCollection:
        """Get a collection by name."""
        return NativeSyncCollection(self, name, codec_options or self._codec_options)

    def command(
        self,
        command: str | Mapping[str, Any],
        value: Any = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Run a database command.

        Args:
            command: Command name (string) or command document.
            value: Value for the command when `command` is a string
                (mirrors Database.command, e.g. ``command("getParameter", "*")``).
            **kwargs: Additional command arguments.

        Returns:
            Command result document.
        """
        if isinstance(command, str):
            cmd_doc = {command: value if value is not None else 1, **kwargs}
        else:
            cmd_doc = dict(command)
            cmd_doc.update(kwargs)

        cmd_bytes = bson.encode(cmd_doc, codec_options=self._codec_options)

        # Synchronous no-callback entry point (PYTHON-6301): the async
        # client keeps the callback bridge; the sync client blocks inline,
        # skipping the bridge's condvar park/unpark and the callback
        # thread's GIL handoff.
        result_bytes = self._client._native.run_command_sync(self._name, cmd_bytes)
        return bson.decode(result_bytes, codec_options=self._codec_options)

    def drop(self) -> None:
        """Drop this database."""
        bridge = SyncCallbackBridge(lambda r: None)
        self._client._native.drop_database(self._name, _void_cb, bridge.handle)
        bridge.wait()

    def create_collection(self, name: str, **kwargs) -> NativeSyncCollection:
        """Explicitly create a collection; returns the collection handle."""
        self.command({"create": name})
        return self.get_collection(name)

    def drop_collection(self, name_or_coll, session: NativeSyncSession | None = None) -> None:
        """Drop a collection by name (or from a collection object)."""
        coll_name = name_or_coll.name if hasattr(name_or_coll, "name") else name_or_coll
        self.get_collection(coll_name).drop(session=session)


# =============================================================================
# NativeSyncCollection
# =============================================================================


class NativeSyncCollection:
    """Native synchronous collection handle."""

    def __init__(self, database: NativeSyncDatabase, name: str, codec_options: CodecOptions):
        self._database = database
        self._name = name
        self._codec_options = codec_options

    @property
    def name(self) -> str:
        """Collection name."""
        return self._name

    @property
    def database(self) -> NativeSyncDatabase:
        """The database that owns this collection."""
        return self._database

    @property
    def full_name(self) -> str:
        """Full namespace (database.collection)."""
        return f"{self._database.name}.{self._name}"

    # -------------------------------------------------------------------------
    # Insert Operations
    # -------------------------------------------------------------------------

    def insert_one(
        self,
        document: Mapping[str, Any],
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> InsertOneResult:
        """Insert a single document.

        Args:
            document: The document to insert.
            bypass_document_validation: If True, skip document validation.
            session: Optional client session for transaction support.

        Returns:
            InsertOneResult with inserted_id.
        """
        # Add _id if not present
        doc = dict(document)
        if "_id" not in doc:
            doc["_id"] = ObjectId()

        doc_bytes = bson.encode(doc, codec_options=self._codec_options)
        session_handle = session._handle if session else None

        # Synchronous no-callback entry point (PYTHON-6301); see
        # NativeSyncDatabase.command.
        bson_type, id_bytes = self._database._client._native.insert_one_sync(
            self._database.name,
            self._name,
            doc_bytes,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
        )
        # Decode the returned _id value (same wire format the callback
        # converters use: ObjectId bytes raw, other types wrapped in a
        # one-field document).
        if bson_type == 0x07:  # ObjectId
            inserted_id = ObjectId(id_bytes)
        else:
            elem = bytes([bson_type]) + b"v\x00" + id_bytes
            wrapped = (4 + len(elem) + 1).to_bytes(4, "little") + elem + b"\x00"
            inserted_id = bson.decode(wrapped, codec_options=self._codec_options).get("v")
        return InsertOneResult(inserted_id or doc["_id"], acknowledged=True)

    def insert_many(
        self,
        documents: Sequence[Mapping[str, Any]],
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> InsertManyResult:
        """Insert multiple documents.

        Args:
            documents: Sequence of documents to insert.
            ordered: If True, stop on first error.
            bypass_document_validation: If True, skip document validation.
            session: Optional client session for transaction support.

        Returns:
            InsertManyResult with inserted_ids.
        """
        # Add _ids if not present (must happen in Python to track inserted_ids)
        # Modify documents in place like PyMongo does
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

        bridge = SyncCallbackBridge(lambda r: None)  # IDs already tracked client-side
        self._database._client._native.insert_many(
            self._database.name,
            self._name,
            buffer,
            pointer_list,
            _insert_many_cb,
            bridge.handle,
            bridge._refs,  # keepalive
            ordered=ordered,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
        )
        bridge.wait()  # We already have the IDs from preparation
        return InsertManyResult(list(id_list), acknowledged=True)

    # -------------------------------------------------------------------------
    # Find Operations
    # -------------------------------------------------------------------------

    def find_one(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> Dict[str, Any] | None:
        """Find a single document.

        Args:
            filter: Query filter.
            session: Optional client session for transaction support.
            **kwargs: Additional options (projection, sort, etc.)

        Returns:
            The document, or None if not found.
        """
        # Fast path: the synchronous no-callback entry point (PYTHON-6301)
        # covers the common filter/projection/sort cases in one round trip
        # with no cursor machinery and no bridge.
        if set(kwargs) <= {"projection", "sort"}:
            filter_doc = filter or {}
            filter_bytes = bson.encode(filter_doc, codec_options=self._codec_options)

            projection_bytes = None
            if kwargs.get("projection"):
                projection_bytes = bson.encode(
                    kwargs["projection"], codec_options=self._codec_options
                )

            sort_bytes = None
            if kwargs.get("sort"):
                sort_spec = kwargs["sort"]
                sort_doc = dict(sort_spec) if isinstance(sort_spec, list) else sort_spec
                sort_bytes = bson.encode(sort_doc, codec_options=self._codec_options)

            session_handle = session._handle if session else None
            raw = self._database._client._native.find_one_sync(
                self._database.name,
                self._name,
                filter_bytes,
                projection=projection_bytes,
                sort=sort_bytes,
                session=session_handle,
            )
            if raw is None:
                return None
            return bson.decode(raw, codec_options=self._codec_options)

        # Fallback: exotic options go through the cursor path.
        for doc in self.find(filter, limit=1, session=session, **kwargs):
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
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> NativeSyncCursor:
        """Find documents matching a filter.

        Args:
            filter: Query filter.
            projection: Fields to include/exclude.
            skip: Number of documents to skip.
            limit: Maximum documents to return.
            sort: Sort specification.
            batch_size: Number of documents per batch.
            session: Optional client session for transaction support.

        Returns:
            Cursor to iterate over results.
        """
        filter_doc = filter or {}
        filter_bytes = bson.encode(filter_doc, codec_options=self._codec_options)

        proj_bytes = None
        if projection:
            proj_bytes = bson.encode(projection, codec_options=self._codec_options)

        sort_bytes = None
        if sort:
            # Convert list of tuples to dict
            sort_doc = dict(sort) if isinstance(sort, list) else sort
            sort_bytes = bson.encode(sort_doc, codec_options=self._codec_options)

        session_handle = session._handle if session else None

        bridge = SyncCallbackBridge(lambda r: _convert_find(r, self._codec_options))
        self._database._client._native.find(
            self._database.name,
            self._name,
            filter_bytes,
            _find_cb,
            bridge.handle,
            projection=proj_bytes,
            sort=sort_bytes,
            skip=skip,
            limit=limit,
            batch_size=batch_size,
            session=session_handle,
        )
        cursor_handle, exhausted, first_batch = bridge.wait()
        return NativeSyncCursor(
            self._database._client._native,
            cursor_handle,
            exhausted,
            first_batch,
            self._codec_options,
            session_handle,
        )

    # -------------------------------------------------------------------------
    # Drop
    # -------------------------------------------------------------------------

    def drop(self, session: NativeSyncSession | None = None) -> None:
        """Drop this collection.

        Args:
            session: Optional client session for transaction support.
        """
        session_handle = session._handle if session else None
        bridge = SyncCallbackBridge(lambda r: None)
        self._database._client._native.drop_collection(
            self._database.name, self._name, _void_cb, bridge.handle, session=session_handle
        )
        bridge.wait()

    def create_index(self, keys, session: NativeSyncSession | None = None, **kwargs: Any) -> str:
        """Create a single index; returns the index name.

        `keys` is a field name (ascending) or a list of (field, direction)
        pairs, mirroring the common single-key case the benchmarks use.
        """
        from bson import SON

        if isinstance(keys, str):
            key_doc = SON([(keys, 1)])
            name = f"{keys}_1"
        else:
            key_doc = SON(keys)
            name = "_".join(f"{k}_{v}" for k, v in keys)
        session_handle = session._handle if session else None
        cmd_doc = SON(
            [
                ("createIndexes", self._name),
                ("indexes", [SON([("key", key_doc), ("name", name)])]),
            ]
        )
        self._database.command(cmd_doc)
        return name

    # -------------------------------------------------------------------------
    # Update / Delete / Aggregate / Count / Distinct
    # -------------------------------------------------------------------------

    def update_one(
        self,
        filter: Mapping[str, Any] | None = None,
        update: Mapping[str, Any] | List | None = None,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ):
        """Update a single document matching the filter."""
        return self._update(
            filter,
            update,
            many=False,
            upsert=upsert,
            bypass_document_validation=bypass_document_validation,
            session=session,
        )

    def update_many(
        self,
        filter: Mapping[str, Any] | None = None,
        update: Mapping[str, Any] | List | None = None,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ):
        """Update all documents matching the filter."""
        return self._update(
            filter,
            update,
            many=True,
            upsert=upsert,
            bypass_document_validation=bypass_document_validation,
            session=session,
        )

    def _update(
        self,
        filter_doc,
        update,
        many: bool,
        upsert: bool,
        bypass_document_validation: bool,
        session,
    ):
        if isinstance(update, list):
            update_doc = None
            pipeline = [bson.encode(stage, codec_options=self._codec_options) for stage in update]
        else:
            update_doc = bson.encode(update or {}, codec_options=self._codec_options)
            pipeline = []

        filter_bytes = bson.encode(filter_doc or {}, codec_options=self._codec_options)
        session_handle = session._handle if session else None
        keepalive: list = []

        bridge = SyncCallbackBridge(lambda r: _convert_update(r, self._codec_options))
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
        return bridge.wait()

    def replace_one(
        self,
        filter: Mapping[str, Any] | None = None,
        replacement: Mapping[str, Any] | None = None,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ):
        """Replace a single document matching the filter."""
        filter_bytes = bson.encode(filter or {}, codec_options=self._codec_options)
        replacement_bytes = bson.encode(replacement or {}, codec_options=self._codec_options)
        session_handle = session._handle if session else None

        bridge = SyncCallbackBridge(lambda r: _convert_update(r, self._codec_options))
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
        return bridge.wait()

    def delete_one(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ):
        """Delete a single document matching the filter."""
        return self._delete(filter, many=False, session=session)

    def delete_many(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ):
        """Delete all documents matching the filter."""
        return self._delete(filter, many=True, session=session)

    def _delete(self, filter_doc, many: bool, session):
        filter_bytes = bson.encode(filter_doc or {}, codec_options=self._codec_options)
        session_handle = session._handle if session else None

        bridge = SyncCallbackBridge(lambda r: _convert_delete(r, self._codec_options))
        self._database._client._native.delete(
            self._database.name,
            self._name,
            filter_bytes,
            _delete_cb,
            bridge.handle,
            many=many,
            session=session_handle,
        )
        return bridge.wait()

    def aggregate(
        self,
        pipeline: List,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> NativeSyncCursor:
        """Run an aggregation pipeline against this collection."""
        pipeline_bytes = [
            bson.encode(stage, codec_options=self._codec_options) for stage in pipeline
        ]
        session_handle = session._handle if session else None
        keepalive: list = []

        bridge = SyncCallbackBridge(lambda r: _convert_find(r, self._codec_options))
        self._database._client._native.aggregate(
            self._database.name,
            self._name,
            pipeline_bytes,
            _find_cb,
            bridge.handle,
            session=session_handle,
            keepalive=keepalive,
        )
        cursor_handle, exhausted, first_batch = bridge.wait()
        return NativeSyncCursor(
            self._database._client._native,
            cursor_handle,
            exhausted,
            first_batch,
            self._codec_options,
            session_handle,
        )

    def count_documents(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> int:
        """Count documents matching the filter."""
        filter_bytes = bson.encode(filter, codec_options=self._codec_options) if filter else None
        session_handle = session._handle if session else None

        bridge = SyncCallbackBridge(_convert_count)
        self._database._client._native.count_documents(
            self._database.name,
            self._name,
            filter_bytes,
            _count_cb,
            bridge.handle,
            session=session_handle,
        )
        return bridge.wait()

    def distinct(
        self,
        key: str,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> list:
        """Find the distinct values of a field."""
        filter_bytes = bson.encode(filter, codec_options=self._codec_options) if filter else None
        session_handle = session._handle if session else None

        bridge = SyncCallbackBridge(lambda r: _convert_distinct(r, self._codec_options))
        self._database._client._native.distinct(
            self._database.name,
            self._name,
            key,
            filter_bytes,
            _distinct_cb,
            bridge.handle,
            session=session_handle,
        )
        return bridge.wait()

    def bulk_write(
        self,
        operations: Sequence,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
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
            _bulk_write(
                lambda op: self,
                operations,
                counts,
                bypass_document_validation=bypass_document_validation,
                session=session,
            )
            return BulkWriteResult(counts, acknowledged=True)

        models = _build_bulk_write_ops(operations, default_ns=self.full_name)
        bridge = SyncCallbackBridge(_convert_bulk_write_result)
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
        counts = bridge.wait()
        return BulkWriteResult(counts, acknowledged=True)


# =============================================================================
# Bulk write fan-out (shared by collection and client bulk_write)
# =============================================================================


def _build_bulk_write_ops(operations, default_ns=None):
    """Encode bulk_write operations to FFI model documents.

    Each operation carries a namespace: either its own (client-level
    semantics) or the caller's default_ns (collection-level bulk_write).
    The models follow the server bulkWrite op shape (see ffi/bulk_write.rs):
    one of the "insert"/"update"/"replace"/"delete" keys plus "ns".
    """
    from pymongo.collation import validate_collation_or_none
    from pymongo.operations import DeleteMany, UpdateMany

    ops = []
    for op in operations:
        ns = getattr(op, "_namespace", None) or default_ns
        if not ns:
            raise UnsupportedOperationError("client bulk_write operations must carry a namespace")
        if isinstance(op, InsertOne):
            doc = {"ns": ns, "insert": -1, "document": op._doc}
        elif isinstance(op, (UpdateOne, UpdateMany)):
            doc = {
                "ns": ns,
                "update": -1,
                "filter": op._filter,
                "updateMods": op._doc,
                "multi": isinstance(op, UpdateMany),
            }
            if op._upsert is not None:
                doc["upsert"] = op._upsert
            if op._collation is not None:
                doc["collation"] = validate_collation_or_none(op._collation)
            if getattr(op, "_array_filters", None) is not None:
                doc["arrayFilters"] = op._array_filters
            if op._hint is not None:
                doc["hint"] = op._hint
            if getattr(op, "_sort", None) is not None and not isinstance(op, UpdateMany):
                doc["sort"] = op._sort
        elif isinstance(op, ReplaceOne):
            doc = {
                "ns": ns,
                "replace": -1,
                "filter": op._filter,
                "replacement": op._doc,
            }
            if op._upsert is not None:
                doc["upsert"] = op._upsert
            if op._collation is not None:
                doc["collation"] = validate_collation_or_none(op._collation)
            if op._hint is not None:
                doc["hint"] = op._hint
            if op._sort is not None:
                doc["sort"] = op._sort
        elif isinstance(op, (DeleteOne, DeleteMany)):
            doc = {
                "ns": ns,
                "delete": -1,
                "filter": op._filter,
                "multi": isinstance(op, DeleteMany),
            }
            if op._collation is not None:
                doc["collation"] = validate_collation_or_none(op._collation)
            if op._hint is not None:
                doc["hint"] = op._hint
        else:
            raise UnsupportedOperationError(
                f"{type(op).__name__} is not supported by native bulk_write"
            )
        ops.append(bson.encode(doc))
    return ops


def _convert_bulk_write_result(result_ptr):
    """Convert the FFI BulkWriteResult to the _BulkWriteResultBase dict."""
    return {
        "nInserted": result_ptr.inserted_count,
        "nMatched": result_ptr.matched_count,
        "nModified": result_ptr.modified_count,
        "nRemoved": result_ptr.deleted_count,
        "nUpserted": result_ptr.upserted_count,
    }


def _apply_bulk_op(coll, op, counts, bypass_document_validation=False, session=None):
    """Apply one non-insert bulk operation model against a native collection."""
    if isinstance(op, InsertOne):
        raise UnsupportedOperationError("inserts go through the batching fan-out")
    elif isinstance(op, UpdateOne):
        result = coll._update(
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
        result = coll.replace_one(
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
        result = coll._delete(op._filter, many=False, session=session)
        counts["nRemoved"] += result.deleted_count
    else:
        raise UnsupportedOperationError(
            f"{type(op).__name__} is not supported by native bulk_write"
        )


def _bulk_write(coll_for_op, operations, counts, bypass_document_validation=False, session=None):
    """Fan out bulk operations, batching consecutive inserts.

    The FFI has no bulk_write entry point, but per-operation round trips
    would misrepresent the stack (ten thousand sequential inserts versus
    one batched command). Consecutive InsertOne models resolved to the
    same namespace therefore go through insert_many — the same batched
    path as TestSmallDocBulkInsert's healthy number.
    """
    pending: list = []
    pending_ns = None

    def flush() -> None:
        nonlocal pending, pending_ns, pending_coll
        if pending:
            pending_coll.insert_many(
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
                flush()
            pending.append(op)
            pending_ns = ns
            pending_coll = coll
        else:
            flush()
            _apply_bulk_op(coll_for_op(op), op, counts, bypass_document_validation, session)
    flush()


# =============================================================================
# NativeSyncCursor
# =============================================================================


@ffi.callback("void(void*, bool, BsonArray, const Error*)")
def _get_more_cb(userdata, exhausted, data, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete((exhausted, data), error_ptr)


class NativeSyncCursor:
    """Native synchronous cursor for iterating find results."""

    def __init__(
        self,
        native_client: NativeClient,
        cursor_handle,
        exhausted: bool,
        first_batch: List[Dict[str, Any]],
        codec_options: CodecOptions,
        session_handle=None,
    ):
        self._native = native_client
        self._cursor = cursor_handle
        self._exhausted = exhausted
        self._buffer = first_batch  # Use list directly, no copy
        self._index = 0
        self._codec_options = codec_options
        self._session = session_handle
        self._closed = False

    def __iter__(self) -> NativeSyncCursor:
        return self

    def __next__(self) -> Dict[str, Any]:
        if self._index < len(self._buffer):
            doc = self._buffer[self._index]
            self._buffer[self._index] = None  # Allow GC
            self._index += 1
            return doc

        if self._exhausted or self._closed:
            raise StopIteration

        self._fetch_batch()

        if self._index < len(self._buffer):
            doc = self._buffer[self._index]
            self._buffer[self._index] = None  # Allow GC
            self._index += 1
            return doc

        raise StopIteration

    def _fetch_batch(self) -> None:
        """Fetch the next batch from the server."""
        if self._exhausted or self._closed or self._cursor == ffi.NULL:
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

        bridge = SyncCallbackBridge(convert)
        self._native.cursor_get_more(
            self._cursor, _get_more_cb, bridge.handle, session=self._session
        )
        self._exhausted, new_docs = bridge.wait()
        # Replace buffer with new batch
        self._buffer = new_docs
        self._index = 0

    def close(self) -> None:
        """Close the cursor."""
        if not self._closed and self._cursor != ffi.NULL:
            self._native.cursor_close(self._cursor)
            self._closed = True

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def to_list(self) -> List[Dict[str, Any]]:
        """Return all remaining documents as a list."""
        return list(self)


# =============================================================================
# NativeSyncSession
# =============================================================================


@ffi.callback("void(void*, const Error*)")
def _txn_cb(userdata, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(None, error_ptr)


class NativeSyncSession:
    """Native synchronous client session for transactions."""

    def __init__(self, client: NativeSyncMongoClient, handle):
        self._client = client
        self._handle = handle
        self._ended = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.end_session()

    @property
    def session_id(self):
        """The session ID."""
        return self._handle

    def end_session(self) -> None:
        """End the session."""
        if not self._ended and self._handle is not None:
            self._client._native.session_end(self._handle)
            self._ended = True

    def start_transaction(self, options: Dict[str, Any] | None = None) -> None:
        """Start a new transaction.

        Args:
            options: Transaction options dict with read_concern, write_concern,
                     read_preference, max_commit_time_ms.

        Raises:
            OperationFailure: If transactions are not supported (e.g., standalone server).
        """
        bridge = SyncCallbackBridge(lambda r: None)
        self._client._native.session_start_transaction(
            self._handle, _txn_cb, bridge.handle, options=options
        )
        bridge.wait()

    def commit_transaction(self) -> None:
        """Commit the current transaction."""
        bridge = SyncCallbackBridge(lambda r: None)
        self._client._native.session_commit_transaction(self._handle, _txn_cb, bridge.handle)
        bridge.wait()

    def abort_transaction(self) -> None:
        """Abort the current transaction."""
        bridge = SyncCallbackBridge(lambda r: None)
        self._client._native.session_abort_transaction(self._handle, _txn_cb, bridge.handle)
        bridge.wait()
