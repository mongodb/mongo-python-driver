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

from typing import Any, Dict, List, Mapping, Optional, Sequence, Union

import bson
from bson import ObjectId
from bson.codec_options import CodecOptions, DEFAULT_CODEC_OPTIONS
from bson.raw_bson import RawBSONDocument

from pymongo.results import InsertOneResult, InsertManyResult
from pymongo.native_bindings._client import NativeClient
from pymongo.native_bindings._callbacks import SyncCallbackBridge
from pymongo.native_bindings._ffi import ffi, cast_to_int

# Rust-backed batch encode/decode hot paths (PYTHON-6301). The _rbson
# codec provides the batch entry points the prototype got from
# pymongo._cnative: _encode_docs_contiguous, _decode_all_from_ptrs.
import _rbson


class UnsupportedOperationError(Exception):
    """Raised when an operation is not supported by the native driver FFI."""
    pass


def _read_preference_to_mode(rp) -> int:
    """Convert a ReadPreference to FFI mode integer."""
    if rp is None:
        return 0  # Primary
    if isinstance(rp, int):
        return rp
    # Handle ReadPreference objects
    if hasattr(rp, 'mode'):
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

@ffi.callback('void(void*, const InsertOneResult*, const Error*)')
def _insert_one_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback('void(void*, const InsertManyResult*, const Error*)')
def _insert_many_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback('void(void*, const CursorResult*, const Error*)')
def _find_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback('void(void*, const OwnedBson*, const Error*)')
def _command_cb(userdata, result_ptr, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(result_ptr, error_ptr)


@ffi.callback('void(void*, const Error*)')
def _void_cb(userdata, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(None, error_ptr)


# =============================================================================
# Result Converters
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


def _convert_insert_many(result_ptr, codec_options: CodecOptions) -> Dict[int, Any]:
    """Convert FFI InsertManyResult to dict of inserted IDs."""
    if result_ptr == ffi.NULL:
        return {}
    ids = {}
    for i in range(result_ptr.inserted_ids_len):
        item = result_ptr.inserted_ids[i]
        bv = item.id
        if bv.bson_type == 0x07:
            ids[item.index] = ObjectId(ffi.buffer(bv.data, bv.len)[:])
        else:
            data = ffi.buffer(bv.data, bv.len)[:]
            elem = bytes([bv.bson_type]) + b"v\x00" + data
            doc = (4 + len(elem) + 1).to_bytes(4, "little") + elem + b"\x00"
            ids[item.index] = bson.decode(doc, codec_options=codec_options).get("v")
    return ids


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


def _convert_command(result_ptr, codec_options: CodecOptions) -> Dict[str, Any]:
    """Convert FFI OwnedBson to dict."""
    if result_ptr == ffi.NULL:
        return {}
    return bson.decode(ffi.buffer(result_ptr.data, result_ptr.len)[:], codec_options=codec_options)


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

        self._native = NativeClient(hosts, **_build_native_client_kwargs(kwargs))
        self._codec_options = kwargs.get("codec_options", DEFAULT_CODEC_OPTIONS)

    def close(self) -> None:
        """Close the client and release resources."""
        self._native.close()

    def __enter__(self) -> "NativeSyncMongoClient":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def __getitem__(self, name: str) -> "NativeSyncDatabase":
        """Get a database by name. ``client["db"]`` is equivalent to ``client.get_database("db")``."""
        return self.get_database(name)

    def get_database(self, name: str, codec_options: Optional[CodecOptions] = None) -> "NativeSyncDatabase":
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
        default_transaction_options: Optional[Dict[str, Any]] = None,
    ) -> "NativeSyncSession":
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

    def __getitem__(self, name: str) -> "NativeSyncCollection":
        """Get a collection by name."""
        return self.get_collection(name)

    def get_collection(self, name: str, codec_options: Optional[CodecOptions] = None) -> "NativeSyncCollection":
        """Get a collection by name."""
        return NativeSyncCollection(self, name, codec_options or self._codec_options)

    def command(self, command: Union[str, Mapping[str, Any]], **kwargs: Any) -> Dict[str, Any]:
        """Run a database command.

        Args:
            command: Command name (string) or command document.
            **kwargs: Additional command arguments.

        Returns:
            Command result document.
        """
        if isinstance(command, str):
            cmd_doc = {command: 1, **kwargs}
        else:
            cmd_doc = dict(command)
            cmd_doc.update(kwargs)

        cmd_bytes = bson.encode(cmd_doc, codec_options=self._codec_options)

        bridge = SyncCallbackBridge(lambda r: _convert_command(r, self._codec_options))
        self._client._native.run_command(self._name, cmd_bytes, _command_cb, bridge.handle)
        return bridge.wait()

    def drop(self) -> None:
        """Drop this database."""
        bridge = SyncCallbackBridge(lambda r: None)
        self._client._native.drop_database(self._name, _void_cb, bridge.handle)
        bridge.wait()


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
        session: Optional["NativeSyncSession"] = None,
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

        bridge = SyncCallbackBridge(lambda r: _convert_insert_one(r, self._codec_options))
        self._database._client._native.insert_one(
            self._database.name,
            self._name,
            doc_bytes,
            _insert_one_cb,
            bridge.handle,
            bypass_document_validation=bypass_document_validation,
            session=session_handle,
        )
        inserted_id = bridge.wait()
        return InsertOneResult(inserted_id or doc["_id"], acknowledged=True)

    def insert_many(
        self,
        documents: Sequence[Mapping[str, Any]],
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: Optional["NativeSyncSession"] = None,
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

        bridge = SyncCallbackBridge(lambda r: _convert_insert_many(r, self._codec_options))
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
        filter: Optional[Mapping[str, Any]] = None,
        session: Optional["NativeSyncSession"] = None,
        **kwargs: Any,
    ) -> Optional[Dict[str, Any]]:
        """Find a single document.

        Args:
            filter: Query filter.
            session: Optional client session for transaction support.
            **kwargs: Additional options (projection, sort, etc.)

        Returns:
            The document, or None if not found.
        """
        for doc in self.find(filter, limit=1, session=session, **kwargs):
            return doc
        return None

    def find(
        self,
        filter: Optional[Mapping[str, Any]] = None,
        projection: Optional[Mapping[str, Any]] = None,
        skip: int = 0,
        limit: int = 0,
        sort: Optional[List] = None,
        batch_size: int = -1,
        session: Optional["NativeSyncSession"] = None,
        **kwargs: Any,
    ) -> "NativeSyncCursor":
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

    def drop(self, session: Optional["NativeSyncSession"] = None) -> None:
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

    # -------------------------------------------------------------------------
    # Unsupported Operations
    # -------------------------------------------------------------------------

    def update_one(self, *args, **kwargs):
        raise UnsupportedOperationError("update_one not yet supported in native FFI")

    def update_many(self, *args, **kwargs):
        raise UnsupportedOperationError("update_many not yet supported in native FFI")

    def delete_one(self, *args, **kwargs):
        raise UnsupportedOperationError("delete_one not yet supported in native FFI")

    def delete_many(self, *args, **kwargs):
        raise UnsupportedOperationError("delete_many not yet supported in native FFI")

    def aggregate(self, *args, **kwargs):
        raise UnsupportedOperationError("aggregate not yet supported in native FFI")

    def count_documents(self, *args, **kwargs):
        raise UnsupportedOperationError("count_documents not yet supported in native FFI")

    def distinct(self, *args, **kwargs):
        raise UnsupportedOperationError("distinct not yet supported in native FFI")


# =============================================================================
# NativeSyncCursor
# =============================================================================

@ffi.callback('void(void*, bool, BsonArray, const Error*)')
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

    def __iter__(self) -> "NativeSyncCursor":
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
        self._native.cursor_get_more(self._cursor, _get_more_cb, bridge.handle, session=self._session)
        self._exhausted, new_docs = bridge.wait()
        # Replace buffer with new batch
        self._buffer = new_docs
        self._index = 0

    def close(self) -> None:
        """Close the cursor."""
        if not self._closed and self._cursor != ffi.NULL:
            self._native.cursor_close(self._cursor)
            self._closed = True

    def __enter__(self) -> "NativeSyncCursor":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def to_list(self) -> List[Dict[str, Any]]:
        """Return all remaining documents as a list."""
        return list(self)


# =============================================================================
# NativeSyncSession
# =============================================================================

@ffi.callback('void(void*, const Error*)')
def _txn_cb(userdata, error_ptr):
    bridge = ffi.from_handle(userdata)
    bridge.on_complete(None, error_ptr)


class NativeSyncSession:
    """Native synchronous client session for transactions."""

    def __init__(self, client: NativeSyncMongoClient, handle):
        self._client = client
        self._handle = handle
        self._ended = False

    def __enter__(self) -> "NativeSyncSession":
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

    def start_transaction(self, options: Optional[Dict[str, Any]] = None) -> None:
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
