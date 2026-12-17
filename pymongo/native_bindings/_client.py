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

"""Native client wrapper for libmongocore.

This is a callback-based, sync/async agnostic client. The caller provides
callbacks that are invoked when operations complete. Use AsyncCallbackBridge
or SyncCallbackBridge to integrate with async/await or blocking patterns.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Dict

from pymongo.native_bindings._errors import convert_error
from pymongo.native_bindings._ffi import ffi, get_lib
from pymongo.native_bindings._marshalling import BsonMarshaller

# Callbacks whose operation never completed (timeout paths). cffi zeroes
# a GC'd callback, so a late invocation from the Rust core must find the
# Python object alive (PYTHON-6301).
_PENDING_CALLBACKS: list = []

if TYPE_CHECKING:
    from collections.abc import Callable


class NativeClient:
    """Low-level native MongoDB client wrapper.

    This client is callback-based and does not use async/await directly.
    Operations accept a callback that is invoked when the operation completes.
    """

    def __init__(
        self,
        hosts: str,
        *,
        # Connection settings
        app_name: str | None = None,
        compressors: str | None = None,  # Comma-separated: "zstd,snappy,zlib"
        direct_connection: bool = False,
        load_balanced: bool = False,
        max_pool_size: int = -1,
        min_pool_size: int = -1,
        max_idle_time_ms: int = -1,
        connect_timeout_ms: int = -1,
        socket_timeout_ms: int = -1,
        server_selection_timeout_ms: int = -1,
        local_threshold_ms: int = -1,
        heartbeat_frequency_ms: int = -1,
        replica_set: str | None = None,
        read_preference_mode: int = 0,  # 0 = primary
        srv_service_name: str | None = None,
        srv_max_hosts: int = -1,
        # Auth settings
        username: str | None = None,
        password: str | None = None,
        auth_source: str | None = None,
        auth_mechanism: str | None = None,
        # TLS settings
        tls: bool = False,
        tls_allow_invalid_certificates: bool = False,
        tls_allow_invalid_hostnames: bool = False,
        tls_ca_file: str | None = None,
        tls_cert_file: str | None = None,
        tls_certificate_key_file: str | None = None,
        # Command monitoring
        event_listeners: list | None = None,
    ):
        """Create a new native client.

        Args:
            hosts: Comma-separated host:port pairs (e.g., "localhost:27017").
            app_name: Application name for server logs.
            direct_connection: Connect directly to a single server.
            ... (other standard MongoDB connection options)
        """
        self._lib = get_lib()
        self._marshaller = BsonMarshaller()

        # Helper to create C strings (cffi needs ffi.new for strings)
        def cstr(s: str | None):
            if s is None:
                return ffi.NULL
            return ffi.new("char[]", s.encode("utf-8"))

        # Keep references to C strings alive for duration of client creation
        self._cstrings = []

        def keep_cstr(s: str | None):
            cs = cstr(s)
            if cs != ffi.NULL:
                self._cstrings.append(cs)
            return cs

        # Build connection settings
        conn = ffi.new("ConnectionSettings *")
        conn.hosts = keep_cstr(hosts)
        conn.app_name = keep_cstr(app_name)
        conn.compressors = keep_cstr(compressors)
        conn.direct_connection = direct_connection
        conn.load_balanced = load_balanced
        conn.max_pool_size = max_pool_size
        conn.min_pool_size = min_pool_size
        conn.max_idle_time_ms = max_idle_time_ms
        conn.connect_timeout_ms = connect_timeout_ms
        conn.socket_timeout_ms = socket_timeout_ms
        conn.server_selection_timeout_ms = server_selection_timeout_ms
        conn.local_threshold_ms = local_threshold_ms
        conn.heartbeat_frequency_ms = heartbeat_frequency_ms
        conn.replica_set = keep_cstr(replica_set)
        conn.read_preference_mode = read_preference_mode
        conn.srv_service_name = keep_cstr(srv_service_name)
        conn.srv_max_hosts = srv_max_hosts

        # Build auth settings
        auth = ffi.NULL
        if username:
            auth = ffi.new("AuthSettings *")
            auth.mechanism = keep_cstr(auth_mechanism)
            auth.username = keep_cstr(username)
            auth.password = keep_cstr(password)
            auth.source = keep_cstr(auth_source)

        # Build TLS settings
        tls_settings = ffi.NULL
        if tls or tls_ca_file or tls_cert_file or tls_certificate_key_file:
            tls_settings = ffi.new("TlsSettings *")
            tls_settings.enabled = (
                tls or bool(tls_ca_file) or bool(tls_cert_file) or bool(tls_certificate_key_file)
            )
            tls_settings.allow_invalid_certificates = tls_allow_invalid_certificates
            tls_settings.allow_invalid_hostnames = tls_allow_invalid_hostnames
            tls_settings.ca_file = keep_cstr(tls_ca_file)
            tls_settings.cert_file = keep_cstr(tls_cert_file)
            tls_settings.cert_key_file = keep_cstr(tls_certificate_key_file)

        # Command monitoring: the FFI handler is built only when the
        # client was given listeners (the base stack's event_listeners
        # option); NULL otherwise — no events are built or dispatched,
        # the zero-listener fast path. The dispatcher (and its cdata)
        # lives on this client; the FFI copies the function pointers but
        # the cdata must outlive it.
        self._event_dispatcher = None
        event_handler = ffi.NULL
        if event_listeners:
            from pymongo.native_bindings._events import NativeEventDispatcher

            self._event_dispatcher = NativeEventDispatcher(event_listeners)
            event_handler = self._event_dispatcher.handler

        # Create the client.
        error_out = ffi.new("Error **")
        self._client = self._lib.mongo_client_new(
            conn, auth, tls_settings, event_handler, error_out
        )

        if self._client == ffi.NULL:
            if error_out[0] != ffi.NULL:
                exc = convert_error(error_out[0])
                self._lib.error_free(error_out[0])
                raise exc
            raise RuntimeError("Failed to create native client")

        # Store settings for reference
        self._hosts = hosts
        self._closed = False

    def close(self) -> None:
        """Close the client and release resources."""
        if not self._closed and self._client != ffi.NULL:
            # Flag first: two concurrent closes must not both dispatch the
            # destroy (PYTHON-6301).
            self._closed = True
            # Destroy is asynchronous (the runtime shuts down before the
            # callback fires); block until it completes (PYTHON-6301).
            done = []
            on_destroy = ffi.callback("void(void*)", lambda userdata: done.append(True))
            self._lib.mongo_client_destroy(self._client, on_destroy, ffi.NULL)
            deadline = time.monotonic() + 30
            while not done and time.monotonic() < deadline:
                time.sleep(0.005)
            if not done:
                # The runtime is wedged and may still invoke the callback.
                # Keep it alive: a GC'd cffi callback aborts the process
                # when invoked (review finding 8).
                _PENDING_CALLBACKS.append(on_destroy)
            self._client = ffi.NULL

    def __del__(self):
        self.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    # -------------------------------------------------------------------------
    # CRUD Operations (callback-based)
    # -------------------------------------------------------------------------

    def insert_one(
        self,
        db_name: str,
        coll_name: str,
        document: bytes,
        callback: Callable,
        userdata: Any,
        *,
        bypass_document_validation: bool = False,
        session=None,
    ) -> None:
        """Insert a single document (async via callback).

        Args:
            db_name: Database name.
            coll_name: Collection name.
            document: BSON-encoded document bytes.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            bypass_document_validation: Skip document validation.
            session: Optional client session handle.
        """
        bson_struct = ffi.new("Bson *")
        bson_struct.data = ffi.from_buffer(document)
        bson_struct.len = len(document)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        bypass = 1 if bypass_document_validation else -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        self._lib.mongo_insert_one(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            bson_struct,
            bypass,
            ffi.NULL,  # comment
            callback,
            userdata,
        )

    def find(
        self,
        db_name: str,
        coll_name: str,
        filter_doc: bytes,
        callback: Callable,
        userdata: Any,
        *,
        projection: bytes | None = None,
        sort: bytes | None = None,
        limit: int = 0,
        skip: int = 0,
        batch_size: int = -1,
        session=None,
    ) -> None:
        """Find documents matching a filter (async via callback).

        Args:
            db_name: Database name.
            coll_name: Collection name.
            filter_doc: BSON-encoded filter document.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            projection: Optional BSON-encoded projection.
            sort: Optional BSON-encoded sort specification.
            limit: Maximum documents to return (0 = no limit).
            skip: Number of documents to skip.
            batch_size: Documents per batch (-1 = default).
            session: Optional client session handle.
        """
        filter_struct = ffi.new("Bson *")
        filter_struct.data = ffi.from_buffer(filter_doc)
        filter_struct.len = len(filter_doc)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        opts = ffi.new("FindOptions *")
        opts.allow_disk_use = -1
        opts.allow_partial_results = -1
        opts.batch_size = batch_size
        opts.comment = ffi.NULL
        opts.cursor_type = -1
        opts.hint_name = ffi.NULL
        opts.hint_keys = ffi.NULL
        opts.limit = limit
        opts.max = ffi.NULL
        opts.max_await_time_ms = -1
        opts.max_time_ms = -1
        opts.min = ffi.NULL
        opts.no_cursor_timeout = -1
        opts.return_key = -1
        opts.show_record_id = -1
        opts.skip = skip
        opts.sort = ffi.NULL
        opts.collation = ffi.NULL
        opts.let_vars = ffi.NULL

        if projection:
            proj_struct = ffi.new("Bson *")
            proj_struct.data = ffi.from_buffer(projection)
            proj_struct.len = len(projection)
            opts.projection = proj_struct
        else:
            opts.projection = ffi.NULL

        if sort:
            sort_struct = ffi.new("Bson *")
            sort_struct.data = ffi.from_buffer(sort)
            sort_struct.len = len(sort)
            opts.sort = sort_struct

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        self._lib.mongo_find(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            filter_struct,
            opts,
            callback,
            userdata,
        )

    def run_command(
        self,
        db_name: str,
        command: bytes,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
    ) -> None:
        """Run a database command (async via callback).

        Args:
            db_name: Database name.
            command: BSON-encoded command document.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            session: Optional client session handle.
        """
        cmd_struct = ffi.new("Bson *")
        cmd_struct.data = ffi.from_buffer(command)
        cmd_struct.len = len(command)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))

        self._lib.mongo_run_command(
            self._client,
            ctx,
            db_bytes,
            cmd_struct,
            callback,
            userdata,
        )

    def run_command_sync(self, db_name: str, command: bytes, *, session=None) -> bytes:
        """Run a database command and block the calling thread (PYTHON-6301).

        Synchronous no-callback counterpart of :meth:`run_command`: cffi
        releases the GIL for the call, the Rust side drives the operation
        inline on this thread, and the result is returned through
        caller-owned out-parameters. This skips the
        ``SyncCallbackBridge`` park/unpark round trip and the callback
        thread's GIL handoff — the overhead the native-stack profile
        attributed ~74% of native-arm samples to (futex parking).

        Args:
            db_name: Database name.
            command: BSON-encoded command document.
            session: Optional client session handle.

        Returns:
            The raw BSON result document bytes.

        Raises:
            PyMongoError: If the operation fails.
        """
        cmd_struct = ffi.new("Bson *")
        cmd_struct.data = ffi.from_buffer(command)
        cmd_struct.len = len(command)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))

        out_data = ffi.new("const uint8_t **")
        out_len = ffi.new("size_t *")
        out_error = ffi.new("Error **")

        rc = self._lib.mongo_run_command_sync(
            self._client, ctx, db_bytes, cmd_struct, out_data, out_len, out_error
        )
        if rc != 0:
            exc = convert_error(out_error[0])
            self._lib.error_free(out_error[0])
            raise exc
        try:
            return bytes(ffi.buffer(out_data[0], out_len[0]))
        finally:
            self._lib.mongo_result_buffer_free(out_data[0], out_len[0])

    def insert_one_sync(
        self,
        db_name: str,
        coll_name: str,
        document: bytes,
        *,
        bypass_document_validation: bool = False,
        session=None,
    ) -> tuple[int, bytes]:
        """Insert a single document and block the calling thread (PYTHON-6301).

        Synchronous no-callback counterpart of :meth:`insert_one`; see
        :meth:`run_command_sync` for the rationale.

        Args:
            db_name: Database name.
            coll_name: Collection name.
            document: BSON-encoded document bytes.
            bypass_document_validation: Skip document validation.
            session: Optional client session handle.

        Returns:
            A ``(bson_type, raw_value_bytes)`` tuple for the inserted
            document's ``_id``.

        Raises:
            PyMongoError: If the operation fails.
        """
        bson_struct = ffi.new("Bson *")
        bson_struct.data = ffi.from_buffer(document)
        bson_struct.len = len(document)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        bypass = 1 if bypass_document_validation else -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        out_id = ffi.new("OwnedBsonValue *")
        out_error = ffi.new("Error **")

        rc = self._lib.mongo_insert_one_sync(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            bson_struct,
            bypass,
            ffi.NULL,  # comment
            out_id,
            out_error,
        )
        if rc != 0:
            exc = convert_error(out_error[0])
            self._lib.error_free(out_error[0])
            raise exc
        try:
            if out_id.len == 0:
                return out_id.bson_type, b""
            return out_id.bson_type, bytes(ffi.buffer(out_id.data, out_id.len))
        finally:
            self._lib.mongo_owned_bson_value_free(out_id)

    def find_one_sync(
        self,
        db_name: str,
        coll_name: str,
        filter_doc: bytes,
        *,
        projection: bytes | None = None,
        sort: bytes | None = None,
        session=None,
    ) -> bytes | None:
        """Find a single document and block the calling thread (PYTHON-6301).

        Synchronous no-callback counterpart of iterating ``find(limit=1)``
        via :meth:`find`: one round trip, the server exhausts the cursor
        in the first response, and the Python side never touches cursor
        machinery or the bridge. See :meth:`run_command_sync` for the
        rationale.

        Args:
            db_name: Database name.
            coll_name: Collection name.
            filter_doc: BSON-encoded filter document.
            projection: Optional BSON-encoded projection.
            sort: Optional BSON-encoded sort specification.
            session: Optional client session handle.

        Returns:
            The raw BSON document bytes, or None if no document matched.

        Raises:
            PyMongoError: If the operation fails.
        """
        filter_struct = ffi.new("Bson *")
        filter_struct.data = ffi.from_buffer(filter_doc)
        filter_struct.len = len(filter_doc)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        # Same option surface as find(), with limit forced to 1 so the
        # server exhausts the cursor in the first response.
        opts = ffi.new("FindOptions *")
        opts.allow_disk_use = -1
        opts.allow_partial_results = -1
        opts.batch_size = -1
        opts.comment = ffi.NULL
        opts.cursor_type = -1
        opts.hint_name = ffi.NULL
        opts.hint_keys = ffi.NULL
        opts.limit = 1
        opts.max = ffi.NULL
        opts.max_await_time_ms = -1
        opts.max_time_ms = -1
        opts.min = ffi.NULL
        opts.no_cursor_timeout = -1
        opts.return_key = -1
        opts.show_record_id = -1
        opts.skip = 0
        opts.sort = ffi.NULL
        opts.collation = ffi.NULL
        opts.let_vars = ffi.NULL
        opts.projection = ffi.NULL

        keepalive = []
        if projection:
            proj_struct = ffi.new("Bson *")
            proj_struct.data = ffi.from_buffer(projection)
            proj_struct.len = len(projection)
            opts.projection = proj_struct
            keepalive.append(proj_struct)

        if sort:
            sort_struct = ffi.new("Bson *")
            sort_struct.data = ffi.from_buffer(sort)
            sort_struct.len = len(sort)
            opts.sort = sort_struct
            keepalive.append(sort_struct)

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        out_data = ffi.new("const uint8_t **")
        out_len = ffi.new("size_t *")
        out_error = ffi.new("Error **")

        rc = self._lib.mongo_find_one_sync(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            filter_struct,
            opts,
            out_data,
            out_len,
            out_error,
        )
        if rc != 0:
            exc = convert_error(out_error[0])
            self._lib.error_free(out_error[0])
            raise exc
        try:
            if out_len[0] == 0:
                return None
            return bytes(ffi.buffer(out_data[0], out_len[0]))
        finally:
            self._lib.mongo_result_buffer_free(out_data[0], out_len[0])

    def insert_many(
        self,
        db_name: str,
        coll_name: str,
        buffer: bytes,
        pointer_list: list,
        callback: Callable,
        userdata: Any,
        keepalive: list,
        *,
        bypass_document_validation: bool = False,
        ordered: bool = True,
        session=None,
    ) -> None:
        """Insert multiple documents (async via callback).

        Args:
            db_name: Database name.
            coll_name: Collection name.
            buffer: Contiguous buffer containing all BSON documents.
            pointer_list: List of integer pointers into the buffer, one per document.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            keepalive: List to append FFI objects that must stay alive until callback.
            bypass_document_validation: Skip document validation.
            ordered: If True, stop on first error.
            session: Optional client session handle.
        """
        # Build array of document pointers from the pointer list
        ptr_array = ffi.new("uint8_t*[]", [ffi.cast("uint8_t*", p) for p in pointer_list])

        # BsonArray is passed by value, so create the struct directly
        docs_struct = ffi.new("BsonArray *")
        docs_struct.data = ptr_array
        docs_struct.len = len(pointer_list)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        bypass = 1 if bypass_document_validation else -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        # Keep FFI objects alive - buffer must stay alive until callback completes
        keepalive.extend([buffer, ptr_array, docs_struct, ctx, db_bytes, coll_bytes])

        self._lib.mongo_insert_many(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            docs_struct[0],  # Pass by value (dereference)
            bypass,
            ordered,
            ffi.NULL,  # comment
            callback,
            userdata,
        )

    def bulk_write(
        self,
        models: list,
        callback: Callable,
        userdata: Any,
        keepalive: list,
        *,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session=None,
    ) -> None:
        """Server-side bulkWrite (client-level, mixed namespaces).

        Args:
            models: List of encoded op documents (one BSON bytes per op;
                see ffi/bulk_write.rs for the op document contract).
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            keepalive: List to append FFI objects that must stay alive until callback.
            ordered: If True, stop on first error.
            bypass_document_validation: Skip document validation.
            session: Optional client session handle.
        """
        ptr_array = ffi.new(
            "uint8_t*[]", [ffi.cast("uint8_t*", ffi.from_buffer(m)) for m in models]
        )

        models_struct = ffi.new("BsonArray *")
        models_struct.data = ptr_array
        models_struct.len = len(models)

        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        bypass = 1 if bypass_document_validation else -1

        # The from_buffer cdata pointers (not just the bytes) must stay
        # alive: ffi.cast drops the buffer reference.
        ptr_cdatas = [ffi.from_buffer(m) for m in models]
        keepalive.extend([models, ptr_cdatas, ptr_array, models_struct, ctx])

        self._lib.mongo_bulk_write(
            self._client,
            ctx,
            models_struct[0],  # Pass by value (dereference)
            1 if ordered else 0,
            bypass,
            ffi.NULL,  # comment
            ffi.NULL,  # let_vars
            callback,
            userdata,
        )

    def drop_collection(
        self,
        db_name: str,
        coll_name: str,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
    ) -> None:
        """Drop a collection (async via callback).

        Args:
            db_name: Database name.
            coll_name: Collection name.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            session: Optional client session handle.
        """
        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        self._lib.mongo_drop_collection(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            callback,
            userdata,
        )

    def drop_database(
        self,
        db_name: str,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
    ) -> None:
        """Drop a database (async via callback).

        Args:
            db_name: Database name.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            session: Optional client session handle.
        """
        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))

        self._lib.mongo_drop_database(
            self._client,
            ctx,
            db_bytes,
            callback,
            userdata,
        )

    def _make_ctx(self, session=None) -> Any:
        ctx = ffi.new("OperationContext *")
        ctx.session = session or ffi.NULL
        ctx.read_preference = ffi.NULL
        ctx.write_concern = ffi.NULL
        ctx.read_concern = ffi.NULL
        ctx.timeout_ms = -1
        return ctx

    def _bson_arg(self, data: bytes | None) -> Any:
        """Wrap BSON bytes in a Bson struct, or NULL for None."""
        if data is None:
            return ffi.NULL
        bson_struct = ffi.new("Bson *")
        bson_struct.data = ffi.from_buffer(data)
        bson_struct.len = len(data)
        return bson_struct

    def update(
        self,
        db_name: str,
        coll_name: str,
        filter_doc: bytes,
        update_doc: bytes | None,
        update_pipeline: list | None,
        callback: Callable,
        userdata: Any,
        *,
        many: bool = False,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session=None,
        keepalive: list | None = None,
    ) -> None:
        """Update documents (async via callback).

        The caller must hold `keepalive` until the callback completes.
        """
        ctx = self._make_ctx(session)
        filter_struct = self._bson_arg(filter_doc)
        update_struct = self._bson_arg(update_doc)
        keepalive = keepalive if keepalive is not None else []
        if update_pipeline:
            _, pipeline_struct, array_keepalive = self._bson_array_arg(update_pipeline)
            keepalive.extend(array_keepalive)
        else:
            pipeline_struct = ffi.new("BsonArray *")
            pipeline_struct.data = ffi.NULL
            pipeline_struct.len = 0
        keepalive.extend([ctx, filter_struct, update_struct, pipeline_struct])

        opts = ffi.new("UpdateOneOptions *")
        opts.upsert = 1 if upsert else -1
        opts.bypass_document_validation = 1 if bypass_document_validation else -1
        keepalive.append(opts)

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))
        keepalive.extend([db_bytes, coll_bytes])

        fn = self._lib.mongo_update_many if many else self._lib.mongo_update_one
        fn(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            filter_struct,
            update_struct,
            pipeline_struct[0],
            opts,
            callback,
            userdata,
        )

    def replace_one(
        self,
        db_name: str,
        coll_name: str,
        filter_doc: bytes,
        replacement: bytes,
        callback: Callable,
        userdata: Any,
        *,
        upsert: bool = False,
        bypass_document_validation: bool = False,
        session=None,
        keepalive: list | None = None,
    ) -> None:
        """Replace a single document (async via callback).

        The caller must hold `keepalive` until the callback completes.
        """
        ctx = self._make_ctx(session)
        filter_struct = self._bson_arg(filter_doc)
        replacement_struct = self._bson_arg(replacement)

        opts = ffi.new("ReplaceOneOptions *")
        opts.upsert = 1 if upsert else -1
        opts.bypass_document_validation = 1 if bypass_document_validation else -1

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        if keepalive is not None:
            keepalive.extend([ctx, filter_struct, replacement_struct, opts, db_bytes, coll_bytes])

        self._lib.mongo_replace_one(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            filter_struct,
            replacement_struct,
            opts,
            callback,
            userdata,
        )

    def delete(
        self,
        db_name: str,
        coll_name: str,
        filter_doc: bytes,
        callback: Callable,
        userdata: Any,
        *,
        many: bool = False,
        session=None,
    ) -> None:
        """Delete documents (async via callback)."""
        ctx = self._make_ctx(session)
        filter_struct = self._bson_arg(filter_doc)

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        fn = self._lib.mongo_delete_many if many else self._lib.mongo_delete_one
        fn(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            filter_struct,
            ffi.NULL,  # DeleteOptions
            callback,
            userdata,
        )

    def count_documents(
        self,
        db_name: str,
        coll_name: str,
        filter_doc: bytes | None,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
    ) -> None:
        """Count documents matching a filter (async via callback)."""
        ctx = self._make_ctx(session)
        filter_struct = self._bson_arg(filter_doc)

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))

        self._lib.mongo_count_documents(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            filter_struct,
            ffi.NULL,  # CountOptions
            callback,
            userdata,
        )

    def distinct(
        self,
        db_name: str,
        coll_name: str,
        field_name: str,
        filter_doc: bytes | None,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
    ) -> None:
        """Find distinct values of a field (async via callback)."""
        ctx = self._make_ctx(session)
        filter_struct = self._bson_arg(filter_doc)

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8"))
        field_bytes = ffi.new("char[]", field_name.encode("utf-8"))

        self._lib.mongo_distinct(
            self._client,
            ctx,
            db_bytes,
            coll_bytes,
            field_bytes,
            filter_struct,
            ffi.NULL,  # DistinctOptions
            callback,
            userdata,
        )

    def aggregate(
        self,
        db_name: str,
        coll_name: str | None,
        pipeline: list,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
        keepalive: list | None = None,
    ) -> None:
        """Run an aggregation pipeline (async via callback).

        coll_name None aggregates on the database. The caller must hold
        `keepalive` until the callback completes.
        """
        ctx = self._make_ctx(session)
        _, pipeline_struct, array_keepalive = self._bson_array_arg(pipeline)

        db_bytes = ffi.new("char[]", db_name.encode("utf-8"))
        coll_bytes = ffi.new("char[]", coll_name.encode("utf-8")) if coll_name else ffi.NULL

        if keepalive is not None:
            keepalive.extend([ctx, pipeline_struct, db_bytes, *array_keepalive])

        if coll_name:
            self._lib.mongo_aggregate_collection(
                self._client,
                ctx,
                db_bytes,
                coll_bytes,
                pipeline_struct[0],
                ffi.NULL,  # AggregateOptions
                callback,
                userdata,
            )
        else:
            self._lib.mongo_aggregate_database(
                self._client,
                ctx,
                db_bytes,
                pipeline_struct[0],
                ffi.NULL,  # AggregateOptions
                callback,
                userdata,
            )

    def _bson_array_arg(self, documents: list) -> tuple:
        """Build a BsonArray from a list of BSON-encoded documents.

        Returns (pointer_list, BsonArray struct, keepalive list). The
        keepalive list must outlive the FFI call window: the driver reads
        the pointers asynchronously.
        """
        encoded = [ffi.new("uint8_t[]", doc) for doc in documents]
        ptr_array = ffi.new("uint8_t*[]", [ffi.cast("uint8_t*", e) for e in encoded])
        arr = ffi.new("BsonArray *")
        arr.data = ptr_array
        arr.len = len(documents)
        keepalive = [*encoded, ptr_array]
        return [ffi.cast("uint8_t*", e) for e in encoded], arr, keepalive

    def cursor_get_more(
        self,
        cursor,
        callback: Callable,
        userdata: Any,
        *,
        session=None,
    ) -> None:
        """Get more results from a cursor (async via callback).

        Args:
            cursor: Cursor handle from a find operation.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            session: Optional client session handle.
        """
        self._lib.mongo_cursor_get_more(
            self._client,
            cursor,
            session or ffi.NULL,
            userdata,
            callback,
        )

    def cursor_close(self, cursor) -> None:
        """Close a cursor and release resources.

        Args:
            cursor: Cursor handle from a find operation.
        """
        if cursor != ffi.NULL:
            self._lib.mongo_cursor_close(cursor)

    # -------------------------------------------------------------------------
    # Session Operations
    # -------------------------------------------------------------------------

    def session_start(
        self,
        *,
        causal_consistency: bool = True,
        snapshot: bool = False,
        default_transaction_options: Dict[str, Any] | None = None,
    ):
        """Start a new client session.

        Args:
            causal_consistency: Enable causal consistency.
            snapshot: Enable snapshot reads.
            default_transaction_options: Default options for transactions.

        Returns:
            Session handle to pass to operations.

        Raises:
            PyMongoError: If session creation fails.
        """
        opts = ffi.new("SessionOptions *")
        opts.causal_consistency = 1 if causal_consistency else 0
        opts.snapshot = 1 if snapshot else 0

        # Build default transaction options if provided
        if default_transaction_options:
            txn_opts = ffi.new("TransactionOptions *")
            rc = default_transaction_options.get("read_concern")
            if rc and hasattr(rc, "level") and rc.level:
                txn_opts.read_concern_level = ffi.new("char[]", rc.level.encode("utf-8"))
            else:
                txn_opts.read_concern_level = ffi.NULL

            wc = default_transaction_options.get("write_concern")
            if wc:
                txn_opts.write_concern_w = (
                    getattr(wc, "w", 0) if isinstance(getattr(wc, "w", None), int) else 0
                )
                wtag = getattr(wc, "w", None)
                if isinstance(wtag, str):
                    txn_opts.write_concern_w_tag = ffi.new("char[]", wtag.encode("utf-8"))
                else:
                    txn_opts.write_concern_w_tag = ffi.NULL
                txn_opts.write_concern_j = 1 if getattr(wc, "j", False) else -1
                txn_opts.write_concern_w_timeout_ms = getattr(wc, "wtimeout", -1) or -1
            else:
                txn_opts.write_concern_w = 0
                txn_opts.write_concern_w_tag = ffi.NULL
                txn_opts.write_concern_j = -1
                txn_opts.write_concern_w_timeout_ms = -1

            rp = default_transaction_options.get("read_preference")
            txn_opts.read_preference_mode = rp.mode if rp else 0

            txn_opts.max_commit_time_ms = (
                default_transaction_options.get("max_commit_time_ms", -1) or -1
            )

            opts.default_transaction_options = txn_opts
        else:
            opts.default_transaction_options = ffi.NULL

        error_out = ffi.new("Error **")
        session = self._lib.mongo_session_start(self._client, opts, error_out)

        if session == ffi.NULL:
            if error_out[0] != ffi.NULL:
                exc = convert_error(error_out[0])
                self._lib.error_free(error_out[0])
                raise exc
            raise RuntimeError("Failed to start session")

        return session

    def session_end(self, session) -> None:
        """End a client session.

        Args:
            session: Session handle from session_start.
        """
        if session != ffi.NULL:
            self._lib.mongo_session_end(session)

    def session_start_transaction(
        self,
        session,
        callback: Callable,
        userdata: Any,
        options: Dict[str, Any] | None = None,
    ) -> None:
        """Start a transaction on a session (async via callback).

        Args:
            session: Session handle.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
            options: Transaction options dict.
        """
        if options:
            txn_opts = ffi.new("TransactionOptions *")
            rc = options.get("read_concern")
            if rc and hasattr(rc, "level") and rc.level:
                txn_opts.read_concern_level = ffi.new("char[]", rc.level.encode("utf-8"))
            else:
                txn_opts.read_concern_level = ffi.NULL

            wc = options.get("write_concern")
            if wc:
                txn_opts.write_concern_w = (
                    getattr(wc, "w", 0) if isinstance(getattr(wc, "w", None), int) else 0
                )
                wtag = getattr(wc, "w", None)
                if isinstance(wtag, str):
                    txn_opts.write_concern_w_tag = ffi.new("char[]", wtag.encode("utf-8"))
                else:
                    txn_opts.write_concern_w_tag = ffi.NULL
                txn_opts.write_concern_j = 1 if getattr(wc, "j", False) else -1
                txn_opts.write_concern_w_timeout_ms = getattr(wc, "wtimeout", -1) or -1
            else:
                # -1 means "use default" for these fields
                txn_opts.write_concern_w = -1
                txn_opts.write_concern_w_tag = ffi.NULL
                txn_opts.write_concern_j = -1
                txn_opts.write_concern_w_timeout_ms = -1

            rp = options.get("read_preference")
            txn_opts.read_preference_mode = rp.mode if rp else 0  # 0 = primary (default)

            txn_opts.max_commit_time_ms = options.get("max_commit_time_ms", -1) or -1

            opts_ptr = txn_opts
        else:
            opts_ptr = ffi.NULL

        self._lib.mongo_session_start_transaction(
            self._client,
            session,
            opts_ptr,
            callback,
            userdata,
        )

    def session_commit_transaction(
        self,
        session,
        callback: Callable,
        userdata: Any,
    ) -> None:
        """Commit a transaction (async via callback).

        Args:
            session: Session handle.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
        """
        self._lib.mongo_session_commit_transaction(
            self._client,
            session,
            callback,
            userdata,
        )

    def session_abort_transaction(
        self,
        session,
        callback: Callable,
        userdata: Any,
    ) -> None:
        """Abort a transaction (async via callback).

        Args:
            session: Session handle.
            callback: FFI callback function.
            userdata: FFI handle to pass to callback.
        """
        self._lib.mongo_session_abort_transaction(
            self._client,
            session,
            callback,
            userdata,
        )
