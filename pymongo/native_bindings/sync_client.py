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

"""Native synchronous MongoDB client implementation over _rdriver.

This module provides a MongoClient-like interface that runs on the Rust
driver's own client through the _rdriver PyO3 module. The Python boundary
speaks raw BSON bytes: documents are encoded here, handed to Rust, and
decoded once on the way back with _rbson. Unsupported operations raise
UnsupportedOperationError.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Dict, List, Self

import _rbson
import _rdriver

from bson import ObjectId
from bson.codec_options import DEFAULT_CODEC_OPTIONS, CodecOptions
from bson.raw_bson import RawBSONDocument
from pymongo.native_bindings._errors import convert_error
from pymongo.native_bindings._events import CommandEventDispatcher
from pymongo.native_bindings._marshalling import (
    build_uri,
    encode_doc,
    encode_docs_stream,
    session_options_doc,
    transaction_options_doc,
)
from pymongo.operations import DeleteOne, InsertOne, ReplaceOne, UpdateOne
from pymongo.results import BulkWriteResult, DeleteResult, InsertManyResult, InsertOneResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


class UnsupportedOperationError(Exception):
    """Raised when an operation is not supported by the native driver."""


def _is_rdriver_error(exc: BaseException) -> bool:
    """Return True for the _rdriver exception (the binding's error payload)."""
    return type(exc).__module__ == "_rdriver" and type(exc).__name__ == "RDriverError"


def _translate(func, *args, **kwargs):
    """Call func and map an _rdriver.RDriverError onto pymongo exceptions."""
    try:
        return func(*args, **kwargs)
    except Exception as exc:
        if _is_rdriver_error(exc):
            raise convert_error(exc) from None
        raise


def _decode(data: bytes, codec_options: CodecOptions):
    """Decode one BSON document to Python (or a RawBSONDocument)."""
    if codec_options.document_class is RawBSONDocument:
        return RawBSONDocument(data)
    return _rbson._bson_to_dict(data, codec_options)


def _decode_all(data: bytes, codec_options: CodecOptions) -> list:
    """Decode a concatenated-BSON buffer into a list of documents."""
    return _rbson._decode_all(data, codec_options)


def _find_options_doc(kwargs: Dict[str, Any], codec_options: CodecOptions) -> bytes:
    """Encode find/aggregate option kwargs as a camelCase BSON options doc."""
    options = {}
    for name, value in kwargs.items():
        if value is None:
            continue
        if name == "sort" and isinstance(value, list):
            # A list of (field, direction) pairs encodes as an array; the
            # server needs a sub-document, so convert preserving order.
            options[name] = dict(value)
        else:
            options[name] = value
    return encode_doc(options, codec_options)


class NativeSyncMongoClient:
    """Native synchronous MongoDB client backed by the Rust driver.

    All operations run on the Rust driver's client through the _rdriver
    module. Operations the Rust binding does not expose raise
    UnsupportedOperationError.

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

        :param host: MongoDB host, host:port, or connection string.
        :param port: MongoDB port (ignored if host contains ":" or "://").
        :param kwargs: Connection options (appName, directConnection,
            tls, and other connection-string options).
        """
        self._codec_options = kwargs.pop("codec_options", DEFAULT_CODEC_OPTIONS)
        event_listeners = kwargs.pop("event_listeners", None)
        uri = build_uri(host, port, kwargs)
        self._uri = uri
        if event_listeners:
            # The command-monitoring bridge: the dispatcher receives one
            # serialized crate event per crossing and fans out to the
            # listeners (swallow-and-log).
            self._native = _rdriver.SyncClient(uri, CommandEventDispatcher(event_listeners))
        else:
            # The zero-listener fast path: the crate emits nothing.
            self._native = _rdriver.SyncClient(uri)
        self._closed = False

    def close(self) -> None:
        """Close the client and release resources.

        Dropping the Rust client closes its connection pool; a second
        close is a no-op.
        """
        self._closed = True
        self._native = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def __getitem__(self, name: str) -> NativeSyncDatabase:
        """Get a database by name; ``client["db"]`` is ``client.get_database("db")``."""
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
        seed = self._uri.split("//", 1)[-1].split("/?", 1)[0].split("/", 1)[0]
        if "@" in seed:
            seed = seed.split("@", 1)[1]
        first = seed.split(",")[0]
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
        _translate(self._native.drop_database, db_name)

    def bulk_write(self, operations: Sequence, ordered: bool = True, **kwargs: Any):
        """Client-level bulk write: each operation carries its namespace.

        Insert-only streams batch through insert_many (the fast path);
        mixed or non-insert streams run one client-bulkWrite command.
        """
        counts = _bulk_write_via_driver(
            self._native,
            operations,
            default_namespace=None,
            ordered=ordered,
            codec_options=self._codec_options,
            session=None,
        )
        return BulkWriteResult(counts, acknowledged=True)

    def get_database(
        self, name: str, codec_options: CodecOptions | None = None
    ) -> NativeSyncDatabase:
        """Get a database by name.

        :param name: Database name.
        :param codec_options: Optional codec options for encoding and
            decoding documents.
        """
        return NativeSyncDatabase(self, name, codec_options or self._codec_options)

    def start_session(
        self,
        causal_consistency: bool = True,
        snapshot: bool = False,
        default_transaction_options: Dict[str, Any] | None = None,
    ) -> NativeSyncSession:
        """Start a new client session.

        :param causal_consistency: Enable causal consistency.
        :param snapshot: Enable snapshot reads.
        :param default_transaction_options: Default options for
            transactions.
        :return: A session object that can be used with operations.
        """
        options = session_options_doc(causal_consistency, snapshot, default_transaction_options)
        return NativeSyncSession(self, _translate(self._native.start_session, options))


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
    def _native(self):
        """The underlying _rdriver client."""
        return self._client._native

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

        :param command: Command name (string) or command document.
        :param value: Value for the command when `command` is a string
            (mirrors Database.command, e.g.
            ``command("getParameter", "*")``).
        :param kwargs: Additional command arguments.
        :return: Command result document.
        """
        if isinstance(command, str):
            cmd_doc = {command: value if value is not None else 1, **kwargs}
        else:
            cmd_doc = dict(command)
            cmd_doc.update(kwargs)

        cmd_bytes = encode_doc(cmd_doc, self._codec_options)
        result_bytes = _translate(self._client._native.run_command, self._name, cmd_bytes, None)
        return _decode(result_bytes, self._codec_options)

    def drop(self) -> None:
        """Drop this database."""
        _translate(self._client._native.drop_database, self._name)

    def create_collection(self, name: str, **kwargs) -> NativeSyncCollection:
        """Explicitly create a collection; returns the collection handle."""
        self.command({"create": name})
        return self.get_collection(name)

    def drop_collection(self, name_or_coll, session: NativeSyncSession | None = None) -> None:
        """Drop a collection by name (or from a collection object)."""
        coll_name = name_or_coll.name if hasattr(name_or_coll, "name") else name_or_coll
        self.get_collection(coll_name).drop(session=session)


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
    def _native(self):
        """The underlying _rdriver client."""
        return self._database._client._native

    @property
    def database(self) -> NativeSyncDatabase:
        """The database that owns this collection."""
        return self._database

    @property
    def full_name(self) -> str:
        """Full namespace (database.collection)."""
        return f"{self._database.name}.{self._name}"

    def insert_one(
        self,
        document: Mapping[str, Any],
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> InsertOneResult:
        """Insert a single document.

        :param document: The document to insert.
        :param bypass_document_validation: If True, skip document
            validation.
        :param session: Optional client session for transaction support.
        :return: InsertOneResult with inserted_id.
        """
        doc = dict(document)
        if "_id" not in doc:
            doc["_id"] = ObjectId()

        doc_bytes = encode_doc(doc, self._codec_options)
        reply = _translate(
            self._native.insert_one,
            self._database.name,
            self._name,
            doc_bytes,
            session._session if session else None,
        )
        decoded = _decode(reply, self._codec_options)
        inserted_id = decoded.get("inserted_id", doc["_id"])
        return InsertOneResult(inserted_id, acknowledged=True)

    def insert_many(
        self,
        documents: Sequence[Mapping[str, Any]],
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> InsertManyResult:
        """Insert multiple documents.

        :param documents: Sequence of documents to insert.
        :param ordered: If True, stop on first error.
        :param bypass_document_validation: If True, skip document
            validation.
        :param session: Optional client session for transaction support.
        :return: InsertManyResult with inserted_ids.
        """
        # Add _ids here to track inserted_ids client-side (matching PyMongo).
        documents = list(documents)
        id_list = []
        for doc in documents:
            if "_id" not in doc:
                doc["_id"] = ObjectId()
            id_list.append(doc["_id"])

        stream = encode_docs_stream(documents, self._codec_options)
        _translate(
            self._native.insert_many_raw,
            self._database.name,
            self._name,
            stream,
            session._session if session else None,
        )
        return InsertManyResult(id_list, acknowledged=True)

    def find_one(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> Dict[str, Any] | None:
        """Find a single document.

        :param filter: Query filter.
        :param session: Optional client session for transaction support.
        :param kwargs: Additional options (projection, sort, etc).
        :return: The document, or None if not found.
        """
        filter_bytes = encode_doc(filter or {}, self._codec_options)
        options = _find_options_doc(kwargs, self._codec_options)
        raw = _translate(
            self._native.find_one,
            self._database.name,
            self._name,
            filter_bytes,
            options,
            session._session if session else None,
        )
        if raw is None:
            return None
        return _decode(raw, self._codec_options)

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

        :param filter: Query filter.
        :param projection: Fields to include/exclude.
        :param skip: Number of documents to skip.
        :param limit: Maximum documents to return.
        :param sort: Sort specification.
        :param batch_size: Number of documents per batch.
        :param session: Optional client session for transaction support.
        :return: Cursor to iterate over results.
        """
        filter_bytes = encode_doc(filter or {}, self._codec_options)
        options_kwargs: Dict[str, Any] = dict(kwargs)
        if projection is not None:
            options_kwargs["projection"] = projection
        if skip:
            options_kwargs["skip"] = skip
        if limit:
            options_kwargs["limit"] = limit
        if sort:
            options_kwargs["sort"] = sort
        if batch_size > 0:
            options_kwargs["batchSize"] = batch_size
        options = _find_options_doc(options_kwargs, self._codec_options)
        cursor = _translate(
            self._native.find,
            self._database.name,
            self._name,
            filter_bytes,
            options,
            session._session if session else None,
        )
        return NativeSyncCursor(cursor, self._codec_options)

    def drop(self, session: NativeSyncSession | None = None) -> None:
        """Drop this collection.

        :param session: Optional client session for transaction support.
        """
        _translate(self._native.drop_collection, self._database.name, self._name)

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
        cmd_doc = SON(
            [
                ("createIndexes", self._name),
                ("indexes", [SON([("key", key_doc), ("name", name)])]),
            ]
        )
        self._database.command(cmd_doc)
        return name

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
            session=session,
        )

    def _update(
        self,
        filter_doc,
        update,
        many: bool,
        upsert: bool,
        session,
    ):
        if isinstance(update, list):
            # Encode as ONE all-numeric-keyed wrapper document, not a
            # concatenated stream: the Rust side parses a single document
            # here and classifies all-numeric keys as a pipeline of stage
            # documents (a genuine update document with all-numeric string
            # keys is ambiguous under the same heuristic).
            update_bytes = encode_doc(
                {str(i): stage for i, stage in enumerate(update)}, self._codec_options
            )
        else:
            update_bytes = encode_doc(update or {}, self._codec_options)

        filter_bytes = encode_doc(filter_doc or {}, self._codec_options)
        raw = _translate(
            self._native.update,
            self._database.name,
            self._name,
            filter_bytes,
            update_bytes,
            many,
            upsert,
            session._session if session else None,
        )
        decoded = _decode(raw, self._codec_options)
        from pymongo.results import UpdateResult

        result_raw = {"n": decoded.get("n", 0), "nModified": decoded.get("nModified", 0)}
        if "upserted" in decoded:
            result_raw["upserted"] = decoded["upserted"]
        return UpdateResult(result_raw, True)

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
        filter_bytes = encode_doc(filter or {}, self._codec_options)
        replacement_bytes = encode_doc(replacement or {}, self._codec_options)
        raw = _translate(
            self._native.replace_one,
            self._database.name,
            self._name,
            filter_bytes,
            replacement_bytes,
            upsert,
            session._session if session else None,
        )
        decoded = _decode(raw, self._codec_options)
        from pymongo.results import UpdateResult

        result_raw = {"n": decoded.get("n", 0), "nModified": decoded.get("nModified", 0)}
        if "upserted" in decoded:
            result_raw["upserted"] = decoded["upserted"]
        return UpdateResult(result_raw, True)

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
        filter_bytes = encode_doc(filter_doc or {}, self._codec_options)
        raw = _translate(
            self._native.delete,
            self._database.name,
            self._name,
            filter_bytes,
            many,
            session._session if session else None,
        )
        decoded = _decode(raw, self._codec_options)
        return DeleteResult({"n": decoded.get("n", 0)}, True)

    def aggregate(
        self,
        pipeline: List,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> NativeSyncCursor:
        """Run an aggregation pipeline against this collection."""
        stream = encode_docs_stream(pipeline, self._codec_options)
        options = _find_options_doc(kwargs, self._codec_options)
        cursor = _translate(
            self._native.aggregate,
            self._database.name,
            self._name,
            stream,
            options,
            session._session if session else None,
        )
        return NativeSyncCursor(cursor, self._codec_options)

    def count_documents(
        self,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> int:
        """Count documents matching the filter."""
        filter_bytes = encode_doc(filter or {}, self._codec_options)
        raw = _translate(
            self._native.count_documents,
            self._database.name,
            self._name,
            filter_bytes,
            session._session if session else None,
        )
        return int(_decode(raw, self._codec_options).get("n", 0))

    def estimated_document_count(
        self,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> int:
        """Estimate the number of documents in this collection."""
        raw = _translate(self._native.estimated_document_count, self._database.name, self._name)
        return int(_decode(raw, self._codec_options).get("n", 0))

    def distinct(
        self,
        key: str,
        filter: Mapping[str, Any] | None = None,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ) -> list:
        """Find the distinct values of a field."""
        filter_bytes = encode_doc(filter or {}, self._codec_options)
        raw = _translate(
            self._native.distinct,
            self._database.name,
            self._name,
            key,
            filter_bytes,
            session._session if session else None,
        )
        return _decode(raw, self._codec_options).get("values", [])

    def bulk_write(
        self,
        operations: Sequence,
        ordered: bool = True,
        bypass_document_validation: bool = False,
        session: NativeSyncSession | None = None,
        **kwargs: Any,
    ):
        """Bulk write through the driver's batched write paths.

        Supports InsertOne, UpdateOne, ReplaceOne, and DeleteOne models.
        Insert-only streams batch through insert_many (the fast path);
        mixed or non-insert streams run one client-bulkWrite command.
        Ordered semantics: the first error stops the batch.
        """
        counts = _bulk_write_via_driver(
            self._native,
            operations,
            default_namespace=self.full_name,
            ordered=ordered,
            codec_options=self._codec_options,
            session=session,
        )
        return BulkWriteResult(counts, acknowledged=True)


def _encode_bulk_models(operations, default_namespace, codec_options):
    """Encode bulk operation models into one contiguous BSON stream.

    Each model becomes a document shaped {type, ns, document|filter|update|
    replacement, upsert}; _rdriver maps them onto the Rust driver's
    WriteModel list and runs one client-bulkWrite command.

    :param operations: Sequence of InsertOne, UpdateOne, ReplaceOne, or
        DeleteOne models.
    :param default_namespace: Namespace for models that carry none (the
        collection-level path); client-level passes None so a
        namespace-less model errors.
    :param codec_options: Codec options for encoding the model documents.

    :raises UnsupportedOperationError: For an unsupported model type or a
        client-level model without a namespace.
    """
    models = []
    for op in operations:
        ns = getattr(op, "_namespace", None) or default_namespace
        if not ns:
            raise UnsupportedOperationError("client bulk_write operations must carry a namespace")
        if isinstance(op, InsertOne):
            model = {"type": "insert", "ns": ns, "document": op._doc}
        elif isinstance(op, UpdateOne):
            model = {
                "type": "update",
                "ns": ns,
                "filter": op._filter,
                "update": op._doc,
                "upsert": bool(op._upsert),
            }
        elif isinstance(op, ReplaceOne):
            model = {
                "type": "replace",
                "ns": ns,
                "filter": op._filter,
                "replacement": op._doc,
                "upsert": bool(op._upsert),
            }
        elif isinstance(op, DeleteOne):
            model = {"type": "delete", "ns": ns, "filter": op._filter}
        else:
            raise UnsupportedOperationError(
                f"{type(op).__name__} is not supported by native bulk_write"
            )
        models.append(model)
    return encode_docs_stream(models, codec_options)


def _bulk_write_via_driver(
    native,
    operations,
    default_namespace,
    ordered,
    codec_options,
    session,
):
    """Run a bulk write through the driver's batched write paths.

    Insert-only, single-namespace streams (the bulk-insert benchmarks'
    shape) batch through insert_many_raw — one insert command, no
    client-bulkWrite overhead on the large-document path. Any other
    shape runs one client-bulkWrite command, which batches mixed models
    the per-operation fan-out never could. Unordered bulk writes always
    take the client-bulkWrite path: the insert_many fast path is
    ordered-only.

    :return: The counts document for BulkWriteResult.
    """
    ops = list(operations)
    ns = default_namespace
    if ops and ordered and all(isinstance(op, InsertOne) for op in ops):
        namespaces = {
            name for op in ops if (name := getattr(op, "_namespace", None) or default_namespace)
        }
        if len(namespaces) == 1:
            ns = namespaces.pop()
            db_name, _, coll_name = ns.partition(".")
            docs = [op._doc for op in ops]
            stream = encode_docs_stream(docs, codec_options)
            _translate(native.insert_many_raw, db_name, coll_name, stream, session)
            return {
                "nInserted": len(docs),
                "nMatched": 0,
                "nModified": 0,
                "nRemoved": 0,
                "nUpserted": 0,
                "upserted": [],
            }
    stream = _encode_bulk_models(ops, default_namespace=ns, codec_options=codec_options)
    reply = _translate(native.bulk_write, stream, ordered, session)
    return _decode(reply, codec_options)


class NativeSyncCursor:
    """Native synchronous cursor for iterating find results.

    Iteration drains the Rust cursor in batches: each _fetch_batch call
    asks _rdriver for up to _BATCH_DOCS documents in one BSON buffer and
    decodes the batch in one _rbson._decode_all call.
    """

    _BATCH_DOCS = 512

    def __init__(
        self,
        cursor,
        codec_options: CodecOptions,
    ):
        self._cursor = cursor
        self._codec_options = codec_options
        self._buffer: List[Dict[str, Any]] = []
        self._index = 0
        self._done = False
        self._closed = False

    def __iter__(self) -> NativeSyncCursor:
        return self

    def __next__(self) -> Dict[str, Any]:
        if self._index >= len(self._buffer):
            if self._done or self._closed:
                raise StopIteration
            self._fetch_batch()
            if self._index >= len(self._buffer):
                raise StopIteration
        doc = self._buffer[self._index]
        self._buffer[self._index] = None  # Allow GC
        self._index += 1
        return doc

    def _fetch_batch(self) -> None:
        """Fetch the next batch from the Rust cursor."""
        if self._closed:
            return
        buf, done = _translate(self._cursor.next_batch, self._BATCH_DOCS)
        self._buffer = _decode_all(buf, self._codec_options) if buf else []
        self._index = 0
        self._done = done

    def close(self) -> None:
        """Close the cursor (kills it server-side)."""
        if not self._closed:
            self._closed = True
            if self._cursor is not None:
                _translate(self._cursor.close)
            self._buffer = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def to_list(self) -> List[Dict[str, Any]]:
        """Return all remaining documents as a list."""
        return list(self)


class NativeSyncSession:
    """Native synchronous client session for transactions."""

    #: Upper bound on with_transaction retries while the error carries the
    #: TransientTransactionError label.
    _MAX_WRITE_RETRIES = 5

    def __init__(self, client: NativeSyncMongoClient, session):
        self._client = client
        self._session = session
        self._ended = False

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.end_session()

    @property
    def session_id(self):
        """The session ID."""
        return self._session

    def end_session(self) -> None:
        """End the session.

        The Rust ClientSession aborts any open transaction and returns
        the server session to the pool when dropped, so ending just
        releases the handle here.
        """
        self._ended = True

    def start_transaction(self, options: Dict[str, Any] | None = None) -> None:
        """Start a new transaction.

        :param options: Transaction options dict with read_concern,
            write_concern, or read_preference.

        :raises OperationFailure: If transactions are not supported
            (e.g., a standalone server).
        """
        _translate(self._session.start_transaction, transaction_options_doc(options))

    def commit_transaction(self) -> None:
        """Commit the current transaction."""
        _translate(self._session.commit_transaction)

    def abort_transaction(self) -> None:
        """Abort the current transaction."""
        _translate(self._session.abort_transaction)

    def with_transaction(self, callback, options: Dict[str, Any] | None = None):
        """Run callback in a transaction, retrying transient failures.

        Mirrors pymongo's with_transaction: start a transaction, run the
        callback, commit; abort on any callback failure (including
        CancelledError and KeyboardInterrupt) and re-raise non-transient
        errors, retrying only errors labeled TransientTransactionError.
        Commit failures labeled UnknownTransactionCommitResult retry the
        commit through a full transaction retry (the native stack does
        not yet label commits that way, so this rides on the connection
        failure path).
        """
        import time

        from pymongo.errors import ConnectionFailure, PyMongoError

        for attempt in range(self._MAX_WRITE_RETRIES + 1):
            self.start_transaction(options)
            try:
                result = callback(self)
            except BaseException as exc:
                # Abort on ANY failure: a session left in-transaction is
                # poisoned ("transaction already in progress").
                try:
                    self.abort_transaction()
                except Exception:
                    pass
                # pymongo labels connection failures transient when the
                # transaction was active (the driver-side label arrives
                # only on server replies).
                if isinstance(exc, ConnectionFailure):
                    exc._add_error_label("TransientTransactionError")
                if isinstance(exc, PyMongoError) and exc.has_error_label(
                    "TransientTransactionError"
                ):
                    time.sleep(min(0.1 * 2**attempt, 1.0))
                    continue
                raise
            try:
                self.commit_transaction()
            except PyMongoError as exc:
                if isinstance(exc, ConnectionFailure):
                    exc._add_error_label("TransientTransactionError")
                if exc.has_error_label("TransientTransactionError") or exc.has_error_label(
                    "UnknownTransactionCommitResult"
                ):
                    # The transaction is still open after a failed
                    # commit, so abort it before restarting.
                    try:
                        self.abort_transaction()
                    except Exception:
                        pass
                    time.sleep(min(0.1 * 2**attempt, 1.0))
                    continue
                raise
            return result
        raise PyMongoError("with_transaction: too many transient failures")
