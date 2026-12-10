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

"""Options and BSON marshalling between Python and _rdriver.

The Python boundary speaks raw BSON bytes: documents are encoded here
and decoded once on the way back. Client options are marshalled into a
MongoDB connection string for the Rust driver to parse.
"""

from __future__ import annotations

from typing import Any, Dict
from urllib.parse import quote_plus

import bson
from bson.codec_options import DEFAULT_CODEC_OPTIONS, CodecOptions
from bson.raw_bson import RawBSONDocument
from pymongo.errors import ConfigurationError

# Options dropped because the Rust driver (or the spike) cannot express
# them: codec_options/document_class are Python-side concerns.
_PY_ONLY_OPTIONS = frozenset({"codec_options", "document_class", "_async_class"})

# Option name aliases accepted for convenience.
_ALIASES = {
    "appname": "appName",
    "j": "journal",
}

# ReadPreference mode ints to URI names.
_MODE_NAMES = {
    0: "primary",
    1: "primaryPreferred",
    2: "secondary",
    3: "secondaryPreferred",
    4: "nearest",
}


def encode_doc(doc: Any, codec_options: CodecOptions) -> bytes:
    """Encode a document (dict or RawBSONDocument) to BSON bytes."""
    if isinstance(doc, RawBSONDocument):
        return bytes(doc.raw)
    return bson.encode(doc, codec_options=codec_options)


def encode_docs_stream(docs: Any, codec_options: CodecOptions) -> bytes:
    """Encode a sequence of documents into one contiguous BSON stream.

    The documents are wrapped in a BSON array which _rbson converts to
    concatenated per-document bytes for the Rust driver to split.
    """
    wrapped = {str(i): doc for i, doc in enumerate(docs)}
    array_bytes = bson.encode(wrapped, codec_options=codec_options)
    import _rbson

    return _rbson._array_of_documents_to_buffer(array_bytes)


def build_uri(host: str, port: int, kwargs: Dict[str, Any]) -> str:
    """Map MongoClient kwargs onto a MongoDB connection string.

    :param host: Host, host:port, or full connection string.
    :param port: Port when host carries no port of its own.
    :param kwargs: Connection options; consumed in place.
    :return: The connection string for _rdriver.SyncClient.
    :raises ConfigurationError: For options the native stack cannot
        express.
    """
    if "://" in host:
        # Merging kwargs over a parsed connection string is upstream
        # behavior the spike does not implement; silently ignoring them
        # would misconfigure the client, so refuse loudly.
        remaining = sorted(k for k in kwargs if k not in _PY_ONLY_OPTIONS and not k.startswith("_"))
        if remaining:
            raise ConfigurationError(
                f"options cannot be combined with a connection-string host: {', '.join(remaining)}"
            )
        return host

    unknown = sorted(
        k
        for k in kwargs
        if k not in _PY_ONLY_OPTIONS
        and not k.startswith("_")
        and k not in _URI_OPTIONS
        and k not in ("username", "password")
    )
    if unknown:
        raise ConfigurationError(
            f"option(s) not supported by the native stack: {', '.join(unknown)}"
        )

    params = {}
    for name in _URI_OPTIONS:
        if name in kwargs:
            value = kwargs[name]
            if value is None:
                continue
            params[name] = value
    if "appname" in kwargs:
        params["appName"] = kwargs["appname"]

    if ":" in host:
        hosts = host
    else:
        hosts = f"{host}:{port}"

    auth_part = ""
    if kwargs.get("username") is not None:
        auth_part = quote_plus(str(kwargs["username"]))
        if kwargs.get("password") is not None:
            auth_part += f":{quote_plus(str(kwargs['password']))}"
        auth_part += "@"

    parts = []
    for name, param_value in params.items():
        if isinstance(param_value, bool):
            strval = "true" if param_value else "false"
        elif name == "readPreference" and hasattr(param_value, "mode"):
            strval = _MODE_NAMES.get(param_value.mode, "primary")
        else:
            strval = str(param_value)
        parts.append(f"{name}={quote_plus(strval)}")
    query = "&".join(parts)
    return f"mongodb://{auth_part}{hosts}/?{query}" if query else f"mongodb://{auth_part}{hosts}/"


def session_options_doc(
    causal_consistency: bool,
    snapshot: bool,
    default_transaction_options: Dict[str, Any] | None,
) -> bytes:
    """Encode SessionOptions kwargs as a BSON payload for _rdriver."""
    doc: Dict[str, Any] = {"causalConsistency": causal_consistency, "snapshot": snapshot}
    if default_transaction_options:
        doc["defaultTransactionOptions"] = _transaction_options(default_transaction_options)
    return encode_doc(doc, DEFAULT_CODEC_OPTIONS)


def transaction_options_doc(options: Dict[str, Any] | None) -> bytes:
    """Encode TransactionOptions kwargs as a BSON payload for _rdriver."""
    if not options:
        return b""
    return encode_doc(_transaction_options(options), DEFAULT_CODEC_OPTIONS)


def _transaction_options(options: Dict[str, Any]) -> Dict[str, Any]:
    """Map TransactionOptions kwargs to the camelCase BSON document.

    The result matches what the Rust driver's TransactionOptions
    deserializes from.
    """
    doc: Dict[str, Any] = {}
    read_concern = options.get("read_concern")
    if read_concern is not None:
        doc["readConcern"] = (
            read_concern.document if hasattr(read_concern, "document") else dict(read_concern)
        )
    write_concern = options.get("write_concern")
    if write_concern is not None:
        doc["writeConcern"] = (
            write_concern.document if hasattr(write_concern, "document") else dict(write_concern)
        )
    read_preference = options.get("read_preference")
    if read_preference is not None:
        doc["readPreference"] = _read_preference_doc(read_preference)
    if options.get("max_commit_time_ms") is not None:
        raise ConfigurationError("maxCommitTimeMS is not supported by the native spike")
    return doc


def _read_preference_doc(read_preference: Any) -> Dict[str, Any]:
    """Map a ReadPreference object to a {mode: name} document.

    The result matches what the Rust driver's ReadPreference
    deserializes from.
    """
    if isinstance(read_preference, dict):
        return read_preference
    mode = getattr(read_preference, "mode", None)
    name = _MODE_NAMES.get(mode) if mode is not None else str(read_preference)
    return {"mode": name or "primary"}


# Connection-string options the spike passes through to the Rust driver.
_URI_OPTIONS = frozenset(
    {
        "authMechanism",
        "authSource",
        "compressors",
        "connectTimeoutMS",
        "directConnection",
        "heartbeatFrequencyMS",
        "journal",
        "loadBalanced",
        "localThresholdMS",
        "maxIdleTimeMS",
        "maxPoolSize",
        "maxStalenessSeconds",
        "minPoolSize",
        "readConcernLevel",
        "readPreference",
        "replicaSet",
        "retryWrites",
        "retryReads",
        "serverSelectionTimeoutMS",
        "socketTimeoutMS",
        "tls",
        "tlsAllowInvalidCertificates",
        # tlsAllowInvalidHostnames is NOT accepted by the Rust driver's
        # connection-string parser (mongodb 3.10.1); it is a documented
        # accepted regression (PYTHON-6314).
        "tlsCAFile",
        "tlsCertificateKeyFile",
        "w",
        "wtimeoutMS",
        "zlibCompressionLevel",
        "appName",
    }
)
