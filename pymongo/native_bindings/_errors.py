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

"""Error conversion from _rdriver error payloads to PyMongo exceptions.

The _rdriver layer raises _rdriver.RDriverError carrying a BSON document
describing the driver error (code, codeName, message, errorLabels,
writeErrors, writeConcernError). convert_error decodes that payload and
maps it onto the pymongo exception hierarchy. Error labels (notably
TransientTransactionError) must survive on EVERY mapped type:
with_transaction's retry loop reads them.
"""

from __future__ import annotations

from typing import Any, List

from pymongo.errors import (
    AutoReconnect,
    BulkWriteError,
    DuplicateKeyError,
    InvalidOperation,
    OperationFailure,
    PyMongoError,
    ServerSelectionTimeoutError,
)


def _decode_payload(args: Any) -> dict | None:
    """Decode the RDriverError args into the error document, or None."""
    if not args:
        return None
    payload = args[0]
    if not isinstance(payload, (bytes, bytearray)):
        return None
    import bson

    return bson.decode(bytes(payload))


def _details(labels: List[str], error: dict) -> dict | None:
    """Build the details dict OperationFailure reads error labels from."""
    details = {"errorLabels": labels} if labels else None
    if error.get("baseBackoffMS") is not None:
        details = dict(details or {})
        details["baseBackoffMS"] = error["baseBackoffMS"]
    return details


def convert_error(exc: BaseException) -> PyMongoError:
    """Convert an _rdriver.RDriverError to a PyMongo exception.

    :param exc: The caught _rdriver exception; its ``args[0]`` holds the
        BSON error payload.
    :return: A PyMongo exception corresponding to the payload.
    """
    error = _decode_payload(exc.args) or {}
    message = error.get("message", "Unknown _rdriver error") or "Unknown _rdriver error"
    code = error.get("code")
    labels: List[str] = list(error.get("errorLabels", []))

    error_type = error.get("type")
    if error_type == "ServerSelection":
        # errors={"errorLabels": ...} flows into has_error_label().
        return ServerSelectionTimeoutError(message, errors={"errorLabels": labels})
    if error_type == "Io":
        return AutoReconnect(message, errors={"errorLabels": labels})
    if error_type == "ConnectionPoolCleared":
        return InvalidOperation(message, error_labels=labels)

    # Duplicate-key write errors must surface as DuplicateKeyError to
    # match PyMongo's exception hierarchy (the same code set pymongo's
    # helpers treats as duplicate keys).
    if code in (11000, 11001, 12582):
        return DuplicateKeyError(message, code=code, details=_details(labels, error))
    if code is not None:
        return OperationFailure(message, code=code, details=_details(labels, error))

    write_errors = error.get("writeErrors")
    if write_errors:
        bd: dict = {
            "writeErrors": [
                {
                    "index": we.get("index", 0),
                    "code": we.get("code", 0),
                    "errmsg": we.get("errmsg", ""),
                }
                for we in write_errors
            ],
            "writeConcernErrors": [],
        }
        wce = error.get("writeConcernError")
        if wce:
            bd["writeConcernErrors"].append(
                {"code": wce.get("code", 0), "errmsg": wce.get("errmsg", "")}
            )
        if labels:
            bd["errorLabels"] = labels
        return BulkWriteError(bd)

    return OperationFailure(message, code=code, details=_details(labels, error))
