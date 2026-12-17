"""Command-monitoring bridge for the native (PyO3) clients.

The Rust event handler serializes each crate ``CommandEvent`` to BSON
(one crossing per event) and calls the dispatcher with the payload
bytes; this module decodes it, builds the standard
``pymongo.monitoring`` ``CommandStartedEvent`` / ``CommandSucceededEvent``
/ ``CommandFailedEvent`` objects (the constructors apply the
sensitive-command redaction), and fans out to the user's listeners
under the swallow-and-log contract: a listener must never break the
operation.

No listener = the client never sets the crate's event handler = the
zero-listener fast path (no serialization, no GIL crossing, no
overhead).
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any, Sequence

from bson import decode as _bson_decode
from pymongo.monitoring import (
    CommandFailedEvent,
    CommandStartedEvent,
    CommandSucceededEvent,
)

_logger = logging.getLogger("pymongo.native_bindings.events")


def _connection_id(connection: dict) -> tuple:
    """The standard events' connection_id: the (host, port) address tuple."""
    # ServerAddress serializes as an externally-tagged enum:
    # {"Tcp": {"host": ..., "port": ...}}.
    tcp = (connection.get("address") or {}).get("Tcp") or {}
    return (tcp.get("host", ""), tcp.get("port", 27017))


def _duration(duration: Any) -> timedelta:
    # std::time::Duration serializes as {"secs": int, "nanos": int}.
    if not isinstance(duration, dict):
        return timedelta()
    return timedelta(
        microseconds=int(duration.get("secs", 0)) * 1_000_000
        + int(duration.get("nanos", 0)) // 1000
    )


def _standard_event(event: dict) -> tuple[str, Any]:
    """Decode one serialized crate CommandEvent into (kind, standard event)."""
    connection = event.get("connection") or {}
    connection_id = _connection_id(connection)
    shared = {
        "request_id": event["requestId"],
        "connection_id": connection_id,
        "operation_id": None,
        "service_id": event.get("serviceId"),
        "server_connection_id": connection.get("serverId"),
    }
    if "command" in event:
        return "started", CommandStartedEvent(
            command=event["command"],
            database_name=event.get("db", ""),
            **shared,
        )
    if "reply" in event:
        return "succeeded", CommandSucceededEvent(
            duration=_duration(event.get("duration")),
            reply=event["reply"],
            command_name=event["commandName"],
            database_name=event.get("db", ""),
            **shared,
        )
    return "failed", CommandFailedEvent(
        duration=_duration(event.get("duration")),
        command_name=event["commandName"],
        **shared,
    )


class CommandEventDispatcher:
    """The PyO3 event bridge: called once per serialized crate event."""

    def __init__(self, listeners: Sequence[Any]):
        self._listeners = list(listeners)

    def __call__(self, payload: bytes) -> None:
        try:
            event = _bson_decode(payload)
            kind, standard_event = _standard_event(event)
            for listener in self._listeners:
                try:
                    if kind == "started":
                        listener.started(standard_event)
                    elif kind == "succeeded":
                        listener.succeeded(standard_event)
                    else:
                        listener.failed(standard_event)
                except Exception:
                    _logger.exception(
                        "command listener %r raised; ignored (swallow-and-log)",
                        listener,
                    )
        except Exception:
            _logger.exception("command event dispatch failed; ignored")
