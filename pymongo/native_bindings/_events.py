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

"""Command monitoring bridge for the native stack (PYTHON-6301).

The FFI's ``MongoCommandEventHandler`` delivers command events on the
thread that completed the command (a tokio worker of the shared
runtime). This module converts them to the standard
``pymongo.monitoring`` events and dispatches to the client's registered
``CommandListener`` instances — the same surface
``pymongo.monitoring`` publishes to on the base stack.

The event structs' pointers are valid only for the callback, so the
handler copies the strings and the raw BSON bytes before returning;
the command and reply documents are decoded here — that decode is the
monitoring tax the A/B measures.

When the client has no listeners, ``build_event_handler`` returns None
and ``mongo_client_new`` receives NULL: no events are built or
dispatched, matching the base stack's zero-listener fast path.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import bson
from bson import ObjectId
from bson.codec_options import DEFAULT_CODEC_OPTIONS
from pymongo.helpers_shared import _handle_exception
from pymongo.monitoring import (
    CommandFailedEvent,
    CommandStartedEvent,
    CommandSucceededEvent,
)
from pymongo.native_bindings._ffi import ffi

LOGGER = logging.getLogger("pymongo.monitoring")


def _address(address_cdata) -> tuple:
    text = ffi.string(address_cdata).decode("utf8")
    if text.startswith("/"):
        return (text,)
    host, _, port = text.rpartition(":")
    return (host, int(port))


def _decode_bson(bson_cdata) -> dict:
    if ffi.NULL in (bson_cdata, bson_cdata.data) or bson_cdata.len == 0:
        return {}
    raw = ffi.buffer(bson_cdata.data, bson_cdata.len)[:]
    return bson.decode(raw, codec_options=DEFAULT_CODEC_OPTIONS)


@ffi.callback("void(void*, const FfiCommandStartedEvent*)")
def _started_cb(userdata, event):
    dispatcher = ffi.from_handle(userdata)
    if not dispatcher.listeners:
        return None
    try:
        command_event = CommandStartedEvent(
            _decode_bson(event.command),
            ffi.string(event.db).decode("utf8"),
            event.request_id,
            _address(event.connection_address),
            None,  # The FFI events do not carry an operation id.
            service_id=ObjectId(event.service_id) if event.has_service_id else None,
            server_connection_id=(
                event.connection_server_id if event.connection_server_id >= 0 else None
            ),
        )
    except Exception:
        return _handle_exception()
    for listener in dispatcher.listeners:
        try:
            listener.command_started(command_event)
        except Exception:
            _handle_exception()
    return None


@ffi.callback("void(void*, const FfiCommandSucceededEvent*)")
def _succeeded_cb(userdata, event):
    dispatcher = ffi.from_handle(userdata)
    if not dispatcher.listeners:
        return None
    try:
        command_event = CommandSucceededEvent(
            timedelta(microseconds=event.duration_nanos / 1000.0),
            _decode_bson(event.reply),
            ffi.string(event.command_name).decode("utf8"),
            event.request_id,
            _address(event.connection_address),
            None,
            service_id=ObjectId(event.service_id) if event.has_service_id else None,
            server_connection_id=(
                event.connection_server_id if event.connection_server_id >= 0 else None
            ),
        )
    except Exception:
        return _handle_exception()
    for listener in dispatcher.listeners:
        try:
            listener.command_succeeded(command_event)
        except Exception:
            _handle_exception()
    return None


@ffi.callback("void(void*, const FfiCommandFailedEvent*)")
def _failed_cb(userdata, event):
    dispatcher = ffi.from_handle(userdata)
    if not dispatcher.listeners:
        return None
    try:
        failure: dict = {}
        if event.failure != ffi.NULL:
            failure = {
                "ok": 0,
                "errmsg": ffi.string(event.failure.message).decode("utf8"),
                "code": event.failure.code,
            }
        command_event = CommandFailedEvent(
            timedelta(microseconds=event.duration_nanos / 1000.0),
            failure,
            ffi.string(event.command_name).decode("utf8"),
            event.request_id,
            _address(event.connection_address),
            None,
            service_id=ObjectId(event.service_id) if event.has_service_id else None,
            server_connection_id=(
                event.connection_server_id if event.connection_server_id >= 0 else None
            ),
        )
    except Exception:
        return _handle_exception()
    for listener in dispatcher.listeners:
        try:
            listener.command_failed(command_event)
        except Exception:
            _handle_exception()
    return None


class NativeEventDispatcher:
    """Holds the listeners and the FFI handler for one client's lifetime.

    The cdata handler and the module-level callback objects must live as
    long as the client; the dispatcher instance is kept on the client.
    """

    def __init__(self, listeners):
        self.listeners = list(listeners)
        self._handle = ffi.new_handle(self)
        handler = ffi.new("MongoCommandEventHandler *")
        handler.started = _started_cb
        handler.succeeded = _succeeded_cb
        handler.failed = _failed_cb
        handler.userdata = self._handle
        self._handler = handler

    @property
    def handler(self):
        return self._handler
