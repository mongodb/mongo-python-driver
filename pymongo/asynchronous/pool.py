# Copyright 2011-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you
# may not use this file except in compliance with the License.  You
# may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.  See the License for the specific language governing
# permissions and limitations under the License.
"""Asynchronous connection pooling for the MongoDB driver."""

from __future__ import annotations

import asyncio
import collections
import os
import time
from typing import (
    TYPE_CHECKING,
    Any,
    NoReturn,
)

from bson import DEFAULT_CODEC_OPTIONS
from pymongo import _csot, helpers_shared
from pymongo.asynchronous.command_runner import run_command
from pymongo.asynchronous.helpers import _handle_reauth
from pymongo.auth_shared import _AuthContext
from pymongo.client_session_shared import _validate_session_write_concern
from pymongo.common import (
    ORDERED_TYPES,
)
from pymongo.errors import (  # type:ignore[attr-defined]
    AutoReconnect,
    ConfigurationError,
    DocumentTooLarge,
    NetworkTimeout,
    NotPrimaryError,
    OperationFailure,
)
from pymongo.hello import Hello
from pymongo.helpers_shared import _get_timeout_details
from pymongo.lock import (
    _async_cond_wait,
    _async_create_condition,
    _async_create_lock,
)
from pymongo.logger import _CONNECTION_LOGGER, _is_debug_enabled
from pymongo.monitoring import (
    ConnectionCheckOutFailedReason,
    ConnectionClosedReason,
)
from pymongo.network_layer import AsyncNetworkingInterface, async_receive_message, async_sendall

# Needed for backwards-compatible imports from pool.py.
from pymongo.pool_options import PoolOptions  # noqa: TC001
from pymongo.pool_shared import (
    _UNDO_OPERATION_COUNT,
    _UNDO_PENDING,
    _UNDO_REQUESTS,
    _UNDO_SOCKETS,
    PoolState,
    SSLErrors,
    _AgnosticBaseConnection,
    _AgnosticBasePool,
    _CancellationContext,
    _configured_protocol_interface,
    _PoolClosedError,
    _raise_connection_failure,
)
from pymongo.read_preferences import ReadPreference
from pymongo.server_type import SERVER_TYPE

if TYPE_CHECKING:
    from collections.abc import Mapping, MutableMapping, Sequence
    from types import TracebackType

    from bson import CodecOptions
    from bson.objectid import ObjectId
    from pymongo.asynchronous.client_session import AsyncClientSession
    from pymongo.asynchronous.mongo_client import AsyncMongoClient, _ClientCheckout
    from pymongo.message import _OpMsg
    from pymongo.read_concern import ReadConcern
    from pymongo.read_preferences import _ServerMode
    from pymongo.typings import _Address, _CollationIn
    from pymongo.write_concern import WriteConcern


_IS_SYNC = False


class AsyncConnection(_AgnosticBaseConnection["Pool"]):
    """Store a connection with some metadata."""

    conn: AsyncNetworkingInterface

    def __init__(
        self,
        conn: AsyncNetworkingInterface,
        pool: Pool,
        address: tuple[str, int],
        id: int,
        is_sdam: bool,
    ):
        """Store a connection with some metadata.

        :param conn: a raw connection object
        :param pool: a Pool instance
        :param address: the server's (host, port)
        :param id: the id of this socket in its pool
        :param is_sdam: SDAM connections do not call hello on creation
        """
        super().__init__(conn, pool, address, id, is_sdam)

    async def unpin(self) -> None:
        """Release this pinned connection."""
        pool = self.pool_ref()
        if pool:
            await pool.checkin(self)
        else:
            await self.close_conn(ConnectionClosedReason.STALE)

    async def hello(self) -> Hello[dict[str, Any]]:
        """Run the hello command on this connection and return the response."""
        return await self._hello(None, None)

    async def _hello(
        self,
        topology_version: Any | None,
        heartbeat_frequency: int | None,
    ) -> Hello[dict[str, Any]]:
        cmd = self.hello_cmd()
        performing_handshake = not self.performed_handshake
        awaitable = False
        cmd["backpressure"] = "2"
        if performing_handshake:
            self.performed_handshake = True
            cmd["client"] = self.opts.metadata
            if self.compression_settings:
                cmd["compression"] = self.compression_settings.compressors
            if self.opts.load_balanced:
                cmd["loadBalanced"] = True
        elif topology_version is not None:
            cmd["topologyVersion"] = topology_version
            assert heartbeat_frequency is not None
            cmd["maxAwaitTimeMS"] = int(heartbeat_frequency * 1000)
            awaitable = True
            # If connect_timeout is None there is no timeout.
            if self.opts.connect_timeout:
                self.set_conn_timeout(self.opts.connect_timeout + heartbeat_frequency)

        creds = self.opts._credentials
        if creds:
            if creds.mechanism == "DEFAULT" and creds.username:
                cmd["saslSupportedMechs"] = creds.source + "." + creds.username
            from pymongo.asynchronous import auth

            auth_ctx = _AuthContext.from_credentials(
                creds, self.address, auth._SPECULATIVE_AUTH_MAP
            )
            if auth_ctx:
                speculative_authenticate = auth_ctx.speculate_command()
                if speculative_authenticate is not None:
                    cmd["speculativeAuthenticate"] = speculative_authenticate
        else:
            auth_ctx = None

        if performing_handshake:
            start = time.monotonic()
        doc = await self.command("admin", cmd, publish_events=False, exhaust_allowed=awaitable)
        if performing_handshake:
            self.connect_rtt = time.monotonic() - start
        hello = Hello(doc, awaitable=awaitable)
        self.is_writable = hello.is_writable
        self.max_wire_version = hello.max_wire_version
        self.max_bson_size = hello.max_bson_size
        self.max_message_size = hello.max_message_size
        self.max_write_batch_size = hello.max_write_batch_size
        self.supports_sessions = (
            hello.logical_session_timeout_minutes is not None and hello.is_readable
        )
        self.logical_session_timeout_minutes: int | None = hello.logical_session_timeout_minutes
        # hello_ok is set from helloOk, which is only returned from ismaster
        # don't overwrite this when connection switches to hello
        self.hello_ok = self.hello_ok or hello.hello_ok
        self.is_repl = hello.server_type in (
            SERVER_TYPE.RSPrimary,
            SERVER_TYPE.RSSecondary,
            SERVER_TYPE.RSArbiter,
            SERVER_TYPE.RSOther,
            SERVER_TYPE.RSGhost,
        )
        self.is_standalone = hello.server_type == SERVER_TYPE.Standalone
        self.is_mongos = hello.server_type == SERVER_TYPE.Mongos
        if performing_handshake and self.compression_settings:
            ctx = self.compression_settings.get_compression_context(hello.compressors)
            self.compression_context = ctx

        self.server_connection_id = hello.connection_id
        if creds:
            self.negotiated_mechs = hello.sasl_supported_mechs
        if auth_ctx:
            auth_ctx.parse_response(hello)  # type:ignore[arg-type]
            if auth_ctx.speculate_succeeded():
                self.auth_ctx = auth_ctx
        if self.opts.load_balanced:
            if not hello.service_id:
                raise ConfigurationError(
                    "Driver attempted to initialize in load balancing mode,"
                    " but the server does not support this mode"
                )
            self.service_id = hello.service_id
            self.generation = self.pool_gen.get(self.service_id)
        return hello

    async def _next_reply(self) -> dict[str, Any]:
        reply = await self.receive_message(None)
        self.more_to_come = reply.more_to_come
        unpacked_docs = reply.unpack_response()
        response_doc = unpacked_docs[0]
        helpers_shared._check_command_response(response_doc, self.max_wire_version)
        return response_doc

    @_handle_reauth
    async def command(
        self,
        dbname: str,
        spec: MutableMapping[str, Any],
        read_preference: _ServerMode = ReadPreference.PRIMARY,
        codec_options: CodecOptions[Mapping[str, Any]] = DEFAULT_CODEC_OPTIONS,  # type: ignore[assignment]
        check: bool = True,
        allowable_errors: Sequence[str | int] | None = None,
        read_concern: ReadConcern | None = None,
        write_concern: WriteConcern | None = None,
        parse_write_concern_error: bool = False,
        collation: _CollationIn | None = None,
        session: AsyncClientSession | None = None,
        client: AsyncMongoClient[Any] | None = None,
        retryable_write: bool = False,
        publish_events: bool = True,
        user_fields: Mapping[str, Any] | None = None,
        exhaust_allowed: bool = False,
    ) -> dict[str, Any]:
        """Execute a command or raise an error.

        :param dbname: name of the database on which to run the command
        :param spec: a command document as a dict, SON, or mapping object
        :param read_preference: a read preference
        :param codec_options: a CodecOptions instance
        :param check: raise OperationFailure if there are errors
        :param allowable_errors: errors to ignore if `check` is True
        :param read_concern: The read concern for this command.
        :param write_concern: The write concern for this command.
        :param parse_write_concern_error: Whether to parse the
            ``writeConcernError`` field in the command response.
        :param collation: The collation for this command.
        :param session: optional AsyncClientSession instance.
        :param client: optional AsyncMongoClient for gossipping $clusterTime.
        :param retryable_write: True if this command is a retryable write.
        :param publish_events: Should we publish events for this command?
        :param user_fields: Response fields that should be decoded
            using the TypeDecoders from codec_options, passed to
            bson._decode_all_selective.
        """
        self.validate_session(client, session)
        session = _validate_session_write_concern(session, write_concern)

        # Ensure command name remains in first place.
        if not isinstance(spec, ORDERED_TYPES):  # type:ignore[arg-type]
            spec = dict(spec)

        if not (write_concern is None or write_concern.acknowledged or collation is None):
            raise ConfigurationError("Collation is unsupported for unacknowledged writes.")

        self.add_server_api(spec)
        if session:
            session._apply_to(spec, retryable_write, read_preference, self)
        self.send_cluster_time(spec, session, client)
        listeners = self.listeners if publish_events else None
        unacknowledged = bool(write_concern and not write_concern.acknowledged)
        if unacknowledged:
            self._raise_if_not_writable()
        try:
            if session is not None and session._starting_transaction:
                session._transaction.set_in_progress()
            return await run_command(
                self,
                dbname,
                spec,
                read_preference,
                codec_options,  # type: ignore[arg-type]
                session,
                client,
                check,
                allowable_errors,
                listeners,
                self.max_bson_size,
                read_concern,
                parse_write_concern_error=parse_write_concern_error,
                collation=collation,
                compression_ctx=self.compression_context,
                unacknowledged=unacknowledged,
                user_fields=user_fields,
                exhaust_allowed=exhaust_allowed,
                write_concern=write_concern,
            )
        except (OperationFailure, NotPrimaryError):
            raise
        # Catch socket.error, KeyboardInterrupt, CancelledError, etc. and close ourselves.
        except BaseException as error:
            await self._raise_connection_failure(error)

    async def send_message(self, message: bytes, max_doc_size: int) -> None:
        """Send a raw BSON message or raise ConnectionFailure.

        If a network exception is raised, the socket is closed.
        """
        if self.max_bson_size is not None and max_doc_size > self.max_bson_size:
            raise DocumentTooLarge(
                f"BSON document too large ({max_doc_size} bytes) - the connected server "
                f"supports BSON document sizes up to {self.max_bson_size} bytes."
            )

        try:
            await async_sendall(self.conn.get_conn, message)
        # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
        except BaseException as error:
            await self._raise_connection_failure(error)

    async def receive_message(self, request_id: int | None) -> _OpMsg:
        """Receive a raw BSON message or raise ConnectionFailure.

        If any exception is raised, the socket is closed.
        """
        try:
            return await async_receive_message(self, request_id, self.max_message_size)
        # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
        except BaseException as error:
            await self._raise_connection_failure(error)

    async def authenticate(self, reauthenticate: bool = False) -> None:
        """Authenticate to the server if needed.

        Can raise ConnectionFailure or OperationFailure.
        """
        # CMAP spec says to publish the ready event only after authenticating
        # the connection.
        if reauthenticate:
            if self.performed_handshake:
                # Existing auth_ctx is stale, remove it.
                self.auth_ctx = None
            self.ready = False
        if not self.ready:
            creds = self.opts._credentials
            if creds:
                from pymongo.asynchronous import auth

                await auth.authenticate(creds, self, reauthenticate=reauthenticate)
            self.ready = True
            self._telemetry.connection_ready(self.id, self.creation_time)

    async def close_conn(self, reason: str | None) -> None:
        """Close this connection with a reason."""
        if self.closed:
            return
        await self._close_conn()
        if reason:
            self._telemetry.connection_closed(self.id, reason)

    async def _close_conn(self) -> None:
        """Close this connection."""
        if self.closed:
            return
        self.closed = True
        self.cancel_context.cancel()
        # Note: We catch exceptions to avoid spurious errors on interpreter
        # shutdown.
        try:
            await self.conn.close()
        except Exception:  # noqa: S110
            pass

    def conn_closed(self) -> bool:
        """Return True if we know socket has been closed, False otherwise."""
        if _IS_SYNC:
            return self.socket_checker.socket_closed(self.conn.get_conn)
        else:
            return self.conn.is_closing()

    async def _raise_connection_failure(self, error: BaseException) -> NoReturn:
        # Catch *all* exceptions from socket methods and close the socket. In
        # regular Python, socket operations only raise socket.error, even if
        # the underlying cause was a Ctrl-C: a signal raised during socket.recv
        # is expressed as an EINTR error from poll. See internal_select_ex() in
        # socketmodule.c. All error codes from poll become socket.error at
        # first. Eventually in PyEval_EvalFrameEx the interpreter checks for
        # signals and throws KeyboardInterrupt into the current frame on the
        # main thread.
        #
        # But in Gevent, the polling mechanism (epoll, kqueue,
        # ..) is called in Python code, which experiences the signal as a
        # KeyboardInterrupt from the start, rather than as an initial
        # socket.error, so we catch that, close the socket, and reraise it.
        #
        # The connection closed event will be emitted later in checkin.
        if self.ready:
            reason = None
        else:
            reason = ConnectionClosedReason.ERROR
        await self.close_conn(reason)
        # SSLError from PyOpenSSL inherits directly from Exception.
        if isinstance(error, (IOError, OSError, *SSLErrors)):
            details = _get_timeout_details(self.opts)
            _raise_connection_failure(self.address, error, timeout_details=details)
        else:
            raise error

    def __repr__(self) -> str:
        """Return a representation of this connection."""
        return "AsyncConnection({}){} at {}".format(
            repr(self.conn),
            (self.closed and " CLOSED") or "",
            id(self),
        )


class Pool(_AgnosticBasePool["AsyncConnection"]):
    """An asynchronous connection pool for a single MongoDB server."""

    def __init__(
        self,
        address: _Address,
        options: PoolOptions,
        is_sdam: bool = False,
        client_id: ObjectId | None = None,
    ):
        """Initialize a new connection pool.

        :param address: a (hostname, port) tuple
        :param options: a PoolOptions instance
        :param is_sdam: whether to call hello for each new connection
        """
        super().__init__(address, options, is_sdam, client_id)
        self.lock = _async_create_lock()

        # The first portion of the wait queue.
        # Enforces: maxPoolSize
        # Also used for: clearing the wait queue
        self.size_cond = _async_create_condition(self.lock)
        # The second portion of the wait queue.
        # Enforces: maxConnecting
        # Also used for: clearing the wait queue
        self._max_connecting_cond = _async_create_condition(self.lock)

    async def ready(self) -> None:
        """Mark the pool as ready for use."""
        # Take the lock to avoid the race condition described in PYTHON-2699.
        async with self.lock:
            if self.state != PoolState.READY:
                self.state = PoolState.READY
                self._telemetry.pool_ready()

    async def _reset(
        self,
        close: bool,
        pause: bool = True,
        service_id: ObjectId | None = None,
        interrupt_connections: bool = False,
    ) -> None:
        old_state = self.state
        async with self.size_cond:
            if self.closed:
                return
            if self.opts.pause_enabled and pause and not self.opts.load_balanced:
                old_state, self.state = self.state, PoolState.PAUSED
            self.gen.inc(service_id)
            newpid = os.getpid()
            if self.pid != newpid:
                self.pid = newpid
                self.active_sockets = 0
                self.operation_count = 0
            if service_id is None:
                sockets, self.conns = self.conns, collections.deque()
            else:
                discard: collections.deque = collections.deque()  # type: ignore[type-arg]
                keep: collections.deque = collections.deque()  # type: ignore[type-arg]
                for conn in self.conns:
                    if conn.service_id == service_id:
                        discard.append(conn)
                    else:
                        keep.append(conn)
                sockets = discard
                self.conns = keep

            if close:
                self.state = PoolState.CLOSED

            # Publish PoolClearedEvent while holding the lock and before
            # notify_all(). This guarantees it is recorded before any waiting
            # thread wakes up and emits ConnectionCheckOutFailedEvent, which
            # also requires size_cond. Without this ordering, a race on
            # free-threaded Python causes ConnectionCheckOutFailedEvent to
            # arrive before PoolClearedEvent (PYTHON-3519).
            if not close and old_state != PoolState.PAUSED:
                self._telemetry.pool_cleared(service_id, interrupt_connections)

            # Clear the wait queue
            self._max_connecting_cond.notify_all()
            self.size_cond.notify_all()

            if interrupt_connections:
                for context in self.active_contexts:
                    context.cancel()

        # CMAP spec says that close() MUST close sockets before publishing the
        # PoolClosedEvent but that reset() SHOULD close sockets *after*
        # publishing the PoolClearedEvent.
        if close:
            if not _IS_SYNC:
                # Shield the gather from a cancelled caller: the detached
                # sockets would leak. Publish the event inside the shield
                # too: the pool is already CLOSED, so no later close()
                # would publish it.

                async def _close_and_publish() -> None:
                    await asyncio.gather(
                        *[conn.close_conn(ConnectionClosedReason.POOL_CLOSED) for conn in sockets],  # type: ignore[func-returns-value]
                        return_exceptions=True,
                    )
                    self._telemetry.pool_closed()

                await asyncio.shield(_close_and_publish())  # type: ignore[func-returns-value]
            else:
                for conn in sockets:
                    await conn.close_conn(ConnectionClosedReason.POOL_CLOSED)
                self._telemetry.pool_closed()
        elif not _IS_SYNC:
            # Shielded as above: a cancelled reset would leak the sockets.
            await asyncio.shield(
                asyncio.gather(
                    *[conn.close_conn(ConnectionClosedReason.STALE) for conn in sockets],  # type: ignore[func-returns-value]
                    return_exceptions=True,
                )
            )
        else:
            for conn in sockets:
                await conn.close_conn(ConnectionClosedReason.STALE)

    async def update_is_writable(self, is_writable: bool | None) -> None:
        """Update the is_writable attribute on all sockets currently in the Pool."""
        self.is_writable = is_writable
        async with self.lock:
            for _socket in self.conns:
                _socket.update_is_writable(self.is_writable)  # type: ignore[arg-type]

    async def reset(
        self, service_id: ObjectId | None = None, interrupt_connections: bool = False
    ) -> None:
        """Reset the pool, closing idle connections and marking in-use ones as stale.

        :param service_id: If given, only idle connections for this service are
            closed and only its in-use connections are marked stale;
            connections for other services stay pooled.
        :param interrupt_connections: If True, also cancel operations running
            on in-use connections. This applies to every in-use connection in
            the pool, even when ``service_id`` limits which connections are
            closed or marked stale.
        """
        await self._reset(
            close=False, service_id=service_id, interrupt_connections=interrupt_connections
        )

    async def reset_without_pause(self) -> None:
        """Reset the pool without pausing it, closing all idle connections."""
        await self._reset(close=False, pause=False)

    async def close(self) -> None:
        """Close the pool, closing all idle connections."""
        await self._reset(close=True)

    async def remove_stale_sockets(self, reference_generation: int) -> None:
        """Remove stale sockets then add new ones if pool is too small and has not been reset.

        The `reference_generation` argument specifies the `generation` at the
        point in time this operation was requested on the pool.
        """
        # Take the lock to avoid the race condition described in PYTHON-2699.
        async with self.lock:
            if self.state != PoolState.READY:
                return

        if self.opts.max_idle_time_seconds is not None:
            close_conns = []
            async with self.lock:
                while (
                    self.conns
                    and self.conns[-1].idle_time_seconds() > self.opts.max_idle_time_seconds
                ):
                    close_conns.append(self.conns.pop())
            if not _IS_SYNC:
                await asyncio.gather(
                    *[conn.close_conn(ConnectionClosedReason.IDLE) for conn in close_conns],  # type: ignore[func-returns-value]
                    return_exceptions=True,
                )
            else:
                for conn in close_conns:
                    await conn.close_conn(ConnectionClosedReason.IDLE)

        while True:
            async with self.size_cond:
                # There are enough sockets in the pool.
                if len(self.conns) + self.active_sockets >= self.opts.min_pool_size:
                    return
                if self.requests >= self.opts.min_pool_size:
                    return
                self.requests += 1
            incremented = False
            try:
                async with self._max_connecting_cond:
                    # If maxConnecting connections are already being created
                    # by this pool then try again later instead of waiting.
                    if self._pending >= self._max_connecting:
                        return
                    self._pending += 1
                    incremented = True
                conn = await self.connect()
                close_conn = False
                async with self.lock:
                    # Close connection and return if the pool was reset during
                    # socket creation or while acquiring the pool lock.
                    if self.gen.get_overall() != reference_generation:
                        close_conn = True
                    if not close_conn:
                        self.conns.appendleft(conn)
                        self.active_contexts.discard(conn.cancel_context)
                if close_conn:
                    await conn.close_conn(ConnectionClosedReason.STALE)
                    return
            finally:
                if incremented:
                    # Notify after adding the socket to the pool.
                    async with self._max_connecting_cond:
                        self._pending -= 1
                        self._max_connecting_cond.notify()

                async with self.size_cond:
                    self.requests -= 1
                    self.size_cond.notify()

    async def connect(self, handler: _ClientCheckout | None = None) -> AsyncConnection:
        """Connect to Mongo and return a new AsyncConnection.

        Can raise ConnectionFailure.

        Note that the pool does not keep a reference to the socket -- you
        must call checkin() when you're done with it.
        """
        async with self.lock:
            conn_id = self.next_connection_id
            self.next_connection_id += 1
            # Use a temporary context so that interrupt_connections can cancel creating the socket.
            tmp_context = _CancellationContext()
            self.active_contexts.add(tmp_context)

        self._telemetry.connection_created(conn_id)

        try:
            networking_interface = await _configured_protocol_interface(
                self.address, self.opts, self._ssl_session_cache
            )
        # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
        except BaseException as error:
            async with self.lock:
                self.active_contexts.discard(tmp_context)
            self._telemetry.connection_closed(conn_id, ConnectionClosedReason.ERROR)
            if isinstance(error, (IOError, OSError, *SSLErrors)):
                details = _get_timeout_details(self.opts)
                # Wrap to AutoReconnect/NetworkTimeout BEFORE labeling so the
                # SystemOverloadedError label lands on the propagated exception.
                try:
                    _raise_connection_failure(self.address, error, timeout_details=details)
                except (AutoReconnect, NetworkTimeout) as wrapped:
                    self._handle_connection_error(wrapped)
                    raise
            self._handle_connection_error(error)
            raise

        conn = AsyncConnection(networking_interface, self, self.address, conn_id, self.is_sdam)  # type: ignore[arg-type]
        async with self.lock:
            self.active_contexts.add(conn.cancel_context)
            self.active_contexts.discard(tmp_context)
        if tmp_context.cancelled:
            conn.cancel_context.cancel()
        completed_hello = False
        try:
            if not self.is_sdam:
                await conn.hello()
                completed_hello = True
                self.is_writable = conn.is_writable
            if handler:
                handler.contribute_socket(conn, completed_handshake=False)

            await conn.authenticate()
        # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
        except BaseException as e:
            async with self.lock:
                self.active_contexts.discard(conn.cancel_context)
            if not completed_hello:
                self._handle_connection_error(e)
            await conn.close_conn(ConnectionClosedReason.ERROR)
            raise

        if handler:
            await handler.client._topology.receive_cluster_time(conn._cluster_time)

        return conn

    def checkout(self, handler: _ClientCheckout | None = None) -> _PoolCheckout:
        """Get a connection from the pool.

        Always use in an async with statement::

            async with pool.checkout() as connection:
                connection.send_message(msg)
                data = connection.receive_message(op_code, request_id)

        Can raise ConnectionFailure or OperationFailure.

        :param handler: A _ClientCheckout error handler.
        """
        return _PoolCheckout(self, handler)

    async def _get_conn(
        self, checkout_started_time: float, handler: _ClientCheckout | None = None
    ) -> AsyncConnection:
        """Get or create a AsyncConnection. Can raise ConnectionFailure."""
        # We use the pid here to avoid issues with fork / multiprocessing.
        # See test.test_client:TestClient.test_fork for an example of
        # what could go wrong otherwise
        if self.pid != os.getpid():
            await self.reset_without_pause()

        if self.closed:
            self._telemetry.checkout_failed(
                "Connection pool was closed",
                ConnectionCheckOutFailedReason.POOL_CLOSED,
                checkout_started_time,
            )
            raise _PoolClosedError(
                "Attempted to check out a connection from closed connection pool"
            )

        # Every counter increment sets a flag in ``applied`` so a failed
        # checkout can restore them exactly once (PYTHON-6136).
        applied = 0
        async with self.lock:
            self.operation_count += 1
            applied |= _UNDO_OPERATION_COUNT

        # Get a free socket or create one.
        if _csot.get_timeout():
            deadline = _csot.get_deadline()
        elif self.opts.wait_queue_timeout:
            deadline = time.monotonic() + self.opts.wait_queue_timeout
        else:
            deadline = None

        try:
            async with self.size_cond:
                self._raise_if_not_ready(checkout_started_time, emit_event=True)
                while not (self.requests < self.max_pool_size):
                    timeout = deadline - time.monotonic() if deadline else None
                    if not await _async_cond_wait(self.size_cond, timeout):
                        # Timed out, notify the next thread to ensure a
                        # timeout doesn't consume the condition.
                        if self.requests < self.max_pool_size:
                            self.size_cond.notify()
                        self._raise_wait_queue_timeout(checkout_started_time)
                    self._raise_if_not_ready(checkout_started_time, emit_event=True)
                self.requests += 1
                applied |= _UNDO_REQUESTS
        except BaseException:
            await self._restore_counters(applied)
            raise

        # We've now acquired the semaphore and must release it on error.
        conn = None
        emitted_event = False
        is_new_conn = False
        try:
            async with self.lock:
                self.active_sockets += 1
                applied |= _UNDO_SOCKETS
            while conn is None:
                # CMAP: we MUST wait for either maxConnecting OR for a socket
                # to be checked back into the pool.
                async with self._max_connecting_cond:
                    self._raise_if_not_ready(checkout_started_time, emit_event=False)
                    while not (self.conns or self._pending < self._max_connecting):
                        timeout = deadline - time.monotonic() if deadline else None
                        if not await _async_cond_wait(self._max_connecting_cond, timeout):
                            # Timed out, notify the next thread to ensure a
                            # timeout doesn't consume the condition.
                            if self.conns or self._pending < self._max_connecting:
                                self._max_connecting_cond.notify()
                            emitted_event = True
                            self._raise_wait_queue_timeout(checkout_started_time)
                        self._raise_if_not_ready(checkout_started_time, emit_event=False)

                    try:
                        conn = self.conns.popleft()
                    except IndexError:
                        self._pending += 1
                        applied |= _UNDO_PENDING
                if conn:  # We got a socket from the pool
                    if await self._perished(conn):
                        conn = None
                        continue
                else:  # We need to create a new connection
                    try:
                        conn = await self.connect(handler=handler)
                        is_new_conn = True
                    finally:
                        async with self._max_connecting_cond:
                            self._pending -= 1
                            applied &= ~_UNDO_PENDING
                            notified = False
                            try:
                                self._max_connecting_cond.notify()
                                notified = True
                            finally:
                                if not notified:
                                    # A kill landed inside notify() (a gevent
                                    # yield point); retry so a waiting
                                    # checkout is not stranded (PYTHON-6136).
                                    self._max_connecting_cond.notify()

            conn.active = True
            # connect() already adds cancel_context for new connections; only add
            # here for reused connections taken from the idle pool.
            if not is_new_conn:
                async with self.lock:
                    self.active_contexts.add(conn.cancel_context)
        # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
        except BaseException:
            try:
                if conn is not None:
                    # We checked out a socket but authentication failed.
                    await conn.close_conn(ConnectionClosedReason.ERROR)
            finally:
                # Restore the counters even if the cleanup above was
                # interrupted (PYTHON-6136).
                await self._restore_counters(applied)

            if not emitted_event:
                self._telemetry.checkout_failed(
                    "An error occurred while trying to establish a new connection",
                    ConnectionCheckOutFailedReason.CONN_ERROR,
                    checkout_started_time,
                )
            raise

        return conn

    async def _restore_counters(self, applied: int) -> None:
        """Restore the counters a failed checkout incremented (PYTHON-6136).

        Gevent grants the re-acquire during unwind (PYTHON-6074). A kill can
        also land inside notify() (a yield point), so notifications are
        tracked and retried separately from the counter restore.
        """
        accounted = False
        notified = 0
        try:
            async with self.size_cond:
                self._restore_applied(applied)
                accounted = True
                if applied & _UNDO_REQUESTS:
                    # A pool slot was freed; wake the next waiting thread.
                    self.size_cond.notify()
                    notified |= _UNDO_REQUESTS
                if applied & _UNDO_PENDING:
                    # A maxConnecting slot was freed; wake the next waiting thread.
                    self._max_connecting_cond.notify()
                    notified |= _UNDO_PENDING
        finally:
            # Always reacquired: `applied` keeps restore-only flags
            # `notified` never tracks, so skipping needs a mask synced
            # to the notify sites. Uncontended acquires don't yield (PYTHON-6136).
            async with self.size_cond:
                if not accounted:
                    self._restore_applied(applied)
                missing = applied & ~notified
                if missing & _UNDO_REQUESTS:
                    self.size_cond.notify()
                if missing & _UNDO_PENDING:
                    self._max_connecting_cond.notify()

    async def checkin(self, conn: AsyncConnection) -> None:
        """Return the connection to the pool, or if it's closed discard it.

        :param conn: The connection to check into the pool.
        """
        txn = conn.pinned_txn
        cursor = conn.pinned_cursor
        conn.active = False
        conn.pinned_txn = False
        conn.pinned_cursor = False
        self._pinned_sockets.discard(conn)
        forked = self.pid != os.getpid()
        # Re-apply the accounting if a BaseException interrupts here (PYTHON-6074).
        close_conn_reason: str | None = None
        emit_closed = False
        accounted = False
        try:
            async with self.size_cond:
                close_conn_reason, emit_closed, appended = self._checkin_apply(
                    conn, txn, cursor, forked
                )
                accounted = True
                if appended:
                    # Notify any threads waiting to create a connection.
                    self._max_connecting_cond.notify()
                self.size_cond.notify()
        finally:
            if not accounted:
                async with self.size_cond:
                    close_conn_reason, emit_closed, appended = self._checkin_apply(
                        conn, txn, cursor, forked
                    )
                    if appended:
                        self._max_connecting_cond.notify()
                    self.size_cond.notify()
        telemetry = self._telemetry
        if telemetry._should_publish or (telemetry._log and _is_debug_enabled(_CONNECTION_LOGGER)):
            telemetry.checked_in(conn.id)
        if emit_closed:
            telemetry.connection_closed(conn.id, ConnectionClosedReason.ERROR)
        if forked:
            await self.reset_without_pause()
        elif close_conn_reason is not None:
            await conn.close_conn(close_conn_reason)

    async def _perished(self, conn: AsyncConnection) -> bool:
        """Return True and close the connection if it is "perished".

        This side-effecty function checks if this socket has been idle for
        for longer than the max idle time, or if the socket has been closed by
        some external network error, or if the socket's generation is outdated.

        Checking sockets lets us avoid seeing *some*
        :class:`~pymongo.errors.AutoReconnect` exceptions on server
        hiccups, etc. We only check if the socket was closed by an external
        error if it has been > 1 second since the socket was checked into the
        pool to keep performance reasonable -
        we can't avoid AutoReconnects completely anyway.
        """
        idle_time_seconds = conn.idle_time_seconds()
        # If socket is idle, open a new one.
        if (
            self.opts.max_idle_time_seconds is not None
            and idle_time_seconds > self.opts.max_idle_time_seconds
        ):
            await conn.close_conn(ConnectionClosedReason.IDLE)
            return True

        check_interval_seconds = self._check_interval_seconds
        if check_interval_seconds is not None and (
            check_interval_seconds == 0 or idle_time_seconds > check_interval_seconds
        ):
            if conn.conn_closed():
                await conn.close_conn(ConnectionClosedReason.ERROR)
                return True

        if self.stale_generation(conn.generation, conn.service_id):
            await conn.close_conn(ConnectionClosedReason.STALE)
            return True

        return False

    def __del__(self) -> None:
        """Close all sockets when the pool is garbage collected."""
        # Avoid ResourceWarnings in Python 3
        # Close all sockets without calling reset() or close() because it is
        # not safe to acquire a lock in __del__.
        if _IS_SYNC:
            for conn in self.conns:
                conn.close_conn(None)  # type: ignore[unused-coroutine]


class _PoolCheckout:
    """Class-based context manager for pool connection checkout."""

    __slots__ = ("_conn", "_handler", "_pool")

    def __init__(
        self,
        pool: Pool,
        handler: _ClientCheckout | None = None,
    ) -> None:
        self._pool = pool
        self._handler = handler
        self._conn: AsyncConnection | None = None

    async def __aenter__(self) -> AsyncConnection:
        pool = self._pool
        telemetry = pool._telemetry
        # Fast path: skip telemetry calls when CMAP events/logging are disabled
        if not telemetry._should_publish and not (
            telemetry._log and _is_debug_enabled(_CONNECTION_LOGGER)
        ):
            conn = await pool._get_conn(time.monotonic(), handler=self._handler)
            self._conn = conn
            return conn
        checkout_started_time = telemetry.checkout_started()

        conn = await pool._get_conn(checkout_started_time, handler=self._handler)
        self._conn = conn
        try:
            telemetry.checkout_succeeded(conn.id, checkout_started_time)
        except BaseException:
            await pool.checkin(conn)
            self._conn = None
            raise
        return conn

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        conn = self._conn
        if conn is None:
            return
        pool = self._pool
        if exc_type is not None:
            # Exception in caller. Ensure the connection gets returned.
            # Note that when pinned is True, the session owns the connection
            # and is responsible for checking it back into the pool.
            # SDAM error handling is performed by _ClientCheckout.__aexit__
            # before this method is called.
            pinned = conn.pinned_txn or conn.pinned_cursor
            if not pinned and conn.active:
                await pool.checkin(conn)
        elif conn.pinned_txn:
            async with pool.lock:
                pool._pinned_sockets.add(conn)
                pool.ntxns += 1
        elif conn.pinned_cursor:
            async with pool.lock:
                pool._pinned_sockets.add(conn)
                pool.ncursors += 1
        elif conn.active:
            await pool.checkin(conn)
