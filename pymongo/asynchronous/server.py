# Copyright 2014-present MongoDB, Inc.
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

"""Communicate with one MongoDB server in a topology."""

from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Any,
)

from pymongo._telemetry import _SdamTelemetry

if TYPE_CHECKING:
    from queue import Queue
    from weakref import ReferenceType

    from bson.objectid import ObjectId
    from pymongo.asynchronous.monitor import Monitor
    from pymongo.asynchronous.pool import Pool
    from pymongo.monitoring import _EventListeners
    from pymongo.server_description import ServerDescription

_IS_SYNC = False


class Server:
    """Represent one MongoDB server."""

    def __init__(
        self,
        server_description: ServerDescription,
        pool: Pool,
        monitor: Monitor,
        topology_id: ObjectId | None = None,
        listeners: _EventListeners | None = None,
        events: ReferenceType[Queue[Any]] | None = None,
    ) -> None:
        """Initialize a :class:`Server` from the given description, pool, and monitor."""
        self._description = server_description
        self._pool = pool
        self._monitor = monitor
        _events = events() if listeners is not None and listeners.enabled_for_server else None  # type: ignore[misc]
        self._sdam = _SdamTelemetry(topology_id, listeners, _events)  # type: ignore[arg-type]

    async def open(self) -> None:
        """Start monitoring, or restart after a fork.

        Multiple calls have no effect.
        """
        if not self._pool.opts.load_balanced:
            self._monitor.open()

    async def reset(self, service_id: ObjectId | None = None) -> None:
        """Clear the connection pool."""
        await self.pool.reset(service_id)

    async def close(self) -> None:
        """Clear the connection pool and stop the monitor.

        Reconnect with open().
        """
        self._sdam.server_closed(self._description.address)

        try:
            await self._monitor.close()
        finally:
            # The pool must close even if cancellation or an error
            # interrupts the monitor close (PYTHON-6226).
            await self._pool.close()

    async def signal_close(self) -> None:
        """Stop the monitor and clear the pool without joining it.

        Joining blocks on on_change(), which needs the topology lock, so the
        topology defers close() to its unlocked cleanup phase.
        """
        self._sdam.server_closed(self._description.address)
        self._monitor.signal_close()
        await self._pool.close()

    def request_check(self) -> None:
        """Check the server's state soon."""
        self._monitor.request_check()

    @property
    def description(self) -> ServerDescription:
        """Get the latest known description of this server."""
        return self._description

    @description.setter
    def description(self, server_description: ServerDescription) -> None:
        assert server_description.address == self._description.address
        self._description = server_description

    @property
    def pool(self) -> Pool:
        """Get the connection pool for this server."""
        return self._pool

    def __repr__(self) -> str:
        """Return a string representation of this :class:`Server`."""
        return f"<{self.__class__.__name__} {self._description!r}>"
