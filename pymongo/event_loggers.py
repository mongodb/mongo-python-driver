# Copyright 2020-present MongoDB, Inc.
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


"""Example event logger classes.

.. versionadded:: 3.11

These loggers can be registered using :func:`register` or
:class:`~pymongo.mongo_client.MongoClient`.

``monitoring.register(CommandLogger())``

or

``MongoClient(event_listeners=[CommandLogger()])``

.. seealso:: This module is compatible with both the synchronous and asynchronous PyMongo APIs.

"""

from __future__ import annotations

import logging

from pymongo import monitoring


class CommandLogger(monitoring.CommandListener):
    """A simple listener that logs command events.

    Listens for :class:`~pymongo.monitoring.CommandStartedEvent`,
    :class:`~pymongo.monitoring.CommandSucceededEvent` and
    :class:`~pymongo.monitoring.CommandFailedEvent` events and
    logs them at the `INFO` severity level using :mod:`logging`.
    .. versionadded:: 3.11
    """

    def started(self, event: monitoring.CommandStartedEvent) -> None:
        """Log the CommandStartedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.CommandStartedEvent`.
        """
        logging.info(
            f"Command {event.command_name} with request id "
            f"{event.request_id} started on server "
            f"{event.connection_id}"
        )

    def succeeded(self, event: monitoring.CommandSucceededEvent) -> None:
        """Log the CommandSucceededEvent.

        :param event: An instance of :class:`~pymongo.monitoring.CommandSucceededEvent`.
        """
        logging.info(
            f"Command {event.command_name} with request id "
            f"{event.request_id} on server {event.connection_id} "
            f"succeeded in {event.duration_micros} "
            "microseconds"
        )

    def failed(self, event: monitoring.CommandFailedEvent) -> None:
        """Log the CommandFailedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.CommandFailedEvent`.
        """
        logging.info(
            f"Command {event.command_name} with request id "
            f"{event.request_id} on server {event.connection_id} "
            f"failed in {event.duration_micros} "
            "microseconds"
        )


class ServerLogger(monitoring.ServerListener):
    """A simple listener that logs server discovery events.

    Listens for :class:`~pymongo.monitoring.ServerOpeningEvent`,
    :class:`~pymongo.monitoring.ServerDescriptionChangedEvent`,
    and :class:`~pymongo.monitoring.ServerClosedEvent`
    events and logs them at the `INFO` severity level using :mod:`logging`.

    .. versionadded:: 3.11
    """

    def opened(self, event: monitoring.ServerOpeningEvent) -> None:
        """Log the ServerOpeningEvent.

        :param event: An instance of :class:`~pymongo.monitoring.ServerOpeningEvent`.
        """
        logging.info(f"Server {event.server_address} added to topology {event.topology_id}")

    def description_changed(self, event: monitoring.ServerDescriptionChangedEvent) -> None:
        """Log the ServerDescriptionChangedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.ServerDescriptionChangedEvent`.
        """
        previous_server_type = event.previous_description.server_type
        new_server_type = event.new_description.server_type
        if new_server_type != previous_server_type:
            # server_type_name was added in PyMongo 3.4
            logging.info(
                f"Server {event.server_address} changed type from "
                f"{event.previous_description.server_type_name} to "
                f"{event.new_description.server_type_name}"
            )

    def closed(self, event: monitoring.ServerClosedEvent) -> None:
        """Log the ServerClosedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.ServerClosedEvent`.
        """
        logging.warning(f"Server {event.server_address} removed from topology {event.topology_id}")


class HeartbeatLogger(monitoring.ServerHeartbeatListener):
    """A simple listener that logs server heartbeat events.

    Listens for :class:`~pymongo.monitoring.ServerHeartbeatStartedEvent`,
    :class:`~pymongo.monitoring.ServerHeartbeatSucceededEvent`,
    and :class:`~pymongo.monitoring.ServerHeartbeatFailedEvent`
    events and logs them at the `INFO` severity level using :mod:`logging`.

    .. versionadded:: 3.11
    """

    def started(self, event: monitoring.ServerHeartbeatStartedEvent) -> None:
        """Log the ServerHeartbeatStartedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.ServerHeartbeatStartedEvent`.
        """
        logging.info(f"Heartbeat sent to server {event.connection_id}")

    def succeeded(self, event: monitoring.ServerHeartbeatSucceededEvent) -> None:
        """Log the ServerHeartbeatSucceededEvent.

        :param event: An instance of :class:`~pymongo.monitoring.ServerHeartbeatSucceededEvent`.
        """
        # The reply.document attribute was added in PyMongo 3.4.
        logging.info(
            f"Heartbeat to server {event.connection_id} succeeded with reply {event.reply.document}"
        )

    def failed(self, event: monitoring.ServerHeartbeatFailedEvent) -> None:
        """Log the ServerHeartbeatFailedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.ServerHeartbeatFailedEvent`.
        """
        logging.warning(
            f"Heartbeat to server {event.connection_id} failed with error {event.reply}"
        )


class TopologyLogger(monitoring.TopologyListener):
    """A simple listener that logs server topology events.

    Listens for :class:`~pymongo.monitoring.TopologyOpenedEvent`,
    :class:`~pymongo.monitoring.TopologyDescriptionChangedEvent`,
    and :class:`~pymongo.monitoring.TopologyClosedEvent`
    events and logs them at the `INFO` severity level using :mod:`logging`.

    .. versionadded:: 3.11
    """

    def opened(self, event: monitoring.TopologyOpenedEvent) -> None:
        """Log the TopologyOpenedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.TopologyOpenedEvent`.
        """
        logging.info(f"Topology with id {event.topology_id} opened")

    def description_changed(self, event: monitoring.TopologyDescriptionChangedEvent) -> None:
        """Log the TopologyDescriptionChangedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.TopologyDescriptionChangedEvent`.
        """
        logging.info(f"Topology description updated for topology id {event.topology_id}")
        previous_topology_type = event.previous_description.topology_type
        new_topology_type = event.new_description.topology_type
        if new_topology_type != previous_topology_type:
            # topology_type_name was added in PyMongo 3.4
            logging.info(
                f"Topology {event.topology_id} changed type from "
                f"{event.previous_description.topology_type_name} to "
                f"{event.new_description.topology_type_name}"
            )
        # The has_writable_server and has_readable_server methods
        # were added in PyMongo 3.4.
        if not event.new_description.has_writable_server():
            logging.warning("No writable servers available.")
        if not event.new_description.has_readable_server():
            logging.warning("No readable servers available.")

    def closed(self, event: monitoring.TopologyClosedEvent) -> None:
        """Log the TopologyClosedEvent.

        :param event: An instance of :class:`~pymongo.monitoring.TopologyClosedEvent`.
        """
        logging.info(f"Topology with id {event.topology_id} closed")


class ConnectionPoolLogger(monitoring.ConnectionPoolListener):
    """A simple listener that logs server connection pool events.

    Listens for :class:`~pymongo.monitoring.PoolCreatedEvent`,
    :class:`~pymongo.monitoring.PoolClearedEvent`,
    :class:`~pymongo.monitoring.PoolClosedEvent`,
    :~pymongo.monitoring.class:`ConnectionCreatedEvent`,
    :class:`~pymongo.monitoring.ConnectionReadyEvent`,
    :class:`~pymongo.monitoring.ConnectionClosedEvent`,
    :class:`~pymongo.monitoring.ConnectionCheckOutStartedEvent`,
    :class:`~pymongo.monitoring.ConnectionCheckOutFailedEvent`,
    :class:`~pymongo.monitoring.ConnectionCheckedOutEvent`,
    and :class:`~pymongo.monitoring.ConnectionCheckedInEvent`
    events and logs them at the `INFO` severity level using :mod:`logging`.

    .. versionadded:: 3.11
    """

    def pool_created(self, event: monitoring.PoolCreatedEvent) -> None:
        """Log the PoolCreatedEvent.

        Emitted when a connection Pool is created.

        :param event: An instance of :class:`~pymongo.monitoring.PoolCreatedEvent`.
        """
        logging.info(f"[pool {event.address}] pool created")

    def pool_ready(self, event: monitoring.PoolReadyEvent) -> None:
        """Log the PoolReadyEvent.

        Emitted when a connection Pool is marked ready.

        :param event: An instance of :class:`~pymongo.monitoring.PoolReadyEvent`.

        .. versionadded:: 4.0
        """
        logging.info(f"[pool {event.address}] pool ready")

    def pool_cleared(self, event: monitoring.PoolClearedEvent) -> None:
        """Log the PoolClearedEvent.

        Emitted when a connection Pool is cleared.

        :param event: An instance of :class:`~pymongo.monitoring.PoolClearedEvent`.
        """
        logging.info(f"[pool {event.address}] pool cleared")

    def pool_closed(self, event: monitoring.PoolClosedEvent) -> None:
        """Log the PoolClosedEvent.

        Emitted when a connection Pool is closed.

        :param event: An instance of :class:`~pymongo.monitoring.PoolClosedEvent`.
        """
        logging.info(f"[pool {event.address}] pool closed")

    def connection_created(self, event: monitoring.ConnectionCreatedEvent) -> None:
        """Log the ConnectionCreatedEvent.

        Emitted when a connection Pool creates a Connection object.

        :param event: An instance of :class:`~pymongo.monitoring.ConnectionCreatedEvent`.
        """
        logging.info(f"[pool {event.address}][conn #{event.connection_id}] connection created")

    def connection_ready(self, event: monitoring.ConnectionReadyEvent) -> None:
        """Log the ConnectionReadyEvent.

        Emitted when a connection has finished its setup, and is now ready to
        use.

        :param event: An instance of :class:`~pymongo.monitoring.ConnectionReadyEvent`.
        """
        logging.info(
            f"[pool {event.address}][conn #{event.connection_id}] connection setup succeeded"
        )

    def connection_closed(self, event: monitoring.ConnectionClosedEvent) -> None:
        """Log the ConnectionClosedEvent.

        Emitted when a connection Pool closes a connection.

        :param event: An instance of :class:`~pymongo.monitoring.ConnectionClosedEvent`.
        """
        logging.info(
            f"[pool {event.address}][conn #{event.connection_id}] "
            f'connection closed, reason: "{event.reason}"'
        )

    def connection_check_out_started(
        self, event: monitoring.ConnectionCheckOutStartedEvent
    ) -> None:
        """Log the ConnectionCheckOutStartedEvent."""
        logging.info(f"[pool {event.address}] connection check out started")

    def connection_check_out_failed(self, event: monitoring.ConnectionCheckOutFailedEvent) -> None:
        """Log the ConnectionCheckOutFailedEvent.

        Emitted when the driver's attempt to check out a connection fails.

        :param event: An instance of :class:`~pymongo.monitoring.ConnectionCheckOutFailedEvent`.
        """
        logging.info(f"[pool {event.address}] connection check out failed, reason: {event.reason}")

    def connection_checked_out(self, event: monitoring.ConnectionCheckedOutEvent) -> None:
        """Log the ConnectionCheckedOutEvent.

        Emitted when the driver successfully checks out a connection.

        :param event: An instance of :class:`~pymongo.monitoring.ConnectionCheckedOutEvent`.
        """
        logging.info(
            f"[pool {event.address}][conn #{event.connection_id}] connection checked out of pool"
        )

    def connection_checked_in(self, event: monitoring.ConnectionCheckedInEvent) -> None:
        """Log the ConnectionCheckedInEvent.

        Emitted when the driver checks in a connection back to the connection
        Pool.

        :param event: An instance of :class:`~pymongo.monitoring.ConnectionCheckedInEvent`.
        """
        logging.info(
            f"[pool {event.address}][conn #{event.connection_id}] connection checked into pool"
        )
