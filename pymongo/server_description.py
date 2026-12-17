# Copyright 2014-present MongoDB, Inc.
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

"""Represent one server the driver is connected to.

.. seealso:: This module is compatible with both the synchronous and asynchronous PyMongo APIs.
"""

from __future__ import annotations

import time
import warnings
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from bson import EPOCH_NAIVE
from pymongo.common import WIRE_VERSION_3_6
from pymongo.hello import Hello
from pymongo.server_type import SERVER_TYPE

if TYPE_CHECKING:
    from bson.objectid import ObjectId
    from pymongo.typings import ClusterTime, _Address

if TYPE_CHECKING:
    from collections.abc import Mapping


class ServerDescription:
    """Immutable representation of one server.

    :param address: A (host, port) pair
    :param hello: Optional Hello instance
    :param round_trip_time: Optional float
    :param error: Optional, the last error attempting to connect to the server
    :param round_trip_time: Optional float, the min latency from the most recent samples
    """

    __slots__ = (
        "_address",
        "_all_hosts",
        "_cluster_time",
        "_election_id",
        "_error",
        "_is_readable",
        "_is_writable",
        "_last_update_time",
        "_last_write_date",
        "_ls_timeout_minutes",
        "_max_bson_size",
        "_max_message_size",
        "_max_wire_version",
        "_max_write_batch_size",
        "_me",
        "_min_round_trip_time",
        "_min_wire_version",
        "_primary",
        "_replica_set_name",
        "_round_trip_time",
        "_server_type",
        "_set_version",
        "_tags",
        "_topology_version",
    )

    def __init__(
        self,
        address: _Address,
        hello: Hello[dict[str, Any]] | None = None,
        round_trip_time: float | None = None,
        error: Exception | None = None,
        min_round_trip_time: float = 0.0,
    ) -> None:
        """Initialize a ServerDescription from an optional hello response."""
        self._address = address
        if not hello:
            hello = Hello({})

        self._server_type = hello.server_type
        self._all_hosts = hello.all_hosts
        self._tags = hello.tags
        self._replica_set_name = hello.replica_set_name
        self._primary = hello.primary
        self._max_bson_size = hello.max_bson_size
        self._max_message_size = hello.max_message_size
        self._max_write_batch_size = hello.max_write_batch_size
        self._min_wire_version = hello.min_wire_version
        self._max_wire_version = hello.max_wire_version
        self._set_version = hello.set_version
        self._election_id = hello.election_id
        self._cluster_time = hello.cluster_time
        self._is_writable = hello.is_writable
        self._is_readable = hello.is_readable
        self._ls_timeout_minutes = hello.logical_session_timeout_minutes
        self._round_trip_time = round_trip_time
        self._min_round_trip_time = min_round_trip_time
        self._me = hello.me
        self._last_update_time = time.monotonic()
        self._error = error
        self._topology_version = hello.topology_version
        if error:
            details = getattr(error, "details", None)
            if isinstance(details, dict):
                self._topology_version = details.get("topologyVersion")

        self._last_write_date: float | None
        if hello.last_write_date:
            # Convert from datetime to seconds.
            delta = hello.last_write_date - EPOCH_NAIVE
            self._last_write_date = delta.total_seconds()
        else:
            self._last_write_date = None

    @property
    def address(self) -> _Address:
        """The address (host, port) of this server."""
        return self._address

    @property
    def server_type(self) -> int:
        """The type of this server."""
        return self._server_type

    @property
    def server_type_name(self) -> str:
        """The server type as a human readable string.

        .. versionadded:: 3.4
        """
        return SERVER_TYPE._fields[self._server_type]

    @property
    def all_hosts(self) -> set[tuple[str, int]]:
        """List of hosts, passives, and arbiters known to this server."""
        return self._all_hosts

    @property
    def tags(self) -> Mapping[str, Any]:
        """The replica set tags."""
        return self._tags

    @property
    def replica_set_name(self) -> str | None:
        """Replica set name or None."""
        return self._replica_set_name

    @property
    def primary(self) -> tuple[str, int] | None:
        """This server's opinion about who the primary is, or None."""
        return self._primary

    @property
    def max_bson_size(self) -> int:
        """The maximum BSON document size this server accepts."""
        return self._max_bson_size

    @property
    def max_message_size(self) -> int:
        """The maximum wire message size this server accepts."""
        return self._max_message_size

    @property
    def max_write_batch_size(self) -> int:
        """The maximum number of writes in a batch this server accepts."""
        return self._max_write_batch_size

    @property
    def min_wire_version(self) -> int:
        """The minimum wire version this server supports."""
        return self._min_wire_version

    @property
    def max_wire_version(self) -> int:
        """The maximum wire version this server supports."""
        return self._max_wire_version

    @property
    def set_version(self) -> int | None:
        """The set version of the replica set, or None."""
        return self._set_version

    @property
    def election_id(self) -> ObjectId | None:
        """The election id of the replica set, or None."""
        return self._election_id

    @property
    def cluster_time(self) -> ClusterTime | None:
        """The cluster time of the most recent hello response, or None."""
        return self._cluster_time

    @property
    def election_tuple(self) -> tuple[int | None, ObjectId | None]:
        """Get the deprecated election tuple."""
        warnings.warn(
            "'election_tuple' is deprecated, use  'set_version' and 'election_id' instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return self._set_version, self._election_id

    @property
    def me(self) -> tuple[str, int] | None:
        """The (host, port) of this server as reported by itself, or None."""
        return self._me

    @property
    def logical_session_timeout_minutes(self) -> int | None:
        """The logical session timeout in minutes, or None."""
        return self._ls_timeout_minutes

    @property
    def last_write_date(self) -> float | None:
        """The last write date as seconds since the epoch, or None."""
        return self._last_write_date

    @property
    def last_update_time(self) -> float:
        """The time of the most recent hello response in monotonic seconds."""
        return self._last_update_time

    @property
    def round_trip_time(self) -> float | None:
        """The current average latency or None."""
        # This override is for unittesting only!
        if self._address in self._host_to_round_trip_time:
            return self._host_to_round_trip_time[self._address]

        return self._round_trip_time

    @property
    def min_round_trip_time(self) -> float:
        """The min latency from the most recent samples."""
        return self._min_round_trip_time

    @property
    def error(self) -> Exception | None:
        """The last error attempting to connect to the server, or None."""
        return self._error

    @property
    def is_writable(self) -> bool:
        """Whether this server is writable."""
        return self._is_writable

    @property
    def is_readable(self) -> bool:
        """Whether this server is readable."""
        return self._is_readable

    @property
    def mongos(self) -> bool:
        """Whether this server is a mongos."""
        return self._server_type == SERVER_TYPE.Mongos

    @property
    def is_server_type_known(self) -> bool:
        """Whether the server type is known."""
        return self.server_type != SERVER_TYPE.Unknown

    @property
    def retryable_writes_supported(self) -> bool:
        """Checks if this server supports retryable writes."""
        return (
            self._server_type in (SERVER_TYPE.Mongos, SERVER_TYPE.RSPrimary)
        ) or self._server_type == SERVER_TYPE.LoadBalancer

    @property
    def retryable_reads_supported(self) -> bool:
        """Checks if this server supports retryable writes."""
        return self._max_wire_version >= WIRE_VERSION_3_6

    @property
    def topology_version(self) -> Mapping[str, Any] | None:
        """The topology version, or None."""
        return self._topology_version

    def to_unknown(self, error: Exception | None = None) -> ServerDescription:
        """Return a ServerDescription in the Unknown state."""
        unknown = ServerDescription(self.address, error=error)
        unknown._topology_version = self.topology_version
        return unknown

    def __eq__(self, other: object) -> bool:
        """Check if two server descriptions are equal."""
        if isinstance(other, ServerDescription):
            return (
                (self._address == other.address)
                and (self._server_type == other.server_type)
                and (self._min_wire_version == other.min_wire_version)
                and (self._max_wire_version == other.max_wire_version)
                and (self._me == other.me)
                and (self._all_hosts == other.all_hosts)
                and (self._tags == other.tags)
                and (self._replica_set_name == other.replica_set_name)
                and (self._set_version == other.set_version)
                and (self._election_id == other.election_id)
                and (self._primary == other.primary)
                and (self._ls_timeout_minutes == other.logical_session_timeout_minutes)
                and (self._error == other.error)
            )

        return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __ne__(self, other: object) -> bool:
        """Check if two server descriptions are not equal."""
        return not self == other

    def __repr__(self) -> str:
        """Return a string representation."""
        errmsg = ""
        if self.error:
            errmsg = f", error={self.error!r}"
        return (
            f"<{self.__class__.__name__} {self.address} server_type: {self.server_type_name}, "
            f"rtt: {self.round_trip_time}{errmsg}>"
        )

    # For unittesting only. Use under no circumstances!
    _host_to_round_trip_time: dict = {}  # type: ignore[type-arg]
