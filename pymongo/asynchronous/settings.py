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

"""Represent MongoClient's configuration."""

from __future__ import annotations

import threading
from collections.abc import Callable, Collection
from typing import TYPE_CHECKING

from pymongo import common
from pymongo.asynchronous import monitor, pool
from pymongo.asynchronous.pool import Pool
from pymongo.common import LOCAL_THRESHOLD_MS, SERVER_SELECTION_TIMEOUT
from pymongo.settings_shared import _BaseTopologySettings

if TYPE_CHECKING:
    from bson.objectid import ObjectId
    from pymongo.pool_options import PoolOptions
    from pymongo.topology_description import _ServerSelector

if TYPE_CHECKING:
    import threading
    from collections.abc import Callable, Collection

_IS_SYNC = False


class TopologySettings(_BaseTopologySettings[type[Pool], type[monitor.Monitor]]):
    """Settings for a topology, including seeds, monitoring, and pool configuration."""

    def __init__(
        self,
        seeds: Collection[tuple[str, int]] | None = None,
        replica_set_name: str | None = None,
        pool_class: type[Pool] | None = None,
        pool_options: PoolOptions | None = None,
        monitor_class: type[monitor.Monitor] | None = None,
        condition_class: type[threading.Condition] | None = None,
        local_threshold_ms: int = LOCAL_THRESHOLD_MS,
        server_selection_timeout: int = SERVER_SELECTION_TIMEOUT,
        heartbeat_frequency: int = common.HEARTBEAT_FREQUENCY,
        server_selector: _ServerSelector | None = None,
        fqdn: str | None = None,
        direct_connection: bool | None = False,
        load_balanced: bool | None = None,
        srv_service_name: str = common.SRV_SERVICE_NAME,
        srv_max_hosts: int = 0,
        srv_allowed_hosts_suffix: str | None = None,
        srv_host_validator: Callable[[str], bool] | None = None,
        server_monitoring_mode: str = common.SERVER_MONITORING_MODE,
        topology_id: ObjectId | None = None,
    ):
        """Represent MongoClient's configuration.

        Take a list of (host, port) pairs and optional replica set name.
        """
        pool_class = pool_class or pool.Pool
        monitor_class = monitor_class or monitor.Monitor
        super().__init__(
            pool_class,
            monitor_class,
            seeds,
            replica_set_name,
            pool_options,
            condition_class,
            local_threshold_ms,
            server_selection_timeout,
            heartbeat_frequency,
            server_selector,
            fqdn,
            direct_connection,
            load_balanced,
            srv_service_name,
            srv_max_hosts,
            srv_allowed_hosts_suffix,
            srv_host_validator,
            server_monitoring_mode,
            topology_id,
        )
