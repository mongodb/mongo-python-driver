# Copyright 2014-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Test the topology module."""

from __future__ import annotations

import asyncio
import os
import platform
import socketserver
import struct
import sys
import threading
import time
import unittest
import warnings
from asyncio import StreamReader, StreamWriter
from pathlib import Path
from typing import Any

from pymongo.asynchronous.monitor import Monitor
from pymongo.asynchronous.pool import AsyncConnection
from pymongo.errors import ConnectionFailure
from pymongo.operations import _Op
from pymongo.server_selectors import writable_server_selector
from test.asynchronous.helpers import ConcurrentRunner
from test.utils_shared import delay

sys.path[0:0] = [""]

from unittest.mock import patch

from bson import Timestamp, json_util
from bson import decode as bson_decode
from bson import encode as bson_encode
from pymongo import common, monitoring
from pymongo.asynchronous.settings import TopologySettings
from pymongo.asynchronous.topology import Topology
from pymongo.asynchronous.uri_parser import parse_uri
from pymongo.errors import (
    AutoReconnect,
    ConfigurationError,
    NetworkTimeout,
    NotPrimaryError,
    OperationFailure,
)
from pymongo.hello import Hello, HelloCompat
from pymongo.helpers_shared import _check_command_response, _check_write_command_response
from pymongo.monitoring import (
    ConnectionCheckOutFailedEvent,
    PoolClearedEvent,
    ServerHeartbeatFailedEvent,
    ServerHeartbeatStartedEvent,
)
from pymongo.server_description import SERVER_TYPE, ServerDescription
from pymongo.topology_description import TOPOLOGY_TYPE, TopologyDescription
from pymongo.topology_shared import _ErrorContext
from test.asynchronous import (
    AsyncIntegrationTest,
    AsyncPyMongoTestCase,
    AsyncUnitTest,
    async_client_context,
    unittest,
)
from test.asynchronous.pymongo_mocks import DummyMonitor
from test.asynchronous.unified_format import generate_test_classes, get_test_path
from test.asynchronous.utils import (
    async_get_pool,
)
from test.utils_shared import (
    CMAPListener,
    HeartbeatEventListener,
    HeartbeatEventsListListener,
    assertion_context,
    async_barrier_wait,
    async_create_barrier,
    async_wait_until,
    server_name_to_type,
)

_IS_SYNC = False

SDAM_PATH = get_test_path("discovery_and_monitoring")


async def create_mock_topology(uri, monitor_class=DummyMonitor):
    parsed_uri = await parse_uri(uri)
    replica_set_name = None
    direct_connection = None
    load_balanced = None
    if "replicaSet" in parsed_uri["options"]:
        replica_set_name = parsed_uri["options"]["replicaSet"]
    if "directConnection" in parsed_uri["options"]:
        direct_connection = parsed_uri["options"]["directConnection"]
    if "loadBalanced" in parsed_uri["options"]:
        load_balanced = parsed_uri["options"]["loadBalanced"]

    topology_settings = TopologySettings(
        parsed_uri["nodelist"],
        replica_set_name=replica_set_name,
        monitor_class=monitor_class,
        direct_connection=direct_connection,
        load_balanced=load_balanced,
    )

    c = Topology(topology_settings)
    await c.open()
    return c


async def got_hello(topology, server_address, hello_response):
    server_description = ServerDescription(server_address, Hello(hello_response), 0)
    await topology.on_change(server_description)


async def got_app_error(topology, app_error):
    server_address = common.partition_node(app_error["address"])
    server = topology.get_server_by_address(server_address)
    error_type = app_error["type"]
    generation = app_error.get("generation", server.pool.gen.get_overall())
    when = app_error["when"]
    max_wire_version = app_error["maxWireVersion"]
    # XXX: We could get better test coverage by mocking the errors on the
    # Pool/AsyncConnection.
    try:
        if error_type == "command":
            _check_command_response(app_error["response"], max_wire_version)
            _check_write_command_response(app_error["response"])
        elif error_type == "network":
            raise AutoReconnect("mock non-timeout network error")
        elif error_type == "timeout":
            raise NetworkTimeout("mock network timeout error")
        else:
            raise AssertionError(f"unknown error type: {error_type}")
        raise AssertionError
    except (AutoReconnect, NotPrimaryError, OperationFailure) as e:
        if when == "beforeHandshakeCompletes":
            # The pool would have added the SystemOverloadedError in this case.
            if isinstance(e, AutoReconnect):
                e._add_error_label("SystemOverloadedError")
            completed_handshake = False
        elif when == "afterHandshakeCompletes":
            completed_handshake = True
        else:
            raise AssertionError(f"Unknown when field {when}")

        await topology.handle_error(
            server_address,
            _ErrorContext(e, max_wire_version, generation, completed_handshake, None),
        )


def get_type(topology, hostname):
    description = topology.get_server_by_address((hostname, 27017)).description
    return description.server_type


class TestAllScenarios(AsyncUnitTest):
    pass


def topology_type_name(topology_type):
    return TOPOLOGY_TYPE._fields[topology_type]


def server_type_name(server_type):
    return SERVER_TYPE._fields[server_type]


def check_outcome(self, topology, outcome):
    expected_servers = outcome["servers"]

    # Check weak equality before proceeding.
    self.assertEqual(len(topology.description.server_descriptions()), len(expected_servers))

    if outcome.get("compatible") is False:
        with self.assertRaises(ConfigurationError):
            topology.description.check_compatible()
    else:
        # No error.
        topology.description.check_compatible()

    # Since lengths are equal, every actual server must have a corresponding
    # expected server.
    for expected_server_address, expected_server in expected_servers.items():
        node = common.partition_node(expected_server_address)
        self.assertTrue(topology.has_server(node))
        actual_server = topology.get_server_by_address(node)
        actual_server_description = actual_server.description
        expected_server_type = server_name_to_type(expected_server["type"])

        self.assertEqual(
            server_type_name(expected_server_type),
            server_type_name(actual_server_description.server_type),
        )
        expected_error = expected_server.get("error")
        if expected_error:
            self.assertIn(expected_error, str(actual_server_description.error))

        self.assertEqual(expected_server.get("setName"), actual_server_description.replica_set_name)

        self.assertEqual(expected_server.get("setVersion"), actual_server_description.set_version)

        self.assertEqual(expected_server.get("electionId"), actual_server_description.election_id)

        self.assertEqual(
            expected_server.get("topologyVersion"), actual_server_description.topology_version
        )

        expected_pool = expected_server.get("pool")
        if expected_pool:
            self.assertEqual(expected_pool.get("generation"), actual_server.pool.gen.get_overall())

    self.assertEqual(outcome["setName"], topology.description.replica_set_name)
    self.assertEqual(
        outcome.get("logicalSessionTimeoutMinutes"),
        topology.description.logical_session_timeout_minutes,
    )

    expected_topology_type = getattr(TOPOLOGY_TYPE, outcome["topologyType"])
    self.assertEqual(
        topology_type_name(expected_topology_type),
        topology_type_name(topology.description.topology_type),
    )

    self.assertEqual(outcome.get("maxSetVersion"), topology.description.max_set_version)
    self.assertEqual(outcome.get("maxElectionId"), topology.description.max_election_id)


def create_test(scenario_def):
    async def run_scenario(self):
        c = await create_mock_topology(scenario_def["uri"])

        for i, phase in enumerate(scenario_def["phases"]):
            # Including the phase description makes failures easier to debug.
            description = phase.get("description", str(i))
            with assertion_context(f"phase: {description}"):
                for response in phase.get("responses", []):
                    await got_hello(c, common.partition_node(response[0]), response[1])

                for app_error in phase.get("applicationErrors", []):
                    await got_app_error(c, app_error)

                check_outcome(self, c, phase["outcome"])

    return run_scenario


def create_tests():
    for dirpath, _, filenames in os.walk(SDAM_PATH):
        dirname = os.path.split(dirpath)[-1]
        # SDAM unified tests are handled separately.
        if dirname == "unified":
            continue

        for filename in filenames:
            if os.path.splitext(filename)[1] != ".json":
                continue
            with open(os.path.join(dirpath, filename), encoding="utf-8") as scenario_stream:
                scenario_def = json_util.loads(scenario_stream.read())

            # Construct test from scenario.
            new_test = create_test(scenario_def)
            test_name = f"test_{dirname}_{os.path.splitext(filename)[0]}"

            new_test.__name__ = test_name

            # Skip scenarios where all mock server responses report a wire
            # version below the minimum supported (server no longer reachable).
            max_version = max(
                (
                    r[1].get("maxWireVersion", 0)
                    for phase in scenario_def.get("phases", [])
                    for r in phase.get("responses", [])
                ),
                default=common.MIN_SUPPORTED_WIRE_VERSION,
            )
            if max_version < common.MIN_SUPPORTED_WIRE_VERSION:
                new_test = unittest.skip(
                    f"Server wire version {max_version} is below minimum "
                    f"{common.MIN_SUPPORTED_WIRE_VERSION}"
                )(new_test)

            setattr(TestAllScenarios, new_test.__name__, new_test)


create_tests()


class TestClusterTimeComparison(AsyncPyMongoTestCase):
    async def test_cluster_time_comparison(self):
        t = await create_mock_topology("mongodb://host")

        async def send_cluster_time(time, inc):
            old = t.max_cluster_time()
            new = {"clusterTime": Timestamp(time, inc)}
            await got_hello(
                t,
                ("host", 27017),
                {
                    "ok": 1,
                    "minWireVersion": 0,
                    "maxWireVersion": common.MIN_SUPPORTED_WIRE_VERSION,
                    "$clusterTime": new,
                },
            )

            actual = t.max_cluster_time()
            # We never update $clusterTime from monitoring connections.
            self.assertEqual(actual, old)

        await send_cluster_time(0, 1)
        await send_cluster_time(2, 2)
        await send_cluster_time(2, 1)
        await send_cluster_time(1, 3)
        await send_cluster_time(2, 3)


class TestIgnoreStaleErrors(AsyncIntegrationTest):
    @unittest.skipIf(
        sys.platform == "darwin" and platform.machine() == "arm64" and "CI" in os.environ,
        "PYTHON-5861: asyncio.Barrier hangs on macOS ARM64 CI",
    )
    async def test_ignore_stale_connection_errors(self):
        N_TASKS = 5
        barrier = async_create_barrier(N_TASKS)
        client = await self.async_rs_or_single_client(minPoolSize=N_TASKS)

        # Wait for initial discovery.
        await client.admin.command("ping")
        pool = await async_get_pool(client)
        starting_generation = pool.gen.get_overall()
        await async_wait_until(lambda: len(pool.conns) == N_TASKS, "created conns")

        async def mock_command(*args, **kwargs):
            # Synchronize all tasks to ensure they use the same generation.
            await async_barrier_wait(barrier, timeout=30)
            raise AutoReconnect("mock AsyncConnection.command error")

        for conn in pool.conns:
            conn.command = mock_command

        async def insert_command(i):
            try:
                await client.test.command("insert", "test", documents=[{"i": i}])
            except AutoReconnect:
                pass

        tasks = [ConcurrentRunner(target=insert_command, args=(i,)) for i in range(N_TASKS)]
        for t in tasks:
            await t.start()
        for t in tasks:
            await t.join()

        # Expect a single pool reset for the network error
        self.assertEqual(starting_generation + 1, pool.gen.get_overall())

        # Server should be selectable.
        await client.admin.command("ping")


class CMAPHeartbeatListener(HeartbeatEventListener, CMAPListener):
    pass


class TestPoolManagement(AsyncIntegrationTest):
    @async_client_context.require_failCommand_appName
    async def test_pool_unpause(self):
        # This test implements the prose test "AsyncConnection Pool Management"
        listener = CMAPHeartbeatListener()
        # Force polling: streaming's RTT monitor sends its own hello calls with the same
        # appName, which can consume the failCommand's mode.times budget before the SDAM
        # heartbeat monitor's hello does, so ServerHeartbeatFailedEvent never fires (PYTHON-6003).
        _ = await self.async_single_client(
            appName="SDAMPoolManagementTest",
            heartbeatFrequencyMS=500,
            event_listeners=[listener],
            serverMonitoringMode="poll",
        )
        # Assert that AsyncConnectionPoolReadyEvent occurs after the first
        # ServerHeartbeatSucceededEvent.
        await listener.async_wait_for_event(monitoring.PoolReadyEvent, 1)
        pool_ready = listener.events_by_type(monitoring.PoolReadyEvent)[0]
        hb_succeeded = listener.events_by_type(monitoring.ServerHeartbeatSucceededEvent)[0]
        self.assertGreater(listener.events.index(pool_ready), listener.events.index(hb_succeeded))

        listener.reset()
        fail_hello = {
            "mode": {"times": 2},
            "data": {
                "failCommands": [HelloCompat.LEGACY_CMD, "hello"],
                "errorCode": 1234,
                "appName": "SDAMPoolManagementTest",
            },
        }
        async with self.fail_point(fail_hello):
            await listener.async_wait_for_event(monitoring.ServerHeartbeatFailedEvent, 1)
            await listener.async_wait_for_event(monitoring.PoolClearedEvent, 1)
            await listener.async_wait_for_event(monitoring.ServerHeartbeatSucceededEvent, 1)
            await listener.async_wait_for_event(monitoring.PoolReadyEvent, 1)

    @async_client_context.require_failCommand_appName
    @async_client_context.require_test_commands
    @async_client_context.require_async
    async def test_connection_close_does_not_block_other_operations(self):
        listener = CMAPHeartbeatListener()
        client = await self.async_single_client(
            appName="SDAMConnectionCloseTest",
            event_listeners=[listener],
            heartbeatFrequencyMS=500,
            minPoolSize=10,
        )
        server = await (await client._get_topology()).select_server(
            writable_server_selector, _Op.TEST
        )
        await async_wait_until(
            lambda: len(server._pool.conns) == 10,
            "pool initialized with 10 connections",
        )

        await client.db.coll.insert_one({"x": 1})
        close_delay = 0.1
        latencies = []
        should_exit = []

        async def run_task():
            while True:
                start_time = time.monotonic()
                await client.db.coll.find_one({})
                elapsed = time.monotonic() - start_time
                latencies.append(elapsed)
                if should_exit:
                    break
                await asyncio.sleep(0.001)

        task = ConcurrentRunner(target=run_task)
        await task.start()
        original_close = AsyncConnection.close_conn
        try:
            # Artificially delay the close operation to simulate a slow close
            async def mock_close(self, reason):
                await asyncio.sleep(close_delay)
                await original_close(self, reason)

            AsyncConnection.close_conn = mock_close

            fail_hello = {
                "mode": {"times": 4},
                "data": {
                    "failCommands": [HelloCompat.LEGACY_CMD, "hello"],
                    "errorCode": 91,
                    "appName": "SDAMConnectionCloseTest",
                },
            }
            async with self.fail_point(fail_hello):
                # Wait for server heartbeat to fail
                await listener.async_wait_for_event(monitoring.ServerHeartbeatFailedEvent, 1)
            # Wait until all idle connections are closed to simulate real-world conditions
            await listener.async_wait_for_event(monitoring.ConnectionClosedEvent, 10)
            # Wait for one more find to complete after the pool has been reset, then shutdown
            # task
            n = len(latencies)
            await async_wait_until(lambda: len(latencies) >= n + 1, "run one more find")
            should_exit.append(True)
            await task.join()
            # No operation latency should not significantly exceed close_delay
            self.assertLessEqual(max(latencies), close_delay * 5.0)
        finally:
            AsyncConnection.close_conn = original_close


class TestPoolBackpressure(AsyncIntegrationTest):
    @async_client_context.require_version_min(7, 0, 0)
    @unittest.skipIf(
        sys.platform == "darwin" and "CI" in os.environ,
        "PYTHON-5861: $where is too slow on macOS CI",
    )
    async def test_connection_pool_is_not_cleared(self):
        listener = CMAPListener()

        # Create a client that listens to CMAP events, with maxConnecting=100.
        client = await self.async_rs_or_single_client(maxConnecting=100, event_listeners=[listener])

        # setParameter needs to be set on each mongos in a sharded cluster
        if async_client_context.mongoses:
            admin_clients = [
                await self.async_single_client("{}:{}".format(*address))
                for address in async_client_context.mongoses
            ]
        else:
            admin_clients = [client]

        # Disable the ingress rate limiter on teardown.
        # Sleep for 1 second before disabling to avoid the rate limiter.
        async def teardown():
            await asyncio.sleep(1)
            for admin_client in admin_clients:
                await admin_client.admin.command(
                    "setParameter", 1, ingressConnectionEstablishmentRateLimiterEnabled=False
                )

        self.addAsyncCleanup(teardown)

        # Enable the ingress rate limiter.
        for admin_client in admin_clients:
            await admin_client.admin.command(
                "setParameter", 1, ingressConnectionEstablishmentRateLimiterEnabled=True
            )
            await admin_client.admin.command(
                "setParameter", 1, ingressConnectionEstablishmentRatePerSec=20
            )
            await admin_client.admin.command(
                "setParameter", 1, ingressConnectionEstablishmentBurstCapacitySecs=1
            )
            await admin_client.admin.command(
                "setParameter", 1, ingressConnectionEstablishmentMaxQueueDepth=1
            )

        # Make sure the collection has at least one document.
        await client.db.coll.delete_many({})
        await client.db.coll.insert_one({})

        # Run a slow operation to tie up the connection.
        async def target():
            try:
                await client.db.coll.find_one({"$where": delay(0.1)})
            except ConnectionFailure:
                pass

        # Run 100 parallel operations that contend for connections.
        tasks = [ConcurrentRunner(target=target) for _ in range(100)]
        for t in tasks:
            await t.start()
        for t in tasks:
            await t.join()

        # Verify there were at least 10 connection checkout failed event but no pool cleared events.
        self.assertGreater(len(listener.events_by_type(ConnectionCheckOutFailedEvent)), 10)
        self.assertEqual(len(listener.events_by_type(PoolClearedEvent)), 0)


class TestServerMonitoringMode(AsyncIntegrationTest):
    @async_client_context.require_no_load_balancer
    async def asyncSetUp(self):
        await super().asyncSetUp()

    async def test_rtt_connection_is_enabled_stream(self):
        client = await self.async_rs_or_single_client(serverMonitoringMode="stream")
        await client.admin.command("ping")

        def predicate():
            for server in client._topology._servers.values():
                monitor = server._monitor
                if not monitor._stream:
                    return False
                if async_client_context.version >= (4, 4):
                    if _IS_SYNC:
                        if monitor._rtt_monitor._executor._thread is None:
                            return False
                    elif monitor._rtt_monitor._executor._task is None:
                        return False
                elif _IS_SYNC:
                    if monitor._rtt_monitor._executor._thread is not None:
                        return False
                elif monitor._rtt_monitor._executor._task is not None:
                    return False
            return True

        await async_wait_until(predicate, "find all RTT monitors")

    async def test_rtt_connection_is_disabled_poll(self):
        client = await self.async_rs_or_single_client(serverMonitoringMode="poll")

        await self.assert_rtt_connection_is_disabled(client)

    async def test_rtt_connection_is_disabled_auto(self):
        envs = [
            {"AWS_EXECUTION_ENV": "AWS_Lambda_python3.10"},
            {"FUNCTIONS_WORKER_RUNTIME": "python"},
            {"K_SERVICE": "gcpservicename"},
            {"FUNCTION_NAME": "gcpfunctionname"},
            {"VERCEL": "1"},
        ]
        for env in envs:
            with patch.dict("os.environ", env):
                client = await self.async_rs_or_single_client(serverMonitoringMode="auto")
                await self.assert_rtt_connection_is_disabled(client)

    async def assert_rtt_connection_is_disabled(self, client):
        await client.admin.command("ping")
        for server in client._topology._servers.values():
            monitor = server._monitor
            self.assertFalse(monitor._stream)
            if _IS_SYNC:
                self.assertIsNone(monitor._rtt_monitor._executor._thread)
            else:
                self.assertIsNone(monitor._rtt_monitor._executor._task)


class MockTCPHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.server.events.append("client connected")
        if self.request.recv(1024).strip():
            self.server.events.append("client hello received")
        self.request.close()


class TCPServer(socketserver.TCPServer):
    allow_reuse_address = True

    def handle_request_and_shutdown(self):
        self.handle_request()
        self.server_close()


class TestHeartbeatStartOrdering(AsyncPyMongoTestCase):
    async def test_heartbeat_start_ordering(self):
        events = []
        listener = HeartbeatEventsListListener(events)

        if _IS_SYNC:
            server = TCPServer(("localhost", 9999), MockTCPHandler)
            server.events = events
            server_thread = ConcurrentRunner(target=server.handle_request_and_shutdown)
            await server_thread.start()
            _c = await self.simple_client(
                "mongodb://localhost:9999",
                serverSelectionTimeoutMS=500,
                event_listeners=(listener,),
            )
            await server_thread.join()
            listener.wait_for_event(ServerHeartbeatStartedEvent, 1)
            listener.wait_for_event(ServerHeartbeatFailedEvent, 1)

        else:

            async def handle_client(reader: StreamReader, writer: StreamWriter):
                events.append("client connected")
                if (await reader.read(1024)).strip():
                    events.append("client hello received")
                writer.close()
                await writer.wait_closed()

            server = await asyncio.start_server(handle_client, "localhost", 9999)
            server.events = events
            await server.start_serving()
            _c = self.simple_client(
                "mongodb://localhost:9999",
                serverSelectionTimeoutMS=500,
                event_listeners=(listener,),
            )
            await _c.aconnect()

            await listener.async_wait_for_event(ServerHeartbeatStartedEvent, 1)
            await listener.async_wait_for_event(ServerHeartbeatFailedEvent, 1)

            server.close()
            await server.wait_closed()
            await _c.close()

        self.assertEqual(
            events,
            [
                "serverHeartbeatStartedEvent",
                "client connected",
                "client hello received",
                "serverHeartbeatFailedEvent",
            ],
        )


class TestMonitorRecoversAfterSelfRemoval(AsyncUnitTest):
    @unittest.skipUnless(not _IS_SYNC, "PYTHON-6226: monitor task self-cancellation is async-only")
    async def test_monitor_recovers_after_self_removal(self):
        # Regression test for PYTHON-6226: a monitor that closed its own
        # server used to cancel itself, leaving the client stuck in
        # ReplicaSetNoPrimary. The client must recover.

        # Fake two-node replica set on ephemeral ports.
        role: dict[int, str] = {}
        hosts: list[str] = []

        def make_handler(port_box):
            async def handle(reader: StreamReader, writer: StreamWriter):
                port = port_box["port"]
                try:
                    while True:
                        length, req_id, _, _ = struct.unpack(
                            # The ignore is for the sync mirror, where
                            # unasync turns this read into a bare call.
                            "<iiii",
                            await reader.readexactly(16),  # type: ignore[arg-type]
                        )
                        body = await reader.readexactly(length - 16)
                        cmd = next(iter(bson_decode(body[5:]))).lower()
                        if cmd in ("hello", "ismaster"):
                            reply: dict[str, Any] = {
                                "ok": 1,
                                "minWireVersion": 0,
                                "maxWireVersion": 21,
                            }
                            if role[port] != "standalone":
                                reply |= {
                                    "setName": "rs",
                                    "hosts": hosts,
                                    "me": f"127.0.0.1:{port}",
                                    "primary": hosts[1],
                                    "secondary": role[port] == "secondary",
                                    "isWritablePrimary": role[port] == "primary",
                                }
                        else:
                            reply = {"ok": 1}
                        data = b"\0" * 5 + bson_encode(reply)
                        writer.write(struct.pack("<iiii", 16 + len(data), 0, req_id, 2013) + data)
                except (asyncio.IncompleteReadError, ConnectionError):
                    writer.close()

            return handle

        servers = []
        ports = []
        for _ in range(2):
            port_box: dict[str, int] = {}
            server = await asyncio.start_server(make_handler(port_box), "127.0.0.1", 0)
            port_box["port"] = server.sockets[0].getsockname()[1]
            ports.append(port_box["port"])
            servers.append(server)

        hosts[:] = [f"127.0.0.1:{p}" for p in ports]
        role[ports[0]] = "secondary"
        role[ports[1]] = "primary"

        client = self.simple_client(
            f"mongodb://{','.join(hosts)}",
            replicaSet="rs",
            heartbeatFrequencyMS=500,  # driver minimum
            serverMonitoringMode="poll",
            serverSelectionTimeoutMS=2000,
        )
        try:
            await client.admin.command("ping")

            # Each node briefly removes itself from the topology, then
            # recovers.
            for port, original in list(role.items()):
                role[port] = "standalone"
                await asyncio.sleep(2.0)
                role[port] = original
                await asyncio.sleep(2.0)

            # Both monitors self-removed; the client must recover.
            await client.admin.command("ping")
        finally:
            # Close the client first: on Python 3.12+ Server.wait_closed()
            # waits for accepted connections to disconnect (PYTHON-6226).
            await client.close()
            for server in servers:
                server.close()
            await asyncio.gather(*[server.wait_closed() for server in servers])


class TestServerRemovalHardening(AsyncUnitTest):
    @unittest.skipUnless(not _IS_SYNC, "PYTHON-6226: task cancellation is async-only")
    async def test_removal_bookkeeping_survives_close_cancellation(self):
        # Hardening for PYTHON-6226: record the monitor and pop the server
        # before close(), so cancellation during close() cannot strand it.

        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        address_b = ("b", 27017)
        victim = topology._servers[address_b]

        async def cancelling_close():
            # Simulate an executor cancelling the task that closes it.
            asyncio.current_task().cancel()
            await asyncio.sleep(0)

        # A description that no longer contains the victim.
        descriptions = topology._description.server_descriptions()
        topology._description = TopologyDescription(
            TOPOLOGY_TYPE.Unknown,
            {addr: sd for addr, sd in descriptions.items() if addr != address_b},
            None,
            None,
            None,
            topology._settings,
        )

        async def remove_victim():
            async with topology._lock:
                with patch.object(victim, "signal_close", cancelling_close):
                    await topology._update_servers()

        task = asyncio.create_task(remove_victim())
        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertNotIn(address_b, topology._servers)
        self.assertIn(victim._monitor, topology._monitor_tasks)

    @unittest.skipUnless(not _IS_SYNC, "PYTHON-6226: task cancellation is async-only")
    async def test_pool_closes_when_monitor_close_is_cancelled(self):
        # A cancelled monitor close must not leave the application pool open.

        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        victim = topology._servers[("a", 27017)]

        async def cancelling_monitor_close():
            asyncio.current_task().cancel()
            await asyncio.sleep(0)

        async def close_victim():
            with patch.object(victim._monitor, "close", cancelling_monitor_close):
                await victim.close()

        task = asyncio.create_task(close_victim())
        with self.assertRaises(asyncio.CancelledError):
            await task

        self.assertTrue(victim.pool.closed)


class TestForkRecovery(AsyncUnitTest):
    async def test_fork_recovery_signals_monitors(self):
        # After a fork the async monitor tasks belong to the parent's event
        # loop and can never stop: the recovery path must signal them rather
        # than join them (each join would burn its timeout for nothing).
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        calls = []

        async def spy_close():
            calls.append("close")

        async def spy_signal_close():
            calls.append("signal_close")

        server = topology._servers[("a", 27017)]
        with (
            patch.object(server, "close", spy_close),
            patch.object(server, "signal_close", spy_signal_close),
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("ignore")
            topology._pid = os.getpid() - 1
            await topology.open()

        if _IS_SYNC:
            self.assertEqual(calls, ["close"])
        else:
            self.assertEqual(calls, ["signal_close"])

    @unittest.skipUnless(not _IS_SYNC, "The sync fork branch calls close()")
    async def test_fork_recovery_resets_monitor_pools(self):
        # The fork recovery must reset the heartbeat and RTT pools:
        # signal_close() stops the executors but never touches their sockets.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        calls = []

        for server in topology._servers.values():
            monitor = server._monitor

            async def spy_reset_pools(_monitor=monitor):
                calls.append(_monitor)

            monitor.reset_pools = spy_reset_pools

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            topology._pid = os.getpid() - 1
            await topology.open()

        self.assertEqual(len(calls), 2)
        self.assertEqual(
            {id(call) for call in calls},
            {id(server._monitor) for server in topology._servers.values()},
        )

    async def test_reset_pools(self):
        # The fork recovery calls reset_pools() without joining the executors.
        topology = Topology(TopologySettings([("a", 27017)]))
        monitor = Monitor(
            ServerDescription(("a", 27017)),
            topology,
            topology._create_pool_for_monitor(("a", 27017)),
            TopologySettings([("a", 27017)]),
        )
        resets = []

        for pool in (monitor._pool, monitor._rtt_monitor._pool):
            original = pool.reset

            async def spy_reset(original=original):
                resets.append(original)
                await original()

            pool.reset = spy_reset

        await monitor.reset_pools()
        self.assertEqual(len(resets), 2)


class TestMonitorCleanup(AsyncUnitTest):
    @unittest.skipUnless(not _IS_SYNC, "PYTHON-6168: task cancellation is async-only")
    async def test_cleanup_cancellation_requeues_monitor(self):
        # A cancelled cleanup must requeue the monitor it was closing, so a
        # later cleanup (including client shutdown) can finish joining it.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        victim = topology._servers[("a", 27017)]._monitor
        other = topology._servers[("b", 27017)]._monitor

        async def cancelling_close():
            asyncio.current_task().cancel()
            await asyncio.sleep(0)

        with patch.object(victim, "close", cancelling_close):
            topology._monitor_tasks.append(victim)
            topology._monitor_tasks.append(other)
            task = asyncio.create_task(topology.cleanup_monitors())
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertIn(victim, topology._monitor_tasks)
        self.assertNotIn(other, topology._monitor_tasks)

        # A later cleanup finishes the job.
        await topology.cleanup_monitors()
        self.assertEqual(topology._monitor_tasks, [])

    @unittest.skipUnless(not _IS_SYNC, "PYTHON-6168: task interleaving is async-only")
    async def test_cleanup_concurrent_caller_skips_in_flight_cleanup(self):
        # A concurrent cleanup returns immediately: the running cleanup owns
        # the queue.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        first = topology._servers[("a", 27017)]._monitor
        second = topology._servers[("b", 27017)]._monitor
        in_flight = asyncio.Event()
        release = asyncio.Event()
        first_done = asyncio.Event()
        second_done = asyncio.Event()

        async def slow_close():
            in_flight.set()
            await release.wait()
            first_done.set()

        async def fast_close():
            second_done.set()

        with patch.object(first, "close", slow_close), patch.object(second, "close", fast_close):
            topology._monitor_tasks.append(first)
            cleanup = asyncio.create_task(topology.cleanup_monitors())
            await in_flight.wait()

            # The concurrent caller returns before the second close runs.
            await topology.cleanup_monitors()
            self.assertFalse(second_done.is_set())

            topology._monitor_tasks.append(second)
            release.set()
            await cleanup
            self.assertTrue(first_done.is_set())
            self.assertTrue(second_done.is_set())
            self.assertEqual(topology._monitor_tasks, [])

    async def test_cleanup_skips_when_cleanup_lock_held(self):
        # A caller returns immediately when another cleanup holds the lock,
        # leaving its monitors queued for the running cleanup to drain.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        monitor = topology._servers[("a", 27017)]._monitor
        topology._monitor_tasks.append(monitor)
        if _IS_SYNC:
            topology._cleanup_lock.acquire()
        else:
            await topology._cleanup_lock.acquire()
        await topology.cleanup_monitors()
        self.assertIn(monitor, topology._monitor_tasks)
        topology._cleanup_lock.release()
        await topology.cleanup_monitors()
        self.assertEqual(topology._monitor_tasks, [])

    async def test_cleanup_releases_cleanup_lock(self):
        # The cleanup lock must be released when cleanup_monitors returns,
        # including on the nonblocking acquire path in the sync driver.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        monitor = topology._servers[("a", 27017)]._monitor
        topology._monitor_tasks.append(monitor)
        await topology.cleanup_monitors()
        self.assertFalse(topology._cleanup_lock.locked())
        await topology.cleanup_monitors()
        self.assertFalse(topology._cleanup_lock.locked())
        self.assertEqual(topology._monitor_tasks, [])

    async def test_cleanup_drains_monitors_appended_in_flight(self):
        # The drain runs until the queue is empty, even when a server is
        # signaled while an earlier close is still joining.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        first = topology._servers[("a", 27017)]._monitor
        second = topology._servers[("b", 27017)]._monitor
        if _IS_SYNC:
            in_flight = threading.Event()
            second_appended = threading.Event()
            second_done = threading.Event()

            def slow_close():
                in_flight.set()
                second_appended.wait(timeout=5)
                second_done.set()

            def fast_close():
                second_done.set()
        else:
            in_flight = asyncio.Event()
            second_done = asyncio.Event()

            async def slow_close():
                in_flight.set()
                await asyncio.sleep(0.2)
                second_done.set()

            async def fast_close():
                second_done.set()

        with patch.object(first, "close", slow_close), patch.object(second, "close", fast_close):
            topology._monitor_tasks.append(first)
            if _IS_SYNC:
                drain = threading.Thread(target=topology.cleanup_monitors)
                drain.start()
            else:
                drain = asyncio.create_task(topology.cleanup_monitors())
            # Signal the second monitor while the first close is in flight.
            if _IS_SYNC:
                in_flight.wait()
            else:
                await in_flight.wait()
            topology._monitor_tasks.append(second)
            if _IS_SYNC:
                second_appended.set()
                drain.join(timeout=5)
            else:
                await drain

        self.assertTrue(second_done.is_set())
        self.assertEqual(topology._monitor_tasks, [])

    async def test_cleanup_requeues_monitor_whose_close_fails(self):
        # A monitor whose close() raises stays queued for a later cleanup,
        # the failure is logged, and the other monitors still drain.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        victim = topology._servers[("a", 27017)]._monitor
        other = topology._servers[("b", 27017)]._monitor
        if _IS_SYNC:

            def failing_close():
                raise RuntimeError("close failed")

        else:

            async def failing_close():
                raise RuntimeError("close failed")

        with patch.object(victim, "close", failing_close):
            topology._monitor_tasks.append(victim)
            topology._monitor_tasks.append(other)
            with self.assertLogs("pymongo.topology", level="ERROR") as logs:
                await topology.cleanup_monitors()
            self.assertIn("Failed to close monitor", logs.output[0])

        self.assertIn(victim, topology._monitor_tasks)
        self.assertNotIn(other, topology._monitor_tasks)

        # A later cleanup, with close() unpatched, drains it.
        await topology.cleanup_monitors()
        self.assertEqual(topology._monitor_tasks, [])

    async def test_select_servers_cleanup_gate(self):
        # Only the async driver reaps monitor tasks in select_servers(); a
        # sync user operation must not inherit the heartbeat's cleanup work.
        topology = await create_mock_topology("mongodb://a:27017,b:27017")
        monitor = topology._servers[("a", 27017)]._monitor
        topology._monitor_tasks.append(monitor)

        calls = []
        if _IS_SYNC:

            def fake_cleanup():
                calls.append(True)

            def fake_loop(*args, **kwargs):
                return []

        else:

            async def fake_cleanup():
                calls.append(True)

            async def fake_loop(*args, **kwargs):
                return []

        with (
            patch.object(topology, "cleanup_monitors", fake_cleanup),
            patch.object(topology, "_select_servers_loop", fake_loop),
        ):
            await topology.select_servers(writable_server_selector, "test")

        if _IS_SYNC:
            self.assertEqual(calls, [])
        else:
            self.assertEqual(len(calls), 1)


# Generate unified tests.
globals().update(generate_test_classes(os.path.join(SDAM_PATH, "unified"), module=__name__))


if __name__ == "__main__":
    unittest.main()
