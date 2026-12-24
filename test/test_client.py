# Copyright 2013-present MongoDB, Inc.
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

"""Test the mongo_client module."""

from __future__ import annotations

import _thread as thread
import asyncio
import base64
import contextlib
import copy
import datetime
import gc
import logging
import os
import re
import signal
import socket
import struct
import subprocess
import sys
import time
import uuid
from collections.abc import Iterable
from typing import Any, no_type_check
from unittest import mock, skipIf
from unittest.mock import patch

import pytest

from bson.binary import CSHARP_LEGACY, JAVA_LEGACY, PYTHON_LEGACY, Binary, UuidRepresentation
from pymongo.operations import _Op

sys.path[0:0] = [""]

import bson
import pymongo
from bson import encode
from bson.codec_options import (
    CodecOptions,
    DatetimeConversion,
    TypeEncoder,
    TypeRegistry,
)
from bson.son import SON
from bson.tz_util import utc
from pymongo import event_loggers, message, monitoring, network_layer
from pymongo.client_options import ClientOptions
from pymongo.common import _UUID_REPRESENTATIONS, CONNECT_TIMEOUT, MIN_SUPPORTED_WIRE_VERSION, has_c
from pymongo.compression_support import (
    SnappyContext,
    ZlibContext,
    ZstdContext,
    _have_snappy,
    _have_zstd,
)
from pymongo.driver_info import DriverInfo
from pymongo.errors import (
    AutoReconnect,
    ConfigurationError,
    ConnectionFailure,
    InvalidName,
    InvalidOperation,
    InvalidURI,
    NetworkTimeout,
    OperationFailure,
    ServerSelectionTimeoutError,
    WaitQueueTimeoutError,
    WriteConcernError,
)
from pymongo.monitoring import ServerHeartbeatListener, ServerHeartbeatStartedEvent
from pymongo.pool_options import (
    _MAX_AGENT_SIZE,
    _MAX_METADATA_SIZE,
    _METADATA,
    ENV_VAR_K8S,
    PoolOptions,
    _element_size,
    _truncate_metadata,
)
from pymongo.read_preferences import ReadPreference
from pymongo.server_description import ServerDescription
from pymongo.server_selectors import readable_server_selector, writable_server_selector
from pymongo.server_type import SERVER_TYPE
from pymongo.synchronous.command_cursor import CommandCursor
from pymongo.synchronous.cursor import Cursor, CursorType
from pymongo.synchronous.database import Database
from pymongo.synchronous.helpers import next
from pymongo.synchronous.mongo_client import MongoClient, _ClientCheckout
from pymongo.synchronous.pool import (
    Connection,
)
from pymongo.topology_description import TOPOLOGY_TYPE, TopologyDescription
from pymongo.topology_shared import _ErrorContext
from pymongo.write_concern import WriteConcern
from test import (
    HAVE_IPADDRESS,
    IntegrationTest,
    MockClientTest,
    SkipTest,
    UnitTest,
    client_context,
    client_knobs,
    connected,
    db_pwd,
    db_user,
    remove_all_users,
    unittest,
)
from test.helpers import ExceptionCatchingTask
from test.pymongo_mocks import MockClient
from test.test_binary import BinaryData
from test.utils import (
    assertRaisesExactly,
    get_pool,
    wait_until,
)
from test.utils_shared import (
    NTHREADS,
    CMAPListener,
    FunctionCallRecorder,
    _driver_version,
    _metadata_with_appended_driver,
    delay,
    gevent_monkey_patched,
    is_greenthread_patched,
    lazy_client_trial,
    one,
    suppress_fork_deprecation,
    unset_agent_env,
)

_IS_SYNC = True


class ClientUnitTest(UnitTest):
    """MongoClient tests that don't require a server."""

    client: MongoClient

    def setUp(self) -> None:
        self.client = self.rs_or_single_client(connect=False, serverSelectionTimeoutMS=100)

    @pytest.fixture(autouse=True)
    def inject_fixtures(self, caplog):
        self._caplog = caplog

    def test_keyword_arg_defaults(self):
        client = self.simple_client(
            socketTimeoutMS=None,
            connectTimeoutMS=20000,
            waitQueueTimeoutMS=None,
            replicaSet=None,
            read_preference=ReadPreference.PRIMARY,
            ssl=False,
            tlsCertificateKeyFile=None,
            tlsAllowInvalidCertificates=True,
            tlsCAFile=None,
            connect=False,
            serverSelectionTimeoutMS=12000,
        )

        options = client.options
        pool_opts = options.pool_options
        self.assertEqual(None, pool_opts.socket_timeout)
        # socket.Socket.settimeout takes a float in seconds
        self.assertEqual(20.0, pool_opts.connect_timeout)
        self.assertEqual(None, pool_opts.wait_queue_timeout)
        self.assertEqual(None, pool_opts._ssl_context)
        self.assertEqual(None, options.replica_set_name)
        self.assertEqual(ReadPreference.PRIMARY, client.read_preference)
        self.assertAlmostEqual(12, client.options.server_selection_timeout)

    def test_connect_timeout(self):
        client = self.simple_client(connect=False, connectTimeoutMS=None, socketTimeoutMS=None)
        pool_opts = client.options.pool_options
        self.assertEqual(None, pool_opts.socket_timeout)
        self.assertEqual(None, pool_opts.connect_timeout)

        client = self.simple_client(connect=False, connectTimeoutMS=0, socketTimeoutMS=0)
        pool_opts = client.options.pool_options
        self.assertEqual(None, pool_opts.socket_timeout)
        self.assertEqual(None, pool_opts.connect_timeout)

        client = self.simple_client(
            "mongodb://localhost/?connectTimeoutMS=0&socketTimeoutMS=0", connect=False
        )
        pool_opts = client.options.pool_options
        self.assertEqual(None, pool_opts.socket_timeout)
        self.assertEqual(None, pool_opts.connect_timeout)

    def test_types(self):
        self.assertRaises(TypeError, MongoClient, 1)
        self.assertRaises(TypeError, MongoClient, 1.14)
        self.assertRaises(TypeError, MongoClient, "localhost", "27017")
        self.assertRaises(TypeError, MongoClient, "localhost", 1.14)
        self.assertRaises(TypeError, MongoClient, "localhost", [])

        self.assertRaises(ConfigurationError, MongoClient, [])

    def test_repr_redacts_aws_session_token(self):
        token = "SECRET_AWS_SESSION_TOKEN"
        client = MongoClient(
            "mongodb://AKIA:SECRET@localhost:27017/"
            f"?authMechanism=MONGODB-AWS&authMechanismProperties=AWS_SESSION_TOKEN:{token}",
            connect=False,
        )

        the_repr = repr(client)

        self.assertNotIn(token, the_repr)
        self.assertIn("'AWS_SESSION_TOKEN': '<redacted>'", the_repr)

    def test_repr_redacts_secret_auth_mechanism_properties(self):
        token = "SECRET_AWS_SESSION_TOKEN"
        api_key = "SECRET_API_KEY"
        client = MongoClient(
            "mongodb://AKIA:SECRET@localhost:27017/",
            authMechanism="MONGODB-AWS",
            authMechanismProperties={
                "aws_session_token": token,
                "CUSTOM_API_KEY": api_key,
                "TOKEN_RESOURCE": "mongodb://cluster.example",
            },
            connect=False,
        )

        the_repr = repr(client)

        self.assertNotIn(token, the_repr)
        self.assertNotIn(api_key, the_repr)
        self.assertIn("'aws_session_token': '<redacted>'", the_repr)
        self.assertIn("'CUSTOM_API_KEY': '<redacted>'", the_repr)
        self.assertIn("'TOKEN_RESOURCE': 'mongodb://cluster.example'", the_repr)

    def test_max_pool_size_zero(self):
        self.simple_client(maxPoolSize=0)

    def test_uri_detection(self):
        self.assertRaises(ConfigurationError, MongoClient, "/foo")
        self.assertRaises(ConfigurationError, MongoClient, "://")
        self.assertRaises(ConfigurationError, MongoClient, "foo/")

    def test_get_db(self):
        def make_db(base, name):
            return base[name]

        self.assertRaises(InvalidName, make_db, self.client, "")
        self.assertRaises(InvalidName, make_db, self.client, "te$t")
        self.assertRaises(InvalidName, make_db, self.client, "te.t")
        self.assertRaises(InvalidName, make_db, self.client, "te\\t")
        self.assertRaises(InvalidName, make_db, self.client, "te/t")
        self.assertRaises(InvalidName, make_db, self.client, "te st")

        self.assertIsInstance(self.client.test, Database)
        self.assertEqual(self.client.test, self.client["test"])
        self.assertEqual(self.client.test, Database(self.client, "test"))

    def test_get_database(self):
        codec_options = CodecOptions(tz_aware=True)
        write_concern = WriteConcern(w=2, j=True)
        db = self.client.get_database("foo", codec_options, ReadPreference.SECONDARY, write_concern)
        self.assertEqual("foo", db.name)
        self.assertEqual(codec_options, db.codec_options)
        self.assertEqual(ReadPreference.SECONDARY, db.read_preference)
        self.assertEqual(write_concern, db.write_concern)

    def test_getattr(self):
        self.assertIsInstance(self.client["_does_not_exist"], Database)

        with self.assertRaises(AttributeError) as context:
            self.client._does_not_exist

        # Message should be:
        # "AttributeError: MongoClient has no attribute '_does_not_exist'. To
        # access the _does_not_exist database, use client['_does_not_exist']".
        self.assertIn("has no attribute '_does_not_exist'", str(context.exception))

    def test_iteration(self):
        client = self.client
        msg = "'MongoClient' object is not iterable"
        # Iteration fails
        with self.assertRaisesRegex(TypeError, msg):
            for _ in client:  # type: ignore[misc] # error: "None" not callable  [misc]
                break
        # Index fails
        with self.assertRaises(TypeError):
            _ = client[0]
        # next fails
        with self.assertRaisesRegex(TypeError, "'MongoClient' object is not iterable"):
            _ = next(client)
        # .next() fails
        with self.assertRaisesRegex(TypeError, "'MongoClient' object is not iterable"):
            _ = client.next()
        # Do not implement typing.Iterable.
        self.assertNotIsInstance(client, Iterable)

    def test_get_default_database(self):
        c = self.rs_or_single_client(
            "mongodb://%s:%d/foo" % (client_context.host, client_context.port),
            connect=False,
        )
        self.assertEqual(Database(c, "foo"), c.get_default_database())
        # Test that default doesn't override the URI value.
        self.assertEqual(Database(c, "foo"), c.get_default_database("bar"))

        codec_options = CodecOptions(tz_aware=True)
        write_concern = WriteConcern(w=2, j=True)
        db = c.get_default_database(None, codec_options, ReadPreference.SECONDARY, write_concern)
        self.assertEqual("foo", db.name)
        self.assertEqual(codec_options, db.codec_options)
        self.assertEqual(ReadPreference.SECONDARY, db.read_preference)
        self.assertEqual(write_concern, db.write_concern)

        c = self.rs_or_single_client(
            "mongodb://%s:%d/" % (client_context.host, client_context.port),
            connect=False,
        )
        self.assertEqual(Database(c, "foo"), c.get_default_database("foo"))

    def test_get_default_database_error(self):
        # URI with no database.
        c = self.rs_or_single_client(
            "mongodb://%s:%d/" % (client_context.host, client_context.port),
            connect=False,
        )
        self.assertRaises(ConfigurationError, c.get_default_database)

    def test_get_default_database_with_authsource(self):
        # Ensure we distinguish database name from authSource.
        uri = "mongodb://%s:%d/foo?authSource=src" % (
            client_context.host,
            client_context.port,
        )
        c = self.rs_or_single_client(uri, connect=False)
        self.assertEqual(Database(c, "foo"), c.get_default_database())

    def test_get_database_default(self):
        c = self.rs_or_single_client(
            "mongodb://%s:%d/foo" % (client_context.host, client_context.port),
            connect=False,
        )
        self.assertEqual(Database(c, "foo"), c.get_database())

    def test_get_database_default_error(self):
        # URI with no database.
        c = self.rs_or_single_client(
            "mongodb://%s:%d/" % (client_context.host, client_context.port),
            connect=False,
        )
        self.assertRaises(ConfigurationError, c.get_database)

    def test_get_database_default_with_authsource(self):
        # Ensure we distinguish database name from authSource.
        uri = "mongodb://%s:%d/foo?authSource=src" % (
            client_context.host,
            client_context.port,
        )
        c = self.rs_or_single_client(uri, connect=False)
        self.assertEqual(Database(c, "foo"), c.get_database())

    def test_primary_read_pref_with_tags(self):
        # No tags allowed with "primary".
        with self.assertRaises(ConfigurationError):
            self.single_client("mongodb://host/?readpreferencetags=dc:east")

        with self.assertRaises(ConfigurationError):
            self.single_client("mongodb://host/?readpreference=primary&readpreferencetags=dc:east")

    def test_read_preference(self):
        c = self.rs_or_single_client(
            "mongodb://host", connect=False, readpreference=ReadPreference.NEAREST.mongos_mode
        )
        self.assertEqual(c.read_preference, ReadPreference.NEAREST)

    @unset_agent_env()
    def test_metadata(self):
        metadata = copy.deepcopy(_METADATA)
        if has_c():
            metadata["driver"]["name"] = "PyMongo|c"
        else:
            metadata["driver"]["name"] = "PyMongo"
        metadata["driver"]["version"] = _driver_version(
            _METADATA["driver"]["version"], metadata["driver"]["name"]
        )
        metadata["application"] = {"name": "foobar"}
        client = self.simple_client("mongodb://foo:27017/?appname=foobar&connect=false")
        options = client.options
        self.assertEqual(options.pool_options.metadata, metadata)
        client = self.simple_client("foo", 27017, appname="foobar", connect=False)
        options = client.options
        self.assertEqual(options.pool_options.metadata, metadata)
        # No error
        self.simple_client(appname="x" * 128)
        with self.assertRaises(ValueError):
            self.simple_client(appname="x" * 129)

    def test_metadata_bad_driver_options(self):
        # Bad "driver" options.
        self.assertRaises(TypeError, DriverInfo, "Foo", 1, "a")
        self.assertRaises(TypeError, DriverInfo, version="1", platform="a")
        self.assertRaises(TypeError, DriverInfo)
        with self.assertRaises(TypeError):
            self.simple_client(driver=1)
        with self.assertRaises(TypeError):
            self.simple_client(driver="abc")
        with self.assertRaises(TypeError):
            self.simple_client(driver=("Foo", "1", "a"))

    @unset_agent_env()
    def test_metadata_appends_driver_info(self):
        metadata = _metadata_with_appended_driver(_IS_SYNC, "FooDriver", "1.2.3")
        client = self.simple_client(
            "foo",
            27017,
            appname="foobar",
            driver=DriverInfo("FooDriver", "1.2.3", None),
            connect=False,
        )
        self.assertEqual(client.options.pool_options.metadata, metadata)

        metadata = _metadata_with_appended_driver(_IS_SYNC, "FooDriver", "1.2.3", "FooPlatform")
        client = self.simple_client(
            "foo",
            27017,
            appname="foobar",
            driver=DriverInfo("FooDriver", "1.2.3", "FooPlatform"),
            connect=False,
        )
        self.assertEqual(client.options.pool_options.metadata, metadata)

    def test_metadata_truncates_driver_info(self):
        # Truncated driver info must stay within the limit and keep name and
        # version index-aligned.
        client = self.simple_client(
            driver=DriverInfo(name="s" * _MAX_METADATA_SIZE),
            connect=False,
        )
        options = client.options
        truncated = options.pool_options.metadata["driver"]
        self.assertLessEqual(
            len(bson.encode(options.pool_options.metadata)),
            _MAX_METADATA_SIZE,
        )
        self.assertEqual(
            truncated["name"].count("|"),
            truncated["version"].count("|"),
        )
        client = self.simple_client(
            driver=DriverInfo(name="s" * _MAX_METADATA_SIZE, version="s" * _MAX_METADATA_SIZE),
            connect=False,
        )
        options = client.options
        truncated = options.pool_options.metadata["driver"]
        self.assertLessEqual(
            len(bson.encode(options.pool_options.metadata)),
            _MAX_METADATA_SIZE,
        )
        self.assertEqual(
            truncated["name"].count("|"),
            truncated["version"].count("|"),
        )
        # An oversized wrapper name with no version must retain a truncated
        # name rather than collapse to the base entry.
        client = self.simple_client(
            driver=DriverInfo(name="x" * (_MAX_METADATA_SIZE * 2), version=None),
            connect=False,
        )
        truncated = client.options.pool_options.metadata["driver"]
        self.assertLessEqual(
            len(bson.encode(client.options.pool_options.metadata)),
            _MAX_METADATA_SIZE,
        )
        self.assertIn("xxxx", truncated["name"])
        self.assertEqual(
            truncated["name"].count("|"),
            truncated["version"].count("|"),
        )

    def test_metadata_truncation_drops_blank_pairs_first(self):
        # A platform-only driver appends a blank name/version pair. Truncation
        # must drop that pair before trimming a real driver's content.
        def metadata_for(name_len: int) -> dict[str, Any]:
            name = "PyMongo||" + "W" * name_len  # blank pair in the middle
            return {"driver": {"name": name, "version": "1.0||1.0"}}

        # Size the name so the document is exactly two bytes over the limit:
        # dropping the blank pair alone must make it fit.
        name_len = next(
            n
            for n in range(1, 2 * _MAX_METADATA_SIZE)
            if len(bson.encode(metadata_for(n))) == _MAX_METADATA_SIZE + 2
        )
        metadata = metadata_for(name_len)
        _truncate_metadata(metadata)
        self.assertEqual(len(bson.encode(metadata)), _MAX_METADATA_SIZE)
        self.assertEqual(
            metadata["driver"],
            {"name": "PyMongo|" + "W" * name_len, "version": "1.0|1.0"},
        )

    def _metadata_with_agent_env(self, with_name: bool) -> dict[str, Any]:
        """Create metadata just over the size limit enforced by omitting `env.agent`."""
        env: dict[str, Any] = {"agent": "claude_code"}
        if with_name:
            env["name"] = "azure.func"
        os_meta = {"type": "Darwin", "name": "Darwin", "architecture": "arm64", "version": "26.7.1"}

        def metadata_for(plat_len: int) -> dict[str, Any]:
            return {"env": env, "os": os_meta, "platform": "p" * plat_len}

        target = (
            _MAX_METADATA_SIZE + 1
            if with_name
            else _MAX_METADATA_SIZE - 1 + _element_size("env", env)
        )
        # Each platform character adds exactly one byte.
        plat_len = target - len(bson.encode(metadata_for(0)))
        return metadata_for(plat_len)

    def test_metadata_truncation_keeps_name_and_agent(self):
        # Dropping the other env fields alone must bring the document back
        # under the limit.
        env: dict[str, Any] = {
            "name": "azure.func",
            "agent": "claude_code",
            "region": "us-east-2",
            "memory_mb": 1024,
        }
        os_meta = {"type": "Darwin", "name": "Darwin", "architecture": "arm64", "version": "26.7.1"}

        def metadata_for(plat_len: int) -> dict[str, Any]:
            return {"env": env, "os": os_meta, "platform": "p" * plat_len}

        # Each platform character adds exactly one byte.
        plat_len = _MAX_METADATA_SIZE + 1 - len(bson.encode(metadata_for(0)))
        metadata = metadata_for(plat_len)
        plat = metadata["platform"]
        _truncate_metadata(metadata)
        self.assertLessEqual(len(bson.encode(metadata)), _MAX_METADATA_SIZE)
        self.assertEqual(metadata["env"], {"name": "azure.func", "agent": "claude_code"})
        self.assertEqual(metadata["os"], os_meta)
        self.assertEqual(metadata["platform"], plat)

    def test_metadata_truncation_omits_agent_before_name(self):
        metadata = self._metadata_with_agent_env(with_name=True)
        os_meta = metadata["os"]
        plat = metadata["platform"]
        _truncate_metadata(metadata)
        self.assertLessEqual(len(bson.encode(metadata)), _MAX_METADATA_SIZE)
        self.assertEqual(metadata["env"], {"name": "azure.func"})
        self.assertEqual(metadata["os"], os_meta)
        self.assertEqual(metadata["platform"], plat)

    def test_metadata_truncation_omits_agent_only_env(self):
        # env holds only agent so the whole env document is omitted. The size
        # accounting must record the full env element so no later field is
        # touched.
        metadata = self._metadata_with_agent_env(with_name=False)
        os_meta = metadata["os"]
        plat = metadata["platform"]
        _truncate_metadata(metadata)
        self.assertLessEqual(len(bson.encode(metadata)), _MAX_METADATA_SIZE)
        self.assertNotIn("env", metadata)
        self.assertEqual(metadata["os"], os_meta)
        self.assertEqual(metadata["platform"], plat)

    def test_metadata_append_is_bounded(self):
        # Successive appends must stay within the limit and keep name and
        # version index-aligned after truncation. Once the metadata saturates,
        # further appends must not grow the dedup tracking list.
        client = self.simple_client(connect=False)
        for i in range(300):
            client.append_metadata(DriverInfo(name=f"D{i}", version=f"1.{i}"))
        pool = client.options.pool_options
        self.assertLessEqual(len(bson.encode(pool.metadata)), _MAX_METADATA_SIZE)
        self.assertEqual(
            pool.metadata["driver"]["name"].count("|"),
            pool.metadata["driver"]["version"].count("|"),
        )
        count = len(pool._PoolOptions__appended_drivers)
        for i in range(300, 600):
            client.append_metadata(DriverInfo(name=f"D{i}", version=f"1.{i}"))
        self.assertEqual(len(pool._PoolOptions__appended_drivers), count)
        # Platform-only appends (empty name/version) stay bounded the same way.
        client = self.simple_client(connect=False)
        for i in range(300):
            client.append_metadata(DriverInfo(name="", version="", platform=f"P{i}"))
        pool = client.options.pool_options
        self.assertLessEqual(len(bson.encode(pool.metadata)), _MAX_METADATA_SIZE)
        count = len(pool._PoolOptions__appended_drivers)
        for i in range(300, 600):
            client.append_metadata(DriverInfo(name="", version="", platform=f"P{i}"))
        self.assertEqual(len(pool._PoolOptions__appended_drivers), count)

    def test_metadata_recreates_platform_after_truncation(self):
        # Appending a platform after truncation has dropped it recreates the field.
        client = self.simple_client(connect=False)
        for i in range(300):
            client.append_metadata(DriverInfo(name="", version="", platform=f"Q{i}"))
        pool = client.options.pool_options
        self.assertLess(len(pool._PoolOptions__appended_drivers), 300)
        client.append_metadata(DriverInfo(name="Wrapper", version="1.0", platform="Recreated"))
        self.assertLessEqual(len(bson.encode(pool.metadata)), _MAX_METADATA_SIZE)
        self.assertEqual(
            pool.metadata["driver"]["name"].count("|"),
            pool.metadata["driver"]["version"].count("|"),
        )

    def test_metadata_deduplicates_none_and_empty(self):
        # Empty strings are treated as unset, so a duplicate differing only in
        # None vs "" is a no-op.
        client = self.simple_client(connect=False)
        client.append_metadata(DriverInfo("library", None, "Library Platform"))
        names = client.options.pool_options.metadata["driver"]["name"]
        vers = client.options.pool_options.metadata["driver"]["version"]
        client.append_metadata(DriverInfo("library", "", "Library Platform"))
        metadata = client.options.pool_options.metadata
        self.assertEqual(metadata["driver"]["name"], names)
        self.assertEqual(metadata["driver"]["version"], vers)

    @unset_agent_env()
    @mock.patch.dict("os.environ", {ENV_VAR_K8S: "1"})
    def test_container_metadata(self):
        metadata = copy.deepcopy(_METADATA)
        metadata["driver"]["name"] = "PyMongo"
        metadata["env"] = {}
        metadata["env"]["container"] = {"orchestrator": "kubernetes"}
        client = self.simple_client("mongodb://foo:27017/?appname=foobar&connect=false")
        options = client.options
        self.assertEqual(options.pool_options.metadata["env"], metadata["env"])

    def test_kwargs_codec_options(self):
        class MyFloatType:
            def __init__(self, x):
                self.__x = x

            @property
            def x(self):
                return self.__x

        class MyFloatAsIntEncoder(TypeEncoder):
            python_type = MyFloatType

            def transform_python(self, value):
                return int(value)

        # Ensure codec options are passed in correctly
        document_class: type[SON] = SON
        type_registry = TypeRegistry([MyFloatAsIntEncoder()])
        tz_aware = True
        uuid_representation_label = "javaLegacy"
        unicode_decode_error_handler = "ignore"
        tzinfo = utc
        c = self.simple_client(
            document_class=document_class,
            type_registry=type_registry,
            tz_aware=tz_aware,
            uuidrepresentation=uuid_representation_label,
            unicode_decode_error_handler=unicode_decode_error_handler,
            tzinfo=tzinfo,
            connect=False,
        )
        self.assertEqual(c.codec_options.document_class, document_class)
        self.assertEqual(c.codec_options.type_registry, type_registry)
        self.assertEqual(c.codec_options.tz_aware, tz_aware)
        self.assertEqual(
            c.codec_options.uuid_representation,
            _UUID_REPRESENTATIONS[uuid_representation_label],
        )
        self.assertEqual(c.codec_options.unicode_decode_error_handler, unicode_decode_error_handler)
        self.assertEqual(c.codec_options.tzinfo, tzinfo)

    def test_uri_codec_options(self):
        # Ensure codec options are passed in correctly
        uuid_representation_label = "javaLegacy"
        unicode_decode_error_handler = "ignore"
        datetime_conversion = "DATETIME_CLAMP"
        uri = (
            "mongodb://%s:%d/foo?tz_aware=true&uuidrepresentation="
            "%s&unicode_decode_error_handler=%s"
            "&datetime_conversion=%s"
            % (
                client_context.host,
                client_context.port,
                uuid_representation_label,
                unicode_decode_error_handler,
                datetime_conversion,
            )
        )
        c = self.simple_client(uri, connect=False)
        self.assertEqual(c.codec_options.tz_aware, True)
        self.assertEqual(
            c.codec_options.uuid_representation,
            _UUID_REPRESENTATIONS[uuid_representation_label],
        )
        self.assertEqual(c.codec_options.unicode_decode_error_handler, unicode_decode_error_handler)
        self.assertEqual(
            c.codec_options.datetime_conversion, DatetimeConversion[datetime_conversion]
        )

        # Change the passed datetime_conversion to a number and re-assert.
        uri = uri.replace(datetime_conversion, f"{int(DatetimeConversion[datetime_conversion])}")
        c = self.simple_client(uri, connect=False)
        self.assertEqual(
            c.codec_options.datetime_conversion, DatetimeConversion[datetime_conversion]
        )

    def test_uri_option_precedence(self):
        # Ensure kwarg options override connection string options.
        uri = "mongodb://localhost/?ssl=true&replicaSet=name&readPreference=primary"
        c = self.simple_client(
            uri, ssl=False, replicaSet="newname", readPreference="secondaryPreferred"
        )
        clopts = c.options
        opts = clopts._options

        self.assertEqual(opts["tls"], False)
        self.assertEqual(clopts.replica_set_name, "newname")
        self.assertEqual(clopts.read_preference, ReadPreference.SECONDARY_PREFERRED)

    def test_connection_timeout_ms_propagates_to_DNS_resolver(self):
        # Patch the resolver.
        from pymongo.synchronous.srv_resolver import _resolve

        patched_resolver = FunctionCallRecorder(_resolve)
        pymongo.synchronous.srv_resolver._resolve = patched_resolver

        def reset_resolver():
            pymongo.synchronous.srv_resolver._resolve = _resolve

        self.addCleanup(reset_resolver)

        # Setup.
        base_uri = "mongodb+srv://test5.test.build.10gen.cc"
        connectTimeoutMS = 5000
        expected_kw_value = 5.0
        uri_with_timeout = base_uri + "/?connectTimeoutMS=6000"
        expected_uri_value = 6.0

        def test_scenario(args, kwargs, expected_value):
            patched_resolver.reset()
            self.simple_client(*args, **kwargs)
            for _, kw in patched_resolver.call_list():
                self.assertAlmostEqual(kw["lifetime"], expected_value)

        # No timeout specified.
        test_scenario((base_uri,), {}, CONNECT_TIMEOUT)

        # Timeout only specified in connection string.
        test_scenario((uri_with_timeout,), {}, expected_uri_value)

        # Timeout only specified in keyword arguments.
        kwarg = {"connectTimeoutMS": connectTimeoutMS}
        test_scenario((base_uri,), kwarg, expected_kw_value)

        # Timeout specified in both kwargs and connection string.
        test_scenario((uri_with_timeout,), kwarg, expected_kw_value)

    def test_uri_security_options(self):
        # Ensure that we don't silently override security-related options.
        with self.assertRaises(InvalidURI):
            self.simple_client("mongodb://localhost/?ssl=true", tls=False, connect=False)

        # Matching SSL and TLS options should not cause errors.
        c = self.simple_client("mongodb://localhost/?ssl=false", tls=False, connect=False)
        self.assertEqual(c.options._options["tls"], False)

        # Conflicting tlsInsecure options should raise an error.
        with self.assertRaises(InvalidURI):
            self.simple_client(
                "mongodb://localhost/?tlsInsecure=true",
                connect=False,
                tlsAllowInvalidHostnames=True,
            )

        # Conflicting legacy tlsInsecure options should also raise an error.
        with self.assertRaises(InvalidURI):
            self.simple_client(
                "mongodb://localhost/?tlsInsecure=true",
                connect=False,
                tlsAllowInvalidCertificates=False,
            )

        # Conflicting kwargs should raise InvalidURI
        with self.assertRaises(InvalidURI):
            self.simple_client(ssl=True, tls=False)

    def test_event_listeners(self):
        c = self.simple_client(event_listeners=[], connect=False)
        self.assertEqual(c.options.event_listeners, [])
        listeners = [
            event_loggers.CommandLogger(),
            event_loggers.HeartbeatLogger(),
            event_loggers.ServerLogger(),
            event_loggers.TopologyLogger(),
            event_loggers.ConnectionPoolLogger(),
        ]
        c = self.simple_client(event_listeners=listeners, connect=False)
        self.assertEqual(c.options.event_listeners, listeners)

    def test_client_options(self):
        c = self.simple_client(connect=False)
        self.assertIsInstance(c.options, ClientOptions)
        self.assertIsInstance(c.options.pool_options, PoolOptions)
        self.assertEqual(c.options.server_selection_timeout, 30)
        self.assertEqual(c.options.pool_options.max_idle_time_seconds, None)
        self.assertIsInstance(c.options.retry_writes, bool)
        self.assertIsInstance(c.options.retry_reads, bool)

    def test_validate_suggestion(self):
        """Validate kwargs in constructor."""
        for typo in ["auth", "Auth", "AUTH"]:
            expected = (
                f"Unknown option: {typo}. Did you mean one of "
                "(authsource, authmechanism, authoidcallowedhosts) "
                "or maybe a camelCase version of one? Refer to docstring."
            )
            expected = re.escape(expected)
            with self.assertRaisesRegex(ConfigurationError, expected):
                MongoClient(**{typo: "standard"})  # type: ignore[arg-type]

    @patch("pymongo.synchronous.srv_resolver._SrvResolver.get_hosts")
    def test_detected_environment_logging(self, mock_get_hosts):
        normal_hosts = [
            "normal.host.com",
            "host.cosmos.azure.com",
            "host.docdb.amazonaws.com",
            "host.docdb-elastic.amazonaws.com",
        ]
        srv_hosts = ["mongodb+srv://<test>:<test>@" + s for s in normal_hosts]
        multi_host = (
            "host.cosmos.azure.com,host.docdb.amazonaws.com,host.docdb-elastic.amazonaws.com"
        )
        with self.assertLogs("pymongo", level="INFO") as cm:
            for host in normal_hosts:
                MongoClient(host, connect=False)
            for host in srv_hosts:
                mock_get_hosts.return_value = [(host, 1)]
                MongoClient(host, connect=False)
            MongoClient(multi_host, connect=False)
            logs = [record.getMessage() for record in cm.records if record.name == "pymongo.client"]
            self.assertEqual(len(logs), 7)

    @skipIf(os.environ.get("DEBUG_LOG"), "Enabling debug logs breaks this test")
    @patch("pymongo.synchronous.srv_resolver._SrvResolver.get_hosts")
    def test_detected_environment_warning(self, mock_get_hosts):
        with self._caplog.at_level(logging.WARNING):
            normal_hosts = [
                "host.cosmos.azure.com",
                "host.docdb.amazonaws.com",
                "host.docdb-elastic.amazonaws.com",
            ]
            srv_hosts = ["mongodb+srv://<test>:<test>@" + s for s in normal_hosts]
            multi_host = (
                "host.cosmos.azure.com,host.docdb.amazonaws.com,host.docdb-elastic.amazonaws.com"
            )
            for host in normal_hosts:
                with self.assertWarns(UserWarning):
                    self.simple_client(host)
            for host in srv_hosts:
                mock_get_hosts.return_value = [(host, 1)]
                with self.assertWarns(UserWarning):
                    self.simple_client(host)
            with self.assertWarns(UserWarning):
                self.simple_client(multi_host)

    def test_max_adaptive_retries(self):
        # Assert that max adaptive retries defaults to 2.
        c = self.simple_client(connect=False)
        self.assertEqual(c.options.max_adaptive_retries, 2)

        # Assert that max adaptive retries can be configured through connection or client options.
        c = self.simple_client(connect=False, max_adaptive_retries=10)
        self.assertEqual(c.options.max_adaptive_retries, 10)

        c = self.simple_client(connect=False, maxAdaptiveRetries=10)
        self.assertEqual(c.options.max_adaptive_retries, 10)

        c = self.simple_client(host="mongodb://localhost/?maxAdaptiveRetries=10", connect=False)
        self.assertEqual(c.options.max_adaptive_retries, 10)

    def test_enable_overload_retargeting(self):
        # Assert that overload retargeting defaults to false.
        c = self.simple_client(connect=False)
        self.assertFalse(c.options.enable_overload_retargeting)

        # Assert that overload retargeting can be enabled through connection or client options.
        c = self.simple_client(connect=False, enable_overload_retargeting=True)
        self.assertTrue(c.options.enable_overload_retargeting)

        c = self.simple_client(connect=False, enableOverloadRetargeting=True)
        self.assertTrue(c.options.enable_overload_retargeting)

        c = self.simple_client(
            host="mongodb://localhost/?enableOverloadRetargeting=true", connect=False
        )
        self.assertTrue(c.options.enable_overload_retargeting)

    def test_concurrent_srv_open_creates_one_topology(self):
        client = self.simple_client(
            "mongodb+srv://test1.test.build.10gen.cc", connect=False, tlsInsecure=True
        )
        resolve_srv = client._resolve_srv

        def slow_resolve_srv():
            # Hold the first open long enough for the others to overlap it.
            time.sleep(0.1)
            resolve_srv()

        with (
            patch.object(client, "_resolve_srv", slow_resolve_srv),
            patch.object(client, "_init_background", wraps=client._init_background) as init,
        ):
            tasks = [ExceptionCatchingTask(target=client._connect) for _ in range(5)]
            for task in tasks:
                task.start()
            for task in tasks:
                task.join()

        self.assertEqual([task.exc for task in tasks], [None] * len(tasks))
        init.assert_called_once()


class TestClient(IntegrationTest):
    def test_multiple_uris(self):
        with self.assertRaises(ConfigurationError):
            MongoClient(
                host=[
                    "mongodb+srv://cluster-a.abc12.mongodb.net",
                    "mongodb+srv://cluster-b.abc12.mongodb.net",
                    "mongodb+srv://cluster-c.abc12.mongodb.net",
                ]
            )

    def test_max_idle_time_reaper_default(self):
        with client_knobs(kill_cursor_frequency=0.1):
            # Assert reaper doesn't remove connections when maxIdleTimeMS not set
            client = self.rs_or_single_client()
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            with server._pool.checkout() as conn:
                pass
            self.assertEqual(1, len(server._pool.conns))
            self.assertIn(conn, server._pool.conns)

    def test_max_idle_time_reaper_removes_stale_minPoolSize(self):
        with client_knobs(kill_cursor_frequency=0.1):
            # Assert reaper removes idle socket and replaces it with a new one
            client = self.rs_or_single_client(maxIdleTimeMS=500, minPoolSize=1)
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            with server._pool.checkout() as conn:
                pass
            # When the reaper runs at the same time as the get_socket, two
            # connections could be created and checked into the pool.
            self.assertGreaterEqual(len(server._pool.conns), 1)
            wait_until(lambda: conn not in server._pool.conns, "remove stale socket")
            wait_until(lambda: len(server._pool.conns) >= 1, "replace stale socket")

    def test_max_idle_time_reaper_does_not_exceed_maxPoolSize(self):
        with client_knobs(kill_cursor_frequency=0.1):
            # Assert reaper respects maxPoolSize when adding new connections.
            client = self.rs_or_single_client(maxIdleTimeMS=500, minPoolSize=1, maxPoolSize=1)
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            with server._pool.checkout() as conn:
                pass
            # When the reaper runs at the same time as the get_socket,
            # maxPoolSize=1 should prevent two connections from being created.
            self.assertEqual(1, len(server._pool.conns))
            wait_until(lambda: conn not in server._pool.conns, "remove stale socket")
            wait_until(lambda: len(server._pool.conns) == 1, "replace stale socket")

    def test_max_idle_time_reaper_removes_stale(self):
        with client_knobs(kill_cursor_frequency=0.1):
            # Assert reaper has removed idle socket and NOT replaced it
            client = self.rs_or_single_client(maxIdleTimeMS=500)
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            with server._pool.checkout() as conn_one:
                pass
            # Assert that the pool does not close connections prematurely.
            time.sleep(0.300)
            with server._pool.checkout() as conn_two:
                pass
            self.assertIs(conn_one, conn_two)
            wait_until(
                lambda: len(server._pool.conns) == 0,
                "stale socket reaped and new one NOT added to the pool",
            )

    def test_min_pool_size(self):
        with client_knobs(kill_cursor_frequency=0.1):
            client = self.rs_or_single_client()
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            self.assertEqual(0, len(server._pool.conns))

            # Assert that pool started up at minPoolSize
            client = self.rs_or_single_client(minPoolSize=10)
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            wait_until(
                lambda: len(server._pool.conns) == 10,
                "pool initialized with 10 connections",
            )

            # Assert that if a socket is closed, a new one takes its place
            with server._pool.checkout() as conn:
                conn.close_conn(None)
            wait_until(
                lambda: len(server._pool.conns) == 10,
                "a closed socket gets replaced from the pool",
            )
            self.assertNotIn(conn, server._pool.conns)

    def test_max_idle_time_checkout(self):
        # Use high frequency to test _get_socket_no_auth.
        with client_knobs(kill_cursor_frequency=99999999):
            client = self.rs_or_single_client(maxIdleTimeMS=500)
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            with server._pool.checkout() as conn:
                pass
            self.assertEqual(1, len(server._pool.conns))
            time.sleep(1)  # Sleep so that the socket becomes stale.

            with server._pool.checkout() as new_con:
                self.assertNotEqual(conn, new_con)
            self.assertEqual(1, len(server._pool.conns))
            self.assertNotIn(conn, server._pool.conns)
            self.assertIn(new_con, server._pool.conns)

            # Test that connections are reused if maxIdleTimeMS is not set.
            client = self.rs_or_single_client()
            server = (client._get_topology()).select_server(readable_server_selector, _Op.TEST)
            with server._pool.checkout() as conn:
                pass
            self.assertEqual(1, len(server._pool.conns))
            time.sleep(1)
            with server._pool.checkout() as new_con:
                self.assertEqual(conn, new_con)
            self.assertEqual(1, len(server._pool.conns))

    def test_client_checkout_setup_failure_returns_connection(self):
        # Verify that the connection is returned to the pool when an exception
        # is raised during _ClientCheckout.__enter__ post-checkout setup
        # (e.g. session pinning or the auto-encryption wire-version check).
        # Use a subclass to override contribute_socket because __slots__ prevents
        # instance-level patching of methods.
        class _BrokenSetupCheckout(_ClientCheckout):
            def contribute_socket(self, conn, completed_handshake=True):
                raise RuntimeError("simulated failure in post-checkout setup")

        client = self.rs_or_single_client()
        server = (client._get_topology()).select_server(writable_server_selector, _Op.TEST)
        pool = server.pool

        with self.assertRaises(RuntimeError):
            with _BrokenSetupCheckout(client, server, None):
                pass

        # Connection was returned to pool, not leaked.
        self.assertEqual(0, pool.active_sockets)

    def test_client_checkout_setup_failure_unpins_session(self):
        # Verify that session._unpin() is called when an exception is raised
        # during _ClientCheckout.__enter__ after session._pin() has run (e.g.
        # the auto-encryption wire-version check).
        class _PinThenFailCheckout(_ClientCheckout):
            def contribute_socket(self, conn, completed_handshake=True):
                # Simulate session._pin() having already been called, then fail.
                if self.session:
                    self.session._pin(self._server, conn)
                raise RuntimeError("simulated post-pin failure")

        client = self.rs_or_single_client()
        server = (client._get_topology()).select_server(writable_server_selector, _Op.TEST)

        with client.start_session() as session:
            session.start_transaction()
            with self.assertRaises(RuntimeError):
                with _PinThenFailCheckout(client, server, session):
                    pass

        # Session must be unpinned so future operations don't route to a stale
        # server address or attempt a double-checkin through conn_mgr.
        self.assertIsNone(session._transaction.pinned_address)
        self.assertIsNone(session._transaction.conn_mgr)

    def test_constants(self):
        """This test uses MongoClient explicitly.

        It makes sure that host and port are not overloaded.
        """
        host, port = client_context.host, client_context.port
        kwargs: dict = client_context.default_client_options.copy()
        if client_context.auth_enabled:
            kwargs["username"] = db_user
            kwargs["password"] = db_pwd

        # Set bad defaults.
        MongoClient.HOST = "somedomainthatdoesntexist.org"
        MongoClient.PORT = 123456789
        with self.assertRaises(AutoReconnect):
            c = self.simple_client(serverSelectionTimeoutMS=10, **kwargs)
            connected(c)

        c = self.simple_client(host, port, **kwargs)
        # Override the defaults. No error.
        connected(c)

        # Set good defaults.
        MongoClient.HOST = host
        MongoClient.PORT = port

        # No error.
        c = self.simple_client(**kwargs)
        connected(c)

    def test_init_disconnected(self):
        host, port = client_context.host, client_context.port
        c = self.rs_or_single_client(connect=False)
        # is_primary causes client to block until connected
        self.assertIsInstance(c.is_primary, bool)
        c = self.rs_or_single_client(connect=False)
        self.assertIsInstance(c.is_mongos, bool)
        c = self.rs_or_single_client(connect=False)
        self.assertIsInstance(c.options.pool_options.max_pool_size, int)
        self.assertIsInstance(c.nodes, frozenset)

        c = self.rs_or_single_client(connect=False)
        self.assertEqual(c.codec_options, CodecOptions())
        c = self.rs_or_single_client(connect=False)
        self.assertFalse(c.primary)
        self.assertFalse(c.secondaries)
        c = self.rs_or_single_client(connect=False)
        self.assertIsInstance(c.topology_description, TopologyDescription)
        self.assertEqual(c.topology_description, c._topology._description)
        if client_context.is_rs:
            # The primary's host and port are from the replica set config.
            self.assertIsNotNone(c.address)
        else:
            self.assertEqual(c.address, (host, port))

        bad_host = "somedomainthatdoesntexist.org"
        c = self.simple_client(bad_host, port, connectTimeoutMS=1, serverSelectionTimeoutMS=10)
        with self.assertRaises(ConnectionFailure):
            c.pymongo_test.coll.find_one()

    def test_init_disconnected_with_auth(self):
        uri = "mongodb://user:pass@somedomainthatdoesntexist"
        c = self.simple_client(uri, connectTimeoutMS=1, serverSelectionTimeoutMS=10)
        with self.assertRaises(ConnectionFailure):
            c.pymongo_test.coll.find_one()

    @client_context.require_replica_set
    @client_context.require_no_load_balancer
    @client_context.require_tls
    def test_init_disconnected_with_srv(self):
        c = self.rs_or_single_client(
            "mongodb+srv://test1.test.build.10gen.cc", connect=False, tlsInsecure=True
        )
        # nodes returns an empty set if not connected
        self.assertEqual(c.nodes, frozenset())
        # topology_description returns the initial seed description if not connected
        topology_description = c.topology_description
        self.assertEqual(topology_description.topology_type, TOPOLOGY_TYPE.Unknown)
        self.assertEqual(
            {
                ("test1.test.build.10gen.cc", None): ServerDescription(
                    ("test1.test.build.10gen.cc", None)
                )
            },
            topology_description.server_descriptions(),
        )

        # address causes client to block until connected
        self.assertIsNotNone(c.address)
        # Initial seed topology and connected topology have the same ID
        self.assertEqual(
            c._topology._topology_id, topology_description._topology_settings._topology_id
        )
        c.close()

        c = self.rs_or_single_client(
            "mongodb+srv://test1.test.build.10gen.cc", connect=False, tlsInsecure=True
        )
        # primary causes client to block until connected
        c.primary
        self.assertIsNotNone(c._topology)
        c.close()

        c = self.rs_or_single_client(
            "mongodb+srv://test1.test.build.10gen.cc", connect=False, tlsInsecure=True
        )
        # secondaries causes client to block until connected
        c.secondaries
        self.assertIsNotNone(c._topology)
        c.close()

        c = self.rs_or_single_client(
            "mongodb+srv://test1.test.build.10gen.cc", connect=False, tlsInsecure=True
        )
        # arbiters causes client to block until connected
        c.arbiters
        self.assertIsNotNone(c._topology)

    def test_equality(self):
        seed = "{}:{}".format(*list(self.client._topology_settings.seeds)[0])
        c = self.rs_or_single_client(seed, connect=False)
        self.assertEqual(client_context.client, c)
        # Explicitly test inequality
        self.assertFalse(client_context.client != c)

        c = self.rs_or_single_client("invalid.com", connect=False)
        self.assertNotEqual(client_context.client, c)
        self.assertTrue(client_context.client != c)

        c1 = self.simple_client("a", connect=False)
        c2 = self.simple_client("b", connect=False)

        # Seeds differ:
        self.assertNotEqual(c1, c2)

        c1 = self.simple_client(["a", "b", "c"], connect=False)
        c2 = self.simple_client(["c", "a", "b"], connect=False)

        # Same seeds but out of order still compares equal:
        self.assertEqual(c1, c2)

    def test_hashable(self):
        seed = "{}:{}".format(*list(self.client._topology_settings.seeds)[0])
        c = self.rs_or_single_client(seed, connect=False)
        self.assertIn(c, {client_context.client})
        c = self.rs_or_single_client("invalid.com", connect=False)
        self.assertNotIn(c, {client_context.client})

    def test_host_w_port(self):
        with self.assertRaises(ValueError):
            host = client_context.host
            connected(
                MongoClient(
                    f"{host}:1234567",
                    connectTimeoutMS=1,
                    serverSelectionTimeoutMS=10,
                )
            )

    def test_repr(self):
        # Used to test 'eval' below.
        import bson

        client = MongoClient(  # type: ignore[type-var]
            "mongodb://localhost:27017,localhost:27018/?replicaSet=replset"
            "&connectTimeoutMS=12345&w=1&wtimeoutms=100",
            connect=False,
            document_class=SON,
        )

        the_repr = repr(client)
        self.assertIn("MongoClient(host=", the_repr)
        self.assertIn("document_class=bson.son.SON, tz_aware=False, connect=False, ", the_repr)
        self.assertIn("connecttimeoutms=12345", the_repr)
        self.assertIn("replicaset='replset'", the_repr)
        self.assertIn("w=1", the_repr)
        self.assertIn("wtimeoutms=100", the_repr)

        with eval(the_repr) as client_two:
            self.assertEqual(client_two, client)

        client = self.simple_client(
            "localhost:27017,localhost:27018",
            replicaSet="replset",
            connectTimeoutMS=12345,
            socketTimeoutMS=None,
            w=1,
            wtimeoutms=100,
            connect=False,
        )
        the_repr = repr(client)
        self.assertIn("MongoClient(host=", the_repr)
        self.assertIn("document_class=dict, tz_aware=False, connect=False, ", the_repr)
        self.assertIn("connecttimeoutms=12345", the_repr)
        self.assertIn("replicaset='replset'", the_repr)
        self.assertIn("sockettimeoutms=None", the_repr)
        self.assertIn("w=1", the_repr)
        self.assertIn("wtimeoutms=100", the_repr)

        with eval(the_repr) as client_two:
            self.assertEqual(client_two, client)

    def test_repr_srv_host(self):
        client = MongoClient("mongodb+srv://test1.test.build.10gen.cc/", connect=False)
        # before srv resolution
        self.assertIn("host='mongodb+srv://test1.test.build.10gen.cc'", repr(client))
        client._connect()
        # after srv resolution
        self.assertIn("host=['localhost.test.build.10gen.cc:", repr(client))
        client.close()

    def test_getters(self):
        wait_until(lambda: client_context.nodes == self.client.nodes, "find all nodes")

    def test_list_databases(self):
        cmd_docs = (self.client.admin.command("listDatabases"))["databases"]
        cursor = self.client.list_databases()
        self.assertIsInstance(cursor, CommandCursor)
        helper_docs = cursor.to_list()
        self.assertGreater(len(helper_docs), 0)
        self.assertEqual(len(helper_docs), len(cmd_docs))
        # PYTHON-3529 Some fields may change between calls, just compare names.
        for helper_doc, cmd_doc in zip(helper_docs, cmd_docs, strict=True):
            self.assertIs(type(helper_doc), dict)
            self.assertEqual(helper_doc.keys(), cmd_doc.keys())
        client = self.rs_or_single_client(document_class=SON)
        for doc in client.list_databases():
            self.assertIs(type(doc), dict)

        self.db.coll.insert_one({})
        cursor = self.client.list_databases(filter={"name": "admin"})
        docs = cursor.to_list()
        self.assertEqual(1, len(docs))
        self.assertEqual(docs[0]["name"], "admin")

        cursor = self.client.list_databases(nameOnly=True)
        for doc in cursor:
            self.assertEqual(["name"], list(doc))

    def test_list_database_names(self):
        self.db.coll.insert_one({"dummy": "object"})
        self.client.pymongo_test_mike.coll.insert_one({"dummy": "object"})
        cmd_docs = (self.client.admin.command("listDatabases"))["databases"]
        cmd_names = [doc["name"] for doc in cmd_docs]

        db_names = self.client.list_database_names()
        self.assertIn("pymongo_test", db_names)
        self.assertIn("pymongo_test_mike", db_names)
        self.assertCountEqual(db_names, cmd_names)

    def test_drop_database(self):
        with self.assertRaises(TypeError):
            self.client.drop_database(5)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            self.client.drop_database(None)  # type: ignore[arg-type]

        self.db.coll.insert_one({"dummy": "object"})
        self.client.pymongo_test2.coll.insert_one({"dummy": "object"})
        dbs = self.client.list_database_names()
        self.assertIn("pymongo_test", dbs)
        self.assertIn("pymongo_test2", dbs)
        self.client.drop_database("pymongo_test")

        if client_context.is_rs:
            wc_client = self.rs_or_single_client(w=len(client_context.nodes) + 1)
            with self.assertRaises(WriteConcernError):
                wc_client.drop_database("pymongo_test2")

        self.client.drop_database(self.client.pymongo_test2)
        dbs = self.client.list_database_names()
        self.assertNotIn("pymongo_test", dbs)
        self.assertNotIn("pymongo_test2", dbs)

    def test_close(self):
        test_client = self.rs_or_single_client()
        coll = test_client.pymongo_test.bar
        test_client.close()
        with self.assertRaises(InvalidOperation):
            coll.count_documents({})

    def test_close_kills_cursors(self):
        test_client = self.rs_or_single_client()
        # Kill any cursors possibly queued up by previous tests.
        gc.collect()
        test_client._process_periodic_tasks()

        # Add some test data.
        coll = test_client.pymongo_test.test_close_kills_cursors
        docs_inserted = 1000
        coll.insert_many([{"i": i} for i in range(docs_inserted)])

        # Open a cursor and leave it open on the server.
        cursor = coll.find().batch_size(10)
        self.assertTrue(bool(next(cursor)))
        self.assertLess(cursor.retrieved, docs_inserted)

        # Open a command cursor and leave it open on the server.
        cursor = coll.aggregate([], batchSize=10)
        self.assertTrue(bool(next(cursor)))
        del cursor

        # Close the client and ensure the topology is closed.
        self.assertTrue(test_client._topology._opened)
        test_client.close()
        self.assertFalse(test_client._topology._opened)
        test_client = self.rs_or_single_client()
        # The killCursors task should not need to re-open the topology.
        test_client._process_periodic_tasks()
        self.assertTrue(test_client._topology._opened)

    def test_close_stops_kill_cursors_thread(self):
        client = self.rs_client()
        client.db.coll.find_one()
        self.assertFalse(client._kill_cursors_executor._stopped)

        # Closing the client should stop the thread.
        client.close()
        self.assertTrue(client._kill_cursors_executor._stopped)

        # Reusing the closed client should raise an InvalidOperation error.
        with self.assertRaises(InvalidOperation):
            client.admin.command("ping")
        # Thread is still stopped.
        self.assertTrue(client._kill_cursors_executor._stopped)

    def test_uri_connect_option(self):
        # Ensure that topology is not opened if connect=False.
        client = self.rs_client(connect=False)
        self.assertFalse(client._topology._opened)

        # Ensure kill cursors thread has not been started.
        if _IS_SYNC:
            kc_thread = client._kill_cursors_executor._thread
            self.assertFalse(kc_thread and kc_thread.is_alive())
        else:
            kc_task = client._kill_cursors_executor._task
            self.assertFalse(kc_task and not kc_task.done())
        # Using the client should open topology and start the thread.
        client.admin.command("ping")
        self.assertTrue(client._topology._opened)
        if _IS_SYNC:
            kc_thread = client._kill_cursors_executor._thread
            self.assertTrue(kc_thread and kc_thread.is_alive())
        else:
            kc_task = client._kill_cursors_executor._task
            self.assertTrue(kc_task and not kc_task.done())

    def test_close_does_not_open_servers(self):
        client = self.rs_client(connect=False)
        topology = client._topology
        self.assertEqual(topology._servers, {})
        client.close()
        self.assertEqual(topology._servers, {})

    def test_close_closes_sockets(self):
        client = self.rs_client()
        client.db.coll.find_one()
        topology = client._topology
        client.close()
        for server in topology._servers.values():
            # Wait for monitor tasks to finish.
            # Can be removed once PYTHON-1634 is implemented.
            server._monitor._executor.join(10)
            server._monitor._rtt_monitor._executor.join(10)
            self.assertFalse(server._pool.conns)
            self.assertTrue(server._monitor._executor._stopped)
            self.assertTrue(server._monitor._rtt_monitor._executor._stopped)
            self.assertFalse(server._monitor._pool.conns)
            self.assertFalse(server._monitor._rtt_monitor._pool.conns)

    def test_bad_uri(self):
        with self.assertRaises(InvalidURI):
            MongoClient("http://localhost")

    @client_context.require_auth
    @client_context.require_no_fips
    def test_auth_from_uri(self):
        host, port = client_context.host, client_context.port
        client_context.create_user("admin", "admin", "pass")
        self.addCleanup(client_context.drop_user, "admin", "admin")
        self.addCleanup(remove_all_users, self.db)

        client_context.create_user("pymongo_test", "user", "pass", roles=["userAdmin", "readWrite"])

        with self.assertRaises(OperationFailure):
            connected(self.rs_or_single_client_noauth("mongodb://a:b@%s:%d" % (host, port)))

        # No error.
        connected(self.rs_or_single_client_noauth("mongodb://admin:pass@%s:%d" % (host, port)))

        # Wrong database.
        uri = "mongodb://admin:pass@%s:%d/pymongo_test" % (host, port)
        with self.assertRaises(OperationFailure):
            connected(self.rs_or_single_client_noauth(uri))

        # No error.
        connected(
            self.rs_or_single_client_noauth("mongodb://user:pass@%s:%d/pymongo_test" % (host, port))
        )

        # Auth with lazy connection.
        (
            self.rs_or_single_client_noauth(
                "mongodb://user:pass@%s:%d/pymongo_test" % (host, port), connect=False
            )
        ).pymongo_test.coll.find_one()

        # Wrong password.
        bad_client = self.rs_or_single_client_noauth(
            "mongodb://user:wrong@%s:%d/pymongo_test" % (host, port), connect=False
        )

        with self.assertRaises(OperationFailure):
            bad_client.pymongo_test.coll.find_one()

    @client_context.require_auth
    def test_username_and_password(self):
        client_context.create_user("admin", "ad min", "pa/ss")
        self.addCleanup(client_context.drop_user, "admin", "ad min")

        c = self.rs_or_single_client_noauth(username="ad min", password="pa/ss")

        # Username and password aren't in strings that will likely be logged.
        self.assertNotIn("ad min", repr(c))
        self.assertNotIn("ad min", str(c))
        self.assertNotIn("pa/ss", repr(c))
        self.assertNotIn("pa/ss", str(c))

        # Auth succeeds.
        c.server_info()

        with self.assertRaises(OperationFailure):
            (self.rs_or_single_client_noauth(username="ad min", password="foo")).server_info()

    @client_context.require_auth
    @client_context.require_no_fips
    def test_lazy_auth_raises_operation_failure(self):
        host = client_context.host
        lazy_client = self.rs_or_single_client_noauth(
            f"mongodb://user:wrong@{host}/pymongo_test", connect=False
        )

        assertRaisesExactly(OperationFailure, lazy_client.test.collection.find_one)

    @client_context.require_no_tls
    def test_unix_socket(self):
        if not hasattr(socket, "AF_UNIX"):
            raise SkipTest("UNIX-sockets are not supported on this system")

        mongodb_socket = "/tmp/mongodb-%d.sock" % (client_context.port,)
        encoded_socket = "%2Ftmp%2F" + "mongodb-%d.sock" % (client_context.port,)
        if not os.access(mongodb_socket, os.R_OK):
            raise SkipTest("Socket file is not accessible")

        uri = "mongodb://%s" % encoded_socket
        # Confirm we can do operations via the socket.
        client = self.rs_or_single_client(uri)
        client.pymongo_test.coll.insert_one({"dummy": "object"})
        dbs = client.list_database_names()
        self.assertIn("pymongo_test", dbs)

        self.assertIn(mongodb_socket, repr(client))

        # Confirm it fails with a missing socket.
        with self.assertRaises(ConnectionFailure):
            c = self.simple_client(
                "mongodb://%2Ftmp%2Fnon-existent.sock", serverSelectionTimeoutMS=100
            )
            connected(c)

    def test_document_class(self):
        c = self.client
        db = c.pymongo_test
        db.coll.insert_one({"x": 1})

        self.assertEqual(dict, c.codec_options.document_class)
        self.assertIsInstance(db.coll.find_one(), dict)
        self.assertNotIsInstance(db.coll.find_one(), SON)

        c = self.rs_or_single_client(document_class=SON)

        db = c.pymongo_test

        self.assertEqual(SON, c.codec_options.document_class)
        self.assertIsInstance(db.coll.find_one(), SON)

    def test_timeouts(self):
        client = self.rs_or_single_client(
            connectTimeoutMS=10500,
            socketTimeoutMS=10500,
            maxIdleTimeMS=10500,
            serverSelectionTimeoutMS=10500,
        )
        self.assertEqual(10.5, (get_pool(client)).opts.connect_timeout)
        self.assertEqual(10.5, (get_pool(client)).opts.socket_timeout)
        self.assertEqual(10.5, (get_pool(client)).opts.max_idle_time_seconds)
        self.assertEqual(10.5, client.options.pool_options.max_idle_time_seconds)
        self.assertEqual(10.5, client.options.server_selection_timeout)

    def test_socket_timeout_ms_validation(self):
        c = self.rs_or_single_client(socketTimeoutMS=10 * 1000)
        self.assertEqual(10, (get_pool(c)).opts.socket_timeout)

        c = connected(self.rs_or_single_client(socketTimeoutMS=None))
        self.assertEqual(None, (get_pool(c)).opts.socket_timeout)

        c = connected(self.rs_or_single_client(socketTimeoutMS=0))
        self.assertEqual(None, (get_pool(c)).opts.socket_timeout)

        with self.assertRaises(ValueError):
            with self.rs_or_single_client(socketTimeoutMS=-1):
                pass

        with self.assertRaises(ValueError):
            with self.rs_or_single_client(socketTimeoutMS=1e10):
                pass

        with self.assertRaises(ValueError):
            with self.rs_or_single_client(socketTimeoutMS="foo"):
                pass

    def test_socket_timeout(self):
        no_timeout = self.client
        timeout_sec = 1
        timeout = self.rs_or_single_client(socketTimeoutMS=1000 * timeout_sec)

        no_timeout.pymongo_test.drop_collection("coll")
        no_timeout.pymongo_test.coll.insert_one({"x": 1})

        # A $where clause that takes a second longer than the timeout
        where_func = delay(timeout_sec + 1)

        def get_x(db):
            doc = next(db.coll.find().where(where_func))
            return doc["x"]

        self.assertEqual(1, get_x(no_timeout.pymongo_test))
        with self.assertRaises(NetworkTimeout):
            get_x(timeout.pymongo_test)

    def test_server_selection_timeout(self):
        client = MongoClient(serverSelectionTimeoutMS=100, connect=False)
        self.assertAlmostEqual(0.1, client.options.server_selection_timeout)
        client.close()

        client = MongoClient(serverSelectionTimeoutMS=0, connect=False)

        self.assertAlmostEqual(0, client.options.server_selection_timeout)

        self.assertRaises(ValueError, MongoClient, serverSelectionTimeoutMS="foo", connect=False)
        self.assertRaises(ValueError, MongoClient, serverSelectionTimeoutMS=-1, connect=False)
        self.assertRaises(
            ConfigurationError, MongoClient, serverSelectionTimeoutMS=None, connect=False
        )
        client.close()

        client = MongoClient("mongodb://localhost/?serverSelectionTimeoutMS=100", connect=False)
        self.assertAlmostEqual(0.1, client.options.server_selection_timeout)
        client.close()

        client = MongoClient("mongodb://localhost/?serverSelectionTimeoutMS=0", connect=False)
        self.assertAlmostEqual(0, client.options.server_selection_timeout)
        client.close()

        # Test invalid timeout in URI ignored and set to default.
        client = MongoClient("mongodb://localhost/?serverSelectionTimeoutMS=-1", connect=False)
        self.assertAlmostEqual(30, client.options.server_selection_timeout)
        client.close()

        client = MongoClient("mongodb://localhost/?serverSelectionTimeoutMS=", connect=False)
        self.assertAlmostEqual(30, client.options.server_selection_timeout)

    def test_waitQueueTimeoutMS(self):
        listener = CMAPListener()
        client = self.rs_or_single_client(
            waitQueueTimeoutMS=10, maxPoolSize=1, event_listeners=[listener]
        )
        pool = get_pool(client)
        self.assertEqual(pool.opts.wait_queue_timeout, 0.01)
        with pool.checkout():
            with self.assertRaises(WaitQueueTimeoutError):
                client.test.command("ping")
        self.assertFalse(listener.events_by_type(monitoring.PoolClearedEvent))

    def test_socketKeepAlive(self):
        pool = get_pool(self.client)
        with pool.checkout() as conn:
            keepalive = conn.conn.sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)
            self.assertTrue(keepalive)

    @no_type_check
    def test_tz_aware(self):
        self.assertRaises(ValueError, MongoClient, tz_aware="foo")

        aware = self.rs_or_single_client(tz_aware=True)
        self.addCleanup(aware.close)
        naive = self.client
        aware.pymongo_test.drop_collection("coll")

        now = datetime.datetime.now(tz=datetime.timezone.utc)
        aware.pymongo_test.coll.insert_one({"x": now})

        self.assertEqual(None, (naive.pymongo_test.coll.find_one())["x"].tzinfo)
        self.assertEqual(utc, (aware.pymongo_test.coll.find_one())["x"].tzinfo)
        self.assertEqual(
            (aware.pymongo_test.coll.find_one())["x"].replace(tzinfo=None),
            (naive.pymongo_test.coll.find_one())["x"],
        )

    @client_context.require_ipv6
    def test_ipv6(self):
        if client_context.tls:
            if not HAVE_IPADDRESS:
                raise SkipTest("Need the ipaddress module to test with SSL")

        if client_context.auth_enabled:
            auth_str = f"{db_user}:{db_pwd}@"
        else:
            auth_str = ""

        uri = "mongodb://%s[::1]:%d" % (auth_str, client_context.port)
        if client_context.is_rs:
            uri += "/?replicaSet=" + (client_context.replica_set_name or "")

        client = self.rs_or_single_client_noauth(uri)
        client.pymongo_test.coll.insert_one({"dummy": "object"})
        client.pymongo_test_bernie.coll.insert_one({"dummy": "object"})

        dbs = client.list_database_names()
        self.assertIn("pymongo_test", dbs)
        self.assertIn("pymongo_test_bernie", dbs)

    def test_contextlib(self):
        client = self.rs_or_single_client()
        client.pymongo_test.drop_collection("coll")
        client.pymongo_test.coll.insert_one({"foo": "bar"})

        # The socket used for the previous commands has been returned to the
        # pool
        self.assertEqual(1, len((get_pool(client)).conns))

        with contextlib.closing(client):
            self.assertEqual("bar", (client.pymongo_test.coll.find_one())["foo"])
        with self.assertRaises(InvalidOperation):
            client.pymongo_test.coll.find_one()
        client = self.rs_or_single_client()
        with client as client:
            self.assertEqual("bar", (client.pymongo_test.coll.find_one())["foo"])
        with self.assertRaises(InvalidOperation):
            client.pymongo_test.coll.find_one()

    @client_context.require_sync
    def test_interrupt_signal(self):
        if is_greenthread_patched():
            raise SkipTest("Can't reliably test interrupts with green threads")

        # Test fix for PYTHON-294 -- make sure MongoClient closes its
        # socket if it gets an interrupt while waiting to recv() from it.
        db = self.db

        # A $where clause which takes 1.5 sec to execute
        where = delay(1.5)

        # Need exactly 1 document so find() will execute its $where clause once
        db.drop_collection("foo")
        db.foo.insert_one({"_id": 1})

        old_signal_handler = None
        try:
            # Platform-specific hacks for raising a KeyboardInterrupt on the
            # main thread while find() is in-progress: On Windows, SIGALRM is
            # unavailable so we use a second thread. In our Evergreen setup on
            # Linux, the thread technique causes an error in the test at
            # conn.recv(): TypeError: 'int' object is not callable
            # We don't know what causes this, so we hack around it.

            if sys.platform == "win32":

                def interrupter():
                    # Raises KeyboardInterrupt in the main thread
                    time.sleep(0.25)
                    thread.interrupt_main()

                thread.start_new_thread(interrupter, ())
            else:
                # Convert SIGALRM to SIGINT -- it's hard to schedule a SIGINT
                # for one second in the future, but easy to schedule SIGALRM.
                def sigalarm(num, frame):
                    raise KeyboardInterrupt

                old_signal_handler = signal.signal(signal.SIGALRM, sigalarm)
                signal.alarm(1)

            raised = False
            try:
                # Will be interrupted by a KeyboardInterrupt.
                next(db.foo.find({"$where": where}))  # type: ignore[call-overload]
            except KeyboardInterrupt:
                raised = True

            # Can't use self.assertRaises() because it doesn't catch system
            # exceptions
            self.assertTrue(raised, "Didn't raise expected KeyboardInterrupt")

            # Raises AssertionError due to PYTHON-294 -- Mongo's response to
            # the previous find() is still waiting to be read on the socket,
            # so the request id's don't match.
            self.assertEqual({"_id": 1}, next(db.foo.find()))  # type: ignore[call-overload]
        finally:
            if old_signal_handler:
                signal.signal(signal.SIGALRM, old_signal_handler)

    def test_operation_failure(self):
        # Ensure MongoClient doesn't close socket after it gets an error
        # response to getLastError. PYTHON-395. We need a new client here
        # to avoid race conditions caused by replica set failover or idle
        # socket reaping.
        client = self.single_client()
        client.pymongo_test.coll.find_one()
        pool = get_pool(client)
        socket_count = len(pool.conns)
        self.assertGreaterEqual(socket_count, 1)
        old_conn = next(iter(pool.conns))
        client.pymongo_test.coll.drop()
        client.pymongo_test.coll.insert_one({"_id": "foo"})
        with self.assertRaises(OperationFailure):
            client.pymongo_test.coll.insert_one({"_id": "foo"})

        self.assertEqual(socket_count, len(pool.conns))
        new_con = next(iter(pool.conns))
        self.assertEqual(old_conn, new_con)

    def test_lazy_connect_w0(self):
        # Ensure that connect-on-demand works when the first operation is
        # an unacknowledged write. This exercises _writable_max_wire_version().

        # Use a separate collection to avoid races where we're still
        # completing an operation on a collection while the next test begins.
        client_context.client.drop_database("test_lazy_connect_w0")
        self.addCleanup(client_context.client.drop_database, "test_lazy_connect_w0")

        client = self.rs_or_single_client(connect=False, w=0)
        client.test_lazy_connect_w0.test.insert_one({})

        def predicate():
            return client.test_lazy_connect_w0.test.count_documents({}) == 1

        wait_until(predicate, "find one document")

        client = self.rs_or_single_client(connect=False, w=0)
        client.test_lazy_connect_w0.test.update_one({}, {"$set": {"x": 1}})

        def predicate():
            return (client.test_lazy_connect_w0.test.find_one()).get("x") == 1

        wait_until(predicate, "update one document")

        client = self.rs_or_single_client(connect=False, w=0)
        client.test_lazy_connect_w0.test.delete_one({})

        def predicate():
            return client.test_lazy_connect_w0.test.count_documents({}) == 0

        wait_until(predicate, "delete one document")

    @client_context.require_no_mongos
    def test_exhaust_network_error(self):
        # When doing an exhaust query, the socket stays checked out on success
        # but must be checked in on error to avoid semaphore leaks.
        client = self.rs_or_single_client(maxPoolSize=1, retryReads=False)
        collection = client.pymongo_test.coll
        pool = get_pool(client)
        pool._check_interval_seconds = None  # Never check.

        # Ensure a socket.
        connected(client)

        # Cause a network error.
        conn = one(pool.conns)
        conn.conn.close()
        cursor = collection.find(cursor_type=CursorType.EXHAUST)
        with self.assertRaises(ConnectionFailure):
            next(cursor)

        self.assertTrue(conn.closed)

        # The semaphore was decremented despite the error.
        self.assertEqual(0, pool.requests)

    @client_context.require_auth
    def test_auth_network_error(self):
        # Make sure there's no semaphore leak if we get a network error
        # when authenticating a new socket with cached credentials.

        # Get a client with one socket so we detect if it's leaked.
        c = connected(
            self.rs_or_single_client(maxPoolSize=1, waitQueueTimeoutMS=1, retryReads=False)
        )

        # Cause a network error on the actual socket.
        pool = get_pool(c)
        conn = one(pool.conns)
        conn.conn.close()

        # Connection.authenticate logs, but gets a socket.error. Should be
        # reraised as AutoReconnect.
        with self.assertRaises(AutoReconnect):
            c.test.collection.find_one()

        # No semaphore leak, the pool is allowed to make a new socket.
        c.test.collection.find_one()

    @client_context.require_no_replica_set
    def test_connect_to_standalone_using_replica_set_name(self):
        client = self.single_client(replicaSet="anything", serverSelectionTimeoutMS=100)
        with self.assertRaises(AutoReconnect):
            client.db.coll.find_one()

    @client_context.require_replica_set
    def test_stale_getmore(self):
        # A cursor is created, but its member goes down and is removed from
        # the topology before the getMore message is sent. Test that
        # MongoClient._run_operation_with_response handles the error.
        with self.assertRaises(AutoReconnect):
            client = self.rs_client(connect=False, serverSelectionTimeoutMS=100)
            client._run_operation(
                operation=message._GetMore(
                    "pymongo_test",
                    "collection",
                    101,
                    1234,
                    client.codec_options,
                    ReadPreference.PRIMARY,
                    None,
                    client,
                    None,
                    None,
                    False,
                    None,
                ),
                run_with_conn=Cursor(client.pymongo_test.collection)._run_with_conn,
                address=("not-a-member", 27017),
            )

    def test_heartbeat_frequency_ms(self):
        class HeartbeatStartedListener(ServerHeartbeatListener):
            def __init__(self):
                self.results = []

            def started(self, event):
                self.results.append(event)

            def succeeded(self, event):
                pass

            def failed(self, event):
                pass

        old_init = ServerHeartbeatStartedEvent.__init__
        heartbeat_times = []

        def init(self, *args):
            old_init(self, *args)
            heartbeat_times.append(time.time())

        try:
            ServerHeartbeatStartedEvent.__init__ = init  # type: ignore
            listener = HeartbeatStartedListener()
            uri = "mongodb://%s:%d/?heartbeatFrequencyMS=500" % (
                client_context.host,
                client_context.port,
            )
            self.single_client(uri, event_listeners=[listener])
            wait_until(
                lambda: len(listener.results) >= 2, "record two ServerHeartbeatStartedEvents"
            )

            # Default heartbeatFrequencyMS is 10 sec. Check the interval was
            # closer to 0.5 sec with heartbeatFrequencyMS configured.
            self.assertAlmostEqual(heartbeat_times[1] - heartbeat_times[0], 0.5, delta=2)

        finally:
            ServerHeartbeatStartedEvent.__init__ = old_init  # type: ignore

    def test_small_heartbeat_frequency_ms(self):
        uri = "mongodb://example/?heartbeatFrequencyMS=499"
        with self.assertRaises(ConfigurationError) as context:
            MongoClient(uri)

        self.assertIn("heartbeatFrequencyMS", str(context.exception))

    def test_compression(self):
        def compression_settings(client):
            pool_options = client.options.pool_options
            return pool_options._compression_settings

        uri = "mongodb://localhost:27017/?compressors=zlib"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, ["zlib"])
        uri = "mongodb://localhost:27017/?compressors=zlib&zlibCompressionLevel=4"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, ["zlib"])
        self.assertEqual(opts.zlib_compression_level, 4)
        uri = "mongodb://localhost:27017/?compressors=zlib&zlibCompressionLevel=-1"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, ["zlib"])
        self.assertEqual(opts.zlib_compression_level, -1)
        uri = "mongodb://localhost:27017"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, [])
        self.assertEqual(opts.zlib_compression_level, -1)
        uri = "mongodb://localhost:27017/?compressors=foobar"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, [])
        self.assertEqual(opts.zlib_compression_level, -1)
        uri = "mongodb://localhost:27017/?compressors=foobar,zlib"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, ["zlib"])
        self.assertEqual(opts.zlib_compression_level, -1)

        # According to the connection string spec, unsupported values
        # just raise a warning and are ignored.
        uri = "mongodb://localhost:27017/?compressors=zlib&zlibCompressionLevel=10"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, ["zlib"])
        self.assertEqual(opts.zlib_compression_level, -1)
        uri = "mongodb://localhost:27017/?compressors=zlib&zlibCompressionLevel=-2"
        client = self.simple_client(uri, connect=False)
        opts = compression_settings(client)
        self.assertEqual(opts.compressors, ["zlib"])
        self.assertEqual(opts.zlib_compression_level, -1)

        if not _have_snappy():
            uri = "mongodb://localhost:27017/?compressors=snappy"
            client = self.simple_client(uri, connect=False)
            opts = compression_settings(client)
            self.assertEqual(opts.compressors, [])
        else:
            uri = "mongodb://localhost:27017/?compressors=snappy"
            client = self.simple_client(uri, connect=False)
            opts = compression_settings(client)
            self.assertEqual(opts.compressors, ["snappy"])
            uri = "mongodb://localhost:27017/?compressors=snappy,zlib"
            client = self.simple_client(uri, connect=False)
            opts = compression_settings(client)
            self.assertEqual(opts.compressors, ["snappy", "zlib"])

        if not _have_zstd():
            uri = "mongodb://localhost:27017/?compressors=zstd"
            client = self.simple_client(uri, connect=False)
            opts = compression_settings(client)
            self.assertEqual(opts.compressors, [])
        else:
            uri = "mongodb://localhost:27017/?compressors=zstd"
            client = self.simple_client(uri, connect=False)
            opts = compression_settings(client)
            self.assertEqual(opts.compressors, ["zstd"])
            uri = "mongodb://localhost:27017/?compressors=zstd,zlib"
            client = self.simple_client(uri, connect=False)
            opts = compression_settings(client)
            self.assertEqual(opts.compressors, ["zstd", "zlib"])

        options = client_context.default_client_options
        if "compressors" in options and "zlib" in options["compressors"]:
            for level in range(-1, 10):
                client = self.single_client(zlibcompressionlevel=level)
                # No error
                client.pymongo_test.coll.find_one()

    def test_compression_commands(self):
        # Ensure the compression logic is actually exercised end-to-end by
        # sending commands with each available compressor negotiated.
        candidates: list[tuple[str, type]] = [("zlib", ZlibContext)]
        if _have_snappy():
            candidates.append(("snappy", SnappyContext))
        if _have_zstd():
            candidates.append(("zstd", ZstdContext))

        negotiated = []
        for name, ctx_type in candidates:
            with self.subTest(compressor=name):
                # maxPoolSize=1 ensures the operations below reuse the same
                # connection the spy is installed on, unless it is replaced.
                client = self.single_client(compressors=name, maxPoolSize=1)
                # Close each client before moving on: decompress() is patched
                # globally below, so app traffic from a client left over from an
                # earlier subtest could otherwise pollute the recorded ids.
                try:
                    # Trigger the connection handshake so the compressor is negotiated.
                    client.admin.command("ping")
                    pool = get_pool(client)
                    with pool.checkout() as conn:
                        if conn.compression_context is None:
                            continue
                        negotiated.append(name)
                        self.assertIsInstance(conn.compression_context, ctx_type)

                        # Spy on the compress method to confirm the outgoing message
                        # is actually compressed.
                        compressed = []
                        original = conn.compression_context.compress

                        # Default args bind the current iteration's values so the
                        # closure does not late-bind the loop variables.
                        def spy(data, _original=original, _recorded=compressed):
                            _recorded.append(data)
                            return _original(data)

                        conn.compression_context.compress = spy

                    # Spy on the read path's decompress() to confirm the server's
                    # replies are actually compressed too.
                    decompressed = []
                    original_decompress = network_layer.decompress

                    def decompress_spy(
                        data,
                        compressor_id,
                        max_message_size=None,
                        _original=original_decompress,
                        _recorded=decompressed,
                    ):
                        _recorded.append(compressor_id)
                        return _original(data, compressor_id, max_message_size)

                    # Round-trip a command. Every non-sensitive command is
                    # compressed.
                    coll = client.pymongo_test.test_compression
                    coll.drop()
                    with patch.object(network_layer, "decompress", decompress_spy):
                        coll.insert_one({"x": "y"})
                        doc = coll.find_one({}, {"_id": 0})
                    self.assertEqual(doc, {"x": "y"})
                    self.assertTrue(compressed, "compress() was never called")
                    self.assertTrue(decompressed, "decompress() was never called")
                    self.assertEqual(set(decompressed), {ctx_type.compressor_id})
                    coll.drop()
                finally:
                    client.close()

        if not negotiated:
            self.skipTest("server did not negotiate compression for any compressor")

    def test_reset_during_update_pool(self):
        client = self.rs_or_single_client(minPoolSize=10)
        client.admin.command("ping")
        pool = get_pool(client)
        generation = pool.gen.get_overall()

        # Continuously reset the pool.
        running = True

        def reset_pool():
            while running:
                exc = AutoReconnect("mock pool error")
                ctx = _ErrorContext(exc, 0, pool.gen.get_overall(), False, None)
                client._topology.handle_error(pool.address, ctx)
                time.sleep(0.001)

        t = ExceptionCatchingTask(target=reset_pool)
        t.start()

        # Ensure that update_pool completes without error even when the pool
        # is reset concurrently.
        try:
            while t.is_alive():
                for _ in range(10):
                    client._topology.update_pool()
                if generation != pool.gen.get_overall():
                    break
        finally:
            running = False
            t.join()
        self.assertIsNone(t.exc)
        client.admin.command("ping")

    def test_background_connections_do_not_hold_locks(self):
        min_pool_size = 10
        client = self.rs_or_single_client(
            serverSelectionTimeoutMS=3000, minPoolSize=min_pool_size, connect=False
        )
        # Create a single connection in the pool.
        client.admin.command("ping")

        # Cause new connections stall for a few seconds.
        pool = get_pool(client)
        original_connect = pool.connect

        def stall_connect(*args, **kwargs):
            time.sleep(2)
            return original_connect(*args, **kwargs)

        pool.connect = stall_connect
        # Un-patch Pool.connect to break the cyclic reference.
        self.addCleanup(delattr, pool, "connect")

        # Wait for the background thread to start creating connections
        wait_until(lambda: len(pool.conns) > 1, "start creating connections")

        # Assert that application operations do not block.
        for _ in range(10):
            start = time.monotonic()
            client.admin.command("ping")
            total = time.monotonic() - start
            # Each ping command should not take more than 2 seconds
            self.assertLess(total, 2)

    def test_background_connections_log_on_error(self):
        with self.assertLogs("pymongo.client", level="ERROR") as cm:
            client = self.rs_or_single_client(minPoolSize=1)
            # Create a single connection in the pool.
            client.admin.command("ping")

            # Cause new connections to fail.
            pool = get_pool(client)

            def fail_connect(*args, **kwargs):
                raise ConnectionFailure("failed to connect")

            pool.connect = fail_connect
            # Un-patch Pool.connect to break the cyclic reference.
            self.addCleanup(delattr, pool, "connect")

            pool.reset_without_pause()

            wait_until(
                lambda: "failed to connect" in "".join(cm.output), "start creating connections"
            )
            self.assertIn("MongoClient background task encountered an error", "".join(cm.output))

    @client_context.require_replica_set
    def test_direct_connection(self):
        # direct_connection=True should result in Single topology.
        client = self.rs_or_single_client(directConnection=True)
        client.admin.command("ping")
        self.assertEqual(len(client.nodes), 1)
        self.assertEqual(client._topology_settings.get_topology_type(), TOPOLOGY_TYPE.Single)

        # direct_connection=False should result in RS topology.
        client = self.rs_or_single_client(directConnection=False)
        client.admin.command("ping")
        self.assertGreaterEqual(len(client.nodes), 1)
        self.assertIn(
            client._topology_settings.get_topology_type(),
            [TOPOLOGY_TYPE.ReplicaSetNoPrimary, TOPOLOGY_TYPE.ReplicaSetWithPrimary],
        )

        # directConnection=True, should error with multiple hosts as a list.
        with self.assertRaises(ConfigurationError):
            MongoClient(["host1", "host2"], directConnection=True)

    def test_continuous_network_errors(self):
        # Only count this client's ServerDescriptions so that those left
        # alive by earlier tests don't affect the count.
        def server_description_count():
            i = 0
            for obj in gc.get_objects():
                try:
                    if isinstance(obj, ServerDescription) and obj.address == ("invalid", 27017):
                        i += 1
                except ReferenceError:
                    pass
            return i

        gc.collect()
        with client_knobs(min_heartbeat_interval=0.002):
            client = self.simple_client(
                "invalid:27017", heartbeatFrequencyMS=2, serverSelectionTimeoutMS=200
            )
            initial_count = server_description_count()
            with self.assertRaises(ServerSelectionTimeoutError):
                client.db.coll.find_one()
            gc.collect()
            final_count = server_description_count()
            client.close()
            # If a bug like PYTHON-2433 is reintroduced then too many
            # ServerDescriptions will be kept alive and this test will fail:
            # AssertionError: 1 != 42 within 10 delta (41 difference)
            self.assertAlmostEqual(initial_count, final_count, delta=10)

    @client_context.require_failCommand_fail_point
    def test_network_error_message(self):
        client = self.single_client(retryReads=False)
        client.admin.command("ping")  # connect
        with self.fail_point(
            {"mode": {"times": 1}, "data": {"closeConnection": True, "failCommands": ["find"]}}
        ):
            assert client.address is not None
            expected = "{}:{}: ".format(*(client.address))
            with self.assertRaisesRegex(AutoReconnect, expected):
                client.pymongo_test.coll.find_one({})

    def test_process_periodic_tasks(self):
        client = self.rs_or_single_client()
        coll = client.db.collection
        coll.insert_many([{} for _ in range(5)])
        cursor = coll.find(batch_size=2)
        cursor.next()
        c_id = cursor.cursor_id
        self.assertIsNotNone(c_id)
        client.close()
        # Add cursor to kill cursors queue
        del cursor
        wait_until(
            lambda: client._kill_cursors_queue,
            "waited for cursor to be added to queue",
        )
        client._process_periodic_tasks()  # This must not raise or print any exceptions
        with self.assertRaises(InvalidOperation):
            coll.insert_many([{} for _ in range(5)])

    def test_service_name_from_kwargs(self):
        client = MongoClient(
            "mongodb+srv://user:password@test22.test.build.10gen.cc",
            srvServiceName="customname",
            connect=False,
        )
        client._connect()
        self.assertEqual(client._topology_settings.srv_service_name, "customname")
        client.close()
        client = MongoClient(
            "mongodb+srv://user:password@test22.test.build.10gen.cc"
            "/?srvServiceName=shouldbeoverriden",
            srvServiceName="customname",
            connect=False,
        )
        client._connect()
        self.assertEqual(client._topology_settings.srv_service_name, "customname")
        client.close()
        client = MongoClient(
            "mongodb+srv://user:password@test22.test.build.10gen.cc/?srvServiceName=customname",
            connect=False,
        )
        client._connect()
        self.assertEqual(client._topology_settings.srv_service_name, "customname")
        client.close()

    def test_srv_max_hosts_kwarg(self):
        client = self.simple_client("mongodb+srv://test1.test.build.10gen.cc/")
        client._connect()
        self.assertGreater(len(client.topology_description.server_descriptions()), 1)
        client = self.simple_client("mongodb+srv://test1.test.build.10gen.cc/", srvmaxhosts=1)
        client._connect()
        self.assertEqual(len(client.topology_description.server_descriptions()), 1)
        client = self.simple_client(
            "mongodb+srv://test1.test.build.10gen.cc/?srvMaxHosts=1", srvmaxhosts=2
        )
        client._connect()
        self.assertEqual(len(client.topology_description.server_descriptions()), 2)

    @unittest.skipIf(
        client_context.load_balancer,
        "loadBalanced clients do not run SDAM",
    )
    @unittest.skipIf(sys.platform == "win32", "Windows does not support SIGSTOP")
    @client_context.require_sync
    def test_sigstop_sigcont(self):
        test_dir = os.path.dirname(os.path.realpath(__file__))
        script = os.path.join(test_dir, "sigstop_sigcont.py")
        with suppress_fork_deprecation():
            p = subprocess.Popen(
                [sys.executable, script, client_context.uri],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
        self.addCleanup(p.wait, timeout=1)
        self.addCleanup(p.kill)
        time.sleep(1)
        # Stop the child, sleep for twice the streaming timeout
        # (heartbeatFrequencyMS + connectTimeoutMS), and restart.
        os.kill(p.pid, signal.SIGSTOP)
        time.sleep(2)
        os.kill(p.pid, signal.SIGCONT)
        time.sleep(0.5)
        # Tell the script to exit gracefully.
        outs, _ = p.communicate(input=b"q\n", timeout=10)
        self.assertTrue(outs)
        log_output = outs.decode("utf-8")
        self.assertIn("TEST STARTED", log_output)
        self.assertIn("ServerHeartbeatStartedEvent", log_output)
        self.assertIn("ServerHeartbeatSucceededEvent", log_output)
        self.assertIn("TEST COMPLETED", log_output)
        self.assertNotIn("ServerHeartbeatFailedEvent", log_output)

    def _test_handshake(self, env_vars, expected_env):
        # Unset agent env vars already set in the test process (e.g. AI_AGENT
        # set by the CI runner) so detection only reflects env_vars.
        with unset_agent_env(), patch.dict("os.environ", env_vars):
            metadata = copy.deepcopy(_METADATA)
            if has_c():
                metadata["driver"]["name"] = "PyMongo|c"
            else:
                metadata["driver"]["name"] = "PyMongo"
            metadata["driver"]["version"] = _driver_version(
                _METADATA["driver"]["version"], metadata["driver"]["name"]
            )
            if expected_env is not None:
                metadata["env"] = expected_env

                if "AWS_REGION" not in env_vars:
                    os.environ["AWS_REGION"] = ""
            client = self.rs_or_single_client(serverSelectionTimeoutMS=10000)
            client.admin.command("ping")
            options = client.options
            self.assertEqual(options.pool_options.metadata, metadata)

    def test_handshake_01_aws(self):
        self._test_handshake(
            {
                "AWS_EXECUTION_ENV": "AWS_Lambda_python3.10",
                "AWS_REGION": "us-east-2",
                "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": "1024",
            },
            {"name": "aws.lambda", "region": "us-east-2", "memory_mb": 1024},
        )

    def test_handshake_02_azure(self):
        self._test_handshake({"FUNCTIONS_WORKER_RUNTIME": "python"}, {"name": "azure.func"})

    def test_handshake_03_gcp(self):
        self._test_handshake(
            {
                "K_SERVICE": "servicename",
                "FUNCTION_MEMORY_MB": "1024",
                "FUNCTION_TIMEOUT_SEC": "60",
                "FUNCTION_REGION": "us-central1",
            },
            {"name": "gcp.func", "region": "us-central1", "memory_mb": 1024, "timeout_sec": 60},
        )
        # Extra case for FUNCTION_NAME.
        self._test_handshake(
            {
                "FUNCTION_NAME": "funcname",
                "FUNCTION_MEMORY_MB": "1024",
                "FUNCTION_TIMEOUT_SEC": "60",
                "FUNCTION_REGION": "us-central1",
            },
            {"name": "gcp.func", "region": "us-central1", "memory_mb": 1024, "timeout_sec": 60},
        )

    def test_handshake_04_vercel(self):
        self._test_handshake(
            {"VERCEL": "1", "VERCEL_REGION": "cdg1"}, {"name": "vercel", "region": "cdg1"}
        )

    def test_handshake_05_multiple(self):
        self._test_handshake(
            {"AWS_EXECUTION_ENV": "AWS_Lambda_python3.10", "FUNCTIONS_WORKER_RUNTIME": "python"},
            None,
        )
        # Extra cases for other combos.
        self._test_handshake(
            {"FUNCTIONS_WORKER_RUNTIME": "python", "K_SERVICE": "servicename"},
            None,
        )
        self._test_handshake({"K_SERVICE": "servicename", "VERCEL": "1"}, None)

    def test_handshake_06_region_too_long(self):
        self._test_handshake(
            {"AWS_EXECUTION_ENV": "AWS_Lambda_python3.10", "AWS_REGION": "a" * 512},
            {"name": "aws.lambda"},
        )

    def test_handshake_07_memory_invalid_int(self):
        self._test_handshake(
            {
                "AWS_EXECUTION_ENV": "AWS_Lambda_python3.10",
                "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": "big",
            },
            {"name": "aws.lambda"},
        )

    def test_handshake_08_invalid_aws_ec2(self):
        # AWS_EXECUTION_ENV needs to start with "AWS_Lambda_".
        self._test_handshake(
            {"AWS_EXECUTION_ENV": "EC2"},
            None,
        )

    def test_handshake_09_container_with_provider(self):
        self._test_handshake(
            {
                ENV_VAR_K8S: "1",
                "AWS_LAMBDA_RUNTIME_API": "1",
                "AWS_REGION": "us-east-1",
                "AWS_LAMBDA_FUNCTION_MEMORY_SIZE": "256",
            },
            {
                "container": {"orchestrator": "kubernetes"},
                "name": "aws.lambda",
                "region": "us-east-1",
                "memory_mb": 256,
            },
        )

    def test_handshake_10_agent_known(self):
        self._test_handshake({"CLAUDECODE": "1"}, {"agent": "claude_code"})

    def test_handshake_11_agent_known_fixed_name(self):
        self._test_handshake({"CURSOR_AGENT": "some-value-42"}, {"agent": "cursor"})

    def test_handshake_12_agent_known_opencode(self):
        self._test_handshake({"OPENCODE": "1"}, {"agent": "opencode_client"})

    def test_handshake_13_agent_known_opencode_client(self):
        self._test_handshake({"OPENCODE_CLIENT": "1"}, {"agent": "opencode_client"})

    def test_handshake_14_agent_known_precedence(self):
        self._test_handshake({"GEMINI_CLI": "1", "CURSOR_AGENT": "1"}, {"agent": "cursor"})

    def test_handshake_15_agent_known_beats_generic(self):
        self._test_handshake(
            {"AI_AGENT": "custom-agent", "CLAUDECODE": "1"}, {"agent": "claude_code"}
        )

    def test_handshake_16_agent_generic_descriptive(self):
        self._test_handshake({"AI_AGENT": "custom-agent"}, {"agent": "custom-agent"})

    def test_handshake_17_agent_generic_boolean(self):
        self._test_handshake({"AI_AGENT": "1"}, {"agent": "ai_agent"})
        self._test_handshake({"AI_AGENT": "true"}, {"agent": "ai_agent"})

    def test_handshake_18_agent_generic_boolean_whitespace(self):
        self._test_handshake({"AI_AGENT": " true "}, {"agent": "ai_agent"})

    def test_handshake_19_agent_generic_normalized(self):
        self._test_handshake(
            {"AI_AGENT": " Claude-Code_2-1-238_Agent "}, {"agent": "claude-code_2-1-238_agent"}
        )

    def test_handshake_20_agent_generic_truncated(self):
        self._test_handshake({"AI_AGENT": "a" * 100}, {"agent": "a" * _MAX_AGENT_SIZE})

    def test_handshake_21_agent_generic_truncated_on_boundary(self):
        # The byte limit falls inside the two-byte "é". No part of it and no
        # U+FFFD may appear.
        value = "a" * (_MAX_AGENT_SIZE - 1) + "é"
        self._test_handshake({"AI_AGENT": value}, {"agent": "a" * (_MAX_AGENT_SIZE - 1)})

    def test_handshake_22_agent_generic_malformed(self):
        self._test_handshake({"AI_AGENT": "custom-\udcff"}, {"agent": "custom-"})

    def test_handshake_23_agent_unset_empty(self):
        self._test_handshake({"AI_AGENT": ""}, None)

    def test_handshake_24_agent_unset_whitespace(self):
        self._test_handshake({"AI_AGENT": "   "}, None)

    def test_handshake_25_agent_unset_known_whitespace(self):
        self._test_handshake({"CLAUDECODE": "   "}, None)

    def test_handshake_26_agent_with_provider(self):
        self._test_handshake(
            {
                "AWS_EXECUTION_ENV": "AWS_Lambda_java8",
                "AWS_REGION": "us-east-2",
                "CLAUDECODE": "1",
            },
            {"name": "aws.lambda", "region": "us-east-2", "agent": "claude_code"},
        )

    def test_dict_hints(self):
        self.db.coll.find(hint={"x": 1})

    def test_dict_hints_sort(self):
        result = self.db.coll.find()
        result.sort({"x": 1})

        self.db.coll.find(sort={"x": 1})

    def test_dict_hints_create_index(self):
        self.db.coll.create_index({"x": pymongo.ASCENDING})

    def test_legacy_java_uuid_roundtrip(self):
        data = BinaryData.java_data
        docs = bson.decode_all(data, CodecOptions(SON[str, Any], False, JAVA_LEGACY))

        self.db.drop_collection("java_uuid")
        db = self.db
        coll = db.get_collection("java_uuid", CodecOptions(uuid_representation=JAVA_LEGACY))

        coll.insert_many(docs)
        self.assertEqual(5, coll.count_documents({}))
        for d in coll.find():
            self.assertEqual(d["newguid"], uuid.UUID(d["newguidstring"]))

        coll = db.get_collection("java_uuid", CodecOptions(uuid_representation=PYTHON_LEGACY))
        for d in coll.find():
            self.assertNotEqual(d["newguid"], d["newguidstring"])
        self.db.drop_collection("java_uuid")

    def test_legacy_csharp_uuid_roundtrip(self):
        data = BinaryData.csharp_data
        docs = bson.decode_all(data, CodecOptions(SON[str, Any], False, CSHARP_LEGACY))

        self.db.drop_collection("csharp_uuid")
        db = self.db
        coll = db.get_collection("csharp_uuid", CodecOptions(uuid_representation=CSHARP_LEGACY))

        coll.insert_many(docs)
        self.assertEqual(5, coll.count_documents({}))
        for d in coll.find():
            self.assertEqual(d["newguid"], uuid.UUID(d["newguidstring"]))

        coll = db.get_collection("csharp_uuid", CodecOptions(uuid_representation=PYTHON_LEGACY))
        for d in coll.find():
            self.assertNotEqual(d["newguid"], d["newguidstring"])
        self.db.drop_collection("csharp_uuid")

    def test_uri_to_uuid(self):
        uri = "mongodb://foo/?uuidrepresentation=csharpLegacy"
        client = self.single_client(uri, connect=False)
        self.assertEqual(client.pymongo_test.coll.codec_options.uuid_representation, CSHARP_LEGACY)

    def test_uuid_queries(self):
        db = self.db
        coll = db.coll
        coll.drop()

        uu = uuid.uuid4()
        coll.insert_one({"uuid": Binary(uu.bytes, 3)})
        self.assertEqual(1, coll.count_documents({}))

        # Test regular UUID queries (using subtype 4).
        coll = db.get_collection(
            "coll", CodecOptions(uuid_representation=UuidRepresentation.STANDARD)
        )
        self.assertEqual(0, coll.count_documents({"uuid": uu}))
        coll.insert_one({"uuid": uu})
        self.assertEqual(2, coll.count_documents({}))
        docs = coll.find({"uuid": uu}).to_list()
        self.assertEqual(1, len(docs))
        self.assertEqual(uu, docs[0]["uuid"])

        # Test both.
        uu_legacy = Binary.from_uuid(uu, UuidRepresentation.PYTHON_LEGACY)
        predicate = {"uuid": {"$in": [uu, uu_legacy]}}
        self.assertEqual(2, coll.count_documents(predicate))
        docs = coll.find(predicate).to_list()
        self.assertEqual(2, len(docs))
        coll.drop()


class TestExhaustCursor(IntegrationTest):
    """Test that clients properly handle errors from exhaust cursors."""

    def setUp(self):
        super().setUp()
        if not client_context.supports_exhaust_cursors():
            raise SkipTest("mongos serves exhaust cursors only from 7.1, SERVER-57297")

    def test_exhaust_query_server_error(self):
        # When doing an exhaust query, the socket stays checked out on success
        # but must be checked in on error to avoid semaphore leaks.
        client = connected(self.rs_or_single_client(maxPoolSize=1))

        collection = client.pymongo_test.coll
        pool = get_pool(client)
        conn = one(pool.conns)

        # This will cause OperationFailure in all mongo versions since
        # the value for $orderby must be a document.
        cursor = collection.find(
            SON([("$query", {}), ("$orderby", True)]), cursor_type=CursorType.EXHAUST
        )

        with self.assertRaises(OperationFailure):
            cursor.next()
        self.assertFalse(conn.closed)

        # The socket was checked in and the semaphore was decremented.
        self.assertIn(conn, pool.conns)
        self.assertEqual(0, pool.requests)

    def test_exhaust_getmore_server_error(self):
        # When doing a getmore on an exhaust cursor, the socket stays checked
        # out on success but it's checked in on error to avoid semaphore leaks.
        client = self.rs_or_single_client(maxPoolSize=1)
        collection = client.pymongo_test.coll
        collection.drop()

        collection.insert_many([{} for _ in range(200)])
        self.addCleanup(self.db.coll.drop)

        pool = get_pool(client)
        pool._check_interval_seconds = None  # Never check.
        conn = one(pool.conns)

        cursor = collection.find(cursor_type=CursorType.EXHAUST)

        # Initial query succeeds.
        cursor.next()

        # Cause a server error on getmore.
        def receive_message(request_id):
            # Discard the actual server response.
            Connection.receive_message(conn, request_id)

            # Construct a valid OP_MSG error response.
            doc = encode({"ok": 0, "errmsg": "mock err", "code": 0})
            msg = struct.pack("<IB", 0, 0) + doc
            return message._OpMsg.unpack(msg)

        conn.receive_message = receive_message
        with self.assertRaises(OperationFailure):
            cursor.to_list()
        # Unpatch the instance.
        del conn.receive_message

        # The socket is returned to the pool and it still works.
        self.assertEqual(200, collection.count_documents({}))
        self.assertIn(conn, pool.conns)

    def test_exhaust_query_network_error(self):
        # When doing an exhaust query, the socket stays checked out on success
        # but must be checked in on error to avoid semaphore leaks.
        client = connected(self.rs_or_single_client(maxPoolSize=1, retryReads=False))
        collection = client.pymongo_test.coll
        pool = get_pool(client)
        pool._check_interval_seconds = None  # Never check.

        # Cause a network error.
        conn = one(pool.conns)
        conn.conn.close()

        cursor = collection.find(cursor_type=CursorType.EXHAUST)
        with self.assertRaises(ConnectionFailure):
            cursor.next()
        self.assertTrue(conn.closed)

        # The socket was closed and the semaphore was decremented.
        self.assertNotIn(conn, pool.conns)
        self.assertEqual(0, pool.requests)

    def test_exhaust_getmore_network_error(self):
        # When doing a getmore on an exhaust cursor, the socket stays checked
        # out on success but it's checked in on error to avoid semaphore leaks.
        client = self.rs_or_single_client(maxPoolSize=1)
        collection = client.pymongo_test.coll
        collection.drop()
        collection.insert_many([{} for _ in range(200)])  # More than one batch.
        pool = get_pool(client)
        pool._check_interval_seconds = None  # Never check.

        cursor = collection.find(cursor_type=CursorType.EXHAUST)

        # Initial query succeeds.
        cursor.next()

        # Cause a network error.
        conn = cursor._sock_mgr.conn
        conn.conn.close()

        # A getmore fails.
        with self.assertRaises(ConnectionFailure):
            cursor.to_list()
        self.assertTrue(conn.closed)

        wait_until(
            lambda: len(client._kill_cursors_queue) == 0,
            "waited for all killCursor requests to complete",
        )
        # The socket was closed and the semaphore was decremented.
        self.assertNotIn(conn, pool.conns)
        self.assertEqual(0, pool.requests)

    @client_context.require_sync
    def test_gevent_task(self):
        if not gevent_monkey_patched():
            raise SkipTest("Must be running monkey patched by gevent")
        from gevent import spawn

        def poller():
            while True:
                self.db.coll.insert_one({})

        task = spawn(poller)
        task.kill()
        self.assertTrue(task.dead)

    @client_context.require_sync
    def test_gevent_timeout(self):
        if not gevent_monkey_patched():
            raise SkipTest("Must be running monkey patched by gevent")
        from gevent import Timeout, spawn

        client = self.rs_or_single_client(maxPoolSize=1)
        coll = client.pymongo_test.coll
        coll.insert_one({})

        def contentious_task():
            # The 10 second timeout causes this test to fail without blocking
            # forever if a bug like PYTHON-2334 is reintroduced.
            with Timeout(10):
                coll.find_one({"$where": delay(1)})

        def timeout_task():
            with Timeout(0.5):
                try:
                    coll.find_one({})
                except Timeout:
                    pass

        ct = spawn(contentious_task)
        tt = spawn(timeout_task)
        tt.join(15)
        ct.join(15)
        self.assertTrue(tt.dead)
        self.assertTrue(ct.dead)
        self.assertIsNone(tt.get())
        self.assertIsNone(ct.get())

    @client_context.require_sync
    def test_gevent_timeout_when_creating_connection(self):
        if not gevent_monkey_patched():
            raise SkipTest("Must be running monkey patched by gevent")
        from gevent import Timeout, spawn

        client = self.rs_or_single_client()
        self.addCleanup(client.close)
        coll = client.pymongo_test.coll
        pool = get_pool(client)  # type:ignore

        # Patch the pool to delay the connect method.
        def delayed_connect(*args, **kwargs):
            time.sleep(3)
            return pool.__class__.connect(pool, *args, **kwargs)

        pool.connect = delayed_connect

        def timeout_task():
            with Timeout(1):
                try:
                    coll.find_one({})
                    return False
                except Timeout:
                    return True

        tt = spawn(timeout_task)
        tt.join(10)

        # Assert that we got our active_sockets count back
        self.assertEqual(pool.active_sockets, 0)
        # Assert the greenlet is dead
        self.assertTrue(tt.dead)
        # Assert that the Timeout was raised all the way to the try
        self.assertTrue(tt.get())
        # Unpatch the instance.
        del pool.connect

    @client_context.require_sync
    def test_gevent_kill_churn_deadlock(self):
        """A greenlet killed mid-operation must not leave the pool deadlocked (PYTHON-6074)."""
        if not gevent_monkey_patched():
            raise SkipTest("Must be running monkey patched by gevent")
        import random

        import gevent
        import gevent.thread as _gthread
        from gevent import Timeout, spawn

        # AMPLIFY_RACE=1 widens the kill windows below; keep AMPLIFY_SECONDS
        # small or ops starve.
        amplify_seconds = 0.0
        if os.environ.get("AMPLIFY_RACE", "0") == "1":
            amplify_seconds = float(os.environ.get("AMPLIFY_SECONDS", "0.002"))

            _orig_thread_sleep = _gthread.sleep

            def _amplified_sleep(*args):
                if not args:  # bare sleep(): checkin courtesy yield
                    _orig_thread_sleep(amplify_seconds)
                else:  # timed sleeps pass through
                    _orig_thread_sleep(*args)

            _gthread.sleep = _amplified_sleep
            self.addCleanup(setattr, _gthread, "sleep", _orig_thread_sleep)

        client = self.rs_or_single_client(maxPoolSize=2)
        coll = client.pymongo_test.coll
        coll.insert_one({})

        pool = get_pool(client)  # type:ignore
        # Widen the post-gate checkout windows (PYTHON-6136).
        if amplify_seconds:

            class _AmplifiedCondition:
                def __init__(self, cond, seconds):
                    self._cond = cond
                    self._seconds = seconds

                def __enter__(self):
                    self._cond.__enter__()
                    return self

                def __exit__(self, *args):
                    self._cond.__exit__(*args)
                    time.sleep(self._seconds)

                def __getattr__(self, name):
                    return getattr(self._cond, name)

            pool.size_cond = _AmplifiedCondition(pool.size_cond, amplify_seconds)
            pool._max_connecting_cond = _AmplifiedCondition(
                pool._max_connecting_cond, amplify_seconds
            )

        op_count = [0]
        running = [True]
        workers: list = []

        def worker():
            while running[0]:
                try:
                    coll.find_one({})
                    op_count[0] += 1
                    time.sleep(0.001)
                except Exception:
                    return

        # Scale the kill cadence or ops starve.
        reaper_interval = max(0.003, amplify_seconds * 8)

        def reaper():
            while running[0]:
                time.sleep(reaper_interval)
                if not workers:
                    continue
                idx = random.randrange(len(workers))
                try:
                    workers[idx].kill(block=False)
                except Exception:
                    pass
                workers[idx] = spawn(worker)

        workers[:] = [spawn(worker) for _ in range(8)]
        reaper_gr = spawn(reaper)
        try:
            # Watchdog: fail (never hang) if no op completes for 8s while
            # workers are alive. Without the fix the op counter freezes
            # permanently once the size gate saturates; with the fix, ops keep
            # flowing and the loop simply runs out the deadline.
            last = op_count[0]
            stale = 0.0
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline:
                time.sleep(2)
                if op_count[0] == last:
                    stale += 2
                    if stale >= 8:
                        self.fail(
                            "Deadlock detected (PYTHON-6074): no ops completed "
                            f"for {stale:.0f}s, op_count={op_count[0]}"
                        )
                else:
                    stale = 0.0
                    last = op_count[0]
            # Direct liveness probe that does not depend on *when* the leak
            # landed: on the fixed driver ops keep flowing, so this completes
            # well within the timeout; on the unfixed driver a saturated size
            # gate makes it block, the timeout fires and the test fails.
            try:
                with Timeout(3):
                    coll.find_one({})
            except Timeout:
                self.fail("Pool gate saturated (PYTHON-6074)")
            self.assertGreater(op_count[0], 0)
        finally:
            running[0] = False
            gevent.killall(workers, block=False)
            try:
                reaper_gr.kill(block=False)
            except Exception:
                pass
            # Close the client but don't hang if the pool deadlocked: without
            # the PYTHON-6074 fix the pool's size gate is saturated and close()
            # can block forever, so bound it and let the watchdog's self.fail()
            # propagate.
            try:
                with Timeout(5):
                    client.close()
            except Timeout:
                pass
        # Post-settle: the counters must have fully drained. Note close()
        # does not zero operation_count (only a fork does), so a leaked
        # increment survives and is caught here.
        time.sleep(1.0)
        self.assertEqual(pool.requests, 0)
        self.assertEqual(pool._pending, 0)
        self.assertEqual(pool.active_sockets, 0)
        self.assertEqual(pool.operation_count, 0)


class TestClientLazyConnect(IntegrationTest):
    """Test concurrent operations on a lazily-connecting MongoClient."""

    def _get_client(self):
        return self.rs_or_single_client(connect=False)

    @client_context.require_sync
    def test_insert_one(self):
        def reset(collection):
            collection.drop()

        def insert_one(collection, _):
            collection.insert_one({})

        def test(collection):
            self.assertEqual(NTHREADS, collection.count_documents({}))

        lazy_client_trial(reset, insert_one, test, self._get_client)

    @client_context.require_sync
    def test_update_one(self):
        def reset(collection):
            collection.drop()
            collection.insert_one({"i": 0})

        # Update doc 10 times.
        def update_one(collection, _):
            collection.update_one({}, {"$inc": {"i": 1}})

        def test(collection):
            self.assertEqual(NTHREADS, collection.find_one()["i"])

        lazy_client_trial(reset, update_one, test, self._get_client)

    @client_context.require_sync
    def test_delete_one(self):
        def reset(collection):
            collection.drop()
            collection.insert_many([{"i": i} for i in range(NTHREADS)])

        def delete_one(collection, i):
            collection.delete_one({"i": i})

        def test(collection):
            self.assertEqual(0, collection.count_documents({}))

        lazy_client_trial(reset, delete_one, test, self._get_client)

    @client_context.require_sync
    def test_find_one(self):
        results: list = []

        def reset(collection):
            collection.drop()
            collection.insert_one({})
            results[:] = []

        def find_one(collection, _):
            results.append(collection.find_one())

        def test(collection):
            self.assertEqual(NTHREADS, len(results))

        lazy_client_trial(reset, find_one, test, self._get_client)


class TestMongoClientFailover(MockClientTest):
    def test_discover_primary(self):
        c = MockClient.get_mock_client(
            standalones=[],
            members=["a:1", "b:2", "c:3"],
            mongoses=[],
            host="b:2",  # Pass a secondary.
            replicaSet="rs",
            heartbeatFrequencyMS=500,
        )
        self.addCleanup(c.close)

        wait_until(lambda: len(c.nodes) == 3, "connect")

        self.assertEqual(c.address, ("a", 1))
        # Fail over.
        c.kill_host("a:1")
        c.mock_primary = "b:2"

        def predicate():
            return (c.address) == ("b", 2)

        wait_until(predicate, "wait for server address to be updated")
        # a:1 not longer in nodes.
        self.assertLess(len(c.nodes), 3)

    def test_reconnect(self):
        # Verify the node list isn't forgotten during a network failure.
        c = MockClient.get_mock_client(
            standalones=[],
            members=["a:1", "b:2", "c:3"],
            mongoses=[],
            host="b:2",  # Pass a secondary.
            replicaSet="rs",
            retryReads=False,
            serverSelectionTimeoutMS=1000,
        )
        self.addCleanup(c.close)

        wait_until(lambda: len(c.nodes) == 3, "connect")

        # Total failure.
        c.kill_host("a:1")
        c.kill_host("b:2")
        c.kill_host("c:3")

        # MongoClient discovers it's alone. The first attempt raises either
        # ServerSelectionTimeoutError or AutoReconnect (from
        # MockPool.get_socket).
        with self.assertRaises(AutoReconnect):
            c.db.collection.find_one()

        # But it can reconnect.
        c.revive_host("a:1")
        (c._get_topology()).select_servers(
            writable_server_selector, _Op.TEST, server_selection_timeout=10
        )
        self.assertEqual(c.address, ("a", 1))

    def _test_network_error(self, operation_callback):
        # Verify only the disconnected server is reset by a network failure.

        # Disable background refresh.
        with client_knobs(heartbeat_frequency=999999):
            c = MockClient(
                standalones=[],
                members=["a:1", "b:2"],
                mongoses=[],
                host="a:1",
                replicaSet="rs",
                connect=False,
                retryReads=False,
                serverSelectionTimeoutMS=1000,
            )

            self.addCleanup(c.close)

            # Set host-specific information so we can test whether it is reset.
            c.set_wire_version_range("a:1", 2, MIN_SUPPORTED_WIRE_VERSION)
            c.set_wire_version_range("b:2", 2, MIN_SUPPORTED_WIRE_VERSION + 1)
            (c._get_topology()).select_servers(writable_server_selector, _Op.TEST)
            wait_until(lambda: len(c.nodes) == 2, "connect")

            c.kill_host("a:1")

            # MongoClient is disconnected from the primary. This raises either
            # ServerSelectionTimeoutError or AutoReconnect (from
            # MockPool.get_socket).
            with self.assertRaises(AutoReconnect):
                operation_callback(c)

            # The primary's description is reset.
            server_a = (c._get_topology()).get_server_by_address(("a", 1))
            sd_a = server_a.description
            self.assertEqual(SERVER_TYPE.Unknown, sd_a.server_type)
            self.assertEqual(0, sd_a.min_wire_version)
            self.assertEqual(0, sd_a.max_wire_version)

            # ...but not the secondary's.
            server_b = (c._get_topology()).get_server_by_address(("b", 2))
            sd_b = server_b.description
            self.assertEqual(SERVER_TYPE.RSSecondary, sd_b.server_type)
            self.assertEqual(2, sd_b.min_wire_version)
            self.assertEqual(MIN_SUPPORTED_WIRE_VERSION + 1, sd_b.max_wire_version)

    def test_network_error_on_query(self):
        def callback(client):
            return client.db.collection.find_one()

        self._test_network_error(callback)

    def test_network_error_on_insert(self):
        def callback(client):
            return client.db.collection.insert_one({})

        self._test_network_error(callback)

    def test_network_error_on_update(self):
        def callback(client):
            return client.db.collection.update_one({}, {"$unset": "x"})

        self._test_network_error(callback)

    def test_network_error_on_replace(self):
        def callback(client):
            return client.db.collection.replace_one({}, {})

        self._test_network_error(callback)

    def test_network_error_on_delete(self):
        def callback(client):
            return client.db.collection.delete_many({})

        self._test_network_error(callback)


class TestClientPool(MockClientTest):
    @client_context.require_connection
    def test_rs_client_does_not_maintain_pool_to_arbiters(self):
        listener = CMAPListener()
        c = MockClient.get_mock_client(
            standalones=[],
            members=["a:1", "b:2", "c:3", "d:4"],
            mongoses=[],
            arbiters=["c:3"],  # c:3 is an arbiter.
            down_hosts=["d:4"],  # d:4 is unreachable.
            host=["a:1", "b:2", "c:3", "d:4"],
            replicaSet="rs",
            minPoolSize=1,  # minPoolSize
            event_listeners=[listener],
        )
        self.addCleanup(c.close)

        wait_until(lambda: len(c.nodes) == 3, "connect")
        self.assertEqual(c.address, ("a", 1))
        self.assertEqual(c.arbiters, {("c", 3)})
        # Assert that we create 2 and only 2 pooled connections.
        listener.wait_for_event(monitoring.ConnectionReadyEvent, 2)
        self.assertEqual(listener.event_count(monitoring.ConnectionCreatedEvent), 2)
        # Assert that we do not create connections to arbiters.
        arbiter = c._topology.get_server_by_address(("c", 3))
        self.assertFalse(arbiter.pool.conns)
        # Assert that we do not create connections to unknown servers.
        arbiter = c._topology.get_server_by_address(("d", 4))
        self.assertFalse(arbiter.pool.conns)
        # Arbiter pool is not marked ready.
        self.assertEqual(listener.event_count(monitoring.PoolReadyEvent), 2)

    @client_context.require_connection
    def test_direct_client_maintains_pool_to_arbiter(self):
        listener = CMAPListener()
        c = MockClient.get_mock_client(
            standalones=[],
            members=["a:1", "b:2", "c:3"],
            mongoses=[],
            arbiters=["c:3"],  # c:3 is an arbiter.
            host="c:3",
            directConnection=True,
            minPoolSize=1,  # minPoolSize
            event_listeners=[listener],
        )
        self.addCleanup(c.close)

        wait_until(lambda: len(c.nodes) == 1, "connect")
        self.assertEqual(c.address, ("c", 3))
        # Wait for the pooled connection to be registered
        listener.wait_for_event(monitoring.ConnectionReadyEvent, 1)
        self.assertEqual(listener.event_count(monitoring.ConnectionCreatedEvent), 1)
        arbiter = c._topology.get_server_by_address(("c", 3))
        wait_until(lambda: len(arbiter.pool.conns) == 1, "create 1 pooled connection")
        # Arbiter pool is marked ready.
        self.assertEqual(listener.event_count(monitoring.PoolReadyEvent), 1)


if __name__ == "__main__":
    unittest.main()
