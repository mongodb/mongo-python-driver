# Copyright 2015-present MongoDB, Inc.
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

r"""Asynchronous Tests for the MongoDB Driver Performance Benchmarking Spec.

See https://github.com/mongodb/specifications/blob/master/source/benchmarking/benchmarking.md


To set up the benchmarks locally::

    python -m pip install simplejson
    git clone --depth 1 https://github.com/mongodb/specifications.git
    pushd specifications/source/benchmarking/data
    tar xf extended_bson.tgz
    tar xf parallel.tgz
    tar xf single_and_multi_document.tgz
    popd
    export TEST_PATH="specifications/source/benchmarking/data"
    export OUTPUT_FILE="results.json"

Then to run all benchmarks quickly::

    FASTBENCH=1 python test/performance/async_perf_test.py -v

To run individual benchmarks quickly::

    FASTBENCH=1 python test/performance/async_perf_test.py -v TestRunCommand \
        TestFindManyAndEmptyCursor
"""

from __future__ import annotations

import asyncio
import ctypes
import os
import sys
import time
import tracemalloc
import warnings
from typing import Any

import pytest

try:
    import simplejson as json
except ImportError:
    import json  # type: ignore[no-redef]

sys.path[0:0] = [""]

from bson import encode
from gridfs import AsyncGridFSBucket
from pymongo import (
    DeleteOne,
    InsertOne,
    ReplaceOne,
)
from test.asynchronous import (
    AsyncPyMongoTestCase,
    _CountingCommandListener,
    async_client_context,
    unittest,
)

pytestmark = pytest.mark.perf

# Spec says to use at least 1 minute cumulative execution time and up to 100 iterations or 5 minutes
# but that makes the benchmarks too slow.
# Instead, we use at least 30 seconds and at most 60 seconds.
# The four constants are environment-overridable (NUM_ITERATIONS,
# MIN_ITERATION_TIME, MAX_ITERATION_TIME, NUM_DOCS) so an Evergreen patch
# can run a quick approximation tier without FASTBENCH's 2-iteration floor.
NUM_ITERATIONS = int(os.getenv("NUM_ITERATIONS", "100"))
MIN_ITERATION_TIME = float(os.getenv("MIN_ITERATION_TIME", "30"))
MAX_ITERATION_TIME = float(os.getenv("MAX_ITERATION_TIME", "120"))
NUM_DOCS = int(os.getenv("NUM_DOCS", "10000"))
# When debugging or prototyping it's often useful to run the benchmarks locally, set FASTBENCH=1 to
# run quickly.
if bool(os.getenv("FASTBENCH")):
    NUM_ITERATIONS = 2
    MIN_ITERATION_TIME = 1
    MAX_ITERATION_TIME = 30
    NUM_DOCS = 1000

TEST_PATH = os.environ.get(
    "TEST_PATH", os.path.join(os.path.dirname(os.path.realpath(__file__)), os.path.join("data"))
)

OUTPUT_FILE = os.environ.get("OUTPUT_FILE")

result_data: list = []


def _resource_sample():
    """Sample this process's resource footprint (Linux /proc; None elsewhere).

    Socket count comes from counting /proc/self/fd links that point at
    sockets (connection-pool + monitor sockets); thread count from the
    task dirs (worker + monitor + tokio threads); RSS from the status
    file (VmHWM is the peak since the last reset — setUp resets it via
    clear_refs when the kernel allows, making each test's peak its own).
    """
    if not os.path.isdir("/proc/self"):
        return None
    mall = _mallinfo_mb() or (0.0, 0.0, 0.0)
    rss_mb = hwm_mb = None
    with open("/proc/self/status") as fid:
        for line in fid:
            key, _, value = line.partition(":")
            if key in ("VmRSS", "VmHWM"):
                mb = float(value.split()[0]) / 1000.0
                if key == "VmRSS":
                    rss_mb = mb
                else:
                    hwm_mb = mb
    sockets = 0
    for fd in os.listdir("/proc/self/fd"):
        try:
            if os.readlink(os.path.join("/proc/self/fd", fd)).startswith("socket:"):
                sockets += 1
        except OSError:
            continue
    # The thread-name histogram attributes the thread count: tokio names
    # its workers and blocking-pool threads ("tokio-runtime-worker"),
    # Python's asyncio executor names its threads, so growth by role is
    # visible (e.g. the 80-task row's extra threads).
    thread_names: dict = {}
    for tid in os.listdir("/proc/self/task"):
        try:
            with open(f"/proc/self/task/{tid}/comm") as fid:
                name = fid.read().strip()
        except OSError:
            name = "?"
        thread_names[name] = thread_names.get(name, 0) + 1
    return {
        "rss_mb": rss_mb,
        "peak_rss_mb": hwm_mb,
        "thread_count": len(os.listdir("/proc/self/task")),
        "socket_count": sockets,
        "native_arena_mb": mall[0],
        "native_in_use_mb": mall[1],
        "native_mmap_mb": mall[2],
        "thread_names": ",".join(f"{k}x{v}" for k, v in sorted(thread_names.items())),
    }


def _reset_rss_peak():
    """Reset the process's peak-RSS high-water mark (Linux only)."""
    try:
        with open("/proc/self/clear_refs", "w") as fid:
            fid.write("5")
    except OSError:
        pass


_libc = None


def _mallinfo_mb():
    """Read glibc's allocation stats in MB: (arena total, in-use, mmapped)."""
    global _libc
    try:
        if _libc is None:
            _libc = ctypes.CDLL("libc.so.6")

            class _Mallinfo2(ctypes.Structure):
                _fields_ = [
                    (name, ctypes.c_size_t)
                    for name in (
                        "arena",
                        "ordblks",
                        "smblks",
                        "hblks",
                        "hblkhd",
                        "usmblks",
                        "fsmblks",
                        "uordblks",
                        "fordblks",
                        "keepcost",
                    )
                ]

            _libc.mallinfo2.restype = _Mallinfo2
        info = _libc.mallinfo2()
        return info.arena / 1000000.0, info.uordblks / 1000000.0, info.hblkhd / 1000000.0
    except OSError:
        return None


def _malloc_trim():
    """Release the allocator's free pages; return the RSS drop in MB."""
    try:
        before = _resource_sample()["rss_mb"]
        freed = ctypes.CDLL("libc.so.6").malloc_trim(0)
        after = _resource_sample()["rss_mb"]
        return (before - after) if freed else 0.0
    except (OSError, KeyError, TypeError):
        return 0.0


def _resource_metrics(start, end, trim_drop_mb=0.0, trace_peak_mb=0.0):
    """Return the resource metric entries for one benchmark run."""
    metrics = []
    for name, unit in (
        ("peak_rss_mb", "megabytes"),
        ("rss_mb", "megabytes"),
        ("thread_count", "threads"),
        ("socket_count", "sockets"),
        ("native_arena_mb", "megabytes"),
        ("native_in_use_mb", "megabytes"),
        ("native_mmap_mb", "megabytes"),
        ("rss_trim_drop_mb", "megabytes"),
        ("tracemalloc_peak_mb", "megabytes"),
        ("thread_names", "threads"),
    ):
        value = end.get(name) if end else None
        if name == "rss_trim_drop_mb":
            value = trim_drop_mb
        elif name == "tracemalloc_peak_mb":
            value = trace_peak_mb
        metrics.append(
            {
                "name": name,
                "type": "GAUGE",
                "value": value,
                "metadata": {"measurement_unit": unit},
            }
        )
    for name, unit in ("thread_count_start", "threads"), ("socket_count_start", "sockets"):
        value = start.get(name.removesuffix("_start")) if start else None
        metrics.append(
            {
                "name": name,
                "type": "GAUGE",
                "value": value,
                "metadata": {"measurement_unit": unit},
            }
        )
    return metrics


def tearDownModule():
    output = json.dumps(result_data, indent=4)
    if OUTPUT_FILE:
        with open(OUTPUT_FILE, "w") as opf:
            opf.write(output)
    else:
        print(output)


class Timer:
    def __enter__(self):
        self.start = time.monotonic()
        return self

    def __exit__(self, *args):
        self.end = time.monotonic()
        self.interval = self.end - self.start


async def concurrent(n_tasks, func):
    tasks = [func() for _ in range(n_tasks)]
    await asyncio.gather(*tasks)


class PerformanceTest:
    dataset: str
    data_size: int
    fail: Any
    n_tasks: int = 1
    did_init: bool = False

    async def asyncSetUp(self):
        await async_client_context.init()
        self.setup_time = time.monotonic()
        self.resources_start = _resource_sample()
        self.events_start = (
            _CountingCommandListener.started,
            _CountingCommandListener.succeeded,
            _CountingCommandListener.failed,
        )
        _reset_rss_peak()
        if os.environ.get("TRACEMALLOC") == "1":
            tracemalloc.start()

    async def asyncTearDown(self):
        resources_end = _resource_sample()
        trace_peak_mb = (
            tracemalloc.get_traced_memory()[1] / 1000000.0 if tracemalloc.is_tracing() else 0.0
        )
        if tracemalloc.is_tracing():
            tracemalloc.stop()
        trim_drop_mb = _malloc_trim()
        duration = time.monotonic() - self.setup_time
        # Remove "Test" so that TestFlatEncoding is reported as "FlatEncoding".
        name = self.__class__.__name__[4:]
        median = self.percentile(50)
        megabytes_per_sec = (self.data_size * self.n_tasks) / median / 1000000
        thread_note = (
            f", threads={resources_end['thread_count']} [{resources_end['thread_names']}]"
            if resources_end
            else ""
        )
        events_started = _CountingCommandListener.started - self.events_start[0]
        events_succeeded = _CountingCommandListener.succeeded - self.events_start[1]
        events_failed = _CountingCommandListener.failed - self.events_start[2]
        events_note = f", events=+{events_started}/+{events_succeeded} failed=+{events_failed}"
        print(
            f"Completed {self.__class__.__name__} {megabytes_per_sec:.3f} MB/s, "
            f"MEDIAN={self.percentile(50):.3f}s, total time={duration:.3f}s, "
            f"iterations={len(self.results)}{thread_note}{events_note}"
        )
        record_metrics = [
            {
                "name": "megabytes_per_sec",
                "type": "MEDIAN",
                "value": megabytes_per_sec,
                "metadata": {
                    "improvement_direction": "up",
                    "measurement_unit": "megabytes_per_second",
                },
            },
        ]
        record_metrics.extend(
            _resource_metrics(self.resources_start, resources_end, trim_drop_mb, trace_peak_mb)
        )
        result_data.append(
            {
                "info": {
                    "test_name": name,
                    "args": {
                        "tasks": self.n_tasks,
                    },
                },
                "metrics": record_metrics,
            }
        )

    async def before(self):
        pass

    async def do_task(self):
        raise NotImplementedError

    async def after(self):
        pass

    def percentile(self, percentile):
        if hasattr(self, "results"):
            sorted_results = sorted(self.results)
            percentile_index = int(len(sorted_results) * percentile / 100) - 1
            return sorted_results[percentile_index]
        else:
            self.fail("Test execution failed")
            return None

    async def runTest(self):
        results = []
        start = time.monotonic()
        i = 0
        while True:
            i += 1
            await self.before()
            with Timer() as timer:
                if self.n_tasks == 1:
                    await self.do_task()
                else:
                    await concurrent(self.n_tasks, self.do_task)
            await self.after()
            results.append(timer.interval)
            # Return the allocator's freed pages between iterations so
            # the retained-free high-water does not ratchet across the
            # test's runs (the native arm's arenas held ~1.4GB of
            # freed-but-kept pages; malloc_trim released it all).
            _malloc_trim()
            duration = time.monotonic() - start
            if duration > MIN_ITERATION_TIME and i >= NUM_ITERATIONS:
                break
            if i >= NUM_ITERATIONS:
                break
            if duration > MAX_ITERATION_TIME:
                with warnings.catch_warnings():
                    warnings.simplefilter("default")
                    warnings.warn(
                        f"{self.__class__.__name__} timed out after {MAX_ITERATION_TIME}s, "
                        f"completed {i}/{NUM_ITERATIONS} iterations."
                    )

                break

        self.results = results


# SINGLE-DOC BENCHMARKS
class TestRunCommand(PerformanceTest, AsyncPyMongoTestCase):
    data_size = len(encode({"hello": True})) * NUM_DOCS

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.client = async_client_context.client
        await self.client.drop_database("perftest")

    async def do_task(self):
        command = self.client.perftest.command
        for _ in range(NUM_DOCS):
            await command("hello", True)


class TestRunCommand8Tasks(TestRunCommand):
    n_tasks = 8


class TestRunCommand80Tasks(TestRunCommand):
    n_tasks = 80


class TestRunCommandUnlimitedTasks(TestRunCommand):
    async def do_task(self):
        command = self.client.perftest.command
        await asyncio.gather(*[command("hello", True) for _ in range(NUM_DOCS)])


class TestDocument(PerformanceTest):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        # Location of test data.
        with open(  # noqa: ASYNC230
            os.path.join(TEST_PATH, os.path.join("single_and_multi_document", self.dataset))
        ) as data:
            self.document = json.loads(data.read())

        self.client = async_client_context.client
        await self.client.drop_database("perftest")

    async def asyncTearDown(self):
        await super().asyncTearDown()
        await self.client.drop_database("perftest")

    async def before(self):
        self.corpus = await self.client.perftest.create_collection("corpus")

    async def after(self):
        await self.client.perftest.drop_collection("corpus")


class FindTest(TestDocument):
    dataset = "tweet.json"

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.data_size = len(encode(self.document)) * NUM_DOCS
        documents = [self.document.copy() for _ in range(NUM_DOCS)]
        self.corpus = self.client.perftest.corpus
        result = await self.corpus.insert_many(documents)
        self.inserted_ids = result.inserted_ids

    async def before(self):
        pass

    async def after(self):
        pass


class TestFindOneByID(FindTest, AsyncPyMongoTestCase):
    async def do_task(self):
        find_one = self.corpus.find_one
        for _id in self.inserted_ids:
            await find_one({"_id": _id})


class TestFindOneByID8Tasks(TestFindOneByID):
    n_tasks = 8


class TestFindOneByID80Tasks(TestFindOneByID):
    n_tasks = 80


class TestFindOneByIDUnlimitedTasks(TestFindOneByID):
    async def do_task(self):
        find_one = self.corpus.find_one
        await asyncio.gather(*[find_one({"_id": _id}) for _id in self.inserted_ids])


class SmallDocInsertTest(TestDocument):
    dataset = "small_doc.json"

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.data_size = len(encode(self.document)) * NUM_DOCS
        self.documents = [self.document.copy() for _ in range(NUM_DOCS)]


class SmallDocMixedTest(TestDocument):
    dataset = "small_doc.json"

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.data_size = len(encode(self.document)) * NUM_DOCS * 2
        self.documents = [self.document.copy() for _ in range(NUM_DOCS)]


class TestSmallDocInsertOne(SmallDocInsertTest, AsyncPyMongoTestCase):
    async def do_task(self):
        insert_one = self.corpus.insert_one
        for doc in self.documents:
            await insert_one(doc)


class TestSmallDocInsertOneUnlimitedTasks(SmallDocInsertTest, AsyncPyMongoTestCase):
    async def do_task(self):
        insert_one = self.corpus.insert_one
        await asyncio.gather(*[insert_one(doc) for doc in self.documents])


class LargeDocInsertTest(TestDocument):
    dataset = "large_doc.json"

    async def asyncSetUp(self):
        await super().asyncSetUp()
        n_docs = 10
        self.data_size = len(encode(self.document)) * n_docs
        self.documents = [self.document.copy() for _ in range(n_docs)]


class TestLargeDocInsertOne(LargeDocInsertTest, AsyncPyMongoTestCase):
    async def do_task(self):
        insert_one = self.corpus.insert_one
        for doc in self.documents:
            await insert_one(doc)


class TestLargeDocInsertOneUnlimitedTasks(LargeDocInsertTest, AsyncPyMongoTestCase):
    async def do_task(self):
        insert_one = self.corpus.insert_one
        await asyncio.gather(*[insert_one(doc) for doc in self.documents])


# MULTI-DOC BENCHMARKS
class TestFindManyAndEmptyCursor(FindTest, AsyncPyMongoTestCase):
    async def do_task(self):
        await self.corpus.find().to_list()


class TestFindManyAndEmptyCursor8Tasks(TestFindManyAndEmptyCursor):
    n_tasks = 8


class TestFindManyAndEmptyCursor80Tasks(TestFindManyAndEmptyCursor):
    n_tasks = 80


class TestSmallDocBulkInsert(SmallDocInsertTest, AsyncPyMongoTestCase):
    async def do_task(self):
        await self.corpus.insert_many(self.documents, ordered=True)


class TestSmallDocCollectionBulkInsert(SmallDocInsertTest, AsyncPyMongoTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.models = []
        for doc in self.documents:
            self.models.append(InsertOne(namespace="perftest.corpus", document=doc))

    async def do_task(self):
        await self.corpus.bulk_write(self.models, ordered=True)


class TestSmallDocClientBulkInsert(SmallDocInsertTest, AsyncPyMongoTestCase):
    @async_client_context.require_version_min(8, 0, 0, -24)
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.models = []
        for doc in self.documents:
            self.models.append(InsertOne(namespace="perftest.corpus", document=doc))

    @async_client_context.require_version_min(8, 0, 0, -24)
    async def do_task(self):
        await self.client.bulk_write(self.models, ordered=True)


class TestSmallDocBulkMixedOps(SmallDocMixedTest, AsyncPyMongoTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.models: list[InsertOne | ReplaceOne | DeleteOne] = []
        for doc in self.documents:
            self.models.append(InsertOne(document=doc))
            self.models.append(ReplaceOne(filter={}, replacement=doc.copy(), upsert=True))
            self.models.append(DeleteOne(filter={}))

    async def do_task(self):
        await self.corpus.bulk_write(self.models, ordered=True)


class TestSmallDocClientBulkMixedOps(SmallDocMixedTest, AsyncPyMongoTestCase):
    @async_client_context.require_version_min(8, 0, 0, -24)
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.models: list[InsertOne | ReplaceOne | DeleteOne] = []
        for doc in self.documents:
            self.models.append(InsertOne(namespace="perftest.corpus", document=doc))
            self.models.append(
                ReplaceOne(
                    namespace="perftest.corpus", filter={}, replacement=doc.copy(), upsert=True
                )
            )
            self.models.append(DeleteOne(namespace="perftest.corpus", filter={}))

    @async_client_context.require_version_min(8, 0, 0, -24)
    async def do_task(self):
        await self.client.bulk_write(self.models, ordered=True)


class TestLargeDocBulkInsert(LargeDocInsertTest, AsyncPyMongoTestCase):
    async def do_task(self):
        await self.corpus.insert_many(self.documents, ordered=True)


class TestLargeDocCollectionBulkInsert(LargeDocInsertTest, AsyncPyMongoTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.models = []
        for doc in self.documents:
            self.models.append(InsertOne(namespace="perftest.corpus", document=doc))

    async def do_task(self):
        await self.corpus.bulk_write(self.models, ordered=True)


class TestLargeDocClientBulkInsert(LargeDocInsertTest, AsyncPyMongoTestCase):
    @async_client_context.require_version_min(8, 0, 0, -24)
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.models = []
        for doc in self.documents:
            self.models.append(InsertOne(namespace="perftest.corpus", document=doc))

    @async_client_context.require_version_min(8, 0, 0, -24)
    async def do_task(self):
        await self.client.bulk_write(self.models, ordered=True)


class GridFsTest(PerformanceTest):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.client = async_client_context.client
        await self.client.drop_database("perftest")

        gridfs_path = os.path.join(
            TEST_PATH, os.path.join("single_and_multi_document", "gridfs_large.bin")
        )
        with open(gridfs_path, "rb") as data:  # noqa: ASYNC230
            self.document = data.read()
        self.data_size = len(self.document)
        self.bucket = AsyncGridFSBucket(self.client.perftest)

    async def asyncTearDown(self):
        await super().asyncTearDown()
        await self.client.drop_database("perftest")


class TestGridFsUpload(GridFsTest, AsyncPyMongoTestCase):
    async def before(self):
        # Create the bucket.
        await self.bucket.upload_from_stream("init", b"x")

    async def do_task(self):
        await self.bucket.upload_from_stream("gridfstest", self.document)


class TestGridFsDownload(GridFsTest, AsyncPyMongoTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.uploaded_id = await self.bucket.upload_from_stream("gridfstest", self.document)

    async def do_task(self):
        await (await self.bucket.open_download_stream(self.uploaded_id)).read()


if __name__ == "__main__":
    unittest.main()
