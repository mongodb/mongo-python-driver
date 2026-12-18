# Copyright 2017 MongoDB, Inc.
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

"""Watch changes on a collection, a database, or the entire cluster."""

from __future__ import annotations

from typing import TYPE_CHECKING

from bson import _bson_to_dict
from pymongo import _csot
from pymongo.asynchronous.aggregation import (
    _CollectionAggregationCommand,
    _DatabaseAggregationCommand,
)
from pymongo.asynchronous.command_cursor import AsyncCommandCursor
from pymongo.change_stream_shared import (
    _AgnosticChangeStream,
    _AgnosticClusterChangeStream,
    _AgnosticCollectionChangeStream,
    _AgnosticDatabaseChangeStream,
    _resumable,
)
from pymongo.errors import (
    InvalidOperation,
    PyMongoError,
)
from pymongo.operations import _Op
from pymongo.typings import _DocumentType

_IS_SYNC = False

if TYPE_CHECKING:
    from types import TracebackType

    from pymongo.asynchronous.client_session import AsyncClientSession
    from pymongo.asynchronous.collection import AsyncCollection
    from pymongo.asynchronous.database import AsyncDatabase
    from pymongo.asynchronous.mongo_client import AsyncMongoClient  # noqa: F401


class AsyncChangeStream(_AgnosticChangeStream[_DocumentType, "AsyncMongoClient[_DocumentType]"]):
    """The internal abstract base class for change stream cursors.

    Should not be called directly by application developers. Use
    :meth:`pymongo.asynchronous.collection.AsyncCollection.watch`,
    :meth:`pymongo.asynchronous.database.AsyncDatabase.watch`, or
    :meth:`pymongo.asynchronous.mongo_client.AsyncMongoClient.watch` instead.

    .. versionadded:: 3.6
    .. seealso:: The MongoDB documentation on `changeStreams <https://mongodb.com/docs/manual/changeStreams/>`_.
    """

    _session: AsyncClientSession | None

    async def _initialize_cursor(self) -> None:
        # Initialize cursor.
        self._cursor = await self._create_cursor()

    async def _run_aggregation_cmd(self, session: AsyncClientSession | None) -> AsyncCommandCursor:  # type: ignore[type-arg]
        """Run the full aggregation pipeline for this AsyncChangeStream.

        Return the corresponding AsyncCommandCursor.
        """
        cmd = self._aggregation_command_class(
            self._target,
            AsyncCommandCursor,
            self._aggregation_pipeline(),
            self._command_options(),
            result_processor=self._process_result,
            comment=self._comment,
        )
        return await self._client._retryable_read(
            cmd.get_cursor,
            self._target._read_preference_for(session),
            session,
            operation=_Op.AGGREGATE,
        )

    async def _create_cursor(self) -> AsyncCommandCursor:  # type: ignore[type-arg]
        async with self._client._tmp_session(self._session) as s:
            return await self._run_aggregation_cmd(session=s)

    async def _resume(self) -> None:
        """Reestablish this change stream after a resumable error."""
        try:
            await self._cursor.close()
        except PyMongoError:
            pass
        self._cursor = await self._create_cursor()

    async def close(self) -> None:
        """Close this AsyncChangeStream."""
        self._closed = True
        await self._cursor.close()

    def __aiter__(self) -> AsyncChangeStream[_DocumentType]:
        """Iterate over this change stream."""
        return self

    @_csot.apply
    async def next(self) -> _DocumentType:
        """Advance the cursor.

        This method blocks until the next change document is returned or an
        unrecoverable error is raised. This method is used when iterating over
        all changes in the cursor. For example::

            try:
                resume_token = None
                pipeline = [{"$match": {"operationType": "insert"}}]
                async with await db.collection.watch(pipeline) as stream:
                    async for insert_change in stream:
                        print(insert_change)
                        resume_token = stream.resume_token
            except pymongo.errors.PyMongoError:
                # The AsyncChangeStream encountered an unrecoverable error or the
                # resume attempt failed to recreate the cursor.
                if resume_token is None:
                    # There is no usable resume token because there was a
                    # failure during AsyncChangeStream initialization.
                    logging.error("...")
                else:
                    # Use the interrupted AsyncChangeStream's resume token to create
                    # a new AsyncChangeStream. The new stream will continue from the
                    # last seen insert change without missing any events.
                    async with await db.collection.watch(
                        pipeline, resume_after=resume_token
                    ) as stream:
                        async for insert_change in stream:
                            print(insert_change)

        Raises :exc:`StopIteration` if this AsyncChangeStream is closed.
        """
        while self.alive:
            doc = await self.try_next()
            if doc is not None:
                return doc

        raise StopAsyncIteration

    __anext__ = next

    @_csot.apply
    async def try_next(self) -> _DocumentType | None:
        """Advance the cursor without blocking indefinitely.

        This method returns the next change document without waiting
        indefinitely for the next change. For example::

            async with await db.collection.watch() as stream:
                while stream.alive:
                    change = await stream.try_next()
                    # Note that the AsyncChangeStream's resume token may be updated
                    # even when no changes are returned.
                    print("Current resume token: %r" % (stream.resume_token,))
                    if change is not None:
                        print("Change document: %r" % (change,))
                        continue
                    # We end up here when there are no recent changes.
                    # Sleep for a while before trying again to avoid flooding
                    # the server with getMore requests when no changes are
                    # available.
                    asyncio.sleep(10)

        If no change document is cached locally then this method runs a single
        getMore command. If the getMore yields any documents, the next
        document is returned, otherwise, if the getMore returns no documents
        (because there have been no changes) then ``None`` is returned.

        :return: The next change document or ``None`` when no document is available
          after running a single getMore or when the cursor is closed.

        .. versionadded:: 3.8
        """
        if not self._closed and not self._cursor.alive:
            await self._resume()

        # Attempt to get the next change with at most one getMore and at most
        # one resume attempt.
        try:
            try:
                change = await self._cursor._try_next(True)
            except PyMongoError as exc:
                if not _resumable(exc):
                    raise
                await self._resume()
                change = await self._cursor._try_next(False)
        except PyMongoError as exc:
            # Close the stream after a fatal error.
            if not _resumable(exc) and not exc.timeout:
                await self.close()
            raise
        # Catch KeyboardInterrupt, CancelledError, etc. and cleanup.
        except BaseException:
            await self.close()
            raise

        # Check if the cursor was invalidated.
        if not self._cursor.alive:
            self._closed = True

        # If no changes are available.
        if change is None:
            # We have either iterated over all documents in the cursor,
            # OR the most-recently returned batch is empty. In either case,
            # update the cached resume token with the postBatchResumeToken if
            # one was returned. We also clear the startAtOperationTime.
            if self._cursor._post_batch_resume_token is not None:
                self._resume_token = self._cursor._post_batch_resume_token
                self._start_at_operation_time = None
            return change

        # Else, changes are available.
        try:
            resume_token = change["_id"]
        except KeyError:
            await self.close()
            raise InvalidOperation(
                "Cannot provide resume functionality when the resume token is missing."
            ) from None

        # If this is the last change document from the current batch, cache the
        # postBatchResumeToken.
        if not self._cursor._has_next() and self._cursor._post_batch_resume_token:
            resume_token = self._cursor._post_batch_resume_token

        # Hereafter, don't use startAfter; instead use resumeAfter.
        self._uses_start_after = False
        self._uses_resume_after = True

        # Cache the resume token and clear startAtOperationTime.
        self._resume_token = resume_token
        self._start_at_operation_time = None

        if self._decode_custom:
            return _bson_to_dict(change.raw, self._orig_codec_options)
        return change

    async def __aenter__(self) -> AsyncChangeStream[_DocumentType]:
        """Enter the context manager and return this change stream."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Exit the context manager and close this change stream."""
        await self.close()


class AsyncCollectionChangeStream(
    AsyncChangeStream[_DocumentType],
    _AgnosticCollectionChangeStream[_DocumentType, "AsyncMongoClient[_DocumentType]"],
):
    """A change stream that watches changes on a single collection.

    Should not be called directly by application developers. Use
    helper method :meth:`pymongo.asynchronous.collection.AsyncCollection.watch` instead.

    .. versionadded:: 3.7
    """

    _target: AsyncCollection[_DocumentType]

    @property
    def _aggregation_command_class(self) -> type[_CollectionAggregationCommand]:
        return _CollectionAggregationCommand


class AsyncDatabaseChangeStream(
    AsyncChangeStream[_DocumentType],
    _AgnosticDatabaseChangeStream[_DocumentType, "AsyncMongoClient[_DocumentType]"],
):
    """A change stream that watches changes on all collections in a database.

    Should not be called directly by application developers. Use
    helper method :meth:`pymongo.asynchronous.database.AsyncDatabase.watch` instead.

    .. versionadded:: 3.7
    """

    _target: AsyncDatabase[_DocumentType]

    @property
    def _aggregation_command_class(self) -> type[_DatabaseAggregationCommand]:
        return _DatabaseAggregationCommand


class AsyncClusterChangeStream(
    AsyncDatabaseChangeStream[_DocumentType],
    _AgnosticClusterChangeStream[_DocumentType, "AsyncMongoClient[_DocumentType]"],
):
    """A change stream that watches changes on all collections in the cluster.

    Should not be called directly by application developers. Use
    helper method :meth:`pymongo.asynchronous.mongo_client.AsyncMongoClient.watch` instead.

    .. versionadded:: 3.7
    """
