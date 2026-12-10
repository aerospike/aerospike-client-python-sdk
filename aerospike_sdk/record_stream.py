# Copyright 2025-2026 Aerospike, Inc.
#
# Portions may be licensed to Aerospike, Inc. under one or more contributor
# license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.

"""RecordStream — async iterable of RecordResult for batch and query operations."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, AsyncIterator, Awaitable, Callable, Sequence

from aerospike_native import Key, PartitionFilter, Record, _ready_step
from aerospike_native.exceptions import ResultCode

from aerospike_sdk.exceptions import (
    AerospikeError,
    RecordNotFoundError,
    _convert_pnc_exception,
    _result_code_to_exception,
)
from aerospike_sdk.record_result import RecordResult, _ok_result

if TYPE_CHECKING:  # Not unused — needed for forward-reference type annotations and Sphinx autodoc.
    from aerospike_sdk.error_strategy import ErrorHandler

from aerospike_sdk.loggers import SdkLoggers

log = logging.getLogger(SdkLoggers.RECORD_STREAM)

# Records taken from a PNC Recordset per await. The consumer works through a
# whole batch before the event loop gets another turn, so the size trades
# other tasks' latency against nothing much: throughput is flat from 16 up,
# while larger batches lengthen each hold on the loop.
_RECORDSET_BATCH = 16


class _SingleResultIter:
    """Lightweight async iterator that yields exactly one RecordResult."""

    __slots__ = ("_result",)

    def __init__(self, result: RecordResult) -> None:
        self._result: RecordResult | None = result

    def __aiter__(self) -> _SingleResultIter:
        return self

    async def __anext__(self) -> RecordResult:
        r = self._result
        if r is None:
            raise StopAsyncIteration
        self._result = None
        return r


class _ListRows:
    """Async iterator over rows already in a list.

    A class, not an async generator, for the same reason as
    :class:`_RecordsetRows`: each row comes back through a completed
    awaitable instead of a resumed generator frame.
    """

    __slots__ = ("_rows", "_next")

    def __init__(self, rows: Sequence[RecordResult]) -> None:
        self._rows = rows
        self._next = 0

    def __aiter__(self) -> _ListRows:
        return self

    def __anext__(self) -> Awaitable[RecordResult]:
        i = self._next
        rows = self._rows
        if i < len(rows):
            self._next = i + 1
            return _ready_step(rows[i])
        raise StopAsyncIteration

    def take_rest(self) -> list[RecordResult]:
        """Return the unread rows as a new list and mark them read."""
        i, rows = self._next, self._rows
        self._next = len(rows)
        return list(rows[i:]) if i else list(rows)

    def close(self) -> None:
        self._next = len(self._rows)


class _RecordsetRows:
    """Async iterator turning a PNC ``Recordset``'s records into OK rows.

    A class, not an async generator: a row already in hand is returned
    through a completed awaitable, which costs far less per row than
    resuming a generator frame. Only a refill runs a coroutine.
    """

    __slots__ = ("_recordset", "_pending", "_refilling", "_closed")

    def __init__(self, recordset: Any) -> None:
        self._recordset = recordset
        self._pending: Any = iter(())
        self._refilling = False
        self._closed = False

    def __aiter__(self) -> _RecordsetRows:
        return self

    def __anext__(self) -> Awaitable[RecordResult]:
        for record in self._pending:
            return _ready_step(_ok_result(record))
        if self._refilling:
            # A second consumer's refill would replace the first one's batch
            # and drop its unread rows.
            raise RuntimeError("RecordStream is already being iterated by another task")
        return self._refill()

    async def _refill(self) -> RecordResult:
        if self._closed:
            raise StopAsyncIteration
        recordset = self._recordset
        self._refilling = True
        try:
            batch = await recordset._next_batch(_RECORDSET_BATCH)
        except Exception as e:
            recordset.close()
            raise _convert_pnc_exception(e) from e
        except BaseException:
            # Cancelled mid-wait: the consumer is gone, so stop the query.
            recordset.close()
            raise
        finally:
            self._refilling = False
        if not batch:
            recordset.close()
            raise StopAsyncIteration
        pending = iter(batch)
        row = _ok_result(next(pending))
        self._pending = pending
        return row

    def close(self) -> None:
        # Unread rows of the current batch are dropped too, so a loop that
        # holds this iterator ends at its next step.
        self._closed = True
        self._pending = iter(())
        self._recordset.close()

    def __del__(self) -> None:
        # Dropped without being drained or closed: release the query rather
        # than leave it running until the recordset itself is collected.
        try:
            self._recordset.close()
        except Exception:
            pass


class RecordStream:
    """Async iterator of :class:`~aerospike_sdk.record_result.RecordResult` rows.

    Produced by ``await session.query(...).execute()`` / ``.stream()`` and
    similar APIs — you receive a stream from an operation rather than
    constructing one. Prefer ``async for row in stream``, or helpers such as
    :meth:`collect` and :meth:`first`.

    Example::

        Typical consumption with ``async for``::

            stream = await session.query(key).bins(["name"]).execute()
            async for row in stream:
                if row.is_ok and row.record:
                    print(row.record.bins)

    See Also:
        :meth:`first_or_raise`: Assert a single OK row.
    """

    __slots__ = (
        "_source", "_closed", "_single_result",
        # Underlying closeable PNC producer (BatchRecordStream / Recordset)
        # when this stream is lazily fed from one; None for materialized
        # sources. close() forwards to it so resources release
        # deterministically instead of at garbage-collection time.
        "_closeable",
        # Chunked-iteration state (set lazily by _from_chunked_pnc_recordset).
        # Slots so set-after-init is allowed without per-instance dict.
        "_chunked", "_chunk_first", "_chunk_recordset",
        "_chunk_reexecute", "_chunk_limit", "_chunk_count", "_counter_ref",
    )

    def __init__(self, source: AsyncIterator[RecordResult]) -> None:
        self._source = source
        self._closed = False
        self._closeable: Any = None
        # Fast-path cache for single-result streams: avoids async
        # iteration overhead in first() / first_or_raise() / __anext__.
        self._single_result: RecordResult | None = None
        # Chunked fields lazily initialized: _from_chunked_pnc_recordset is the
        # only path that touches them. has_more_chunks() reads via getattr
        # so a freshly-constructed stream needs no extra writes here.
        self._chunked = False
        self._chunk_first = True

    # -- factory constructors ------------------------------------------------

    @classmethod
    def _from_list(cls, results: Sequence[RecordResult]) -> RecordStream:
        """Wrap an already-materialized list of results (internal plumbing)."""
        rows = _ListRows(results)
        inst = cls(rows)
        inst._closeable = rows
        return inst

    @classmethod
    def chain(cls, streams: Sequence[RecordStream]) -> RecordStream:
        """Yield all results from each stream in order.

        Example::
            combined = RecordStream.chain([stream_a, stream_b])
        """
        async def _iter() -> AsyncIterator[RecordResult]:
            for st in streams:
                async for r in st:
                    yield r
        return cls(_iter())

    @classmethod
    def _from_pnc_batch_stream(
        cls, pnc_stream: Any, on_error: ErrorHandler | None = None,
    ) -> RecordStream:
        """Lazy-feed adapter over a PNC ``BatchRecordStream`` (internal plumbing).

        The PNC stream yields ``(idx, BatchRecord)`` tuples in completion
        order (the node that responds first yields first), not input order.
        ``idx`` is the position of the originating op in the input ops list;
        it's mapped to :attr:`RecordResult.index` so positional consumers
        can still recover input order via ``stream.collect()`` followed by
        ``results.sort(key=lambda r: r.index)`` if needed.

        Per-key errors land on each ``BatchRecord.result_code`` and surface
        as :class:`RecordResult` with ``is_ok=False``. Cluster-level errors
        raise from ``__anext__`` and are converted to PSDK exceptions via
        :func:`_convert_pnc_exception`.

        Args:
            pnc_stream: PNC ``BatchRecordStream`` to drain.
            on_error: Optional ``(key, index, exception) -> None`` callback.
                When set, per-key failures are dispatched to the handler
                and excluded from the returned stream; cluster-level
                errors still raise from ``__anext__``.
        """
        async def _iter() -> AsyncIterator[RecordResult]:
            try:
                async for idx, br in pnc_stream:
                    rc = br.result_code
                    if rc is None:
                        rc = ResultCode.OK
                    # The message and trace share the subcode's per-row detail
                    # slot, so a row without a subcode has neither.
                    sub_code = br.sub_code
                    server_message = None if sub_code is None else br.server_message
                    exp_trace = None if sub_code is None else br.exp_trace
                    if on_error is not None and rc != ResultCode.OK:
                        on_error(br.key, idx, _result_code_to_exception(
                            rc, in_doubt=br.in_doubt, sub_code=sub_code,
                            server_message=server_message,
                            exp_trace=exp_trace))
                        continue
                    yield RecordResult(
                        key=br.key,
                        record=br.record,
                        result_code=rc,
                        in_doubt=br.in_doubt,
                        index=idx,
                        sub_code=sub_code,
                        server_message=server_message,
                        exp_trace=exp_trace,
                    )
            except Exception as e:
                raise _convert_pnc_exception(e) from e
            finally:
                # Release the receiver on exhaustion / early GeneratorExit
                # (e.g. the consumer breaks out of the loop and the generator
                # is collected) even if close() was never called explicitly.
                pnc_stream.close()

        inst = cls(_iter())
        inst._closeable = pnc_stream
        return inst

    @classmethod
    def _from_pnc_recordset(cls, recordset) -> RecordStream:
        """Wrap a PNC ``Recordset`` (async iterable of ``Record``) — internal plumbing.

        Each yielded ``Record`` is converted to a :class:`RecordResult` with
        ``result_code=OK`` and ``index=-1`` (queries have no positional index).

        Records are pulled in batches, which spares an await per record. PNC
        counts a whole batch as read the moment it hands it over, so this
        adapter is only for streams whose partition cursor is never read
        back; the chunked adapter, which resumes from that cursor, pulls one
        record at a time.
        """
        rows = _RecordsetRows(recordset)
        inst = cls(rows)
        inst._closeable = rows
        return inst

    @classmethod
    def _from_chunked_pnc_recordset(
        cls,
        recordset: Any,
        reexecute: Callable[[PartitionFilter], Awaitable[Any]],
        limit: int = 0,
    ) -> RecordStream:
        """Wrap a PNC ``Recordset`` for chunked iteration — internal plumbing.

        The stream yields records from the current chunk.  Call
        :meth:`has_more_chunks` to advance to the next server chunk.

        Args:
            recordset: The PNC ``Recordset`` from the first query call.
            reexecute: An async callable that accepts an updated
                ``PartitionFilter`` and returns a new ``Recordset``.
            limit: Optional overall record limit (0 = unlimited).
        """
        stream = cls._make_chunk_iter(recordset, limit, 0)
        stream._chunked = True
        stream._chunk_recordset = recordset
        stream._chunk_reexecute = reexecute
        stream._chunk_limit = limit
        return stream

    @classmethod
    def _make_chunk_iter(
        cls, recordset: Any, limit: int, already_counted: int,
    ) -> RecordStream:
        """Build a RecordStream that counts records against *limit*."""
        counter = [already_counted]

        async def _iter() -> AsyncIterator[RecordResult]:
            try:
                async for record in recordset:
                    if 0 < limit <= counter[0]:
                        break
                    counter[0] += 1
                    yield _ok_result(record)
            except Exception as e:
                raise _convert_pnc_exception(e) from e

        inst = cls(_iter())
        inst._chunk_count = already_counted
        inst._counter_ref = counter
        # No finally-close in _iter here: the chunked protocol reads
        # recordset.partition_filter() *after* this chunk exhausts to advance
        # the cursor, so the recordset must outlive iteration. Release is
        # handled by has_more_chunks (on advance) and close() (on abandon).
        inst._closeable = recordset
        return inst

    @classmethod
    def _from_single(cls, key: Key, record: Record | None) -> RecordStream:
        """Wrap a single-key result (internal plumbing)."""
        rc = ResultCode.OK if record is not None else ResultCode.KEY_NOT_FOUND_ERROR
        result = RecordResult(key=key, record=record, result_code=rc, index=0)
        # Skip the _SingleResultIter allocation; __anext__ short-circuits via
        # _single_result instead. Saves an iterator + frame per single-key op.
        inst = cls.__new__(cls)
        inst._source = None  # type: ignore[assignment]
        inst._closed = False
        inst._single_result = result
        inst._closeable = None
        inst._chunked = False
        inst._chunk_first = True
        return inst

    @classmethod
    def _from_error(
        cls,
        key: Key,
        result_code: ResultCode,
        in_doubt: bool = False,
        exception: AerospikeError | None = None,
    ) -> RecordStream:
        """Wrap a single-key error as a one-element stream (internal plumbing)."""
        return cls._from_list([RecordResult(
            key=key,
            record=None,
            result_code=result_code,
            in_doubt=in_doubt,
            index=0,
            exception=exception,
        )])

    # -- async iteration -----------------------------------------------------

    def __aiter__(self) -> AsyncIterator[RecordResult]:
        """Return the iterator ``async for`` steps through."""
        # A query's rows are stepped directly, which spares a call per row.
        # close() reaches that iterator too, so the loop still ends there.
        source = self._source
        if (type(source) is _RecordsetRows or type(source) is _ListRows) and not self._closed:
            return source
        return self

    def __anext__(self) -> Awaitable[RecordResult]:
        """Yield the next :class:`~aerospike_sdk.record_result.RecordResult`.

        Raises:
            StopAsyncIteration: When the stream is exhausted or :meth:`close` was
                called before more rows were read.
        """
        # Not a coroutine: handing back the source's own awaitable spares a
        # coroutine object and a frame for every row of a lazily fed stream.
        if self._closed or self._single_result is not None:
            return self._anext_settled()
        return self._source.__anext__()

    async def _anext_settled(self) -> RecordResult:
        """Resolve a step that needs no source: closed, or a single stashed row."""
        if self._closed:
            raise StopAsyncIteration
        # Single-result fast path: _from_single skips iterator allocation
        # and stashes the result in _single_result. Drain it here without
        # hitting an underlying iterator.
        r = self._single_result
        if r is not None:
            self._single_result = None
            self._closed = True
            return r
        raise StopAsyncIteration

    # -- chunked iteration ---------------------------------------------------

    async def has_more_chunks(self) -> bool:
        """Check whether more server-side chunks remain.

        On the first call this returns ``True`` so the caller enters the
        iteration loop for the already-loaded first chunk.  Subsequent calls
        inspect the server's ``PartitionFilter`` cursor: if more partitions
        remain, a new query round-trip is issued transparently and ``True``
        is returned.

        Returns ``False`` when:
        * the server cursor is done (all partitions scanned), or
        * the overall ``limit`` has been reached, or
        * the stream was not created with :meth:`_from_chunked_pnc_recordset`.

        Raises:
            AerospikeError: The cursor read or the next chunk's query failed.

        Example::

            stream = await session.query(SET).chunk_size(10).execute()
            chunk = 0
            while await stream.has_more_chunks():
                chunk += 1
                print(f"Chunk: {chunk}")
                async for rr in stream:
                    print(rr.record.bins)
        """
        if not self._chunked:
            if self._chunk_first:
                self._chunk_first = False
                return True
            return False

        if self._chunk_first:
            self._chunk_first = False
            return True

        if 0 < self._chunk_limit <= self._chunk_count:
            return False

        try:
            pf = await self._chunk_recordset.partition_filter()
            if pf is None or pf.done():
                return False

            counted_so_far = self._counter_ref[0]
            log.debug("fetching next chunk (counted=%d)", counted_so_far)
            if self._chunk_reexecute is None:
                return False
            recordset = await self._chunk_reexecute(pf)
        except Exception as e:
            raise _convert_pnc_exception(e) from e
        # The prior chunk's recordset is fully consumed and its cursor read;
        # release it now rather than at GC time before adopting the new one.
        prior = self._closeable
        if prior is not None and prior is not recordset:
            prior.close()
        self._chunk_recordset = recordset
        self._closeable = recordset
        self._chunk_count = counted_so_far

        new_stream = self._make_chunk_iter(
            recordset, self._chunk_limit, counted_so_far,
        )
        self._source = new_stream._source
        self._counter_ref = new_stream._counter_ref
        self._closed = False
        return True

    # -- convenience methods -------------------------------------------------

    async def pop(self) -> RecordResult | None:
        """Advance one row and return it (or ``None`` if empty), keeping the stream open.

        This is the non-closing counterpart of :meth:`first`: it consumes a
        single row and leaves the rest available for further iteration
        (``async for``, :meth:`collect`, or another :meth:`pop`). Per-record
        failures come back **as data** on the :class:`RecordResult`
        (``is_ok=False``); cluster-level errors raise from iteration.

        Returns:
            The next :class:`~aerospike_sdk.record_result.RecordResult`, or
            ``None`` when the stream is exhausted.

        Example::

            stream = await session.query(*users.ids(1, 2, 3)).execute()
            head = await stream.pop()          # first row; stream stays open
            rest = await stream.collect()      # the remaining rows

        See Also:
            :meth:`first`: Same, but closes the stream afterward (terminal).
            :meth:`pop_or_raise`: Raise instead of returning an error envelope.
        """
        # Fast path: skip async iteration for single-result streams.
        r = self._single_result
        if r is not None:
            self._single_result = None
            self._closed = True
            return r
        try:
            return await self.__anext__()
        except StopAsyncIteration:
            return None

    async def pop_or_raise(self) -> RecordResult:
        """Advance one row and require success, keeping the stream open.

        Non-closing counterpart of :meth:`first_or_raise`.

        Returns:
            The next OK :class:`~aerospike_sdk.record_result.RecordResult`.

        Raises:
            RecordNotFoundError: If the stream is exhausted (empty).
            AerospikeError: If the row is not OK (from :meth:`RecordResult.or_raise`).

        See Also:
            :meth:`first_or_raise`: Terminal variant that closes afterward.
        """
        result = await self.pop()
        if result is None:
            raise _empty_stream_error()
        return result.or_raise()

    async def first(self) -> RecordResult | None:
        """Return the first row (or ``None`` if empty), then close the stream.

        Terminal convenience for the common "I want a single record" case:
        it takes one row via :meth:`pop` and then :meth:`close`\\ s the stream,
        releasing the underlying producer. Per-record failures come back **as
        data** (``is_ok=False``); cluster-level errors raise.

        Use :meth:`pop` instead if you intend to keep iterating.

        Returns:
            The first :class:`~aerospike_sdk.record_result.RecordResult`, or
            ``None`` when the stream is empty.

        Example::

            row = await (await session.query(key).execute()).first()
            if row is None:
                ...

        See Also:
            :meth:`pop`: Non-closing counterpart.
            :meth:`first_or_raise`: Raise instead of returning an error envelope.
            :meth:`~aerospike_sdk.aio.operations.query.QueryBuilder.first`: Same terminal on the builder, one ``await``.
        """
        try:
            return await self.pop()
        finally:
            self.close()

    async def first_or_raise(self) -> RecordResult:
        """Return the first row, require success, then close the stream.

        Terminal counterpart of :meth:`pop_or_raise`.

        Returns:
            The first OK :class:`~aerospike_sdk.record_result.RecordResult`.

        Raises:
            RecordNotFoundError: If the stream yields no rows (empty).
            AerospikeError: If the first row is not OK (from :meth:`RecordResult.or_raise`).

        Example::

            rec = (await stream.first_or_raise()).record_or_raise()

        See Also:
            :meth:`pop_or_raise`: Non-closing counterpart.
            :meth:`~aerospike_sdk.aio.operations.query.QueryBuilder.first_or_raise`: Same terminal on the builder.
        """
        result = await self.first()
        if result is None:
            raise _empty_stream_error()
        return result.or_raise()

    async def first_udf_result(self) -> Any | None:
        """Scan forward for the first non-``None`` :attr:`~aerospike_sdk.record_result.RecordResult.udf_result`.

        Returns:
            The UDF return value, or ``None`` if no row carries a UDF result.

        Example::
            value = await stream.first_udf_result()

        See Also:
            :meth:`Session.execute_udf`: Produces streams with UDF results.
        """
        async for r in self:
            if r.udf_result is not None:
                return r.udf_result
        return None

    async def collect(self) -> list[RecordResult]:
        """Drain the stream into a list (order preserved).

        Returns:
            All remaining :class:`~aerospike_sdk.record_result.RecordResult`
            instances.

        Example::

            rows = await stream.collect()
            oks = [r for r in rows if r.is_ok]
        """
        source = self._source
        if type(source) is _ListRows:
            return [] if self._closed else source.take_rest()
        results: list[RecordResult] = []
        async for r in self:
            results.append(r)
        return results

    async def failures(self) -> list[RecordResult]:
        """Drain the stream and return rows where :attr:`~aerospike_sdk.record_result.RecordResult.is_ok` is false.

        Returns:
            Only error or non-OK rows.

        Note:
            Like :meth:`collect`, this consumes the entire stream.
        """
        return [r async for r in self if not r.is_ok]

    # -- async context manager -----------------------------------------------

    async def __aenter__(self) -> RecordStream:
        """Enter an ``async with`` block, returning the stream itself.

        Pairs with :meth:`__aexit__` so the stream is always :meth:`close`\\ d
        on block exit — the recommended way to consume a lazy stream::

            async with session.query(keys).stream() as stream:
                async for row in stream:
                    ...
            # close() runs here, even on early break or exception.
        """
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        """Close the stream on ``async with`` exit; never suppresses exceptions."""
        self.close()

    def close(self) -> None:
        """Stop iteration and release the underlying producer.

        Marks the stream closed so any further ``async for`` / :meth:`__anext__`
        ends immediately, and — for lazily-fed streams (a batch ``stream``
        or a query recordset) — forwards to the underlying producer's ``close()``
        so its receiver and any buffered-but-unconsumed results are released now,
        rather than at garbage-collection time.

        For a batch stream, in-flight per-node requests still complete in the
        background and release their connections as they finish; ``close()``
        reclaims the consumer side. For a query recordset, the server-side scan
        is torn down.

        Idempotent. Always call this when abandoning a lazy stream before it is
        fully drained; a fully-drained stream releases automatically.
        """
        self._closed = True
        closeable = self._closeable
        if closeable is not None:
            self._closeable = None
            # Defensive: a producer close() must never mask the caller's flow.
            try:
                closeable.close()
            except Exception:
                log.debug("underlying stream close() raised", exc_info=True)


def _empty_stream_error() -> RecordNotFoundError:
    """Build the error an ``*_or_raise`` terminal raises for an empty stream.

    An empty stream on a keyed read means the record is not there, so the
    failure wears the same type and code a missing key reports elsewhere
    instead of leaking the iterator protocol's stop signal.
    """
    return RecordNotFoundError(
        "RecordStream is empty", result_code=ResultCode.KEY_NOT_FOUND_ERROR,
    )
