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

"""RecordResult — per-record outcome for batch and query operations."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from aerospike_native import ExpressionTrace, Key, Record
from aerospike_native.exceptions import ResultCode

from aerospike_sdk.exceptions import _result_code_to_exception
from aerospike_sdk.hll_config import HllConfig
from aerospike_sdk.operation_result import OperationResult

if TYPE_CHECKING:  # Not unused — needed for forward-reference type annotations and Sphinx autodoc.
    from aerospike_native import BatchRecord
    from aerospike_sdk.exceptions import AerospikeError


@dataclass(frozen=True, slots=True, init=False)
class RecordResult:
    """One row from a batch, query stream, or single-key SDK call.

    Inspect :attr:`is_ok` and :attr:`result_code` for outcome; use
    :meth:`or_raise` or :meth:`record_or_raise` when failures should throw.
    Foreground UDF success values appear in :attr:`udf_result` when returned
    by the server.

    Attributes:
        key: Target :class:`~aerospike_sdk.Key` for this row.
        record: :class:`~aerospike_native.Record` payload, or ``None`` if not
            returned (errors, not found, or UDF error rows).
        result_code: The row's :class:`~aerospike_sdk.ResultCode`:
            the server's code, or a client code (such as ``CLIENT_ERROR``) for
            a row that failed before the server answered.
        in_doubt: ``True`` when a write may have completed despite an error.
        index: Zero-based position of the row's key in the request: ``0`` for
            a single-key operation, the input position for a batch. ``-1``
            for a dataset query or scan row, which has no input position.
        exception: Embedded :class:`~aerospike_sdk.exceptions.AerospikeError`
            when the client placed an error in-stream instead of raising.
        udf_result: Lua return value for successful foreground UDF calls.
        sub_code: Server error subcode for this row, or ``None``. Populated
            only for failed batch rows when the request asked for extended
            error detail (``error_detail_verbosity``) and the server supplies
            it (8.2.0+). Subcode values are scoped to their parent
            :attr:`result_code` — interpret the pair together.
        server_message: The server's human-readable explanation for this
            row's failure, or ``None``. Populated on the same terms as
            :attr:`sub_code` (and requires message-level verbosity).
        exp_trace: Server-supplied expression build trace for this row, or
            ``None`` when absent — only attached on expression build failures
            at the highest verbosity. Populated on the same terms as
            :attr:`sub_code`.

    Example::

        Inspect a row from a stream::

            row = await stream.first()
            if row and row.is_ok:
                bins = row.record.bins if row.record else {}
            elif row:
                row.or_raise()

    See Also:
        :class:`~aerospike_sdk.record_stream.RecordStream`: Async iteration
        of results.
    """

    key: Key
    record: Record | None
    result_code: ResultCode
    in_doubt: bool = False
    index: int = -1
    exception: AerospikeError | None = None
    udf_result: Any | None = None
    sub_code: int | None = None
    server_message: str | None = None
    exp_trace: ExpressionTrace | None = None

    def __init__(
        self,
        key: Key,
        record: Record | None,
        result_code: ResultCode,
        in_doubt: bool = False,
        index: int = -1,
        exception: AerospikeError | None = None,
        udf_result: Any | None = None,
        sub_code: int | None = None,
        server_message: str | None = None,
        exp_trace: ExpressionTrace | None = None,
    ) -> None:
        # The generated frozen __init__ assigns through object.__setattr__,
        # the generic slow path; storing via the slot descriptors halves the
        # cost of a result, which every batch row and stream record pays.
        _set_key(self, key)
        _set_record(self, record)
        _set_result_code(self, result_code)
        _set_in_doubt(self, in_doubt)
        _set_index(self, index)
        _set_exception(self, exception)
        _set_udf_result(self, udf_result)
        _set_sub_code(self, sub_code)
        _set_server_message(self, server_message)
        _set_exp_trace(self, exp_trace)

    def __getattr__(self, name: str) -> Any:
        # Reached only for a slot that was never stored. A row built by
        # _ok_result stores just the fields a successful row's hot path
        # reads; the rest read as their defaults from here, so the common
        # row skips six stores and pays only on a rare read.
        if name == "key":
            # Building a Key costs more than the rest of the row, and many
            # consumers never look at it. Stored on first read, so the row
            # keeps handing back the same object.
            key = self.record.key
            if key is None:
                key = Key("", "", 0)
            _set_key(self, key)
            return key
        try:
            return _UNSTORED_DEFAULTS[name]
        except KeyError:
            raise AttributeError(
                f"{type(self).__name__!r} object has no attribute {name!r}"
            ) from None

    def __repr__(self) -> str:
        # Compact, log-friendly summary. The default dataclass repr embeds the
        # full Record (and its digest) alongside the Key's digest, doubling a
        # ~40-byte array into hundreds of characters of noise; show the payload
        # and outcome instead. `index` is kept when set — it identifies which
        # batch slot a failed row came from, which is exactly what an error log
        # needs — but stays hidden for dataset query and scan rows, where -1
        # is the "no input position" sentinel rather than a real position.
        parts = []
        if self.index >= 0:
            parts.append(f"index={self.index}")
        parts.append(f"result_code={self.result_code}")
        if self.record is not None:
            parts.append(f"bins={self.record.bins!r}")
        elif not self.is_ok:
            parts.append("record=None")
        if self.sub_code is not None:
            parts.append(f"sub_code={self.sub_code}")
        if self.server_message is not None:
            parts.append(f"server_message={self.server_message!r}")
        if self.in_doubt:
            parts.append("in_doubt=True")
        if self.exception is not None:
            parts.append(f"exception={self.exception!r}")
        if self.udf_result is not None:
            parts.append(f"udf_result={self.udf_result!r}")
        return f"RecordResult({', '.join(parts)})"

    @property
    def is_ok(self) -> bool:
        """Whether this row succeeded.

        ``True`` only when :attr:`result_code` is ``ResultCode.OK`` *and* no
        :attr:`exception` is attached.

        Returns:
            ``True`` on success; ``False`` for any other result code, and for
            any row carrying an :attr:`exception`.

        Example::

            row = await stream.first()
            if row is not None and row.is_ok and row.record:
                bins = row.record.bins
        """
        # Identity first: a successful stream row carries the one shared OK
        # object, and comparing two result codes costs far more than this.
        code = self.result_code
        return self.exception is None and (code is _OK or code == _OK)

    def or_raise(self) -> RecordResult:
        """Return ``self`` if successful, else raise from :attr:`exception` or result code.

        Returns:
            This instance when :attr:`is_ok` is true.

        Raises:
            AerospikeError: The exception :meth:`to_exception` returns for
                this row.

        Example::

            row = await stream.first()
            if row is not None:
                row.or_raise()

        See Also:
            :meth:`to_exception`: The same exception, returned instead of raised.
        """
        if not self.is_ok:
            raise self.to_exception()
        return self

    def to_exception(self) -> AerospikeError | None:
        """Return this row's failure as an exception, or ``None`` if the row succeeded.

        A row the client failed carries its own :attr:`exception`, which is
        returned as is. Otherwise the exception is built from the row: the
        :class:`~aerospike_sdk.exceptions.AerospikeError` subclass for
        :attr:`result_code` (the base type for an unmapped code), with
        :attr:`in_doubt`, :attr:`sub_code`, :attr:`server_message` and
        :attr:`exp_trace` attached. Use it to log or collect failures without
        raising.

        Returns:
            The exception for a failed row, or ``None`` when :attr:`is_ok` is
            true.

        Example::

            from aerospike_sdk.exceptions import RecordNotFoundError

            async for row in stream:
                exc = row.to_exception()
                if isinstance(exc, RecordNotFoundError):
                    missing.append(row.key)
                elif exc is not None:
                    failures.append(exc)

        See Also:
            :meth:`or_raise`: Raise this exception instead of returning it.
        """
        if self.is_ok:
            return None
        if self.exception is not None:
            return self.exception
        return _result_code_to_exception(
            self.result_code, in_doubt=self.in_doubt,
            sub_code=self.sub_code,
            server_message=self.server_message,
            exp_trace=self.exp_trace,
        )

    def record_or_raise(self) -> Record:
        """Return :attr:`record`, raising if the result is not OK.

        Returns:
            The non-``None`` :class:`~aerospike_native.Record`.

        Raises:
            Same as :meth:`or_raise`, plus ``ValueError`` if the result is OK
            but :attr:`record` is ``None`` (unexpected empty payload).

        Example::

            rec = (await stream.first_or_raise()).record_or_raise()
        """
        self.or_raise()
        if self.record is None:
            raise ValueError("Record is None despite ResultCode.OK")
        return self.record

    def operation_result(self, i: int) -> Any:
        """Return the positional result for the *i*-th op in the originating request.

        Slots are filled in op-arrival order. Ops that produced no value
        (e.g. write-only modifies that don't return) carry Python ``None``;
        an out-of-range *i* also returns ``None``. If :attr:`record` is
        ``None`` (error rows), this also returns ``None``.

        Use this when a single execute issues multiple ops and you need to
        address each result by its op index. For by-name access, prefer
        ``self.record.bins``.

        Args:
            i: Zero-based op index into the originating request.

        Returns:
            The Python value at that op position, or ``None``.

        Example::

            result = await (
                session.upsert(key).bin("s").str_upper().bin("s").get().execute()
            ).first_or_raise()
            assert result.operation_result(1) == "AB"
        """
        if self.record is None:
            return None
        return self.record.operation_result(i)

    def typed_operation_result(self, i: int) -> OperationResult | None:
        """Return the *i*-th positional result wrapped in an :class:`OperationResult`.

        Same slot semantics as :meth:`operation_result` — one slot per op in
        request order — but the value comes back inside the typed-accessor
        wrapper, so mismatched reads raise :class:`TypeError` instead of
        propagating a miscast value. Ops that produced no value (write-only
        modifies) wrap ``None``; an out-of-range *i* or an error row
        (:attr:`record` is ``None``) returns ``None`` — no wrapper — mirroring
        the raw accessor.

        Use the raw :meth:`operation_result` when you just want the value;
        use this when you want per-op type enforcement.

        Args:
            i: Zero-based op index into the originating request.

        Returns:
            An :class:`OperationResult` wrapping the slot's value, or ``None``
            for out-of-range indices and error rows.

        Example::

            result = await (
                session.upsert(key).bin("s").str_upper().bin("s").get().execute()
            ).first_or_raise()
            assert result.typed_operation_result(1).get_string() == "AB"

        See Also:
            :meth:`operation_result`: The raw, zero-allocation accessor.
        """
        if self.record is None:
            return None
        results = self.record.results
        if results is None or not 0 <= i < len(results):
            return None
        return OperationResult(results[i])

    def get_hll_config(self, bin_name: str) -> HllConfig | None:
        """Return the HLL bin's :class:`~aerospike_sdk.HllConfig` from a ``hll_describe()`` result.

        Wraps the two-element ``[index_bit_count, min_hash_bit_count]`` list
        that ``hll_describe()`` writes back into the bin and returns it as an
        :class:`HllConfig`. When the bin carried several ops in the same
        ``execute()``, such as ``hll_init()`` followed by ``hll_describe()``,
        the bin holds one slot per op and the describe result is the last
        one that is not ``None``; that slot is used. Returns ``None`` if the
        bin is absent from the record (or the record itself is ``None``).

        Args:
            bin_name: Name of the bin holding a ``hll_describe()`` result.

        Returns:
            An :class:`HllConfig`, or ``None`` if the bin is absent.

        Raises:
            TypeError: If the bin value is not a 2-element list of ints.

        Example::

            result = await (
                session.update(key).bin("h").hll_describe().execute()
            ).first_or_raise()
            cfg = result.get_hll_config("h")
            assert cfg.index_bit_count == 14
        """
        if self.record is None:
            return None
        value = self.record.bins.get(bin_name)
        if value is None:
            return None
        # Several ops on the bin group their answers; the describe result is
        # the last one that answered.
        if isinstance(value, list) and all(v is None or isinstance(v, list) for v in value):
            value = next((v for v in reversed(value) if v is not None), None)
            if value is None:
                return None
        if not isinstance(value, list) or len(value) != 2:
            raise TypeError(
                f"Bin {bin_name!r} is not a 2-element list (got {type(value).__name__})",
            )
        return HllConfig(index_bit_count=int(value[0]), min_hash_bit_count=int(value[1]))

    def as_bool(self) -> bool:
        """Interpret the row as an existence check (for example after :meth:`Session.exists`).

        Returns:
            ``True`` if the key exists (OK result).
            ``False`` if the result is key-not-found.

        Raises:
            AerospikeError: For any other non-OK code (via :meth:`or_raise`).

        Example::

            found = (await exists_stream.first_or_raise()).as_bool()
        """
        if self.is_ok:
            return True
        if self.result_code == ResultCode.KEY_NOT_FOUND_ERROR:
            return False
        self.or_raise()
        return False  # unreachable


_set_key = RecordResult.key.__set__
_set_record = RecordResult.record.__set__
_set_result_code = RecordResult.result_code.__set__
_set_in_doubt = RecordResult.in_doubt.__set__
_set_index = RecordResult.index.__set__
_set_exception = RecordResult.exception.__set__
_set_udf_result = RecordResult.udf_result.__set__
_set_sub_code = RecordResult.sub_code.__set__
_set_server_message = RecordResult.server_message.__set__
_set_exp_trace = RecordResult.exp_trace.__set__

_UNSTORED_DEFAULTS: dict[str, Any] = {
    "in_doubt": False,
    "index": -1,
    "udf_result": None,
    "sub_code": None,
    "server_message": None,
    "exp_trace": None,
}
_new_result = object.__new__
_OK = ResultCode.OK


def _ok_result(record: Record) -> RecordResult:
    """Build the OK row a query yields for ``record`` (internal plumbing).

    Equal to ``RecordResult(record.key, record, ResultCode.OK)``, with an
    empty key standing in when the record has none. ``exception`` is stored
    because :attr:`RecordResult.is_ok` reads it on every row; the key is
    built on first read, and the remaining fields are left unstored and
    read as their defaults.
    """
    result = _new_result(RecordResult)
    _set_record(result, record)
    _set_result_code(result, _OK)
    _set_exception(result, None)
    return result


def batch_failure_records_to_results(
    batch_records: list[BatchRecord] | tuple[BatchRecord, ...],
    aggregate_exc: AerospikeError,
) -> list[RecordResult]:
    """Convert the per-key outcomes attached to a failed batch (library internal).

    Unlike :func:`batch_records_to_results`, a missing row result code here
    cannot mean success: the batch as a whole failed, so a row without a
    stamped code and without a record was simply never answered — it carries
    the aggregate failure instead of a fabricated ``OK``.

    Args:
        batch_records: Per-key ``BatchRecord`` outcomes from the failure.
        aggregate_exc: The converted batch-wide exception, attached to rows
            that have no row-level outcome of their own.

    Returns:
        Parallel list with :attr:`~RecordResult.index` set to each row's
        position in ``batch_records``.
    """
    results: list[RecordResult] = []
    for i, br in enumerate(batch_records):
        rc = br.result_code
        if rc is None and br.record is None:
            # Unanswered and unstamped: only the batch-wide failure explains it.
            results.append(RecordResult(
                key=br.key,
                record=None,
                result_code=aggregate_exc.result_code or ResultCode.CLIENT_ERROR,
                in_doubt=br.in_doubt or aggregate_exc.in_doubt,
                index=i,
                exception=aggregate_exc,
            ))
            continue
        rc = rc if rc is not None else ResultCode.OK
        results.append(RecordResult(
            key=br.key,
            record=br.record,
            result_code=rc,
            in_doubt=br.in_doubt,
            index=i,
            exception=None if rc == ResultCode.OK else _result_code_to_exception(
                rc, in_doubt=br.in_doubt,
                sub_code=br.sub_code,
                server_message=br.server_message,
                exp_trace=br.exp_trace,
            ),
            sub_code=br.sub_code,
            server_message=br.server_message,
            exp_trace=br.exp_trace,
        ))
    return results


def batch_records_to_results(
    batch_records: Sequence[BatchRecord],
    keys: Sequence[Key],
) -> list[RecordResult]:
    """Convert ``BatchRecord`` entries to :class:`RecordResult` (library internal).

    Args:
        batch_records: Sequence of :class:`~aerospike_native.BatchRecord` from
            the async client.
        keys: The request's keys, positionally parallel to ``batch_records``.
            Rows carry these objects rather than each row's key read back
            from PNC, which would allocate a copy per row.

    Returns:
        Parallel list with :attr:`~RecordResult.index` set to each row's
        position in ``batch_records``.

    Raises:
        ValueError: ``keys`` and ``batch_records`` differ in length.
    """
    # Rows skip __init__ and store only what differs from the defaults, which
    # RecordResult.__getattr__ serves for unstored slots. exception is always
    # stored because is_ok reads it on every row. The message and trace share
    # the subcode's per-row detail slot, so a row without a subcode has neither.
    results: list[RecordResult] = []
    append = results.append
    for i, (key, br) in enumerate(zip(keys, batch_records, strict=True)):
        result = _new_result(RecordResult)
        _set_key(result, key)
        _set_record(result, br.record)
        rc = br.result_code
        _set_result_code(result, _OK if rc is None else rc)
        _set_index(result, i)
        _set_exception(result, None)
        if br.in_doubt:
            _set_in_doubt(result, True)
        if (sc := br.sub_code) is not None:
            _set_sub_code(result, sc)
            _set_server_message(result, br.server_message)
            _set_exp_trace(result, br.exp_trace)
        append(result)
    return results
