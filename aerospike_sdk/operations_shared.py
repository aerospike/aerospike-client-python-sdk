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

"""Neutral helpers for write operations — shared by async + sync, single-key + batch.

No asyncio anywhere. Holds the verb model (:data:`_OP_TYPE_TO_REA`
mapping) used by both the single-key write path
(:mod:`aerospike_sdk.aio.operations.query`) and the multi-key batch path
of the verb chain (:mod:`aerospike_sdk.query_shared`).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from time import perf_counter
from typing import (
    Any,
    Awaitable,
    Callable,
    ClassVar,
    Generic,
    Iterable,
    List,
    Optional,
    overload,
    Sequence,
    TYPE_CHECKING,
    TypeVar,
    Union,
)

from typing import Self


from aerospike_native import (
    Client,
    ExpOperation,
    ExpReadFlags,
    ExpWriteFlags,
    Expiration,
    FilterExpression,
    Key,
    Operation,
    ReadPolicy,
    RecordExistsAction,
    Txn,
    WritePolicy,
)
from aerospike_native.exceptions import ResultCode


from aerospike_sdk.dataset import DataSet
from aerospike_sdk.prepared_ael import PreparedAel
from aerospike_sdk.server_filter import (
    bind_ael_params,
    bind_prepared_ael_params,
    filter_expression_from_ael_string,
)
from aerospike_sdk.exceptions import _convert_pnc_exception
from aerospike_sdk.loggers import SdkLoggers
from aerospike_sdk.policy.behavior_settings import Mode, OpKind, OpShape
from aerospike_sdk.policy.policy_mapper import to_write_policy
from aerospike_sdk.record_stream import RecordStream
from aerospike_sdk.metrics import usage

if TYPE_CHECKING:  # Forward-reference only; the concrete classes live in aio.operations.query.
    from aerospike_sdk.aio.operations.query import WriteBinBuilder
    from aerospike_sdk.aio.operations.udf import UdfFunctionBuilder
    from aerospike_sdk.error_strategy import OnError
    from aerospike_sdk.policy.behavior import Behavior
    from aerospike_sdk.query_shared import _QueryBuilderBase
    from aerospike_sdk.record_result import RecordResult


NamespaceModeResolver = Optional[Callable[[str], Awaitable[Mode]]]

# Each write-segment leaf binds this to its tree's concrete ``QueryBuilder`` so
# the wrapped ``_qb`` — and the ``QueryBuilder`` returned by :meth:`query` — keep
# their runtime-appropriate type instead of a single hard-coded tree's.
_QB = TypeVar("_QB", bound="_QueryBuilderBase")

# Each ``_WriteVerbs`` mixer binds this to the ``WriteSegmentBuilder`` its write
# verbs open: tier-specific builders (async/sync ``QueryBuilder`` /
# ``WriteSegmentBuilder``) bind their concrete class; the tier-neutral bin
# builders bind the shared ``_WriteSegmentBuilderBase``.
_WSB = TypeVar("_WSB", bound="_WriteSegmentBuilderBase")

_cmd_log = logging.getLogger(SdkLoggers.COMMAND)

# Hot-path guard for command summaries. Callers start a timer with
#   cmd_t0 = perf_counter() if _cmd_enabled(_CMD_DEBUG) else 0.0
# and treat a falsy value as "summaries off". The pre-bound method + constant
# keep the disabled cost to one cached level check (~25 ns) per operation;
# level changes still apply live because isEnabledFor consults the logging
# manager on every call.
_cmd_enabled = _cmd_log.isEnabledFor
_CMD_DEBUG = logging.DEBUG


def _cmd_cluster(client: Any) -> Optional[str]:
    """Configured cluster name for summary tagging, or ``None``.

    Read lazily at emit time (only when summaries are enabled), so there is
    no cost on the disabled hot path and no per-operation plumbing. ``client``
    is the PNC client held by the builder; it exposes ``cluster_name`` when the
    app configured cluster-name validation, else ``None``. ``getattr`` keeps
    this a no-op on client surfaces that predate the attribute.
    """
    return getattr(client, "cluster_name", None)


def _cmd_done(
    op_type: Optional[str], namespace: Optional[str], set_name: Optional[str],
    key_count: int, t0: float, client: Any = None,
) -> None:
    """Emit one DEBUG command summary. Only call when ``t0`` is truthy.

    Operational fields only — never keys, bin names, or values. The cluster
    name (when configured) rides along as an ``aerospike.cluster`` structured
    field for JSON log pipelines.
    """
    _cmd_log.debug(
        "%s %s.%s keys=%d latency_ms=%.3f",
        op_type or "read", namespace, set_name, key_count,
        (perf_counter() - t0) * 1000.0,
        extra={"aerospike.cluster": _cmd_cluster(client)},
    )


def _cmd_failed(
    op_type: Optional[str], rc: int, exc: Exception, client: Any = None,
) -> None:
    """Emit one DEBUG line for a command routed through an error funnel.

    Logs the exception type and result code, not the message — error text
    can echo user data.
    """
    if _cmd_log.isEnabledFor(logging.DEBUG):
        _cmd_log.debug(
            "%s failed rc=%s exc=%s",
            op_type or "read", rc, type(exc).__name__,
            extra={"aerospike.cluster": _cmd_cluster(client)},
        )


# Verb → record_exists_action enforcement on the wire. Used by the
# single-key and multi-key batch write paths alike (string verbs from
# ``Session.insert/update/...``).
# `UPSERT` is the server default (no enforcement) and `DELETE` uses a
# different policy type, hence both are absent.
_OP_TYPE_TO_REA: dict[str, RecordExistsAction] = {
    "insert": RecordExistsAction.CREATE_ONLY,
    "update": RecordExistsAction.UPDATE_ONLY,
    "replace": RecordExistsAction.REPLACE,
    "replace_if_exists": RecordExistsAction.REPLACE_ONLY,
}


# TTL sentinels — match the signed-int convention the server uses on the wire.
_TTL_NEVER_EXPIRE = -1
_TTL_DONT_UPDATE = -2
_TTL_SERVER_DEFAULT = 0


def _seconds_from_timedelta(duration: timedelta) -> int:
    """Convert a ``timedelta`` into an integer TTL in seconds.

    The value is passed through unchanged: a duration resolving to -1, -2, or 0
    selects the TTL sentinels (never expire, no change, namespace default). The
    underlying ``Expiration`` type is the sole authority on which remaining
    values are representable.
    """
    return int(duration.total_seconds())


def _seconds_until(when: datetime) -> int:
    """Convert an absolute ``datetime`` into an integer TTL in seconds from now.

    A naive ``when`` is interpreted in local time, as bare ``datetime.now()``
    does; an aware ``when`` is compared against the current time in its own
    timezone.

    Raises:
        ValueError: If ``when`` is not strictly in the future.
    """
    now = datetime.now(when.tzinfo) if when.tzinfo is not None else datetime.now()
    seconds = int((when - now).total_seconds())
    if seconds <= 0:
        raise ValueError(f"expiration must be in the future, not {when!r}")
    return seconds


def _to_expiration(ttl: int) -> Expiration:
    """Convert an integer TTL value to an ``Expiration`` object."""
    if ttl == _TTL_NEVER_EXPIRE:
        return Expiration.NEVER_EXPIRE
    if ttl == _TTL_DONT_UPDATE:
        return Expiration.DONT_UPDATE
    if ttl == _TTL_SERVER_DEFAULT:
        return Expiration.NAMESPACE_DEFAULT
    return Expiration.seconds(ttl)


class _WriteVerbs(Generic[_WSB]):
    """Mixin exposing write verbs that open a :class:`WriteSegmentBuilder`.

    Implemented on :class:`QueryBuilder` (chain from a read query) and
    :class:`WriteBinBuilder` (chain from a bin-scoped write). Each method
    finalizes the prior segment when applicable and targets new key(s).
    Chaining a write onto a dataset query raises ``ValueError``: only
    key-based queries stack.

    Generic over the ``WriteSegmentBuilder`` type each mixer opens so a
    sync mixer's verbs return the sync builder (and vice versa) rather than a
    single hard-coded tree's.
    """

    def _start_write_verb(
        self, op_type: str, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        raise NotImplementedError

    def upsert(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open a create-or-update segment for the given key(s).

        Example::
            await session.upsert(key).put({"name": "Bob"}).execute()

        Returns:
            :class:`WriteSegmentBuilder` for ``put`` / ``bin`` / ``execute``.

        See Also:
            :meth:`~aerospike_sdk.aio.session.Session.upsert`: Session entry point.
        """
        return self._start_write_verb("upsert", arg1, *more_keys)

    def insert(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open a create-only segment (fails if the record exists).

        Example::
            await session.insert(key).put({"name": "Ada"}).execute()

        Returns:
            :class:`WriteSegmentBuilder` for further bins and :meth:`execute`.
        """
        return self._start_write_verb("insert", arg1, *more_keys)

    def update(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open an update-only segment (fails if the record is missing).

        Example::
            await session.update(key).bin("count").add(1).execute()

        Returns:
            :class:`WriteSegmentBuilder` for further bins and :meth:`execute`.
        """
        return self._start_write_verb("update", arg1, *more_keys)

    def replace(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open a full replace segment (removes bins not written in this segment).

        Example::
            await session.replace(key).put({"a": 1}).execute()

        Returns:
            :class:`WriteSegmentBuilder`.
        """
        return self._start_write_verb("replace", arg1, *more_keys)

    def replace_if_exists(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open replace-if-exists semantics (like replace, but only if the record exists).

        Example::
            await session.replace_if_exists(key).put({"a": 1}).execute()

        Returns:
            :class:`WriteSegmentBuilder`.
        """
        return self._start_write_verb("replace_if_exists", arg1, *more_keys)

    def delete(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open a delete segment.

        Example::
            await session.delete(key).execute()

        Returns:
            :class:`WriteSegmentBuilder` (often followed immediately by :meth:`execute`).
        """
        return self._start_write_verb("delete", arg1, *more_keys)

    def touch(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open a touch segment (TTL refresh).

        Example::
            await session.touch(key).execute()

        Returns:
            :class:`WriteSegmentBuilder`.
        """
        return self._start_write_verb("touch", arg1, *more_keys)

    def exists(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> _WSB:
        """Open an exists-check segment.

        Example::
            stream = await session.exists(key).execute()
            found = (await stream.first_or_raise()).as_bool()

        Returns:
            :class:`WriteSegmentBuilder`.
        """
        return self._start_write_verb("exists", arg1, *more_keys)


def _build_exp_write_flags(
    base: int,
    ignore_op_failure: bool,
    ignore_eval_failure: bool,
    delete_if_null: bool,
) -> int:
    """OR together ExpWriteFlags bitmask from boolean kwargs."""
    flags = base
    if ignore_op_failure:
        flags |= ExpWriteFlags.POLICY_NO_FAIL
    if ignore_eval_failure:
        flags |= ExpWriteFlags.EVAL_NO_FAIL
    if delete_if_null:
        flags |= ExpWriteFlags.ALLOW_DELETE
    return flags


class _ExpirationVerbs(Generic[_QB]):
    """Record-expiration (TTL) chaining shared by write-segment and UDF builders.

    Each verb stamps the pending TTL on the wrapped query builder (``_qb``); it
    is materialized into the write / UDF policy's ``expiration`` when the
    operation is built. Mixed into both :class:`_WriteSegmentBuilderBase` and
    the UDF builder so the two surfaces stay identical.
    """

    __slots__ = ()

    _qb: _QB

    def expire_record_after_seconds(self, seconds: int) -> Self:
        """Set the TTL on the current operation.

        Args:
            seconds: Time-to-live in seconds. A positive value sets an explicit
                TTL; the sentinels -1, -2, and 0 select never-expire, no-change,
                and namespace-default respectively (see :meth:`never_expire`,
                :meth:`with_no_change_in_expiration`, and
                :meth:`expiry_from_server_default` for named equivalents). The
                value is not range-checked here — one the client cannot
                represent is rejected when the operation is built.

        Returns:
            self for method chaining.
        """
        self._qb._ttl_seconds = seconds
        return self

    def expire_record_after(self, duration: timedelta) -> Self:
        """Set the TTL using a :class:`datetime.timedelta`.

        Equivalent to :meth:`expire_record_after_seconds` with seconds derived
        from ``duration`` — convenient when the caller already has a
        ``timedelta`` (``timedelta(days=30)``, etc.). A ``timedelta`` resolving
        to -1, -2, or 0 seconds selects the corresponding TTL sentinel.

        Args:
            duration: Time-to-live.

        Returns:
            self for method chaining.
        """
        self._qb._ttl_seconds = _seconds_from_timedelta(duration)
        return self

    def expire_record_at(self, when: datetime) -> Self:
        """Set the TTL so the record expires at an absolute point in time.

        A naive ``when`` is interpreted in local time; pass a timezone-aware
        ``datetime`` for explicit UTC or other zones.

        Args:
            when: Future point at which the record should expire.

        Returns:
            self for method chaining.

        Raises:
            ValueError: If ``when`` is not strictly in the future.
        """
        self._qb._ttl_seconds = _seconds_until(when)
        return self

    def never_expire(self) -> Self:
        """Set this record to never expire (TTL = -1)."""
        self._qb._ttl_seconds = _TTL_NEVER_EXPIRE
        return self

    def with_no_change_in_expiration(self) -> Self:
        """Preserve the record's existing TTL (TTL = -2)."""
        self._qb._ttl_seconds = _TTL_DONT_UPDATE
        return self

    def expiry_from_server_default(self) -> Self:
        """Use the namespace's default TTL for this record (TTL = 0)."""
        self._qb._ttl_seconds = _TTL_SERVER_DEFAULT
        return self


class _ChainVerbs(Generic[_QB]):
    """Chain-wide settings shared by write-segment and UDF builders.

    Defined on the query builder, which both wrap, so these forward rather
    than reimplement: the derivations (timedelta and datetime to seconds, the
    TTL sentinels, AEL binding) stay in one place. `_SingleKeyWriteSegmentBase`
    overrides them -- it has no builder until `_promote()`.
    """

    __slots__ = ()

    _qb: _QB

    def with_txn(self, txn: Optional[Txn]) -> Self:
        """Opt the chain into (or out of) a specific transaction.

        Args:
            txn: The :class:`~aerospike_native.Txn` to participate in, or
                ``None`` to run without a transaction, including an implicit
                batch-write one.

        Returns:
            This builder for chaining.
        """
        self._qb.with_txn(txn)
        return self

    def default_where(
        self, expression: Union[str, PreparedAel, FilterExpression], *params: Any,
    ) -> Self:
        """Filter applied to chained operations that do not call ``where``."""
        self._qb.default_where(expression, *params)
        return self

    def default_expire_record_after_seconds(self, seconds: int) -> Self:
        """Default TTL, in seconds, for chained operations without their own."""
        self._qb.default_expire_record_after_seconds(seconds)
        return self

    def default_expire_record_after(self, duration: timedelta) -> Self:
        """Default TTL from a :class:`datetime.timedelta`."""
        self._qb.default_expire_record_after(duration)
        return self

    def default_expire_record_at(self, when: datetime) -> Self:
        """Default TTL expressed as an absolute expiry instant."""
        self._qb.default_expire_record_at(when)
        return self

    def default_never_expire(self) -> Self:
        """Default chained operations to never expire."""
        self._qb.default_never_expire()
        return self

    def default_with_no_change_in_expiration(self) -> Self:
        """Default chained operations to leave the existing TTL untouched."""
        self._qb.default_with_no_change_in_expiration()
        return self

    def default_expiry_from_server_default(self) -> Self:
        """Default chained operations to the namespace's configured TTL."""
        self._qb.default_expiry_from_server_default()
        return self

    def fail_on_filtered_out(self) -> Self:
        """Mark filtered-out records with ``FILTERED_OUT`` result code."""
        self._qb._fail_on_filtered_out = True
        return self


class _WriteSegmentBuilderBase(_ExpirationVerbs[_QB], _ChainVerbs[_QB]):
    """State + chaining shared by async and sync write-segment builders.

    Holds the wrapped query-builder reference (``_qb``) and the chaining
    methods that mutate state on it. Concrete subclasses
    (:class:`~aerospike_sdk.aio.operations.query.WriteSegmentBuilder` for
    async, :class:`~aerospike_sdk.sync.operations.query.WriteSegmentBuilder`
    for sync) add their respective ``execute()`` paths.

    Subclasses inject their tier-appropriate :class:`WriteBinBuilder` class
    via :attr:`_bin_builder_cls` (set at module load, after the concrete
    class is defined). The base's :meth:`bin` reads through that hook so it
    doesn't need a hard reference to a tier-specific module.
    """

    # Subclasses set this after class definition (concrete WriteBinBuilder
    # is tier-neutral but lives in aio.operations.query, so we avoid the
    # cross-tier reverse import).
    _bin_builder_cls: ClassVar[type] = None  # type: ignore[assignment]
    _ssael_flag: Optional[bool] = None

    def __init__(self, qb: _QB) -> None:
        self._qb: _QB = qb

    def _resolve_ssael_flag(self) -> bool:
        """Lazy snapshot of server-compiled AEL support for this segment's lifetime."""
        flag = self._ssael_flag
        if flag is None:
            if self._qb is not None:
                flag = self._qb._supports_server_compiled_ael
            else:
                client = getattr(self, "_sdk_client_fast", None)
                flag = (
                    bool(client.supports_server_compiled_ael)
                    if client is not None
                    else False
                )
            self._ssael_flag = flag
        return flag

    def _expression_from_ael_string_for_ops(
        self, expression: Union[str, FilterExpression],
    ) -> FilterExpression:
        """Resolve AEL for bin expression read/write ops (server-compiled when supported)."""
        is_ael = isinstance(expression, str)
        qb = self._qb
        sdk = qb._sdk_client if qb is not None else getattr(self, "_sdk_client_fast", None)
        if sdk is not None and sdk._usage_on:
            # Recorded here rather than batched with the call's other counters:
            # operate expressions are resolved during chain construction, and
            # the two technologies are only distinguishable at this point.
            usage.record(
                sdk, [usage.OPERATE_AEL if is_ael else usage.OPERATE_EXP],
            )
        if not is_ael:
            return expression
        return filter_expression_from_ael_string(
            expression,
            supports_server_compiled_ael=self._resolve_ssael_flag(),
        )

    @overload
    def where(self, expression: str, *params: Any) -> Self: ...

    @overload
    def where(self, expression: PreparedAel, *params: Any) -> Self: ...

    @overload
    def where(self, expression: FilterExpression) -> Self: ...

    def where(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
    ) -> Self:
        """Set a filter expression on the current write segment.

        Args:
            expression: AEL string, ``PreparedAel`` template or pre-built
                FilterExpression.
            *params: One mapping for a ``PreparedAel``, or printf values. See
                :meth:`QueryBuilder.where` for the two binding forms.

        Returns:
            self for method chaining.

        Raises:
            ValueError: If ``where`` has already been called on this operation.
                Each chained operation takes its own.
        """
        qb = self._qb
        if qb._filter_expression is not None or qb._where_ael is not None:
            raise ValueError("where() can only be called once per operation")
        expression = bind_ael_params(expression, params)
        if isinstance(expression, str):
            qb._filter_expression = qb._filter_expression_from_ael(expression)
        else:
            qb._filter_expression = expression
        return self

    def ensure_generation_is(self, generation: int) -> Self:
        """Set expected generation for optimistic locking on the current segment.

        The check also moves the write to the behavior's non-retryable write
        scope, so under ``Behavior.DEFAULT`` it is not retried: a retry after
        an attempt that reached the server would fail the check with
        ``GENERATION_ERROR`` although the write succeeded.

        Args:
            generation: The expected generation number (must be > 0).

        Returns:
            self for method chaining.

        Raises:
            ValueError: If generation is <= 0.

        Example::

            accounts = DataSet.of("test", "accounts")
            stream = await session.query(accounts.id(7)).execute()
            current = await stream.first_or_raise()
            await (
                session.update(accounts.id(7))
                .ensure_generation_is(current.record.generation)
                .bin("balance").set_to(100)
                .execute()
            )

        See Also:
            :class:`~aerospike_sdk.exceptions.GenerationError`: Raised when
                the record is at a different generation.
        """
        if generation <= 0:
            raise ValueError("Generation must be greater than 0")
        qb = self._qb
        qb._generation = generation
        # A retry after an in-doubt success would fail the check it passed.
        qb._operations_retryable = False
        return self

    def with_durable_delete(self) -> Self:
        """Enable durable delete on the current segment."""
        self._qb._durable_delete = True
        return self

    def default_with_durable_delete(self) -> Self:
        """Prefer durable deletes for this segment when resolving behavior defaults."""
        self._qb._durable_delete_command_default = True
        return self

    def default_without_durable_delete(self) -> Self:
        """Prefer non-durable deletes for this segment when resolving behavior defaults."""
        self._qb._durable_delete_command_default = False
        return self

    def without_durable_delete(self) -> Self:
        """Force a non-durable delete for this segment (may be rejected on SC)."""
        self._qb._durable_delete = False
        return self

    def include_missing_keys(self) -> Self:
        """Include results for missing keys in the stream."""
        self._qb._respond_all_keys = True
        return self

    def replace_only(self) -> Self:
        """Change the current segment to replace-if-exists semantics.

        The record must already exist; the operation fails with
        ``KEY_NOT_FOUND_ERROR`` if it does not. All existing bins are
        removed and only the bins specified in this segment are written.
        """
        self._qb._op_type = "replace_if_exists"
        return self

    def _execute_blocking_fast_path(
        self,
        on_error: Optional[Any] = None,
    ) -> Optional[List[Any]]:
        """Try the blocking single-key fast path via the parent query builder.

        Mirrors :meth:`execute` but uses PNC ``_blocking``. Returns a list
        of :class:`~aerospike_sdk.record_result.RecordResult` on success,
        ``None`` when the spec shape isn't yet handled by the blocking
        dispatch. Raises a converted PNC exception on failure.
        """
        return self._qb._execute_blocking_fast_path(on_error)

    def bin(self, bin_name: str) -> "WriteBinBuilder":
        """Start a bin-level write operation.

        Args:
            bin_name: The bin to operate on.

        Returns:
            A WriteBinBuilder for method chaining.
        """
        return type(self)._bin_builder_cls(self, bin_name)

    def put(self, bins: dict) -> Self:
        """Apply ``Operation.put`` for each bin in the mapping.

        Args:
            bins: Map of bin name to value. An empty map queues nothing; a
                write that reaches ``execute()`` with no bin operations at
                all raises :class:`~aerospike_sdk.exceptions.AerospikeError`
                with ``PARAMETER_ERROR``.

        Example::
            await session.upsert(key).put({"email": "a@b.com", "age": 30}).execute()

        See Also:
            :meth:`bin`: Per-bin CDT or scalar follow-ups.
        """
        qb = self._qb
        ops = qb._operations
        # Puts that lead the segment stay a dict (see ``_OperationSpec.put_bins``);
        # once another operation is queued, later puts must follow it in order.
        if ops:
            for bin_name, value in bins.items():
                ops.append(Operation.put(bin_name, value))
        elif qb._put_bins is None:
            qb._put_bins = dict(bins)
        else:
            qb._put_bins.update(bins)
        return self

    def _add_op(self, op: Any) -> Self:
        """Queue an operation the verb vouches for as idempotent."""
        self._qb._operations.append(op)
        return self

    def _add_modify_op(self, op: Any) -> Self:
        """Queue a non-idempotent operation; the segment becomes non-retryable."""
        qb = self._qb
        qb._operations_retryable = False
        qb._operations.append(op)
        return self

    def add_operation(self, op: Any) -> Self:
        """Append a prebuilt operation. Returns ``self`` so calls can chain.

        The operation's own ``is_idempotent`` decides whether the segment
        keeps the behavior's retryable write scope: a raw ``add`` takes the
        segment off it exactly as the ``add`` verb does.

        See Also:
            :class:`~aerospike_sdk.Operation`, :class:`~aerospike_sdk.ListOperation`,
            :class:`~aerospike_sdk.MapOperation`, :class:`~aerospike_sdk.BitOperation`,
            :class:`~aerospike_sdk.HllOperation`, :class:`~aerospike_sdk.ExpOperation`:
            The factories that build an operation to pass here.
        """
        if not op.is_idempotent:
            return self._add_modify_op(op)
        self._qb._operations.append(op)
        return self

    def set_to(self, bin_name: str, value: Any) -> Self:
        """Set a bin to *value*."""
        return self._add_op(Operation.put(bin_name, value))

    def add(self, bin_name: str, value: Any) -> Self:
        """Add a numeric *value* to a bin."""
        return self._add_modify_op(Operation.add(bin_name, value))

    def get(self, bin_name: str) -> Self:
        """Read a bin value back within a write operate."""
        return self._add_op(Operation.get_bin(bin_name))

    def append(self, bin_name: str, value: str) -> Self:
        """Append a string to a bin."""
        return self._add_modify_op(Operation.append(bin_name, value))

    def prepend(self, bin_name: str, value: str) -> Self:
        """Prepend a string to a bin."""
        return self._add_modify_op(Operation.prepend(bin_name, value))

    def remove_bin(self, bin_name: str) -> Self:
        """Delete a bin from the record."""
        return self._add_op(Operation.put(bin_name, None))

    def delete_record(self) -> Self:
        """Add a record-level delete to the current operate call.

        Unlike :meth:`~_WriteVerbs.delete` which targets a different key,
        this deletes the record being operated on as part of the same
        atomic operation.

        Example::

            stream = await (
                session.upsert(key)
                    .bin("name").get()
                    .delete_record()
                    .execute()
            )

        See Also:
            :meth:`~_WriteVerbs.delete`: Start a new delete segment for a key.
        """
        self._qb._record_delete_in_operations = True
        return self._add_op(Operation.delete())

    def touch_record(self) -> Self:
        """Add a record-level touch to the current operate call.

        Resets the record's TTL as part of an atomic multi-operation call.
        Combine with :meth:`expire_record_after_seconds` to set a new TTL.

        Example::

            stream = await (
                session.upsert(key)
                    .bin("score").get()
                    .touch_record()
                    .expire_record_after_seconds(120)
                    .execute()
            )

        See Also:
            :meth:`~_WriteVerbs.touch`: Start a new touch segment for a key.
        """
        return self._add_op(Operation.touch())

    def select_from(
        self,
        bin_name: str,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_eval_failure: bool = False,
    ) -> Self:
        """Read a computed value into a bin using an AEL expression.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        flags = ExpReadFlags.EVAL_NO_FAIL if ignore_eval_failure else ExpReadFlags.DEFAULT
        expr = self._expression_from_ael_string_for_ops(
            bind_prepared_ael_params(expression, params),
        )
        return self._add_op(ExpOperation.read(bin_name, expr, flags))

    def insert_from(
        self,
        bin_name: str,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_op_failure: bool = False,
        ignore_eval_failure: bool = False,
        delete_if_null: bool = False,
    ) -> Self:
        """Write expression result only if bin does not already exist.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        flags = _build_exp_write_flags(
            ExpWriteFlags.CREATE_ONLY, ignore_op_failure,
            ignore_eval_failure, delete_if_null,
        )
        expr = self._expression_from_ael_string_for_ops(
            bind_prepared_ael_params(expression, params),
        )
        return self._add_modify_op(ExpOperation.write(bin_name, expr, flags))

    def update_from(
        self,
        bin_name: str,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_op_failure: bool = False,
        ignore_eval_failure: bool = False,
        delete_if_null: bool = False,
    ) -> Self:
        """Write expression result only if bin already exists.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        flags = _build_exp_write_flags(
            ExpWriteFlags.UPDATE_ONLY, ignore_op_failure,
            ignore_eval_failure, delete_if_null,
        )
        expr = self._expression_from_ael_string_for_ops(
            bind_prepared_ael_params(expression, params),
        )
        return self._add_modify_op(ExpOperation.write(bin_name, expr, flags))

    def upsert_from(
        self,
        bin_name: str,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_op_failure: bool = False,
        ignore_eval_failure: bool = False,
        delete_if_null: bool = False,
    ) -> Self:
        """Write expression result, creating or overwriting the bin.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        flags = _build_exp_write_flags(
            ExpWriteFlags.DEFAULT, ignore_op_failure,
            ignore_eval_failure, delete_if_null,
        )
        expr = self._expression_from_ael_string_for_ops(
            bind_prepared_ael_params(expression, params),
        )
        return self._add_modify_op(ExpOperation.write(bin_name, expr, flags))

    def query(
        self,
        arg1: Union[Key, List[Key]],
        *more_keys: Key,
    ) -> _QB:
        """Finalize current write segment and start a read segment.

        Args:
            arg1: A single Key or List[Key].
            *more_keys: Additional keys (varargs).

        Returns:
            The parent QueryBuilder for method chaining.
        """
        self._qb._finalize_current_spec()
        self._qb._op_type = None
        self._qb._set_current_keys(arg1, *more_keys)
        return self._qb

    def execute_udf(self, *keys: Key) -> "UdfFunctionBuilder":
        """Finalize the current write segment and chain a UDF execution.

        The write segment is packaged as-is; the returned builder targets
        the new key(s), and the whole chain still executes as one batch.
        Call ``function(package, name)`` next.

        Args:
            *keys: One or more keys for the UDF segment.

        Returns:
            A ``UdfFunctionBuilder`` — call ``function`` next.

        Raises:
            ValueError: If no keys are provided.

        Example::

            rs = await (
                session.upsert(order_key).put({"status": "paid"})
                .execute_udf(stats_key)
                .function("order_stats", "record_payment")
                .execute()
            )
        """
        return self._qb.execute_udf(*keys)

    def _start_write_verb(
        self, op_type: str, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> Self:
        self._qb._finalize_current_spec()
        self._qb._op_type = op_type
        self._qb._set_current_keys(arg1, *more_keys)
        return self


# Single-key write verbs whose "missing record" outcome is a real error
# (not a silent KEY_NOT_FOUND no-op). Consulted by the fast-path error
# converter in :class:`_SingleKeyWriteSegmentBase._handle_fast_error`.
_FAST_WRITES_REQUIRING_KEY = frozenset({"update", "replace_if_exists"})


# Server limit on bin-name length, in UTF-8 bytes. Used only to explain a rejection already
# made further down -- the SDK does not pre-validate against it.
_MAX_BIN_NAME_LEN = 15

# Codes an over-long bin name is refused with: the server's own, and the one
# PNC assigns when it catches the name before sending.
_BIN_NAME_REJECTION_CODES = frozenset({
    ResultCode.BIN_NAME_TOO_LONG,
    ResultCode.PARAMETER_ERROR,
})


class _DataSetWriteBuilderBase(Generic[_QB]):
    """A write verb scoped to a dataset rather than to keys.

    Reached from ``session.upsert(dataset)`` and its siblings. The only step
    is :meth:`bins`, which fixes the column schema and hands back the row
    builder. Runtime subclasses bind ``_row_builder_cls`` so the rows execute
    on their own runtime.
    """

    __slots__ = ("_qb", "_op_type", "_dataset")

    _row_builder_cls: type

    def __init__(self, qb: _QB, op_type: str, dataset: DataSet) -> None:
        self._qb = qb
        self._op_type = op_type
        self._dataset = dataset

    def bins(self, bin_name: str, *bin_names: str) -> "_RowWriteBuilderBase[_QB]":
        """Fix the bin names every row supplies values for, in order.

        Args:
            bin_name: The first bin name.
            *bin_names: Further bin names.

        Returns:
            A row builder; add records with :meth:`_RowWriteBuilderBase.row`
            or :meth:`_RowWriteBuilderBase.rows`.

        Raises:
            TypeError: If a bin name is not a string.

        Example::

            await (
                session.upsert(users).bins("name", "age")
                .row(1, "Tim", 312)
                .row(2, "Bob", 25)
                .execute()
            )
        """
        names = (bin_name, *bin_names)
        for name in names:
            if not isinstance(name, str):
                raise TypeError(f"bin names must be str, got {type(name).__name__}")
        return self._row_builder_cls(self._qb, self._op_type, self._dataset, names)


class _RowWriteBuilderBase(Generic[_QB]):
    """Rows for a tabular write: one record per ``(id, *values)``.

    Each row becomes its own write segment on the shared query builder, so the
    rows leave as one batch and come back as one record stream, exactly as a
    hand-chained ``upsert(key).put(...)`` sequence would. The TTL and
    generation verbs apply to the most recent row; the ``default_`` verbs
    cover every row that sets none of its own.
    """

    __slots__ = ("_qb", "_op_type", "_dataset", "_bin_names", "_row_count")

    def __init__(
        self, qb: _QB, op_type: str, dataset: DataSet, bin_names: Sequence[str],
    ) -> None:
        self._qb = qb
        self._op_type = op_type
        self._dataset = dataset
        self._bin_names = tuple(bin_names)
        self._row_count = 0

    # -- Rows -----------------------------------------------------------------

    def row(self, identifier: Union[str, int, bytes], *values: Any) -> Self:
        """Add one record: its id in the dataset, then one value per bin.

        Args:
            identifier: The record's user key within the dataset.
            *values: One value per bin named in ``bins()``, in the same order.

        Returns:
            self, for the next row or a per-row verb.

        Raises:
            ValueError: If the value count differs from the bin count.

        Example::

            .bins("name", "age").row(1, "Tim", 312).row(2, "Bob", 25)
        """
        names = self._bin_names
        if len(values) != len(names):
            raise ValueError(
                f"row({identifier!r}, ...) supplies {len(values)} values for "
                f"{len(names)} bins {names}"
            )
        qb = self._qb
        qb._finalize_current_spec()
        qb._op_type = self._op_type
        qb._single_key = self._dataset.id(identifier)
        qb._keys = None
        ops = qb._operations
        if ops or qb._put_bins is not None:
            for name, value in zip(names, values):
                ops.append(Operation.put(name, value))
        else:
            qb._put_bins = dict(zip(names, values))
        self._row_count += 1
        return self

    def rows(self, rows: Iterable[Sequence[Any]]) -> Self:
        """Add many records from an iterable of ``(id, *values)`` sequences.

        Args:
            rows: Any iterable, a list or a generator alike, whose items are
                sequences holding the id first and then one value per bin.

        Returns:
            self.

        Raises:
            ValueError: If any row's value count differs from the bin count.

        Example::

            people = [(1, "Tim", 312), (2, "Bob", 25), (3, "Jane", 46)]
            await session.upsert(users).bins("name", "age").rows(people).execute()
        """
        for item in rows:
            self.row(item[0], *item[1:])
        return self

    # -- Per-row verbs (apply to the most recent row) ---------------------------

    def _require_row(self, verb: str) -> _QB:
        if self._row_count == 0:
            raise TypeError(f"{verb}() applies to the most recent row; call row() first")
        return self._qb

    def expire_record_after_seconds(self, seconds: int) -> Self:
        """Set the TTL of the most recent row; see the write-segment verb of the same name."""
        self._require_row("expire_record_after_seconds")._ttl_seconds = seconds
        return self

    def expire_record_after(self, duration: timedelta) -> Self:
        """Set the TTL of the most recent row from a ``timedelta``."""
        self._require_row("expire_record_after")._ttl_seconds = _seconds_from_timedelta(duration)
        return self

    def expire_record_at(self, when: datetime) -> Self:
        """Expire the most recent row at an absolute time."""
        self._require_row("expire_record_at")._ttl_seconds = _seconds_until(when)
        return self

    def never_expire(self) -> Self:
        """The most recent row never expires."""
        self._require_row("never_expire")._ttl_seconds = _TTL_NEVER_EXPIRE
        return self

    def with_no_change_in_expiration(self) -> Self:
        """Keep the existing TTL of the most recent row's record."""
        self._require_row("with_no_change_in_expiration")._ttl_seconds = _TTL_DONT_UPDATE
        return self

    def expiry_from_server_default(self) -> Self:
        """The most recent row takes the namespace default TTL."""
        self._require_row("expiry_from_server_default")._ttl_seconds = _TTL_SERVER_DEFAULT
        return self

    def ensure_generation_is(self, generation: int) -> Self:
        """Require the most recent row's record to be at *generation* when written.

        The check also moves that row to the behavior's non-retryable write
        scope, and with it the batch-level retry budget: a retry after an
        attempt that reached the server would fail the check with
        ``GENERATION_ERROR`` although the write succeeded.

        Args:
            generation: The expected generation number (must be > 0).

        Returns:
            self, for the next row or a per-row verb.

        Raises:
            ValueError: If generation is <= 0.

        Example::

            users = DataSet.of("test", "users")
            await (
                session.update(users).bins("name", "age")
                .row(3, "Jane", 46).ensure_generation_is(4)
                .execute()
            )

        See Also:
            :class:`~aerospike_sdk.exceptions.GenerationError`: Reported on
                the row whose record is at a different generation.
        """
        if generation <= 0:
            raise ValueError("Generation must be greater than 0")
        qb = self._require_row("ensure_generation_is")
        qb._generation = generation
        qb._operations_retryable = False
        return self

    # -- Chain-wide verbs -------------------------------------------------------

    def default_expire_record_after_seconds(self, seconds: int) -> Self:
        """TTL for every row that sets none of its own."""
        self._qb.default_expire_record_after_seconds(seconds)
        return self

    def default_expire_record_after(self, duration: timedelta) -> Self:
        """TTL, as a ``timedelta``, for every row that sets none of its own."""
        self._qb.default_expire_record_after(duration)
        return self

    def default_expire_record_at(self, when: datetime) -> Self:
        """Absolute expiry for every row that sets none of its own."""
        self._qb.default_expire_record_at(when)
        return self

    def default_never_expire(self) -> Self:
        """Rows that set no TTL never expire."""
        self._qb.default_never_expire()
        return self

    def default_with_no_change_in_expiration(self) -> Self:
        """Rows that set no TTL keep their record's existing TTL."""
        self._qb.default_with_no_change_in_expiration()
        return self

    def default_expiry_from_server_default(self) -> Self:
        """Rows that set no TTL take the namespace default."""
        self._qb.default_expiry_from_server_default()
        return self

    def with_txn(self, txn: Optional[Txn]) -> Self:
        """Run every row inside *txn*, or outside any transaction with ``None``."""
        self._qb.with_txn(txn)
        return self

    def _check_has_rows(self) -> None:
        if self._row_count == 0:
            raise ValueError("no rows to write: call row() or rows() before execute()")


class _SingleKeyWriteSegmentBase(_WriteSegmentBuilderBase):
    """Shared fast-path state + promote-delegate logic for single-key segments.

    Holds the fast-path slot fields (``_client_fast``, ``_key``,
    ``_op_type_fast``, ``_ops``, durable-delete overrides, MRT plumbing) and
    the methods that toggle between fast-path mutation and promoted
    delegation. The concrete ``_promote()`` implementation differs per
    subclass: each tier's ``_SingleKeyWriteSegment`` constructs its own
    tier's ``QueryBuilder``.

    Subclasses:
        - :class:`~aerospike_sdk.aio.operations.query._SingleKeyWriteSegment`:
          ``_promote()`` constructs the async ``QueryBuilder``; async ``execute()``.
        - :class:`~aerospike_sdk.sync.operations.query._SingleKeyWriteSegment`:
          ``_promote()`` constructs the sync ``QueryBuilder``; sync ``execute()``.

    Private class — never seen by end users; constructed by the session
    when a single-key write verb is invoked.
    """

    # Class-level defaults for fields that are always None/False at
    # construction time. Reads fall through to these until a chained
    # method (`.with_durable_delete()`, `.delete_record()`, etc.) assigns
    # an instance attribute that shadows the class default. Eliminates 3
    # attribute writes per `_SingleKeyWriteSegment(...)` construction
    # call — pure savings on the bench upsert/insert/etc hot path.
    _dd_command_default: Optional[bool] = None
    _dd_override: Optional[bool] = None
    _record_delete_in_fast_ops: bool = False
    # Cleared by the first non-idempotent op. The fast slots then hold the
    # non-retryable policy pair, and the retryable pair moves here so
    # promotion can still hand the builder both. The insert segment is
    # non-retryable from the start: its class default is ``False`` and it is
    # constructed on the non-retryable pair, so it never pays for the swap.
    _retryable_fast: bool = True
    _write_policy_r: Optional[WritePolicy] = None
    _write_policy_r_sc: Optional[WritePolicy] = None

    # Chain-level defaults promote first, then delegate -- the same shape the
    # per-op TTL verbs use (`expire_record_after*` below). A chain default only
    # means anything once the chain carries more than the fast path can hold,
    # so promoting is the honest cost, and it keeps every derivation on the
    # builder instead of duplicating it here.

    def default_where(
        self, expression: Union[str, PreparedAel, FilterExpression], *params: Any,
    ) -> Self:
        """Filter applied to chained operations that do not call ``where``."""
        self._promote()
        return super().default_where(expression, *params)

    def default_expire_record_after_seconds(self, seconds: int) -> Self:
        """Default TTL, in seconds, for chained operations without their own."""
        self._promote()
        return super().default_expire_record_after_seconds(seconds)

    def default_expire_record_after(self, duration: timedelta) -> Self:
        """Default TTL from a :class:`datetime.timedelta`."""
        self._promote()
        return super().default_expire_record_after(duration)

    def default_expire_record_at(self, when: datetime) -> Self:
        """Default TTL expressed as an absolute expiry instant."""
        self._promote()
        return super().default_expire_record_at(when)

    def default_never_expire(self) -> Self:
        """Default chained operations to never expire."""
        self._promote()
        return super().default_never_expire()

    def default_with_no_change_in_expiration(self) -> Self:
        """Default chained operations to leave the existing TTL untouched."""
        self._promote()
        return super().default_with_no_change_in_expiration()

    def default_expiry_from_server_default(self) -> Self:
        """Default chained operations to the namespace's configured TTL."""
        self._promote()
        return super().default_expiry_from_server_default()

    def _promote(self) -> None:
        """Lift the fast-path state into a full builder. Subclasses override.

        The base implementation raises — the concrete per-tier
        ``_SingleKeyWriteSegment`` subclasses override.
        """
        raise NotImplementedError("subclass must implement _promote")

    def __init__(
        self,
        client: Client,
        key: Key,
        op_type: str,
        behavior: Behavior,
        write_policy: Optional[WritePolicy],
        read_policy: Optional[ReadPolicy] = None,
        txn: Optional[Txn] = None,
        namespace_mode_resolver: NamespaceModeResolver = None,
        namespace_mode_resolver_blocking: Optional[Callable[[str], Mode]] = None,
        write_policy_sc: Optional[WritePolicy] = None,
        read_policy_sc: Optional[ReadPolicy] = None,
        sdk_client: Optional[Any] = None,
        write_policy_nr: Optional[WritePolicy] = None,
        write_policy_nr_sc: Optional[WritePolicy] = None,
    ) -> None:
        self._qb = None  # type: ignore[assignment]
        self._client_fast = client
        # Owning SDK client, forwarded on promotion so implicit batch-write
        # transactions still gate correctly for chains grown from this
        # fast segment. One attribute store on the fast ctor.
        self._sdk_client_fast = sdk_client
        self._key = key
        self._op_type_fast = op_type
        self._ops: list[Any] = []
        # Under MRT we can't reuse the session's cached write/read policies
        # (they were built without a txn), so null them here and force the
        # fast path to derive fresh policies from behavior on each execute.
        if txn is None:
            self._write_policy = write_policy
            self._read_policy = read_policy
            self._write_policy_sc = write_policy_sc
            self._read_policy_sc = read_policy_sc
            self._write_policy_nr = write_policy_nr
            self._write_policy_nr_sc = write_policy_nr_sc
        else:
            self._write_policy = None
            self._read_policy = None
            self._write_policy_sc = None
            self._read_policy_sc = None
            self._write_policy_nr = None
            self._write_policy_nr_sc = None
        self._behavior_fast = behavior
        self._txn: Optional[Txn] = txn
        self._namespace_mode_resolver = namespace_mode_resolver
        self._namespace_mode_resolver_blocking = namespace_mode_resolver_blocking
        # _dd_command_default, _dd_override, _record_delete_in_fast_ops
        # are class-level defaults; reads fall through, chained-method
        # writes shadow.

    def _apply_txn(self, policy: Any) -> Any:
        """Stamp this segment's captured txn on an outer policy in place."""
        if self._txn is not None and policy is not None:
            policy.txn = self._txn
        return policy

    def with_txn(self, txn: Optional[Txn]) -> Self:
        """Opt this write into (or out of) a specific transaction."""
        self._txn = txn
        self._write_policy = None
        self._read_policy = None
        self._write_policy_nr = None
        if self._qb is not None:
            self._qb.with_txn(txn)
        return self

    def put(self, bins: dict) -> Self:
        if self._qb is not None:
            return super().put(bins)
        ops = self._ops
        for bin_name, value in bins.items():
            ops.append(Operation.put(bin_name, value))
        return self

    def _add_op(self, op: Any) -> Self:
        if self._qb is not None:
            self._qb._operations.append(op)
        else:
            self._ops.append(op)
        return self

    def _add_modify_op(self, op: Any) -> Self:
        if self._qb is not None:
            return super()._add_modify_op(op)
        if self._retryable_fast:
            self._retryable_fast = False
            self._write_policy_r = self._write_policy
            self._write_policy_r_sc = self._write_policy_sc
            self._write_policy = self._write_policy_nr
            self._write_policy_sc = self._write_policy_nr_sc
        self._ops.append(op)
        return self

    def add_operation(self, op: Any) -> Self:
        """Append a prebuilt operation. Returns ``self`` so calls can chain.

        The operation's own ``is_idempotent`` decides whether the segment
        keeps the behavior's retryable write scope.

        See Also:
            :class:`~aerospike_sdk.Operation`, :class:`~aerospike_sdk.ListOperation`,
            :class:`~aerospike_sdk.MapOperation`, :class:`~aerospike_sdk.BitOperation`,
            :class:`~aerospike_sdk.HllOperation`, :class:`~aerospike_sdk.ExpOperation`:
            The factories that build an operation to pass here.
        """
        if not op.is_idempotent:
            return self._add_modify_op(op)
        if self._qb is not None:
            self._qb._operations.append(op)
        else:
            self._ops.append(op)
        return self

    def _retryable_policy_pair(self) -> "tuple[Optional[WritePolicy], Optional[WritePolicy]]":
        """The retryable (AP, SC) pair, wherever the modify swap left it."""
        if self._retryable_fast:
            return self._write_policy, self._write_policy_sc
        return self._write_policy_r, self._write_policy_r_sc

    def replace_only(self) -> Self:
        if self._qb is not None:
            return super().replace_only()
        self._op_type_fast = "replace_if_exists"
        return self

    def delete_record(self) -> Self:
        if self._qb is not None:
            return super().delete_record()
        self._record_delete_in_fast_ops = True
        return self._add_op(Operation.delete())

    def default_with_durable_delete(self) -> Self:
        if self._qb is not None:
            return super().default_with_durable_delete()
        self._dd_command_default = True
        return self

    def default_without_durable_delete(self) -> Self:
        if self._qb is not None:
            return super().default_without_durable_delete()
        self._dd_command_default = False
        return self

    def without_durable_delete(self) -> Self:
        if self._qb is not None:
            return super().without_durable_delete()
        self._dd_override = False
        return self

    def with_durable_delete(self) -> Self:
        if self._qb is not None:
            return super().with_durable_delete()
        self._dd_override = True
        return self

    def where(self, expression, *params):
        self._promote()
        return super().where(expression, *params)

    def expire_record_after_seconds(self, seconds):
        self._promote()
        return super().expire_record_after_seconds(seconds)

    def expire_record_after(self, duration):
        self._promote()
        return super().expire_record_after(duration)

    def expire_record_at(self, when):
        self._promote()
        return super().expire_record_at(when)

    def never_expire(self):
        self._promote()
        return super().never_expire()

    def with_no_change_in_expiration(self):
        self._promote()
        return super().with_no_change_in_expiration()

    def expiry_from_server_default(self):
        self._promote()
        return super().expiry_from_server_default()

    def ensure_generation_is(self, generation):
        self._promote()
        return super().ensure_generation_is(generation)

    def include_missing_keys(self):
        self._promote()
        return super().include_missing_keys()

    def fail_on_filtered_out(self):
        self._promote()
        return super().fail_on_filtered_out()

    def query(self, arg1, *more_keys):
        self._promote()
        return super().query(arg1, *more_keys)

    def execute_udf(self, *keys):
        self._promote()
        return super().execute_udf(*keys)

    def _start_write_verb(self, op_type, arg1, *more_keys):
        self._promote()
        return super()._start_write_verb(op_type, arg1, *more_keys)

    def _bin_name_hint(self) -> Optional[str]:
        """Name the bins whose names exceed the server's length limit.

        An over-long bin name is rejected without saying which bin it was,
        and by then the name is only reachable through the operations this
        segment built. Returns ``None`` when every name is within the limit,
        so a rejection for another reason gains no hint. Called on the error
        path only.
        """
        offenders = sorted({
            name for name in (getattr(op, "bin_name", None) for op in self._ops)
            if name is not None and len(name.encode()) > _MAX_BIN_NAME_LEN
        })
        if not offenders:
            return None
        listed = ", ".join(repr(name) for name in offenders)
        plural = "s" if len(offenders) > 1 else ""
        return (
            f"Bin name{plural} {listed} exceed"
            f"{'' if len(offenders) > 1 else 's'} the server's "
            f"{_MAX_BIN_NAME_LEN}-byte limit."
        )

    def _handle_fast_error(
        self, exc: Exception, op_type: str, key: Key,
    ) -> RecordStream:
        hint = (
            self._bin_name_hint()
            if getattr(exc, "result_code", None) in _BIN_NAME_REJECTION_CODES
            else None
        )
        pfc_exc = _convert_pnc_exception(exc, hint=hint)
        rc = pfc_exc.result_code or ResultCode.CLIENT_ERROR
        _cmd_failed(op_type, rc, pfc_exc)
        if rc == ResultCode.KEY_NOT_FOUND_ERROR:
            if op_type in _FAST_WRITES_REQUIRING_KEY:
                raise pfc_exc from exc
        elif rc != ResultCode.FILTERED_OUT:
            raise pfc_exc from exc
        # The fast path only carries writes, and a write row always reports
        # its outcome (a touch on a missing key, a filtered-out upsert).
        return RecordStream._from_error(key, rc)

    def _write_kind_fast(self) -> OpKind:
        return OpKind.WRITE_RETRYABLE if self._retryable_fast else OpKind.WRITE_NON_RETRYABLE

    def _get_write_policy(self, mode: Mode = Mode.AP) -> WritePolicy:
        """Resolve the point-write policy for *mode*, caching per mode.

        ``Behavior.get_settings`` defaults to ``Mode.AP``, so resolving without
        a mode gives an SC namespace the ``WRITES_AP`` scope: no
        ``durable_delete`` default, and ``commit_level=COMMIT_ALL``. The server
        then refuses a non-durable delete on SC outright, so the omission is
        not merely a wrong default -- it fails the operation.

        Reached only when the caller has no cached policy for the mode, which
        in practice means a txn-bound segment: binding a transaction nulls both
        cached policies to force fresh derivation.
        """
        cached = self._write_policy_sc if mode == Mode.SC else self._write_policy
        if cached is None:
            cached = self._apply_txn(to_write_policy(
                self._behavior_fast.get_settings(
                    self._write_kind_fast(), OpShape.POINT, mode)))
            # Cache into the slot for this mode; writing an SC-resolved policy
            # into the AP slot would hand AP callers SC settings.
            if mode == Mode.SC:
                self._write_policy_sc = cached
            else:
                self._write_policy = cached
        return self._apply_txn(cached)

    def _execute_blocking_fast_path(
        self,
        on_error: "Optional[OnError]" = None,
    ) -> "Optional[List[RecordResult]]":
        """Blocking fast path. Promotes to a full builder first, then defers
        to the inherited :meth:`QueryBuilder._execute_blocking_fast_path`.

        Returns a list of :class:`RecordResult` on success; ``None`` when
        the spec shape isn't eligible (caller falls back to runner-driven).
        """
        if on_error is not None:
            # Fast path requires THROW disposition; bail.
            return None
        self._promote()
        return self._qb._execute_blocking_fast_path(on_error)  # type: ignore[union-attr]
