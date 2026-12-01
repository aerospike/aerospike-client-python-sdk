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

"""Runtime-agnostic query chain layer shared by the async and sync builders.

Holds the value types (:class:`QueryHint`, operation specs), the
:class:`_QueryBuilderBase` chain core (state + chaining methods + spec
machinery — no I/O), and the tier-neutral per-bin builders
(:class:`WriteBinBuilder`, :class:`QueryBinBuilder`). Terminal dispatchers
are runtime-bound and live on the leaves: async terminals in
:mod:`aerospike_sdk.aio.operations.query`, blocking dispatch in
:mod:`aerospike_sdk.sync.operations.query_dispatch`.
"""

from __future__ import annotations

import logging
import warnings
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from typing import (
    Protocol,
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Generic,
    Iterable,
    List,
    NoReturn,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    Union,
    cast,
    overload,
)

from typing import Self

from aerospike_native import (
    BatchDeleteOp,
    BatchDeletePolicy,
    BatchPolicy,
    BatchReadOp,
    BatchReadPolicy,
    BatchUDFOp,
    BatchUDFPolicy,
    BatchWriteOp,
    BatchWritePolicy,
    BinDataType,
    BitOperation,
    BitPolicy,
    BitwiseResizeFlags,
    BitWriteFlags,
    CTX,
    Client,
    CommitLevel,
    ExpOperation,
    ExpReadFlags,
    ExpWriteFlags,
    Filter,
    FilterExpression,
    GenerationPolicy,
    GeoJSON,
    HLLWriteFlags,
    HllOperation,
    Key,
    ListOperation,
    ListOrderType,
    ListReturnType,
    ListSortFlags,
    MapOperation,
    MapOrder,
    MapPolicy,
    MapReturnType,
    MapWriteFlags,
    Operation,
    Order,
    PartitionFilter,
    QueryDuration,
    QueryPolicy,
    QueryWhereFlags,
    ReadPolicy,
    Statement,
    StringNumericType,
    StringOperation,
    StringRegexFlags,
    StringWriteFlags,
    Txn,
    WritePolicy,
)
from aerospike_native.exceptions import ResultCode


from aerospike_sdk.aio.operations.cdt_read import (
    CdtPathBuilder,
    CdtReadBuilder,
    CdtReadInvertableBuilder,
    _map_item_pairs,
    _value_list,
)
from aerospike_sdk.aio.operations.cdt_write import (
    CdtWriteBuilder,
    CdtWriteInvertableBuilder,
    _DEFAULT_MAP_POLICY,
    _UNORDERED_LIST_POLICY,
    _resolve_list_policy,
    _resolve_map_policy,
)
from aerospike_sdk.loggers import SdkLoggers
from aerospike_sdk.operations_shared import (
    NamespaceModeResolver,
    _OP_TYPE_TO_REA,
    _cmd_failed,
    _TTL_DONT_UPDATE,
    _TTL_NEVER_EXPIRE,
    _TTL_SERVER_DEFAULT,
    _WriteSegmentBuilderBase,
    _build_exp_write_flags,
    _seconds_from_timedelta,
    _seconds_until,
    _to_expiration,
    _WriteVerbs,
)
from aerospike_sdk.policy.policy_mapper import (
    resolve_durable_delete,
    to_batch_policy,
    to_query_policy,
    to_read_operate_policy,
    to_read_policy,
    to_write_policy,
)
from aerospike_sdk.prepared_ael import PreparedAel
from aerospike_sdk.server_filter import (
    bind_ael_params,
    bind_prepared_ael_params,
    filter_expression_from_ael_string,
)
from aerospike_sdk.error_strategy import (
    ErrorHandler,
    OnError,
    _ErrorDisposition,
)
from aerospike_sdk.hll_config import HllConfig
from aerospike_sdk.implicit_txn import (
    implicit_txn_enabled,
)
from aerospike_sdk.exceptions import (
    AerospikeError,
    _convert_pnc_exception,
    _convert_ranked_query_error,
    _result_code_to_exception,
)
from aerospike_sdk.policy.behavior_settings import Mode, OpKind, OpShape, Settings
from aerospike_sdk.record_result import (
    RecordResult,
    batch_failure_records_to_results,
    batch_records_to_results,
    _set_udf_result,
)
from aerospike_sdk.record_stream import RecordStream
from aerospike_sdk.metrics import usage

if TYPE_CHECKING:
    # Leaf classes, referenced here only in annotations (safe circular
    # type-time import; the leaves import this module at runtime).
    from aerospike_sdk.aio.operations.query import (  # noqa: F401
        QueryBuilder,
        WriteSegmentBuilder,
    )
    from aerospike_sdk.aio.operations.udf import UdfFunctionBuilder  # noqa: F401

log = logging.getLogger(SdkLoggers.QUERY)

_QUERY_IN_TXN_WARNING = (
    "Query executed inside a transaction will not take part in it. The server "
    "has no multi-record transaction support on the query path, so this query "
    "reads the state as it was before the transaction began: it will not see "
    "the transaction's own writes, and the rows it returns are not protected "
    "against concurrent modification at commit. Call with_txn(None) on this "
    "query to confirm that is intended and silence this warning."
)

_BACKGROUND_IN_TXN_ERROR = (
    "Background tasks cannot run inside a transaction: the server applies them "
    "to every matching record outside any transaction, so none of their writes "
    "would commit or roll back with it. Start the task from a regular session."
)

_TOP_K_MAX = 1000

_bitwise_and = BitOperation.and_
_bitwise_not = BitOperation.not_
_bitwise_or = BitOperation.or_


def _bit_policy_or_default(policy: Optional[Any]) -> Any:
    if policy is None:
        return BitPolicy(BitWriteFlags.DEFAULT)
    return policy


def _resize_flags_or_default(resize_flags: Optional[Any]) -> Any:
    if resize_flags is None:
        return BitwiseResizeFlags.DEFAULT
    return resize_flags


def _resolve_hll_flags(
    *,
    create_only: bool = False,
    update_only: bool = False,
    no_fail: bool = False,
    allow_fold: bool = False,
) -> int:
    """Compose HLL write flags from individual keyword booleans.

    ``create_only`` and ``update_only`` are mutually exclusive; passing both
    raises :class:`ValueError`. Returns an int bitmask suitable as the
    ``flags`` argument to PNC ``HllOperation.init`` / ``add`` / ``set_union``.
    """
    if create_only and update_only:
        raise ValueError(
            "create_only and update_only are mutually exclusive",
        )
    flags = int(HLLWriteFlags.DEFAULT)
    if create_only:
        flags |= int(HLLWriteFlags.CREATE_ONLY)
    if update_only:
        flags |= int(HLLWriteFlags.UPDATE_ONLY)
    if no_fail:
        flags |= int(HLLWriteFlags.NO_FAIL)
    if allow_fold:
        flags |= int(HLLWriteFlags.ALLOW_FOLD)
    return flags


@dataclass(frozen=True, kw_only=True)
class QueryHint:
    """Hint for influencing secondary index selection and query scheduling.

    Provide ``index_name`` as a soft explain hint on the server-led path. To
    bypass server-led selection and choose the access path yourself, attach an
    explicit index filter with :meth:`QueryBuilder.filter` instead.

    On clusters that support field ``44`` query selection (>= 8.2.0),
    ``allow_scans_with_where`` sets a Tier-D WHERE flag on explain. It is
    tri-state: ``None`` inherits the Behavior setting (by default the
    primary-index fallback is allowed), ``True`` allows the fallback for this
    query, ``False`` rejects it.

    .. deprecated:: 1.1.0
        ``hard_hint`` is deprecated and will be removed in a future major
        release. Operators create and drop indexes at runtime so the server
        can re-plan queries without code changes; mandating one index from
        the client defeats that. Prefer the soft ``index_name`` hint, or
        :meth:`QueryBuilder.filter` to choose the access path explicitly.

    Example::

        hint = QueryHint(
            index_name="age_idx",
            query_duration=QueryDuration.SHORT,
        )
        stream = await (
            session.query(dataset)
                .where("$.age > 30")
                .with_hint(hint)
                .execute()
        )

    Args:
        index_name: Soft index name hint (field ``21`` on explain).
        query_duration: Override ``expected_duration`` on the query policy.
        allow_scans_with_where: Tri-state override for whether a where-clause
            query may fall back to a primary-index scan. ``None`` (default)
            inherits the Behavior; ``True`` allows the fallback, ``False``
            rejects it (sets ``REQUIRE_INDEX`` on explain).
        hard_hint: Deprecated. Explain flag that requires ``index_name`` to
            be selected. Setting it emits a :class:`DeprecationWarning`.

    Raises:
        ValueError: If ``hard_hint`` is set without ``index_name``.

    Warns:
        DeprecationWarning: If ``hard_hint`` is set.

    See Also:
        :meth:`QueryBuilder.with_hint`
    """

    index_name: Optional[str] = None
    query_duration: Optional[QueryDuration] = None
    allow_scans_with_where: Optional[bool] = None
    hard_hint: bool = False

    def __post_init__(self) -> None:
        if self.hard_hint:
            if not self.index_name:
                raise ValueError("hard_hint requires index_name")
            # stacklevel=3 skips the dataclass-generated __init__ so the
            # warning points at the caller's QueryHint(...) line.
            warnings.warn(
                "QueryHint.hard_hint is deprecated and will be removed in a "
                "future major release; use the soft index_name hint or an "
                "explicit QueryBuilder.filter() instead.",
                DeprecationWarning,
                stacklevel=3,
            )


if TYPE_CHECKING:
    from aerospike_sdk.policy.behavior import Behavior

@dataclass(slots=True)
class _OperationSpec:
    """A single operation segment in a chained builder.

    Each spec captures the keys,
    accumulated bin operations, projected bins, optional filter
    expression, and the operation type for one segment in a chain.

    ``op_type`` is ``None`` for read/query segments.  For write
    segments it is one of ``"upsert"``, ``"insert"``, ``"update"``,
    ``"replace"``, ``"replace_if_exists"``, ``"delete"``, ``"touch"``,
    or ``"exists"``.

    ``put_bins`` holds the segment's leading ``put(bins)`` writes as a dict
    so the batch path can hand it to PNC whole, skipping an ``Operation``
    per bin. Every other path reads :attr:`operations`, which expands it.

    ``retryable`` is ``False`` once the segment carries an operation that is
    not idempotent (``add``, ``append``, ``prepend``, any list, map, bit,
    HLL, string, or expression modify), a generation check, or a UDF, and
    for every insert; it selects the behavior's retryable or non-retryable
    write scope.
    """

    keys: List[Key]
    op_list: List[Any] = field(default_factory=list)
    put_bins: Optional[Dict[str, Any]] = None
    bins: Optional[List[str]] = None
    filter_expression: Optional[FilterExpression] = None
    op_type: Optional[str] = None
    generation: Optional[int] = None
    ttl_seconds: Optional[int] = None
    durable_delete: Optional[bool] = None
    durable_delete_command_default: Optional[bool] = None
    contains_record_delete_op: bool = False
    retryable: bool = True
    udf_package: Optional[str] = None
    udf_function: Optional[str] = None
    udf_args: Optional[List[Any]] = None

    @property
    def operations(self) -> List[Any]:
        """All operations in order: ``put_bins`` as puts, then ``op_list``."""
        put_bins = self.put_bins
        if put_bins:
            self.op_list[:0] = [Operation.put(name, value) for name, value in put_bins.items()]
            self.put_bins = None
        return self.op_list


def _write_kind(spec: _OperationSpec) -> OpKind:
    """The behavior scope a write spec resolves; see ``_OperationSpec.retryable``."""
    return OpKind.WRITE_RETRYABLE if spec.retryable else OpKind.WRITE_NON_RETRYABLE


class _SupportsAddOperation(Protocol):
    """Structural type for builders that accept arbitrary CDT/op additions
    and can spawn write-segment chains.

    Used as the bound for :data:`_T` in :class:`QueryBinBuilder` /
    :class:`WriteBinBuilder` so mypyc can resolve ``parent.add_operation(...)``
    and ``parent._start_write_verb(...)`` statically. Concrete implementers:
    ``_QueryBuilderBase``, ``_WriteSegmentBuilderBase``.
    """

    def add_operation(self, op: Any) -> Self: ...
    def _start_write_verb(
        self, op_type: str, arg1: Any, *more_keys: Any,
    ) -> "WriteSegmentBuilder": ...


_T = TypeVar("_T", bound=_SupportsAddOperation)


class _SupportsBinWrites(Protocol):
    """Structural type for builders that collect per-bin write operations.

    Used as the bound for :data:`_W` in :class:`_BinWriteSteps`. Concrete
    implementers: ``_WriteSegmentBuilderBase`` and the background operation
    builders.
    """

    def add_operation(self, op: Any) -> Self: ...
    def _add_op(self, op: Any) -> Self: ...
    def _add_modify_op(self, op: Any) -> Self: ...
    def _expression_from_ael_string_for_ops(
        self, expression: Union[str, FilterExpression],
    ) -> FilterExpression: ...


_W = TypeVar("_W", bound=_SupportsBinWrites)




class _QueryBuilderBase:
    """State + chaining + policy factories + blocking IO shared by query builders.

    Holds all the configuration state (filters, bins, partitions, write specs,
    durable-delete flags, namespace/MRT plumbing), the policy factories that
    convert that state into PNC policy objects, and the blocking IO
    dispatchers (``execute_blocking_*``, ``_execute_*_blocking``) — they are
    sync code paths that both concrete subclasses can route to.

    Subclasses:
        - :class:`QueryBuilder` (this file): async ``execute()`` returning
          an awaitable :class:`~aerospike_sdk.record_stream.RecordStream`.
        - :class:`~aerospike_sdk.sync.operations.query.QueryBuilder`:
          sync ``execute()`` dispatching through the inherited blocking
          methods and returning
          :class:`~aerospike_sdk.sync.record_stream.RecordStream`.

    End users never construct this base directly; they get a concrete
    subclass via :meth:`~aerospike_sdk.aio.session.Session.query` or
    :meth:`~aerospike_sdk.sync.session.Session.query`.
    """

    # Op types whose single-key/batch writes require the record to exist
    # (no insert/upsert semantics). The dispatch + error-handling paths
    # consult this to decide whether ``KEY_NOT_FOUND`` is a fatal error or
    # a soft "no-op" outcome.
    _WRITES_REQUIRING_EXISTING_KEY = frozenset({"update", "replace_if_exists"})

    # Write verbs that are meaningless without at least one bin operation.
    # Delete, touch, exists and UDF segments legitimately carry none.
    _WRITES_REQUIRING_OPERATIONS = frozenset(
        {"upsert", "insert", "update", "replace", "replace_if_exists"})

    # Class-level defaults for always-virgin-at-init fields. Reads fall
    # through here until a chained method sets the instance attribute,
    # eliminating ~17 attribute writes per `session.query(key)` /
    # `session.upsert(key)` op. The bypass-check chain at the top of
    # `execute()` relies on these defaults being readable; chained
    # methods like `.bins(...)` simply assign instance attrs that
    # shadow the class default.
    _bins: Optional[List[str]] = None
    _with_no_bins: bool = False
    _filter_expression: Optional[FilterExpression] = None
    _query_hint: Optional[QueryHint] = None
    _where_ael: Optional[str] = None
    _limit: Optional[int] = None
    _order_keys: Optional[List[Tuple[str, BinDataType, Order]]] = None
    _top_k: Optional[int] = None
    _records_per_second: Optional[int] = None
    _partition_filter: Optional[PartitionFilter] = None
    _keys_selected: bool = False
    _chunk_size: Optional[int] = None
    _fail_on_filtered_out: bool = False
    _respond_all_keys: bool = False
    _op_type: Optional[str] = None
    _generation: Optional[int] = None
    _ttl_seconds: Optional[int] = None
    _durable_delete: Optional[bool] = None
    _durable_delete_command_default: Optional[bool] = None
    _record_delete_in_operations: bool = False
    # Cleared by the first non-idempotent operation queued on the segment,
    # or by a generation check; see ``_OperationSpec.retryable``.
    _operations_retryable: bool = True
    # Puts queued ahead of ``_operations``; see ``_OperationSpec.put_bins``.
    _put_bins: Optional[Dict[str, Any]] = None
    # Verb of the first write segment closed with no operations; reported
    # by ``_finalize_chain`` so the error surfaces at the terminal.
    _empty_write_verb: Optional[str] = None
    _default_filter_expression: Optional[FilterExpression] = None
    _default_ttl_seconds: Optional[int] = None
    _udf_package: Optional[str] = None
    _udf_function: Optional[str] = None
    _udf_args: Optional[List[Any]] = None
    _op_projection: Optional[List[Any]] = None
    # Set by with_txn(None): the caller explicitly opted out of any
    # transaction, so the implicit batch-write wrap must not fire either.
    _txn_opted_out: bool = False
    _default_where_ael: Optional[str] = None
    _supports_server_compiled_ael: bool = False
    _supports_query_selection: bool = False
    # Mixed-mode batch state: modes for key namespaces beyond the builder's
    # own (populated only when a batch actually spans namespaces), and
    # whether any key in the batch lands in an SC namespace.
    _batch_namespace_modes: Optional[Dict[str, Mode]] = None
    _batch_any_sc: bool = False
    # Batch commit level, resolved once per builder per (mode, retryable). A
    # chain of many single-key segments builds one row policy per segment,
    # and the behavior lookup behind each would otherwise repeat per segment.
    _batch_commit_levels: Optional[Dict[tuple, Optional[CommitLevel]]] = None
    # Row policies for plain write segments, keyed by (verb, TTL, mode,
    # retryable). A
    # chain of many single-key segments would otherwise allocate an identical
    # policy per segment.
    _plain_batch_write_policies: Optional[Dict[tuple, Optional[BatchWritePolicy]]] = None
    # Feature-usage counters. `_usage_on` stays False unless the app enabled
    # the usage group, which keeps every hook point on this path down to one
    # attribute load. `_usage_features` accumulates across chained segments
    # because finalizing a segment clears the state it was derived from.
    # `_record_on` is the per-call gate: true whenever the command count is
    # being kept (metrics on) or usage is on, so the execute paths test one
    # flag and `_record_call` splits the cold half.
    _usage_on: bool = False
    _record_on: bool = False
    _usage_features: Optional[List[str]] = None

    def __init__(
        self,
        client: Client,
        namespace: str,
        set_name: str,
        behavior: Behavior,
        cached_read_policy: Optional[ReadPolicy] = None,
        cached_write_policy: Optional[WritePolicy] = None,
        cached_read_policy_sc: Optional[ReadPolicy] = None,
        cached_write_policy_sc: Optional[WritePolicy] = None,
        cached_read_operate_policy: Optional[WritePolicy] = None,
        cached_read_operate_policy_sc: Optional[WritePolicy] = None,
        txn: Optional[Txn] = None,
        namespace_mode_resolver: NamespaceModeResolver = None,
        namespace_mode_resolver_blocking: Optional[Callable[[str], "Mode"]] = None,
        sdk_client: Optional[Any] = None,
        supports_server_compiled_ael: Optional[bool] = None,
        supports_query_selection: Optional[bool] = None,
        cached_write_policy_nr: Optional[WritePolicy] = None,
        cached_write_policy_nr_sc: Optional[WritePolicy] = None,
    ) -> None:
        """
        Initialize a QueryBuilder.

        Args:
            client: The underlying async client.
            namespace: The namespace name.
            set_name: The set name.
            behavior: The Behavior every policy this builder sends is derived from.
            cached_read_policy: Pre-computed read policy from the session.
            cached_write_policy: Pre-computed retryable write policy from
                the session; ``cached_write_policy_nr`` is its non-retryable
                counterpart, picked when a segment carries a non-idempotent
                operation.
            cached_read_operate_policy: Pre-computed policy for single-key
                operate calls that only read, from the session.
            txn: Optional active :class:`~aerospike_native.Txn` captured from
                a transactional session at construction; every policy this
                builder hands to the PNC gets stamped with it. ``None``
                means no transaction participation. Callers rarely pass
                this directly — transactional sessions thread it through
                automatically.
            namespace_mode_resolver: Optional async callable ``namespace -> Mode``
                used to apply AP vs SC behavior scopes before policies are built.
                Session-scoped builders supply this; client-only builders omit it.
            namespace_mode_resolver_blocking: Sync counterpart used by
                :meth:`execute_blocking` (the sync path bypassing asyncio).
            sdk_client: Optional owning SDK client, consulted at execute time
                for SDK-level settings (implicit batch-write transactions)
                and cluster MRT capability. ``None`` disables implicit
                transactions for this builder.
        """
        self._client = client
        self._namespace = namespace
        self._set_name = set_name
        self._behavior = behavior
        self._namespace_mode_resolver_blocking = namespace_mode_resolver_blocking
        # Mutable-list fields need per-instance copies (cannot live as
        # class defaults — first mutation would leak across instances).
        self._filter: Optional[Filter] = None
        self._operations: List[Any] = []
        self._specs: List[_OperationSpec] = []
        self._single_key: Optional[Key] = None
        self._keys: Optional[List[Key]] = None
        # All scalar / None / False fields use class-level defaults declared above.
        # Reuse session-cached policies when available; fall back to
        # computing them lazily from the behavior on first use.
        # MRT participation: when set, every policy produced by this
        # builder is stamped via _apply_txn. The cached policies can't be
        # reused under MRT because they were pre-computed without a txn, so
        # we null them out to force re-derivation from behavior.
        self._txn: Optional[Txn] = txn
        self._namespace_mode_resolver = namespace_mode_resolver
        self._namespace_mode: Optional[Mode] = None
        self._sdk_client = sdk_client
        if supports_server_compiled_ael is True:
            self._supports_server_compiled_ael = True
        elif (
            supports_server_compiled_ael is None
            and sdk_client is not None
            and sdk_client.supports_server_compiled_ael
        ):
            self._supports_server_compiled_ael = True
        if supports_query_selection is True:
            self._supports_query_selection = True
        elif (
            supports_query_selection is None
            and sdk_client is not None
            and sdk_client.supports_query_selection
        ):
            self._supports_query_selection = True
        if sdk_client is not None:
            if sdk_client._usage_on:
                self._usage_on = True
            if sdk_client._record_on:
                self._record_on = True
        if txn is None:
            self._base_read_policy: Optional[ReadPolicy] = cached_read_policy
            self._base_write_policy: Optional[WritePolicy] = cached_write_policy
            # Per-mode SC variants for bypass paths that resolve namespace
            # mode at use time and pick the right cached policy.
            self._base_read_policy_sc: Optional[ReadPolicy] = cached_read_policy_sc
            self._base_write_policy_sc: Optional[WritePolicy] = cached_write_policy_sc
            self._base_write_policy_nr: Optional[WritePolicy] = cached_write_policy_nr
            self._base_write_policy_nr_sc: Optional[WritePolicy] = cached_write_policy_nr_sc
            self._base_read_operate_policy: Optional[WritePolicy] = cached_read_operate_policy
            self._base_read_operate_policy_sc: Optional[WritePolicy] = (
                cached_read_operate_policy_sc)
        else:
            self._base_read_policy = None
            self._base_write_policy = None
            self._base_read_policy_sc = None
            self._base_write_policy_sc = None
            self._base_write_policy_nr = None
            self._base_write_policy_nr_sc = None
            self._base_read_operate_policy = None
            self._base_read_operate_policy_sc = None

    def _filter_expression_from_ael(self, ael: str) -> FilterExpression:
        return filter_expression_from_ael_string(
            ael,
            supports_server_compiled_ael=self._supports_server_compiled_ael,
        )

    def _resolve_where_filter_expression(self) -> None:
        """Materialize a pending string ``where()`` into ``_filter_expression``."""
        if self._where_ael is not None and self._filter_expression is None:
            self._filter_expression = self._filter_expression_from_ael(self._where_ael)

    def _resolve_default_filter_expression(self) -> None:
        """Materialize a pending string ``default_where()``."""
        if self._default_where_ael is not None and self._default_filter_expression is None:
            self._default_filter_expression = self._filter_expression_from_ael(
                self._default_where_ael,
            )

    def _apply_txn(self, policy: Any) -> Any:
        """Stamp this builder's captured txn on an outer policy in place.

        No-op when the builder was constructed outside a transactional
        session. Applied at every policy-construction site so the txn
        propagates uniformly without the caller touching the policy.

        Args:
            policy: A :class:`~aerospike_native.ReadPolicy`,
                :class:`~aerospike_native.WritePolicy`,
                :class:`~aerospike_native.QueryPolicy`, or
                :class:`~aerospike_native.BatchPolicy` (or ``None``).

        Returns:
            The same ``policy`` object, for fluent use.
        """
        if self._txn is not None and policy is not None:
            policy.txn = self._txn
        return policy

    def _implicit_txn_precheck(self, keys: Sequence[Key]) -> bool:
        """Cheap synchronous half of the implicit batch-write txn gate.

        The multi-key write dispatchers are inherently write-bearing, so
        the has-writes condition is implied; this checks SC namespace, no
        explicit txn (and no ``with_txn(None)`` opt-out), the setting, and
        that every key shares the builder's namespace. Callers confirm
        cluster MRT capability afterward via ``sdk_client._supports_mrt()``,
        a cached node-list read, so it only runs once the cheap conditions
        pass.
        """
        if self._txn_opted_out or not implicit_txn_enabled(
            self._sdk_client, self._txn, self._namespace_mode
        ):
            return False
        # A transaction cannot span namespaces. Wrapping is SDK-initiated,
        # so decline it for a mixed-namespace batch instead of turning a
        # request the server would answer per key into a whole-batch
        # client-side rejection. Scanned last: the checks above reject the
        # overwhelmingly common AP case before we touch the keys.
        namespace = self._namespace
        return all(key.namespace == namespace for key in keys)

    def _implicit_txn_settings(self) -> Any:
        """Live transaction settings from the owning SDK client."""
        return self._sdk_client._sdk_settings.transactions

    def _resolved_namespace_mode(self) -> Mode:
        assert self._namespace_mode is not None
        return self._namespace_mode

    # -- Mixed-mode batch resolution ------------------------------------------
    # A batch may span namespaces whose consistency modes differ (AP vs SC).
    # Mode-scoped settings must resolve per key — durable-delete defaults on
    # SC are the sharp edge — while batch-level knobs resolve with SC
    # escalation: if any key is SC, the parent policy uses SC-scoped settings.

    def _collect_extra_batch_namespaces(self) -> Optional[set]:
        """Distinct key namespaces beyond the builder's own, or ``None``.

        ``None`` (the overwhelmingly common single-namespace case) means no
        further resolution work is needed.
        """
        extra: Optional[set] = None
        namespace = self._namespace
        for spec in self._specs:
            for key in spec.keys:
                ns = key.namespace
                if ns != namespace:
                    if extra is None:
                        extra = set()
                    extra.add(ns)
        return extra

    def _mode_for_namespace(self, namespace: str) -> Mode:
        """Resolved mode for one key's namespace (falls back to the builder's)."""
        modes = self._batch_namespace_modes
        if modes is not None and namespace != self._namespace:
            mode = modes.get(namespace)
            if mode is not None:
                return mode
        return self._resolved_namespace_mode()

    def _resolved_batch_mode(self) -> Mode:
        """Mode for batch-level (parent) policy resolution.

        SC-escalated: when any key in the batch lands in an SC namespace,
        the parent policy resolves with SC-scoped settings, mirroring the
        per-record/parent split the batch wire protocol itself has.
        """
        if self._batch_any_sc:
            return Mode.SC
        return self._resolved_namespace_mode()

    def _spec_modes_mixed(self, spec: "_OperationSpec") -> bool:
        """Whether one spec's keys span both consistency modes."""
        modes = self._batch_namespace_modes
        if modes is None:
            return False
        first: Optional[Mode] = None
        for key in spec.keys:
            mode = self._mode_for_namespace(key.namespace)
            if first is None:
                first = mode
            elif mode is not first:
                return True
        return False

    def _warn_if_query_in_txn(self) -> None:
        """Warn that a dataset query cannot participate in its transaction.

        The server has no multi-record transaction support on the query
        path, so a dataset query always reads previously committed state —
        whether the transaction was passed explicitly or inherited from the
        session. Warning rather than failing is deliberate: querying for
        keys inside a transactional block and then writing those keys
        transactionally is legitimate and has to keep working.
        """
        if self._txn is not None:
            log.warning(_QUERY_IN_TXN_WARNING)

    def with_txn(self, txn: Optional[Txn]) -> Self:
        """Opt this builder into (or out of) a specific transaction.

        Overrides any transaction captured at construction. Pass ``None`` to
        opt out of an ambient transaction (useful inside a
        :class:`~aerospike_sdk.aio.transactional_session.TransactionalSession`
        when a single operation must run outside the MRT). ``None`` also
        opts a multi-key write out of implicit batch-write transactions
        (:attr:`~aerospike_sdk.policy.system_settings.TransactionSettings.implicit_batch_write_transactions`),
        guaranteeing the operation runs in no transaction at all.

        Args:
            txn: The :class:`~aerospike_native.Txn` to participate in, or
                ``None`` to run without a transaction.

        Returns:
            This builder for method chaining.

        Example::

            async with session.transaction() as tx:
                await tx.upsert(k1).bin("v").set_to(1).execute()
                # Run this one write outside the transaction:
                await tx.upsert(k2).with_txn(None).bin("v").set_to(2).execute()

        See Also:
            :attr:`aerospike_sdk.aio.session.Session.current_transaction`
        """
        self._txn = txn
        self._txn_opted_out = txn is None
        # Cached policies were built without this override — drop them so
        # subsequent policy lookups re-derive from behavior with the right
        # txn stamped on.
        self._base_read_policy = None
        self._base_write_policy = None
        self._base_read_policy_sc = None
        self._base_write_policy_sc = None
        self._base_read_operate_policy = None
        self._base_read_operate_policy_sc = None
        return self

    def bins(self, *bin_names: Union[str, Sequence[str]]) -> Self:
        """Restrict the read to a non-empty set of bin names.

        Accepts the names as varargs or as a single sequence, matching
        :meth:`with_op_projection` and the other varargs builders.

        Mutually exclusive with :meth:`with_no_bins`.

        Args:
            *bin_names: Bin names to return, either as separate arguments or
                as one sequence of names.

        Returns:
            This builder for method chaining.

        Raises:
            TypeError: If a sequence is mixed with further positional names.
            ValueError: If no bin names are given or :meth:`with_no_bins` was
                already called.

        Example::

            Restrict a query or key read to specific bins::

                stream = await session.query(users.id(1)).bins("name", "email").execute()

        See Also:
            :meth:`with_no_bins`: Metadata-only reads without bin payloads.
            :meth:`bin`: Per-bin operations (CDT, expressions).
        """
        if self._with_no_bins:
            raise ValueError("Cannot specify both 'with_no_bins' and provide a list of bin names")
        if bin_names and not isinstance(bin_names[0], str):
            if len(bin_names) > 1:
                raise TypeError("bins() takes either a single sequence of names or separate names, not both")
            names = list(bin_names[0])
        else:
            names = list(bin_names)  # type: ignore[arg-type]
        if not names:
            raise ValueError("bin_names must not be empty; use with_no_bins() for metadata-only reads")
        self._bins = names
        self._with_no_bins = False
        return self

    def with_op_projection(self, *ops: Any) -> Self:
        """Project query results through one or more read operations.

        The server applies ``ops`` to every matching record and returns the
        operation results in place of the configured bin set. Mutually
        exclusive with :meth:`bins`: when a projection is set the server
        ignores the bin list. Subsequent calls replace the previous
        projection.

        The server accepts basic ``get_bin`` / ``get_header`` ops as well as
        CDT, expression, bit, and HLL reads — for example
        ``CdtOperation.select_values("bin", [...])``.

        Args:
            *ops: One or more native ``aerospike_native`` read operations.

        Returns:
            This builder for method chaining.

        Example::

            from aerospike_sdk import CTX, CdtOperation
            stream = await (
                session.query(users)
                    .with_op_projection(
                        CdtOperation.select_values(
                            "inventory", [CTX.map_key("books")]
                        ),
                    )
                    .execute()
            )
        """
        self._op_projection = list(ops) if ops else None
        return self

    def with_no_bins(self) -> Self:
        """
        Specify that no bins should be read (header-only query).

        This method is useful when you only need to check for record existence
        or get metadata like generation numbers, without reading the actual data.

        This method cannot be used together with bins().

        Returns:
            self for method chaining.

        Raises:
            ValueError: If used together with bins().
        """
        if self._bins is not None:
            raise ValueError("Cannot specify both 'with_no_bins' and provide a list of bin names")
        self._with_no_bins = True
        self._bins = []
        return self

    def filter(self, filter_obj: Filter) -> Self:
        """Attach an explicit secondary-index filter to the query.

        The filter is authoritative: it is sent to the server unchanged as the
        index access path, bypassing server-side index selection. Any
        :meth:`where` clause on the same builder travels beside it as a
        residual filter expression. An index-selection hint
        (:attr:`QueryHint.index_name`) does not rewrite an explicit filter;
        :attr:`QueryHint.query_duration` still applies. A query carries at most
        one filter.

        Example::

            stream = await (
                session.query(customers)
                    .filter(Filter.range_by_index("idx_customer_age", 30, 65))
                    .where("$.status == 'active'")
                    .execute()
            )

        Args:
            filter_obj: The secondary-index filter to attach.

        Returns:
            This builder for method chaining.

        Raises:
            ValueError: If ``filter`` has already been called on this builder.

        See Also:
            :meth:`where`, :meth:`with_hint`
        """
        if self._filter is not None:
            raise ValueError("filter() can only be called once per query builder")
        self._filter = filter_obj
        return self

    @overload
    def where(self, expression: str, *params: Any) -> QueryBuilder: ...

    @overload
    def where(self, expression: PreparedAel, *params: Any) -> QueryBuilder: ...

    @overload
    def where(self, expression: FilterExpression) -> QueryBuilder: ...

    def where(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
    ) -> Self:
        """Apply a server-side filter for dataset queries or keyed reads that support it.

        String arguments are AEL, compiled by the server. Pass a pre-built
        :class:`~aerospike_native.FilterExpression` when constructing filters
        programmatically.

        *params* bind in one of two ways, chosen by the type of *expression*:

        - A :class:`~aerospike_sdk.PreparedAel` template takes one mapping of
          placeholder name to value and binds each value as a typed AEL
          literal, quoted and escaped. Use it for any value the application
          did not write itself.
        - A plain string is a printf template. Interpolation does not quote or
          escape, so it is no safer than an f-string; only trusted values
          belong there.

        Args:
            expression: AEL string, ``PreparedAel`` template or
                ``FilterExpression``.
            *params: One mapping of placeholder name to value for a
                ``PreparedAel``, or the printf values for a string.

        Returns:
            This builder for chaining.

        Raises:
            TypeError: If *params* accompany a ``FilterExpression``, the
                values for a ``PreparedAel`` are not one mapping, or a value
                has no AEL literal (``None`` in either form).
            ValueError: If a ``PreparedAel`` cannot bind the values, the
                string is not a valid printf format string, or ``where`` has
                already been called for this operation.

        Example::

            by_status = PreparedAel("$.status == ?status and $.score > ?min_score")

            qb = session.query(ds).where(
                by_status, {"status": status, "min_score": min_score},
            )
            qb = session.query(ds).where("$.status == 'active'")
            qb = session.query(ds).where("$.score > %d", min_score)

        See Also:
            :meth:`default_where`: Default filter for chained operations without their own.
        """
        if self._where_ael is not None or self._filter_expression is not None:
            raise ValueError("where() can only be called once per operation")
        expression = bind_ael_params(expression, params)
        if isinstance(expression, str):
            self._where_ael = expression
        else:
            self._filter_expression = expression
        return self

    def partition(self, partition_filter: PartitionFilter) -> Self:
        """Restrict the query using a PNC :class:`~aerospike_native.PartitionFilter`.

        Prefer :meth:`on_partition` or :meth:`on_partition_range` for common
        cases. A filter reused from an earlier dataset query resumes where that
        query stopped. On a key query only the filter's partition range applies:
        keys outside it are skipped before anything is sent.

        Example::

                part = PartitionFilter.by_range(0, 2048)
                stream = await session.query(users).partition(part).execute()

        Args:
            partition_filter: Built filter (all partitions, by id, by range, etc.).

        Returns:
            This builder for chaining.

        Raises:
            ValueError: At execute, on a key query, if the filter carries resume
                state (``PartitionFilter.by_key`` or progress from an earlier
                query), or if the chain also writes or calls a UDF.

        See Also:
            :meth:`on_partition_range`: Inclusive start, exclusive end partition ids.
        """
        self._partition_filter = partition_filter
        return self

    def on_partition(self, part_id: int) -> Self:
        """
        Target a specific partition for the query.

        This method restricts the query to a single partition. This can be useful
        for load balancing or when you know the data distribution across partitions.
        On a key query, keys in other partitions are skipped before anything is
        sent.

        Args:
            part_id: The partition ID to target (0-4095)

        Returns:
            self for method chaining

        Raises:
            ValueError: If part_id is out of range, or at execute if a key query
                chain also writes or calls a UDF.

        Example::

                query = session.query(dataset).on_partition(5)

        See Also:
            :meth:`on_partition_range`: Target a contiguous span of partitions.
            :meth:`partition`: Apply a pre-built partition filter.
        """
        return self.on_partition_range(part_id, part_id + 1)

    def on_partition_range(self, start_incl: int, end_excl: int) -> Self:
        """
        Target a range of partitions for the query.

        This method restricts the query to a specific range of partitions. This
        can be useful for load balancing, parallel processing, or when you know
        the data distribution across partitions.

        The partition range can only be set once per query. Subsequent calls
        with different ranges will overwrite the previous range.

        On a key query, keys outside the range are skipped before anything is
        sent, and :meth:`limit` then counts only the keys that remain.

        Args:
            start_incl: Start partition (inclusive, 0-4095)
            end_excl: End partition (exclusive, 1-4096)

        Returns:
            self for method chaining

        Raises:
            ValueError: If partition range is invalid, or at execute if a key
                query chain also writes or calls a UDF.

        Example::

                # Query partitions 0-2047 (first half)
                query = session.query(dataset).on_partition_range(0, 2048)

                # Query partitions 100-199
                query = session.query(dataset).on_partition_range(100, 200)

        See Also:
            :meth:`on_partition`: Target a single partition.
            :meth:`partition`: Apply a pre-built partition filter.
        """
        # Partition range validation
        if start_incl < 0 or start_incl >= 4096:
            raise ValueError(f"Start partition must be in range 0-4095, not {start_incl}")
        if end_excl < 1 or end_excl > 4096:
            raise ValueError(f"End partition must be in range 1-4096, not {end_excl}")
        if start_incl >= end_excl:
            raise ValueError(
                f"Start partition ({start_incl}) must be < end partition ({end_excl})"
            )

        # PartitionFilter.by_range takes (begin, count), not (begin, end):
        # convert the exclusive end bound into a partition count.
        self._partition_filter = PartitionFilter.by_range(start_incl, end_excl - start_incl)
        return self

    def chunk_size(self, chunk_size: int) -> Self:
        """Tune server-side streaming chunk size (maps to query policy ``max_records`` chunking).

        This method controls how many records are fetched per chunk from the server
        when using server-side streaming. The chunk size affects memory usage and network
        round trips (Larger values reduce round trips; smaller values bound memory per fetch).
        This is distinct from client-side pagination.

        .. important::

            Advancing between chunks is the caller's job. Iterating the stream
            yields only the chunk already loaded, so a plain ``for`` / ``async for``
            over a chunked query stops after ``chunk_size`` records and the rest
            are never fetched. Drive
            :meth:`~aerospike_sdk.record_stream.RecordStream.has_more_chunks`
            in an outer loop to read the whole result, as the example below does.

        Args:
            chunk_size: Records per chunk; must be positive.

        Returns:
            This builder for chaining.

        Raises:
            ValueError: If ``chunk_size <= 0``.

        Example::

                stream = await session.query(dataset).chunk_size(100).execute()
                try:
                    while await stream.has_more_chunks():
                        async for result in stream:
                            print(result.record.bins)
                finally:
                    stream.close()

        See Also:
            :meth:`limit`: Cap total records returned.
            :meth:`~aerospike_sdk.record_stream.RecordStream.has_more_chunks`:
            Advance to the next server chunk.
        """
        if chunk_size <= 0:
            raise ValueError(f"Chunk size must be > 0, not {chunk_size}")
        self._chunk_size = chunk_size
        return self

    def records_per_second(self, rps: int) -> Self:
        """Throttle the query to at most *rps* records per second on each server node.

        Example::

                stream = await session.query(users).records_per_second(1000).execute()

        Args:
            rps: Maximum records per second; ``0`` means unthrottled.

        Returns:
            This builder for chaining.

        See Also:
            :meth:`limit`: Cap the total records returned.
        """
        self._records_per_second = rps
        return self

    def limit(self, limit: int) -> Self:
        """Cap the total number of records the query returns.

        Once the limit is reached, the query stops. A query without a limit
        returns every matching record; there is no value that means
        "unlimited", so leave the limit unset instead.

        On a key query, only the first ``limit`` keys are read, in order across
        chained reads. A missing key still counts, so ``ids(1, 3, 5, 7)`` with
        ``limit(3)`` returns two records when key 5 does not exist.

        Example::

                stream = await session.query(users).where("$.age > 18").limit(100).execute()

        Args:
            limit: Maximum number of records to return; must be positive.

        Returns:
            This builder for chaining.

        Raises:
            ValueError: If ``limit <= 0``, or at execute if a key query chain
                also writes or calls a UDF.

        See Also:
            :meth:`chunk_size`: Records per server round trip, rather than in
            total.
        """
        if limit <= 0:
            raise ValueError(f"Limit must be > 0, not {limit}")
        self._limit = limit
        return self

    def order_by(self, bin_name: str, data_type: BinDataType, order: Order) -> Self:
        """Rank a dataset query by a bin and keep the best :meth:`top_k` records.

        Every node ranks its own matches and the client merges them, so the
        stream holds at most ``k`` records, best first. Ranking runs after the
        index filter and :meth:`where`: it decides which matches come back,
        not which records match. A record whose key bin is missing or holds
        another type ranks last in either direction.

        ``bin_name`` names a bin of the *returned* record: one listed in
        :meth:`bins`, or one a ``.bin(...)`` read returns, such as
        ``.bin("similarity").select_from(Exp.vector_distance(...))``. Pass
        ``ignore_eval_failure=True`` there so a record with no vector, or one
        of another dimension, comes back with no value and ranks last instead
        of being left out. Calling
        this again replaces every key set before; use :meth:`then_order_by`
        for a tie-breaker. Requires :meth:`top_k` and every node on server
        8.2.1 or later.

        Example::

            from aerospike_sdk import BinDataType, Exp, Order, Vector, VectorDistanceMetric

            probe = Vector([0.12, 0.88, 0.47])
            stream = await (
                session.query(products)
                    .where("$.category == 'shoes'")
                    .bin("similarity").select_from(
                        Exp.vector_distance(
                            VectorDistanceMetric.COSINE_SIMILARITY,
                            probe,
                            Exp.vector_bin("embedding"),
                        ),
                        ignore_eval_failure=True,
                    )
                    .order_by("similarity", BinDataType.DOUBLE, Order.DESC)
                    .top_k(10)
                    .execute()
            )

        Args:
            bin_name: Bin of the returned record to rank by.
            data_type: The key's type, :attr:`BinDataType.INTEGER`,
                :attr:`BinDataType.DOUBLE` or :attr:`BinDataType.BYTES`.
            order: :attr:`Order.ASC` for smallest first, :attr:`Order.DESC`
                for largest first.

        Returns:
            This builder for chaining.

        Raises:
            InvalidArgumentError: ``ResultCode.INVALID_ARGUMENT`` on a key query. At
                execute, also when :meth:`top_k` is missing, when combined
                with :meth:`limit`, :meth:`chunk_size` or :meth:`with_no_bins`,
                or when a node cannot rank, including one that joins while
                the query streams.

        See Also:
            :meth:`then_order_by`: Second key, compared when the first ties.
            :meth:`top_k`: How many ranked records to return.
        """
        self._reject_top_k_on_key_query()
        self._order_keys = [(bin_name, data_type, order)]
        return self

    def then_order_by(self, bin_name: str, data_type: BinDataType, order: Order) -> Self:
        """Add a tie-breaking key, compared only when the earlier key ties.

        A query takes at most two keys, on different bins, and the first comes
        from :meth:`order_by`, so this must follow it.

        Example::

            stream = await (
                session.query(products)
                    .order_by("rating", BinDataType.INTEGER, Order.DESC)
                    .then_order_by("price", BinDataType.DOUBLE, Order.ASC)
                    .top_k(20)
                    .execute()
            )

        Args:
            bin_name: Bin of the returned record to rank by.
            data_type: The key's type, :attr:`BinDataType.INTEGER`,
                :attr:`BinDataType.DOUBLE` or :attr:`BinDataType.BYTES`.
            order: :attr:`Order.ASC` or :attr:`Order.DESC`.

        Returns:
            This builder for chaining.

        Raises:
            InvalidArgumentError: ``ResultCode.INVALID_ARGUMENT`` on a key query or
                with no earlier :meth:`order_by`, or at execute for a third
                key or a repeated bin.

        See Also:
            :meth:`order_by`: First key, replacing any set before.
        """
        self._reject_top_k_on_key_query()
        if self._order_keys is None:
            self._raise_top_k_conflict(
                "then_order_by(...) needs an earlier order_by(...), which sets the first key"
            )
        self._order_keys.append((bin_name, data_type, order))
        return self

    def top_k(self, k: int) -> Self:
        """Return only the ``k`` best records by the :meth:`order_by` keys.

        ``k`` is the whole result's size, so :meth:`limit` and
        :meth:`chunk_size` do not apply to a ranked query.

        Example::

            stream = await (
                session.query(products)
                    .order_by("price", BinDataType.DOUBLE, Order.ASC)
                    .top_k(5)
                    .execute()
            )
            cheapest = [row.record.bins["price"] async for row in stream]

        Args:
            k: Number of records to return, from 1 to 1000.

        Returns:
            This builder for chaining.

        Raises:
            InvalidArgumentError: ``ResultCode.INVALID_ARGUMENT`` on a key query or
                when ``k`` is outside 1 to 1000, or at execute when no
                :meth:`order_by` key is set.

        See Also:
            :meth:`order_by`: The key the records are ranked by.
        """
        self._reject_top_k_on_key_query()
        if not 1 <= k <= _TOP_K_MAX:
            self._raise_top_k_conflict(f"top_k(k) must be in [1, {_TOP_K_MAX}]; got {k}")
        self._top_k = k
        return self

    def _reject_top_k_on_key_query(self) -> None:
        if self._single_key is not None or self._keys is not None or self._specs:
            self._raise_top_k_conflict(
                "order_by/top_k is only valid on a dataset query, not a key query"
            )

    def _apply_top_k(self, statement: Statement) -> None:
        """Copy the ranking onto *statement* after the checks PNC does not make.

        PNC checks each key and ``k`` when the query runs. The combinations
        below involve builder knobs it never sees, and it does not refuse
        them on every query path, so they are refused here, before any
        request.
        """
        has_order_by = self._order_keys is not None
        has_top_k = self._top_k is not None
        if not has_order_by and not has_top_k:
            return
        if has_order_by != has_top_k:
            self._raise_top_k_conflict(
                "order_by(...) and top_k(...) must be set together (both or neither); "
                f"got order_by={has_order_by}, top_k={has_top_k}"
            )
        if self._with_no_bins:
            self._raise_top_k_conflict(
                "order_by/top_k is incompatible with with_no_bins() -- "
                "Top-K needs a value to rank on"
            )
        if self._chunk_size is not None:
            self._raise_top_k_conflict(
                "order_by/top_k is incompatible with chunk_size(...) (server-side streaming); "
                f"Top-K is single-shot, its whole result is already bounded to k <= {_TOP_K_MAX}"
            )
        if self._limit is not None:
            self._raise_top_k_conflict(
                "order_by/top_k is incompatible with limit(...); top_k(k) is itself the "
                "result cap -- remove limit() when using order_by()/top_k()"
            )
        sdk_client = self._sdk_client
        if sdk_client is not None and not sdk_client.supports_query_top_k:
            # PNC refuses the same cluster, with this message, when a node that
            # cannot rank joins mid-query; both refusals must look alike.
            self._raise_top_k_conflict(
                "order_by/top_k is not supported by all nodes in the cluster"
            )
        keys = cast(List[Tuple[str, BinDataType, Order]], self._order_keys)
        statement.set_order_by(*keys[0])
        for key in keys[1:]:
            statement.then_order_by(*key)
        statement.top_k = self._top_k

    @staticmethod
    def _raise_top_k_conflict(message: str) -> NoReturn:
        raise _result_code_to_exception(
            ResultCode.INVALID_ARGUMENT, message, from_server=False,
        )

    def _query_error_converter(self) -> Callable[[Exception], AerospikeError]:
        """How this query's failures convert, at execute and while streaming.

        A ranked query reports every client refusal with ``INVALID_ARGUMENT``.
        Any other query keeps ``PARAMETER_ERROR`` for them, the code existing
        handlers match on.
        """
        if self._top_k is None:
            return _convert_pnc_exception
        return _convert_ranked_query_error

    def with_hint(self, hint: QueryHint) -> Self:
        """Attach a query hint for secondary index selection or scheduling.

        A hint can redirect which secondary index is used (``index_name``)
        or override the expected query duration (``query_duration``).
        Only one call to
        ``with_hint`` is allowed per builder.

        Example::

            stream = await (
                session.query(dataset)
                    .filter(Filter.equal("age", 30))
                    .with_hint(QueryHint(index_name="age_idx"))
                    .execute()
            )

        Args:
            hint: A :class:`QueryHint` instance.

        Returns:
            This builder for method chaining.

        Raises:
            ValueError: If ``with_hint`` has already been called on this builder.

        See Also:
            :class:`QueryHint`
        """
        if self._query_hint is not None:
            raise ValueError("with_hint() can only be called once per query builder")
        self._query_hint = hint
        return self

    def fail_on_filtered_out(self) -> Self:
        """Surface reads that fail a filter as ``FILTERED_OUT`` rows instead of omitting them.

        Applies to key-based reads with a ``where`` filter. Without this flag, a key
        whose record exists but fails the filter is absent from the stream, whether or
        not :meth:`include_missing_keys` is set. Writes always report a filtered-out
        key as a ``FILTERED_OUT`` row.

        Example::

            stream = await (
                session.query(customers.ids(20, 21, 22))
                .where("$.name == 'Tim'")
                .fail_on_filtered_out()
                .execute()
            )
            async for row in stream:
                if row.result_code == ResultCode.FILTERED_OUT:
                    print(f"{row.key.value} is not a Tim")

        Returns:
            This builder for chaining.

        See Also:
            :meth:`include_missing_keys`: Rows for keys whose record does not exist.
        """
        self._fail_on_filtered_out = True
        return self

    def include_missing_keys(self) -> Self:
        """Emit a row for each requested key whose record does not exist.

        Missing keys appear as non-OK :class:`~aerospike_sdk.record_result.RecordResult`
        entries (``KEY_NOT_FOUND_ERROR``) instead of being skipped. A key whose record
        exists but fails a ``where`` filter is a different outcome and stays omitted;
        add :meth:`fail_on_filtered_out` to surface those too.

        Example::

            stream = await (
                session.query(customers.ids(46, 47, 48))
                .include_missing_keys()
                .execute()
            )
            async for row in stream:
                if row.result_code == ResultCode.KEY_NOT_FOUND_ERROR:
                    print(f"no customer {row.key.value}")

        Returns:
            This builder for chaining.

        See Also:
            :meth:`fail_on_filtered_out`: Rows for keys whose record fails the filter.
        """
        self._respond_all_keys = True
        return self

    @overload
    def default_where(self, expression: str, *params: Any) -> QueryBuilder: ...

    @overload
    def default_where(self, expression: PreparedAel, *params: Any) -> QueryBuilder: ...

    @overload
    def default_where(self, expression: FilterExpression) -> QueryBuilder: ...

    def default_where(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
    ) -> Self:
        """Set a filter applied to any chained operation that does not call :meth:`where`.

        When a chain contains multiple operations (reads, writes, UDFs), each
        operation inherits this filter unless it supplies its own :meth:`where`.

        Example::

            stream = await (
                session.upsert(k1)
                    .bin("status").set_to("active")
                    .where(f"$.age >= {min_age}")
                .delete(k2, k3)
                .upsert(k4)
                    .bin("flag").set_to(True)
                .default_where("$.active == true")
                .execute()
            )
            # upsert(k1) keeps its own where(); the delete and
            # second upsert inherit default_where.

        Args:
            expression: AEL string, ``PreparedAel`` template or
                ``FilterExpression``.
            *params: One mapping for a ``PreparedAel``, or printf values. See
                :meth:`where` for the two binding forms.

        Returns:
            This builder for chaining.

        Raises:
            TypeError: If *params* accompany a ``FilterExpression``, or a
                value has no AEL literal.
            ValueError: If the values cannot be bound into the template.

        See Also:
            :meth:`where`: Per-operation filter on the current operation.
        """
        expression = bind_ael_params(expression, params)
        if isinstance(expression, str):
            self._default_where_ael = expression
            self._default_filter_expression = None
        else:
            self._default_where_ael = None
            self._default_filter_expression = expression
        return self

    def default_expire_record_after_seconds(self, seconds: int) -> Self:
        """Set a default TTL applied to chained operations that lack their own.

        Args:
            seconds: Time-to-live in seconds. A positive value sets an explicit
                TTL; the sentinels -1, -2, and 0 select never-expire, no-change,
                and namespace-default respectively. Not range-checked here — a
                value the client cannot represent is rejected when the write is
                built.

        Returns:
            self for method chaining.
        """
        self._default_ttl_seconds = seconds
        return self

    def default_expire_record_after(self, duration: timedelta) -> Self:
        """Set a default TTL using a :class:`datetime.timedelta`.

        Equivalent to :meth:`default_expire_record_after_seconds` with seconds
        derived from ``duration`` — applied to chained operations that lack
        their own TTL. A ``duration`` resolving to -1, -2, or 0 seconds selects
        the corresponding TTL sentinel.

        Args:
            duration: Time-to-live.

        Returns:
            self for method chaining.
        """
        self._default_ttl_seconds = _seconds_from_timedelta(duration)
        return self

    def default_expire_record_at(self, when: datetime) -> Self:
        """Set a default TTL so chained writes expire at an absolute point in time.

        A naive ``when`` is interpreted in local time; pass a timezone-aware
        ``datetime`` for explicit UTC or other zones.

        Args:
            when: Future point at which chained writes should expire.

        Returns:
            self for method chaining.

        Raises:
            ValueError: If ``when`` is not strictly in the future.
        """
        self._default_ttl_seconds = _seconds_until(when)
        return self

    def default_never_expire(self) -> Self:
        """Set the default TTL to never expire (TTL = -1)."""
        self._default_ttl_seconds = _TTL_NEVER_EXPIRE
        return self

    def default_with_no_change_in_expiration(self) -> Self:
        """Set the default to preserve each record's existing TTL (TTL = -2)."""
        self._default_ttl_seconds = _TTL_DONT_UPDATE
        return self

    def default_expiry_from_server_default(self) -> Self:
        """Set the default TTL to the namespace's server default (TTL = 0)."""
        self._default_ttl_seconds = _TTL_SERVER_DEFAULT
        return self

    def _build_dataset_query_policy(self) -> Tuple[QueryPolicy, int]:
        """Build the dataset query policy; also return the overall cap for a chunked query.

        A chunked query fetches ``chunk_size`` records per round trip, so the
        ``limit()`` total is enforced by the stream across chunks; ``0`` means
        no cap.
        """
        policy = self._apply_txn(to_query_policy(self._behavior.get_settings(
            OpKind.READ, OpShape.QUERY, self._resolved_namespace_mode())))
        if self._records_per_second is not None:
            policy.records_per_second = self._records_per_second
        if self._chunk_size is not None:
            policy.max_records = self._chunk_size
            return policy, self._limit or 0
        if self._limit is not None:
            policy.max_records = self._limit
        return policy, 0

    def _set_current_keys(
        self,
        arg1: Union[Key, List[Key]],
        *more_keys: Key,
    ) -> None:
        """Parse key argument(s) and set ``_single_key`` or ``_keys``."""
        if isinstance(arg1, list):
            if not arg1:
                raise ValueError("keys list cannot be empty")
            self._keys = list(arg1) + list(more_keys) if more_keys else arg1
        elif isinstance(arg1, Key):
            if more_keys:
                self._keys = [arg1, *more_keys]
            else:
                self._single_key = arg1
        else:
            raise TypeError(f"requires a Key or List[Key], got {type(arg1).__name__}")

    def _collect_segment_usage(self) -> None:
        """Fold the current segment's feature counters into the pending set.

        Called from the finalizers, which is the last point at which the
        segment's filter/op/flag state is still readable — they clear it
        immediately afterwards. Only reached while ``_usage_on``.
        """
        features = self._usage_features
        if features is None:
            features = self._usage_features = []
        if self._where_ael is not None or self._default_where_ael is not None:
            features.append(usage.FILTER_AEL)
        elif (
            self._filter_expression is not None
            or self._default_filter_expression is not None
        ):
            features.append(usage.FILTER_EXP)
        if self._durable_delete or self._durable_delete_command_default:
            features.append(usage.WRITE_DURABLE_DELETE)
        if self._udf_function is not None:
            features.append(usage.UDF_RECORD)
        if usage.has_cdt(self._operations):
            features.append(usage.CDT)

    def _usage_shape(self) -> str:
        """Classify the finalized builder as a point, batch or query call.

        Call after the specs are finalized. No keys means the call falls
        through to the dataset/index query path.
        """
        specs = self._specs
        if not specs:
            return usage.SHAPE_QUERY
        if len(specs) == 1 and len(specs[0].keys) == 1:
            return usage.SHAPE_POINT
        return usage.SHAPE_BATCH

    def _record_call(self, execution_mode: str, shape: str) -> None:
        """Record this user API call: the command count, and usage when on.

        Only reached while ``_record_on``, once per user API call. The
        command count and the usage flush share this boundary so the two can
        never disagree about what constitutes a call.
        """
        sdk = self._sdk_client
        if sdk is not None and sdk._cmd_count_on:
            sdk._command_counts.add(usage.COMMAND_COUNT_KEY)
        if not self._usage_on:
            return
        features = self._usage_features
        if features is None:
            features = [execution_mode, shape]
        else:
            features.append(execution_mode)
            features.append(shape)
            self._usage_features = None
        if self._filter is not None:
            features.append(usage.FILTER_SECONDARY_INDEX)
        if self._partition_filter is not None:
            features.append(usage.QUERY_PARTITION_FILTER)
        usage.record(self._sdk_client, features)

    def _finalize_current_spec(self) -> None:
        """Package the current key/ops/bins/filter/op_type state into an _OperationSpec."""
        if self._single_key is not None:
            keys = [self._single_key]
        elif self._keys is not None:
            keys = self._keys
        else:
            return
        if (
            not self._operations
            and not self._put_bins
            and self._op_type in self._WRITES_REQUIRING_OPERATIONS
            and self._empty_write_verb is None
        ):
            self._empty_write_verb = self._op_type
        if self._usage_on:
            self._collect_segment_usage()

        # Only the segment's own filter and TTL; chain defaults are applied by
        # _finalize_chain once every segment exists.
        filt = self._filter_expression
        if filt is None and self._where_ael is not None:
            self._resolve_where_filter_expression()
            filt = self._filter_expression

        # Hand off the current operations list directly; allocate a fresh
        # one for the next spec instead of copying. Arguments are positional
        # (in field order) because this runs once per chain segment and a
        # keyword call costs about twice as much.
        self._specs.append(_OperationSpec(
            keys,
            self._operations,
            self._put_bins,
            self._bins,
            filt,
            self._op_type,
            self._generation,
            self._ttl_seconds,
            self._durable_delete,
            self._durable_delete_command_default,
            self._record_delete_in_operations,
            self._operations_retryable and self._op_type != "insert",
        ))

        self._single_key = None
        self._keys = None
        self._operations = []
        self._put_bins = None
        self._bins = None
        self._with_no_bins = False
        self._filter_expression = None
        self._where_ael = None
        self._op_type = None
        self._generation = None
        self._ttl_seconds = None
        self._durable_delete = None
        self._durable_delete_command_default = None
        self._record_delete_in_operations = False
        self._operations_retryable = True

    def _finalize_chain(self) -> None:
        """Close the last segment, then give each spec the chain defaults it lacks.

        Called by every terminal that dispatches specs. Defaults resolve here
        rather than per segment so a ``default_*`` verb also covers segments
        closed before it was called. Safe to call more than once.

        Raises:
            AerospikeError: With ``PARAMETER_ERROR`` when a write segment
                carries no operations. Nothing in the chain is sent.
        """
        self._finalize_current_spec()
        if self._empty_write_verb is not None:
            raise AerospikeError(
                f"{self._empty_write_verb}() has no bins to write: add at least "
                "one bin with put() or bin() before execute()",
                result_code=ResultCode.PARAMETER_ERROR,
            )
        if (
            self._default_filter_expression is not None
            or self._default_where_ael is not None
            or self._default_ttl_seconds is not None
        ):
            self._apply_chain_defaults()
        if (
            self._specs
            and not self._keys_selected
            and (self._limit is not None or self._partition_filter is not None)
        ):
            self._select_keys()

    def _select_keys(self) -> None:
        """Narrow the chain to the keys the partition filter, then ``limit()``, allow.

        Selection is client-side and in chain order. If no key survives the
        partition filter, ``_specs`` ends up empty with ``_keys_selected`` set,
        which terminals must treat as an empty result, not a dataset query.
        """
        self._keys_selected = True
        for spec in self._specs:
            if spec.op_type is not None and spec.op_type != "exists":
                raise ValueError(
                    "limit() and partition filters on a key query cannot be "
                    "combined with a chained write or UDF call"
                )
        pf = self._partition_filter
        if pf is not None:
            if pf.digest is not None or pf.partitions is not None:
                raise ValueError(
                    "A PartitionFilter with resume state applies only to dataset "
                    "queries, not to a key query"
                )
            begin = pf.begin
            end = begin + pf.count
            for spec in self._specs:
                spec.keys = [key for key in spec.keys if begin <= key.partition_id < end]
            self._specs = [spec for spec in self._specs if spec.keys]
        remaining = self._limit
        if remaining is not None:
            for i, spec in enumerate(self._specs):
                if len(spec.keys) >= remaining:
                    spec.keys = spec.keys[:remaining]
                    del self._specs[i + 1:]
                    break
                remaining -= len(spec.keys)

    def _apply_chain_defaults(self) -> None:
        self._resolve_default_filter_expression()
        filt = self._default_filter_expression
        ttl = self._default_ttl_seconds
        for spec in self._specs:
            if spec.filter_expression is None:
                spec.filter_expression = filt
            if spec.ttl_seconds is None:
                spec.ttl_seconds = ttl

    def _set_current_keys_from_varargs(self, keys: tuple[Key, ...]) -> None:
        if len(keys) == 1:
            self._single_key = keys[0]
            self._keys = None
        else:
            self._keys = list(keys)
            self._single_key = None

    def _clear_pending_udf_state(self) -> None:
        self._udf_package = None
        self._udf_function = None
        self._udf_args = None

    def _finalize_udf_spec(self) -> None:
        if self._udf_function is None:
            return
        if self._udf_package is None:
            raise ValueError("UDF package name is required")
        if self._single_key is not None:
            keys: List[Key] = [self._single_key]
        elif self._keys is not None:
            keys = list(self._keys)
        else:
            return
        if self._usage_on:
            self._collect_segment_usage()
        self._resolve_where_filter_expression()
        udf_args: Optional[List[Any]] = (
            list(self._udf_args) if self._udf_args is not None else None
        )
        self._specs.append(_OperationSpec(
            keys=keys,
            bins=None,
            filter_expression=self._filter_expression,
            op_type="udf",
            generation=None,
            ttl_seconds=self._ttl_seconds,
            durable_delete=self._durable_delete,
            durable_delete_command_default=self._durable_delete_command_default,
            contains_record_delete_op=False,
            retryable=False,
            udf_package=self._udf_package,
            udf_function=self._udf_function,
            udf_args=udf_args,
        ))
        self._single_key = None
        self._keys = None
        self._operations = []
        self._put_bins = None
        self._bins = None
        self._with_no_bins = False
        self._filter_expression = None
        self._where_ael = None
        self._op_type = None
        self._generation = None
        self._ttl_seconds = None
        self._durable_delete = None
        self._durable_delete_command_default = None
        self._record_delete_in_operations = False
        self._operations_retryable = True
        self._clear_pending_udf_state()

    def _specs_require_sequential_run(self) -> bool:
        # A single homogeneous UDF apply (one ``execute_udf`` over many keys)
        # uses the dedicated apply-many path — already a single round-trip.
        # Every other UDF combination — multiple UDF segments, or a UDF mixed
        # with other op types — folds into one mixed batch call where each UDF
        # row becomes a ``BatchUDFOp``, matching the single-round-trip behavior
        # of every other batch.
        if len(self._specs) == 1 and self._specs[0].op_type == "udf":
            return True
        return self._specs_overlap_on_a_key()

    def _specs_overlap_on_a_key(self) -> bool:
        """True when one key appears in more than one segment of the chain.

        Batch sub-transactions against the same key are unordered server-side,
        so folding such a chain into a single batch lets a segment race an
        earlier one — a read of a key written earlier in the same chain can
        miss its own write. Those chains run segment by segment instead;
        non-overlapping chains keep the single-round-trip fold.
        """
        if len(self._specs) < 2:
            return False
        # Keys hash and compare by digest, so the common no-repeat chain is
        # cleared by one set build with no per-key string allocation.
        keys = [key for spec in self._specs for key in spec.keys]
        if len(set(keys)) == len(keys):
            return False
        # The digest folds in the set name and user key but not the
        # namespace, so confirm a match on namespace + digest.
        seen: set[tuple[str, str]] = set()
        add = seen.add
        for spec in self._specs:
            for key in spec.keys:
                ident = (key.namespace, key.digest)
                if ident in seen:
                    return True
                add(ident)
        return False

    def _spec_batch_runs(self) -> List[List["_OperationSpec"]]:
        """Split the chain into consecutive runs with no key repeated inside a run.

        Each run folds into one batch round trip and the runs execute in
        chain order, so a repeated key still sees every earlier segment's
        write. Only the repeat pays: a 64-segment chain with one shared key
        becomes two batches, not 64 single-key calls.
        """
        runs: List[List["_OperationSpec"]] = []
        run: List["_OperationSpec"] = []
        seen: set[tuple[str, str]] = set()
        for spec in self._specs:
            spec_keys = {(key.namespace, key.digest) for key in spec.keys}
            if seen & spec_keys:
                runs.append(run)
                run = []
                seen = set()
            run.append(spec)
            seen |= spec_keys
        runs.append(run)
        return runs

    def _make_batch_udf_policy(
        self, spec: _OperationSpec, mode: Optional[Mode] = None,
    ) -> Optional[BatchUDFPolicy]:
        settings = self._behavior.get_settings(
            _write_kind(spec),
            OpShape.BATCH,
            mode if mode is not None else self._resolved_namespace_mode(),
        )
        eff = resolve_durable_delete(
            settings.durable_delete,
            spec.durable_delete_command_default,
            spec.durable_delete,
        )
        commit_level = self._batch_commit_level(mode, spec.retryable)
        send_key = bool(settings.send_key)
        has_settings = (
            spec.filter_expression is not None
            or spec.ttl_seconds is not None
            or spec.durable_delete is not None
            or spec.durable_delete_command_default is not None
            or commit_level is not None
            or eff
            or send_key
        )
        if not has_settings:
            return None
        up = BatchUDFPolicy()
        up.send_key = send_key
        if spec.filter_expression is not None:
            up.filter_expression = spec.filter_expression
        if spec.ttl_seconds is not None:
            up.expiration = _to_expiration(spec.ttl_seconds)
        if commit_level is not None:
            up.commit_level = commit_level
        up.durable_delete = eff
        return up

    @staticmethod
    def _should_include_result(
        result_code: ResultCode,
        respond_all_keys: bool,
        fail_on_filtered_out: bool,
        has_write: bool = False,
    ) -> bool:
        """Decide whether to include a per-key result in the stream.

        A write row always reports its outcome: the caller named that key and
        asked to change it, so omitting the row would report success by
        omission. A read row stays opt-in, and each flag answers one
        question: ``include_missing_keys`` surfaces missing keys,
        ``fail_on_filtered_out`` surfaces keys whose record fails the filter.
        """
        if result_code == ResultCode.OK:
            return True
        if result_code == ResultCode.KEY_NOT_FOUND_ERROR:
            return has_write or respond_all_keys
        if result_code == ResultCode.FILTERED_OUT:
            return has_write or fail_on_filtered_out
        return True

    def _filtered_batch_list(
        self,
        batch_records,
        keys: Sequence[Key],
        disp: _ErrorDisposition = _ErrorDisposition.IN_STREAM,
        handler: ErrorHandler | None = None,
        op_type: Optional[str] = None,
        row_op_types: Optional[Sequence[Optional[str]]] = None,
    ) -> List[RecordResult]:
        """Filter batch records by disposition; return as a plain list.

        Same disposition semantics as :meth:`_filtered_batch_stream` (THROW
        raises on the first error, HANDLER dispatches to the callback and
        omits the entry, IN_STREAM includes errors). Returns a list so
        blocking-dispatch paths (sync collapse onto ``_blocking``) can
        skip the :class:`RecordStream` wrapping. ``keys`` is the request's
        key list, positionally parallel to ``batch_records``.
        """
        all_results = batch_records_to_results(list(batch_records), keys)
        # A folded chain carries one verb per row (rows follow segment order);
        # a homogeneous batch shares a single verb across every row.
        per_row = (
            row_op_types
            if row_op_types is not None and len(row_op_types) == len(all_results)
            else None
        )
        filtered: list[RecordResult] = []
        for i, r in enumerate(all_results):
            row_op = per_row[i] if per_row is not None else op_type
            if not r.is_ok and self._is_actionable(r.result_code, row_op):
                if disp is _ErrorDisposition.THROW:
                    raise r.to_exception()
                if disp is _ErrorDisposition.HANDLER and handler is not None:
                    handler(r.key, r.index, r.to_exception())
                    continue

            if not self._should_include_result(
                r.result_code, self._respond_all_keys, self._fail_on_filtered_out,
                has_write=row_op is not None,
            ):
                continue

            # The native client delivers a batch UDF's return value as the
            # record's ``SUCCESS`` bin; the single-key path already yields it
            # directly, so surface it the same way here.
            if row_op == "udf" and r.record is not None:
                _set_udf_result(r, r.record.bins.get("SUCCESS"))
            filtered.append(r)
        return filtered

    def _filtered_batch_stream(
        self,
        batch_records,
        keys: Sequence[Key],
        disp: _ErrorDisposition = _ErrorDisposition.IN_STREAM,
        handler: ErrorHandler | None = None,
        op_type: Optional[str] = None,
        row_op_types: Optional[Sequence[Optional[str]]] = None,
    ) -> RecordStream:
        """Convert batch records to a filtered RecordStream.

        Thin wrapper over :meth:`_filtered_batch_list` for async callers
        that hand the result back to streaming code.
        """
        return RecordStream._from_list(
            self._filtered_batch_list(
                batch_records, keys, disp, handler, op_type, row_op_types),
        )

    def _is_actionable(self, rc: ResultCode, op_type: Optional[str]) -> bool:
        """Whether *rc* should be routed through disposition logic.

        ``KEY_NOT_FOUND_ERROR`` is only actionable when the operation
        explicitly requires an existing record (update, replace_if_exists).
        ``FILTERED_OUT`` is only actionable when ``fail_on_filtered_out``
        has been set.  All other non-OK codes are always actionable.
        """
        if rc == ResultCode.KEY_NOT_FOUND_ERROR:
            return op_type in self._WRITES_REQUIRING_EXISTING_KEY
        if rc == ResultCode.FILTERED_OUT:
            return self._fail_on_filtered_out
        return True

    def _handle_error(
        self,
        key: Key,
        exc: Exception,
        disp: _ErrorDisposition,
        handler: ErrorHandler | None,
        index: int = 0,
        op_type: Optional[str] = None,
    ) -> RecordStream:
        """Route a per-key error according to the resolved disposition.

        The PNC raises ``ServerError`` for ``KEY_NOT_FOUND_ERROR`` and
        ``FILTERED_OUT`` rather than returning a sentinel. Whether these
        codes are routed through disposition depends on the operation
        context (see ``_is_actionable``). An actionable code under IN_STREAM
        is always embedded; only non-actionable codes go through
        :meth:`_should_include_result`.
        """
        pfc_exc = _convert_pnc_exception(exc)
        rc = pfc_exc.result_code or ResultCode.CLIENT_ERROR
        in_doubt = pfc_exc.in_doubt
        _cmd_failed(op_type, rc, pfc_exc, self._client)

        if self._is_actionable(rc, op_type):
            if disp is _ErrorDisposition.THROW:
                raise pfc_exc from exc
            if disp is _ErrorDisposition.HANDLER and handler is not None:
                handler(key, index, pfc_exc)
                return RecordStream._from_list([])
        elif not self._should_include_result(
            rc, self._respond_all_keys, self._fail_on_filtered_out,
            has_write=op_type is not None,
        ):
            return RecordStream._from_list([])

        return RecordStream._from_error(key, rc, in_doubt, exception=pfc_exc)

    def _handle_batch_error_list(
        self,
        keys: List[Key],
        exc: Exception,
        disp: _ErrorDisposition,
        handler: ErrorHandler | None,
    ) -> List[RecordResult]:
        """List version of :meth:`_handle_batch_error` for blocking paths.

        Raises (THROW), dispatches and returns ``[]`` (HANDLER), or returns
        one error :class:`RecordResult` per key (IN_STREAM).

        Inside an explicit transaction, a failure that left no per-key
        outcome raises whatever the disposition: the batch never ran (for
        example, its keys span namespaces), and the caller asked for the
        whole call to succeed or fail as one.
        """
        pfc_exc = _convert_pnc_exception(exc)
        rc = pfc_exc.result_code or ResultCode.CLIENT_ERROR
        in_doubt = pfc_exc.in_doubt
        _cmd_failed("batch", rc, pfc_exc, self._client)
        records = getattr(exc, "records", None)

        if disp is _ErrorDisposition.THROW or (self._txn is not None and not records):
            raise pfc_exc from exc

        if disp is _ErrorDisposition.HANDLER and handler is not None:
            for i, key in enumerate(keys):
                handler(key, i, pfc_exc)
            return []

        # A batch-wide failure carries the per-key outcomes the client
        # already knows (answered rows keep their result; unanswered rows
        # are stamped — TIMEOUT + in-doubt on client timeouts). Report
        # those instead of fanning the aggregate onto every key.
        if records:
            return batch_failure_records_to_results(records, pfc_exc)

        return [
            RecordResult(
                key=key, record=None, result_code=rc,
                in_doubt=in_doubt, index=i, exception=pfc_exc,
            )
            for i, key in enumerate(keys)
        ]

    def _handle_batch_error(
        self,
        keys: List[Key],
        exc: Exception,
        disp: _ErrorDisposition,
        handler: ErrorHandler | None,
    ) -> RecordStream:
        """Route a batch-level error according to the resolved disposition.

        When the entire batch call fails (e.g. timeout, connection error),
        we create one error result per key.
        """
        return RecordStream._from_list(
            self._handle_batch_error_list(keys, exc, disp, handler),
        )

    def _make_read_policy(
        self, spec: _OperationSpec,
    ) -> ReadPolicy:
        """Build a ``ReadPolicy`` for single-key reads."""
        if self._base_read_policy is None:
            self._base_read_policy = self._apply_txn(to_read_policy(
                self._behavior.get_settings(
                    OpKind.READ, OpShape.POINT, self._resolved_namespace_mode())))
        if spec.filter_expression is None:
            return self._base_read_policy
        rp = self._apply_txn(to_read_policy(
            self._behavior.get_settings(
                OpKind.READ, OpShape.POINT, self._resolved_namespace_mode())))
        rp.filter_expression = spec.filter_expression
        return rp

    def _read_operate_policy(self) -> WritePolicy:
        """Base ``WritePolicy`` for a single-key operate with no write verb.

        Callers pass the spec's filter and the transaction to PNC per call, so
        the base is shared across filters.
        """
        if self._base_read_operate_policy is None:
            self._base_read_operate_policy = self._apply_txn(to_read_operate_policy(
                self._behavior.get_settings(
                    OpKind.READ, OpShape.POINT, self._resolved_namespace_mode())))
        return self._base_read_operate_policy

    def _point_write_settings(self, spec: _OperationSpec) -> Settings:
        """Behavior settings for a single-key write, by the spec's retryability."""
        return self._behavior.get_settings(
            _write_kind(spec), OpShape.POINT, self._resolved_namespace_mode(),
        )

    def _plain_write_policy(self, spec: _OperationSpec, settings: Settings) -> WritePolicy:
        """The override-free ``WritePolicy`` for the spec's kind, built once per kind.

        Carries the behavior's durable-delete setting: every write sends the
        flag, so a write that removes a record's last bin tombstones it the
        same way a delete does. Only a per-call override or chain default
        leaves this policy.
        """
        base = self._base_write_policy if spec.retryable else self._base_write_policy_nr
        if base is None:
            base = self._apply_txn(to_write_policy(settings))
            if spec.retryable:
                self._base_write_policy = base
            else:
                self._base_write_policy_nr = base
        return base

    def _make_write_policy(self, spec: _OperationSpec) -> WritePolicy:
        """Build a ``WritePolicy`` for single-key writes."""
        op_type = spec.op_type or "upsert"
        rea = _OP_TYPE_TO_REA.get(op_type)
        settings = self._point_write_settings(spec)

        if (
            rea is None
            and spec.filter_expression is None
            and spec.generation is None
            and spec.ttl_seconds is None
            and spec.durable_delete is None
            and spec.durable_delete_command_default is None
            and op_type != "touch"
        ):
            return self._plain_write_policy(spec, settings)
        wp = self._apply_txn(to_write_policy(settings))
        if rea is not None:
            wp.record_exists_action = rea
        if spec.filter_expression is not None:
            wp.filter_expression = spec.filter_expression
        if spec.generation is not None:
            wp.generation_policy = GenerationPolicy.EXPECT_GEN_EQUAL
            wp.generation = spec.generation
        if spec.ttl_seconds is not None:
            wp.expiration = _to_expiration(spec.ttl_seconds)
        wp.durable_delete = self._effective_point_durable_delete(spec, settings)
        return wp

    def _make_batch_write_policy(
        self, spec: _OperationSpec, mode: Optional[Mode] = None,
    ) -> Optional[BatchWritePolicy]:
        """Build a ``BatchWritePolicy`` for multi-key batch writes.

        Carries ``record_exists_action`` so write verbs enforce record
        existence on the wire for the buffered single-spec path exactly as
        the mixed-spec and streaming paths do. *mode* scopes the
        durable-delete default to the row's namespace mode.
        """
        rea = _OP_TYPE_TO_REA.get(spec.op_type or "upsert")
        eff = self._batch_write_effective_dd(spec, mode)
        commit_level = self._batch_commit_level(mode, spec.retryable)
        send_key = self._batch_send_key(mode, spec.retryable)
        has_settings = (
            rea is not None
            or spec.filter_expression is not None
            or spec.generation is not None
            or spec.ttl_seconds is not None
            or spec.durable_delete is not None
            or spec.durable_delete_command_default is not None
            or commit_level is not None
            or send_key
            or eff
        )
        if not has_settings:
            return None
        bwp = BatchWritePolicy()
        bwp.send_key = send_key
        if rea is not None:
            bwp.record_exists_action = rea
        if spec.filter_expression is not None:
            bwp.filter_expression = spec.filter_expression
        if spec.generation is not None:
            bwp.generation_policy = GenerationPolicy.EXPECT_GEN_EQUAL
            bwp.generation = spec.generation
        if spec.ttl_seconds is not None:
            bwp.expiration = _to_expiration(spec.ttl_seconds)
        if commit_level is not None:
            bwp.commit_level = commit_level
        bwp.durable_delete = eff
        return bwp

    def _dataset_set_name(self) -> Optional[str]:
        return self._set_name or None

    def _query_explain_index_hint(self, hint: Optional[QueryHint]) -> Optional[str]:
        if hint is None:
            return None
        return hint.index_name

    def effective_allow_scans_with_where(self) -> bool:
        """Resolve whether this query may fall back to a primary-index scan.

        Applies the wire precedence: the query's hint wins when it sets
        ``allow_scans_with_where``, otherwise the resolved Behavior query
        setting, otherwise the default (allow the fallback).

        Returns:
            ``True`` if a where-clause query may fall back to a primary-index
            (full-set) scan, ``False`` if it is rejected.

        See Also:
            :attr:`QueryHint.allow_scans_with_where`
        """
        return self._effective_allow_scans_with_where(self._query_hint)

    def _effective_allow_scans_with_where(self, hint: Optional[QueryHint]) -> bool:
        """Whether a where-clause query may fall back to a primary-index scan.

        A per-query hint wins; otherwise the resolved Behavior query setting;
        otherwise the default (``True`` — allow the fallback).
        """
        if hint is not None and hint.allow_scans_with_where is not None:
            return hint.allow_scans_with_where
        resolved = self._behavior.get_settings(
            OpKind.READ, OpShape.QUERY, self._resolved_namespace_mode()
        ).allow_scans_with_where
        return resolved if resolved is not None else True

    def _query_explain_where_flags(self, hint: Optional[QueryHint]) -> Optional[int]:
        flags = QueryWhereFlags.EXPLAIN
        if not self._effective_allow_scans_with_where(hint):
            flags |= QueryWhereFlags.REQUIRE_INDEX
        if hint is not None and hint.hard_hint:
            flags |= QueryWhereFlags.HARD_HINT
        if flags == QueryWhereFlags.EXPLAIN:
            return None
        return int(flags)

    def _raise_if_filtered_out_plan(self, plan: Any) -> None:
        """Phase-1 plan with no matching records; do not run execute."""
        if plan.is_filtered_out:
            raise _result_code_to_exception(
                ResultCode.FILTERED_OUT,
                "Query plan filtered out by server",
            )

    def _use_server_query_selection(self) -> bool:
        """Route string-AEL dataset queries through PNC explain→execute (field 44)."""
        if self._where_ael is None:
            return False
        if self._filter is not None:
            return False
        return self._supports_query_selection

    def _apply_dataset_query_policy_filter(
        self,
        policy: QueryPolicy,
        *,
        use_server_query_selection: bool,
    ) -> None:
        if use_server_query_selection:
            return
        self._resolve_where_filter_expression()
        if self._filter_expression is not None:
            policy.filter_expression = self._filter_expression

    async def _run_dataset_query_async(
        self,
        policy: QueryPolicy,
        partition_filter: PartitionFilter,
        hint: Optional[QueryHint],
        statement: Statement,
        *,
        use_server_query_selection: bool,
    ) -> tuple[Any, Any | None]:
        """Run dataset query; returns (recordset, plan) when server selection was used."""
        if not use_server_query_selection:
            recordset = await self._client.query(
                statement, partition_filter, policy=policy,
            )
            return recordset, None

        assert self._where_ael is not None
        plan = await self._client.query_explain(
            self._namespace,
            self._where_ael,
            set_name=self._dataset_set_name(),
            index_name_hint=self._query_explain_index_hint(hint),
            explain_where_flags=self._query_explain_where_flags(hint),
            policy=policy,
        )
        log.debug(
            "Server query selection: explain→execute for %s.%s selection=%s index=%s",
            self._namespace,
            self._set_name,
            plan.selection,
            plan.index_name,
        )
        self._raise_if_filtered_out_plan(plan)
        recordset = await self._client.query_with_plan(
            statement, partition_filter, plan, policy=policy,
        )
        return recordset, plan

    def _run_dataset_query_blocking(
        self,
        policy: QueryPolicy,
        partition_filter: PartitionFilter,
        hint: Optional[QueryHint],
        statement: Statement,
        *,
        use_server_query_selection: bool,
    ) -> tuple[Any, Any | None]:
        if not use_server_query_selection:
            recordset = self._client.query_blocking(
                statement, partition_filter, policy=policy,
            )
            return recordset, None

        assert self._where_ael is not None
        plan = self._client.query_explain_blocking(
            self._namespace,
            self._where_ael,
            set_name=self._dataset_set_name(),
            index_name_hint=self._query_explain_index_hint(hint),
            explain_where_flags=self._query_explain_where_flags(hint),
            policy=policy,
        )
        log.debug(
            "Server query selection: explain→execute for %s.%s selection=%s index=%s",
            self._namespace,
            self._set_name,
            plan.selection,
            plan.index_name,
        )
        self._raise_if_filtered_out_plan(plan)
        recordset = self._client.query_with_plan_blocking(
            statement, partition_filter, plan, policy=policy,
        )
        return recordset, plan

    def _batch_policy_for(
        self, op_kind: "OpKind", op_shape: "OpShape",
    ) -> BatchPolicy:
        """The txn-stamped parent BatchPolicy resolved from behavior settings.

        Resolves with :meth:`_resolved_batch_mode` — SC-escalated when the
        batch spans an SC namespace — since the parent policy applies to
        every key in the batch.
        """
        return self._apply_txn(to_batch_policy(self._behavior.get_settings(
            op_kind, op_shape, self._resolved_batch_mode())))

    def _batch_write_policy_for(self, specs: Sequence[_OperationSpec]) -> BatchPolicy:
        """Parent ``BatchPolicy`` for a batch carrying writes.

        The parent's retry budget covers every row, so it is retryable only
        when every row is; each row's own policy still resolves its own kind.
        """
        kind = OpKind.WRITE_RETRYABLE
        for spec in specs:
            if not spec.retryable:
                kind = OpKind.WRITE_NON_RETRYABLE
                break
        return self._batch_policy_for(kind, OpShape.BATCH)

    def bin(self, bin_name: str) -> QueryBinBuilder[QueryBuilder]:
        """Start a bin-level read operation.

        Returns a :class:`QueryBinBuilder` for specifying how to read from
        the named bin (simple get, CDT navigation, or expression read).

        Args:
            bin_name: The bin to operate on.

        Returns:
            A QueryBinBuilder for method chaining.

        Example::

            rs = await (
                session.query(users.id(1))
                .bin("settings").on_map_key("theme").get_values()
                .bin("age").get()
                .execute()
            )
        """
        return QueryBinBuilder(cast("QueryBuilder", self), bin_name)

    def add_operation(self, op: Any) -> Self:
        """Append a read operation. Returns ``self`` so calls can chain."""
        self._operations.append(op)
        return self

    def query(
        self,
        arg1: Union[Key, List[Key]],
        *more_keys: Key,
    ) -> Self:
        """Chain another query with new key(s) for batch/point stacking.

        Finalizes the current query segment and begins a new one with
        the given key(s).  Each segment can have its own bins, operations,
        and filter expression.  Dataset (index) queries cannot be stacked.

        Args:
            arg1: A single :class:`Key` or a ``List[Key]``.
            *more_keys: Additional keys (varargs).

        Returns:
            ``self`` for method chaining.

        Raises:
            ValueError: If the current query is a dataset query (no keys).

        Example::

            rs = await (
                session.query(users.ids(1, 2, 3))
                .bin("map").get()
                .query(users.ids(4, 5, 6))
                .bin("name").get()
                .execute()
            )
        """
        self._reject_dataset_stacking()
        self._finalize_current_spec()
        self._op_type = None
        self._set_current_keys(arg1, *more_keys)
        return self

    def execute_udf(self, *keys: Key) -> "UdfFunctionBuilder":
        """Finalize the current segment and chain a UDF execution on *keys*.

        The current read or write segment is packaged as-is; the returned
        builder targets the new key(s), and the whole chain still executes
        as one batch when the terminal ``execute()`` runs. Call
        ``function(package, name)`` next.

        Args:
            *keys: One or more :class:`~aerospike_sdk.Key` targets for the
                UDF segment.

        Returns:
            A ``UdfFunctionBuilder`` — call ``function`` next.

        Raises:
            ValueError: If no keys are provided, or if the current query is a
                dataset (index) query, which cannot be stacked.

        Example::

            rs = await (
                session.query(users.id(1))
                .bin("name").get()
                .execute_udf(users.id(2))
                .function("my_module", "my_fn")
                .execute()
            )

        See Also:
            :meth:`~aerospike_sdk.aio.session.Session.execute_udf`: Start a
                chain with a UDF instead.
        """
        if not keys:
            raise ValueError("At least one key is required")
        self._reject_dataset_stacking()
        self._finalize_current_spec()
        self._set_current_keys_from_varargs(keys)
        return self._udf_function_builder_cls(self)

    def _reject_dataset_stacking(self) -> None:
        # A dataset query never becomes a spec, so a segment chained onto it
        # would inherit its filter, projection, and ops while the query itself
        # is dropped at execute().
        if self._single_key is None and self._keys is None and not self._specs:
            raise ValueError(
                "Dataset (index) queries cannot be stacked. "
                "Query stacking is only supported for key-based queries."
            )

    # Bound by the async leaf module to its write-segment class (the sync
    # leaf overrides `_start_write_segment` outright, constructing its own
    # segment type). Same pattern as
    # ``_WriteSegmentBuilderBase._bin_builder_cls``.
    _write_segment_cls: type

    # Bound by each tier's udf module to its UdfFunctionBuilder class, so
    # the `execute_udf` chain transition stays runtime-agnostic here while
    # returning the right tier's builder. Same pattern as
    # ``_write_segment_cls``.
    _udf_function_builder_cls: type

    def _start_write_segment(
        self,
        op_type: str,
        arg1: Union[Key, List[Key]],
        *more_keys: Key,
    ) -> "WriteSegmentBuilder":
        """Finalize current spec, set up a write segment, return builder.

        Unchecked: session entry points open fresh builders here, while a
        write verb on an existing query goes through :meth:`_start_write_verb`.
        """
        self._finalize_current_spec()
        self._op_type = op_type
        self._set_current_keys(arg1, *more_keys)
        return self._write_segment_cls(self)

    def _start_write_verb(
        self, op_type: str, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> WriteSegmentBuilder:
        self._reject_dataset_stacking()
        return self._start_write_segment(op_type, arg1, *more_keys)

    def _build_statement(self) -> Statement:
        """Build a Statement object from the builder configuration."""
        bins = self._bins
        statement = Statement(self._namespace, self._set_name, bins)
        if self._filter is not None:
            statement.filters = [self._filter]
        if self._op_projection is not None:
            statement.set_operations(self._op_projection)
        return statement

    def _build_dataset_read_statement(self) -> Statement:
        """Statement for a foreground dataset query.

        Bin-level read ops queued through ``.bin(...)`` join any explicit
        :meth:`with_op_projection` ops as the server-side ops projection.
        Background tasks keep :meth:`_build_statement`, whose write ops travel
        beside the statement rather than inside it.
        """
        statement = self._build_statement()
        if self._operations:
            projection = list(self._op_projection) if self._op_projection else []
            statement.set_operations(projection + list(self._operations))
        self._apply_top_k(statement)
        return statement

    def _make_udf_write_policy(self, spec: _OperationSpec) -> WritePolicy:
        settings = self._point_write_settings(spec)
        wp = self._apply_txn(to_write_policy(settings))
        wp.durable_delete = resolve_durable_delete(
            settings.durable_delete,
            spec.durable_delete_command_default,
            spec.durable_delete,
        )
        if spec.filter_expression is not None:
            wp.filter_expression = spec.filter_expression
        if spec.ttl_seconds is not None:
            wp.expiration = _to_expiration(spec.ttl_seconds)
        return wp

    def _effective_point_durable_delete(
        self, spec: _OperationSpec, settings: Settings,
    ) -> bool:
        if spec.op_type == "touch":
            return False
        return resolve_durable_delete(
            settings.durable_delete,
            spec.durable_delete_command_default,
            spec.durable_delete,
        )

    def _batch_write_effective_dd(
        self, spec: _OperationSpec, mode: Optional[Mode] = None,
    ) -> bool:
        """Effective durable-delete for one batch row.

        *mode* is the row's namespace mode; ``None`` falls back to the
        builder's resolved mode (single-namespace batches).
        """
        bset = self._behavior.get_settings(
            _write_kind(spec), OpShape.BATCH,
            mode if mode is not None else self._resolved_namespace_mode(),
        )
        return resolve_durable_delete(
            bset.durable_delete,
            spec.durable_delete_command_default,
            spec.durable_delete,
        )

    def _batch_commit_level(
        self, mode: Optional[Mode] = None, retryable: bool = True,
    ) -> Optional[CommitLevel]:
        """Resolved commit level for a batch write row, or ``None`` to keep the default.

        The behavior's commit level applies to batch writes exactly as it does
        to point writes. Core's batch sub-policy default is already
        ``COMMIT_ALL``, so a resolved ``COMMIT_ALL`` (or an unset SC value)
        needs no explicit set — returning ``None`` lets the row keep the
        zero-allocation no-policy fast path. Only a non-default level (e.g.
        ``COMMIT_MASTER``) is threaded through.
        """
        if mode is None:
            mode = self._resolved_namespace_mode()
        cache = self._batch_commit_levels
        if cache is None:
            cache = self._batch_commit_levels = {}
        cache_key = (mode is Mode.SC, retryable)
        if cache_key in cache:
            return cache[cache_key]
        cl = self._behavior.get_settings(
            OpKind.WRITE_RETRYABLE if retryable else OpKind.WRITE_NON_RETRYABLE,
            OpShape.BATCH, mode,
        ).commit_level
        if cl is None or cl == CommitLevel.COMMIT_ALL:
            cl = None
        cache[cache_key] = cl
        return cl

    def _batch_send_key(self, mode: Optional[Mode] = None, retryable: bool = True) -> bool:
        """Whether a batch write row stores the user key, per the behavior.

        The batch policy has no ``send_key`` of its own: each row policy
        carries one, so a row built without it never stores the key.
        """
        return bool(self._behavior.get_settings(
            OpKind.WRITE_RETRYABLE if retryable else OpKind.WRITE_NON_RETRYABLE,
            OpShape.BATCH,
            mode if mode is not None else self._resolved_namespace_mode(),
        ).send_key)

    def _make_batch_delete_policy(
        self, spec: _OperationSpec, mode: Optional[Mode] = None,
    ) -> Optional[BatchDeletePolicy]:
        """Build a ``BatchDeletePolicy`` for multi-key batch deletes.

        *mode* scopes the durable-delete default to the row's namespace mode.
        """
        eff = self._batch_write_effective_dd(spec, mode)
        commit_level = self._batch_commit_level(mode, spec.retryable)
        send_key = self._batch_send_key(mode, spec.retryable)
        has_settings = (
            spec.filter_expression is not None
            or spec.generation is not None
            or spec.durable_delete is not None
            or spec.durable_delete_command_default is not None
            or commit_level is not None
            or eff
            or send_key
        )
        if not has_settings:
            return None
        bdp = BatchDeletePolicy()
        bdp.send_key = send_key
        if spec.filter_expression is not None:
            bdp.filter_expression = spec.filter_expression
        if spec.generation is not None:
            bdp.generation_policy = GenerationPolicy.EXPECT_GEN_EQUAL
            bdp.generation = spec.generation
        if commit_level is not None:
            bdp.commit_level = commit_level
        bdp.durable_delete = eff
        return bdp

    def _spec_to_batch_ops(
        self, spec: _OperationSpec,
    ) -> list:
        """Convert one spec into a list of ``BatchReadOp`` / ``BatchWriteOp``
        / ``BatchDeleteOp`` objects for the PNC mixed-batch API.

        Write-family row policies are mode-scoped (SC defaults durable
        delete), so when the batch spans namespaces the policy is resolved
        per row's mode — at most one policy object per mode per spec. The
        single-namespace case keeps the one-policy-shared-by-all-rows shape.
        """
        ops: list = []
        op_type = spec.op_type
        mixed = self._batch_namespace_modes is not None

        if op_type is None:
            brp = self._make_batch_read_policy(spec)
            for key in spec.keys:
                if spec.operations:
                    ops.append(BatchReadOp(key, operations=list(spec.operations), policy=brp))
                else:
                    ops.append(BatchReadOp(key, bins=spec.bins, policy=brp))
        elif op_type == "delete":
            if mixed:
                per_mode = {
                    mode: self._make_batch_delete_policy(spec, mode)
                    for mode in (Mode.AP, Mode.SC)
                }
                for key in spec.keys:
                    bdp = per_mode[self._mode_for_namespace(key.namespace)]
                    ops.append(BatchDeleteOp(key, policy=bdp))
            else:
                bdp = self._make_batch_delete_policy(spec)
                for key in spec.keys:
                    ops.append(BatchDeleteOp(key, policy=bdp))
        elif op_type == "touch":
            touch_ops = [Operation.touch()]
            if mixed:
                per_mode = {
                    mode: self._make_batch_write_policy_mixed(spec, mode)
                    for mode in (Mode.AP, Mode.SC)
                }
                for key in spec.keys:
                    bwp = per_mode[self._mode_for_namespace(key.namespace)]
                    ops.append(BatchWriteOp(key, touch_ops, policy=bwp))
            else:
                bwp = self._make_batch_write_policy_mixed(spec)
                for key in spec.keys:
                    ops.append(BatchWriteOp(key, touch_ops, policy=bwp))
        elif op_type == "exists":
            brp = self._make_batch_read_policy(spec)
            for key in spec.keys:
                ops.append(BatchReadOp(key, bins=[], policy=brp))
        elif op_type == "udf":
            pkg, fn, udf_args = spec.udf_package, spec.udf_function, spec.udf_args
            if mixed:
                per_mode = {
                    mode: self._make_batch_udf_policy(spec, mode)
                    for mode in (Mode.AP, Mode.SC)
                }
                for key in spec.keys:
                    up = per_mode[self._mode_for_namespace(key.namespace)]
                    ops.append(BatchUDFOp(key, pkg, fn, udf_args, policy=up))
            else:
                up = self._make_batch_udf_policy(spec)
                for key in spec.keys:
                    ops.append(BatchUDFOp(key, pkg, fn, udf_args, policy=up))
        else:
            write_ops = spec.op_list
            put_bins = spec.put_bins
            if mixed:
                per_mode = {
                    mode: self._make_batch_write_policy_mixed(spec, mode)
                    for mode in (Mode.AP, Mode.SC)
                }
                for key in spec.keys:
                    bwp = per_mode[self._mode_for_namespace(key.namespace)]
                    ops.append(BatchWriteOp(key, write_ops, policy=bwp, bins=put_bins))
            else:
                bwp = self._make_batch_write_policy_mixed(spec)
                for key in spec.keys:
                    ops.append(BatchWriteOp(key, write_ops, policy=bwp, bins=put_bins))
        return ops

    @staticmethod
    def _make_batch_read_policy(
        spec: _OperationSpec,
    ) -> Optional[BatchReadPolicy]:
        """Build a ``BatchReadPolicy`` from per-spec settings."""
        if spec.filter_expression is None:
            return None
        brp = BatchReadPolicy()
        brp.filter_expression = spec.filter_expression
        return brp

    def _make_batch_write_policy_mixed(
        self,
        spec: _OperationSpec,
        mode: Optional[Mode] = None,
    ) -> Optional[BatchWritePolicy]:
        """Build a ``BatchWritePolicy`` that includes ``record_exists_action``
        for use in mixed-batch calls.

        *mode* scopes the durable-delete default to the row's namespace mode.
        """
        if (
            spec.filter_expression is None
            and spec.generation is None
            and spec.durable_delete is None
            and spec.durable_delete_command_default is None
            and not spec.contains_record_delete_op
        ):
            cache = self._plain_batch_write_policies
            if cache is None:
                cache = self._plain_batch_write_policies = {}
            cache_key = (spec.op_type, spec.ttl_seconds, mode, spec.retryable)
            if cache_key in cache:
                return cache[cache_key]
            bwp = cache[cache_key] = self._build_batch_write_policy(spec, mode)
            return bwp
        return self._build_batch_write_policy(spec, mode)

    def _build_batch_write_policy(
        self,
        spec: _OperationSpec,
        mode: Optional[Mode],
    ) -> Optional[BatchWritePolicy]:
        op_type = spec.op_type or "upsert"
        rea = _OP_TYPE_TO_REA.get(op_type)
        eff = self._batch_write_effective_dd(spec, mode)
        commit_level = self._batch_commit_level(mode, spec.retryable)
        send_key = self._batch_send_key(mode, spec.retryable)
        has_settings = (
            rea is not None
            or spec.filter_expression is not None
            or spec.generation is not None
            or spec.ttl_seconds is not None
            or spec.durable_delete is not None
            or spec.durable_delete_command_default is not None
            or commit_level is not None
            or send_key
            or eff
        )
        if not has_settings:
            return None
        bwp = BatchWritePolicy()
        bwp.send_key = send_key
        if rea is not None:
            bwp.record_exists_action = rea
        if spec.filter_expression is not None:
            bwp.filter_expression = spec.filter_expression
        if spec.generation is not None:
            bwp.generation_policy = GenerationPolicy.EXPECT_GEN_EQUAL
            bwp.generation = spec.generation
        if spec.ttl_seconds is not None:
            bwp.expiration = _to_expiration(spec.ttl_seconds)
        if commit_level is not None:
            bwp.commit_level = commit_level
        bwp.durable_delete = eff
        return bwp


class _BinWriteSteps(Generic[_W]):
    """Per-bin write steps shared by :class:`WriteBinBuilder` and the background bin builder.

    Each step appends an operation on ``_bin`` to the parent builder and
    returns the parent, which must satisfy :class:`_SupportsBinWrites`.
    """

    __slots__ = ()

    _parent: _W
    _bin: str

    # -- Scalar writes --------------------------------------------------------

    def set_to(self, value: Any) -> _W:
        """Set the bin to *value* (``Operation.put``)."""
        return self._parent._add_op(Operation.put(self._bin, value))

    def set_to_geo_json(self, geo_json: str) -> _W:
        """Set the bin to a GeoJSON value from its string form.

        The bin's server-side particle type is GEOJSON, not STRING. Equivalent
        to ``set_to(GeoJSON(geo_json))`` but reads naturally for spatial data.

        Args:
            geo_json: A GeoJSON string (e.g. a Point, Polygon, or AeroCircle).

        Returns:
            The parent builder, for chaining.
        """
        return self._parent._add_op(Operation.put(self._bin, GeoJSON(geo_json)))

    def add(self, value: Any) -> _W:
        """Add a numeric *value* to the bin (``Operation.add``)."""
        return self._parent._add_modify_op(Operation.add(self._bin, value))

    def append(self, value: str) -> _W:
        """String append (``Operation.append``)."""
        return self._parent._add_modify_op(Operation.append(self._bin, value))

    def prepend(self, value: str) -> _W:
        """String prepend (``Operation.prepend``)."""
        return self._parent._add_modify_op(Operation.prepend(self._bin, value))

    def remove(self) -> _W:
        """Drop the bin (write ``None``)."""
        return self._parent._add_op(Operation.put(self._bin, None))

    def get(self) -> _W:
        """Return the bin value after writes complete (``Operation.get_bin``)."""
        return self._parent._add_op(Operation.get_bin(self._bin))

    # -- CDT list structural operations ---------------------------------------

    def list_add(
        self, value: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
    ) -> _W:
        """Add *value* to an ordered list (sorted insert).

        Args:
            value: Element to insert in sorted order.
            unique: Reject if the value already exists in the list.
            bounded: Reject if index is beyond the current list bounds.
            no_fail: Do not raise on write failures.

        Returns:
            The parent builder, for chaining.
        """
        policy = _resolve_list_policy(
            ListOrderType.ORDERED, unique=unique, bounded=bounded,
            no_fail=no_fail,
        )
        return self._parent.add_operation(
            ListOperation.append(self._bin, value, policy),
        )

    def list_append(
        self, value: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
    ) -> _W:
        """Append *value* to the end of an unordered list.

        Args:
            value: Value to append.
            unique: Reject if the value already exists in the list.
            bounded: Reject if index is beyond the current list bounds.
            no_fail: Do not raise on write failures.

        Example::
            .bin("tags").list_append(value="python")
        """
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded, no_fail=no_fail,
        )
        return self._parent.add_operation(
            ListOperation.append(self._bin, value, policy),
        )

    # -- Collection-level map -------------------------------------------------

    def map_clear(self) -> _W:
        """Remove all entries from the map bin.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(MapOperation.clear(self._bin))

    def map_size(self) -> _W:
        """Return the map element count (read within operate).

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(MapOperation.size(self._bin))

    def map_upsert_items(
        self, items: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> _W:
        """Put multiple map entries (create or update each key).

        Args:
            items: Mapping or sequence of ``(key, value)`` pairs.
            order: Map key order for the policy.
            persist_index: Maintain a persistent index on the map.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Example::
            .bin("settings").map_upsert_items({"theme": "dark", "lang": "en"})
        """
        pairs = _map_item_pairs(items)
        policy = _resolve_map_policy(
            MapWriteFlags.DEFAULT,
            order=order, persist_index=persist_index,
            no_fail=no_fail, partial=partial,
        )
        return self._parent.add_operation(
            MapOperation.put_items(self._bin, pairs, policy),
        )

    def map_insert_items(
        self, items: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> _W:
        """Put map entries only for keys that do not yet exist.

        Args:
            items: Mapping or sequence of ``(key, value)`` pairs.
            order: Map key order for the policy.
            persist_index: Maintain a persistent index on the map.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.
        """
        pairs = _map_item_pairs(items)
        policy = _resolve_map_policy(
            MapWriteFlags.CREATE_ONLY,
            order=order, persist_index=persist_index,
            no_fail=no_fail, partial=partial,
        )
        return self._parent.add_operation(
            MapOperation.put_items(self._bin, pairs, policy),
        )

    def map_update_items(
        self, items: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> _W:
        """Update existing map entries only (no new keys).

        Args:
            items: Key-value pairs to update for existing keys only.
            order: Map key order for the policy.
            persist_index: Maintain a persistent index on the map.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder, for chaining.
        """
        pairs = _map_item_pairs(items)
        policy = _resolve_map_policy(
            MapWriteFlags.UPDATE_ONLY,
            order=order, persist_index=persist_index,
            no_fail=no_fail, partial=partial,
        )
        return self._parent.add_operation(
            MapOperation.put_items(self._bin, pairs, policy),
        )

    def map_create(self, order: MapOrder) -> _W:
        """Create an empty map with the given key order.

        Args:
            order: Map key sort order.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(MapOperation.create(self._bin, order))

    def map_set_policy(self, order: MapOrder) -> _W:
        """Set map sort order policy without changing entries.

        Args:
            order: Map key sort order policy.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            MapOperation.set_map_policy(self._bin, MapPolicy(order, None)),
        )

    # -- Collection-level list ------------------------------------------------

    def list_clear(self) -> _W:
        """Remove all elements from the list bin.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(ListOperation.clear(self._bin))

    def list_sort(
        self, flags: ListSortFlags = ListSortFlags.DEFAULT,
    ) -> _W:
        """Sort the list bin.

        Args:
            flags: Sort behavior flags.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(ListOperation.sort(self._bin, flags))

    def list_size(self) -> _W:
        """Return the list element count (read within operate).

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(ListOperation.size(self._bin))

    def list_join(self, separator: Optional[str] = None) -> _W:
        """Concatenate the string items of the list (read within operate).

        The list must hold only strings; any other element type fails with
        ``PARAMETER_ERROR``. An empty list joins to an empty string. The
        inverse of :meth:`str_split`.

        Args:
            separator: Inserted between consecutive items. ``None`` = no
                separator.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(ListOperation.join(self._bin, separator))

    def list_append_items(
        self, items: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> _W:
        """Append values to an unordered list.

        Args:
            items: Values to append.
            unique: Reject items that already exist in the list.
            bounded: Reject inserts beyond the current list bounds.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.
        """
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded,
            no_fail=no_fail, partial=partial,
        )
        return self._parent.add_operation(
            ListOperation.append_items(self._bin, items, policy),
        )

    def list_add_items(
        self, items: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> _W:
        """Insert values into an ordered list (sorted positions).

        Args:
            items: Sequence of values to insert in sorted order.
            unique: Reject items that already exist in the list.
            bounded: Reject inserts beyond the current list bounds.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder, for chaining.
        """
        policy = _resolve_list_policy(
            ListOrderType.ORDERED, unique=unique, bounded=bounded,
            no_fail=no_fail, partial=partial,
        )
        return self._parent.add_operation(
            ListOperation.append_items(self._bin, items, policy),
        )

    def list_create(
        self, order: ListOrderType, *, pad: bool = True, persist_index: bool = False,
    ) -> _W:
        """Create an empty list with the given order.

        Args:
            order: List element order.
            pad: When creating through a context path, allow the target index
                to leave a gap, filling the skipped entries with ``None``.
                Defaults to ``True``. Has no effect on a top-level list,
                which has no context element to carry the flag.
            persist_index: Whether to persist element indices.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            ListOperation.create(self._bin, order, pad, persist_index),
        )

    def list_set_order(self, order: ListOrderType) -> _W:
        """Set list sort order without changing elements.

        Args:
            order: List element order.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(ListOperation.set_order(self._bin, order))

    # -- Index-based list (whole-bin) ----------------------------------------

    def list_insert(
        self, index: int, value: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
    ) -> _W:
        """Insert *value* at *index* in an unordered list.

        Args:
            index: List index (0-based; negative counts from the end).
            value: Element to insert.
            unique: Reject if the value already exists in the list.
            bounded: Reject if index is beyond the current list bounds.
            no_fail: Do not raise on write failures.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_append`, :meth:`QueryBinBuilder.list_get`
        """
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded, no_fail=no_fail,
        )
        return self._parent.add_operation(
            ListOperation.insert(self._bin, index, value, policy),
        )

    def list_insert_items(
        self, index: int, items: Sequence[Any],
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> _W:
        """Insert a sequence of values starting at *index*.

        Args:
            index: List index at which to insert the first element.
            items: Values to insert in order.
            unique: Reject items that already exist in the list.
            bounded: Reject inserts beyond the current list bounds.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_insert`, :meth:`list_append_items`
        """
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded,
            no_fail=no_fail, partial=partial,
        )
        return self._parent.add_operation(
            ListOperation.insert_items(self._bin, index, items, policy),
        )

    def list_set(self, index: int, value: Any) -> _W:
        """Replace the element at *index* with *value*.

        Args:
            index: List index (0-based; negative counts from the end).
            value: New element value.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_get`
        """
        return self._parent.add_operation(ListOperation.set(self._bin, index, value))

    def list_increment(self, index: int, value: int = 1) -> _W:
        """Add *value* to the numeric element at *index* (default increment is ``1``).

        Args:
            index: List index (0-based; negative counts from the end).
            value: Amount to add; ``1`` uses a dedicated server path.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_set`
        """
        if value == 1:
            return self._parent.add_operation(
                ListOperation.increment_by_one(self._bin, index),
            )
        return self._parent.add_operation(
            ListOperation.increment(
                self._bin, index, value, _UNORDERED_LIST_POLICY,
            ),
        )

    def list_remove(self, index: int) -> _W:
        """Remove the element at *index*.

        Args:
            index: List index (0-based; negative counts from the end).

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_remove_range`
        """
        return self._parent.add_operation(ListOperation.remove(self._bin, index))

    def list_remove_range(
        self, index: int, count: Optional[int] = None,
    ) -> _W:
        """Remove *count* elements starting at *index*, or all from *index* onward.

        Args:
            index: Starting list index.
            count: Number of elements to remove; ``None`` removes through the end.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_remove`
        """
        if count is None:
            op = ListOperation.remove_range_from(self._bin, index)
        else:
            op = ListOperation.remove_range(self._bin, index, count)
        return self._parent.add_operation(op)

    def list_pop(self, index: int) -> _W:
        """Remove and return the element at *index* (read in the operate result).

        Args:
            index: List index (0-based; negative counts from the end).

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_pop_range`
        """
        return self._parent.add_operation(ListOperation.pop(self._bin, index))

    def list_pop_range(
        self, index: int, count: Optional[int] = None,
    ) -> _W:
        """Pop *count* elements from *index*, or from *index* through the end.

        Args:
            index: Starting list index.
            count: Number of elements; ``None`` pops through the end.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_pop`
        """
        if count is None:
            op = ListOperation.pop_range_from(self._bin, index)
        else:
            op = ListOperation.pop_range(self._bin, index, count)
        return self._parent.add_operation(op)

    def list_trim(self, index: int, count: int) -> _W:
        """Keep only *count* elements starting at *index*; remove the rest.

        Args:
            index: Starting list index of the range to keep.
            count: Number of elements to keep.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`list_remove_range`
        """
        return self._parent.add_operation(
            ListOperation.trim(self._bin, index, count),
        )

    # -- HyperLogLog ----------------------------------------------------------

    def hll_init(
        self,
        config: HllConfig,
        *,
        create_only: bool = False,
        update_only: bool = False,
        no_fail: bool = False,
        allow_fold: bool = False,
    ) -> _W:
        """Initialize an empty HyperLogLog sketch in this bin.

        Use before :meth:`hll_add` on a new bin. ``create_only`` and
        ``update_only`` are mutually exclusive; passing both raises
        :class:`ValueError`.

        Example::

            await (
                session.upsert(key)
                .bin("visitors").hll_init(HllConfig.of(12))
                .execute()
            )

        Args:
            config: Index and minhash bit widths for the new sketch.
            create_only: Fail if the bin already exists.
            update_only: Fail if the bin does not already exist.
            no_fail: Skip the operation silently when a mode constraint blocks it.
            allow_fold: Allow folding so unions tolerate mismatched precisions.

        Returns:
            The parent builder, for chaining.

        Raises:
            ValueError: If ``create_only`` and ``update_only`` are both true.

        See Also:
            :meth:`hll_add`: Add distinct values to the sketch.
            :meth:`QueryBinBuilder.hll_get_count`: Read cardinality in a query.
        """
        flags = _resolve_hll_flags(
            create_only=create_only, update_only=update_only,
            no_fail=no_fail, allow_fold=allow_fold,
        )
        return self._parent.add_operation(
            HllOperation.init(
                self._bin,
                config.index_bit_count,
                config.min_hash_bit_count,
                flags,
            ),
        )

    def hll_add(
        self,
        values: Sequence[Any],
        *,
        config: Optional[HllConfig] = None,
        create_only: bool = False,
        update_only: bool = False,
        no_fail: bool = False,
        allow_fold: bool = False,
    ) -> _W:
        """Add distinct values to the HyperLogLog sketch in this bin.

        The server hashes each element into the sketch. Pass ``config=...`` to
        auto-create the sketch on the first call with that precision; omit it
        to inherit defaults from an existing sketch.

        Example::

            await (
                session.upsert(key)
                .bin("visitors").hll_add(["user-1", "user-2"])
                .execute()
            )

        Args:
            values: Sequence of values (e.g. strings or blobs) to add.
            config: Optional HLL config used to auto-create the bin on first
                use. When ``None``, inherits the existing sketch's bit widths.
            create_only: Fail if the bin already exists.
            update_only: Fail if the bin does not already exist.
            no_fail: Skip the operation silently when a mode constraint blocks it.
            allow_fold: Allow folding so unions tolerate mismatched precisions.

        Returns:
            The parent builder, for chaining.

        Raises:
            ValueError: If ``create_only`` and ``update_only`` are both true.

        See Also:
            :meth:`hll_init`: Create an empty sketch explicitly.
            :meth:`hll_get_count`: Read cardinality in the same operate batch.
        """
        flags = _resolve_hll_flags(
            create_only=create_only, update_only=update_only,
            no_fail=no_fail, allow_fold=allow_fold,
        )
        index_bit_count = config.index_bit_count if config is not None else -1
        min_hash_bit_count = config.min_hash_bit_count if config is not None else -1
        return self._parent.add_operation(
            HllOperation.add(
                self._bin,
                list(values),
                index_bit_count,
                min_hash_bit_count,
                flags,
            ),
        )

    def hll_set_union(
        self,
        hll_list: Sequence[Any],
        *,
        create_only: bool = False,
        update_only: bool = False,
        no_fail: bool = False,
        allow_fold: bool = False,
    ) -> _W:
        """Merge other HyperLogLog sketches into this bin (destructive union).

        Each entry in ``hll_list`` is typically another HLL blob (``bytes``)
        returned from a prior read.

        Example::

            await (
                session.upsert(key)
                .bin("merged").hll_set_union([other_hll_blob])
                .execute()
            )

        Args:
            hll_list: Sketches to union into the target bin.
            create_only: Fail if the bin already exists.
            update_only: Fail if the bin does not already exist.
            no_fail: Skip the operation silently when a mode constraint blocks it.
            allow_fold: Allow folding so unions tolerate mismatched precisions.

        Returns:
            The parent builder, for chaining.

        Raises:
            ValueError: If ``create_only`` and ``update_only`` are both true.

        See Also:
            :meth:`hll_get_union`: Non-destructive union read.
            :meth:`hll_add`: Add raw values instead of whole sketches.
        """
        flags = _resolve_hll_flags(
            create_only=create_only, update_only=update_only,
            no_fail=no_fail, allow_fold=allow_fold,
        )
        return self._parent.add_operation(
            HllOperation.set_union(self._bin, list(hll_list), flags),
        )

    def hll_fold(self, index_bit_count: int) -> _W:
        """Reduce sketch precision to a lower ``index_bit_count`` (merge registers).

        Example::
            await session.update(key).bin("hll").hll_fold(10).execute()

        Args:
            index_bit_count: New (smaller) index bit width after folding.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`hll_init`: Initial precision when creating a sketch.
        """
        return self._parent.add_operation(HllOperation.fold(self._bin, index_bit_count))

    def hll_refresh_count(self) -> _W:
        """Refresh the cached cardinality estimate stored with the sketch.

        Example::
            await session.update(key).bin("hll").hll_refresh_count().execute()

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`hll_get_count`: Read the estimate in the same batch.
        """
        return self._parent.add_operation(HllOperation.refresh_count(self._bin))

    def hll_get_count(self) -> _W:
        """Read the estimated cardinality in a multi-operation write (``operate``).

        The result is returned for this bin when the write completes. For a
        read-only path, use :meth:`QueryBinBuilder.hll_get_count`.

        Example::
            stream = await ( session.update(key) .bin("hll") .hll_get_count() .execute() )

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.hll_get_count`: Same read on a query builder.
            :meth:`hll_add`: Populate the sketch before counting.
        """
        return self._parent.add_operation(HllOperation.get_count(self._bin))

    def hll_describe(self) -> _W:
        """Read index and min-hash bit counts describing the stored sketch.

        Example::
            await session.update(key).bin("hll").hll_describe().execute()

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.hll_describe`: Same read on a query builder.
        """
        return self._parent.add_operation(HllOperation.describe(self._bin))

    def hll_get_union(self, hll_list: Sequence[Any]) -> _W:
        """Read the union sketch without modifying the stored bin.

        Example::
            await ( session.update(key) .bin("hll") .hll_get_union([peer_blob]) .execute() )

        Args:
            hll_list: Other sketches (blobs) to include in the union result.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.hll_get_union`: Same read on a query builder.
            :meth:`hll_set_union`: Persist a union into the bin.
        """
        return self._parent.add_operation(
            HllOperation.get_union(self._bin, list(hll_list)),
        )

    def hll_get_union_count(self, hll_list: Sequence[Any]) -> _W:
        """Read the estimated cardinality of the union with other sketches.

        Example::
            await ( session.update(key) .bin("hll") .hll_get_union_count([peer_blob]) .execute() )

        Args:
            hll_list: Other sketches to union for the estimate.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.hll_get_union_count`: Same read on a query.
        """
        return self._parent.add_operation(
            HllOperation.get_union_count(self._bin, list(hll_list)),
        )

    def hll_get_intersect_count(self, hll_list: Sequence[Any]) -> _W:
        """Read the estimated intersection cardinality with other sketches.

        Example::
            await ( session.update(key) .bin("hll") .hll_get_intersect_count([peer_blob]) .execute() )

        Args:
            hll_list: Other sketches included in the intersection estimate.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.hll_get_intersect_count`: Same read on a query.
        """
        return self._parent.add_operation(
            HllOperation.get_intersect_count(self._bin, list(hll_list)),
        )

    def hll_get_similarity(self, hll_list: Sequence[Any]) -> _W:
        """Read Jaccard similarity between this sketch and other sketches.

        Example::
            await ( session.update(key) .bin("hll") .hll_get_similarity([peer_blob]) .execute() )

        Args:
            hll_list: Other sketches to compare.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.hll_get_similarity`: Same read on a query.
        """
        return self._parent.add_operation(
            HllOperation.get_similarity(self._bin, list(hll_list)),
        )

    # -- Bit (blob) -----------------------------------------------------------

    def bit_resize(
        self,
        byte_size: int,
        resize_flags: Optional[Any] = None,
        policy: Optional[Any] = None,
    ) -> _W:
        """Grow or shrink the raw bytes backing this bin.

        When ``resize_flags`` is ``None``, :attr:`~aerospike_sdk.BitwiseResizeFlags.DEFAULT`
        is used. When ``policy`` is ``None``, a default :class:`~aerospike_sdk.BitPolicy`
        is built from :attr:`~aerospike_sdk.BitWriteFlags.DEFAULT`.

        Example::
            await session.upsert(key).bin("flags").bit_resize(4).execute()

        Args:
            byte_size: Target size of the blob in bytes.
            resize_flags: Optional :class:`~aerospike_sdk.BitwiseResizeFlags` value; ``None`` selects ``DEFAULT``.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_insert`: Insert raw bytes at an offset.
            :meth:`QueryBinBuilder.bit_get`: Read bits in a query.
        """
        return self._parent.add_operation(
            BitOperation.resize(
                self._bin,
                byte_size,
                _resize_flags_or_default(resize_flags),
                _bit_policy_or_default(policy),
            ),
        )

    def bit_insert(
        self,
        byte_offset: int,
        value: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Insert ``value`` (bytes) at a byte offset in the blob bin.

        Example::
            await session.update(key).bin("blob").bit_insert(0, b"\\x01\\x02").execute()

        Args:
            byte_offset: Byte position at which to insert.
            value: Bytes to insert.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_remove`: Remove a byte range.
        """
        return self._parent.add_operation(
            BitOperation.insert(
                self._bin,
                byte_offset,
                value,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_remove(
        self,
        byte_offset: int,
        byte_size: int,
        policy: Optional[Any] = None,
    ) -> _W:
        """Remove ``byte_size`` bytes starting at ``byte_offset``.

        Example::
            await session.update(key).bin("blob").bit_remove(0, 2).execute()

        Args:
            byte_offset: Start of the range to remove.
            byte_size: Number of bytes to remove.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_insert`: Insert bytes at an offset.
        """
        return self._parent.add_operation(
            BitOperation.remove(
                self._bin,
                byte_offset,
                byte_size,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_set(
        self,
        bit_offset: int,
        bit_size: int,
        value: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Overwrite ``bit_size`` bits at ``bit_offset`` with ``value``.

        ``value`` is typically a small ``bytes`` object whose bits replace the
        range (see server documentation for encoding).

        Example::
            await session.update(key).bin("blob").bit_set(0, 8, b"\\xff").execute()

        Args:
            bit_offset: Starting bit index within the blob.
            bit_size: Width of the field in bits.
            value: Bits to write (commonly ``bytes``).
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_get`: Read the same range in an operate or query.
            :meth:`bit_or`, :meth:`bit_xor`, :meth:`bit_and`, :meth:`bit_not`
        """
        return self._parent.add_operation(
            BitOperation.set(
                self._bin,
                bit_offset,
                bit_size,
                value,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_or(
        self,
        bit_offset: int,
        bit_size: int,
        value: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Bitwise OR ``value`` into the ``bit_size`` bits at ``bit_offset``.

        Example::
            await session.update(key).bin("blob").bit_or(0, 8, b"\\x0f").execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Field width in bits.
            value: Right-hand side of the OR (typically ``bytes``).
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_and`
            :meth:`bit_xor`
            :meth:`bit_not`
        """
        return self._parent.add_operation(
            _bitwise_or(
                self._bin,
                bit_offset,
                bit_size,
                value,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_xor(
        self,
        bit_offset: int,
        bit_size: int,
        value: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Bitwise XOR ``value`` into the ``bit_size`` bits at ``bit_offset``.

        Example::
            await session.update(key).bin("blob").bit_xor(0, 8, b"\\xff").execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Field width in bits.
            value: Right-hand side of the XOR (typically ``bytes``).
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_or`
            :meth:`bit_and`
            :meth:`bit_not`
        """
        return self._parent.add_operation(
            BitOperation.xor(
                self._bin,
                bit_offset,
                bit_size,
                value,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_and(
        self,
        bit_offset: int,
        bit_size: int,
        value: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Bitwise AND ``value`` into the ``bit_size`` bits at ``bit_offset``.

        Example::
            await session.update(key).bin("blob").bit_and(0, 8, b"\\xf0").execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Field width in bits.
            value: Right-hand side of the AND (typically ``bytes``).
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_or`
            :meth:`bit_xor`
            :meth:`bit_not`
        """
        return self._parent.add_operation(
            _bitwise_and(
                self._bin,
                bit_offset,
                bit_size,
                value,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_not(
        self,
        bit_offset: int,
        bit_size: int,
        policy: Optional[Any] = None,
    ) -> _W:
        """Invert every bit in the range ``[bit_offset, bit_offset + bit_size)``.

        Example::
            await session.update(key).bin("blob").bit_not(0, 8).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Field width in bits.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_or`
            :meth:`bit_xor`
            :meth:`bit_and`
        """
        return self._parent.add_operation(
            _bitwise_not(
                self._bin,
                bit_offset,
                bit_size,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_lshift(
        self,
        bit_offset: int,
        bit_size: int,
        shift: int,
        policy: Optional[Any] = None,
    ) -> _W:
        """Left-shift the ``bit_size`` bits at ``bit_offset`` by ``shift`` bits.

        Example::
            await session.update(key).bin("blob").bit_lshift(0, 16, 2).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Field width in bits.
            shift: Number of bits to shift left.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_rshift`
        """
        return self._parent.add_operation(
            BitOperation.lshift(
                self._bin,
                bit_offset,
                bit_size,
                shift,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_rshift(
        self,
        bit_offset: int,
        bit_size: int,
        shift: int,
        policy: Optional[Any] = None,
    ) -> _W:
        """Right-shift the ``bit_size`` bits at ``bit_offset`` by ``shift`` bits.

        Example::
            await session.update(key).bin("blob").bit_rshift(0, 16, 2).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Field width in bits.
            shift: Number of bits to shift right.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_lshift`
        """
        return self._parent.add_operation(
            BitOperation.rshift(
                self._bin,
                bit_offset,
                bit_size,
                shift,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_add(
        self,
        bit_offset: int,
        bit_size: int,
        value: int,
        signed: bool,
        action: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Add ``value`` to the integer encoded in ``bit_size`` bits at ``bit_offset``.

        ``action`` selects overflow behavior (for example :attr:`~aerospike_sdk.BitwiseOverflowActions.WRAP`).

        Example::
            from aerospike_sdk import BitwiseOverflowActions
            await ( session.update(key) .bin("blob") .bit_add(0, 16, 1, False, BitwiseOverflowActions.WRAP) .execute() )

        Args:
            bit_offset: Starting bit index of the integer field.
            bit_size: Width of the integer in bits.
            value: Amount to add.
            signed: ``True`` if the stored integer is signed.
            action: Overflow policy (:class:`~aerospike_sdk.BitwiseOverflowActions`).
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_subtract`
            :meth:`bit_set_int`
            :meth:`bit_get_int`
        """
        return self._parent.add_operation(
            BitOperation.add(
                self._bin,
                bit_offset,
                bit_size,
                value,
                signed,
                action,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_subtract(
        self,
        bit_offset: int,
        bit_size: int,
        value: int,
        signed: bool,
        action: Any,
        policy: Optional[Any] = None,
    ) -> _W:
        """Subtract ``value`` from the integer in ``bit_size`` bits at ``bit_offset``.

        Example::
            from aerospike_sdk import BitwiseOverflowActions
            await ( session.update(key) .bin("blob") .bit_subtract(0, 16, 1, False, BitwiseOverflowActions.SATURATE) .execute() )

        Args:
            bit_offset: Starting bit index of the integer field.
            bit_size: Width of the integer in bits.
            value: Amount to subtract.
            signed: ``True`` if the stored integer is signed.
            action: Overflow policy (:class:`~aerospike_sdk.BitwiseOverflowActions`).
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_add`
            :meth:`bit_set_int`
        """
        return self._parent.add_operation(
            BitOperation.subtract(
                self._bin,
                bit_offset,
                bit_size,
                value,
                signed,
                action,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_set_int(
        self,
        bit_offset: int,
        bit_size: int,
        value: int,
        policy: Optional[Any] = None,
    ) -> _W:
        """Write integer ``value`` into ``bit_size`` bits at ``bit_offset``.

        Example::
            await session.update(key).bin("blob").bit_set_int(0, 16, 42).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Width of the integer in bits.
            value: Integer to store.
            policy: Optional :class:`~aerospike_sdk.BitPolicy`; ``None`` selects a default policy.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_get_int`
            :meth:`bit_add`
        """
        return self._parent.add_operation(
            BitOperation.set_int(
                self._bin,
                bit_offset,
                bit_size,
                value,
                _bit_policy_or_default(policy),
            ),
        )

    def bit_get(self, bit_offset: int, bit_size: int) -> _W:
        """Read ``bit_size`` bits at ``bit_offset`` as raw bytes in a write operate.

        For read-only access, use :meth:`QueryBinBuilder.bit_get`.

        Example::
            await session.update(key).bin("blob").bit_get(0, 8).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to read.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.bit_get`
            :meth:`bit_set`
        """
        return self._parent.add_operation(BitOperation.get(self._bin, bit_offset, bit_size))

    def bit_count(self, bit_offset: int, bit_size: int) -> _W:
        """Count bits set to ``1`` in ``bit_size`` bits starting at ``bit_offset``.

        Example::
            await session.update(key).bin("blob").bit_count(0, 8).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to scan.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.bit_count`
        """
        return self._parent.add_operation(BitOperation.count(self._bin, bit_offset, bit_size))

    def bit_lscan(self, bit_offset: int, bit_size: int, value: bool) -> _W:
        """Return the leftmost bit index in the range matching ``value``.

        ``value`` is ``True`` to search for a set bit (``1``) or ``False`` for
        an unset bit (``0``).

        Example::
            await session.update(key).bin("blob").bit_lscan(0, 8, True).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to scan.
            value: ``True`` for set bits, ``False`` for unset bits.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_rscan`
            :meth:`QueryBinBuilder.bit_lscan`
        """
        return self._parent.add_operation(
            BitOperation.lscan(self._bin, bit_offset, bit_size, value),
        )

    def bit_rscan(self, bit_offset: int, bit_size: int, value: bool) -> _W:
        """Return the rightmost bit index in the range matching ``value``.

        Example::
            await session.update(key).bin("blob").bit_rscan(0, 8, False).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to scan.
            value: ``True`` for set bits, ``False`` for unset bits.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`bit_lscan`
            :meth:`QueryBinBuilder.bit_rscan`
        """
        return self._parent.add_operation(
            BitOperation.rscan(self._bin, bit_offset, bit_size, value),
        )

    def bit_get_int(
        self, bit_offset: int, bit_size: int, signed: bool,
    ) -> _W:
        """Decode an integer from ``bit_size`` bits at ``bit_offset``.

        Example::
            await session.update(key).bin("blob").bit_get_int(0, 16, False).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Width of the integer in bits.
            signed: ``True`` to interpret as two's-complement signed.

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.bit_get_int`
            :meth:`bit_set_int`
        """
        return self._parent.add_operation(
            BitOperation.get_int(self._bin, bit_offset, bit_size, signed),
        )

    def bit_b64_encode(
        self,
        byte_offset: Optional[int] = None,
        byte_size: Optional[int] = None,
        invert_size: bool = False,
    ) -> _W:
        """Read this blob bin as base64 text, whole or by byte range.

        Without a range the whole blob is encoded. With ``byte_offset`` and
        ``byte_size`` (required together) only that byte range is encoded; a
        negative ``byte_offset`` counts back from the end of the blob. When
        ``invert_size`` is ``True``, ``byte_size`` counts back from the end
        instead, so an inverted size of 0 encodes through to the end.

        Requires server 8.2.0 or later. The decode direction is
        :meth:`str_b64_decode`.

        Example::

            stream = await (
                session.update(key)
                .bin("payload").bit_b64_encode(0, 16)
                .execute()
            )

        Args:
            byte_offset: Starting byte index of the range; negative counts
                back from the end. Given together with ``byte_size``.
            byte_size: Byte count to encode (or, inverted, the count left
                off the end).
            invert_size: ``True`` to measure ``byte_size`` back from the
                end of the blob.

        Returns:
            The parent builder, for chaining.

        Raises:
            ValueError: If only one of ``byte_offset`` / ``byte_size`` is
                given, or ``invert_size`` is set without a range.

        See Also:
            :meth:`QueryBinBuilder.bit_b64_encode`
            :meth:`str_b64_decode`
        """
        return self._parent.add_operation(
            BitOperation.b64_encode(self._bin, byte_offset, byte_size, invert_size),
        )

    # -- Server-side string operations (server 8.2.0+) ------------------------
    #
    # The ``str_*`` family wraps server-side string read/modify ops. Each
    # method registers a single op on the surrounding write segment and
    # returns the parent for chaining. Reads return their result under this
    # bin's name in the record when the operate completes. Modify ops mutate
    # the bin in place. Use :class:`StringWriteFlags`, :class:`StringRegexFlags`,
    # and :class:`StringNumericType` for the bitmask / enum arguments.
    #
    # For a string nested inside a list or map bin, navigate first
    # (``on_list_index`` / ``on_map_key`` / …) and call the same ``str_*``
    # family on the returned CDT builder; the path becomes the op's ctx.

    # ---- String reads -------------------------------------------------------

    def str_strlen(self) -> _W:
        """Register a strlen read: Unicode codepoint count of this string bin.

        Returns the codepoint count under this bin's name (NOT the UTF-8
        byte count — use :meth:`str_byte_length` for bytes).

        Example::

            stream = await (
                session.upsert(key)
                    .bin("greeting").set_to("héllo")
                    .bin("greeting").str_strlen()
                    .execute()
            )

        Returns:
            The parent builder, for chaining.

        See Also:
            :meth:`QueryBinBuilder.str_strlen`: Same read on a query builder.
            :meth:`str_byte_length`: UTF-8 byte length instead of codepoint count.
        """
        return self._parent.add_operation(StringOperation.strlen(self._bin))

    def str_substr(self, start: int, end: Optional[int] = None) -> _W:
        """Register a substr read.

        With ``end`` omitted, returns codepoints from ``start`` to the end of
        the string. With ``end`` set, returns the half-open codepoint range
        ``[start, end)``. Negative ``start`` counts from the end. Out-of-bounds
        indexes are clamped — no error is raised.

        Note:
            ``end`` is end-exclusive (NOT a length). To extract three
            codepoints starting at index 2, pass ``start=2, end=5``.

        Example::

            stream = await (
                session.upsert(key)
                    .bin("greeting").set_to("hello world")
                    .bin("greeting").str_substr(0, 5)  # → "hello"
                    .execute()
            )

        Args:
            start: Codepoint index to start at. Negative counts from end.
            end: End-exclusive codepoint index. ``None`` means run to end.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.substr(self._bin, start, end))

    def str_char_at(self, index: int) -> _W:
        """Register a char-at read: returns the codepoint at ``index`` as a
        one-codepoint string. Negative ``index`` counts from the end.

        Example::
            stream = await session.upsert(key).bin("s").str_char_at(1).execute()

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.char_at(self._bin, index))

    def str_find(self, needle: str, occurrence: Optional[int] = None) -> _W:
        """Register a find read: codepoint index of the first occurrence of
        ``needle``, or the N-th occurrence when ``occurrence`` is given.

        Returns -1 if the needle is absent. Occurrence numbering is 1-based
        (``1`` = first match); ``-1`` selects the last match.

        Example::
            stream = await session.upsert(key).bin("s").str_find("world").execute()

        Args:
            needle: Substring to locate.
            occurrence: 1-based match index. ``None`` means first occurrence.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.find(self._bin, needle, occurrence),
        )

    def str_contains(self, needle: str) -> _W:
        """Register a contains read: ``True`` iff this bin contains ``needle``.

        Result is a Python ``bool`` (the server returns a native msgpack
        boolean for the seven boolean-shaped read ops).

        Example::
            stream = await session.upsert(key).bin("s").str_contains("hello").execute()

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.contains(self._bin, needle))

    def str_starts_with(self, prefix: str) -> _W:
        """Register a starts-with read: ``True`` iff this bin starts with ``prefix``.

        Matching is Unicode canonical, not byte-exact: a prefix in a different
        normalization form than the stored value still matches.
        """
        return self._parent.add_operation(StringOperation.starts_with(self._bin, prefix))

    def str_ends_with(self, suffix: str) -> _W:
        """Register an ends-with read: ``True`` iff this bin ends with ``suffix``.

        Matching is Unicode canonical, not byte-exact: a suffix in a different
        normalization form than the stored value still matches.
        """
        return self._parent.add_operation(StringOperation.ends_with(self._bin, suffix))

    def str_to_integer(self) -> _W:
        """Register a to-integer read: parses this bin as ``int64``.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_CONVERSION_FAILED``) if the bin doesn't parse
        as an integer.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.to_integer(self._bin))

    def str_to_double(self) -> _W:
        """Register a to-double read: parses this bin as ``float64``.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_CONVERSION_FAILED``) if the bin doesn't parse
        as a double.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.to_double(self._bin))

    def str_byte_length(self) -> _W:
        """Register a byte-length read: UTF-8 byte count of this string bin.

        Differs from :meth:`str_strlen` for non-ASCII content (where one
        codepoint can encode to multiple bytes).
        """
        return self._parent.add_operation(StringOperation.byte_length(self._bin))

    def str_is_numeric(self, numeric_type: Optional[StringNumericType] = None) -> _W:
        """Register an is-numeric read: ``True`` iff this bin parses as a number.

        Pass ``numeric_type`` to restrict to ``StringNumericType.INT`` or
        ``StringNumericType.FLOAT``; default ``ANY`` accepts either.

        Example::

            stream = await (
                session.upsert(key).bin("count")
                    .str_is_numeric(StringNumericType.INT)
                    .execute()
            )

        Args:
            numeric_type: Restrict to one numeric class. ``None`` = either.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.is_numeric(self._bin, numeric_type),
        )

    def str_is_upper(self) -> _W:
        """Register an is-upper read: ``True`` iff every cased codepoint is uppercase."""
        return self._parent.add_operation(StringOperation.is_upper(self._bin))

    def str_is_lower(self) -> _W:
        """Register an is-lower read: ``True`` iff every cased codepoint is lowercase."""
        return self._parent.add_operation(StringOperation.is_lower(self._bin))

    def str_to_blob(self) -> _W:
        """Register a to-blob read: UTF-8 bytes of this string bin as a blob."""
        return self._parent.add_operation(StringOperation.to_blob(self._bin))

    def str_split(self, separator: Optional[str] = None) -> _W:
        """Register a split read.

        With ``separator`` omitted, returns one element per Unicode codepoint
        (per-codepoint split). With ``separator`` set, splits on the
        substring; absent separator → singleton list with the whole string.

        Args:
            separator: Substring to split on. ``None`` = codepoint-wise.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.split(self._bin, separator))

    def str_b64_decode(self) -> _W:
        """Register a base64-decode read: treats the bin as base64 text, returns bytes.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_B64_INVALID``) if the bin is not valid base64.
        """
        return self._parent.add_operation(StringOperation.b64_decode(self._bin))

    def str_regex_compare(self, pattern: str, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a regex-compare read: ``True`` iff ``pattern`` matches this bin.

        Uses ICU regex syntax. Combine ``StringRegexFlags`` constants with
        bitwise OR for the ``flags`` argument.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_REGEX_LIMIT_EXCEEDED``) if matching exceeds
        the server's regex resource budget.

        Example::

            stream = await (
                session.upsert(key).bin("s")
                    .str_regex_compare("^hello.*", StringRegexFlags.CASE_INSENSITIVE)
                    .execute()
            )

        Args:
            pattern: ICU regex pattern.
            flags: OR-combined :class:`StringRegexFlags` bitmask. Defaults to 0.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.regex_compare(self._bin, pattern, int(flags)),
        )

    # ---- String modifies ----------------------------------------------------

    def str_insert(self, index: int, value: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register an insert modify: splice ``value`` into this bin at codepoint ``index``.

        Negative ``index`` counts from the end of the string. Out-of-bounds
        indexes clamp.

        Args:
            index: Codepoint index to splice at.
            value: String to insert.
            flags: OR-combined :class:`StringWriteFlags` bitmask
                (``NO_FAIL`` suppresses the op on missing-bin error).

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.insert(self._bin, index, value, flags=int(flags)),
        )

    def str_overwrite(self, index: int, value: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register an overwrite modify: overwrite codepoints starting at ``index`` with ``value``.

        May extend the bin's length when ``value`` runs past the end.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.overwrite(self._bin, index, value, flags=int(flags)),
        )

    def str_concat(self, value: Union[str, List[str]], *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a concat modify: append ``value`` (single string or list of strings).

        The wire format is always list-of-strings — passing a single
        ``str`` is wrapped in a 1-element list internally.

        Args:
            value: String to append, or list of strings to append in order.
            flags: OR-combined :class:`StringWriteFlags` bitmask.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.concat(self._bin, value, flags=int(flags)),
        )

    def str_append(self, value: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register an append modify: add ``value`` to the end of the bin.

        The single-value form (server sub-op 67). Use :meth:`str_concat` for
        the list form.

        Args:
            value: String to append to the end of the bin.
            flags: OR-combined :class:`StringWriteFlags` bitmask.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.append(self._bin, value, flags=int(flags)),
        )

    def str_prepend(self, value: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a prepend modify: add ``value`` to the start of the bin.

        Distinct from :meth:`str_insert` at index 0 — this is the server's
        dedicated prepend sub-op (68).

        Args:
            value: String to prepend to the start of the bin.
            flags: OR-combined :class:`StringWriteFlags` bitmask.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.prepend(self._bin, value, flags=int(flags)),
        )

    def str_snip(
        self, start: int, end: int | None = None, *, flags: int | StringWriteFlags | StringRegexFlags = 0,
    ) -> _W:
        """Register a snip modify: remove the half-open codepoint range ``[start, end)``.

        When ``end`` is omitted, everything from ``start`` through the end of
        the string is removed — ``str_snip(5)`` truncates ``"hello world"``
        to ``"hello"``. Negative indexes count from the end of the string.

        Note:
            ``flags`` require an explicit ``end``. The server reads the snip
            arguments by position (``start``, ``end``, then flags), so the
            truncate-to-end form is sent without a flags element.

        Args:
            start: Codepoint index where the removed range starts.
            end: Exclusive end of the removed range, or None to remove
                through the end of the string.
            flags: OR-combined :class:`StringWriteFlags` bitmask.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.snip(self._bin, start, end, flags=int(flags)),
        )

    def str_replace(
        self, needle: str, replacement: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0,
    ) -> _W:
        """Register a replace modify: replace the first occurrence of ``needle``.

        Use :meth:`str_replace_all` to replace every occurrence.

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.replace(self._bin, needle, replacement, flags=int(flags)),
        )

    def str_replace_all(
        self, needle: str, replacement: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0,
    ) -> _W:
        """Register a replace-all modify: replace every occurrence of ``needle``."""
        return self._parent.add_operation(
            StringOperation.replace_all(self._bin, needle, replacement, flags=int(flags)),
        )

    def str_regex_replace(
        self, pattern: str, replacement: str, flags: int | StringRegexFlags = 0,
        *, write_flags: int | StringWriteFlags = 0,
    ) -> _W:
        r"""Register a regex-replace modify.

        Replaces the first match of ``pattern`` with ``replacement``. Set
        the ``GLOBAL`` bit in ``flags`` (``StringRegexFlags.GLOBAL``) to
        replace every match.

        Note:
            ``flags`` is :class:`StringRegexFlags` (regex behavior); the
            :class:`StringWriteFlags` bitmask travels in ``write_flags``.
            ``CREATE_ONLY`` is a ``PARAMETER_ERROR`` here because a regex
            replace cannot create a bin.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_REGEX_LIMIT_EXCEEDED``) if matching exceeds
        the server's regex resource budget.

        Example::

            await (
                session.upsert(key)
                    .bin("text").str_regex_replace(
                        r"\d", "X", StringRegexFlags.GLOBAL,
                        write_flags=StringWriteFlags.UPDATE_ONLY)
                    .execute()
            )

        Args:
            pattern: ICU regex pattern.
            replacement: Replacement text.
            flags: OR-combined :class:`StringRegexFlags` bitmask.
            write_flags: OR-combined :class:`StringWriteFlags` bitmask
                (``UPDATE_ONLY`` / ``NO_FAIL``).

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(
            StringOperation.regex_replace(
                self._bin, pattern, replacement, int(flags), write_flags=int(write_flags),
            ),
        )

    def str_upper(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register an upper modify: uppercase the bin in place."""
        return self._parent.add_operation(StringOperation.upper(self._bin, flags=int(flags)))

    def str_lower(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a lower modify: lowercase the bin in place."""
        return self._parent.add_operation(StringOperation.lower(self._bin, flags=int(flags)))

    def str_case_fold(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a case-fold modify: locale-independent lowercase, useful for comparison keys."""
        return self._parent.add_operation(StringOperation.case_fold(self._bin, flags=int(flags)))

    def str_normalize_nfc(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a normalize-NFC modify: Unicode NFC normalization in place.

        Already-normalized strings are unchanged.
        """
        return self._parent.add_operation(StringOperation.normalize_nfc(self._bin, flags=int(flags)))

    def str_trim_start(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a trim-start modify: strip whitespace from the start of the bin."""
        return self._parent.add_operation(StringOperation.trim_start(self._bin, flags=int(flags)))

    def str_trim_end(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a trim-end modify: strip whitespace from the end of the bin."""
        return self._parent.add_operation(StringOperation.trim_end(self._bin, flags=int(flags)))

    def str_trim(self, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a trim modify: strip whitespace from both ends of the bin."""
        return self._parent.add_operation(StringOperation.trim(self._bin, flags=int(flags)))

    def str_pad_start(
        self, target_length: int, pad_string: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0,
    ) -> _W:
        """Register a pad-start modify: left-pad with ``pad_string`` to ``target_length`` codepoints.

        No-op when the bin is already at or above ``target_length``.
        """
        return self._parent.add_operation(
            StringOperation.pad_start(self._bin, target_length, pad_string, flags=int(flags)),
        )

    def str_pad_end(
        self, target_length: int, pad_string: str, *, flags: int | StringWriteFlags | StringRegexFlags = 0,
    ) -> _W:
        """Register a pad-end modify: right-pad with ``pad_string`` to ``target_length`` codepoints.

        No-op when the bin is already at or above ``target_length``.
        """
        return self._parent.add_operation(
            StringOperation.pad_end(self._bin, target_length, pad_string, flags=int(flags)),
        )

    def str_repeat(self, count: int, *, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _W:
        """Register a repeat modify: repeat the bin contents ``count`` times.

        ``count`` must be non-negative.
        """
        return self._parent.add_operation(
            StringOperation.repeat(self._bin, count, flags=int(flags)),
        )

    def read_as_string(self) -> _W:
        """Register a to-string read: convert any bin to its string representation.

        Type-agnostic — the source bin need not be a string, which is why
        this method carries no ``str_`` prefix (``str_to_integer`` and
        friends genuinely require a string source). Accepts ``bool``,
        ``int``, ``float``, ``string``, or ``blob`` source types; any other
        type returns ``BIN_TYPE_ERROR`` from the server, and a blob that is
        not valid UTF-8 returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_UTF8_INVALID``). Has no ``flags``
        argument and no CDT-context support (the wire op has no payload to
        carry a CTX wrapper).

        Returns:
            The parent builder, for chaining.
        """
        return self._parent.add_operation(StringOperation.to_string(self._bin))

    # -- Expression operations ------------------------------------------------

    def select_from(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_eval_failure: bool = False,
    ) -> _W:
        """Read a computed value into this bin using an AEL expression.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        parent = self._parent
        flags = ExpReadFlags.EVAL_NO_FAIL if ignore_eval_failure else ExpReadFlags.DEFAULT
        expr = parent._expression_from_ael_string_for_ops(
            bind_prepared_ael_params(expression, params),
        )
        return parent.add_operation(ExpOperation.read(self._bin, expr, flags))

    def insert_from(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_op_failure: bool = False,
        ignore_eval_failure: bool = False,
        delete_if_null: bool = False,
    ) -> _W:
        """Write expression result only if bin does not already exist.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        return self._exp_write(
            bind_prepared_ael_params(expression, params), ExpWriteFlags.CREATE_ONLY,
            ignore_op_failure, ignore_eval_failure, delete_if_null,
        )

    def update_from(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_op_failure: bool = False,
        ignore_eval_failure: bool = False,
        delete_if_null: bool = False,
    ) -> _W:
        """Write expression result only if bin already exists.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        return self._exp_write(
            bind_prepared_ael_params(expression, params), ExpWriteFlags.UPDATE_ONLY,
            ignore_op_failure, ignore_eval_failure, delete_if_null,
        )

    def upsert_from(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_op_failure: bool = False,
        ignore_eval_failure: bool = False,
        delete_if_null: bool = False,
    ) -> _W:
        """Write expression result, creating or overwriting the bin.

        Pass a :class:`~aerospike_sdk.PreparedAel` template and one mapping of
        placeholder name to value to bind typed AEL literals; a plain string
        takes no params.
        """
        return self._exp_write(
            bind_prepared_ael_params(expression, params), ExpWriteFlags.DEFAULT,
            ignore_op_failure, ignore_eval_failure, delete_if_null,
        )

    def _exp_write(
        self,
        expression: Union[str, FilterExpression],
        base_flags: int,
        ignore_op_failure: bool,
        ignore_eval_failure: bool,
        delete_if_null: bool,
    ) -> _W:
        parent = self._parent
        flags = _build_exp_write_flags(
            base_flags, ignore_op_failure, ignore_eval_failure, delete_if_null,
        )
        expr = parent._expression_from_ael_string_for_ops(expression)
        return parent.add_operation(ExpOperation.write(self._bin, expr, flags))

    # -- Map navigation (singular -> CdtWriteBuilder) --------------------------

    def on_map_index(self, index: int) -> CdtWriteBuilder[_W]:
        """Navigate to a map element by index.

        Args:
            index: List index (0-based, negative counts from end).

        Returns:
            :class:`CdtWriteBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_index(b, index, rt),
            lambda rt: MapOperation.remove_by_index(b, index, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=lambda: CTX.map_index(index), filterable=False,
        )

    def on_each_child(self) -> CdtPathBuilder[_W]:
        """Select every child of this bin, for a path read or modify.

        Walks a whole level instead of one element, so the terminal applies
        across the selection: ``collect_values()`` reads them all,
        ``modify_by(expr)`` rewrites them all. Chain again to go deeper.

        Example::

            await session.update(key).bin("nums").on_each_child().modify_by(
                Exp.num_add([Exp.int_loop_var(LoopVarPart.VALUE), Exp.val(10)])
            ).execute()

        Returns:
            :class:`CdtPathBuilder` for further navigation or a terminal.
        """
        return CdtPathBuilder(self._parent, self._bin, [CTX.all_children()])

    def on_each_child_where(self, predicate: Any) -> CdtPathBuilder[_W]:
        """Select the children matching *predicate*.

        Args:
            predicate: An :class:`Exp` over the element's loop variable, e.g.
                ``Exp.gt(Exp.int_loop_var(LoopVarPart.VALUE), Exp.val(5))``.

        Returns:
            :class:`CdtPathBuilder` for further navigation or a terminal.
        """
        return CdtPathBuilder(
            self._parent, self._bin, [CTX.all_children_with_filter(predicate)],
        )

    def on_map_keys_in(self, keys: Iterable[Any]) -> CdtPathBuilder[_W]:
        """Select the map entries whose key is in *keys*, for a path read or modify.

        Args:
            keys: The map keys to select.

        Returns:
            :class:`CdtPathBuilder` for further navigation, an ``and_filter``,
            or a terminal.

        Raises:
            TypeError: If *keys* is a bare ``str``, ``bytes`` or ``bytearray``
                rather than a collection of keys.

        Example::

            add_10 = Exp.num_add([Exp.int_loop_var(LoopVarPart.VALUE), Exp.val(10)])
            await (
                session.update(key).bin("m").on_map_keys_in(["a", "c"]).modify_by(add_10).execute()
            )
        """
        return CdtPathBuilder(
            self._parent, self._bin, [CTX.map_keys_in(_value_list(keys, "keys"))],
            filterable=True,
        )

    def on_map_key(
        self, key: Any, *, create_type: Optional[MapOrder] = None,
    ) -> CdtWriteBuilder[_W]:
        """Navigate to a map element by key.

        Args:
            key: Map key to target.
            create_type: If set, use a create-on-missing context for this key
                with the given map key order.

        Returns:
            :class:`CdtWriteBuilder` for writing the targeted element(s).
        """
        b = self._bin
        if create_type is not None:
            to_ctx = lambda: CTX.map_key_create(key, create_type)
        else:
            to_ctx = lambda: CTX.map_key(key)
        return CdtWriteBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key(b, key, rt),
            lambda rt: MapOperation.remove_by_key(b, key, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=to_ctx,
            set_to_factory=lambda v, mp: MapOperation.put(b, key, v, mp),
            add_factory=lambda v: MapOperation.increment_value(b, key, v, _DEFAULT_MAP_POLICY),
        )

    def on_map_rank(self, rank: int) -> CdtWriteBuilder[_W]:
        """Navigate to a map element by rank (0 = lowest value)."""
        b = self._bin
        return CdtWriteBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_rank(b, rank, rt),
            lambda rt: MapOperation.remove_by_rank(b, rank, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=lambda: CTX.map_rank(rank), filterable=False,
        )

    # -- Map navigation (invertable -> CdtWriteInvertableBuilder) -------------

    def on_map_value(self, value: Any) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements matching a value.

        Args:
            value: Value to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value(b, value, rt),
            lambda rt: MapOperation.remove_by_value(b, value, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=lambda: CTX.map_value(value),
        )

    def on_map_index_range(
        self, index: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements by index range.

        Args:
            index: List index (0-based, negative counts from end).
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        if count is None:
            get_f = lambda rt: MapOperation.get_by_index_range_from(b, index, rt)
            rm_f = lambda rt: MapOperation.remove_by_index_range_from(b, index, rt)
        else:
            get_f = lambda rt: MapOperation.get_by_index_range(b, index, count, rt)
            rm_f = lambda rt: MapOperation.remove_by_index_range(b, index, count, rt)
        return CdtWriteInvertableBuilder(
            self._parent, get_f, rm_f, MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_key_range(
        self, start: Any, end: Any,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements by key range [start, end).

        Args:
            start: Inclusive range start.
            end: Exclusive range end.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key_range(b, start, end, rt),
            lambda rt: MapOperation.remove_by_key_range(b, start, end, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_rank_range(
        self, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements by rank range.

        Args:
            rank: Rank position (0 = lowest value).
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        if count is None:
            get_f = lambda rt: MapOperation.get_by_rank_range_from(b, rank, rt)
            rm_f = lambda rt: MapOperation.remove_by_rank_range_from(b, rank, rt)
        else:
            get_f = lambda rt: MapOperation.get_by_rank_range(b, rank, count, rt)
            rm_f = lambda rt: MapOperation.remove_by_rank_range(b, rank, count, rt)
        return CdtWriteInvertableBuilder(
            self._parent, get_f, rm_f, MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_value_range(
        self, start: Any, end: Any,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements by value range [start, end).

        Args:
            start: Inclusive range start.
            end: Exclusive range end.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value_range(b, start, end, rt),
            lambda rt: MapOperation.remove_by_value_range(b, start, end, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_key_relative_index_range(
        self, key: Any, index: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map entries by index range relative to an anchor key.

        Args:
            key: Map key to target.
            index: Index offset from the anchor key.
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key_relative_index_range(
                b, key, index, count, rt,
            ),
            lambda rt: MapOperation.remove_by_key_relative_index_range(
                b, key, index, count, rt,
            ),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_value_relative_rank_range(
        self, value: Any, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map entries by value rank range relative to an anchor value.

        Args:
            value: Value to match.
            rank: Rank offset from the anchor value.
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ),
            lambda rt: MapOperation.remove_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_key_list(self, keys: List[Any]) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements matching a list of keys.

        Args:
            keys: Map keys to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).

        Raises:
            TypeError: If *keys* is a bare ``str``, ``bytes`` or ``bytearray``
                rather than a collection of keys.
        """
        keys = _value_list(keys, "keys")
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key_list(b, keys, rt),
            lambda rt: MapOperation.remove_by_key_list(b, keys, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_value_list(self, values: List[Any]) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to map elements matching a list of values.

        Args:
            values: Values to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).

        Raises:
            TypeError: If *values* is a bare ``str``, ``bytes`` or
                ``bytearray`` rather than a collection of values.
        """
        values = _value_list(values, "values")
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value_list(b, values, rt),
            lambda rt: MapOperation.remove_by_value_list(b, values, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    # -- List navigation (singular -> CdtWriteBuilder) ------------------------

    def on_list_index(
        self, index: int,
        *,
        order: Optional[ListOrderType] = None,
        pad: bool = False,
    ) -> CdtWriteBuilder[_W]:
        """Navigate to a list element by index.

        Args:
            index: List index (0-based, negative counts from end).
            order: If set (or if *pad* is ``True``), use create-on-missing
                list context with this order; when only *pad* is ``True``,
                defaults to :data:`~aerospike_native.ListOrderType.UNORDERED`.
            pad: When using create-on-missing context, allow sparse indexes.

        Returns:
            :class:`CdtWriteBuilder` for writing the targeted element(s).
            Writing an element by index is the collection-level
            ``list_set(index, value)`` on the bin, not a terminal on this
            navigation.

        Example::

            .bin("items").on_list_index(-1).remove()
        """
        b = self._bin
        use_create = order is not None or pad
        if use_create:
            eff_order = order if order is not None else ListOrderType.UNORDERED
            to_ctx = lambda: CTX.list_index_create(index, eff_order, pad)
        else:
            to_ctx = lambda: CTX.list_index(index)
        return CdtWriteBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_index(b, index, rt),
            lambda rt: ListOperation.remove_by_index(b, index, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=to_ctx,
        )

    def on_list_rank(self, rank: int) -> CdtWriteBuilder[_W]:
        """Navigate to a list element by rank (0 = lowest value).

        Args:
            rank: Rank position (0 = lowest value).

        Returns:
            :class:`CdtWriteBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_rank(b, rank, rt),
            lambda rt: ListOperation.remove_by_rank(b, rank, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=lambda: CTX.list_rank(rank),
        )

    # -- List navigation (invertable -> CdtWriteInvertableBuilder) ------------

    def on_list_value(self, value: Any) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to list elements matching a value.

        Args:
            value: Value to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value(b, value, rt),
            lambda rt: ListOperation.remove_by_value(b, value, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=lambda: CTX.list_value(value),
        )

    def on_list_index_range(
        self, index: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to list elements by index range.

        Args:
            index: List index (0-based, negative counts from end).
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_index_range(b, index, count, rt),
            lambda rt: ListOperation.remove_by_index_range(b, index, count, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_rank_range(
        self, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to list elements by rank range.

        Args:
            rank: Rank position (0 = lowest value).
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_rank_range(b, rank, count, rt),
            lambda rt: ListOperation.remove_by_rank_range(b, rank, count, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_value_range(
        self, start: Any, end: Any,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to list elements by value range [start, end).

        Args:
            start: Inclusive range start.
            end: Exclusive range end.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value_range(b, start, end, rt),
            lambda rt: ListOperation.remove_by_value_range(b, start, end, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_value_relative_rank_range(
        self, value: Any, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to list elements by value rank range relative to an anchor value.

        Args:
            value: Value to match.
            rank: Rank offset from the anchor value.
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).
        """
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ),
            lambda rt: ListOperation.remove_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_value_list(self, values: List[Any]) -> CdtWriteInvertableBuilder[_W]:
        """Navigate to list elements matching a list of values.

        Args:
            values: Values to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the targeted element(s).

        Raises:
            TypeError: If *values* is a bare ``str``, ``bytes`` or
                ``bytearray`` rather than a collection of values.
        """
        values = _value_list(values, "values")
        b = self._bin
        return CdtWriteInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value_list(b, values, rt),
            lambda rt: ListOperation.remove_by_value_list(b, values, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=None,
        )


class WriteBinBuilder(
    _BinWriteSteps["WriteSegmentBuilder"], _WriteVerbs[_WriteSegmentBuilderBase],
):
    """Per-bin write builder inside a :class:`WriteSegmentBuilder`.

    Start with :meth:`WriteSegmentBuilder.bin`. Scalar methods append to the
    segment; ``map_*`` and ``list_*`` append collection operations; ``hll_*``
    and ``bit_*`` append HyperLogLog and blob bit operations; nested CDT
    builders capture context for maps and lists. Write verbs on this class
    finalize the segment and start a new one on new keys.

    Example::

        Set a map key and append to a list within the same write::

            await (
                session.upsert(key)
                    .bin("config").on_map_key("level").set_to(5)
                    .bin("tags").list_append(value="new_tag")
                    .execute()
            )

    See Also:
        :class:`QueryBinBuilder`: Read-side analogue for queries.
    """

    __slots__ = ("_parent", "_bin")

    def __init__(self, segment: WriteSegmentBuilder, bin_name: str) -> None:
        self._parent = segment
        self._bin = bin_name

    # -- Convenience transitions (delegate to segment) ------------------------

    def bin(self, bin_name: str) -> WriteBinBuilder:
        """Start the next bin operation without leaving the write segment."""
        return WriteBinBuilder(self._parent, bin_name)

    def query(
        self, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> QueryBuilder:
        """Shortcut: finalize write segment and start a read segment."""
        return self._parent.query(arg1, *more_keys)

    def execute_udf(self, *keys: Key) -> "UdfFunctionBuilder":
        """Shortcut: finalize the write segment and chain a UDF on *keys*.

        See :meth:`QueryBuilder.execute_udf` for semantics; the whole
        chain still executes as one batch.
        """
        return self._parent.execute_udf(*keys)

    def _start_write_verb(
        self, op_type: str, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> WriteSegmentBuilder:
        return self._parent._start_write_verb(op_type, arg1, *more_keys)

    async def execute(
        self, on_error: OnError | None = None,
    ) -> RecordStream:
        """Shortcut: execute all accumulated specs."""
        return await self._parent.execute(on_error)

    async def stream(
        self, on_error: OnError | None = None,
    ) -> RecordStream:
        """Lazy streaming variant — see :meth:`QueryBuilder.stream`."""
        return await self._parent.stream(on_error)


# Bind the bin-builder factory hook now that WriteBinBuilder is defined.
# The base class lives in aerospike_sdk.operations_shared and uses this
# class attribute to instantiate the tier-appropriate (here, tier-neutral)
# WriteBinBuilder without taking a hard reference to a tier module. Both
# async and sync write-segment subclasses inherit this binding.
_WriteSegmentBuilderBase._bin_builder_cls = WriteBinBuilder


class QueryBinBuilder(_WriteVerbs[_WriteSegmentBuilderBase], Generic[_T]):
    """Per-bin reads and CDT navigation for :class:`QueryBuilder` (and sync twin).

    The type parameter is the parent builder type; the parent must implement
    ``add_operation``. Use :meth:`get` for whole-bin reads, :meth:`select_from`
    for expression reads, ``on_map_*`` / ``on_list_*`` for paths, ``hll_*`` /
    ``bit_*`` for HyperLogLog and blob bit reads, then
    :meth:`QueryBuilder.execute`. Write verbs delegate to the parent to chain
    writes after reads.

    Example::

        Read map keys and list size in a single query::

            stream = await (
                session.query(key)
                    .bin("settings").on_map_key("theme").get_values()
                    .bin("tags").list_size()
                    .execute()
            )

    See Also:
        :class:`WriteBinBuilder`: Per-bin write builder.
        :class:`~aerospike_sdk.aio.operations.cdt_read.CdtReadBuilder`: Nested reads.
    """

    __slots__ = ("_parent", "_bin")

    def __init__(self, parent: _T, bin_name: str) -> None:
        self._parent = parent
        self._bin = bin_name

    # -- Simple read ----------------------------------------------------------

    def get(self) -> _T:
        """Include the bin value in the read result.

        Returns:
            The parent builder for chaining.

        See Also:
            :meth:`select_from`: Virtual bin from an expression.
        """
        self._parent.add_operation(Operation.get_bin(self._bin))  # type: ignore[union-attr]
        return self._parent

    def map_size(self) -> _T:
        """Return the number of entries in the map."""
        self._parent.add_operation(MapOperation.size(self._bin))  # type: ignore[union-attr]
        return self._parent

    def list_size(self) -> _T:
        """Read list length into the operate/read result."""
        self._parent.add_operation(ListOperation.size(self._bin))  # type: ignore[union-attr]
        return self._parent

    def list_join(self, separator: Optional[str] = None) -> _T:
        """Read the string items of the list concatenated into one string.

        The list must hold only strings; any other element type fails with
        ``PARAMETER_ERROR``. An empty list joins to an empty string. The
        inverse of :meth:`str_split`.

        Args:
            separator: Inserted between consecutive items. ``None`` = no
                separator.

        Returns:
            The parent builder for chaining.
        """
        self._parent.add_operation(ListOperation.join(self._bin, separator))  # type: ignore[union-attr]
        return self._parent

    def list_get(self, index: int) -> _T:
        """Read the list element at *index* into the query result.

        Args:
            index: List index (0-based; negative counts from the end).

        Returns:
            The parent builder for chaining.

        See Also:
            :meth:`list_get_range`, :meth:`WriteBinBuilder.list_set`
        """
        self._parent.add_operation(ListOperation.get(self._bin, index))  # type: ignore[union-attr]
        return self._parent

    def list_get_range(self, index: int, count: Optional[int] = None) -> _T:
        """Read a contiguous slice of the list starting at *index*.

        Args:
            index: Starting list index.
            count: Number of elements; ``None`` reads through the end.

        Returns:
            The parent builder for chaining.

        See Also:
            :meth:`list_get`
        """
        if count is None:
            op = ListOperation.get_range_from(self._bin, index)
        else:
            op = ListOperation.get_range(self._bin, index, count)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    # -- HyperLogLog reads ----------------------------------------------------

    def hll_get_count(self) -> _T:
        """Read the estimated HyperLogLog cardinality for this bin.

        The estimate appears under this bin's name in the record returned from
        :meth:`QueryBuilder.execute`. To read during a multi-op write, use
        :meth:`WriteBinBuilder.hll_get_count`.

        Example::
            stream = await session.query(key).bin("visitors").hll_get_count().execute()

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.hll_get_count`
            :meth:`WriteBinBuilder.hll_add`
        """
        self._parent.add_operation(HllOperation.get_count(self._bin))  # type: ignore[union-attr]
        return self._parent

    def hll_describe(self) -> _T:
        """Read index and min-hash bit parameters describing the stored sketch.

        Example::
            stream = await session.query(key).bin("visitors").hll_describe().execute()

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.hll_describe`
        """
        self._parent.add_operation(HllOperation.describe(self._bin))  # type: ignore[union-attr]
        return self._parent

    def hll_get_union(self, hll_list: Sequence[Any]) -> _T:
        """Read the union sketch of this bin and ``hll_list`` without updating storage.

        Example::
            stream = await ( session.query(key).bin("hll").hll_get_union([peer_blob]).execute() )

        Args:
            hll_list: Other HLL blobs to include in the union result.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.hll_get_union`
            :meth:`hll_get_union_count`
        """
        self._parent.add_operation(
            HllOperation.get_union(self._bin, list(hll_list)),
        )  # type: ignore[union-attr]
        return self._parent

    def hll_get_union_count(self, hll_list: Sequence[Any]) -> _T:
        """Read the estimated cardinality of the union with other sketches.

        Example::
            stream = await ( session.query(key).bin("hll").hll_get_union_count([peer_blob]).execute() )

        Args:
            hll_list: Other sketches included in the union estimate.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.hll_get_union_count`
            :meth:`hll_get_intersect_count`
        """
        self._parent.add_operation(
            HllOperation.get_union_count(self._bin, list(hll_list)),
        )  # type: ignore[union-attr]
        return self._parent

    def hll_get_intersect_count(self, hll_list: Sequence[Any]) -> _T:
        """Read the estimated intersection cardinality with other sketches.

        Example::
            stream = await ( session.query(key) .bin("hll") .hll_get_intersect_count([peer_blob]) .execute() )

        Args:
            hll_list: Other sketches included in the intersection estimate.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.hll_get_intersect_count`
            :meth:`hll_get_union_count`
        """
        self._parent.add_operation(
            HllOperation.get_intersect_count(self._bin, list(hll_list)),
        )  # type: ignore[union-attr]
        return self._parent

    def hll_get_similarity(self, hll_list: Sequence[Any]) -> _T:
        """Read Jaccard similarity between this sketch and other sketches.

        Example::
            stream = await ( session.query(key).bin("hll").hll_get_similarity([peer_blob]).execute() )

        Args:
            hll_list: Other sketches to compare.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.hll_get_similarity`
        """
        self._parent.add_operation(
            HllOperation.get_similarity(self._bin, list(hll_list)),
        )  # type: ignore[union-attr]
        return self._parent

    # -- Bit (blob) reads -----------------------------------------------------

    def bit_get(self, bit_offset: int, bit_size: int) -> _T:
        """Read ``bit_size`` bits at ``bit_offset`` as raw bytes.

        Example::
            stream = await session.query(key).bin("blob").bit_get(0, 8).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to read.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.bit_get`
            :meth:`bit_get_int`
        """
        self._parent.add_operation(
            BitOperation.get(self._bin, bit_offset, bit_size),
        )  # type: ignore[union-attr]
        return self._parent

    def bit_count(self, bit_offset: int, bit_size: int) -> _T:
        """Count bits set to ``1`` in the given range.

        Example::
            stream = await session.query(key).bin("blob").bit_count(0, 8).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to scan.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.bit_count`
        """
        self._parent.add_operation(
            BitOperation.count(self._bin, bit_offset, bit_size),
        )  # type: ignore[union-attr]
        return self._parent

    def bit_lscan(self, bit_offset: int, bit_size: int, value: bool) -> _T:
        """Scan from the left for the first set (``True``) or unset (``False``) bit.

        Example::
            stream = await session.query(key).bin("blob").bit_lscan(0, 8, True).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to scan.
            value: ``True`` to find a ``1`` bit, ``False`` to find a ``0`` bit.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`bit_rscan`
            :meth:`WriteBinBuilder.bit_lscan`
        """
        self._parent.add_operation(
            BitOperation.lscan(self._bin, bit_offset, bit_size, value),
        )  # type: ignore[union-attr]
        return self._parent

    def bit_rscan(self, bit_offset: int, bit_size: int, value: bool) -> _T:
        """Scan from the right for the first set (``True``) or unset (``False``) bit.

        Example::
            stream = await session.query(key).bin("blob").bit_rscan(0, 8, False).execute()

        Args:
            bit_offset: Starting bit index.
            bit_size: Number of bits to scan.
            value: ``True`` to find a ``1`` bit, ``False`` to find a ``0`` bit.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`bit_lscan`
            :meth:`WriteBinBuilder.bit_rscan`
        """
        self._parent.add_operation(
            BitOperation.rscan(self._bin, bit_offset, bit_size, value),
        )  # type: ignore[union-attr]
        return self._parent

    def bit_get_int(self, bit_offset: int, bit_size: int, signed: bool) -> _T:
        """Decode an integer from ``bit_size`` bits at ``bit_offset``.

        Example::
            stream = await ( session.query(key).bin("blob").bit_get_int(0, 16, False).execute() )

        Args:
            bit_offset: Starting bit index.
            bit_size: Width of the integer in bits.
            signed: ``True`` for two's-complement signed decoding.

        Returns:
            The parent query builder for chaining.

        See Also:
            :meth:`WriteBinBuilder.bit_get_int`
            :meth:`WriteBinBuilder.bit_set_int`
        """
        self._parent.add_operation(
            BitOperation.get_int(self._bin, bit_offset, bit_size, signed),
        )  # type: ignore[union-attr]
        return self._parent

    def bit_b64_encode(
        self,
        byte_offset: Optional[int] = None,
        byte_size: Optional[int] = None,
        invert_size: bool = False,
    ) -> _T:
        """Read this blob bin as base64 text, whole or by byte range.

        Without a range the whole blob is encoded. With ``byte_offset`` and
        ``byte_size`` (required together) only that byte range is encoded; a
        negative ``byte_offset`` counts back from the end of the blob. When
        ``invert_size`` is ``True``, ``byte_size`` counts back from the end
        instead, so an inverted size of 0 encodes through to the end.

        Requires server 8.2.0 or later. The decode direction is
        :meth:`WriteBinBuilder.str_b64_decode`.

        Example::
            stream = await ( session.query(key).bin("payload").bit_b64_encode().execute() )

        Args:
            byte_offset: Starting byte index of the range; negative counts
                back from the end. Given together with ``byte_size``.
            byte_size: Byte count to encode (or, inverted, the count left
                off the end).
            invert_size: ``True`` to measure ``byte_size`` back from the
                end of the blob.

        Returns:
            The parent query builder for chaining.

        Raises:
            ValueError: If only one of ``byte_offset`` / ``byte_size`` is
                given, or ``invert_size`` is set without a range.

        See Also:
            :meth:`WriteBinBuilder.bit_b64_encode`
        """
        self._parent.add_operation(
            BitOperation.b64_encode(self._bin, byte_offset, byte_size, invert_size),
        )  # type: ignore[union-attr]
        return self._parent

    # -- Server-side string read operations (server 8.2.0+) -------------------
    #
    # See :class:`WriteBinBuilder` for the parallel write-side surface +
    # modify-op family. Only reads make sense on a query builder; users
    # writing AND reading in the same operate should use ``WriteBinBuilder``
    # via ``session.upsert(key).bin(...).str_*()``.

    def str_strlen(self) -> _T:
        """Read the Unicode codepoint count of this string bin (NOT byte count)."""
        self._parent.add_operation(StringOperation.strlen(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_substr(self, start: int, end: Optional[int] = None) -> _T:
        """Read codepoints from ``start`` to ``end`` (exclusive); or to bin end when ``end=None``."""
        self._parent.add_operation(  # type: ignore[union-attr]
            StringOperation.substr(self._bin, start, end),
        )
        return self._parent

    def str_char_at(self, index: int) -> _T:
        """Read the codepoint at ``index`` as a one-codepoint string."""
        self._parent.add_operation(StringOperation.char_at(self._bin, index))  # type: ignore[union-attr]
        return self._parent

    def str_find(self, needle: str, occurrence: Optional[int] = None) -> _T:
        """Read the codepoint index of the first (or N-th) occurrence of ``needle``; -1 if absent."""
        self._parent.add_operation(  # type: ignore[union-attr]
            StringOperation.find(self._bin, needle, occurrence),
        )
        return self._parent

    def str_contains(self, needle: str) -> _T:
        """Read a bool: ``True`` iff this bin contains ``needle`` as a substring."""
        self._parent.add_operation(StringOperation.contains(self._bin, needle))  # type: ignore[union-attr]
        return self._parent

    def str_starts_with(self, prefix: str) -> _T:
        """Read a bool: ``True`` iff this bin starts with ``prefix``.

        Matching is Unicode canonical, not byte-exact: a prefix in a different
        normalization form than the stored value still matches.
        """
        self._parent.add_operation(StringOperation.starts_with(self._bin, prefix))  # type: ignore[union-attr]
        return self._parent

    def str_ends_with(self, suffix: str) -> _T:
        """Read a bool: ``True`` iff this bin ends with ``suffix``.

        Matching is Unicode canonical, not byte-exact: a suffix in a different
        normalization form than the stored value still matches.
        """
        self._parent.add_operation(StringOperation.ends_with(self._bin, suffix))  # type: ignore[union-attr]
        return self._parent

    def str_to_integer(self) -> _T:
        """Parse this bin as an ``int64``.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_CONVERSION_FAILED``) on bad input.
        """
        self._parent.add_operation(StringOperation.to_integer(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_to_double(self) -> _T:
        """Parse this bin as a ``float64``.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_CONVERSION_FAILED``) on bad input.
        """
        self._parent.add_operation(StringOperation.to_double(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_byte_length(self) -> _T:
        """Read the UTF-8 byte count of this string bin."""
        self._parent.add_operation(StringOperation.byte_length(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_is_numeric(self, numeric_type: Optional[StringNumericType] = None) -> _T:
        """Read a bool: ``True`` iff this bin parses as a number.

        Pass ``numeric_type`` to restrict to ``StringNumericType.INT`` /
        ``StringNumericType.FLOAT``; default ``ANY`` accepts either.
        """
        self._parent.add_operation(  # type: ignore[union-attr]
            StringOperation.is_numeric(self._bin, numeric_type),
        )
        return self._parent

    def str_is_upper(self) -> _T:
        """Read a bool: ``True`` iff every cased codepoint is uppercase."""
        self._parent.add_operation(StringOperation.is_upper(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_is_lower(self) -> _T:
        """Read a bool: ``True`` iff every cased codepoint is lowercase."""
        self._parent.add_operation(StringOperation.is_lower(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_to_blob(self) -> _T:
        """Read the UTF-8 bytes of this string bin as a blob."""
        self._parent.add_operation(StringOperation.to_blob(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_split(self, separator: Optional[str] = None) -> _T:
        """Read a list of strings.

        With ``separator=None`` returns one element per codepoint; with a
        separator returns the substrings between separator occurrences
        (singleton list when separator is absent).
        """
        self._parent.add_operation(StringOperation.split(self._bin, separator))  # type: ignore[union-attr]
        return self._parent

    def str_b64_decode(self) -> _T:
        """Treat this bin as base64-encoded text; return the decoded bytes as a blob.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_B64_INVALID``) if the bin is not valid base64.
        """
        self._parent.add_operation(StringOperation.b64_decode(self._bin))  # type: ignore[union-attr]
        return self._parent

    def str_regex_compare(self, pattern: str, flags: int | StringWriteFlags | StringRegexFlags = 0) -> _T:
        """Read a bool: ``True`` iff the ICU regex ``pattern`` matches this bin.

        ``flags`` is an OR-combined :class:`StringRegexFlags` bitmask.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_REGEX_LIMIT_EXCEEDED``) if matching exceeds
        the server's regex resource budget.
        """
        self._parent.add_operation(  # type: ignore[union-attr]
            StringOperation.regex_compare(self._bin, pattern, int(flags)),
        )
        return self._parent

    def read_as_string(self) -> _T:
        """Convert any bin to its string representation.

        Type-agnostic — the source bin need not be a string, which is why
        this method carries no ``str_`` prefix (``str_to_integer`` and
        friends genuinely require a string source). Accepts ``bool`` /
        ``int`` / ``float`` / ``string`` / ``blob`` source types; any other
        type returns ``BIN_TYPE_ERROR`` from the server, and a blob that is
        not valid UTF-8 returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_UTF8_INVALID``).
        """
        self._parent.add_operation(StringOperation.to_string(self._bin))  # type: ignore[union-attr]
        return self._parent

    # -- Expression read ------------------------------------------------------

    def select_from(
        self,
        expression: Union[str, PreparedAel, FilterExpression],
        *params: Any,
        ignore_eval_failure: bool = False,
    ) -> _T:
        """Read a computed value into this bin using an AEL expression.

        The result appears as a virtual bin in the returned record.

        Args:
            expression: AEL string, ``PreparedAel`` template or pre-built
                FilterExpression.
            *params: One mapping of placeholder name to value for a
                ``PreparedAel`` template; a plain string takes none.
            ignore_eval_failure: If True, silently return None when the
                expression cannot be evaluated (e.g. missing bin).

        Returns:
            The parent builder for method chaining.
        """
        flags = ExpReadFlags.EVAL_NO_FAIL if ignore_eval_failure else ExpReadFlags.DEFAULT
        expression = bind_prepared_ael_params(expression, params)
        if isinstance(expression, str):
            expr = self._parent._filter_expression_from_ael(expression)  # type: ignore[union-attr]
        else:
            expr = expression
        self._parent.add_operation(ExpOperation.read(self._bin, expr, flags))  # type: ignore[union-attr]
        return self._parent

    # -- Write transitions (delegate to parent) -------------------------------

    def _start_write_verb(
        self, op_type: str, arg1: Union[Key, List[Key]], *more_keys: Key,
    ) -> WriteSegmentBuilder:
        return self._parent._start_write_verb(op_type, arg1, *more_keys)  # type: ignore[union-attr]

    # -- Map navigation (singular -> CdtReadBuilder) --------------------------

    def on_map_index(self, index: int) -> CdtReadBuilder[_T]:
        """Navigate to a map element by index.

        Args:
            index: List index (0-based, negative counts from end).

        Returns:
            :class:`CdtReadBuilder` for reading the targeted element(s).
        """
        b = self._bin
        return CdtReadBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_index(b, index, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=lambda: CTX.map_index(index), filterable=False,
        )

    def on_each_child(self) -> CdtPathBuilder[_T]:
        """Select every child of this bin, for a path read or modify.

        Walks a whole level instead of one element, so the terminal applies
        across the selection: ``collect_values()`` reads them all,
        ``modify_by(expr)`` rewrites them all. Chain again to go deeper.

        Example::

            await session.update(key).bin("nums").on_each_child().modify_by(
                Exp.num_add([Exp.int_loop_var(LoopVarPart.VALUE), Exp.val(10)])
            ).execute()

        Returns:
            :class:`CdtPathBuilder` for further navigation or a terminal.
        """
        return CdtPathBuilder(self._parent, self._bin, [CTX.all_children()])

    def on_each_child_where(self, predicate: Any) -> CdtPathBuilder[_T]:
        """Select the children matching *predicate*.

        Args:
            predicate: An :class:`Exp` over the element's loop variable, e.g.
                ``Exp.gt(Exp.int_loop_var(LoopVarPart.VALUE), Exp.val(5))``.

        Returns:
            :class:`CdtPathBuilder` for further navigation or a terminal.
        """
        return CdtPathBuilder(
            self._parent, self._bin, [CTX.all_children_with_filter(predicate)],
        )

    def on_map_keys_in(self, keys: Iterable[Any]) -> CdtPathBuilder[_T]:
        """Select the map entries whose key is in *keys*, for a path read.

        Args:
            keys: The map keys to select.

        Returns:
            :class:`CdtPathBuilder` for further navigation, an ``and_filter``,
            or a terminal.

        Raises:
            TypeError: If *keys* is a bare ``str``, ``bytes`` or ``bytearray``
                rather than a collection of keys.

        Example::

            over_10 = Exp.gt(Exp.int_loop_var(LoopVarPart.VALUE), Exp.val(10))
            result = await (
                await session.query(key)
                .bin("m").on_map_keys_in(["a", "b", "c"]).and_filter(over_10).collect_map_entries()
                .execute()
            ).first_or_raise()
        """
        return CdtPathBuilder(
            self._parent, self._bin, [CTX.map_keys_in(_value_list(keys, "keys"))],
            filterable=True,
        )

    def on_map_key(
        self, key: Any, *, create_type: Optional[MapOrder] = None,
    ) -> CdtReadBuilder[_T]:
        """Navigate to a map element by key.

        Args:
            key: Map key to target.
            create_type: If set, use a create-on-missing context for this key
                with the given map key order.

        Returns:
            :class:`CdtReadBuilder` for reading the targeted element(s).
        """
        b = self._bin
        if create_type is not None:
            to_ctx = lambda: CTX.map_key_create(key, create_type)
        else:
            to_ctx = lambda: CTX.map_key(key)
        return CdtReadBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key(b, key, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=to_ctx,
        )

    def on_map_rank(self, rank: int) -> CdtReadBuilder[_T]:
        """Navigate to a map element by rank (0 = lowest value)."""
        b = self._bin
        return CdtReadBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_rank(b, rank, rt),
            MapReturnType, is_map=True,
            bin_name=b, to_ctx=lambda: CTX.map_rank(rank), filterable=False,
        )

    # -- Map navigation (singular invertable -> CdtReadInvertableBuilder) -----

    def on_map_value(self, value: Any) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements matching a value."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value(b, value, rt),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=lambda: CTX.map_value(value),
        )

    # -- Map navigation (range -> CdtReadInvertableBuilder) -------------------

    def on_map_index_range(
        self, index: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements by index range."""
        b = self._bin
        if count is None:
            factory = lambda rt: MapOperation.get_by_index_range_from(b, index, rt)
        else:
            factory = lambda rt: MapOperation.get_by_index_range(b, index, count, rt)
        return CdtReadInvertableBuilder(
            self._parent, factory, MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_key_range(
        self, start: Any, end: Any,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements by key range [start, end)."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key_range(b, start, end, rt),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_rank_range(
        self, rank: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements by rank range."""
        b = self._bin
        if count is None:
            factory = lambda rt: MapOperation.get_by_rank_range_from(b, rank, rt)
        else:
            factory = lambda rt: MapOperation.get_by_rank_range(b, rank, count, rt)
        return CdtReadInvertableBuilder(
            self._parent, factory, MapReturnType, is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_value_range(
        self, start: Any, end: Any,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements by value range [start, end)."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value_range(b, start, end, rt),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_key_relative_index_range(
        self, key: Any, index: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map entries by index range relative to an anchor key.

        Args:
            key: Map key to target.
            index: List index (0-based, negative counts from end).
            count: Maximum entries to select; ``None`` for all remaining.

        Returns:
            :class:`CdtReadInvertableBuilder` for reading the targeted element(s).
        """
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key_relative_index_range(
                b, key, index, count, rt,
            ),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_value_relative_rank_range(
        self, value: Any, rank: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map entries by value rank range relative to an anchor value."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=None,
        )

    # -- Map navigation (list selectors -> CdtReadInvertableBuilder) ----------

    def on_map_key_list(self, keys: List[Any]) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements matching a list of keys.

        Args:
            keys: Map keys to match.

        Returns:
            :class:`CdtReadInvertableBuilder` for reading the matched elements.

        Raises:
            TypeError: If *keys* is a bare ``str``, ``bytes`` or ``bytearray``
                rather than a collection of keys.
        """
        keys = _value_list(keys, "keys")
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_key_list(b, keys, rt),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=None,
        )

    def on_map_value_list(self, values: List[Any]) -> CdtReadInvertableBuilder[_T]:
        """Navigate to map elements matching a list of values.

        Args:
            values: Values to match.

        Returns:
            :class:`CdtReadInvertableBuilder` for reading the matched elements.

        Raises:
            TypeError: If *values* is a bare ``str``, ``bytes`` or
                ``bytearray`` rather than a collection of values.
        """
        values = _value_list(values, "values")
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: MapOperation.get_by_value_list(b, values, rt),
            MapReturnType,
            is_map=True,
            bin_name=b, to_ctx=None,
        )

    # -- List navigation (singular -> CdtReadBuilder) -------------------------

    def on_list_index(
        self, index: int,
        *,
        order: Optional[ListOrderType] = None,
        pad: bool = False,
    ) -> CdtReadBuilder[_T]:
        """Navigate to a list element by index.

        Args:
            order: If set (or if *pad* is ``True``), use create-on-missing
                list context with this order; when only *pad* is ``True``,
                defaults to :data:`~aerospike_native.ListOrderType.UNORDERED`.
            pad: When using create-on-missing context, allow sparse indexes.

        Example::
            .bin("items").on_list_index(-1).get_values()
        """
        b = self._bin
        use_create = order is not None or pad
        if use_create:
            eff_order = order if order is not None else ListOrderType.UNORDERED
            to_ctx = lambda: CTX.list_index_create(index, eff_order, pad)
        else:
            to_ctx = lambda: CTX.list_index(index)
        return CdtReadBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_index(b, index, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=to_ctx,
        )

    def on_list_rank(self, rank: int) -> CdtReadBuilder[_T]:
        """Navigate to a list element by rank (0 = lowest value)."""
        b = self._bin
        return CdtReadBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_rank(b, rank, rt),
            ListReturnType, is_map=False,
            bin_name=b, to_ctx=lambda: CTX.list_rank(rank),
        )

    # -- List navigation (singular invertable -> CdtReadInvertableBuilder) ----

    def on_list_value(self, value: Any) -> CdtReadInvertableBuilder[_T]:
        """Navigate to list elements matching a value."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value(b, value, rt),
            ListReturnType,
            is_map=False,
            bin_name=b, to_ctx=lambda: CTX.list_value(value),
        )

    # -- List navigation (range -> CdtReadInvertableBuilder) ------------------

    def on_list_index_range(
        self, index: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to list elements by index range."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_index_range(b, index, count, rt),
            ListReturnType,
            is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_rank_range(
        self, rank: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to list elements by rank range."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_rank_range(b, rank, count, rt),
            ListReturnType,
            is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_value_range(
        self, start: Any, end: Any,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to list elements by value range [start, end)."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value_range(b, start, end, rt),
            ListReturnType,
            is_map=False,
            bin_name=b, to_ctx=None,
        )

    def on_list_value_relative_rank_range(
        self, value: Any, rank: int, count: Optional[int] = None,
    ) -> CdtReadInvertableBuilder[_T]:
        """Navigate to list elements by value rank range relative to an anchor value."""
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ),
            ListReturnType,
            is_map=False,
            bin_name=b, to_ctx=None,
        )

    # -- List navigation (list selector -> CdtReadInvertableBuilder) ----------

    def on_list_value_list(self, values: List[Any]) -> CdtReadInvertableBuilder[_T]:
        """Navigate to list elements matching a list of values.

        Args:
            values: Values to match.

        Returns:
            :class:`CdtReadInvertableBuilder` for reading the matched elements.

        Raises:
            TypeError: If *values* is a bare ``str``, ``bytes`` or
                ``bytearray`` rather than a collection of values.
        """
        values = _value_list(values, "values")
        b = self._bin
        return CdtReadInvertableBuilder(
            self._parent,
            lambda rt: ListOperation.get_by_value_list(b, values, rt),
            ListReturnType,
            is_map=False,
            bin_name=b, to_ctx=None,
        )
