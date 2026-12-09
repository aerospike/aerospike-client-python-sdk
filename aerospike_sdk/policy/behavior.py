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

"""Behavior - Scope-aware configuration for operation policies."""

from __future__ import annotations

import logging
import threading
import weakref
from datetime import timedelta
from typing import ClassVar, Dict, Iterable, List, Optional, Tuple

from aerospike_native import CommitLevel, ReadModeAP, ReadModeSC, Replica

from aerospike_sdk.loggers import SdkLoggers
from aerospike_sdk.policy.behavior_registry import _register
from aerospike_sdk.policy.behavior_settings import (
    Mode,
    OpKind,
    OpShape,
    Scope,
    Settings,
    resolution_order,
)
from aerospike_sdk.policy.selector import Selector, _check_applicable

log = logging.getLogger(SdkLoggers.BEHAVIOR)

_OpKey = Tuple[OpKind, OpShape, Mode]
_OnEntry = Tuple[Selector, Settings]

# Guards session registration (create_session) against the reload walk
# (config poller thread / task). Never taken on the operation path.
_sessions_lock = threading.Lock()

_ALL_KEYS: List[_OpKey] = [
    (kind, shape, mode) for kind in OpKind for shape in OpShape for mode in Mode
]

# The system transaction phases resolve beside the matrix, not inside it:
# their shape and mode are protocol constants (verify is a batch of reads,
# roll a batch of writes, both against a strong-consistency namespace), so
# they layer as (ALL, <txn scope>) plus the parent chain.
_TXN_SCOPES: Tuple[Scope, Scope] = (Scope.SYSTEM_TXN_VERIFY, Scope.SYSTEM_TXN_ROLL)


class Behavior:
    """Immutable, scope-aware configuration for Aerospike operation policies.

    A Behavior holds a set of scope-keyed ``Settings`` patches that are
    resolved at operation time based on the operation's kind, shape, and
    namespace mode.  More-specific scopes override less-specific ones,
    and a child Behavior inherits from its parent.

    Resolved settings are eagerly cached at construction time so that
    ``get_settings()`` is a simple dict lookup.

    Example::

        # Use a pre-defined behavior
        session = cluster.create_session(Behavior.DEFAULT)

        # Derive a custom behavior with scope-specific overrides
        fast = Behavior.DEFAULT.derive_with_changes(
            "fast_reads",
            reads=Settings(total_timeout=timedelta(milliseconds=200)),
            reads_batch=Settings(max_concurrent_nodes=8),
        )
        session = cluster.create_session(fast)

    Attributes:
        DEFAULT: Balanced defaults (1 s total / 30 s socket timeout, 2
            retries; queries and background ops carry their own timeouts).
        READ_FAST: Low-latency reads (200 ms total, 50 ms socket, 3 retries).
        STRICTLY_CONSISTENT: SC-namespace reads with linearizable consistency.
        FAST_RACK_AWARE: Low-latency rack-preferred reads.
    """

    DEFAULT: ClassVar[Behavior]
    READ_FAST: ClassVar[Behavior]
    STRICTLY_CONSISTENT: ClassVar[Behavior]
    FAST_RACK_AWARE: ClassVar[Behavior]

    __slots__ = (
        "_name", "_patches", "_on", "_parent", "_children", "_resolved", "_resolved_txn",
        "_sessions",
    )

    def __init__(
        self,
        name: str,
        patches: Dict[Scope, Settings],
        parent: Optional[Behavior] = None,
        *,
        on: Optional[Iterable[_OnEntry]] = None,
    ) -> None:
        """Create a behavior that layers ``patches`` over ``parent``.

        Prefer :meth:`derive_with_changes`, which takes keyword scopes and
        sets the parent for you.

        Example::

            verbose = Behavior(
                "verbose-errors",
                {Scope.ALL: Settings(error_detail_verbosity=ErrorDetailVerbosity.MESSAGE)},
            )
            session = cluster.create_session(verbose)

        Args:
            name: Identifier for the behavior, used by the registry and
                config files.
            patches: Scope-keyed settings layered over the parent's.
            parent: Behavior to inherit from. Omit it to inherit from
                :attr:`DEFAULT`; a behavior with no defaults beneath it
                would lose settings such as durable deletes on
                strong-consistency namespaces.
            on: ``(Selector, Settings)`` pairs applied after ``patches``.

        Raises:
            TypeError: An ``on`` entry is not a ``(Selector, Settings)`` pair.
            ValueError: An ``on`` entry sets a field its selector cannot use.

        See Also:
            :meth:`derive_with_changes`: The keyword-based way to derive.
        """
        self._init(name, patches, Behavior.DEFAULT if parent is None else parent, on)

    @classmethod
    def _root(cls, name: str, patches: Dict[Scope, Settings]) -> Behavior:
        """Build a behavior with no parent; only :attr:`DEFAULT` is one."""
        root = cls.__new__(cls)
        root._init(name, patches, None, None)
        return root

    def _init(
        self,
        name: str,
        patches: Dict[Scope, Settings],
        parent: Optional[Behavior],
        on: Optional[Iterable[_OnEntry]],
    ) -> None:
        self._name = name
        self._patches: Dict[Scope, Settings] = dict(patches)
        self._on: Tuple[_OnEntry, ...] = _checked_on(on)
        self._parent = parent
        self._children: List[Behavior] = []
        self._resolved: Dict[_OpKey, Settings] = {}
        self._resolved_txn: Dict[Scope, Settings] = {}
        # Live sessions bound to this behavior; config hot-reload pushes
        # rebuilt policies into them so nothing checks on the op path.
        self._sessions: weakref.WeakSet = weakref.WeakSet()
        if parent is not None:
            parent._children.append(self)
        self._build_cache()
        _register(self)

    # -- Core API -------------------------------------------------------------

    @property
    def name(self) -> str:
        """Identifier for this behavior (for example ``'DEFAULT'``)."""
        return self._name

    @property
    def parent(self) -> Optional[Behavior]:
        """Behavior from which this one inherits; ``None`` only for :attr:`DEFAULT`."""
        return self._parent

    @property
    def children(self) -> List[Behavior]:
        """Behaviors layered directly on this one.

        These are the behaviors made with :meth:`derive_with_changes` or
        constructed with this one as ``parent``. For :attr:`DEFAULT` that
        includes every behavior constructed without a ``parent``.
        """
        return list(self._children)

    def get_settings(
        self,
        kind: OpKind,
        shape: OpShape,
        mode: Mode = Mode.AP,
    ) -> Settings:
        """Return the fully-resolved Settings for the given operation context.

        This is a cached O(1) dict lookup; the matrix is pre-computed at
        construction time.
        """
        return self._resolved[(kind, shape, mode)]

    def get_txn_verify_settings(self) -> Settings:
        """Return the resolved settings for the transaction verify phase.

        The verify phase re-reads every record a transaction touched to
        confirm its version before commit. Its shape and mode are fixed by
        the protocol (a batch of reads against a strong-consistency
        namespace), so the cell resolves from the ``ALL`` scope plus the
        ``system_txn_verify`` scope, layered through the parent chain.

        This is a cached O(1) dict lookup, like :meth:`get_settings`.

        Returns:
            The fully-resolved :class:`Settings` for the verify phase.

        Example::

            patient_commits = Behavior.DEFAULT.derive_with_changes(
                "patient_commits",
                system_txn_verify=Settings(total_timeout=timedelta(seconds=30)),
            )
            verify = patient_commits.get_txn_verify_settings()

        See Also:
            :meth:`get_txn_roll_settings`: The roll (commit/abort) phase.
        """
        return self._resolved_txn[Scope.SYSTEM_TXN_VERIFY]

    def get_txn_roll_settings(self) -> Settings:
        """Return the resolved settings for the transaction roll phase.

        The roll phase moves every record a transaction touched forward on
        commit or back on abort. Like verify, its shape and mode are fixed
        by the protocol (a batch of writes against a strong-consistency
        namespace), so the cell resolves from the ``ALL`` scope plus the
        ``system_txn_roll`` scope, layered through the parent chain.

        This is a cached O(1) dict lookup, like :meth:`get_settings`.

        Returns:
            The fully-resolved :class:`Settings` for the roll phase.

        See Also:
            :meth:`get_txn_verify_settings`: The pre-commit verify phase.
        """
        return self._resolved_txn[Scope.SYSTEM_TXN_ROLL]

    def clear_cache(self) -> None:
        """Recompute the resolved settings matrix and cascade to children.

        Live sessions bound to this behavior have their cached policies
        rebuilt and swapped in, so settings changes reach them without any
        per-operation check.
        """
        self._build_cache()
        with _sessions_lock:
            sessions = list(self._sessions)
        for session in sessions:
            session._refresh_cached_policies()
        for child in self._children:
            child.clear_cache()

    def _register_session(self, session: object) -> None:
        """Track a live session for config hot-reload policy pushes."""
        with _sessions_lock:
            self._sessions.add(session)

    def _reload_patches(self, patches: Dict[Scope, Settings]) -> None:
        """Replace this behavior's patches wholesale and re-resolve.

        Used by config-file hot-reload; existing references (registry
        entries, child behaviors, live sessions) observe the new settings.
        ``on`` entries go too: the file has no form for them, and a behavior
        it redefines is exactly what the file says.
        """
        if self._on:
            log.info(
                "Behavior %r reloaded from the config file; dropped %d on entr%s set in code",
                self._name, len(self._on), "y" if len(self._on) == 1 else "ies",
            )
        self._patches = dict(patches)
        self._on = ()
        self.clear_cache()

    def derive_with_changes(
        self,
        name: str,
        *,
        on: Optional[Iterable[_OnEntry]] = None,
        all: Optional[Settings] = None,
        reads: Optional[Settings] = None,
        reads_point: Optional[Settings] = None,
        reads_batch: Optional[Settings] = None,
        reads_query: Optional[Settings] = None,
        reads_ap: Optional[Settings] = None,
        reads_sc: Optional[Settings] = None,
        writes: Optional[Settings] = None,
        writes_retryable: Optional[Settings] = None,
        writes_non_retryable: Optional[Settings] = None,
        writes_point: Optional[Settings] = None,
        writes_batch: Optional[Settings] = None,
        writes_query: Optional[Settings] = None,
        writes_ap: Optional[Settings] = None,
        writes_sc: Optional[Settings] = None,
        system_txn_verify: Optional[Settings] = None,
        system_txn_roll: Optional[Settings] = None,
    ) -> Behavior:
        """Create a child Behavior with the specified overrides.

        Each keyword names the operations its ``Settings`` apply to.
        ``all`` covers every operation; narrower scopes such as ``reads``
        or ``writes_sc`` override it for their operations. Fields left
        unset inherit from this behavior.

        A keyword covers one dimension: a kind, a shape, a retryability or
        a mode. To target a combination, such as retryable point writes on
        AP namespaces, pass ``on`` a list of ``(selector, Settings)`` pairs.

        The new behavior's settings resolve in three steps, later winning
        on each field a step sets:

        1. This behavior's own resolved settings.
        2. The keywords, in a fixed order whatever order they are written
           in: ``all``, then ``reads`` / ``writes``, then mode, then
           retryability, then shape.
        3. The ``on`` entries whose selector matches, in list order.

        So an ``on`` entry overrides any keyword of the same call, and
        among ``on`` entries the later one wins; there is no ranking by
        how narrow a selector is.

        Example::

            from datetime import timedelta

            from aerospike_sdk.policy import CommitLevel, Selector, Settings

            fast_reads = Behavior.DEFAULT.derive_with_changes(
                "fast_reads",
                all=Settings(max_retries=1),
                reads=Settings(total_timeout=timedelta(milliseconds=200)),
            )

            critical_writes = Behavior.DEFAULT.derive_with_changes(
                "critical_writes",
                on=[
                    (Selector.writes().retryable().point().ap(), Settings(
                        total_timeout=timedelta(seconds=5),
                        max_retries=4,
                        commit_level=CommitLevel.COMMIT_ALL,
                    )),
                ],
            )

        Args:
            name: Name of the new behavior.
            on: ``(selector, Settings)`` pairs, applied in order after the
                keywords. A :class:`~aerospike_sdk.policy.selector.Selector`
                may appear more than once; every entry applies.
            all: Settings for every operation.
            reads: Settings for all reads; ``reads_point``, ``reads_batch``,
                ``reads_query``, ``reads_ap``, and ``reads_sc`` narrow that
                by shape or consistency mode.
            writes: Settings for all writes; ``writes_retryable``,
                ``writes_non_retryable``, ``writes_point``, ``writes_batch``,
                ``writes_query``, ``writes_ap``, and ``writes_sc`` narrow
                that by retryability, shape, or consistency mode. A write is
                retryable when every operation it carries is idempotent:
                puts (``set_to``, ``put``, ``remove_bin``), deletes, touches,
                and reads. ``add``, ``append``, ``prepend``, every list, map,
                bit, HLL, string, or expression modify, and any UDF make it
                non-retryable; a batch is retryable only when every row is.
            system_txn_verify: Settings for transaction verify commands.
            system_txn_roll: Settings for transaction roll-forward and
                roll-back commands.

        Returns:
            A new :class:`Behavior` whose parent is this behavior.

        Raises:
            TypeError: If an element of *on* is not a
                ``(Selector, Settings)`` pair.
            ValueError: If an *on* entry sets a field that applies to none
                of the operations its selector covers, such as
                ``commit_level`` on a read selector.

        See Also:
            :meth:`get_settings`: Resolve the effective settings for an
            operation.
            :class:`~aerospike_sdk.policy.selector.Selector`: How to name a
            combination of operations.
        """
        patches: Dict[Scope, Settings] = {}

        _set_if(patches, Scope.ALL, all)
        _set_if(patches, Scope.READS, reads)
        _set_if(patches, Scope.READS_POINT, reads_point)
        _set_if(patches, Scope.READS_BATCH, reads_batch)
        _set_if(patches, Scope.READS_QUERY, reads_query)
        _set_if(patches, Scope.READS_AP, reads_ap)
        _set_if(patches, Scope.READS_SC, reads_sc)
        _set_if(patches, Scope.WRITES, writes)
        _set_if(patches, Scope.WRITES_RETRYABLE, writes_retryable)
        _set_if(patches, Scope.WRITES_NON_RETRYABLE, writes_non_retryable)
        _set_if(patches, Scope.WRITES_POINT, writes_point)
        _set_if(patches, Scope.WRITES_BATCH, writes_batch)
        _set_if(patches, Scope.WRITES_QUERY, writes_query)
        _set_if(patches, Scope.WRITES_AP, writes_ap)
        _set_if(patches, Scope.WRITES_SC, writes_sc)
        _set_if(patches, Scope.SYSTEM_TXN_VERIFY, system_txn_verify)
        _set_if(patches, Scope.SYSTEM_TXN_ROLL, system_txn_roll)

        return Behavior(name=name, patches=patches, parent=self, on=on)

    def find_behavior(self, name: str) -> Optional[Behavior]:
        """Search this behavior and its descendants for one with *name*.

        Returns:
            The matching :class:`Behavior`, or ``None`` if not found.
        """
        if self._name == name:
            return self
        for child in self._children:
            found = child.find_behavior(name)
            if found is not None:
                return found
        return None

    def explain(self) -> str:
        """Return a human-readable summary of overrides and resolved settings.

        Example::

            print(behavior.explain())

        Returns:
            Multi-line string with overrides and the full resolved settings matrix.
        """
        lines: list[str] = [f"Behavior: {self._name}"]

        lines.append("--- Patches ---")
        if not self._patches and not self._on:
            lines.append("(no overrides)")
        for i, (scope, settings) in enumerate(self._patches.items(), 1):
            lines.append(f"{i:02d} {scope.value} -> {settings}")
        for i, (selector, settings) in enumerate(self._on, len(self._patches) + 1):
            lines.append(f"{i:02d} on {selector} -> {settings}")

        lines.append("--- Resolved Matrix ---")
        for key in _ALL_KEYS:
            kind, shape, mode = key
            s = self._resolved.get(key)
            if s is not None:
                lines.append(f"{kind.value}:{shape.value}:{mode.value} => {s}")

        for scope in _TXN_SCOPES:
            s = self._resolved_txn.get(scope)
            if s is not None:
                lines.append(f"{scope.value} => {s}")

        return "\n".join(lines)

    # -- Internal -------------------------------------------------------------

    def _build_cache(self) -> None:
        """Pre-compute the resolved Settings for every OpKey and txn phase."""
        self._resolved = {key: self._resolve(*key) for key in _ALL_KEYS}
        self._resolved_txn = {scope: self._resolve_txn(scope) for scope in _TXN_SCOPES}

    def _resolve(self, kind: OpKind, shape: OpShape, mode: Mode) -> Settings:
        """Walk the parent chain and layer patches (uncached)."""
        if self._parent is not None:
            base = self._parent._resolve(kind, shape, mode)
        else:
            base = Settings()
        for scope in resolution_order(kind, shape, mode):
            patch = self._patches.get(scope)
            if patch is not None:
                base = Settings.merge(base, patch)
        for selector, settings in self._on:
            if selector._matches(kind, shape, mode):
                base = Settings.merge(base, settings)
        return base

    def _resolve_txn(self, txn_scope: Scope) -> Settings:
        """Walk the parent chain and layer (ALL, txn scope) patches (uncached)."""
        if self._parent is not None:
            base = self._parent._resolve_txn(txn_scope)
        else:
            base = Settings()
        for scope in (Scope.ALL, txn_scope):
            patch = self._patches.get(scope)
            if patch is not None:
                base = Settings.merge(base, patch)
        for selector, settings in self._on:
            if selector._matches_txn(txn_scope):
                base = Settings.merge(base, settings)
        return base

    def __repr__(self) -> str:
        parts = [f"<Behavior {self._name!r}"]
        if self._parent is not None:
            parts.append(f"parent={self._parent._name!r}")
        parts.append(f"patches={len(self._patches)}")
        if self._on:
            parts.append(f"on={len(self._on)}")
        if self._children:
            parts.append(f"children={len(self._children)}")
        return " ".join(parts) + ">"


# -- Helpers ------------------------------------------------------------------

def _checked_on(on: Optional[Iterable[_OnEntry]]) -> Tuple[_OnEntry, ...]:
    """Copy *on* to a tuple, checking each entry's shape and field applicability."""
    if on is None:
        return ()
    entries = tuple(on)
    for position, entry in enumerate(entries):
        if not (
            isinstance(entry, tuple)
            and len(entry) == 2
            and isinstance(entry[0], Selector)
            and isinstance(entry[1], Settings)
        ):
            raise TypeError(
                f"on[{position}] must be a (Selector, Settings) pair, "
                f"got {type(entry).__name__} {entry!r}"
            )
        _check_applicable(*entry)
    return entries


def _set_if(patches: Dict[Scope, Settings], scope: Scope, settings: Optional[Settings]) -> None:
    if settings is not None:
        patches[scope] = settings


# -- Pre-defined Behaviors ---------------------------------------------------

Behavior.DEFAULT = Behavior._root(
    name="DEFAULT",
    patches={
        Scope.ALL: Settings(
            # 1 s total / 30 s socket: the total is the hard per-call SLA cap
            # and the value every other Aerospike client defaults to; query
            # shapes override the total below because streaming calls cannot
            # live under a point-op cap.
            total_timeout=timedelta(seconds=1),
            socket_timeout=timedelta(seconds=30),
            max_retries=2,
            retry_delay=timedelta(0),
            # False: storing the user key with every record is an opt-in
            # storage/wire cost, not a default.
            send_key=False,
            replica=Replica.SEQUENCE,
            # Pinned explicitly (not left to the client default) so the wire
            # behavior cannot drift under a dependency upgrade. ONE reads a
            # single replica; ALL would consult duplicate partition copies
            # during migration windows. SESSION is pinned for the same
            # reason: it already is the wire default.
            read_mode_ap=ReadModeAP.ONE,
            read_mode_sc=ReadModeSC.SESSION,
            durable_delete=False,
            max_concurrent_nodes=1,
            read_touch_ttl_percent=0,
        ),
        # Batch and query shapes fan out to every node in parallel
        # (max_concurrent_nodes=0 = unbounded), matching the core's own
        # defaults, rather than the serial value (1) inherited from Scope.ALL.
        # For batch, 0 maps to parallel concurrency on the wire; a per-scope or
        # per-call value of 1 still selects sequential. For query, the serial
        # default made multi-node scans ~N× slower.
        Scope.READS_BATCH: Settings(
            allow_inline=True,
            allow_inline_ssd=False,
            max_concurrent_nodes=0,
        ),
        Scope.READS_QUERY: Settings(
            # Queries stream for as long as the data takes; 0 disables the
            # total cap (each socket read is still bounded by socket_timeout).
            total_timeout=timedelta(0),
            max_retries=5,
            record_queue_size=5000,
            max_concurrent_nodes=0,
            # A where-clause query that no secondary index can serve falls back
            # to a primary-index (full-set) scan. Set False (on the Behavior or
            # a per-query hint) to reject the fallback instead. Only affects
            # clusters supporting field 44 query selection; queries without a
            # where clause are unaffected.
            allow_scans_with_where=True,
        ),
        # Background operations (query-shaped writes). The policy bounds only
        # the per-node job-submit round trip — the job itself runs server-side
        # and is monitored via the returned task, so a generous total covers
        # the fan-out while the 5 s socket cap fails fast on a node that
        # accepts the submit but stalls on its ack. The submit is resubmitted
        # under the retryable budget only when the job's operations are all
        # idempotent; WRITES_NON_RETRYABLE keeps every other job at one
        # attempt, since a resubmitted increment would apply twice.
        Scope.WRITES_QUERY: Settings(
            total_timeout=timedelta(seconds=30),
            socket_timeout=timedelta(seconds=5),
            max_concurrent_nodes=0,
        ),
        # One attempt for a write that would double-apply on a resend (add,
        # append, prepend, any CDT/bit/HLL/string/expression modify, UDF);
        # idempotent writes keep the Scope.ALL budget.
        Scope.WRITES_NON_RETRYABLE: Settings(
            max_retries=0,
        ),
        Scope.WRITES_AP: Settings(
            commit_level=CommitLevel.COMMIT_ALL,
        ),
        Scope.WRITES_SC: Settings(
            durable_delete=True,
        ),
        Scope.WRITES_BATCH: Settings(
            allow_inline=True,
            allow_inline_ssd=False,
            max_concurrent_nodes=0,
        ),
        # System transaction phases, mirroring the client core's own defaults
        # so the out-of-the-box policies match what an unconfigured commit
        # uses. Verify re-reads under linearized consistency from the master;
        # both phases get generous timeouts and retries because giving up
        # mid-commit is far more expensive than a slow one. The fan-out
        # override counters the serial value inherited from Scope.ALL, as the
        # batch shapes above do.
        Scope.SYSTEM_TXN_VERIFY: Settings(
            total_timeout=timedelta(seconds=10),
            socket_timeout=timedelta(seconds=3),
            max_retries=5,
            retry_delay=timedelta(seconds=1),
            replica=Replica.MASTER,
            read_mode_sc=ReadModeSC.LINEARIZE,
            max_concurrent_nodes=0,
        ),
        Scope.SYSTEM_TXN_ROLL: Settings(
            total_timeout=timedelta(seconds=10),
            socket_timeout=timedelta(seconds=3),
            max_retries=5,
            retry_delay=timedelta(seconds=1),
            replica=Replica.MASTER,
            max_concurrent_nodes=0,
        ),
    },
)

Behavior.READ_FAST = Behavior.DEFAULT.derive_with_changes(
    "READ_FAST",
    reads=Settings(
        socket_timeout=timedelta(milliseconds=50),
        total_timeout=timedelta(milliseconds=200),
        max_retries=3,
    ),
)

Behavior.STRICTLY_CONSISTENT = Behavior.DEFAULT.derive_with_changes(
    "STRICTLY_CONSISTENT",
    reads_sc=Settings(read_mode_sc=ReadModeSC.LINEARIZE),
)

Behavior.FAST_RACK_AWARE = Behavior.READ_FAST.derive_with_changes(
    "FAST_RACK_AWARE",
    reads=Settings(replica=Replica.PREFER_RACK),
    reads_sc=Settings(read_mode_sc=ReadModeSC.SESSION),
)
