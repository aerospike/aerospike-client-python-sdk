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

"""Sync MRT test subset: exercises :class:`SyncTransactionalSession`
against a live strong-consistency cluster.

This file is intentionally a focused subset of ``tests/integration/async/
txn_test.py`` — the async suite is the authoritative surface; this
suite verifies the sync wrapper correctly drives the underlying async
path for the critical MRT behaviors (commit, abort, conflict,
outside-txn block, batch).

All tests skip cleanly when the configured namespace is not strong-
consistency, matching the async suite's gate. Namespace selection follows
``integration.sc_namespace_resolve`` (auto-pick the sole SC namespace when env is unset).
Optional ``AEROSPIKE_HOST_SC`` targets an SC cluster while ``AEROSPIKE_HOST`` may point elsewhere.
"""

from __future__ import annotations

from datetime import timedelta

import pytest

from aerospike_sdk import Behavior, DataSet, ResultCode, TxnStatus
from aerospike_sdk.exceptions import AerospikeError, CommitError, TransactionError
from aerospike_sdk.policy import Settings
from aerospike_sdk.sync import TransactionalSession

from integration.sc_namespace_resolve import (
    MultipleScNamespacesError,
    NoStrongConsistencyNamespace,
    pinned_namespace_env_hint,
    resolve_sc_namespace_sync,
    skip_reason_no_sc_namespace,
)


BIN_NAME = "bin"


def _namespaces_on_cluster_hint_sync(session) -> str:
    try:
        names = sorted(session.info().namespaces())
    except Exception:
        return ""
    if not names:
        return ""
    return f" Namespaces on this cluster: {', '.join(names)}."


@pytest.fixture(scope="module")
def sc_namespace(aerospike_host_sc, make_cluster_definition):
    try:
        cluster = make_cluster_definition(aerospike_host_sc, sync=True, auth=True).connect()
    except Exception as exc:
        pytest.skip(f"cluster unreachable at {aerospike_host_sc!r}: {exc}")
    with cluster:
        sess = cluster.create_session()
        try:
            return resolve_sc_namespace_sync(sess)
        except MultipleScNamespacesError as e:
            pytest.skip(
                "Several namespaces have strong-consistency enabled; set "
                f"AEROSPIKE_SC_NAMESPACE to one of: {', '.join(sorted(e.names))}",
            )
        except NoStrongConsistencyNamespace as e:
            pytest.skip(skip_reason_no_sc_namespace(e.namespace_names))


@pytest.fixture(scope="module")
def cluster_sc(aerospike_host_sc, make_cluster_definition):
    """Sync Cluster against the SC test seed (``AEROSPIKE_HOST_SC`` or ``AEROSPIKE_HOST``)."""
    try:
        cluster = make_cluster_definition(aerospike_host_sc, sync=True, auth=True).connect()
    except Exception as exc:
        pytest.skip(f"SC cluster unreachable at {aerospike_host_sc!r}: {exc}")
    with cluster:
        yield cluster


@pytest.fixture
def session(cluster_sc, sc_namespace):
    """Top-level (non-transactional) session; skips if the target namespace
    isn't strong-consistency — matches the async suite's ``assumeTrue`` gate.
    """
    sess = cluster_sc.create_session()
    try:
        status = sess.namespace_sc_status(sc_namespace)
    except Exception as exc:
        pytest.skip(
            f"SC namespace {sc_namespace!r} unreachable "
            f"({exc}); set AEROSPIKE_HOST_SC / AEROSPIKE_HOST / AEROSPIKE_SC_NAMESPACE to an SC cluster"
        )
    if not status.is_sc:
        ns_hint = _namespaces_on_cluster_hint_sync(sess)
        pin = pinned_namespace_env_hint()
        pytest.skip(f"{status.detail}{ns_hint}{pin} MRT tests require SC.")
    return sess


@pytest.fixture
def mrt_set(sc_namespace):
    """DataSet scoped to a dedicated set under the SC namespace."""
    return DataSet.of(sc_namespace, "mrt_sync")


def _fetch_bin(session, key):
    """Return the BIN_NAME value for ``key``, or ``None`` when missing."""
    stream = session.exists(key).execute()
    first = stream.first()
    if first is None or not first.as_bool():
        return None
    stream = session.query(key).execute()
    result = stream.first_or_raise().record_or_raise()
    return result.bins.get(BIN_NAME)


def _reset(session, key) -> None:
    """Delete ``key`` if present so each test starts clean."""
    try:
        session.delete(key).execute()
    except AerospikeError:
        pass


# ---------------------------------------------------------------------------
# Write inside a txn is visible after commit.
# ---------------------------------------------------------------------------
def test_txn_write(session, mrt_set):
    key = mrt_set.id("sync_txn_write")
    _reset(session, key)
    session.upsert(key).put({BIN_NAME: "val1"}).execute()

    def op(tx):
        tx.upsert(key).put({BIN_NAME: "val2"}).execute()

    session.do_in_transaction(op)
    assert _fetch_bin(session, key) == "val2"


# ---------------------------------------------------------------------------
# Single-key rows inside a txn report input position 0, like those outside.
# A txn drops the session's cached policies, so these build their own.
# ---------------------------------------------------------------------------
def test_txn_single_key_rows_report_index_zero(session, mrt_set):
    key = mrt_set.id("sync_txn_index")
    _reset(session, key)

    seen = {}

    def op(tx):
        seen["write"] = tx.upsert(key).put({BIN_NAME: "val1"}).execute().collect()
        seen["bare"] = tx.query(key).execute().collect()
        seen["listed"] = tx.query([key]).execute().collect()

    session.do_in_transaction(op)
    for shape, rows in seen.items():
        assert [(r.is_ok, r.index) for r in rows] == [(True, 0)], shape


# ---------------------------------------------------------------------------
# Abort on context exit leaves the original value.
# ---------------------------------------------------------------------------
def test_txn_abort_rolls_back(session, mrt_set):
    key = mrt_set.id("sync_txn_abort")
    _reset(session, key)
    session.upsert(key).put({BIN_NAME: "val1"}).execute()

    with session.transaction() as tx:
        tx.upsert(key).put({BIN_NAME: "val2"}).execute()
        tx.abort()

    assert _fetch_bin(session, key) == "val1"


# ---------------------------------------------------------------------------
# A finalized session refuses further operations instead of running them
# outside the transaction.
# ---------------------------------------------------------------------------
def test_write_after_abort_is_refused(session, mrt_set):
    key = mrt_set.id("sync_txn_write_after_abort")
    _reset(session, key)
    session.upsert(key).put({BIN_NAME: "before"}).execute()

    with session.transaction() as tx:
        tx.upsert(key).put({BIN_NAME: "inside"}).execute()
        assert tx.abort() is TxnStatus.ABORTED
        with pytest.raises(TransactionError) as excinfo:
            tx.upsert(key).put({BIN_NAME: "escaped"}).execute()
        assert excinfo.value.result_code == ResultCode.TXN_ALREADY_ABORTED

    assert _fetch_bin(session, key) == "before"


def test_write_after_commit_is_refused(session, mrt_set):
    key = mrt_set.id("sync_txn_write_after_commit")
    _reset(session, key)

    with session.transaction() as tx:
        tx.upsert(key).put({BIN_NAME: "inside"}).execute()
        assert tx.commit() is TxnStatus.COMMITTED
        with pytest.raises(TransactionError) as excinfo:
            tx.upsert(key).put({BIN_NAME: "escaped"}).execute()
        assert excinfo.value.result_code == ResultCode.TXN_ALREADY_COMMITTED

    assert _fetch_bin(session, key) == "inside"


# ---------------------------------------------------------------------------
# Nested txn writing the same key gets MRT_BLOCKED.
# ---------------------------------------------------------------------------
def test_txn_write_conflict(session, mrt_set):
    key = mrt_set.id("sync_txn_conflict")
    _reset(session, key)

    def outer(tx1):
        tx1.upsert(key).put({BIN_NAME: "val1"}).execute()

        with session.transaction() as tx2:
            with pytest.raises(AerospikeError) as excinfo:
                tx2.upsert(key).put({BIN_NAME: "val2"}).execute()
            assert excinfo.value.result_code == ResultCode.MRT_BLOCKED
            tx2.abort()

    session.do_in_transaction(outer)
    assert _fetch_bin(session, key) == "val1"


# ---------------------------------------------------------------------------
# Outside-txn write while a txn holds the key is blocked.
# ---------------------------------------------------------------------------
def test_txn_write_block(session, mrt_set):
    key = mrt_set.id("sync_txn_block")
    _reset(session, key)
    session.upsert(key).put({BIN_NAME: "val1"}).execute()

    def op(tx):
        tx.upsert(key).put({BIN_NAME: "val2"}).execute()

        with pytest.raises(AerospikeError) as excinfo:
            session.upsert(key).put({BIN_NAME: "val3"}).execute()
        assert excinfo.value.result_code == ResultCode.MRT_BLOCKED

    session.do_in_transaction(op)
    assert _fetch_bin(session, key) == "val2"


# ---------------------------------------------------------------------------
# 10-key batch upsert under a txn commits all together.
# ---------------------------------------------------------------------------
def test_txn_batch(session, mrt_set):
    keys = [mrt_set.id(100 + i) for i in range(10)]
    for k in keys:
        _reset(session, k)
        session.upsert(k).put({BIN_NAME: 1}).execute()

    def op(tx):
        stream = tx.upsert(keys).set_to(BIN_NAME, 2).execute()
        count = 0
        for result in stream:
            result.record_or_raise()
            count += 1
        assert count == len(keys)

    session.do_in_transaction(op)
    for k in keys:
        assert _fetch_bin(session, k) == 2


# ---------------------------------------------------------------------------
# Phase-3 hoist gate: sync ``Cluster.transaction()`` forwarding.
# The SC tests above drive ``session.transaction()``; the cluster-level entry
# point had no sync coverage. Construction-only, so it runs without an SC
# namespace — it pins that Cluster forwards its behavior to the right leaf
# before that path is hoisted onto a shared cluster base.
# ---------------------------------------------------------------------------
def test_cluster_transaction_forwards_behavior(aerospike_host, make_cluster_definition):
    custom = Behavior.DEFAULT.derive_with_changes(name="sync_cluster_mrt")
    with make_cluster_definition(aerospike_host, sync=True).connect() as cluster:
        tx = cluster.transaction(custom)
        assert isinstance(tx, TransactionalSession)
        assert tx.behavior is custom
        default_tx = cluster.transaction()
        assert default_tx.behavior is Behavior.DEFAULT


# ---------------------------------------------------------------------------
# 10-key batch upsert rolled back.
# ---------------------------------------------------------------------------
def test_txn_batch_abort(session, mrt_set):
    keys = [mrt_set.id(200 + i) for i in range(10)]
    for k in keys:
        _reset(session, k)
        session.upsert(k).put({BIN_NAME: 1}).execute()

    with session.transaction() as tx:
        stream = tx.upsert(keys).set_to(BIN_NAME, 2).execute()
        for result in stream:
            result.record_or_raise()
        tx.abort()

    for k in keys:
        assert _fetch_bin(session, k) == 1


class TestCommitRetrySync:
    """Commit-failure handling through the blocking entry points.

    The sync unit tests drive this logic against a stand-in client, and the
    async suite drives it against a real server -- but neither exercises the
    blocking driver, which is a separate path into the same client. This
    covers that: a commit failure raised inside it has to reach the caller
    intact for the retry loop to classify it at all.
    """

    def test_transient_commit_conflict_is_retried(self, session, mrt_set):
        key = mrt_set.id("sync_commit_retry_transient")
        session.upsert(key).put({BIN_NAME: "seed"}).execute()
        attempts = 0

        def operation(tx):
            nonlocal attempts
            attempts += 1
            stream = tx.query(key).execute()
            stream.first_or_raise()
            if attempts == 1:
                # Outside the transaction: moves the generation it verified.
                session.upsert(key).put({BIN_NAME: "raced"}).execute()
            return "committed"

        result = session.do_in_transaction(
            operation, max_attempts=3, sleep_between_retries=0.0,
        )
        assert result == "committed"
        assert attempts == 2
        session.delete(key).execute()

    def test_persistent_commit_conflict_raises_sdk_type(self, session, mrt_set):
        """The failure keeps its stage and its code through the sync driver."""
        key = mrt_set.id("sync_commit_retry_persistent")
        session.upsert(key).put({BIN_NAME: "seed"}).execute()
        attempts = 0

        def operation(tx):
            nonlocal attempts
            attempts += 1
            stream = tx.query(key).execute()
            stream.first_or_raise()
            session.upsert(key).put({BIN_NAME: f"raced{attempts}"}).execute()
            return "unreachable"

        with pytest.raises(CommitError) as excinfo:
            session.do_in_transaction(
                operation, max_attempts=3, sleep_between_retries=0.0,
            )
        assert attempts == 3
        assert excinfo.value.commit_error_type is not None
        assert excinfo.value.result_code == ResultCode.MRT_VERSION_MISMATCH
        session.delete(key).execute()


class TestManualTransactionCommitFailureSync:
    """The manual form reports a failed commit the same way; it just retries nothing.

    ``transaction()`` commits on clean exit and aborts on an exception, leaving
    any looping to the caller -- ``do_in_transaction`` is the retrying form
    built on it. The error a caller has to handle should not depend on which
    form they picked, so the two must agree on everything except the retrying.

    The async suite covers the same ground; this is the blocking twin, and
    ``__exit__`` is a separate implementation from ``__aexit__``, so the
    agreement has to be asserted on both.
    """

    def test_commit_failure_carries_the_same_detail(self, session, mrt_set):
        key = mrt_set.id("sync_manual_commit")
        session.upsert(key).put({BIN_NAME: "seed"}).execute()

        with pytest.raises(CommitError) as excinfo:
            with session.transaction() as tx:
                stream = tx.query(key).execute()
                stream.first_or_raise()
                # Outside the transaction: moves the generation it verified, so
                # the failure lands on the context manager's exit.
                session.upsert(key).put({BIN_NAME: "raced"}).execute()

        exc = excinfo.value
        assert exc.commit_error_type is not None
        assert exc.result_code == ResultCode.MRT_VERSION_MISMATCH
        assert len(exc.verify_records) == 1
        # Nothing was applied, so the outside write is what stands.
        stream = session.query(key).execute()
        record = stream.first_or_raise().record_or_raise()
        assert record.bins[BIN_NAME] == "raced"
        session.delete(key).execute()


# ---------------------------------------------------------------------------
# Behavior txn-phase policies reach the wire. Commit's verify phase
# re-reads the transaction's READ set, so the in-transaction reads below
# are what give the verify policy something to bound (a write-only
# transaction has nothing to verify): an impossibly tight budget over 500
# reads fails the commit and rolls the write back, while the identical
# transaction under a generous budget commits.
# ---------------------------------------------------------------------------
def test_txn_verify_policy_reaches_the_wire(cluster_sc, session, mrt_set):
    keys = [mrt_set.id(f"verify_policy{i}") for i in range(500)]
    for key in keys:
        session.upsert(key).put({BIN_NAME: 1}).execute()
    target = mrt_set.id("verify_policy_target")
    _reset(session, target)

    impossible = Behavior.DEFAULT.derive_with_changes(
        name="mrt_sync_verify_impossible",
        system_txn_verify=Settings(
            total_timeout=timedelta(milliseconds=1),
            socket_timeout=timedelta(milliseconds=1),
            max_retries=0,
        ),
    )
    with pytest.raises(CommitError):
        with cluster_sc.transaction(impossible) as tx:
            for key in keys:
                tx.get(key)
            tx.upsert(target).put({BIN_NAME: "tight"}).execute()
    assert _fetch_bin(session, target) is None

    # Control: the same read set under a sane verify budget must commit, so a
    # pass above cannot come from the transaction failing for another reason.
    sane = Behavior.DEFAULT.derive_with_changes(
        name="mrt_sync_verify_sane",
        system_txn_verify=Settings(total_timeout=timedelta(seconds=30)),
    )
    with cluster_sc.transaction(sane) as tx:
        for key in keys:
            tx.get(key)
        tx.upsert(target).put({BIN_NAME: "sane"}).execute()
    assert _fetch_bin(session, target) == "sane"
