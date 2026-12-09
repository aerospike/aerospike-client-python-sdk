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

"""Unit tests for TransactionalSession API shape and implicit txn threading.

These tests mock the underlying PNC client so they can verify the
PSDK-level API contract (txn lifecycle, commit/abort dispatch,
context-manager semantics, and implicit Session -> builder threading)
without requiring an SC cluster.
"""

from datetime import timedelta
from types import SimpleNamespace

import pytest

from aerospike_sdk import TxnState
from aerospike_native import AbortStatus, CommitErrorType, CommitStatus, ReadModeSC, WritePolicy

from aerospike_sdk import DataSet, ResultCode, Txn, TransactionalSession, TxnStatus
from aerospike_sdk.aio.session import Session
from aerospike_sdk.exceptions import CommitError, TransactionError
from aerospike_sdk.metrics import usage
from aerospike_sdk.policy.behavior import Behavior
from aerospike_sdk.policy.behavior_settings import Settings


class _FakePncClient:
    """Minimal async stand-in for the PNC Client with commit/abort plus
    put/get/operate/etc. stubs used by higher-level SDK paths."""

    def __init__(self) -> None:
        self.commit_calls: list = []
        self.abort_calls: list = []
        self.commit_return: CommitStatus = CommitStatus.OK
        # PNC raises for an abandoned roll-forward rather than returning
        # a status; set this to model that.
        self.commit_raises: BaseException | None = None
        self.abort_return: AbortStatus = AbortStatus.OK
        self.commit_policies: list = []
        self.abort_policies: list = []

    async def commit(self, txn, *, verify_policy=None, roll_policy=None):
        self.commit_calls.append(txn)
        self.commit_policies.append((verify_policy, roll_policy))
        if self.commit_raises is not None:
            raise self.commit_raises
        return self.commit_return

    async def abort(self, txn, *, roll_policy=None):
        self.abort_calls.append(txn)
        self.abort_policies.append(roll_policy)
        return self.abort_return


class _FakeSdkClient:
    """Stand-in for aerospike_sdk.aio.client.Client.

    TransactionalSession and Session only poke at ``_async_client``,
    ``_client``, and ``_indexes_monitor`` — enough to exercise txn
    threading without a live cluster.
    """

    def __init__(self) -> None:
        self._usage_on = False
        self._async_client = _FakePncClient()
        self._client = self._async_client
        self._indexes_monitor = None


@pytest.fixture
def sdk_client() -> _FakeSdkClient:
    return _FakeSdkClient()


@pytest.fixture
def tx_session(sdk_client: _FakeSdkClient) -> TransactionalSession:
    return TransactionalSession(client=sdk_client)  # type: ignore[arg-type]


async def test_txn_attribute_raises_before_enter(
    tx_session: TransactionalSession,
) -> None:
    with pytest.raises(RuntimeError, match="not active"):
        _ = tx_session.txn
    assert tx_session.active is False


async def test_background_task_is_refused_inside_the_transaction(
    tx_session: TransactionalSession,
) -> None:
    async with tx_session as tx:
        with pytest.raises(RuntimeError, match="inside a transaction"):
            tx.background_task()
    assert tx_session.background_task() is not None


async def test_aenter_allocates_txn(
    tx_session: TransactionalSession,
) -> None:
    async with tx_session as tx:
        assert tx is tx_session
        assert isinstance(tx.txn, Txn)
        assert tx.active is True


async def test_a_transaction_is_counted_once_however_many_calls_it_makes(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    counted: list = []
    sdk_client._usage_on = True
    sdk_client._usage_counters = SimpleNamespace(add=lambda f: counted.append(list(f)))
    async with tx_session:
        pass
    assert counted == [[usage.TRANSACTION]]


async def test_clean_exit_commits(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    async with tx_session as tx:
        txn_ref = tx.txn
    assert len(sdk_client._async_client.commit_calls) == 1
    assert sdk_client._async_client.commit_calls[0] is txn_ref
    assert len(sdk_client._async_client.abort_calls) == 0
    assert tx_session.active is False


async def test_exception_exit_aborts(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    class _BoomError(RuntimeError):
        pass

    with pytest.raises(_BoomError):
        async with tx_session as tx:
            _ = tx.txn
            raise _BoomError("oops")
    assert len(sdk_client._async_client.abort_calls) == 1
    assert len(sdk_client._async_client.commit_calls) == 0
    assert tx_session.active is False


async def test_failed_abort_on_exit_keeps_the_block_exception(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    class _BoomError(RuntimeError):
        pass

    async def _refuse(txn, *, roll_policy=None):
        raise RuntimeError("abort refused")

    sdk_client._async_client.abort = _refuse
    with pytest.raises(_BoomError) as excinfo:
        async with tx_session:
            raise _BoomError("oops")
    # The caller's except clause still matches; the abort failure is a note.
    assert any("abort refused" in note for note in excinfo.value.__notes__)
    assert tx_session.active is False


async def test_explicit_commit_returns_status(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    async with tx_session as tx:
        status = await tx.commit()
        assert status is TxnStatus.COMMITTED
        assert tx.active is False
        # Subsequent __aexit__ should not double-commit:
    assert len(sdk_client._async_client.commit_calls) == 1


async def test_roll_forward_abandoned_raises_on_explicit_commit(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    sdk_client._async_client.commit_raises = CommitError(
        "roll forward abandoned",
        commit_error_type=CommitErrorType.ROLL_FORWARD_ABANDONED,
    )
    async with tx_session as tx:
        with pytest.raises(CommitError) as excinfo:
            await tx.commit()
        assert excinfo.value.commit_error_type is CommitErrorType.ROLL_FORWARD_ABANDONED
        assert tx.active is False
    assert len(sdk_client._async_client.commit_calls) == 1
    assert len(sdk_client._async_client.abort_calls) == 0


@pytest.mark.parametrize(
    ("result_code", "commits"),
    [(ResultCode.TIMEOUT, 2), (ResultCode.MRT_EXPIRED, 1)],
    ids=["in_doubt_is_reissued", "expired_is_not"],
)
async def test_do_in_transaction_reissues_an_in_doubt_commit_unless_expired(
    sdk_client: _FakeSdkClient, result_code: ResultCode, commits: int,
) -> None:
    pnc = sdk_client._async_client
    sdk_client._sdk_settings = SimpleNamespace(transactions=None)

    async def commit(txn, *, verify_policy=None, roll_policy=None):
        pnc.commit_calls.append(txn)
        if len(pnc.commit_calls) == 1:
            txn.state = TxnState.COMMIT_FAILED
            raise CommitError("mark roll-forward failed", result_code=result_code, in_doubt=True)
        return CommitStatus.OK

    pnc.commit = commit
    blocks: list = []

    async def block(tx):
        blocks.append(tx)
        return "done"

    session = Session(client=sdk_client, behavior=Behavior.DEFAULT)  # type: ignore[arg-type]
    if result_code == ResultCode.MRT_EXPIRED:
        with pytest.raises(CommitError):
            await session.do_in_transaction(block, max_attempts=3, sleep_between_retries=0)
    else:
        assert await session.do_in_transaction(
            block, max_attempts=3, sleep_between_retries=0,
        ) == "done"
    assert len(pnc.commit_calls) == commits
    assert len(blocks) == 1
    assert pnc.abort_calls == []


async def test_roll_forward_abandoned_raises_on_clean_exit(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    sdk_client._async_client.commit_raises = CommitError(
        "roll forward abandoned",
        commit_error_type=CommitErrorType.ROLL_FORWARD_ABANDONED,
    )
    with pytest.raises(CommitError) as excinfo:
        async with tx_session:
            pass
    assert excinfo.value.commit_error_type is CommitErrorType.ROLL_FORWARD_ABANDONED
    assert len(sdk_client._async_client.commit_calls) == 1
    assert len(sdk_client._async_client.abort_calls) == 0


async def test_close_abandoned_is_still_success(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    sdk_client._async_client.commit_return = CommitStatus.CLOSE_ABANDONED
    async with tx_session as tx:
        status = await tx.commit()
    assert status is TxnStatus.ROLL_FORWARD_CLOSE_ABANDONED


_KEY = DataSet.of("test", "accounts").id("A")


async def test_ops_after_explicit_commit_are_refused(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    # A finalized session must not silently run later operations outside
    # the transaction; the refusal carries the server's own code so callers
    # can branch on it.
    async with tx_session as tx:
        await tx.commit()
        assert tx.current_transaction is None
        with pytest.raises(RuntimeError, match="not active"):
            _ = tx.txn
        with pytest.raises(TransactionError) as excinfo:
            tx.upsert(_KEY)
        assert excinfo.value.result_code == ResultCode.TXN_ALREADY_COMMITTED
        with pytest.raises(TransactionError):
            tx.query(_KEY)
        with pytest.raises(TransactionError):
            await tx.get(_KEY)
        with pytest.raises(TransactionError):
            await tx.put(_KEY, {"balance": 1})


async def test_ops_after_explicit_abort_are_refused(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    async with tx_session as tx:
        await tx.abort()
        assert tx.current_transaction is None
        with pytest.raises(TransactionError) as excinfo:
            tx.exists(_KEY)
        assert excinfo.value.result_code == ResultCode.TXN_ALREADY_ABORTED
        with pytest.raises(TransactionError):
            tx.execute_udf(_KEY)
        with pytest.raises(TransactionError):
            await tx.get_many([_KEY])


async def test_commit_twice_reports_already_committed(
    tx_session: TransactionalSession,
) -> None:
    async with tx_session as tx:
        assert await tx.commit() is TxnStatus.COMMITTED
        assert await tx.commit() is TxnStatus.ALREADY_COMMITTED
        with pytest.raises(TransactionError) as excinfo:
            await tx.abort()
        assert excinfo.value.result_code == ResultCode.TXN_ALREADY_COMMITTED


async def test_abort_twice_reports_already_aborted(
    tx_session: TransactionalSession,
) -> None:
    async with tx_session as tx:
        assert await tx.abort() is TxnStatus.ABORTED
        assert await tx.abort() is TxnStatus.ALREADY_ABORTED
        with pytest.raises(TransactionError) as excinfo:
            await tx.commit()
        assert excinfo.value.result_code == ResultCode.TXN_ALREADY_ABORTED


async def test_ops_after_block_exit_are_refused(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    async with tx_session as tx:
        pass
    with pytest.raises(TransactionError) as excinfo:
        tx.upsert(_KEY)
    assert excinfo.value.result_code == ResultCode.TXN_ALREADY_COMMITTED


async def test_explicit_abort_returns_status(
    tx_session: TransactionalSession,
    sdk_client: _FakeSdkClient,
) -> None:
    async with tx_session as tx:
        status = await tx.abort()
        assert status is TxnStatus.ABORTED
        assert tx.active is False
    assert len(sdk_client._async_client.abort_calls) == 1
    assert len(sdk_client._async_client.commit_calls) == 0


async def test_commit_without_active_txn_raises(
    tx_session: TransactionalSession,
) -> None:
    with pytest.raises(RuntimeError, match="No active transaction"):
        await tx_session.commit()


async def test_abort_without_active_txn_raises(
    tx_session: TransactionalSession,
) -> None:
    with pytest.raises(RuntimeError, match="No active transaction"):
        await tx_session.abort()


async def test_double_aenter_raises(
    tx_session: TransactionalSession,
) -> None:
    async with tx_session:
        with pytest.raises(RuntimeError, match="already active"):
            await tx_session.__aenter__()


# -- Subclass + hook behavior -------------------------------------------------

def test_transactional_session_subclasses_session() -> None:
    """TransactionalSession must be a proper Session subclass so session
    APIs (query, upsert, batch, ...) work inside the ``async with`` block.
    """
    assert issubclass(TransactionalSession, Session)


def test_current_transaction_is_none_on_plain_session() -> None:
    session = Session.__new__(Session)
    session._txn = None
    assert session.current_transaction is None


async def test_current_transaction_yields_active_txn(
    tx_session: TransactionalSession,
) -> None:
    assert tx_session.current_transaction is None
    async with tx_session as tx:
        assert tx.current_transaction is tx.txn
    assert tx_session.current_transaction is None


async def test_default_behavior_applied(
    sdk_client: _FakeSdkClient,
) -> None:
    tx = TransactionalSession(client=sdk_client)  # type: ignore[arg-type]
    assert tx.behavior is Behavior.DEFAULT


async def test_explicit_behavior_honored(
    sdk_client: _FakeSdkClient,
) -> None:
    custom = Behavior.DEFAULT.derive_with_changes(name="custom_mrt")
    tx = TransactionalSession(  # type: ignore[arg-type]
        client=sdk_client, behavior=custom,
    )
    assert tx.behavior is custom


async def test_session_transaction_forwards_behavior(
    sdk_client: _FakeSdkClient,
) -> None:
    """``session.transaction()`` must carry the session's own behavior through
    to the returned :class:`TransactionalSession`.

    The tests above construct ``TransactionalSession`` directly; this pins the
    ``session.transaction()`` *forwarding* path — the exact surface a
    dropped-behavior regression would slip through. Gates the Phase-3 hoist of
    ``transaction()`` onto a shared session base.
    """
    custom = Behavior.DEFAULT.derive_with_changes(name="sess_fwd_mrt")
    session = Session(client=sdk_client, behavior=custom)  # type: ignore[arg-type]
    tx = session.transaction()
    assert isinstance(tx, TransactionalSession)
    # The shared-base transaction() threads the session's own behavior straight
    # into the constructed TransactionalSession (no client.transaction() hop),
    # so a dropped-behavior regression cannot slip through this path.
    assert tx.behavior is session.behavior
    assert tx.behavior is custom


# -- PNC Txn surface guards ---------------------------------------------------
# These lock in the PNC Txn shape that the MRT integration tests
# depend on. If PNC later adds ``set_state`` / ``set_timeout`` setters,
# these tests will start failing and tell us to lift the ``@pytest.skip``
# on the two currently-stubbed integration tests.

def test_pnc_txn_has_expected_state_enum() -> None:
    """PNC must expose the four Txn state values (even if read-only)."""
    assert {
        TxnState.OPEN, TxnState.COMMITTED, TxnState.ABORTED, TxnState.VERIFIED,
    } == {getattr(TxnState, n) for n in ("OPEN", "COMMITTED", "ABORTED", "VERIFIED")}


def test_pnc_txn_state_is_writable_and_round_trips() -> None:
    """PNC exposes ``Txn.state`` as a writable property (used by the
    ``test_txn_read_fails_for_all_states_except_open`` integration test).
    """
    t = Txn()
    assert t.state == TxnState.OPEN
    for target in (TxnState.COMMITTED, TxnState.ABORTED, TxnState.VERIFIED, TxnState.OPEN):
        t.state = target
        assert t.state == target


def test_pnc_txn_timeout_is_writable_before_sharing() -> None:
    """``Txn.timeout`` is writable while the underlying ``Arc<Txn>`` is
    uniquely held — i.e. before the txn has been handed to a policy or
    operation builder. This is the path
    ``test_txn_mrt_expired_after_deadline`` depends on.
    """
    t = Txn()
    assert t.timeout == 0
    t.timeout = 2
    assert t.timeout == 2
    t.timeout = 0
    assert t.timeout == 0


def test_pnc_txn_timeout_setter_rejects_after_sharing() -> None:
    """Mutating ``Txn.timeout`` after the txn has been cloned into a policy
    raises ``ValueError``. Pins the set-before-use contract documented on
    the PNC setter so a future regression (silent no-op, wrong error type)
    is caught here at the PSDK boundary.
    """
    t = Txn()
    p = WritePolicy()
    p.txn = t  # clones the underlying Arc, refcount > 1
    with pytest.raises(ValueError, match="shared with a policy"):
        t.timeout = 5


async def test_commit_passes_behavior_txn_policies(sdk_client: _FakeSdkClient) -> None:
    """The session's behavior drives the verify/roll policies at commit."""
    behavior = Behavior.DEFAULT.derive_with_changes(
        "txn_wiring_async",
        system_txn_verify=Settings(total_timeout=timedelta(seconds=30)),
    )
    session = TransactionalSession(client=sdk_client, behavior=behavior)  # type: ignore[arg-type]
    async with session:
        pass
    verify, roll = sdk_client._async_client.commit_policies[0]
    assert verify.total_timeout == 30_000
    # Untouched fields carry the factory txn defaults through inheritance.
    assert verify.read_mode_sc == ReadModeSC.LINEARIZE
    assert roll.total_timeout == 10_000


async def test_abort_passes_behavior_roll_policy(sdk_client: _FakeSdkClient) -> None:
    behavior = Behavior.DEFAULT.derive_with_changes(
        "txn_wiring_async_abort",
        system_txn_roll=Settings(max_retries=9),
    )
    session = TransactionalSession(client=sdk_client, behavior=behavior)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError):
        async with session:
            raise RuntimeError("force abort")
    assert sdk_client._async_client.abort_policies[0].max_retries == 9
