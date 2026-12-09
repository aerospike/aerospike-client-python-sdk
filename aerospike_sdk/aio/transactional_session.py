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

"""TransactionalSession - Session for multi-record transactional operations (MRT)."""

from __future__ import annotations

import asyncio
import typing

from typing import Any, Dict, List, Optional, TYPE_CHECKING, Union


from aerospike_native import Key, Record, ResultCode, Txn, TxnState

from aerospike_sdk.exceptions import AerospikeError, _convert_pnc_exception
from aerospike_sdk.aio.session import Session
from aerospike_sdk.metrics import usage
from aerospike_sdk.policy.behavior import Behavior
from aerospike_sdk.policy.policy_mapper import to_txn_roll_policy, to_txn_verify_policy
from aerospike_sdk.transactional_session_shared import TransactionalSessionBase
from aerospike_sdk.txn_shared import is_retryable_commit_error, retry_delay_seconds
from aerospike_sdk.txn_status import TxnStatus, _from_abort, _from_commit

if TYPE_CHECKING:
    from aerospike_sdk.aio.client import Client


class TransactionalSession(TransactionalSessionBase, Session):
    """Async context manager that groups operations into a multi-record transaction.

    Subclasses :class:`~aerospike_sdk.aio.session.Session`, so every session
    API (``query``, ``upsert``, ``insert``, ``batch``, ...) works unchanged
    inside ``async with``; builders capture the active
    :class:`~aerospike_native.Txn` via
    :attr:`~aerospike_sdk.aio.session.Session.current_transaction` and
    thread it onto every policy they hand to the PNC — the user never
    touches a policy.

    On clean exit the transaction is committed; if an exception propagates
    out of the block the transaction is aborted. That exception always
    propagates unchanged: if the abort itself fails, its error is attached as
    a note, the session is still finalized, and the records the transaction
    touched stay locked until it times out on the server. Explicit
    :meth:`commit` and :meth:`abort` are also available for manual control.
    Either finalizes the session: a later operation on it raises
    :class:`~aerospike_sdk.exceptions.TransactionError` with
    ``ResultCode.TXN_ALREADY_COMMITTED`` or ``ResultCode.TXN_ALREADY_ABORTED``
    instead of running outside the transaction.

    Example::

        async with client.create_session().transaction() as tx:
            await tx.upsert(accounts.id("A")).bin("balance").set_to(100).execute()
            await tx.upsert(accounts.id("B")).bin("balance").set_to(200).execute()
        # Auto-committed on clean exit; auto-aborted on exception.

    See Also:
        :meth:`aerospike_sdk.aio.session.Session.transaction`
    """

    # Whether entering records the transaction for the usage counters. A
    # retrying ``do_in_transaction`` counts once per call and clears this on
    # the sessions it opens per attempt.
    _count_on_enter: bool = True

    def __init__(
        self,
        client: "Client",
        behavior: Optional["Behavior"] = None,
    ) -> None:
        """Create a transactional session; prefer :meth:`Session.transaction`.

        Args:
            client: Connected ``Client``.
            behavior: Policy bundle for operations started from this
                session. Defaults to :attr:`Behavior.DEFAULT` when omitted.

        Note:
            Application code should not construct ``TransactionalSession``
            directly; call :meth:`Session.transaction` or
            :meth:`Client.transaction` instead.

        See Also:
            :meth:`aerospike_sdk.aio.session.Session.transaction`
        """
        if behavior is None:
            behavior = Behavior.DEFAULT
        super().__init__(client, behavior)
        # _txn is inherited from Session (initially None); __aenter__ sets it.
        # txn / active come from TransactionalSessionBase.
        self._finalized = False

    # Direct verbs bypass the builder factories, so they carry the guard
    # themselves; the wrapped calls are the plain session's.

    async def get(self, key: Key, bins: Optional[List[str]] = None) -> Record:
        self._require_open()
        return await super().get(key, bins)

    async def put(self, key: Key, bins: Dict[str, Any]) -> None:
        self._require_open()
        await super().put(key, bins)

    async def get_many(
        self, keys: List[Key], bins: Optional[List[str]] = None,
    ) -> List[Union[Record, AerospikeError]]:
        self._require_open()
        return await super().get_many(keys, bins)

    async def put_many(
        self, keys: List[Key], bins: Dict[str, Any],
    ) -> List[Optional[AerospikeError]]:
        self._require_open()
        return await super().put_many(keys, bins)

    async def do_in_transaction(
        self,
        operation: "typing.Callable[[TransactionalSession], typing.Awaitable[typing.Any]]",
        *,
        max_attempts: Optional[int] = None,
        sleep_between_retries: Optional[float] = None,
    ) -> Any:
        """Join this transaction instead of starting a nested one.

        A transaction cannot contain another transaction, so the useful
        reading of a nested call is "run this as part of the transaction I am
        already in". Opening a second one instead would silently split the
        caller's work across two transactions that commit independently --
        losing the atomicity the outer call was written to get.

        The outermost call owns the commit and the retrying, so the retry
        arguments do not apply here and are accepted only to keep the
        signature substitutable.

        Args:
            operation: Async callable receiving this session.
            max_attempts: Ignored; the outermost call owns retrying.
            sleep_between_retries: Ignored, for the same reason.

        Returns:
            Whatever ``operation`` returns.

        Raises:
            RuntimeError: If this session's transaction is no longer active.

        Example::

            async def transfer(tx):
                await tx.upsert(src).put({"balance": 90}).execute()
                # Joins the transaction already in progress.
                return await tx.do_in_transaction(audit)

            await session.do_in_transaction(transfer)

        See Also:
            :meth:`aerospike_sdk.aio.session.Session.do_in_transaction`: The
                outermost entry point, which does open a transaction.
        """
        if self._txn is None or self._finalized:
            raise RuntimeError("No active transaction to join.")
        return await operation(self)

    async def commit(self) -> TxnStatus:
        """Commit the transaction and return the server-reported status.

        :attr:`~aerospike_sdk.TxnStatus.ROLL_FORWARD_CLOSE_ABANDONED` is still
        success: the writes are durable and only monitor cleanup was left to the
        server. An abandoned roll-forward raises instead — those writes are not
        yet visible.

        A commit that fails **in doubt** — the roll-forward mark may or may not
        have reached the server — leaves the transaction open and retryable,
        and calling this again is the only way to resolve it: :meth:`abort` is
        refused from that point, because rolling back could discard writes the
        server is committing. Every other commit failure finalizes the session
        as before.

        Raises:
            RuntimeError: If the transaction was never started.
            TransactionError: With ``ResultCode.TXN_ALREADY_ABORTED`` if the
                transaction was aborted.
            CommitError: The roll-forward was abandoned, or another commit
                stage failed.

        Returns:
            :attr:`~aerospike_sdk.TxnStatus.COMMITTED`,
            :attr:`~aerospike_sdk.TxnStatus.ALREADY_COMMITTED` on a repeat
            call, or another :class:`~aerospike_sdk.TxnStatus` the server
            reported.

        See Also:
            :meth:`abort`: Undo the transaction instead of committing.
        """
        if self._finalized:
            return self._commit_after_finalize()
        if self._txn is None:
            raise RuntimeError("No active transaction to commit.")
        try:
            # Built per commit rather than cached so a behavior or config-file
            # reload between operations is honored; commits are rare enough
            # that two policy constructions cost nothing measurable.
            status = await self._client._async_client.commit(
                self._txn,
                verify_policy=to_txn_verify_policy(self._behavior.get_txn_verify_settings()),
                roll_policy=to_txn_roll_policy(self._behavior.get_txn_roll_settings()),
            )
        except Exception as e:
            if not self._commit_is_retryable():
                self._finalized = True
                self._txn = None
            raise _convert_pnc_exception(e) from e
        self._finalized = True
        self._final_code = ResultCode.TXN_ALREADY_COMMITTED
        self._txn = None
        return _from_commit(status)

    async def _commit_retrying_in_doubt(self, attempts: int, sleep_seconds: float) -> None:
        """Commit, re-issuing only the commit while it fails in doubt.

        Re-running the block instead could apply its writes twice, since the
        first commit may still land. ``attempts`` counts this commit and every
        re-issue. A block that already committed or aborted is left as it is.
        """
        if self._finalized or self._txn is None:
            return
        for attempt in range(attempts):
            try:
                await self.commit()
                return
            except AerospikeError as exc:
                if (
                    attempt + 1 >= attempts
                    or not self._commit_is_retryable()
                    or not is_retryable_commit_error(exc)
                ):
                    raise
                delay = retry_delay_seconds(exc, sleep_seconds)
                if delay > 0:
                    await asyncio.sleep(delay)

    def _commit_is_retryable(self) -> bool:
        """Whether a failed commit left the transaction resolvable by retrying.

        True only for an in-doubt roll-forward, which the client core marks by
        moving the transaction to ``COMMIT_FAILED``. Holding the transaction
        open in that one case is what makes the retry possible at all.
        """
        return self._txn is not None and self._txn.state == TxnState.COMMIT_FAILED

    async def abort(self) -> TxnStatus:
        """Abort the transaction and return the server-reported status.

        Refused after a commit failed in doubt: the server may be rolling the
        transaction forward, and rolling back would discard those writes. The
        transaction stays open in that case, so :meth:`commit` can still be
        retried.

        Raises:
            RuntimeError: If the transaction was never started.
            TransactionError: With ``ResultCode.TXN_ALREADY_COMMITTED`` if the
                transaction was committed.
            AerospikeError: If the abort was refused because a commit already
                failed in doubt, or the roll-back itself failed.

        Returns:
            :attr:`~aerospike_sdk.TxnStatus.ABORTED`,
            :attr:`~aerospike_sdk.TxnStatus.ALREADY_ABORTED` on a repeat call,
            or another :class:`~aerospike_sdk.TxnStatus` the server reported.

        See Also:
            :meth:`commit`: Persist the transaction instead of aborting.
        """
        if self._finalized:
            return self._abort_after_finalize()
        if self._txn is None:
            raise RuntimeError("No active transaction to abort.")
        try:
            status = await self._client._async_client.abort(
                self._txn,
                roll_policy=to_txn_roll_policy(self._behavior.get_txn_roll_settings()),
            )
        except Exception as e:
            if not self._commit_is_retryable():
                self._finalized = True
                self._txn = None
            raise _convert_pnc_exception(e) from e
        self._finalized = True
        self._txn = None
        return _from_abort(status)

    async def __aenter__(self) -> "TransactionalSession":
        if self._txn is not None:
            raise RuntimeError("TransactionalSession is already active.")
        self._txn = Txn()
        self._finalized = False
        if self._count_on_enter:
            usage.record_transaction(self._client)
        return self

    async def __aexit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[Any],
    ) -> None:
        if self._txn is None or self._finalized:
            return
        try:
            if exc_type is None:
                await self.commit()
            elif not self._commit_is_retryable():
                try:
                    await self.abort()
                except Exception as abort_exc:
                    # The block's own exception is the one the caller is
                    # handling; a failed abort rides on it as a note.
                    exc_val.add_note(f"Transaction abort also failed: {abort_exc}")
            # An in-doubt commit already failed inside the block. Abort is
            # refused from here, and raising that refusal would replace the
            # error the caller is already handling, so leave it to propagate.
        finally:
            self._finalized = True
            # Drop the txn reference so builders created after exit don't
            # accidentally participate in a finalized transaction.
            self._txn = None
