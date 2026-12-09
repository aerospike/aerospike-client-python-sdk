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

"""Implicit batch-write transaction gate + runner tests (no server needed)."""

import time
from datetime import timedelta
from types import SimpleNamespace

import pytest

from aerospike_sdk import Behavior, Key, Txn
from aerospike_native import BatchPolicy, TxnState
from aerospike_native.exceptions import AerospikeError as PncAerospikeError
from aerospike_sdk.exceptions import AerospikeError, ResultCode

from aerospike_sdk.implicit_txn import (
    implicit_txn_enabled,
    run_in_implicit_txn,
    run_in_implicit_txn_blocking,
    stamp_txn,
)
from aerospike_sdk.policy.behavior_settings import Mode
from aerospike_sdk.policy.sdk_config_loader import fill_hard_defaults
from aerospike_sdk.policy.system_settings import SystemSettings, TransactionSettings
from aerospike_sdk.sync.operations.query import QueryBuilder as SyncQueryBuilder


def _sdk_client(implicit=True):
    settings = fill_hard_defaults(SystemSettings(
        transactions=TransactionSettings(implicit_batch_write_transactions=implicit),
    ))
    return SimpleNamespace(
        _sdk_settings=settings,
        supports_server_compiled_ael=False,
        supports_query_selection=False,
        _usage_on=False,
        _record_on=False,
        _cmd_count_on=False,
    )


def _settings(attempts=None, sleep=timedelta(0)):
    return TransactionSettings(
        implicit_batch_write_transactions=True,
        number_of_attempts=attempts,
        sleep_between_attempts=sleep,
    )


class _MrtError(Exception):
    def __init__(self, result_code):
        super().__init__(f"code={result_code}")
        self.result_code = result_code


class _FakePncClient:
    """Records commit/abort calls for both runtimes."""

    def __init__(self, commit_error_codes=()):
        self.commits: list = []
        self.aborts: list = []
        self._commit_error_codes = list(commit_error_codes)

    def _commit(self, txn):
        if self._commit_error_codes:
            raise _MrtError(self._commit_error_codes.pop(0))
        self.commits.append(txn)

    def commit_blocking(self, txn):
        self._commit(txn)

    def abort_blocking(self, txn):
        self.aborts.append(txn)

    async def commit(self, txn):
        self._commit(txn)

    async def abort(self, txn):
        self.aborts.append(txn)


class _InDoubtCommitClient(_FakePncClient):
    """Fails the first ``failures`` commits in doubt, as the client core does:
    the transaction is left in ``COMMIT_FAILED``."""

    def __init__(self, failures, result_code=ResultCode.TIMEOUT):
        super().__init__()
        self._failures = failures
        self._result_code = result_code

    def _commit(self, txn):
        if self._failures:
            self._failures -= 1
            txn.state = TxnState.COMMIT_FAILED
            raise _MrtError(self._result_code)
        self.commits.append(txn)


class TestGate:
    """implicit_txn_enabled truth table (cheap conditions only)."""

    def test_all_conditions_met(self):
        assert implicit_txn_enabled(_sdk_client(), None, Mode.SC) is True

    def test_explicit_txn_active(self):
        assert implicit_txn_enabled(_sdk_client(), Txn(), Mode.SC) is False

    def test_ap_namespace(self):
        assert implicit_txn_enabled(_sdk_client(), None, Mode.AP) is False

    def test_mode_unresolved(self):
        assert implicit_txn_enabled(_sdk_client(), None, None) is False

    def test_setting_disabled(self):
        assert implicit_txn_enabled(_sdk_client(implicit=False), None, Mode.SC) is False

    def test_no_sdk_client(self):
        assert implicit_txn_enabled(None, None, Mode.SC) is False


class TestStampTxn:

    def test_creates_policy_when_none(self):
        txn = Txn()
        policy = stamp_txn(None, txn)
        assert isinstance(policy, BatchPolicy)
        assert policy.txn is not None

    def test_stamps_existing_policy_in_place(self):
        policy = BatchPolicy()
        stamped = stamp_txn(policy, Txn())
        assert stamped is policy
        assert policy.txn is not None


class TestBlockingRunner:

    def test_commit_on_success(self):
        pnc = _FakePncClient()
        result = run_in_implicit_txn_blocking(pnc, _settings(), lambda txn: "ok")
        assert result == "ok"
        assert len(pnc.commits) == 1
        assert pnc.aborts == []

    def test_abort_and_raise_on_non_retryable(self):
        pnc = _FakePncClient()

        def attempt(txn):
            raise _MrtError(ResultCode.PARAMETER_ERROR)

        with pytest.raises(_MrtError):
            run_in_implicit_txn_blocking(pnc, _settings(), attempt)
        assert len(pnc.aborts) == 1
        assert pnc.commits == []

    def test_retryable_then_success(self):
        pnc = _FakePncClient()
        calls: list = []

        def attempt(txn):
            calls.append(txn)
            if len(calls) == 1:
                raise _MrtError(ResultCode.MRT_BLOCKED)
            return "ok"

        assert run_in_implicit_txn_blocking(pnc, _settings(), attempt) == "ok"
        assert len(calls) == 2
        # Each attempt gets a fresh transaction.
        assert calls[0] is not calls[1]
        assert len(pnc.aborts) == 1
        assert len(pnc.commits) == 1

    def test_attempts_exhausted(self):
        pnc = _FakePncClient()

        def attempt(txn):
            raise _MrtError(ResultCode.MRT_VERSION_MISMATCH)

        with pytest.raises(_MrtError):
            run_in_implicit_txn_blocking(pnc, _settings(attempts=3), attempt)
        assert len(pnc.aborts) == 3
        assert pnc.commits == []

    def test_commit_failure_is_retried(self):
        pnc = _FakePncClient(commit_error_codes=[ResultCode.MRT_VERSION_MISMATCH])
        result = run_in_implicit_txn_blocking(pnc, _settings(), lambda txn: "ok")
        assert result == "ok"
        assert len(pnc.aborts) == 1
        assert len(pnc.commits) == 1

    def test_abort_failure_does_not_mask_original_error(self):
        pnc = _FakePncClient()

        def failing_abort(txn):
            raise RuntimeError("abort exploded")

        pnc.abort_blocking = failing_abort

        def attempt(txn):
            raise _MrtError(ResultCode.PARAMETER_ERROR)

        with pytest.raises(_MrtError):
            run_in_implicit_txn_blocking(pnc, _settings(), attempt)

    def test_defaults_when_settings_fields_unset(self):
        pnc = _FakePncClient()
        raw = TransactionSettings(
            implicit_batch_write_transactions=True,
            sleep_between_attempts=timedelta(0),
        )
        attempts: list = []

        def attempt(txn):
            attempts.append(txn)
            raise _MrtError(ResultCode.MRT_BLOCKED)

        with pytest.raises(_MrtError):
            run_in_implicit_txn_blocking(pnc, raw, attempt)
        assert len(attempts) == 10

    def test_only_a_blocked_record_waits_before_retrying(self, monkeypatch):
        """A version mismatch retries at once; a blocked record pauses first."""
        sleeps: list = []
        monkeypatch.setattr(time, "sleep", sleeps.append)
        codes = [ResultCode.MRT_VERSION_MISMATCH, ResultCode.MRT_BLOCKED]

        def attempt(txn):
            if codes:
                raise _MrtError(codes.pop(0))
            return "ok"

        settings = _settings(sleep=timedelta(milliseconds=10))
        assert run_in_implicit_txn_blocking(_FakePncClient(), settings, attempt) == "ok"
        assert len(sleeps) == 1
        assert 0.005 <= sleeps[0] <= 0.015

    def test_in_doubt_commit_is_reissued_without_rerunning_the_batch(self):
        pnc = _InDoubtCommitClient(failures=2)
        calls: list = []

        def attempt(txn):
            calls.append(txn)
            return "ok"

        assert run_in_implicit_txn_blocking(pnc, _settings(attempts=3), attempt) == "ok"
        assert len(calls) == 1
        assert len(pnc.commits) == 1
        assert pnc.aborts == []

    def test_in_doubt_commit_raises_when_attempts_run_out(self):
        pnc = _InDoubtCommitClient(failures=3)
        calls: list = []

        with pytest.raises(_MrtError):
            run_in_implicit_txn_blocking(pnc, _settings(attempts=3), calls.append)
        assert len(calls) == 1
        assert pnc.aborts == []

    def test_expired_transaction_is_not_recommitted(self):
        pnc = _InDoubtCommitClient(failures=1, result_code=ResultCode.MRT_EXPIRED)

        with pytest.raises(_MrtError):
            run_in_implicit_txn_blocking(pnc, _settings(attempts=3), lambda txn: "ok")
        assert pnc.commits == []


class TestAsyncRunner:

    @pytest.mark.asyncio
    async def test_commit_on_success(self):
        pnc = _FakePncClient()

        async def attempt(txn):
            return "ok"

        result = await run_in_implicit_txn(pnc, _settings(), attempt)
        assert result == "ok"
        assert len(pnc.commits) == 1
        assert pnc.aborts == []

    @pytest.mark.asyncio
    async def test_retryable_then_success(self):
        pnc = _FakePncClient()
        calls: list = []

        async def attempt(txn):
            calls.append(txn)
            if len(calls) == 1:
                raise _MrtError(ResultCode.MRT_BLOCKED)
            return "ok"

        assert await run_in_implicit_txn(pnc, _settings(), attempt) == "ok"
        assert len(calls) == 2
        assert len(pnc.aborts) == 1
        assert len(pnc.commits) == 1

    @pytest.mark.asyncio
    async def test_abort_and_raise_on_non_retryable(self):
        pnc = _FakePncClient()

        async def attempt(txn):
            raise _MrtError(ResultCode.PARAMETER_ERROR)

        with pytest.raises(_MrtError):
            await run_in_implicit_txn(pnc, _settings(), attempt)
        assert len(pnc.aborts) == 1
        assert pnc.commits == []

    @pytest.mark.asyncio
    async def test_in_doubt_commit_is_reissued_without_rerunning_the_batch(self):
        pnc = _InDoubtCommitClient(failures=2)
        calls: list = []

        async def attempt(txn):
            calls.append(txn)
            return "ok"

        assert await run_in_implicit_txn(pnc, _settings(attempts=3), attempt) == "ok"
        assert len(calls) == 1
        assert len(pnc.commits) == 1
        assert pnc.aborts == []

    @pytest.mark.asyncio
    async def test_in_doubt_commit_raises_when_attempts_run_out(self):
        pnc = _InDoubtCommitClient(failures=3)
        calls: list = []

        async def attempt(txn):
            calls.append(txn)

        with pytest.raises(_MrtError):
            await run_in_implicit_txn(pnc, _settings(attempts=3), attempt)
        assert len(calls) == 1
        assert pnc.aborts == []

    @pytest.mark.asyncio
    async def test_expired_transaction_is_not_recommitted(self):
        pnc = _InDoubtCommitClient(failures=1, result_code=ResultCode.MRT_EXPIRED)

        async def attempt(txn):
            return "ok"

        with pytest.raises(_MrtError):
            await run_in_implicit_txn(pnc, _settings(attempts=3), attempt)
        assert pnc.commits == []


def _ok_rows(count):
    return [
        SimpleNamespace(record=None, result_code=ResultCode.OK, in_doubt=False, sub_code=None)
        for _ in range(count)
    ]


class _RecordingBatchClient:
    """Fake PNC surface for driving the sync chain's blocking batch dispatch."""

    def __init__(self):
        self.batch_policies: list = []
        self.commits: list = []
        self.aborts: list = []

    def batch_operate_blocking(self, keys, ops_per_key, batch_policy=None, write_policy=None):
        self.batch_policies.append(batch_policy)
        return _ok_rows(len(keys))

    def batch_read_blocking(self, keys, bins, batch_policy=None, read_policy=None):
        self.batch_policies.append(batch_policy)
        return _ok_rows(len(keys))

    def batch_blocking(self, ops, batch_policy=None):
        self.batch_policies.append(batch_policy)
        return _ok_rows(len(ops))

    def commit_blocking(self, txn):
        self.commits.append(txn)

    def abort_blocking(self, txn):
        self.aborts.append(txn)


def _write_chain_builder(pnc, sdk_client, mode=Mode.SC, txn=None):
    return SyncQueryBuilder(
        client=pnc,
        namespace="test",
        set_name="s",
        behavior=Behavior.DEFAULT,
        txn=txn,
        namespace_mode_resolver_blocking=lambda ns: mode,
        sdk_client=sdk_client,
    )


class TestMultiKeyWriteChainWrap:
    """End-to-end gate + wrap through the sync multi-key write chain."""

    def _sdk_client(self, implicit=True, supports_mrt=True):
        client = _sdk_client(implicit=implicit)
        client._supports_mrt = lambda: supports_mrt
        return client

    def _keys(self):
        return [Key("test", "s", 1), Key("test", "s", 2)]

    def test_sc_write_batch_is_wrapped(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client())
        builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1).execute()
        assert len(pnc.commits) == 1
        assert pnc.batch_policies[0] is not None
        assert pnc.batch_policies[0].txn is not None

    def test_ap_batch_is_not_wrapped(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client(), mode=Mode.AP)
        builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1).execute()
        assert pnc.commits == []
        assert pnc.batch_policies[0].txn is None

    def test_explicit_txn_is_not_double_wrapped(self):
        pnc = _RecordingBatchClient()
        explicit = Txn()
        builder = _write_chain_builder(pnc, self._sdk_client(), txn=explicit)
        builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1).execute()
        # The explicit txn is stamped; no implicit commit happens.
        assert pnc.commits == []
        assert pnc.batch_policies[0].txn is not None

    def test_with_txn_none_opts_out(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client())
        (
            builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1)
            .with_txn(None).execute()
        )
        assert pnc.commits == []
        assert pnc.batch_policies[0].txn is None

    def test_setting_disabled_is_not_wrapped(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client(implicit=False))
        builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1).execute()
        assert pnc.commits == []

    def test_cluster_without_mrt_is_not_wrapped(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client(supports_mrt=False))
        builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1).execute()
        assert pnc.commits == []

    def test_read_only_batch_is_not_wrapped(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client())
        builder._keys = self._keys()
        builder.execute()
        assert pnc.commits == []
        assert len(pnc.batch_policies) == 1

    def test_multi_namespace_batch_is_not_wrapped(self):
        # A transaction cannot span namespaces. Wrapping is SDK-initiated, so
        # the batch goes through unwrapped and the server answers per key,
        # rather than the whole batch failing client-side.
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client())
        keys = [Key("test", "s", 1), Key("other", "s", 2)]
        builder._start_write_segment("upsert", keys).bin("a").set_to(1).execute()
        assert pnc.commits == []
        assert pnc.batch_policies[0].txn is None

    def test_multi_namespace_write_chain_is_not_wrapped(self):
        pnc = _RecordingBatchClient()
        builder = _write_chain_builder(pnc, self._sdk_client())
        (
            builder._start_write_segment("upsert", Key("test", "s", 1)).bin("a").set_to(1)
            .upsert(Key("other", "s", 2)).bin("a").set_to(2)
            .execute()
        )
        assert pnc.commits == []
        assert pnc.batch_policies[0].txn is None

    def test_failed_wrapped_batch_reports_every_row_as_failed(self):
        # The transaction aborted, so nothing was written and no row may
        # claim success. A client-side rejection carries no server result
        # code, so the rows read OK — the attached exception is the signal.
        pnc = _RecordingBatchClient()

        def failing_batch(keys, ops_per_key, batch_policy=None, write_policy=None):
            raise PncAerospikeError("client rejected the command")

        pnc.batch_operate_blocking = failing_batch
        builder = _write_chain_builder(pnc, self._sdk_client())
        chain = builder._start_write_segment("upsert", self._keys()).bin("a").set_to(1)
        rows = list(chain.execute())

        assert len(pnc.aborts) == 1
        assert pnc.commits == []
        assert len(rows) == 2
        assert not any(row.is_ok for row in rows)
        for row in rows:
            with pytest.raises(AerospikeError, match="client rejected"):
                row.or_raise()
