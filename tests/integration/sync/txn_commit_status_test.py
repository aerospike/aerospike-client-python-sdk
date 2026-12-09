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

"""In-doubt commit outcomes, reached through the sync runtime.

Deliberately narrower than the async suite. What it protects is the part that
is genuinely written twice: ``sync/transactional_session.py`` has its own
``commit``, ``abort`` and ``__exit__``, and ``sync/session.py`` its own
``do_in_transaction``, so the rules about which failures keep the transaction
open and which re-issue the commit are implemented separately there and would
not be caught by any amount of async coverage.
"""

from __future__ import annotations

import os
import time

import pytest

from aerospike_native import TxnState
from aerospike_sdk import Behavior, DataSet
from aerospike_sdk.sync import ClusterDefinition
from aerospike_sdk.exceptions import CommitError, ResultCode, TransactionError
from aerospike_sdk.policy import Settings

from integration.tcp_gate import threaded_gate

BIN_NAME = "bin"
# The local single-node rig names this namespace ``test_sc``. The shared server
# action's strong-consistency mode configures ``test`` instead, so nightly sets
# AEROSPIKE_SC_NAMESPACE. Unset keeps the local name.
NAMESPACE = os.environ.get("AEROSPIKE_SC_NAMESPACE", "test_sc").strip() or "test_sc"

# Cut before the mark-roll-forward reaches the server: the commit's outcome is
# then unknown rather than cleanly failed.
BEFORE_MARK_ROLL_FORWARD = 0

# One attempt per commit command. Otherwise mark-roll-forward retries itself on
# a new connection, and the failure never reaches the commit re-issue under test.
SINGLE_ATTEMPT_ROLL = Behavior.DEFAULT.derive_with_changes(
    "sync-single-attempt-roll", system_txn_roll=Settings(max_retries=0),
)


def _gated_cluster(gate):
    return ClusterDefinition("127.0.0.1", gate.port).force_single_node().connect()


class TestSyncCommitFailedIsRetryable:
    """An in-doubt commit leaves the only resolution path open: another commit."""

    def test_the_transaction_survives_an_in_doubt_commit(self, aerospike_host_sc_single):
        host, _, port = aerospike_host_sc_single.rpartition(":")
        with threaded_gate(host, int(port)) as gate, _gated_cluster(gate) as cluster:
            session = cluster.create_session()
            key = DataSet.of(NAMESPACE, "gate_commit").id(
                f"sync_retryable_{time.monotonic_ns()}"
            )
            session.upsert(key).put({BIN_NAME: 1}).execute()

            tx = session.transaction()
            tx.__enter__()
            tx.upsert(key).put({BIN_NAME: 2}).execute()
            gate.refuse_after_client_messages(BEFORE_MARK_ROLL_FORWARD)

            with pytest.raises(CommitError) as excinfo:
                tx.commit()
            assert excinfo.value.in_doubt is True

            assert tx._txn is not None
            assert tx._txn.state == TxnState.COMMIT_FAILED
            assert tx._finalized is False

            # Refused client-side, so the cut connection is not in the way.
            with pytest.raises(TransactionError) as abort_exc:
                tx.abort()
            assert abort_exc.value.result_code == ResultCode.TXN_FAILED
            # Refusing an abort must not finalize what it refused to end.
            assert tx._txn is not None
            assert tx._finalized is False

    def test_do_in_transaction_reissues_an_in_doubt_commit(self, aerospike_host_sc_single):
        host, _, port = aerospike_host_sc_single.rpartition(":")
        with threaded_gate(host, int(port)) as gate, _gated_cluster(gate) as cluster:
            session = cluster.create_session(SINGLE_ATTEMPT_ROLL)
            key = DataSet.of(NAMESPACE, "gate_commit").id(
                f"sync_reissued_{time.monotonic_ns()}"
            )
            session.upsert(key).put({BIN_NAME: 1}).execute()
            attempts = 0

            def operation(tx):
                nonlocal attempts
                attempts += 1
                tx.upsert(key).put({BIN_NAME: 2}).execute()
                gate.drop_after_client_messages(BEFORE_MARK_ROLL_FORWARD)

            session.do_in_transaction(operation, max_attempts=3, sleep_between_retries=0.0)

            # The first commit really failed, so landing can only come from
            # re-issuing it.
            assert gate.dropped_message_count == 1
            assert attempts == 1
            record = session.query(key).execute().first_or_raise().record_or_raise()
            assert record.bins[BIN_NAME] == 2
