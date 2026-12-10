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

"""Batch row filtering: the all-OK shortcut and the per-row path it skips."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from aerospike_sdk import Behavior, Key
from aerospike_sdk.aio.operations.query import QueryBuilder
from aerospike_sdk.error_strategy import _ErrorDisposition
from aerospike_sdk.exceptions import AerospikeError, ResultCode
from aerospike_sdk.sync.operations.query import QueryBuilder as SyncQueryBuilder


class _FreshOk:
    """An OK code that is equal to, but not, the shared ``ResultCode.OK``,
    as the native client hands back on every batch row."""

    def __eq__(self, other):
        return other is ResultCode.OK or isinstance(other, _FreshOk)

    __hash__ = None


@pytest.fixture(params=[QueryBuilder, SyncQueryBuilder], ids=["async", "sync"])
def qb(request):
    return request.param(
        client=MagicMock(), namespace="test", set_name="test", behavior=Behavior.DEFAULT,
    )


def _row(result_code=ResultCode.OK, bins=None):
    record = None if bins is None else SimpleNamespace(bins=bins)
    return SimpleNamespace(
        record=record, result_code=result_code, in_doubt=False,
        sub_code=None, server_message=None, exp_trace=None,
    )


def _keys(count):
    return [Key("test", "test", i) for i in range(count)]


def _no_per_row_filtering(*_args, **_kwargs):
    raise AssertionError("an all-OK batch must not be filtered row by row")


class TestAllOkShortcut:

    @pytest.mark.parametrize("code", [ResultCode.OK, None, _FreshOk()], ids=["shared", "unset", "fresh"])
    def test_rows_come_back_whole_and_in_order(self, qb, code):
        rows = [_row(code, {"n": i}) for i in range(3)]
        qb._should_include_result = _no_per_row_filtering
        out = qb._filtered_batch_list(rows, _keys(3))
        assert [r.record.bins["n"] for r in out] == [0, 1, 2]
        assert [r.index for r in out] == [0, 1, 2]
        assert all(r.is_ok for r in out)

    def test_write_batch_takes_it_too(self, qb):
        qb._should_include_result = _no_per_row_filtering
        out = qb._filtered_batch_list([_row(bins={})] * 2, _keys(2), op_type="upsert")
        assert len(out) == 2

    def test_udf_batch_still_surfaces_the_return_value(self, qb):
        out = qb._filtered_batch_list([_row(bins={"SUCCESS": 42})], _keys(1), op_type="udf")
        assert out[0].udf_result == 42

    def test_udf_row_of_a_folded_chain_still_surfaces_the_return_value(self, qb):
        rows = [_row(bins={"a": 1}), _row(bins={"SUCCESS": "done"})]
        out = qb._filtered_batch_list(rows, _keys(2), row_op_types=["upsert", "udf"])
        assert out[0].udf_result is None
        assert out[1].udf_result == "done"


class TestPerRowPath:
    """One non-OK row sends the batch down the per-row path; its rules hold."""

    def test_missing_read_key_is_dropped_by_default(self, qb):
        rows = [_row(bins={"a": 1}), _row(ResultCode.KEY_NOT_FOUND_ERROR)]
        out = qb._filtered_batch_list(rows, _keys(2))
        assert [r.index for r in out] == [0]

    def test_missing_read_key_is_kept_with_include_missing_keys(self, qb):
        qb._respond_all_keys = True
        rows = [_row(bins={"a": 1}), _row(ResultCode.KEY_NOT_FOUND_ERROR)]
        out = qb._filtered_batch_list(rows, _keys(2))
        assert [(r.index, r.is_ok) for r in out] == [(0, True), (1, False)]

    def test_filtered_out_read_is_dropped_by_default(self, qb):
        rows = [_row(bins={"a": 1}), _row(ResultCode.FILTERED_OUT)]
        out = qb._filtered_batch_list(rows, _keys(2), _ErrorDisposition.THROW)
        assert [r.index for r in out] == [0]

    def test_filtered_out_raises_under_fail_on_filtered_out(self, qb):
        qb._fail_on_filtered_out = True
        rows = [_row(bins={"a": 1}), _row(ResultCode.FILTERED_OUT)]
        with pytest.raises(AerospikeError) as excinfo:
            qb._filtered_batch_list(rows, _keys(2), _ErrorDisposition.THROW)
        assert excinfo.value.result_code == ResultCode.FILTERED_OUT

    def test_failed_row_stays_in_stream(self, qb):
        rows = [_row(bins={"a": 1}), _row(ResultCode.OP_NOT_APPLICABLE)]
        out = qb._filtered_batch_list(rows, _keys(2))
        assert [(r.index, r.is_ok) for r in out] == [(0, True), (1, False)]

    def test_failed_row_raises_under_throw(self, qb):
        rows = [_row(bins={"a": 1}), _row(ResultCode.OP_NOT_APPLICABLE)]
        with pytest.raises(AerospikeError) as excinfo:
            qb._filtered_batch_list(rows, _keys(2), _ErrorDisposition.THROW)
        assert excinfo.value.result_code == ResultCode.OP_NOT_APPLICABLE

    def test_failed_row_goes_to_the_handler_and_leaves_the_stream(self, qb):
        seen: list = []
        rows = [_row(bins={"a": 1}), _row(ResultCode.OP_NOT_APPLICABLE)]
        out = qb._filtered_batch_list(
            rows, _keys(2), _ErrorDisposition.HANDLER, lambda k, i, e: seen.append(i),
        )
        assert [r.index for r in out] == [0]
        assert seen == [1]

    def test_missing_key_on_update_raises(self, qb):
        rows = [_row(bins={}), _row(ResultCode.KEY_NOT_FOUND_ERROR)]
        with pytest.raises(AerospikeError) as excinfo:
            qb._filtered_batch_list(rows, _keys(2), _ErrorDisposition.THROW, op_type="update")
        assert excinfo.value.result_code == ResultCode.KEY_NOT_FOUND_ERROR
