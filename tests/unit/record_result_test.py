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

"""Tests for RecordResult."""

import dataclasses
import inspect
import pytest
from types import SimpleNamespace

from aerospike_sdk import Key
from aerospike_sdk.exceptions import AerospikeError, GenerationError, ResultCode

from aerospike_sdk import HllConfig
from aerospike_sdk.record_result import (
    RecordResult,
    _ok_result,
    _set_udf_result,
    batch_failure_records_to_results,
    batch_records_to_results,
)
from aerospike_sdk.operation_result import OperationResult


def _key(val: int = 1) -> Key:
    return Key("test", "test", val)


def _record(**bins: object):
    return SimpleNamespace(bins=bins or {"a": 1})


def _batch_record(
    key_val: int = 1,
    record: object = None,
    result_code: ResultCode = ResultCode.OK,
    in_doubt: bool = False,
    sub_code: int | None = None,
    server_message: str | None = None,
    exp_trace: object = None,
):
    return SimpleNamespace(
        key=_key(key_val), record=record,
        result_code=result_code, in_doubt=in_doubt,
        sub_code=sub_code,
        server_message=server_message,
        exp_trace=exp_trace,
    )


# ---------------------------------------------------------------------------
# is_ok
# ---------------------------------------------------------------------------

class TestIsOk:

    def test_ok(self):
        rr = RecordResult(key=_key(), record=_record(), result_code=ResultCode.OK)
        assert rr.is_ok is True

    def test_not_ok(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.KEY_NOT_FOUND_ERROR)
        assert rr.is_ok is False


# ---------------------------------------------------------------------------
# or_raise
# ---------------------------------------------------------------------------

class TestOrRaise:

    def test_returns_self_on_ok(self):
        rr = RecordResult(key=_key(), record=_record(), result_code=ResultCode.OK)
        assert rr.or_raise() is rr

    def test_raises_typed_exception(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.GENERATION_ERROR, in_doubt=True,
        )
        with pytest.raises(GenerationError) as exc_info:
            rr.or_raise()
        assert exc_info.value.in_doubt is True

    def test_raises_base_for_unmapped_code(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.SERVER_ERROR,
        )
        with pytest.raises(AerospikeError):
            rr.or_raise()

    def test_raised_exception_carries_result_code(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.GENERATION_ERROR,
        )
        with pytest.raises(GenerationError) as exc_info:
            rr.or_raise()
        assert exc_info.value.result_code == ResultCode.GENERATION_ERROR


# ---------------------------------------------------------------------------
# record_or_raise
# ---------------------------------------------------------------------------

class TestRecordOrRaise:

    def test_returns_record_on_ok(self):
        rec = _record(x=42)
        rr = RecordResult(key=_key(), record=rec, result_code=ResultCode.OK)
        assert rr.record_or_raise() is rec

    def test_raises_on_error_code(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.GENERATION_ERROR)
        with pytest.raises(GenerationError):
            rr.record_or_raise()

    def test_raises_value_error_when_record_is_none_but_ok(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.OK)
        with pytest.raises(ValueError, match="Record is None"):
            rr.record_or_raise()


# ---------------------------------------------------------------------------
# as_bool
# ---------------------------------------------------------------------------

class TestAsBool:

    def test_true_on_ok(self):
        rr = RecordResult(key=_key(), record=_record(), result_code=ResultCode.OK)
        assert rr.as_bool() is True

    def test_false_on_key_not_found(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.KEY_NOT_FOUND_ERROR)
        assert rr.as_bool() is False

    def test_raises_on_other_error(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.GENERATION_ERROR)
        with pytest.raises(GenerationError):
            rr.as_bool()


# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------

class TestDefaults:

    def test_in_doubt_defaults_false(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.OK)
        assert rr.in_doubt is False

    def test_index_defaults_minus_one(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.OK)
        assert rr.index == -1

    def test_constructor_defaults_match_field_defaults(self):
        params = inspect.signature(RecordResult).parameters
        for f in dataclasses.fields(RecordResult):
            assert params[f.name].default == (
                inspect.Parameter.empty if f.default is dataclasses.MISSING else f.default
            ), f.name
        assert list(params) == [f.name for f in dataclasses.fields(RecordResult)]

    def test_positional_and_keyword_construction_agree(self):
        key, record = _key(), _record()
        positional = RecordResult(key, record, ResultCode.OK, True, 3, None, None, 7, "msg", None)
        keyword = RecordResult(
            key=key, record=record, result_code=ResultCode.OK, in_doubt=True, index=3,
            sub_code=7, server_message="msg",
        )
        assert positional == keyword

    def test_replace_builds_a_new_result(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.OK, index=2)
        moved = dataclasses.replace(rr, index=5)
        assert (moved.index, rr.index) == (5, 2)
        assert moved.key == rr.key


# ---------------------------------------------------------------------------
# Immutability (frozen dataclass)
# ---------------------------------------------------------------------------

class TestImmutability:

    def test_cannot_set_attribute(self):
        rr = RecordResult(key=_key(), record=_record(), result_code=ResultCode.OK)
        # `setattr` instead of direct `rr.record = ...` to bypass static
        # analyzers (PyCharm `PyDataclass`, mypy `misc`) that flag the
        # intentional frozen-dataclass mutation. Runtime behavior is
        # identical: any attribute assignment raises `FrozenInstanceError`
        # (an `AttributeError` subclass).
        with pytest.raises(AttributeError):
            setattr(rr, "record", None)


# ---------------------------------------------------------------------------
# batch_failure_records_to_results
# ---------------------------------------------------------------------------

class TestBatchFailureRecordsToResults:

    def _aggregate(self) -> AerospikeError:
        exc = AerospikeError("Batch failed (3 records)")
        exc.in_doubt = True
        return exc

    def test_stamped_row_gets_typed_exception(self):
        # An unanswered row core stamped with the client timeout.
        br = _batch_record(result_code=ResultCode.TIMEOUT, in_doubt=True)
        results = batch_failure_records_to_results([br], self._aggregate())
        row = results[0]
        assert not row.is_ok
        assert row.result_code == ResultCode.TIMEOUT
        assert row.in_doubt is True
        assert isinstance(row.exception, AerospikeError)
        assert row.exception.result_code == ResultCode.TIMEOUT

    def test_answered_row_survives_as_success(self):
        # A sub-batch that completed before another one failed.
        rec = _record()
        br = _batch_record(record=rec, result_code=None)
        results = batch_failure_records_to_results([br], self._aggregate())
        assert results[0].is_ok
        assert results[0].record is rec

    def test_unanswered_unstamped_row_carries_the_aggregate(self):
        # No record, no stamped code: only the batch-wide failure explains
        # the row — it must not read as success.
        agg = self._aggregate()
        br = _batch_record(record=None, result_code=None, in_doubt=False)
        results = batch_failure_records_to_results([br], agg)
        row = results[0]
        assert not row.is_ok
        assert row.result_code == ResultCode.CLIENT_ERROR
        assert row.exception is agg
        assert row.in_doubt is True  # inherited from the aggregate

    def test_index_and_key_are_row_local(self):
        brs = [
            _batch_record(key_val=7, result_code=ResultCode.TIMEOUT),
            _batch_record(key_val=8, result_code=ResultCode.TIMEOUT),
        ]
        results = batch_failure_records_to_results(brs, self._aggregate())
        assert [r.index for r in results] == [0, 1]
        assert [r.key.digest for r in results] == [_key(7).digest, _key(8).digest]


# ---------------------------------------------------------------------------
# batch_records_to_results
# ---------------------------------------------------------------------------

def _convert(brs):
    return batch_records_to_results(brs, [br.key for br in brs])


class TestBatchRecordsToResults:

    def test_converts_list(self):
        rec = _record()
        brs = [
            _batch_record(key_val=1, record=rec, result_code=ResultCode.OK),
            _batch_record(key_val=2, record=None, result_code=ResultCode.KEY_NOT_FOUND_ERROR),
        ]
        results = _convert(brs)

        assert len(results) == 2
        assert results[0].is_ok
        assert results[0].record is rec
        assert results[0].index == 0
        assert not results[1].is_ok
        assert results[1].record is None
        assert results[1].index == 1

    def test_none_result_code_defaults_to_ok(self):
        br = _batch_record(result_code=None)
        results = _convert([br])
        assert results[0].result_code == ResultCode.OK

    def test_in_doubt_propagated(self):
        br = _batch_record(in_doubt=True)
        results = _convert([br])
        assert results[0].in_doubt is True

    def test_sub_code_propagated(self):
        br = _batch_record(result_code=ResultCode.OP_NOT_APPLICABLE, sub_code=4)
        results = _convert([br])
        assert results[0].sub_code == 4

    def test_sub_code_defaults_to_none(self):
        results = _convert([_batch_record()])
        assert results[0].sub_code is None

    def test_or_raise_carries_sub_code(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.OP_NOT_APPLICABLE, sub_code=4,
        )
        with pytest.raises(AerospikeError) as exc_info:
            rr.or_raise()
        assert exc_info.value.sub_code == 4

    def test_or_raise_sub_code_none_when_absent(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.KEY_NOT_FOUND_ERROR,
        )
        with pytest.raises(AerospikeError) as exc_info:
            rr.or_raise()
        assert exc_info.value.sub_code is None

    def test_server_message_and_exp_trace_propagated(self):
        br = _batch_record(
            result_code=ResultCode.OP_NOT_APPLICABLE, sub_code=1,
            server_message="index 99 out of bounds for element count 3",
        )
        results = _convert([br])
        assert results[0].server_message == (
            "index 99 out of bounds for element count 3")
        assert results[0].exp_trace is None

    def test_server_message_defaults_to_none(self):
        results = _convert([_batch_record()])
        assert results[0].server_message is None
        assert results[0].exp_trace is None

    def test_or_raise_carries_server_message(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.OP_NOT_APPLICABLE, sub_code=1,
            server_message="index out of bounds",
        )
        with pytest.raises(AerospikeError) as exc_info:
            rr.or_raise()
        assert exc_info.value.server_message == "index out of bounds"
        assert exc_info.value.exp_trace is None

    def test_empty_list_returns_empty(self):
        assert batch_records_to_results([], []) == []

    def test_rows_carry_request_keys(self):
        brs = [_batch_record(key_val=10), _batch_record(key_val=20)]
        keys = [_key(10), _key(20)]
        results = batch_records_to_results(brs, keys)
        assert results[0].key is keys[0]
        assert results[1].key is keys[1]

    def test_key_count_mismatch_raises(self):
        with pytest.raises(ValueError):
            batch_records_to_results([_batch_record()], [_key(1), _key(2)])

    @pytest.mark.parametrize("br", [
        _batch_record(record=_record()),
        _batch_record(result_code=None, record=_record()),
        _batch_record(result_code=ResultCode.KEY_NOT_FOUND_ERROR),
        _batch_record(result_code=ResultCode.TIMEOUT, in_doubt=True),
        _batch_record(
            result_code=ResultCode.OP_NOT_APPLICABLE, sub_code=1,
            server_message="index out of bounds", exp_trace=object(),
        ),
    ], ids=["ok", "unset-code", "not-found", "in-doubt", "detail"])
    def test_rows_equal_the_full_constructor(self, br):
        [lean] = _convert([br])
        full = RecordResult(
            br.key, br.record, br.result_code or ResultCode.OK, br.in_doubt, 0,
            None, None, br.sub_code, br.server_message, br.exp_trace,
        )
        assert lean == full
        for field in dataclasses.fields(RecordResult):
            assert getattr(lean, field.name) is getattr(full, field.name)
        assert repr(lean) == repr(full)

    def test_udf_result_can_be_stored_later(self):
        [row] = _convert([_batch_record(record=_record(SUCCESS=3))])
        _set_udf_result(row, 3)
        assert row.udf_result == 3
        assert row.in_doubt is False


# ---------------------------------------------------------------------------
# get_hll_config
# ---------------------------------------------------------------------------

class TestGetHllConfig:

    def test_returns_config_from_two_element_list(self):
        rr = RecordResult(
            key=_key(), record=_record(h=[14, -1]), result_code=ResultCode.OK,
        )
        assert rr.get_hll_config("h") == HllConfig.of(14)

    def test_returns_config_with_minhash(self):
        rr = RecordResult(
            key=_key(), record=_record(h=[12, 20]), result_code=ResultCode.OK,
        )
        assert rr.get_hll_config("h") == HllConfig.of(12, 20)

    def test_reads_the_describe_slot_when_the_bin_groups_several_ops(self):
        # hll_init + hll_describe in one execute: the init answers None and
        # the describe answers the pair, grouped under the bin in op order.
        rr = RecordResult(
            key=_key(), record=_record(h=[None, [14, 20]]), result_code=ResultCode.OK,
        )
        assert rr.get_hll_config("h") == HllConfig.of(14, 20)

    def test_returns_none_when_every_grouped_slot_is_empty(self):
        rr = RecordResult(
            key=_key(), record=_record(h=[None, None]), result_code=ResultCode.OK,
        )
        assert rr.get_hll_config("h") is None

    def test_returns_none_when_record_is_none(self):
        rr = RecordResult(key=_key(), record=None, result_code=ResultCode.OK)
        assert rr.get_hll_config("h") is None

    def test_returns_none_when_bin_absent(self):
        rr = RecordResult(
            key=_key(), record=_record(other=1), result_code=ResultCode.OK,
        )
        assert rr.get_hll_config("h") is None

    def test_raises_when_bin_is_not_a_list(self):
        rr = RecordResult(
            key=_key(), record=_record(h="not a list"), result_code=ResultCode.OK,
        )
        with pytest.raises(TypeError, match="not a 2-element list"):
            rr.get_hll_config("h")

    def test_raises_when_list_has_wrong_length(self):
        rr = RecordResult(
            key=_key(), record=_record(h=[1, 2, 3]), result_code=ResultCode.OK,
        )
        with pytest.raises(TypeError, match="not a 2-element list"):
            rr.get_hll_config("h")


# ---------------------------------------------------------------------------
# positional operation results (raw + typed accessors)
# ---------------------------------------------------------------------------

class TestPositionalOperationResults:
    """Contract shared by ``operation_result`` and ``typed_operation_result``:
    one slot per op in request order, write-only ops occupy a slot with no
    value, out-of-range indices and error rows yield ``None``."""

    def _rec(self, results):
        def _op_result(i):
            if results is None or not 0 <= i < len(results):
                return None
            return results[i]
        return SimpleNamespace(bins={}, results=results, operation_result=_op_result)

    def _rr(self, results):
        return RecordResult(
            key=_key(), record=self._rec(results), result_code=ResultCode.OK,
        )

    def test_raw_slots_are_op_aligned(self):
        rr = self._rr([1, None, 11])
        assert [rr.operation_result(i) for i in range(3)] == [1, None, 11]

    def test_raw_out_of_range_returns_none(self):
        assert self._rr([1]).operation_result(5) is None

    def test_raw_error_row_returns_none(self):
        rr = RecordResult(
            key=_key(), record=None, result_code=ResultCode.KEY_NOT_FOUND_ERROR,
        )
        assert rr.operation_result(0) is None

    def test_typed_wraps_slot_value(self):
        wrapped = self._rr([1, None, 11]).typed_operation_result(2)
        assert isinstance(wrapped, OperationResult)
        assert wrapped.get_int() == 11

    def test_typed_write_only_slot_wraps_none(self):
        # In-range slot with no value: a wrapper around None, so the typed
        # defaults apply — not a bare None, which is reserved for "no slot".
        wrapped = self._rr([1, None, 11]).typed_operation_result(1)
        assert isinstance(wrapped, OperationResult)
        assert wrapped.value is None
        assert wrapped.get_int() == 0

    def test_typed_out_of_range_returns_none(self):
        assert self._rr([1]).typed_operation_result(5) is None

    def test_typed_error_row_returns_none(self):
        rr = RecordResult(
            key=_key(), record=None, result_code=ResultCode.KEY_NOT_FOUND_ERROR,
        )
        assert rr.typed_operation_result(0) is None

    def test_typed_no_positional_results_returns_none(self):
        assert self._rr(None).typed_operation_result(0) is None


# ---------------------------------------------------------------------------
# __repr__ — compact, log-friendly (no doubled digest)
# ---------------------------------------------------------------------------

class TestRepr:

    def test_success_row_is_compact(self):
        rr = RecordResult(
            key=_key(), record=_record(name="Fred", age=30),
            result_code=ResultCode.OK, index=0,
        )
        text = repr(rr)
        assert text.startswith("RecordResult(index=0, result_code=")
        assert text.endswith("bins={'name': 'Fred', 'age': 30})")

    def test_error_row_shows_record_none_and_slot_index(self):
        rr = RecordResult(
            key=_key(), record=None,
            result_code=ResultCode.KEY_NOT_FOUND_ERROR, index=2,
        )
        text = repr(rr)
        assert "index=2" in text
        assert "record=None" in text
        assert "bins=" not in text

    def test_no_digest_noise_in_repr(self):
        rr = RecordResult(
            key=_key(), record=_record(name="Fred"),
            result_code=ResultCode.OK, index=0,
        )
        text = repr(rr)
        assert "digest" not in text
        assert "user_key" not in text

    def test_row_without_input_position_omits_sentinel_index(self):
        rr = RecordResult(
            key=_key(), record=_record(name="Fred"),
            result_code=ResultCode.OK,
        )
        text = repr(rr)
        assert "index" not in text
        assert text.startswith("RecordResult(result_code=")


class TestOkResult:
    """The lean constructor query streams use for successful rows."""

    @staticmethod
    def _keyed_record(key=None):
        return SimpleNamespace(bins={"a": 1}, key=key)

    def test_equals_the_full_constructor(self):
        rec = self._keyed_record(_key())
        lean = _ok_result(rec)
        full = RecordResult(key=_key(), record=rec, result_code=ResultCode.OK)
        assert lean == full
        for field in dataclasses.fields(RecordResult):
            assert getattr(lean, field.name) == getattr(full, field.name)
        assert repr(lean) == repr(full)

    def test_unstored_fields_read_as_defaults(self):
        row = _ok_result(self._keyed_record(_key()))
        assert row.is_ok
        assert row.in_doubt is False
        assert row.index == -1
        assert row.exception is None
        assert row.udf_result is None
        assert row.sub_code is None
        assert row.server_message is None
        assert row.exp_trace is None

    def test_key_is_built_on_first_read_and_kept(self):
        reads = 0

        class _CountingRecord:
            bins = {"a": 1}

            @property
            def key(self):
                nonlocal reads
                reads += 1
                return _key(7)

        row = _ok_result(_CountingRecord())
        assert row.is_ok
        assert reads == 0
        first = row.key
        assert first == _key(7)
        assert row.key is first
        assert reads == 1

    def test_record_without_a_key_gets_the_empty_key(self):
        assert _ok_result(self._keyed_record(None)).key == Key("", "", 0)

    def test_replace_keeps_working(self):
        row = dataclasses.replace(_ok_result(self._keyed_record(_key())), index=3)
        assert row.index == 3
        assert row.key == _key()
        assert row.result_code == ResultCode.OK

    def test_unknown_attribute_still_raises(self):
        with pytest.raises(AttributeError):
            _ok_result(self._keyed_record(_key())).no_such_field


class TestIsOkCodeComparison:
    """is_ok takes an identity shortcut; an equal code from elsewhere still counts."""

    def test_equal_but_distinct_ok_code(self):
        class _EqualToOk:
            def __eq__(self, other):
                return other is ResultCode.OK

        assert RecordResult(_key(), _record(), _EqualToOk()).is_ok

    def test_other_code_is_not_ok(self):
        assert not RecordResult(_key(), None, ResultCode.KEY_NOT_FOUND_ERROR).is_ok
