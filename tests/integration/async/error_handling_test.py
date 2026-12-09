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

"""Integration tests for error disposition (on_error parameter).

Covers:
- Default error disposition (single-key raises, batch embeds)
- ErrorStrategy.IN_STREAM
- ErrorHandler callback
- Multi-spec partial failure
- Op-type errors (insert/update/replace_if_exists on wrong state)
- fail_on_filtered_out on read and write paths
- Query-stream failures surfacing as SDK exceptions
"""

import asyncio

import pytest

from aerospike_sdk import ErrorDetailVerbosity, QueryDuration, QueryHint
from aerospike_sdk.dataset import DataSet
from aerospike_sdk.error_strategy import ErrorStrategy
from aerospike_sdk.exceptions import (
    AerospikeError,
    GenerationError,
    InvalidArgumentError,
    InvalidNamespaceError,
    RecordNotFoundError,
    RecordTooBigError,
    ResultCode,
)
from aerospike_sdk.policy.behavior import Behavior
from aerospike_sdk.policy.behavior_settings import Scope, Settings

from .durable_delete_support import delete_keys_durable
from tests.integration.namespace import general_namespace
from tests.pnc_compat import requires_server_compiled_ael


@pytest.fixture
def ds():
    return DataSet.of(general_namespace(), "error_handling")


@pytest.fixture
async def session(cluster):
    return cluster.create_session()


@pytest.fixture
def missing_ns_ds():
    return DataSet.of("no_such_ns", "error_handling")


async def _cleanup(session, *keys):
    for k in keys:
        try:
            await session.delete(k).execute()
        except Exception:
            pass


def _point_op(session, key, op):
    if op == "read":
        return session.query(key)
    return session.upsert(key).put({"v": 1})


# ---------------------------------------------------------------------------
# Default disposition: single-key raises, batch embeds
# ---------------------------------------------------------------------------

class TestDefaultDisposition:

    async def test_single_key_write_raises_on_generation_mismatch(self, session, ds):
        """Single-key server error raises by default."""
        k = ds.id("eh_gen_1")
        await _cleanup(session, k)

        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(GenerationError):
            await (
                session.update(k)
                .ensure_generation_is(999)
                .bin("v").set_to(2)
                .execute()
            )
        await _cleanup(session, k)

    async def test_batch_embeds_errors_by_default(self, session, ds):
        """Multi-key batch embeds per-key errors in the stream."""
        k1 = ds.id("eh_batch_1")
        k2 = ds.id("eh_batch_2")
        await _cleanup(session, k1, k2)

        await session.upsert(k1).put({"v": 1}).execute()

        rs = await (
            session.query(k1, k2)
            .include_missing_keys()
            .execute()
        )
        results = await rs.collect()
        assert len(results) == 2
        ok_results = [r for r in results if r.is_ok]
        nf_results = [r for r in results if r.result_code == ResultCode.KEY_NOT_FOUND_ERROR]
        assert len(ok_results) == 1
        assert len(nf_results) == 1

        await _cleanup(session, k1)

    @pytest.mark.parametrize("op", ["read", "write"])
    async def test_unknown_namespace_raises_invalid_namespace(self, session, missing_ns_ds, op):
        """A namespace the cluster lacks fails fast instead of exhausting retries."""
        with pytest.raises(InvalidNamespaceError) as excinfo:
            stream = await _point_op(session, missing_ns_ds.id(1), op).execute()
            await stream.collect()
        assert excinfo.value.result_code == ResultCode.INVALID_NAMESPACE


# ---------------------------------------------------------------------------
# ErrorStrategy.IN_STREAM: single-key errors embedded
# ---------------------------------------------------------------------------

class TestInStreamStrategy:

    async def test_single_key_generation_error_in_stream(self, session, ds):
        """With IN_STREAM, single-key server errors are embedded, not raised."""
        k = ds.id("eh_instream_1")
        await _cleanup(session, k)

        await session.upsert(k).put({"v": 1}).execute()

        stream = await (
            session
            .query(k)
            .update(k)
            .ensure_generation_is(999)
            .bin("v").set_to(2)
            .execute(on_error=ErrorStrategy.IN_STREAM)
        )
        results = await stream.collect()
        assert len(results) == 2

        read_result = results[0]
        assert read_result.is_ok

        write_result = results[1]
        assert write_result.result_code == ResultCode.GENERATION_ERROR
        assert not write_result.is_ok

        await _cleanup(session, k)

    @pytest.mark.parametrize("op", ["read", "write"])
    async def test_unknown_namespace_in_stream(self, session, missing_ns_ds, op):
        """With IN_STREAM, the unknown namespace arrives as its own result code."""
        stream = await _point_op(session, missing_ns_ds.id(1), op).execute(
            on_error=ErrorStrategy.IN_STREAM,
        )
        results = await stream.collect()

        assert [r.result_code for r in results] == [ResultCode.INVALID_NAMESPACE]
        assert isinstance(results[0].exception, InvalidNamespaceError)


# ---------------------------------------------------------------------------
# ErrorHandler callback
# ---------------------------------------------------------------------------

class TestErrorHandler:

    async def test_handler_receives_error(self, session, ds):
        """ErrorHandler callback receives key, index, and exception."""
        k = ds.id("eh_handler_1")
        await _cleanup(session, k)

        await session.upsert(k).put({"v": 1}).execute()

        captured = []

        def on_error(key, index, exc):
            captured.append((key, index, exc))

        rs = await (
            session
            .query(k)
            .update(k)
            .ensure_generation_is(999)
            .bin("v").set_to(2)
            .execute(on_error=on_error)
        )
        results = await rs.collect()
        assert len(results) == 1
        assert results[0].is_ok
        assert len(captured) == 1
        assert isinstance(captured[0][2], GenerationError)

        await _cleanup(session, k)

    async def test_handler_with_batch_error(self, session, ds):
        """ErrorHandler receives per-key errors, successes stay in stream."""
        k1 = ds.id("eh_handler_b1")
        k2 = ds.id("eh_handler_b2")
        await _cleanup(session, k1, k2)

        await session.upsert(k1).put({"v": 1}).execute()

        errors = []
        rs = await (
            session
            .query(k1)
            .query(k2)
            .include_missing_keys()
            .execute(on_error=lambda key, idx, exc: errors.append(exc))
        )
        results = await rs.collect()
        ok_results = [r for r in results if r.is_ok]
        nf_results = [r for r in results if r.result_code == ResultCode.KEY_NOT_FOUND_ERROR]
        assert len(ok_results) == 1
        assert len(nf_results) == 1

        await _cleanup(session, k1)


# ---------------------------------------------------------------------------
# Multi-spec chain: one spec fails, others succeed
# ---------------------------------------------------------------------------

class TestMultiSpecPartialFailure:

    async def test_good_spec_results_preserved_with_in_stream(self, session, ds):
        """In a multi-spec chain, successful specs produce results even
        when another spec has a per-key error (generation mismatch)."""
        k_good = ds.id("eh_multi_good")
        k_fail = ds.id("eh_multi_fail")
        await _cleanup(session, k_good, k_fail)

        await session.upsert(k_good).put({"v": 1}).execute()
        await session.upsert(k_fail).put({"v": 1}).execute()

        rs = await (
            session
            .query(k_good)
            .update(k_fail)
            .ensure_generation_is(999)
            .bin("v").set_to(99)
            .execute(on_error=ErrorStrategy.IN_STREAM)
        )
        results = await rs.collect()
        assert len(results) == 2

        ok_results = [r for r in results if r.is_ok]
        err_results = [r for r in results if not r.is_ok]
        assert len(ok_results) == 1
        assert len(err_results) == 1
        assert err_results[0].result_code == ResultCode.GENERATION_ERROR

        await _cleanup(session, k_good, k_fail)


# ---------------------------------------------------------------------------
# Bucket 1: Op-type errors (insert/update/replace_if_exists on wrong state)
# ---------------------------------------------------------------------------

class TestOpTypeErrors:

    async def test_insert_on_existing_key_raises(self, session, ds):
        """Insert on an existing record produces KEY_EXISTS_ERROR."""
        k = ds.id("ot_insert_dup")
        await _cleanup(session, k)

        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await session.insert(k).bin("v").set_to(2).execute()
        err = exc_info.value
        assert err.result_code == ResultCode.KEY_EXISTS_ERROR
        # The code renders as its number and the base message in plain words,
        # so a log line reads "code 5: Key already exists".
        assert f"code {err.result_code}" == "code 5"
        assert repr(err.result_code) == "<ResultCode.KEY_EXISTS_ERROR: 5>"
        assert err.base_message == "Key already exists"
        assert str(err).startswith("Error 5")
        assert str(err).endswith(": Key already exists")

        await _cleanup(session, k)

    async def test_insert_on_existing_key_in_stream(self, session, ds):
        """Insert error embedded when using IN_STREAM."""
        k = ds.id("ot_insert_is")
        await _cleanup(session, k)

        await session.upsert(k).put({"v": 1}).execute()

        rs = await session.insert(k).bin("v").set_to(2).execute(
            on_error=ErrorStrategy.IN_STREAM,
        )
        result = await rs.first()
        assert result is not None
        assert result.result_code == ResultCode.KEY_EXISTS_ERROR

        await _cleanup(session, k)

    async def test_update_on_missing_key_raises(self, session, ds):
        """Update on a nonexistent record produces KEY_NOT_FOUND_ERROR."""
        k = ds.id("ot_update_miss")
        await _cleanup(session, k)

        with pytest.raises(AerospikeError) as exc_info:
            await session.update(k).bin("v").set_to(1).execute()
        assert exc_info.value.result_code == ResultCode.KEY_NOT_FOUND_ERROR

    async def test_replace_if_exists_on_missing_key_raises(self, session, ds):
        """replace_if_exists on a nonexistent record produces KEY_NOT_FOUND_ERROR."""
        k = ds.id("ot_rplce_miss")
        await _cleanup(session, k)

        with pytest.raises(AerospikeError) as exc_info:
            await session.replace_if_exists(k).put({"v": 1}).execute()
        assert exc_info.value.result_code == ResultCode.KEY_NOT_FOUND_ERROR

    @pytest.mark.parametrize("verb", ["update", "replace_if_exists"])
    async def test_missing_key_write_in_stream(self, session, ds, verb):
        """A write that requires the record reports its missing key as a row."""
        k = ds.id(f"ot_{verb}_miss_is")
        await _cleanup(session, k)

        rs = await getattr(session, verb)(k).put({"v": 1}).execute(
            on_error=ErrorStrategy.IN_STREAM,
        )
        results = await rs.collect()
        assert [r.result_code for r in results] == [ResultCode.KEY_NOT_FOUND_ERROR]

    async def test_batch_insert_partial_failure_in_stream(self, session, ds):
        """Batch insert: existing key gets KEY_EXISTS_ERROR, new key succeeds."""
        k_exists = ds.id("ot_bi_exists")
        k_new = ds.id("ot_bi_new")
        await _cleanup(session, k_exists, k_new)

        await session.upsert(k_exists).put({"v": 1}).execute()

        rs = await (
            session
            .insert(k_exists).bin("v").set_to(2)
            .insert(k_new).bin("v").set_to(3)
            .execute(on_error=ErrorStrategy.IN_STREAM)
        )
        results = await rs.collect()
        assert len(results) == 2

        err = [r for r in results if r.result_code == ResultCode.KEY_EXISTS_ERROR]
        ok = [r for r in results if r.is_ok]
        assert len(err) == 1
        assert len(ok) == 1

        await _cleanup(session, k_exists, k_new)


# ---------------------------------------------------------------------------
# Bucket 2: fail_on_filtered_out on read and write paths
# ---------------------------------------------------------------------------

class TestFailOnFilteredOut:

    @requires_server_compiled_ael
    async def test_write_filtered_out_raises(self, session, ds):
        """Single-key upsert with where() + fail_on_filtered_out() raises
        FILTERED_OUT when the filter excludes the record."""
        k = ds.id("fo_write_1")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await (
                session.upsert(k)
                .bin("v").set_to(99)
                .where("$.v == 999")
                .fail_on_filtered_out()
                .execute()
            )
        assert exc_info.value.result_code == ResultCode.FILTERED_OUT

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_write_filtered_out_passes_when_matched(self, session, ds):
        """Upsert with matching where() + fail_on_filtered_out() succeeds."""
        k = ds.id("fo_write_ok")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        await (
            session.upsert(k)
            .bin("v").set_to(99)
            .where("$.v == 1")
            .fail_on_filtered_out()
            .execute()
        )
        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 99

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_read_filtered_out_raises(self, session, ds):
        """Query with where() + fail_on_filtered_out() raises FILTERED_OUT
        when the filter excludes the record."""
        k = ds.id("fo_read_1")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            rs = await (
                session.query(k)
                .where("$.v == 999")
                .fail_on_filtered_out()
                .execute()
            )
            await rs.first_or_raise()
        assert exc_info.value.result_code == ResultCode.FILTERED_OUT

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_read_filtered_out_passes_when_matched(self, session, ds):
        """Query with matching where() + fail_on_filtered_out() succeeds."""
        k = ds.id("fo_read_ok")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        rs = await (
            session.query(k)
            .where("$.v == 1")
            .fail_on_filtered_out()
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.record.bins["v"] == 1

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_delete_filtered_out_raises(self, session, ds):
        """Delete with non-matching where() + fail_on_filtered_out() raises."""
        k = ds.id("fo_del_1")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await (
                session.delete(k)
                .where("$.v == 999")
                .fail_on_filtered_out()
                .execute()
            )
        assert exc_info.value.result_code == ResultCode.FILTERED_OUT

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_batch_filtered_out_in_stream(self, session, ds):
        """Batch with per-key where() + fail_on_filtered_out():
        matching key succeeds, non-matching gets FILTERED_OUT in stream."""
        k_match = ds.id("fo_batch_m")
        k_nomatch = ds.id("fo_batch_nm")
        await _cleanup(session, k_match, k_nomatch)
        await session.upsert(k_match).put({"v": 1}).execute()
        await session.upsert(k_nomatch).put({"v": 2}).execute()

        rs = await (
            session
            .upsert(k_match)
            .bin("v").set_to(10)
            .where("$.v == 1")
            .upsert(k_nomatch)
            .bin("v").set_to(20)
            .where("$.v == 999")
            .fail_on_filtered_out()
            .execute()
        )
        results = await rs.collect()
        assert len(results) == 2

        ok = [r for r in results if r.is_ok]
        fo = [r for r in results if r.result_code == ResultCode.FILTERED_OUT]
        assert len(ok) == 1
        assert len(fo) == 1

        await _cleanup(session, k_match, k_nomatch)


# ---------------------------------------------------------------------------
# Filter expression on delete (success path) and durable delete
# ---------------------------------------------------------------------------

class TestFilteredDeletePaths:

    @requires_server_compiled_ael
    async def test_delete_with_matching_where_succeeds(self, session, ds):
        """Delete with a matching where() filter actually deletes the record."""
        k = ds.id("fd_match")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        await session.delete(k).where("$.v == 1").execute()

        rs = await session.query(k).include_missing_keys().execute()
        rr = await rs.first()
        assert rr is not None
        assert rr.result_code == ResultCode.KEY_NOT_FOUND_ERROR

        await delete_keys_durable(session, [k])

    @requires_server_compiled_ael
    async def test_delete_with_nonmatching_where_preserves(self, session, ds):
        """Delete with a non-matching where() filter leaves the record intact."""
        k = ds.id("fd_nomatch")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        await session.delete(k).where("$.v == 999").execute()

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_durable_delete_with_where_succeeds(self, session, ds, enterprise):
        """Durable delete with matching where() deletes the record."""
        if not enterprise:
            pytest.skip("Requires Enterprise Edition")
        k = ds.id("fd_dur_ok")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        await (
            session.delete(k)
            .with_durable_delete()
            .where("$.v == 1")
            .execute()
        )

        rs = await session.query(k).include_missing_keys().execute()
        rr = await rs.first()
        assert rr is not None
        assert rr.result_code == ResultCode.KEY_NOT_FOUND_ERROR

        await delete_keys_durable(session, [k])

    @requires_server_compiled_ael
    async def test_durable_delete_with_where_filtered_out(self, session, ds, enterprise):
        """Durable delete with non-matching where() + fail_on_filtered_out()
        raises FILTERED_OUT."""
        if not enterprise:
            pytest.skip("Requires Enterprise Edition")
        k = ds.id("fd_dur_fo")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await (
                session.delete(k)
                .with_durable_delete()
                .where("$.v == 999")
                .fail_on_filtered_out()
                .execute()
            )
        assert exc_info.value.result_code == ResultCode.FILTERED_OUT

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await delete_keys_durable(session, [k])


# ---------------------------------------------------------------------------
# Operate (write with where) / fail_on_filtered_out
# ---------------------------------------------------------------------------

# A read AEL string is compiled on its own, so the server-compiled path cannot borrow
# the bin type from the accompanying ``where()`` and needs it pinned (``$.v:INT``).


class TestOperateWithFilter:

    @requires_server_compiled_ael
    async def test_operate_write_with_matching_where(self, session, ds):
        """Upsert + bin.set_to() with matching where() writes successfully."""
        k = ds.id("op_wr_ok")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        rs = await (
            session.upsert(k)
            .bin("v").set_to(99)
            .where("$.v == 1")
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.is_ok

        rr2 = await (await session.query(k).execute()).first_or_raise()
        assert rr2.record.bins["v"] == 99

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_operate_write_nonmatching_where_skips(self, session, ds):
        """Upsert + bin.set_to() with non-matching where() silently skips."""
        k = ds.id("op_wr_skip")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        await (
            session.upsert(k)
            .bin("v").set_to(99)
            .where("$.v == 999")
            .execute()
        )

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_operate_write_filtered_out_raises(self, session, ds):
        """Upsert + bin.set_to() with non-matching where() +
        fail_on_filtered_out() raises FILTERED_OUT and doesn't write."""
        k = ds.id("op_wr_fo")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await (
                session.upsert(k)
                .bin("v").set_to(99)
                .where("$.v == 999")
                .fail_on_filtered_out()
                .execute()
            )
        assert exc_info.value.result_code == ResultCode.FILTERED_OUT

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_operate_read_with_matching_where(self, session, ds):
        """Keyed operate: select_from() + where() on matching filter."""
        k = ds.id("op_rd_ok")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        rs = await (
            session.upsert(k)
            .bin("result").select_from("$.v:INT")
            .where("$.v == 1")
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.is_ok
        assert rr.record.bins["result"] == 1

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_operate_read_filtered_out_raises(self, session, ds):
        """Upsert + bin.select_from() with non-matching where() +
        fail_on_filtered_out() raises FILTERED_OUT."""
        k = ds.id("op_rd_fo")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await (
                session.upsert(k)
                .bin("result").select_from("$.v:INT")
                .where("$.v == 999")
                .fail_on_filtered_out()
                .execute()
            )
        assert exc_info.value.result_code == ResultCode.FILTERED_OUT

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_untyped_select_from_with_where_extended_error(
        self, cluster, ds, supports_error_detail,
    ):
        """Untyped read AEL + string where on keyed operate: server compile fails.

        With ``error_detail_verbosity=MESSAGE`` the server folds an AEL diagnostic
        into the raised error (not visible at default verbosity).
        """
        if not supports_error_detail:
            pytest.skip("cluster does not supply extended error detail (server < 8.2.0)")

        behavior = Behavior(
            "error-handling-untyped-select-from",
            {Scope.ALL: Settings(error_detail_verbosity=ErrorDetailVerbosity.MESSAGE)},
        )
        session = cluster.create_session(behavior=behavior)
        k = ds.id("op_rd_untyped_err")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        with pytest.raises(AerospikeError) as exc_info:
            await (
                session.upsert(k)
                .bin("result").select_from("$.v")
                .where("$.v == 1")
                .execute()
            )

        exc = exc_info.value
        assert exc.result_code == ResultCode.PARAMETER_ERROR
        assert exc.server_message is not None
        assert "invalid expression in operation request" in exc.server_message
        assert "unresolved bin type" in exc.server_message.lower()

        await _cleanup(session, k)


# ---------------------------------------------------------------------------
# WriteBinBuilder.get() — read bin within a write operate
# ---------------------------------------------------------------------------

class TestWriteBinGet:

    async def test_get_returns_post_write_value(self, session, ds):
        """bin.set_to() then bin.get() returns the written value."""
        k = ds.id("wbb_get_basic")
        await _cleanup(session, k)

        rs = await (
            session.upsert(k)
            .bin("v").set_to(42)
            .bin("v").get()
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.is_ok
        assert rr.operation_result(1) == 42

        await _cleanup(session, k)

    async def test_get_multiple_bins(self, session, ds):
        """Write and read back multiple bins in one operate."""
        k = ds.id("wbb_get_multi")
        await _cleanup(session, k)

        rs = await (
            session.upsert(k)
            .bin("a").set_to(1)
            .bin("b").set_to("hello")
            .bin("a").get()
            .bin("b").get()
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.is_ok
        assert rr.operation_result(2) == 1
        assert rr.operation_result(3) == "hello"

        await _cleanup(session, k)

    async def test_get_existing_bin_not_written(self, session, ds):
        """get() on a pre-existing bin reads its current value."""
        k = ds.id("wbb_get_existing")
        await _cleanup(session, k)
        await session.upsert(k).put({"x": 10, "y": 20}).execute()

        rs = await (
            session.upsert(k)
            .bin("x").set_to(99)
            .bin("y").get()
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.is_ok
        assert rr.record.bins["y"] == 20

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_expression_write_then_get(self, session, ds):
        """upsert_from() expression write followed by bin.get() reads back."""
        k = ds.id("wbb_exp_get")
        await _cleanup(session, k)
        await session.upsert(k).put({"a": 1}).execute()

        rs = await (
            session.update(k)
            .bin("c").upsert_from("$.a + 4")
            .bin("c").get()
            .execute()
        )
        rr = await rs.first_or_raise()
        assert rr.is_ok
        val = rr.record.bins["c"]
        if isinstance(val, list):
            assert val[-1] == 5
        else:
            assert val == 5

        await _cleanup(session, k)

    @requires_server_compiled_ael
    async def test_chained_write_then_query_with_get(self, session, ds):
        """Upsert a key, then query another key with bin.get()."""
        k1 = ds.id("wbb_chain_wr")
        k2 = ds.id("wbb_chain_rd")
        await _cleanup(session, k1, k2)
        await session.upsert(k2).put({"name": "alice", "age": 30}).execute()

        rs = await (
            session.upsert(k1)
            .bin("status").set_to("active")
            .query(k2)
            .bin("name").get()
            .bin("computed").select_from("$.age * 2")
            .execute()
        )
        results = await rs.collect()
        assert len(results) >= 1
        read_result = [r for r in results if r.record and "name" in r.record.bins]
        assert len(read_result) == 1
        assert read_result[0].record.bins["name"] == "alice"
        assert read_result[0].record.bins["computed"] == 60

        await _cleanup(session, k1, k2)


# ---------------------------------------------------------------------------
# Idempotent delete and non-existent key queries
# ---------------------------------------------------------------------------

class TestIdempotentOps:

    async def test_delete_nonexistent_succeeds(self, session, ds):
        """Delete on a non-existent key completes without error."""
        k = ds.id("idm_del_miss")
        await _cleanup(session, k)

        rs = await session.delete(k).execute()
        rr = await rs.first()
        assert rr is None or rr.result_code == ResultCode.KEY_NOT_FOUND_ERROR

    async def test_query_nonexistent_returns_empty(self, session, ds):
        """Query on a non-existent key returns an empty stream."""
        k = ds.id("idm_get_miss")
        await _cleanup(session, k)

        rs = await session.query(k).execute()
        rr = await rs.first()
        assert rr is None

    async def test_batch_delete_all_missing_reports_a_row_per_key(self, session, ds):
        """Batch delete of missing keys reports not-found per key, not silence.

        Deleting an absent key is idempotent, but the stream still accounts for
        every key the caller named — a shorter stream would be indistinguishable
        from success.
        """
        k1 = ds.id("idm_bd_miss1")
        k2 = ds.id("idm_bd_miss2")
        await _cleanup(session, k1, k2)

        rs = await session.delete([k1, k2]).execute()
        results = await rs.collect()
        assert len(results) == 2
        assert all(
            r.result_code == ResultCode.KEY_NOT_FOUND_ERROR for r in results
        )


# ---------------------------------------------------------------------------
# TTL expiry
# ---------------------------------------------------------------------------

class TestTtlExpiry:

    async def test_record_expires_after_ttl(self, session, ds):
        """Record with short TTL is gone after expiry."""
        k = ds.id("ttl_expire")
        await _cleanup(session, k)

        await (
            session.upsert(k)
            .expire_record_after_seconds(2)
            .put({"v": 1})
            .execute()
        )

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await asyncio.sleep(3)

        rs = await session.query(k).execute()
        rr = await rs.first()
        assert rr is None

    async def test_record_with_no_ttl_persists(self, session, ds):
        """A record written with ``never_expire()`` persists beyond a short wait."""
        k = ds.id("ttl_persist")
        await _cleanup(session, k)

        await session.upsert(k).never_expire().put({"v": 1}).execute()

        await asyncio.sleep(3)

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == 1

        await _cleanup(session, k)

    async def test_touch_extends_ttl(self, session, ds):
        """Write with short TTL, touch to extend, verify it survives."""
        k = ds.id("ttl_touch_ext")
        await _cleanup(session, k)

        await (
            session.upsert(k)
            .expire_record_after_seconds(2)
            .put({"v": "touchvalue"})
            .execute()
        )

        await (
            session.touch(k)
            .expire_record_after_seconds(5)
            .execute()
        )

        await asyncio.sleep(3)

        rr = await (await session.query(k).execute()).first_or_raise()
        assert rr.record.bins["v"] == "touchvalue"

        await asyncio.sleep(4)

        rs = await session.query(k).execute()
        rr = await rs.first()
        assert rr is None

    async def test_no_change_in_expiration_preserves_ttl(self, session, ds):
        """After a TTL write, an upsert with ``with_no_change_in_expiration`` keeps TTL."""
        k = ds.id("ttl_no_change")
        await _cleanup(session, k)

        await (
            session.upsert(k)
            .expire_record_after_seconds(900)
            .put({"v": 1})
            .execute()
        )
        r1 = await (await session.query(k).execute()).first_or_raise()
        ttl1 = r1.record.ttl
        assert ttl1 is not None and ttl1 > 0

        await (
            session.upsert(k)
            .with_no_change_in_expiration()
            .bin("v").set_to(2)
            .execute()
        )
        r2 = await (await session.query(k).execute()).first_or_raise()
        ttl2 = r2.record.ttl
        assert ttl2 is not None and ttl2 > 0
        assert abs(ttl1 - ttl2) <= 2
        assert r2.record.bins["v"] == 2

        await _cleanup(session, k)

    async def test_touch_nonexistent_reports_not_found(self, session, ds):
        """Touch on a non-existent key reports the miss as a row, like every write."""
        k = ds.id("ttl_touch_miss")
        await _cleanup(session, k)

        rs = await session.touch(k).execute()
        rr = await rs.first()
        assert rr is not None and not rr.as_bool()
        assert rr.result_code == ResultCode.KEY_NOT_FOUND_ERROR

    async def test_touch_existing_succeeds(self, session, ds):
        """Touch on an existing key succeeds (record still there)."""
        k = ds.id("ttl_touch_ok")
        await _cleanup(session, k)
        await session.upsert(k).put({"v": 1}).execute()

        rs = await session.touch(k).execute()
        rr = await rs.first()
        assert rr is not None
        assert rr.result_code == ResultCode.OK

        rr2 = await (await session.query(k).execute()).first_or_raise()
        assert rr2.record.bins["v"] == 1

        await _cleanup(session, k)

class TestBinNameTooLongDiagnostic:
    """An over-long bin name is refused without naming the bin."""

    async def test_names_the_offending_bin(self, session, ds):
        with pytest.raises(AerospikeError) as excinfo:
            await session.upsert(ds.id("binname-1")).put(
                {"ok": 1, "b" * 20: 2, "fine": 3}
            ).execute()

        err = excinfo.value
        # The name is caught before sending, so the server's own bin-name
        # code never arrives.
        assert isinstance(err, InvalidArgumentError)
        assert err.result_code == ResultCode.PARAMETER_ERROR
        # The whole point: the caller learns which bin, not just that one is bad.
        assert repr("b" * 20) in err.hint
        assert "'ok'" not in err.hint
        assert err.hint in str(err)

    async def test_legal_bin_name_at_the_limit_is_accepted(self, session, ds):
        # Guards the boundary the diagnostic reports: 15 is legal.
        await session.upsert(ds.id("binname-2")).put({"a" * 15: 1}).execute()
        await _cleanup(session, ds.id("binname-2"))


class TestWindowSlotTypes:
    """Per-key slots from ``get_many`` / ``put_many`` carry SDK exception types.

    The contract is the one the guide states for every path: an error is an
    ``AerospikeError`` subclass whether it is raised or handed back in a slot.
    """

    async def test_get_many_missing_key_slot_is_record_not_found(self, session, ds):
        present = ds.id("window_slot_present")
        missing = ds.id("window_slot_missing")
        await _cleanup(session, present, missing)
        await session.upsert(present).put({"v": 1}).execute()

        slots = await session.get_many([present, missing])

        assert slots[0].bins == {"v": 1}
        assert isinstance(slots[1], RecordNotFoundError)
        assert isinstance(slots[1], AerospikeError)
        assert slots[1].result_code == ResultCode.KEY_NOT_FOUND_ERROR
        await _cleanup(session, present)

    async def test_put_many_oversized_slot_is_record_too_big(self, session, ds):
        ok = ds.id("window_slot_ok")
        too_big = ds.id("window_slot_too_big")
        await _cleanup(session, ok, too_big)

        outcomes = await session.put_many([ok], {"v": 1})
        assert outcomes == [None]

        # Well past any configured write-block-size, so the server rejects it.
        outcomes = await session.put_many([too_big], {"blob": b"x" * (16 * 1024 * 1024)})

        assert isinstance(outcomes[0], RecordTooBigError)
        assert isinstance(outcomes[0], AerospikeError)
        assert outcomes[0].result_code == ResultCode.RECORD_TOO_BIG
        await _cleanup(session, ok)


class TestQueryStreamRejection:
    """A query the server rejects after the stream opens raises an SDK error.

    A records-per-second limit on a short query is accepted when the query is
    sent and rejected once the server starts the job, so the failure arrives
    while the caller iterates.
    """

    @pytest.mark.parametrize("chunk_size", [None, 10], ids=["plain", "chunked"])
    async def test_rejection_raises_aerospike_error(self, session, ds, chunk_size):
        key = ds.id("stream_rejection")
        await session.upsert(key).put({"v": 1}).execute()
        builder = (
            session.query(ds)
            .records_per_second(100)
            .with_hint(QueryHint(query_duration=QueryDuration.SHORT))
        )
        if chunk_size is not None:
            builder = builder.chunk_size(chunk_size)
        stream = await builder.execute()

        with pytest.raises(AerospikeError) as excinfo:
            async for _ in stream:
                pass

        assert excinfo.value.result_code == ResultCode.PARAMETER_ERROR
        stream.close()
        await _cleanup(session, key)
