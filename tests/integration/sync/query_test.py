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

"""Tests for SyncClient Query operations."""

import time

import pytest
from aerospike_sdk import DataSet, ErrorStrategy, Exp
from aerospike_sdk.exceptions import RecordNotFoundError
from tests.integration.namespace import general_namespace
from aerospike_sdk.record_result import RecordResult

QUERY_DS = DataSet.of(general_namespace(), "query_test")


@pytest.fixture(scope="module")
def shared_cluster(aerospike_host, make_cluster_definition):
    """Module-scoped connection: the auth handshake (~1s/node on the SC leg) is
    paid once per file. Per-test data freshness stays in the seeding fixtures,
    which re-seed on every test against this shared cluster."""
    with make_cluster_definition(aerospike_host, sync=True).connect() as c:
        yield c


@pytest.fixture
def cluster(shared_cluster, enterprise):
    """Setup sync SDK cluster and test data for query tests."""
    cluster = shared_cluster
    session = cluster.create_session()
    ds = QUERY_DS
    session.truncate(ds)

    for i in range(10):
        session.upsert(ds.id(i)).put({"id": i, "age": 20 + i, "name": f"User{i}"}).execute()

    time.sleep(0.25 if not enterprise else 0.01)
    yield cluster


@pytest.fixture
def session(cluster):
    return cluster.create_session()

def test_query_basic(session):
    """Test basic query operation without filters."""
    stream = session.query(QUERY_DS).execute()
    count = 0
    for result in stream:
        record = result.record
        assert record is not None
        assert "id" in record.bins
        count += 1
        if count >= 5:  # Limit to first 5 for speed
            break

def test_query_with_dataset(session):
    """Test query using DataSet."""
    users = QUERY_DS
    stream = session.query(users).execute()
    count = 0
    for result in stream:
        record = result.record
        assert record is not None
        assert "id" in record.bins
        count += 1
        if count >= 5:
            break

def test_query_with_single_key(session):
    """Test query using a single Key."""
    users = QUERY_DS
    result = session.query(users.id(5)).execute().first_or_raise()
    assert result.is_ok
    assert result.record.bins == {"id": 5, "age": 25, "name": "User5"}

def test_query_with_multiple_keys(session):
    """Test query using multiple Keys."""
    users = QUERY_DS
    results = session.query(users.ids(6, 7)).execute().collect()
    assert all(r.is_ok for r in results)
    by_idx = {r.index: r for r in results}
    assert set(by_idx) == {0, 1}
    assert by_idx[0].record.bins["id"] == 6
    assert by_idx[1].record.bins["id"] == 7

def test_query_with_bins(session):
    """Test query with specific bin selection."""
    stream = session.query(QUERY_DS).bins(["name", "age"]).execute()
    count = 0
    for result in stream:
        record = result.record
        assert record is not None
        # Verify that at least one of the requested bins is present
        assert "name" in record.bins or "age" in record.bins
        count += 1
        if count >= 3:
            break

    stream.close()
    assert count > 0

def test_query_with_filter_expression(session):
    """Test query with Exp (FilterExpression) for server-side filtering."""
    # Create a filter expression for age >= 25
    filter_exp = Exp.ge(Exp.int_bin("age"), Exp.int_val(25))

    stream = (
        session.query(QUERY_DS)
        .where(filter_exp)
        .execute()
    )
    count = 0
    for result in stream:
        record = result.record
        assert record is not None
        assert "age" in record.bins
        assert record.bins["age"] >= 25
        count += 1
        if count >= 5:
            break

    stream.close()
    assert count > 0


class TestSyncStreamAcrossBuilders:
    """Sync `stream()` mirrors the async contract across the
    query-path builders. Also guards the mixed-chain fix: the sync
    ``query(reads).write(...)`` transition must finalize the pending read
    spec before overwriting op_type/keys — otherwise the reads are dropped
    (the bug this covers), on both buffered ``execute()`` and lazy
    ``stream()``."""

    def test_batch_read_stream_matches_execute(self, cluster):
        """Multi-key read: stream yields the same rows (by index)
        as buffered execute()."""
        session = cluster.create_session()
        ds = QUERY_DS
        keys = ds.ids(0, 1, 2)

        lazy = session.query(keys).stream().collect()
        eager = session.query(keys).execute().collect()
        assert {r.index for r in lazy} == {r.index for r in eager} == {0, 1, 2}
        assert all(r.is_ok for r in lazy)

    def test_mixed_write_chain_stream_and_buffered(self, cluster):
        """A query→write→delete chain yields one row per op on both the
        buffered and streaming paths, and the chained reads are NOT dropped —
        they come back carrying their record data. This is the regression
        guard for the sync ``_start_write_verb`` finalize-first fix: before
        it, the read spec (indices 0, 1) was silently overwritten by the
        upsert."""
        session = cluster.create_session()
        ds = DataSet.of(general_namespace(), "sestream_qmix")
        keys = [ds.id(i) for i in range(4)]
        try:
            for i, k in enumerate(keys):
                session.upsert(k).put({"v": i}).execute()

            # Buffered and streaming terminals must yield identical rows.
            for terminal in ("execute", "stream"):
                # Re-seed the delete target each round.
                session.upsert(keys[3]).put({"v": 3}).execute()
                chain = (
                    session.query(ds.ids(0, 1))
                    .upsert(keys[2]).bin("status").set_to("active")
                    .delete(keys[3])
                )
                results = getattr(chain, terminal)().collect()
                assert {r.index for r in results} == {0, 1, 2, 3}, terminal
                assert all(r.is_ok for r in results), terminal
                # The two chained reads survive with their seeded bin data.
                by_idx = {r.index: r for r in results}
                assert by_idx[0].record.bins["v"] == 0, terminal
                assert by_idx[1].record.bins["v"] == 1, terminal
        finally:
            for k in keys:
                try:
                    session.delete(k).execute()
                except Exception:
                    pass

    def test_single_key_write_segment_stream(self, cluster):
        """A single-key write segment exposes stream (one record)."""
        session = cluster.create_session()
        ds = DataSet.of(general_namespace(), "sestream_qsingle")
        k = ds.id(0)
        try:
            results = session.upsert(k).put({"v": 1}).stream().collect()
            assert len(results) == 1
            assert results[0].is_ok
        finally:
            try:
                session.delete(k).execute()
            except Exception:
                pass


class TestSyncSingleKeyIndex:
    """A one-key request reports input position 0 on every sync path."""

    def test_however_the_key_is_passed(self, cluster):
        """A one-key request reports input position 0 however the key is
        passed, so matching rows by index works at any batch size."""
        session = cluster.create_session()
        ds = DataSet.of(general_namespace(), "sestream_qindex")
        k, missing = ds.id(0), ds.id(1)
        try:
            session.delete(missing).execute()
            written = session.upsert(k).put({"v": 1}).execute().collect()
            assert [r.index for r in written] == [0]

            bare = session.query(k).execute().collect()
            assert [(r.is_ok, r.index) for r in bare] == [(True, 0)]

            listed = session.query([k]).include_missing_keys().execute().collect()
            assert [(r.is_ok, r.index) for r in listed] == [(True, 0)]

            absent = session.query([missing]).include_missing_keys().execute().collect()
            assert [(r.is_ok, r.index) for r in absent] == [(False, 0)]
        finally:
            try:
                session.delete(k).execute()
            except Exception:
                pass

    def test_with_an_error_strategy_or_a_bin_read(self, cluster):
        """Shapes the single-key bypasses decline still report position 0:
        an error strategy routes a write through the general dispatcher, a
        bin read runs as an operate, and opting out of a transaction makes
        the read build its own policy."""
        session = cluster.create_session()
        ds = DataSet.of(general_namespace(), "sestream_qindex_dispatch")
        k = ds.id(0)
        try:
            written = (
                session.upsert(k).put({"v": 1})
                .execute(on_error=ErrorStrategy.IN_STREAM).collect()
            )
            assert [(r.is_ok, r.index) for r in written] == [(True, 0)]

            projected = session.query([k]).bin("v").get().execute().collect()
            assert [(r.is_ok, r.index) for r in projected] == [(True, 0)]

            opted_out = session.query([k]).with_txn(None).execute().collect()
            assert [(r.is_ok, r.index) for r in opted_out] == [(True, 0)]
        finally:
            try:
                session.delete(k).execute()
            except Exception:
                pass


class TestSyncPopVsFirst:
    """`pop()` keeps the stream open; `first()` closes it — plus ``_or_raise``."""

    def test_pop_keeps_stream_open(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        stream = session.query(ds.ids(0, 1, 2)).stream()
        head = stream.pop()
        assert head is not None
        rest = stream.collect()
        assert {head.index} | {r.index for r in rest} == {0, 1, 2}

    def test_first_closes_stream(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        stream = session.query(ds.ids(0, 1, 2)).stream()
        head = stream.first()
        assert head is not None
        assert stream.collect() == []

    def test_pop_or_raise_and_first_or_raise(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS

        open_stream = session.query(ds.ids(0, 1)).stream()
        assert open_stream.pop_or_raise().is_ok
        assert len(open_stream.collect()) == 1

        closed_stream = session.query(ds.ids(0, 1)).stream()
        assert closed_stream.first_or_raise().is_ok
        assert closed_stream.collect() == []


class TestSyncStreamClose:
    """Sync sibling of the async close/context-manager suite: early abandon,
    idempotent close, close-on-exception via ``with``, plus re-iterate and
    client-usable-after-close."""

    def test_close_mid_stream_stops_iteration(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        keys = ds.ids(*range(10))

        stream = session.query(keys).stream()
        seen = 0
        for _ in stream:
            seen += 1
            if seen == 1:
                stream.close()
                break

        remaining = sum(1 for _ in stream)
        assert remaining == 0

    def test_close_is_idempotent(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        stream = session.query(ds.ids(0, 1, 2)).stream()
        stream.close()
        stream.close()
        stream.close()
        assert stream.collect() == []

    def test_reiterate_after_close_yields_nothing(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        stream = session.query(ds.ids(0, 1, 2, 3)).stream()
        stream.close()
        assert list(stream) == []
        assert list(stream) == []

    def test_client_usable_after_early_close(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        stream = session.query(ds.ids(*range(10))).stream()
        for _ in stream:
            stream.close()
            break
        rec = session.query(ds.id(0)).execute().first_or_raise()
        assert rec.record.bins["id"] == 0

    def test_with_closes_on_normal_exit(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        seen = []
        with session.query(ds.ids(0, 1, 2)).stream() as stream:
            for r in stream:
                seen.append(r.index)
        assert set(seen) == {0, 1, 2}
        assert stream.collect() == []

    def test_with_closes_on_early_break(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        with session.query(ds.ids(*range(10))).stream() as stream:
            for _ in stream:
                break
        assert stream.collect() == []
        rec = session.query(ds.id(1)).execute().first_or_raise()
        assert rec.record.bins["id"] == 1

    def test_with_closes_on_exception(self, cluster):
        session = cluster.create_session()
        ds = QUERY_DS
        stream_ref = {}
        with pytest.raises(RuntimeError, match="boom"):
            with session.query(ds.ids(*range(10))).stream() as stream:
                stream_ref["s"] = stream
                for _ in stream:
                    raise RuntimeError("boom")
        assert stream_ref["s"].collect() == []
        rec = session.query(ds.id(2)).execute().first_or_raise()
        assert rec.record.bins["id"] == 2


def test_query_with_filter_expression_and(session):
    """Test query with Exp (FilterExpression) using AND for multiple conditions."""
    # Create filter expression: age >= 25 AND age <= 27
    filter_exp = Exp.and_(
        [Exp.ge(Exp.int_bin("age"), Exp.int_val(25)), Exp.le(Exp.int_bin("age"), Exp.int_val(27))]
    )

    stream = (
        session.query(QUERY_DS)
        .where(filter_exp)
        .execute()
    )
    count = 0
    for result in stream:
        record = result.record
        assert record is not None
        assert "age" in record.bins
        assert 25 <= record.bins["age"] <= 27
        count += 1
        if count >= 5:
            break

    stream.close()
    assert count > 0


class TestSingleRecordTerminals:
    """Sync twin: ``first`` / ``first_or_raise`` on the builder."""

    def test_first_or_raise_matches_the_stream_form(self, session):
        ds = QUERY_DS
        via_stream = session.query(ds.id(0)).execute().first_or_raise().record_or_raise()
        via_builder = session.query(ds.id(0)).first_or_raise().record_or_raise()
        assert via_builder.bins == via_stream.bins

    def test_write_segment_first_terminals(self, session):
        key = QUERY_DS.id("sync_write_segment_first")
        session.delete(key).execute()
        assert session.exists(key).first().as_bool() is False
        assert session.upsert(key).put({"n": 1}).first_or_raise().is_ok
        assert session.exists(key).first().as_bool() is True
        assert session.delete(key).first().as_bool() is True

    def test_first_returns_none_when_nothing_matches(self, session):
        ds = QUERY_DS
        assert session.query(ds.id("no_such_key_xyz")).first() is None

    def test_first_or_raise_raises_when_nothing_matches(self, session):
        ds = QUERY_DS
        with pytest.raises(RecordNotFoundError):
            session.query(ds.id("no_such_key_xyz")).first_or_raise()

    def test_result_envelope_is_preserved(self, session):
        ds = QUERY_DS
        result = session.query(ds.id(0)).first()
        assert isinstance(result, RecordResult)
        assert result.is_ok and result.record is not None

    def test_stream_is_closed_by_the_terminal(self, session):
        """Observed on the stream, and on a multi-key query.

        A single-key stream closes itself once exhausted, so it cannot tell a
        closing terminal from a non-closing one; only an unconsumed remainder
        can.
        """
        ds = QUERY_DS
        builder = session.query(ds.ids(0, 1, 2))
        opened = []
        real_execute = builder.execute

        def spy(*args, **kwargs):
            stream = real_execute(*args, **kwargs)
            opened.append(stream)
            return stream

        builder.execute = spy
        assert builder.first().is_ok
        assert len(opened) == 1
        assert opened[0]._closed, (
            "first() left its stream open, with rows still unconsumed"
        )
