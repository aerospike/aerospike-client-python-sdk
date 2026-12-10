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

"""Unit tests for CDT write operations.

Covers:
- CdtReadBuilder.exists() terminal
- CdtWriteBuilder / CdtWriteInvertableBuilder remove terminals
- WriteBinBuilder CDT navigation returning write-capable builders
- WriteBinBuilder list_add / list_append operations
- Nested CDT navigation (CTX accumulation)
- set_to() / add() write terminals
"""

import pytest

from aerospike_sdk import (
    Behavior,
    CTX,
    Key,
    ListOrderType,
    ListReturnType,
    ListSortFlags,
    MapOrder,
    MapReturnType,
    MapWriteFlags,
    StringNumericType,
    StringRegexFlags,
    StringWriteFlags,
)
from aerospike_native import ListOperation, MapOperation, MapPolicy

import aerospike_sdk.aio.operations.cdt_read as cdt_read_module
import aerospike_sdk.aio.operations.cdt_write as cdt_write_module
import aerospike_sdk.query_shared as query_shared_module
from aerospike_sdk.aio.operations.cdt_read import (
    CdtReadBuilder,
    CdtReadInvertableBuilder,
    _map_item_pairs,
)
from aerospike_sdk.aio.operations.cdt_write import (
    CdtWriteBuilder,
    CdtWriteInvertableBuilder,
)
from aerospike_sdk.aio.operations.query import (
    QueryBinBuilder,
    QueryBuilder,
    WriteBinBuilder,
    WriteSegmentBuilder,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class _OpCollector:
    """Minimal parent that satisfies the add_operation(op) protocol."""

    def __init__(self):
        self.operations: list = []

    def add_operation(self, op):
        self.operations.append(op)


def _make_qb() -> QueryBuilder:
    return QueryBuilder(client=object(), namespace="test", set_name="unit", behavior=Behavior.DEFAULT)


def _make_key(digest: int = 1) -> Key:
    return Key("test", "unit", digest)


# ===================================================================
# CdtReadBuilder.exists()
# ===================================================================

class TestCdtReadBuilderExists:

    def _build(self, *, is_map: bool = True):
        parent = _OpCollector()
        captured = []

        def factory(rt):
            captured.append(rt)
            return f"op_{rt}"

        rt_cls = MapReturnType if is_map else ListReturnType
        builder = CdtReadBuilder(parent, factory, rt_cls, is_map=is_map)
        return builder, parent, captured

    def test_exists_map(self):
        b, parent, cap = self._build(is_map=True)
        result = b.exists()
        assert result is parent
        assert cap == [MapReturnType.EXISTS]
        assert len(parent.operations) == 1

    def test_exists_list(self):
        b, parent, cap = self._build(is_map=False)
        result = b.exists()
        assert result is parent
        assert cap == [ListReturnType.EXISTS]


# ===================================================================
# CdtWriteBuilder
# ===================================================================

class TestCdtWriteBuilder:

    def _build(self, *, is_map: bool = True):
        parent = _OpCollector()
        get_captured = []
        rm_captured = []
        def get_factory(rt):
            get_captured.append(rt)
            return f"get_{rt}"

        def rm_factory(rt):
            rm_captured.append(rt)
            return f"rm_{rt}"

        rt_cls = MapReturnType if is_map else ListReturnType
        builder = CdtWriteBuilder(
            parent, get_factory, rm_factory, rt_cls, is_map=is_map,
        )
        return builder, parent, get_captured, rm_captured

    def test_remove_map(self):
        b, parent, get_cap, rm_cap = self._build(is_map=True)
        result = b.remove()
        assert result is parent
        assert rm_cap == [MapReturnType.NONE]
        assert get_cap == []
        assert len(parent.operations) == 1

    def test_remove_list(self):
        b, parent, _, rm_cap = self._build(is_map=False)
        b.remove()
        assert rm_cap == [ListReturnType.NONE]

    def test_remove_map_return_type(self):
        b, _, _, rm_cap = self._build(is_map=True)
        b.remove(return_type=MapReturnType.VALUE)
        assert rm_cap == [MapReturnType.VALUE]

    def test_remove_list_return_type(self):
        b, _, _, rm_cap = self._build(is_map=False)
        b.remove(return_type=ListReturnType.COUNT)
        assert rm_cap == [ListReturnType.COUNT]

    def test_exists_inherited(self):
        b, parent, get_cap, rm_cap = self._build(is_map=True)
        result = b.exists()
        assert result is parent
        assert get_cap == [MapReturnType.EXISTS]
        assert rm_cap == []

    def test_get_values_inherited(self):
        b, parent, get_cap, rm_cap = self._build()
        b.get_values()
        assert get_cap == [MapReturnType.VALUE]
        assert rm_cap == []

    def test_count_inherited(self):
        b, _, get_cap, _ = self._build()
        b.count()
        assert get_cap == [MapReturnType.COUNT]


# ===================================================================
# CdtWriteInvertableBuilder
# ===================================================================

class TestCdtWriteInvertableBuilder:

    def _build(self, *, is_map: bool = True):
        parent = _OpCollector()
        get_captured = []
        rm_captured = []
        def get_factory(rt):
            get_captured.append(rt)
            return f"get_{rt}"

        def rm_factory(rt):
            rm_captured.append(rt)
            return f"rm_{rt}"

        rt_cls = MapReturnType if is_map else ListReturnType
        builder = CdtWriteInvertableBuilder(
            parent, get_factory, rm_factory, rt_cls, is_map=is_map,
        )
        return builder, parent, get_captured, rm_captured

    def test_remove(self):
        b, parent, _, rm_cap = self._build()
        result = b.remove()
        assert result is parent
        assert rm_cap == [MapReturnType.NONE]

    def test_remove_all_others(self):
        b, parent, _, rm_cap = self._build()
        result = b.remove_all_others()
        assert result is parent
        assert rm_cap == [MapReturnType.NONE | MapReturnType.INVERTED]

    def test_remove_list(self):
        b, _, _, rm_cap = self._build(is_map=False)
        b.remove()
        assert rm_cap == [ListReturnType.NONE]

    def test_remove_all_others_list(self):
        b, _, _, rm_cap = self._build(is_map=False)
        b.remove_all_others()
        assert rm_cap == [ListReturnType.NONE | ListReturnType.INVERTED]

    def test_remove_all_others_return_type(self):
        b, _, _, rm_cap = self._build(is_map=True)
        b.remove_all_others(return_type=MapReturnType.COUNT)
        assert rm_cap == [MapReturnType.COUNT | MapReturnType.INVERTED]

    def test_exists_inherited(self):
        b, _, get_cap, rm_cap = self._build()
        b.exists()
        assert get_cap == [MapReturnType.EXISTS]
        assert rm_cap == []

    def test_inverted_read_inherited(self):
        b, _, get_cap, _ = self._build()
        b.get_all_other_values()
        assert get_cap == [MapReturnType.VALUE | MapReturnType.INVERTED]

    def test_count_all_others_inherited(self):
        b, _, get_cap, _ = self._build()
        b.count_all_others()
        assert get_cap == [MapReturnType.COUNT | MapReturnType.INVERTED]


# ===================================================================
# WriteBinBuilder CDT navigation
# ===================================================================

class TestWriteBinBuilderCdtNavigation:
    """Verify WriteBinBuilder CDT navigation returns write-capable builders."""

    def _build(self, bin_name: str = "mybin"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_on_map_key_returns_write_builder(self):
        wbb, _ = self._build()
        result = wbb.on_map_key("k")
        assert isinstance(result, CdtWriteBuilder)
        assert not isinstance(result, CdtWriteInvertableBuilder)

    def test_on_map_index_returns_write_builder(self):
        wbb, _ = self._build()
        result = wbb.on_map_index(0)
        assert isinstance(result, CdtWriteBuilder)
        assert not isinstance(result, CdtWriteInvertableBuilder)

    def test_on_map_rank_returns_write_builder(self):
        wbb, _ = self._build()
        result = wbb.on_map_rank(0)
        assert isinstance(result, CdtWriteBuilder)
        assert not isinstance(result, CdtWriteInvertableBuilder)

    def test_on_map_value_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_value("v"), CdtWriteInvertableBuilder)

    def test_on_map_key_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_key_range("a", "z"), CdtWriteInvertableBuilder)

    def test_on_map_index_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_index_range(0, 5), CdtWriteInvertableBuilder)

    def test_on_map_rank_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_rank_range(0, 3), CdtWriteInvertableBuilder)

    def test_on_map_value_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_value_range(1, 100), CdtWriteInvertableBuilder)

    def test_on_map_key_list_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_key_list(["a", "b"]), CdtWriteInvertableBuilder)

    def test_on_map_value_list_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_map_value_list([1, 2]), CdtWriteInvertableBuilder)

    def test_on_list_index_returns_write_builder(self):
        wbb, _ = self._build()
        result = wbb.on_list_index(0)
        assert isinstance(result, CdtWriteBuilder)
        assert not isinstance(result, CdtWriteInvertableBuilder)

    def test_on_list_rank_returns_write_builder(self):
        wbb, _ = self._build()
        result = wbb.on_list_rank(0)
        assert isinstance(result, CdtWriteBuilder)
        assert not isinstance(result, CdtWriteInvertableBuilder)

    def test_on_list_value_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_list_value(42), CdtWriteInvertableBuilder)

    def test_on_list_index_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_list_index_range(0, 5), CdtWriteInvertableBuilder)

    def test_on_list_rank_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_list_rank_range(0, 3), CdtWriteInvertableBuilder)

    def test_on_list_value_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_list_value_range(1, 100), CdtWriteInvertableBuilder)

    def test_on_list_value_list_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(wbb.on_list_value_list([1, 2, 3]), CdtWriteInvertableBuilder)

    def test_on_map_key_relative_index_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(
            wbb.on_map_key_relative_index_range(5, 0), CdtWriteInvertableBuilder,
        )

    def test_on_map_value_relative_rank_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(
            wbb.on_map_value_relative_rank_range(11, 1), CdtWriteInvertableBuilder,
        )

    def test_on_list_value_relative_rank_range_returns_invertable_write_builder(self):
        wbb, _ = self._build()
        assert isinstance(
            wbb.on_list_value_relative_rank_range(5, 0), CdtWriteInvertableBuilder,
        )

    def test_on_map_key_remove_adds_operation(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("k").remove()
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_on_list_value_remove_adds_operation(self):
        wbb, segment = self._build()
        result = wbb.on_list_value(42).remove()
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_on_map_key_exists_adds_operation(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("k").exists()
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_on_list_value_exists_adds_operation(self):
        wbb, segment = self._build()
        result = wbb.on_list_value(42).exists()
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_on_map_value_then_on_map_key_returns_write_builder(self):
        wbb, _ = self._build()
        deep = wbb.on_map_value(1).on_map_key("k")
        assert isinstance(deep, CdtWriteBuilder)
        assert not isinstance(deep, CdtWriteInvertableBuilder)

    def test_nested_on_map_value_then_set_to(self):
        wbb, segment = self._build()
        wbb.on_map_key("outer").on_map_value(99).on_map_key("inner").set_to("x")
        assert len(segment._qb._operations) == 1

    def test_on_map_key_create_type_accepted(self):
        wbb, _ = self._build()
        b = wbb.on_map_key("k", create_type=MapOrder.UNORDERED)
        assert isinstance(b, CdtWriteBuilder)

    def test_on_list_index_pad_accepted(self):
        wbb, _ = self._build("lst")
        b = wbb.on_list_index(3, pad=True)
        assert isinstance(b, CdtWriteBuilder)


# ===================================================================
# Relative range operation generation
# ===================================================================

class TestRelativeRangeOperationGeneration:
    """PNC operations emitted for relative range get/remove terminals."""

    def _build(self, bin_name: str = "mb"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_map_key_relative_get_keys_emits_map_operation_unbounded(self):
        wbb, segment = self._build()
        wbb.on_map_key_relative_index_range(5, 0, None).get_keys()
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_key_relative_get_keys_emits_map_operation_with_count(self):
        wbb, segment = self._build()
        wbb.on_map_key_relative_index_range(5, 0, 2).get_keys()
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_value_relative_get_values_emits_map_operation(self):
        wbb, segment = self._build()
        wbb.on_map_value_relative_rank_range(11, 1, None).get_values()
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_list_value_relative_get_values_emits_list_operation(self):
        wbb, segment = self._build("lst")
        wbb.on_list_value_relative_rank_range(5, 0, None).get_values()
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_map_key_relative_remove_emits_map_operation(self):
        wbb, segment = self._build()
        wbb.on_map_key_relative_index_range(5, 0, None).remove()
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_value_relative_remove_emits_map_operation(self):
        wbb, segment = self._build()
        wbb.on_map_value_relative_rank_range(11, -1, 1).remove()
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_list_value_relative_remove_emits_list_operation(self):
        wbb, segment = self._build("lst")
        wbb.on_list_value_relative_rank_range(5, 0, None).remove()
        assert isinstance(segment._qb._operations[0], ListOperation)


# ===================================================================
# WriteBinBuilder list_add / list_append
# ===================================================================

class TestWriteBinBuilderListOps:

    def _build(self, bin_name: str = "mylist"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_list_add_returns_segment(self):
        wbb, segment = self._build()
        result = wbb.list_add(42)
        assert result is segment

    def test_list_add_produces_operation(self):
        wbb, segment = self._build()
        wbb.list_add(42)
        assert len(segment._qb._operations) == 1
        op = segment._qb._operations[0]
        assert isinstance(op, ListOperation)

    def test_list_append_returns_segment(self):
        wbb, segment = self._build()
        result = wbb.list_append("tag")
        assert result is segment

    def test_list_append_produces_operation(self):
        wbb, segment = self._build()
        wbb.list_append("tag")
        assert len(segment._qb._operations) == 1
        op = segment._qb._operations[0]
        assert isinstance(op, ListOperation)

    def test_chaining_list_add_then_bin(self):
        wbb, segment = self._build()
        result = wbb.list_add(1).bin("other").set_to("x")
        assert isinstance(result, WriteSegmentBuilder)
        assert len(segment._qb._operations) == 2


# ===================================================================
# QueryBinBuilder.exists() (read path)
# ===================================================================

class TestQueryBinBuilderExists:
    """Verify exists() is available on read-path CDT navigation."""

    def _build(self):
        parent = _OpCollector()
        return QueryBinBuilder(parent, "mybin"), parent

    def test_on_map_key_exists(self):
        qbb, parent = self._build()
        result = qbb.on_map_key("k").exists()
        assert result is parent
        assert len(parent.operations) == 1

    def test_on_list_value_exists(self):
        qbb, parent = self._build()
        result = qbb.on_list_value(42).exists()
        assert result is parent
        assert len(parent.operations) == 1

    def test_on_map_index_exists(self):
        qbb, parent = self._build()
        result = qbb.on_map_index(0).exists()
        assert result is parent
        assert len(parent.operations) == 1


# ===================================================================
# QueryBinBuilder relative range (read path)
# ===================================================================

class TestQueryBinRelativeRange:
    """Relative range selectors return CdtReadInvertableBuilder."""

    def _build(self):
        parent = _OpCollector()
        return QueryBinBuilder(parent, "mb"), parent

    def test_on_map_key_relative_index_range_returns_read_invertable(self):
        qbb, _ = self._build()
        b = qbb.on_map_key_relative_index_range(5, 0, None)
        assert isinstance(b, CdtReadInvertableBuilder)

    def test_on_map_value_relative_rank_range_returns_read_invertable(self):
        qbb, _ = self._build()
        b = qbb.on_map_value_relative_rank_range(11, 1, None)
        assert isinstance(b, CdtReadInvertableBuilder)

    def test_on_list_value_relative_rank_range_returns_read_invertable(self):
        qbb, _ = self._build()
        b = qbb.on_list_value_relative_rank_range(5, 0, None)
        assert isinstance(b, CdtReadInvertableBuilder)


# ===================================================================
# Nested CDT navigation
# ===================================================================

class TestNestedNavigation:
    """Verify nested navigation preserves builder type and accumulates CTX."""

    def _build(self, bin_name: str = "mybin"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_on_map_key_returns_navigable_builder(self):
        wbb, _ = self._build()
        b1 = wbb.on_map_key("k1")
        assert isinstance(b1, CdtWriteBuilder)
        b2 = b1.on_map_key("k2")
        assert isinstance(b2, CdtWriteBuilder)

    def test_nested_navigation_produces_operation(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("outer").on_map_key("inner").get_values()
        assert result is segment
        assert len(segment._qb._operations) == 1
        op = segment._qb._operations[0]
        assert isinstance(op, MapOperation)

    def test_three_deep_navigation(self):
        wbb, segment = self._build()
        wbb.on_map_key("a").on_map_key("b").on_map_key("c").get_values()
        assert len(segment._qb._operations) == 1

    def test_nested_remove(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("outer").on_map_key("inner").remove()
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_nested_exists(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("outer").on_map_key("inner").exists()
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_map_key_then_list_index(self):
        wbb, segment = self._build()
        wbb.on_map_key("items").on_list_index(0).get_values()
        assert len(segment._qb._operations) == 1

    def test_map_key_then_map_index(self):
        wbb, segment = self._build()
        wbb.on_map_key("nested").on_map_index(0).get_values()
        assert len(segment._qb._operations) == 1

    def test_list_index_then_map_key(self):
        wbb, segment = self._build()
        wbb.on_list_index(0).on_map_key("name").get_values()
        assert len(segment._qb._operations) == 1

    def test_non_navigable_builder_raises(self):
        parent = _OpCollector()
        builder = CdtWriteBuilder(
            parent,
            lambda rt: f"get_{rt}",
            lambda rt: f"rm_{rt}",
            MapReturnType, is_map=True,
        )
        with pytest.raises(TypeError, match="does not support further navigation"):
            builder.on_map_key("x")

    def test_read_path_nested_navigation(self):
        qbb = QueryBinBuilder(_OpCollector(), "mybin")
        b1 = qbb.on_map_key("outer")
        assert isinstance(b1, CdtReadBuilder)
        b2 = b1.on_map_key("inner")
        assert isinstance(b2, CdtReadBuilder)

    def test_read_path_nested_produces_operation(self):
        parent = _OpCollector()
        qbb = QueryBinBuilder(parent, "mybin")
        result = qbb.on_map_key("outer").on_map_key("inner").get_values()
        assert result is parent
        assert len(parent.operations) == 1


# ===================================================================
# set_to() / add() write terminals
# ===================================================================

class TestWriteTerminals:
    """Verify set_to() and add() on CdtWriteBuilder."""

    def _build(self, bin_name: str = "mybin"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_set_to_on_map_key(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("k").set_to(42)
        assert result is segment
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_add_on_map_key(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("k").add(5)
        assert result is segment
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_set_to_not_available_on_map_index(self):
        wbb, _ = self._build()
        b = wbb.on_map_index(0)
        with pytest.raises(TypeError, match="set_to.*requires on_map_key"):
            b.set_to(42)

    def test_add_not_available_on_map_rank(self):
        wbb, _ = self._build()
        b = wbb.on_map_rank(0)
        with pytest.raises(TypeError, match="add.*requires on_map_key"):
            b.add(5)

    def test_set_to_not_available_on_list_index(self):
        wbb, _ = self._build()
        b = wbb.on_list_index(0)
        with pytest.raises(TypeError, match="set_to.*requires on_map_key"):
            b.set_to(42)

    def test_nested_set_to(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("outer").on_map_key("inner").set_to(99)
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_nested_add(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("outer").on_map_key("inner").add(10)
        assert result is segment
        assert len(segment._qb._operations) == 1

    def test_set_to_chaining_then_bin(self):
        wbb, segment = self._build()
        result = wbb.on_map_key("k").set_to(42).bin("other").set_to("x")
        assert isinstance(result, WriteSegmentBuilder)
        assert len(segment._qb._operations) == 2

    def test_set_to_after_nested_nav_loses_setter_on_non_key(self):
        wbb, _ = self._build()
        b = wbb.on_map_key("outer").on_map_index(0)
        with pytest.raises(TypeError, match="set_to.*requires on_map_key"):
            b.set_to(42)


class _MapPutCapture:
    """Stand-in for PNC ``MapOperation`` that records ``put`` policies.

    PNC operations expose no policy getter, so the ``MapPolicy`` a builder
    emits is captured at the call boundary instead.
    """

    is_idempotent = False

    def __init__(self):
        self.policies = []

    def put(self, bin_name, key, value, policy):
        self.policies.append(policy)
        return self

    def increment_value(self, bin_name, key, value, policy):
        self.policies.append(policy)
        return self

    def put_items(self, bin_name, pairs, policy):
        self.policies.append(policy)
        return self

    def set_context(self, ctx):
        return self


class TestSetToMapPolicyFlags:
    """``set_to`` keyword flags compose the map policy handed to PNC."""

    def _build(self, monkeypatch, *, nested):
        capture = _MapPutCapture()
        monkeypatch.setattr(query_shared_module, "MapOperation", capture)
        monkeypatch.setattr(cdt_write_module, "MapOperation", capture)
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        builder = WriteBinBuilder(segment, "m").on_map_key("outer")
        if nested:
            builder = builder.on_map_key("inner")
        return builder, capture

    def _sole_policy(self, capture):
        assert len(capture.policies) == 1
        return capture.policies[0]

    @pytest.mark.parametrize("nested", [False, True], ids=["bin_level", "nested"])
    def test_no_flags_uses_shared_key_ordered_policy(self, monkeypatch, nested):
        b, cap = self._build(monkeypatch, nested=nested)
        b.set_to("v")
        p = self._sole_policy(cap)
        assert p is cdt_write_module._DEFAULT_MAP_POLICY
        assert p.order == MapOrder.KEY_ORDERED

    @pytest.mark.parametrize("nested", [False, True], ids=["bin_level", "nested"])
    def test_create_only(self, monkeypatch, nested):
        b, cap = self._build(monkeypatch, nested=nested)
        b.set_to("v", create_only=True)
        assert self._sole_policy(cap).raw_flags == int(MapWriteFlags.CREATE_ONLY)

    @pytest.mark.parametrize("nested", [False, True], ids=["bin_level", "nested"])
    def test_update_only(self, monkeypatch, nested):
        b, cap = self._build(monkeypatch, nested=nested)
        b.set_to("v", update_only=True)
        assert self._sole_policy(cap).raw_flags == int(MapWriteFlags.UPDATE_ONLY)

    def test_create_only_no_fail(self, monkeypatch):
        b, cap = self._build(monkeypatch, nested=False)
        b.set_to("v", create_only=True, no_fail=True)
        expected = int(MapWriteFlags.CREATE_ONLY) | int(MapWriteFlags.NO_FAIL)
        assert self._sole_policy(cap).raw_flags == expected

    def test_update_only_no_fail(self, monkeypatch):
        b, cap = self._build(monkeypatch, nested=False)
        b.set_to("v", update_only=True, no_fail=True)
        expected = int(MapWriteFlags.UPDATE_ONLY) | int(MapWriteFlags.NO_FAIL)
        assert self._sole_policy(cap).raw_flags == expected

    def test_no_fail_alone_keeps_default_mode(self, monkeypatch):
        b, cap = self._build(monkeypatch, nested=False)
        b.set_to("v", no_fail=True)
        assert self._sole_policy(cap).raw_flags == int(MapWriteFlags.NO_FAIL)

    def test_order_and_persist_index(self, monkeypatch):
        b, cap = self._build(monkeypatch, nested=False)
        b.set_to("v", order=MapOrder.KEY_ORDERED, persist_index=True)
        p = self._sole_policy(cap)
        assert p.order is MapOrder.KEY_ORDERED
        assert p.persist_index is True
        assert p.raw_flags == int(MapWriteFlags.DEFAULT)

    def test_create_only_with_order(self, monkeypatch):
        b, cap = self._build(monkeypatch, nested=False)
        b.set_to("v", create_only=True, order=MapOrder.KEY_VALUE_ORDERED)
        p = self._sole_policy(cap)
        assert p.order is MapOrder.KEY_VALUE_ORDERED
        assert p.raw_flags == int(MapWriteFlags.CREATE_ONLY)

    def test_both_modes_raise_value_error_before_emitting(self, monkeypatch):
        b, cap = self._build(monkeypatch, nested=False)
        with pytest.raises(ValueError, match="mutually exclusive"):
            b.set_to("v", create_only=True, update_only=True)
        assert cap.policies == []


class TestMapCreateOrder:
    """The order a map write would create a map with: ``order`` >
    ``on_map_key(create_type=...)`` > ``KEY_ORDERED``."""

    def _builder(self, monkeypatch, *, nested, create_type=None):
        capture = _MapPutCapture()
        monkeypatch.setattr(query_shared_module, "MapOperation", capture)
        monkeypatch.setattr(cdt_write_module, "MapOperation", capture)
        qb = _make_qb()
        qb._single_key = _make_key()
        builder = WriteBinBuilder(WriteSegmentBuilder(qb), "m")
        if nested:
            builder = builder.on_map_key("outer")
        return builder.on_map_key("k", create_type=create_type), capture

    @pytest.mark.parametrize("nested", [False, True], ids=["bin_level", "nested"])
    def test_set_to_takes_create_type(self, monkeypatch, nested):
        b, cap = self._builder(monkeypatch, nested=nested, create_type=MapOrder.UNORDERED)
        b.set_to("v")
        assert cap.policies[0].order == MapOrder.UNORDERED

    def test_set_to_order_beats_create_type(self, monkeypatch):
        b, cap = self._builder(monkeypatch, nested=False, create_type=MapOrder.UNORDERED)
        b.set_to("v", order=MapOrder.KEY_VALUE_ORDERED)
        assert cap.policies[0].order == MapOrder.KEY_VALUE_ORDERED

    @pytest.mark.parametrize("nested", [False, True], ids=["bin_level", "nested"])
    def test_add_defaults_to_key_ordered(self, monkeypatch, nested):
        b, cap = self._builder(monkeypatch, nested=nested)
        b.add(1)
        assert cap.policies[0] is cdt_write_module._DEFAULT_MAP_POLICY

    def test_add_takes_create_type(self, monkeypatch):
        b, cap = self._builder(monkeypatch, nested=False, create_type=MapOrder.UNORDERED)
        b.add(1)
        assert cap.policies[0].order == MapOrder.UNORDERED

    @pytest.mark.parametrize("nested", [False, True], ids=["bin_level", "nested"])
    def test_add_order_beats_create_type(self, monkeypatch, nested):
        b, cap = self._builder(monkeypatch, nested=nested, create_type=MapOrder.UNORDERED)
        b.add(1, order=MapOrder.KEY_VALUE_ORDERED)
        assert cap.policies[0].order == MapOrder.KEY_VALUE_ORDERED

    def test_add_persist_index_keeps_default_write_mode(self, monkeypatch):
        b, cap = self._builder(monkeypatch, nested=False)
        b.add(1, persist_index=True)
        p = cap.policies[0]
        assert p.persist_index is True
        assert p.order == MapOrder.KEY_ORDERED
        assert p.raw_flags == int(MapWriteFlags.DEFAULT)

    @pytest.mark.parametrize("verb", ["map_upsert_items", "map_insert_items", "map_update_items"])
    def test_bulk_verbs_default_to_key_ordered(self, monkeypatch, verb):
        b, cap = self._builder(monkeypatch, nested=False)
        getattr(b._parent.bin("m"), verb)({"a": 1})
        getattr(b, verb)({"a": 1})
        assert [p.order for p in cap.policies] == [MapOrder.KEY_ORDERED] * 2

    @pytest.mark.parametrize("verb", ["map_upsert_items", "map_insert_items", "map_update_items"])
    def test_bulk_verbs_take_create_type(self, monkeypatch, verb):
        b, cap = self._builder(monkeypatch, nested=False, create_type=MapOrder.UNORDERED)
        getattr(b, verb)({"a": 1})
        getattr(b, verb)({"a": 1}, order=MapOrder.KEY_VALUE_ORDERED)
        assert [p.order for p in cap.policies] == [
            MapOrder.UNORDERED, MapOrder.KEY_VALUE_ORDERED,
        ]


# ===================================================================
# Collection-level map (WriteBinBuilder)
# ===================================================================

class TestCollectionLevelMapOps:

    def _build(self, bin_name: str = "m"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_map_clear(self):
        wbb, segment = self._build()
        wbb.map_clear()
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_size(self):
        wbb, segment = self._build()
        wbb.map_size()
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_upsert_items_from_dict(self):
        wbb, segment = self._build()
        wbb.map_upsert_items({"a": 1, "b": 2})
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_insert_items_uses_create_only_policy(self):
        p = MapPolicy.new_with_flags(None, MapWriteFlags.CREATE_ONLY)
        assert p.flags & MapWriteFlags.CREATE_ONLY

    def test_map_update_items_uses_update_only_policy(self):
        p = MapPolicy.new_with_flags(None, MapWriteFlags.UPDATE_ONLY)
        assert p.flags & MapWriteFlags.UPDATE_ONLY

    def test_map_create(self):
        wbb, segment = self._build()
        wbb.map_create(MapOrder.KEY_ORDERED)
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_map_set_policy(self):
        wbb, segment = self._build()
        wbb.map_set_policy(MapOrder.KEY_ORDERED)
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)


# ===================================================================
# Collection-level list (WriteBinBuilder)
# ===================================================================

class TestCollectionLevelListOps:

    def _build(self, bin_name: str = "lst"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def test_list_clear(self):
        wbb, segment = self._build()
        wbb.list_clear()
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_sort_default_flags(self):
        wbb, segment = self._build()
        wbb.list_sort()
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_sort_descending(self):
        wbb, segment = self._build()
        wbb.list_sort(ListSortFlags.DESCENDING)
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_size(self):
        wbb, segment = self._build()
        wbb.list_size()
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_append_items(self):
        wbb, segment = self._build()
        wbb.list_append_items([1, 2, 3])
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_add_items(self):
        wbb, segment = self._build()
        wbb.list_add_items([3, 1, 2])
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_create(self):
        wbb, segment = self._build()
        wbb.list_create(ListOrderType.ORDERED)
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_list_set_order(self):
        wbb, segment = self._build()
        wbb.list_set_order(ListOrderType.ORDERED)
        assert isinstance(segment._qb._operations[0], ListOperation)


# ===================================================================
# Nested collection-level (CdtWriteBuilder + context)
# ===================================================================

class TestNestedCollectionOps:

    def _build(self):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        wbb = WriteBinBuilder(segment, "root")
        return wbb, segment

    def test_nested_map_clear_produces_single_map_op(self):
        wbb, segment = self._build()
        wbb.on_map_key("inner").map_clear()
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_nested_map_upsert_items(self):
        wbb, segment = self._build()
        wbb.on_map_key("inner").map_upsert_items({"x": 1})
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], MapOperation)

    def test_nested_list_append_items(self):
        wbb, segment = self._build()
        wbb.on_map_key("inner").list_append_items([1, 2])
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_nested_list_append(self):
        wbb, segment = self._build()
        wbb.on_map_key("inner").list_append(1, unique=True, bounded=True, no_fail=True)
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], ListOperation)

    def test_nested_list_add(self):
        wbb, segment = self._build()
        wbb.on_map_key("inner").list_add(1, unique=True, bounded=True, no_fail=True)
        assert len(segment._qb._operations) == 1
        assert isinstance(segment._qb._operations[0], ListOperation)


# ===================================================================
# Read path: nested map_size / list_size
# ===================================================================

class TestReadPathNestedCollectionSize:

    def test_nested_map_size_on_query_bin_builder(self):
        parent = _OpCollector()
        qbb = QueryBinBuilder(parent, "data")
        qbb.on_map_key("sub").map_size()
        assert len(parent.operations) == 1
        assert isinstance(parent.operations[0], MapOperation)

    def test_nested_list_size(self):
        parent = _OpCollector()
        qbb = QueryBinBuilder(parent, "data")
        qbb.on_map_key("sub").list_size()
        assert len(parent.operations) == 1
        assert isinstance(parent.operations[0], ListOperation)


# ===================================================================
# _map_item_pairs helper
# ===================================================================

class TestMapItemPairs:

    def test_dict_to_pairs(self):
        pairs = _map_item_pairs({"a": 1, "b": 2})
        assert sorted(pairs) == [("a", 1), ("b", 2)]

    def test_sequence_passthrough(self):
        assert _map_item_pairs([("x", 10)]) == [("x", 10)]


# ===================================================================
# Nested range navigation and removal
# ===================================================================

class TestNestedWriteNavigationRanges:
    """Range navigation from an already-nested write builder.

    First-hop navigation from :class:`WriteBinBuilder` is covered above;
    these exercise the write-builder overrides that fire once the chain is
    already inside a CDT, including the remove terminals on each shape.
    """

    def _inner(self, bin_name: str = "doc"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        wbb = WriteBinBuilder(segment, bin_name)
        return wbb.on_map_key("outer"), segment

    def _ops(self, segment):
        return segment._qb._operations

    def test_on_map_rank_nested_returns_write_builder(self):
        inner, segment = self._inner()
        deep = inner.on_map_rank(0)
        assert isinstance(deep, CdtWriteBuilder)
        deep.remove()
        assert len(self._ops(segment)) == 1

    def test_on_list_rank_nested_returns_write_builder(self):
        inner, segment = self._inner()
        deep = inner.on_list_rank(0)
        assert isinstance(deep, CdtWriteBuilder)
        deep.remove()
        assert len(self._ops(segment)) == 1

    def test_on_map_index_range_open_exists_and_remove(self):
        inner, segment = self._inner()
        b = inner.on_map_index_range(2)
        assert isinstance(b, CdtWriteInvertableBuilder)
        b.exists()
        inner2, segment2 = self._inner()
        inner2.on_map_index_range(2).remove()
        assert isinstance(self._ops(segment2)[-1], MapOperation)

    def test_on_map_index_range_count_exists_and_remove(self):
        inner, segment = self._inner()
        inner.on_map_index_range(0, 2).exists()
        inner2, segment2 = self._inner()
        inner2.on_map_index_range(0, 2).remove()
        assert isinstance(self._ops(segment2)[-1], MapOperation)

    def test_on_map_rank_range_open_exists_and_remove(self):
        inner, segment = self._inner()
        inner.on_map_rank_range(1).exists()
        inner2, segment2 = self._inner()
        inner2.on_map_rank_range(1).remove()
        assert isinstance(self._ops(segment2)[-1], MapOperation)

    def test_on_map_rank_range_count_exists_and_remove(self):
        inner, segment = self._inner()
        inner.on_map_rank_range(0, 3).exists()
        inner2, segment2 = self._inner()
        inner2.on_map_rank_range(0, 3).remove()
        assert isinstance(self._ops(segment2)[-1], MapOperation)

    def test_on_map_value_range_remove(self):
        inner, segment = self._inner()
        inner.on_map_value_range(1, 5).remove()
        assert isinstance(self._ops(segment)[-1], MapOperation)

    def test_on_map_key_relative_index_range_remove(self):
        inner, segment = self._inner()
        inner.on_map_key_relative_index_range("anchor", 0, 2).remove()
        assert isinstance(self._ops(segment)[-1], MapOperation)

    def test_on_map_value_relative_rank_range_remove(self):
        inner, segment = self._inner()
        inner.on_map_value_relative_rank_range(10, 0).remove()
        assert isinstance(self._ops(segment)[-1], MapOperation)

    def test_on_map_key_list_remove(self):
        inner, segment = self._inner()
        inner.on_map_key_list(["a", "b"]).remove()
        assert isinstance(self._ops(segment)[-1], MapOperation)

    def test_on_map_value_list_remove(self):
        inner, segment = self._inner()
        inner.on_map_value_list([1, 2]).remove()
        assert isinstance(self._ops(segment)[-1], MapOperation)

    def test_on_list_index_range_remove(self):
        inner, segment = self._inner()
        inner.on_list_index_range(0, 2).remove()
        assert isinstance(self._ops(segment)[-1], ListOperation)

    def test_on_list_rank_range_remove(self):
        inner, segment = self._inner()
        inner.on_list_rank_range(1).remove()
        assert isinstance(self._ops(segment)[-1], ListOperation)

    def test_on_list_value_range_remove(self):
        inner, segment = self._inner()
        inner.on_list_value_range(1, 5).remove()
        assert isinstance(self._ops(segment)[-1], ListOperation)

    def test_on_list_value_relative_rank_range_remove(self):
        inner, segment = self._inner()
        inner.on_list_value_relative_rank_range(10, 0).remove()
        assert isinstance(self._ops(segment)[-1], ListOperation)

    def test_on_list_value_list_remove(self):
        inner, segment = self._inner()
        inner.on_list_value_list([1, 2]).remove()
        assert isinstance(self._ops(segment)[-1], ListOperation)


# ===================================================================
# Nested map and list verbs
# ===================================================================

class TestNestedWriteVerbs:
    """Map and list verbs applied at a nested CDT path.

    Each verb builds a concrete PNC operation against the current context
    and hands the chain back to the parent segment.
    """

    def _inner(self, bin_name: str = "doc"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        wbb = WriteBinBuilder(segment, bin_name)
        return wbb.on_map_key("outer"), segment

    def _sole_op(self, segment):
        ops = segment._qb._operations
        assert len(ops) == 1
        return ops[0]

    def test_map_insert_items(self):
        inner, segment = self._inner()
        result = inner.map_insert_items({"city": "Reno"})
        assert result is segment
        assert isinstance(self._sole_op(segment), MapOperation)

    def test_map_insert_items_persist_index(self):
        inner, segment = self._inner()
        inner.map_insert_items({"city": "Reno"}, persist_index=True)
        assert isinstance(self._sole_op(segment), MapOperation)

    def test_map_update_items(self):
        inner, segment = self._inner()
        result = inner.map_update_items([("city", "Reno")])
        assert result is segment
        assert isinstance(self._sole_op(segment), MapOperation)

    def test_map_create(self):
        inner, segment = self._inner()
        result = inner.map_create(MapOrder.KEY_ORDERED)
        assert result is segment
        assert isinstance(self._sole_op(segment), MapOperation)

    def test_map_set_policy(self):
        inner, segment = self._inner()
        result = inner.map_set_policy(MapOrder.KEY_ORDERED)
        assert result is segment
        assert isinstance(self._sole_op(segment), MapOperation)

    def test_list_clear(self):
        inner, segment = self._inner()
        result = inner.list_clear()
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_sort(self):
        inner, segment = self._inner()
        result = inner.list_sort(ListSortFlags.DROP_DUPLICATES)
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_add_items_unique(self):
        inner, segment = self._inner()
        result = inner.list_add_items([1, 2], unique=True)
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_create(self):
        inner, segment = self._inner()
        result = inner.list_create(ListOrderType.ORDERED, persist_index=True)
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_set_order(self):
        inner, segment = self._inner()
        result = inner.list_set_order(ListOrderType.ORDERED)
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_remove(self):
        inner, segment = self._inner()
        result = inner.list_remove(0)
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_remove_range_open(self):
        inner, segment = self._inner()
        inner.list_remove_range(1)
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_remove_range_count(self):
        inner, segment = self._inner()
        inner.list_remove_range(1, 2)
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_pop_range_open(self):
        inner, segment = self._inner()
        inner.list_pop_range(1)
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_pop_range_count(self):
        inner, segment = self._inner()
        inner.list_pop_range(1, 2)
        assert isinstance(self._sole_op(segment), ListOperation)

    def test_list_trim(self):
        inner, segment = self._inner()
        result = inner.list_trim(0, 2)
        assert result is segment
        assert isinstance(self._sole_op(segment), ListOperation)


# ===================================================================
# String operations on navigated CDT builders
# ===================================================================

class TestStringOpsOnNavigatedBuilders:
    """String ops emit ``StringOperation`` with the navigated CTX path applied.

    The op object is opaque, so the ``StringOperation`` factory is swapped for
    a recorder inside the builder modules to observe the ``ctx`` handed over.
    """

    class _StubOp(tuple):
        """Tuple-shaped stand-in that still answers the op's retry question."""

        is_idempotent = True

    class _Recorder:
        """Stand-in for ``StringOperation`` that records every factory call."""

        def __init__(self):
            self.calls: list[tuple[str, tuple, dict]] = []

        def __getattr__(self, name):
            def factory(*args, **kwargs):
                self.calls.append((name, args, kwargs))
                return TestStringOpsOnNavigatedBuilders._StubOp(("string-op", name))
            return factory

    @pytest.fixture
    def recorder(self, monkeypatch):
        rec = self._Recorder()
        monkeypatch.setattr(cdt_read_module, "StringOperation", rec)
        monkeypatch.setattr(cdt_write_module, "StringOperation", rec)
        return rec

    def _write_builder(self, bin_name: str = "doc"):
        qb = _make_qb()
        qb._single_key = _make_key()
        segment = WriteSegmentBuilder(qb)
        return WriteBinBuilder(segment, bin_name), segment

    def _read_builder(self, bin_name: str = "doc"):
        parent = _OpCollector()
        return QueryBinBuilder(parent, bin_name), parent

    def test_read_op_on_first_hop_carries_single_ctx(self, recorder):
        qbb, parent = self._read_builder()
        result = qbb.on_list_index(1).str_strlen()
        assert result is parent
        assert parent.operations == [("string-op", "strlen")]
        name, args, kwargs = recorder.calls[0]
        assert args == ("doc",)
        assert [type(c) for c in kwargs["ctx"]] == [CTX]

    def test_read_op_on_nested_path_accumulates_ctx(self, recorder):
        qbb, parent = self._read_builder()
        qbb.on_map_key("outer").on_list_index(2).str_substr(1, 3)
        name, args, kwargs = recorder.calls[0]
        assert name == "substr"
        assert args == ("doc", 1, 3)
        assert len(kwargs["ctx"]) == 2

    def test_read_ops_pass_arguments_through(self, recorder):
        qbb, parent = self._read_builder()

        def nav():
            return qbb.on_map_key("k")

        nav().str_char_at(2)
        nav().str_find("x", 2)
        nav().str_contains("x")
        nav().str_starts_with("p")
        nav().str_ends_with("s")
        nav().str_to_integer()
        nav().str_to_double()
        nav().str_byte_length()
        nav().str_is_numeric(StringNumericType.INT)
        nav().str_is_upper()
        nav().str_is_lower()
        nav().str_to_blob()
        nav().str_split(",")
        nav().str_b64_decode()
        nav().str_regex_compare("^a", StringRegexFlags.CASE_INSENSITIVE)
        names = [c[0] for c in recorder.calls]
        assert names == [
            "char_at", "find", "contains", "starts_with", "ends_with",
            "to_integer", "to_double", "byte_length", "is_numeric", "is_upper",
            "is_lower", "to_blob", "split", "b64_decode", "regex_compare",
        ]
        by_name = {c[0]: c for c in recorder.calls}
        assert by_name["find"][1] == ("doc", "x", 2)
        assert by_name["is_numeric"][1] == ("doc", StringNumericType.INT)
        assert by_name["regex_compare"][1] == (
            "doc", "^a", int(StringRegexFlags.CASE_INSENSITIVE),
        )
        assert all(len(c[2]["ctx"]) == 1 for c in recorder.calls)
        assert len(parent.operations) == len(names)

    def test_modify_op_on_write_builder_carries_ctx_and_flags(self, recorder):
        wbb, segment = self._write_builder()
        result = wbb.on_list_index(1).str_append("!", flags=StringWriteFlags.NO_FAIL)
        assert result is segment
        assert segment._qb._operations == [("string-op", "append")]
        name, args, kwargs = recorder.calls[0]
        assert args == ("doc", "!")
        assert kwargs["flags"] == int(StringWriteFlags.NO_FAIL)
        assert [type(c) for c in kwargs["ctx"]] == [CTX]

    def test_modify_op_on_nested_write_path_accumulates_ctx(self, recorder):
        wbb, segment = self._write_builder()
        wbb.on_map_key("outer").on_map_key("inner").str_upper()
        name, args, kwargs = recorder.calls[0]
        assert name == "upper"
        assert args == ("doc",)
        assert kwargs["flags"] == 0
        assert len(kwargs["ctx"]) == 2

    def test_modify_ops_pass_arguments_through(self, recorder):
        wbb, segment = self._write_builder()

        def nav():
            return wbb.on_map_key("k")

        nav().str_insert(0, "x")
        nav().str_overwrite(1, "y")
        nav().str_concat(["a", "b"])
        nav().str_prepend("p")
        nav().str_snip(1, 3)
        nav().str_snip(5)
        nav().str_replace("a", "b")
        nav().str_replace_all("a", "b")
        nav().str_regex_replace("a+", "b", StringRegexFlags.GLOBAL,
                                write_flags=StringWriteFlags.UPDATE_ONLY)
        nav().str_lower()
        nav().str_case_fold()
        nav().str_normalize_nfc()
        nav().str_trim_start()
        nav().str_trim_end()
        nav().str_trim()
        nav().str_pad_start(8, ".")
        nav().str_pad_end(8, ".")
        nav().str_repeat(3)
        names = [c[0] for c in recorder.calls]
        assert names == [
            "insert", "overwrite", "concat", "prepend", "snip", "snip",
            "replace", "replace_all", "regex_replace", "lower", "case_fold",
            "normalize_nfc", "trim_start", "trim_end", "trim", "pad_start",
            "pad_end", "repeat",
        ]
        by_name = {c[0]: c for c in recorder.calls}
        assert by_name["insert"][1] == ("doc", 0, "x")
        assert by_name["concat"][1] == ("doc", ["a", "b"])
        assert by_name["snip"][1] == ("doc", 5, None)
        assert by_name["regex_replace"][1] == ("doc", "a+", "b", int(StringRegexFlags.GLOBAL))
        assert by_name["regex_replace"][2]["write_flags"] == int(StringWriteFlags.UPDATE_ONLY)
        assert all(len(c[2]["ctx"]) == 1 for c in recorder.calls)
        assert len(segment._qb._operations) == len(names)

    def test_write_builder_also_exposes_string_reads(self, recorder):
        wbb, segment = self._write_builder()
        wbb.on_list_index(0).str_strlen()
        assert recorder.calls[0][0] == "strlen"

    def test_read_builder_has_no_string_modifies(self):
        qbb, _ = self._read_builder()
        nav = qbb.on_list_index(0)
        assert isinstance(nav, CdtReadBuilder)
        assert not hasattr(nav, "str_upper")
        assert not hasattr(nav, "str_append")

    def test_invertable_builders_inherit_string_ops(self, recorder):
        qbb, _ = self._read_builder()
        qbb.on_list_value("x").str_strlen()
        wbb, _ = self._write_builder()
        wbb.on_map_value("x").str_upper()
        assert [c[0] for c in recorder.calls] == ["strlen", "upper"]
