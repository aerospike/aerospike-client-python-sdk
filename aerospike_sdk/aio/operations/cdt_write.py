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

"""CDT action builders for write contexts.

Extends the read-only builders from ``cdt_read`` with:

- ``remove()`` / ``remove_all_others()`` terminals
- ``set_to(value)`` / ``add(value)`` write terminals (map key navigation)
- Collection-level map/list terminals (``map_clear``, ``map_upsert_items``, …)
- String modifies on a navigated string leaf (``str_append``, ``str_upper``, …)
- Nested navigation that preserves write capability through the chain
"""

from __future__ import annotations

from typing import Any, Callable, Optional, Sequence

from aerospike_native import (
    CTX,
    ListOperation,
    ListOrderType,
    ListPolicy,
    ListReturnType,
    ListSortFlags,
    ListWriteFlags,
    MapOperation,
    MapOrder,
    MapPolicy,
    MapReturnType,
    MapWriteFlags,
    StringOperation,
    StringRegexFlags,
    StringWriteFlags,
)

from aerospike_sdk.aio.operations.cdt_read import (
    CdtReadBuilder,
    CdtReadInvertableBuilder,
    T,
    _ReturnTypeCls,
    _map_item_pairs,
    _value_list,
)

_DEFAULT_MAP_POLICY = MapPolicy(MapOrder.KEY_ORDERED, None)
_UNORDERED_LIST_POLICY = ListPolicy(None, None)
_ORDERED_LIST_POLICY = ListPolicy(ListOrderType.ORDERED, None)


def _resolve_list_policy(
    order: ListOrderType | None,
    *,
    unique: bool = False,
    bounded: bool = False,
    no_fail: bool = False,
    partial: bool = False,
) -> ListPolicy:
    """Build a ``ListPolicy`` from caller-supplied write-flag booleans.

    Flags are combined as a bitmask (same semantics as the server's list
    write flags). When none are set, returns a pre-built constant for the
    given *order* when possible (zero allocation).
    """
    flags = 0
    if unique:
        flags |= ListWriteFlags.ADD_UNIQUE
    if bounded:
        flags |= ListWriteFlags.INSERT_BOUNDED
    if no_fail:
        flags |= ListWriteFlags.NO_FAIL
    if partial:
        flags |= ListWriteFlags.PARTIAL
    if not flags:
        if order is None:
            return _UNORDERED_LIST_POLICY
        if order is ListOrderType.ORDERED:
            return _ORDERED_LIST_POLICY
        return ListPolicy(order, None)
    return ListPolicy(order, flags)


def _resolve_map_policy(
    base_flags: int,
    *,
    order: MapOrder | None = None,
    persist_index: bool = False,
    no_fail: bool = False,
    partial: bool = False,
) -> MapPolicy:
    """Build a ``MapPolicy`` from base flags plus caller-supplied options.

    An unset *order* means ``KEY_ORDERED``: the order only matters when the
    write creates the map, and an existing map keeps its stored order.
    """
    if order is None:
        order = MapOrder.KEY_ORDERED
    flags = int(base_flags)
    if no_fail:
        flags |= MapWriteFlags.NO_FAIL
    if partial:
        flags |= MapWriteFlags.PARTIAL
    if persist_index:
        return MapPolicy.new_with_flags_and_persisted_index(order, flags)
    if flags:
        return MapPolicy.new_with_flags(order, flags)
    if order == MapOrder.KEY_ORDERED:
        return _DEFAULT_MAP_POLICY
    return MapPolicy(order, None)


def _resolve_map_entry_policy(
    *,
    create_only: bool,
    update_only: bool,
    no_fail: bool,
    order: MapOrder | None,
    persist_index: bool,
) -> MapPolicy:
    """Build the ``MapPolicy`` for a single-entry put from its keyword flags.

    ``create_only`` and ``update_only`` are mutually exclusive; passing both
    raises :class:`ValueError`.
    """
    if create_only and update_only:
        raise ValueError("create_only and update_only are mutually exclusive")
    if create_only:
        base = MapWriteFlags.CREATE_ONLY
    elif update_only:
        base = MapWriteFlags.UPDATE_ONLY
    else:
        base = MapWriteFlags.DEFAULT
    return _resolve_map_policy(
        base, order=order, persist_index=persist_index, no_fail=no_fail,
    )


class _RemoveMixin:
    """Shared remove logic for CDT write builders."""

    _remove_factory: Callable[[Any], Any]
    _parent: Any
    _rt: Any

    def _emit_remove(self, return_type: Any) -> Any:
        op = self._remove_factory(return_type)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def remove(self, *, return_type: Any = None) -> Any:
        """Remove the selected CDT element(s).

        Example::

            await session.update(key).bin("m").on_map_key("x").remove().execute()

            stream = await (
                session.update(key)
                    .bin("scores")
                    .on_map_value_range(80, 100)
                    .remove(return_type=MapReturnType.VALUE)
                    .execute()
            )

        Args:
            return_type: What the server should return about the removed
                elements. Use :class:`~aerospike_native.MapReturnType` or
                :class:`~aerospike_native.ListReturnType` (for example
                ``MapReturnType.VALUE``, ``ListReturnType.COUNT``). When
                omitted, the server returns no removal metadata (``NONE``).

        Returns:
            The parent builder for chaining.

        See Also:
            :meth:`CdtWriteInvertableBuilder.remove_all_others`: Remove
            everything except the current selection (inverted).
        """
        rt = self._rt.NONE if return_type is None else return_type
        return self._emit_remove(rt)


class CdtWriteBuilder(_RemoveMixin, CdtReadBuilder[T]):
    """CDT action builder with read, remove, and write terminals.

    Inherits all read terminals and navigation from ``CdtReadBuilder``.
    Adds ``remove()``, and on map-key paths ``set_to()`` / ``add()``.
    Navigation returns ``CdtWriteBuilder`` to preserve write capability.

    Example::

        Set a nested map value and remove another key::

            await (
                session.upsert(key)
                    .bin("settings").on_map_key("theme").set_to("dark")
                    .bin("settings").on_map_key("old_key").remove()
                    .execute()
            )
    """

    __slots__ = ("_remove_factory", "_set_to_factory", "_add_factory", "_map_order")

    def __init__(
        self,
        parent: T,
        op_factory: Callable[[Any], Any],
        remove_factory: Callable[[Any], Any],
        return_type_cls: _ReturnTypeCls,
        *,
        is_map: bool,
        bin_name: str = "",
        ctx: Sequence[Any] = (),
        to_ctx: Callable[[], Any] | None = None,
        set_to_factory: Callable[[Any, MapPolicy], Any] | None = None,
        add_factory: Callable[[Any, MapPolicy], Any] | None = None,
        map_order: MapOrder | None = None,
        filterable: bool = True,
    ) -> None:
        super().__init__(
            parent, op_factory, return_type_cls, is_map=is_map,
            bin_name=bin_name, ctx=ctx, to_ctx=to_ctx, filterable=filterable,
        )
        self._remove_factory = remove_factory
        self._set_to_factory = set_to_factory
        self._add_factory = add_factory
        self._map_order = map_order

    def _build_navigated(
        self, *, op_factory: Callable[[Any], Any],
        rt_cls: _ReturnTypeCls, is_map: bool,
        ctx: Sequence[Any], to_ctx: Callable[[], Any],
        filterable: bool = True,
        **extra: Any,
    ) -> CdtWriteBuilder[T]:
        return CdtWriteBuilder(
            self._parent, op_factory,
            extra.get("remove_factory", self._remove_factory),
            rt_cls, is_map=is_map,
            bin_name=self._bin_name, ctx=ctx, to_ctx=to_ctx,
            set_to_factory=extra.get("set_to_factory"),
            add_factory=extra.get("add_factory"),
            map_order=extra.get("map_order"),
            filterable=filterable,
        )

    def on_map_key(
        self, key: Any, *, create_type: Optional[MapOrder] = None,
    ) -> CdtWriteBuilder[T]:
        """Navigate into a map element by key (supports set_to / add).

        Args:
            key: Map key to target.
            create_type: Key order for the map that holds *key*, if this
                path or write has to create that map. The ``map_*_items``
                verbs also create the map they write into at *key* with it.
                A write's own ``order`` wins; unset, a created map is
                ``KEY_ORDERED``.

        Returns:
            :class:`CdtWriteBuilder` for writing the targeted element.
        """
        b, new_ctx, ctx_l = self._push_ctx()
        if create_type is not None:
            to_ctx = lambda: CTX.map_key_create(key, create_type)
        else:
            to_ctx = lambda: CTX.map_key(key)
        return self._build_navigated(
            op_factory=lambda rt: MapOperation.get_by_key(b, key, rt).set_context(ctx_l),
            remove_factory=lambda rt: MapOperation.remove_by_key(b, key, rt).set_context(ctx_l),
            set_to_factory=lambda v, mp: MapOperation.put(b, key, v, mp).set_context(ctx_l),
            add_factory=lambda v, mp: MapOperation.increment_value(b, key, v, mp).set_context(ctx_l),
            map_order=create_type,
            rt_cls=MapReturnType, is_map=True,
            ctx=new_ctx, to_ctx=to_ctx,
        )

    def on_map_index(self, index: int) -> CdtWriteBuilder[T]:  # type: ignore[override]
        """Navigate into a map element by index."""
        return super().on_map_index(index)  # type: ignore[return-value]

    def on_map_rank(self, rank: int) -> CdtWriteBuilder[T]:  # type: ignore[override]
        """Navigate into a map element by rank (0 = lowest value)."""
        return super().on_map_rank(rank)  # type: ignore[return-value]

    def on_list_index(
        self, index: int,
        *,
        order: Optional[ListOrderType] = None,
        pad: bool = False,
    ) -> CdtWriteBuilder[T]:  # type: ignore[override]
        """Navigate into a list element by index."""
        return super().on_list_index(index, order=order, pad=pad)  # type: ignore[return-value]

    def on_list_rank(self, rank: int) -> CdtWriteBuilder[T]:  # type: ignore[override]
        """Navigate into a list element by rank (0 = lowest value)."""
        return super().on_list_rank(rank)  # type: ignore[return-value]

    def _build_invertable(
        self,
        op_factory: Callable[[Any], Any],
        rt_cls: _ReturnTypeCls,
        *,
        is_map: bool,
        ctx: Sequence[Any],
        to_ctx: Callable[[], Any] | None = None,
        remove_factory: Callable[[Any], Any] | None = None,
    ) -> CdtWriteInvertableBuilder[T]:
        assert remove_factory is not None
        return CdtWriteInvertableBuilder(
            self._parent, op_factory, remove_factory, rt_cls, is_map=is_map,
            bin_name=self._bin_name, ctx=ctx, to_ctx=to_ctx,
        )

    def on_map_value(self, value: Any) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements matching a value (may match multiple)."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_value(b, value, rt).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            to_ctx=lambda: CTX.map_value(value),
            remove_factory=lambda rt: MapOperation.remove_by_value(b, value, rt).set_context(ctx_l),
        )

    def on_map_index_range(
        self, index: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements by index range."""
        b, new_ctx, ctx_l = self._push_ctx()
        if count is None:
            get_f = lambda rt: MapOperation.get_by_index_range_from(
                b, index, rt,
            ).set_context(ctx_l)
            rm_f = lambda rt: MapOperation.remove_by_index_range_from(
                b, index, rt,
            ).set_context(ctx_l)
        else:
            get_f = lambda rt: MapOperation.get_by_index_range(
                b, index, count, rt,
            ).set_context(ctx_l)
            rm_f = lambda rt: MapOperation.remove_by_index_range(
                b, index, count, rt,
            ).set_context(ctx_l)
        return self._build_invertable(
            get_f, MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=rm_f,
        )

    def on_map_key_range(
        self, start: Any, end: Any,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements by key range ``[start, end)``."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_key_range(
                b, start, end, rt,
            ).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=lambda rt: MapOperation.remove_by_key_range(
                b, start, end, rt,
            ).set_context(ctx_l),
        )

    def on_map_rank_range(
        self, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements by rank range."""
        b, new_ctx, ctx_l = self._push_ctx()
        if count is None:
            get_f = lambda rt: MapOperation.get_by_rank_range_from(
                b, rank, rt,
            ).set_context(ctx_l)
            rm_f = lambda rt: MapOperation.remove_by_rank_range_from(
                b, rank, rt,
            ).set_context(ctx_l)
        else:
            get_f = lambda rt: MapOperation.get_by_rank_range(
                b, rank, count, rt,
            ).set_context(ctx_l)
            rm_f = lambda rt: MapOperation.remove_by_rank_range(
                b, rank, count, rt,
            ).set_context(ctx_l)
        return self._build_invertable(
            get_f, MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=rm_f,
        )

    def on_map_value_range(
        self, start: Any, end: Any,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements by value range ``[start, end)``."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_value_range(
                b, start, end, rt,
            ).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=lambda rt: MapOperation.remove_by_value_range(
                b, start, end, rt,
            ).set_context(ctx_l),
        )

    def on_map_key_relative_index_range(
        self, key: Any, index: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map entries by index range relative to an anchor key."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_key_relative_index_range(
                b, key, index, count, rt,
            ).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=lambda rt: MapOperation.remove_by_key_relative_index_range(
                b, key, index, count, rt,
            ).set_context(ctx_l),
        )

    def on_map_value_relative_rank_range(
        self, value: Any, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map entries by value rank range relative to an anchor."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=lambda rt: MapOperation.remove_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ).set_context(ctx_l),
        )

    def on_map_key_list(self, keys: Sequence[Any]) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements matching a list of keys.

        Args:
            keys: Map keys to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the matched elements.

        Raises:
            TypeError: If *keys* is a bare ``str``, ``bytes`` or ``bytearray``
                rather than a collection of keys.
        """
        keys = _value_list(keys, "keys")
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_key_list(b, keys, rt).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=lambda rt: MapOperation.remove_by_key_list(b, keys, rt).set_context(ctx_l),
        )

    def on_map_value_list(
        self, values: Sequence[Any],
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into map elements matching a list of values.

        Args:
            values: Values to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the matched elements.

        Raises:
            TypeError: If *values* is a bare ``str``, ``bytes`` or
                ``bytearray`` rather than a collection of values.
        """
        values = _value_list(values, "values")
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: MapOperation.get_by_value_list(
                b, values, rt,
            ).set_context(ctx_l),
            MapReturnType, is_map=True, ctx=new_ctx,
            remove_factory=lambda rt: MapOperation.remove_by_value_list(
                b, values, rt,
            ).set_context(ctx_l),
        )

    def on_list_value(self, value: Any) -> CdtWriteInvertableBuilder[T]:
        """Navigate into list elements matching a value."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: ListOperation.get_by_value(b, value, rt).set_context(ctx_l),
            ListReturnType, is_map=False, ctx=new_ctx,
            to_ctx=lambda: CTX.list_value(value),
            remove_factory=lambda rt: ListOperation.remove_by_value(b, value, rt).set_context(ctx_l),
        )

    def on_list_index_range(
        self, index: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into list elements by index range."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: ListOperation.get_by_index_range(
                b, index, count, rt,
            ).set_context(ctx_l),
            ListReturnType, is_map=False, ctx=new_ctx,
            remove_factory=lambda rt: ListOperation.remove_by_index_range(
                b, index, count, rt,
            ).set_context(ctx_l),
        )

    def on_list_rank_range(
        self, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into list elements by rank range."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: ListOperation.get_by_rank_range(
                b, rank, count, rt,
            ).set_context(ctx_l),
            ListReturnType, is_map=False, ctx=new_ctx,
            remove_factory=lambda rt: ListOperation.remove_by_rank_range(
                b, rank, count, rt,
            ).set_context(ctx_l),
        )

    def on_list_value_range(
        self, start: Any, end: Any,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into list elements by value range ``[start, end)``."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: ListOperation.get_by_value_range(
                b, start, end, rt,
            ).set_context(ctx_l),
            ListReturnType, is_map=False, ctx=new_ctx,
            remove_factory=lambda rt: ListOperation.remove_by_value_range(
                b, start, end, rt,
            ).set_context(ctx_l),
        )

    def on_list_value_relative_rank_range(
        self, value: Any, rank: int, count: Optional[int] = None,
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into list elements by value rank range relative to anchor."""
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: ListOperation.get_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ).set_context(ctx_l),
            ListReturnType, is_map=False, ctx=new_ctx,
            remove_factory=lambda rt: ListOperation.remove_by_value_relative_rank_range(
                b, value, rank, count, rt,
            ).set_context(ctx_l),
        )

    def on_list_value_list(
        self, values: Sequence[Any],
    ) -> CdtWriteInvertableBuilder[T]:
        """Navigate into list elements matching a list of values.

        Args:
            values: Values to match.

        Returns:
            :class:`CdtWriteInvertableBuilder` for writing the matched elements.

        Raises:
            TypeError: If *values* is a bare ``str``, ``bytes`` or
                ``bytearray`` rather than a collection of values.
        """
        values = _value_list(values, "values")
        b, new_ctx, ctx_l = self._push_ctx()
        return self._build_invertable(
            lambda rt: ListOperation.get_by_value_list(
                b, values, rt,
            ).set_context(ctx_l),
            ListReturnType, is_map=False, ctx=new_ctx,
            remove_factory=lambda rt: ListOperation.remove_by_value_list(
                b, values, rt,
            ).set_context(ctx_l),
        )

    # -- Write terminals ------------------------------------------------------

    def set_to(
        self, value: Any,
        *,
        create_only: bool = False,
        update_only: bool = False,
        no_fail: bool = False,
        order: MapOrder | None = None,
        persist_index: bool = False,
    ) -> T:
        """Set the value at the current CDT path.

        Requires prior ``on_map_key()`` navigation. Without keyword flags this
        is an unconditional put: the entry is created when absent and replaced
        when present.

        Args:
            value: New value to store.
            create_only: Write only when the key is absent; fail with
                ``ELEMENT_EXISTS`` when it is present. Mutually exclusive
                with ``update_only``.
            update_only: Write only when the key is present; fail with
                ``ELEMENT_NOT_FOUND`` when it is absent. Mutually exclusive
                with ``create_only``.
            no_fail: Turn the ``create_only`` / ``update_only`` failure into
                a silent no-op.
            order: Key order for the map when this write creates it. Falls
                back to the ``create_type`` given to ``on_map_key()``, then
                to ``KEY_ORDERED``. An existing map keeps its stored order.
            persist_index: Maintain a persistent index on the map. Applies to
                top-level maps only; the server ignores it on a nested map.

        Example::

            .bin("m").on_map_key("color").set_to("blue")
            .bin("m").on_map_key("color").set_to("blue", create_only=True, no_fail=True)
            .bin("m").on_map_key("color").set_to("blue", order=MapOrder.UNORDERED)

        Returns:
            The parent builder for chaining.

        Raises:
            TypeError: If not preceded by ``on_map_key()`` navigation.
            ValueError: If both ``create_only`` and ``update_only`` are set.

        See Also:
            :meth:`map_insert_items`, :meth:`map_update_items`,
            :meth:`map_upsert_items` for the multi-entry forms.
        """
        if self._set_to_factory is None:
            raise TypeError("set_to() requires on_map_key() navigation")
        if order is None:
            order = self._map_order
        if create_only or update_only or no_fail or persist_index or order is not None:
            policy = _resolve_map_entry_policy(
                create_only=create_only, update_only=update_only, no_fail=no_fail,
                order=order, persist_index=persist_index,
            )
        else:
            policy = _DEFAULT_MAP_POLICY
        op = self._set_to_factory(value, policy)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def add(
        self, value: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
    ) -> T:
        """Increment the value at the current CDT path.

        Requires prior ``on_map_key()`` navigation. An absent key starts from
        zero, so the first ``add`` creates the entry with *value*.

        Args:
            value: Numeric value to add.
            order: Key order for the map when this write creates it. Falls
                back to the ``create_type`` given to ``on_map_key()``, then
                to ``KEY_ORDERED``. An existing map keeps its stored order.
            persist_index: Maintain a persistent index on the map. Applies to
                top-level maps only; the server ignores it on a nested map.

        Example::

            .bin("counters").on_map_key("views").add(1)
            .bin("counters").on_map_key("views").add(1, order=MapOrder.UNORDERED)

        Returns:
            The parent builder for chaining.

        Raises:
            TypeError: If not preceded by ``on_map_key()`` navigation.

        See Also:
            :meth:`set_to`: Write the value rather than increment it.
            :meth:`list_increment`: Increment a list element by index.
        """
        if self._add_factory is None:
            raise TypeError("add() requires on_map_key() navigation")
        policy = _resolve_map_policy(
            MapWriteFlags.DEFAULT,
            order=self._map_order if order is None else order,
            persist_index=persist_index,
        )
        op = self._add_factory(value, policy)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    # -- Collection-level map -------------------------------------------------

    def map_clear(self) -> T:
        """Remove all entries from the map at the current CDT path.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = MapOperation.clear(self._bin_name).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def map_upsert_items(
        self, items: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> T:
        """Put multiple map entries (create or update each key).

        Args:
            items: Mapping or sequence of ``(key, value)`` pairs.
            order: Key order for the map when this write creates it. Falls
                back to the ``create_type`` given to ``on_map_key()``, then
                to ``KEY_ORDERED``. An existing map keeps its order.
            persist_index: Maintain a persistent index on the map.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        pairs = _map_item_pairs(items)
        policy = _resolve_map_policy(
            MapWriteFlags.DEFAULT,
            order=self._map_order if order is None else order,
            persist_index=persist_index,
            no_fail=no_fail, partial=partial,
        )
        op = MapOperation.put_items(
            self._bin_name, pairs, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def map_insert_items(
        self, items: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> T:
        """Put map entries only for keys that do not yet exist.

        Args:
            items: Mapping or sequence of ``(key, value)`` pairs.
            order: Key order for the map when this write creates it. Falls
                back to the ``create_type`` given to ``on_map_key()``, then
                to ``KEY_ORDERED``. An existing map keeps its order.
            persist_index: Maintain a persistent index on the map.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        pairs = _map_item_pairs(items)
        policy = _resolve_map_policy(
            MapWriteFlags.CREATE_ONLY,
            order=self._map_order if order is None else order,
            persist_index=persist_index,
            no_fail=no_fail, partial=partial,
        )
        op = MapOperation.put_items(
            self._bin_name, pairs, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def map_update_items(
        self, items: Any,
        *,
        order: MapOrder | None = None,
        persist_index: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> T:
        """Update existing map entries only (no new keys).

        Args:
            items: Mapping or sequence of ``(key, value)`` pairs.
            order: Key order for the map when this write creates it. Falls
                back to the ``create_type`` given to ``on_map_key()``, then
                to ``KEY_ORDERED``. An existing map keeps its order.
            persist_index: Maintain a persistent index on the map.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        pairs = _map_item_pairs(items)
        policy = _resolve_map_policy(
            MapWriteFlags.UPDATE_ONLY,
            order=self._map_order if order is None else order,
            persist_index=persist_index,
            no_fail=no_fail, partial=partial,
        )
        op = MapOperation.put_items(
            self._bin_name, pairs, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def map_create(self, order: MapOrder) -> T:
        """Create an empty map with the given key order.

        Args:
            order: Key sort order for the map.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = MapOperation.create(self._bin_name, order).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def map_set_policy(self, order: MapOrder) -> T:
        """Set map sort order policy without changing entries.

        Args:
            order: Key sort order to apply.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = MapOperation.set_map_policy(
            self._bin_name, MapPolicy(order, None),
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    # -- Collection-level list ------------------------------------------------

    def list_clear(self) -> T:
        """Remove all elements from the list at the current CDT path.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.clear(self._bin_name).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_sort(self, flags: ListSortFlags = ListSortFlags.DEFAULT) -> T:
        """Sort the list at the current path.

        Args:
            flags: Sort behaviour flags (default ``DEFAULT``).

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.sort(self._bin_name, flags).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_append(
        self, value: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
    ) -> T:
        """Append *value* to the end of the unordered list at the current path.

        Args:
            value: Value to append.
            unique: Reject if the value already exists in the list.
            bounded: Reject if index is beyond the current list bounds.
            no_fail: Do not raise on write failures.

        Returns:
            The parent builder for chaining.

        Raises:
            ElementExistsError: At execution, if ``unique`` is set, the value
                is already in the list, and ``no_fail`` is not set.

        Example::

            await (
                session.update(key)
                .bin("teams").on_map_key("team1").list_append("Diana")
                .execute()
            )

        See Also:
            :meth:`list_append_items`: Append several values in one operation.
            :meth:`list_add`: Insert into an ordered list at its sorted position.
        """
        ctx = self._context_list_for_nested_ops()
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded, no_fail=no_fail,
        )
        op = ListOperation.append(self._bin_name, value, policy).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_add(
        self, value: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
    ) -> T:
        """Add *value* to the ordered list at the current path, at its sorted position.

        Args:
            value: Element to insert in sorted order.
            unique: Reject if the value already exists in the list.
            bounded: Reject if index is beyond the current list bounds.
            no_fail: Do not raise on write failures.

        Returns:
            The parent builder for chaining.

        Raises:
            ElementExistsError: At execution, if ``unique`` is set, the value
                is already in the list, and ``no_fail`` is not set.

        Example::

            await (
                session.update(key)
                .bin("stats").on_map_key("scores").list_add(87)
                .execute()
            )

        See Also:
            :meth:`list_add_items`: Add several values in one operation.
            :meth:`list_append`: Append to the end of an unordered list.
        """
        ctx = self._context_list_for_nested_ops()
        policy = _resolve_list_policy(
            ListOrderType.ORDERED, unique=unique, bounded=bounded,
            no_fail=no_fail,
        )
        op = ListOperation.append(self._bin_name, value, policy).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_append_items(
        self, items: Sequence[Any],
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> T:
        """Append values to an unordered list.

        Args:
            items: Values to append.
            unique: Reject items that already exist in the list.
            bounded: Reject inserts beyond the current list bounds.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder for chaining.

        Example::

            .bin("tags").on_map_key("items").list_append_items([10, 20])
        """
        ctx = self._context_list_for_nested_ops()
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded,
            no_fail=no_fail, partial=partial,
        )
        op = ListOperation.append_items(
            self._bin_name, items, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_add_items(
        self, items: Sequence[Any],
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> T:
        """Insert values into an ordered list (sorted positions).

        Args:
            items: Values to insert.
            unique: Reject items that already exist in the list.
            bounded: Reject inserts beyond the current list bounds.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        policy = _resolve_list_policy(
            ListOrderType.ORDERED, unique=unique, bounded=bounded,
            no_fail=no_fail, partial=partial,
        )
        op = ListOperation.append_items(
            self._bin_name, items, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_create(
        self, order: ListOrderType, *, pad: bool = True, persist_index: bool = False,
    ) -> T:
        """Create an empty list with the given order.

        Args:
            order: Element ordering for the list.
            pad: When creating through a context path, allow the target index
                to leave a gap, filling the skipped entries with ``None``.
                Defaults to ``True``. Has no effect on a top-level list,
                which has no context element to carry the flag.
            persist_index: If ``True``, maintain a persistent index.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.create(
            self._bin_name, order, pad, persist_index,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_set_order(self, order: ListOrderType) -> T:
        """Set list sort order without changing elements.

        Args:
            order: Sort order to apply.

        Returns:
            The parent builder for chaining.
        """
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.set_order(self._bin_name, order).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    # -- Index-based list (nested CDT) ---------------------------------------

    def list_insert(
        self, index: int, value: Any,
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
    ) -> T:
        """Insert *value* at *index* in the list at the current CDT path.

        Args:
            index: List index (0-based; negative counts from the end).
            value: Element to insert.
            unique: Reject if the value already exists in the list.
            bounded: Reject if index is beyond the current list bounds.
            no_fail: Do not raise on write failures.
        """
        ctx = self._context_list_for_nested_ops()
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded, no_fail=no_fail,
        )
        op = ListOperation.insert(
            self._bin_name, index, value, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_insert_items(
        self, index: int, items: Sequence[Any],
        *,
        unique: bool = False,
        bounded: bool = False,
        no_fail: bool = False,
        partial: bool = False,
    ) -> T:
        """Insert *items* starting at *index* in the list at the current path.

        Args:
            index: List index at which to insert the first element.
            items: Values to insert in order.
            unique: Reject items that already exist in the list.
            bounded: Reject inserts beyond the current list bounds.
            no_fail: Do not raise on write failures.
            partial: Allow partial success for bulk operations.
        """
        ctx = self._context_list_for_nested_ops()
        policy = _resolve_list_policy(
            None, unique=unique, bounded=bounded,
            no_fail=no_fail, partial=partial,
        )
        op = ListOperation.insert_items(
            self._bin_name, index, items, policy,
        ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_set(self, index: int, value: Any) -> T:
        """Replace the list element at *index* with *value*."""
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.set(self._bin_name, index, value).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_increment(self, index: int, value: int = 1) -> T:
        """Add *value* to the numeric element at *index* (default ``1``)."""
        ctx = self._context_list_for_nested_ops()
        if value == 1:
            op = ListOperation.increment_by_one(self._bin_name, index).set_context(
                ctx,
            )
        else:
            op = ListOperation.increment(
                self._bin_name, index, value, _UNORDERED_LIST_POLICY,
            ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_remove(self, index: int) -> T:
        """Remove the element at *index* from the list at the current path."""
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.remove(self._bin_name, index).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_remove_range(
        self, index: int, count: Optional[int] = None,
    ) -> T:
        """Remove *count* elements from *index*, or through the end if *count* is ``None``."""
        ctx = self._context_list_for_nested_ops()
        if count is None:
            op = ListOperation.remove_range_from(self._bin_name, index).set_context(
                ctx,
            )
        else:
            op = ListOperation.remove_range(
                self._bin_name, index, count,
            ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_pop(self, index: int) -> T:
        """Pop the element at *index* (returned in the operate result)."""
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.pop(self._bin_name, index).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_pop_range(
        self, index: int, count: Optional[int] = None,
    ) -> T:
        """Pop *count* elements from *index*, or through the end if *count* is ``None``."""
        ctx = self._context_list_for_nested_ops()
        if count is None:
            op = ListOperation.pop_range_from(self._bin_name, index).set_context(
                ctx,
            )
        else:
            op = ListOperation.pop_range(
                self._bin_name, index, count,
            ).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    def list_trim(self, index: int, count: int) -> T:
        """Keep *count* elements starting at *index*; remove the rest."""
        ctx = self._context_list_for_nested_ops()
        op = ListOperation.trim(self._bin_name, index, count).set_context(ctx)
        self._parent.add_operation(op)  # type: ignore[union-attr]
        return self._parent

    # -- String modifies on a navigated string leaf (server 8.2.0+) -----------
    #
    # The read half is inherited from ``CdtReadBuilder``; the modify ops live
    # here so a query path cannot mutate. ``flags`` is a
    # ``StringWriteFlags`` bitmask, except on ``str_regex_replace`` where it
    # holds ``StringRegexFlags`` and the write flags move to ``write_flags``.

    def str_insert(self, index: int, value: str, *, flags: int | StringWriteFlags = 0) -> T:
        """Splice ``value`` into the string at this CDT path at codepoint ``index``.

        Example::

            await (
                session.upsert(key)
                    .bin("tags").on_list_index(1).str_insert(0, "#")
                    .execute()
            )

        Args:
            index: Codepoint index to splice at; negative counts from the end.
            value: String to insert.
            flags: OR-combined :class:`~aerospike_sdk.StringWriteFlags` bitmask.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.insert(
            self._bin_name, index, value, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_overwrite(self, index: int, value: str, *, flags: int | StringWriteFlags = 0) -> T:
        """Overwrite codepoints starting at ``index`` with ``value``.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.overwrite(
            self._bin_name, index, value, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_concat(
        self, value: str | Sequence[str], *, flags: int | StringWriteFlags = 0,
    ) -> T:
        """Append ``value`` (one string or a list of strings, in order).

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.concat(
            self._bin_name, value, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_append(self, value: str, *, flags: int | StringWriteFlags = 0) -> T:
        """Append ``value`` to the end of the string at this CDT path.

        Example::

            await (
                session.upsert(key)
                    .bin("names").on_map_key("first").str_append("!")
                    .execute()
            )

        Args:
            value: String to append.
            flags: OR-combined :class:`~aerospike_sdk.StringWriteFlags` bitmask.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.append(
            self._bin_name, value, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_prepend(self, value: str, *, flags: int | StringWriteFlags = 0) -> T:
        """Prepend ``value`` to the start of the string at this CDT path.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.prepend(
            self._bin_name, value, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_snip(
        self, start: int, end: Optional[int] = None, *, flags: int | StringWriteFlags = 0,
    ) -> T:
        """Remove the codepoint range ``[start, end)``; ``end`` omitted truncates to the end.

        Args:
            start: Codepoint index where the removed range starts.
            end: Exclusive end of the removed range, or ``None`` to remove
                through the end of the string. ``flags`` require an explicit
                ``end``.
            flags: OR-combined :class:`~aerospike_sdk.StringWriteFlags` bitmask.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.snip(
            self._bin_name, start, end, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_replace(
        self, needle: str, replacement: str, *, flags: int | StringWriteFlags = 0,
    ) -> T:
        """Replace the first occurrence of ``needle`` with ``replacement``.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.replace(
            self._bin_name, needle, replacement, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_replace_all(
        self, needle: str, replacement: str, *, flags: int | StringWriteFlags = 0,
    ) -> T:
        """Replace every occurrence of ``needle`` with ``replacement``.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.replace_all(
            self._bin_name, needle, replacement, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_regex_replace(
        self, pattern: str, replacement: str, flags: int | StringRegexFlags = 0,
        *, write_flags: int | StringWriteFlags = 0,
    ) -> T:
        """Replace the first match of the ICU regex ``pattern``.

        Set :attr:`~aerospike_sdk.StringRegexFlags.GLOBAL` in ``flags`` to
        replace every match.

        Server returns ``OP_NOT_APPLICABLE`` (subcode
        ``SubCode.OPNOT_STRING_REGEX_LIMIT_EXCEEDED``) if matching exceeds
        the server's regex resource budget.

        Args:
            pattern: ICU regex pattern.
            replacement: Replacement text.
            flags: OR-combined :class:`~aerospike_sdk.StringRegexFlags` bitmask.
            write_flags: OR-combined :class:`~aerospike_sdk.StringWriteFlags`
                bitmask (``UPDATE_ONLY`` / ``NO_FAIL``).

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.regex_replace(
            self._bin_name, pattern, replacement, int(flags), write_flags=int(write_flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_upper(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Uppercase the string at this CDT path in place.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.upper(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_lower(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Lowercase the string at this CDT path in place.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.lower(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_case_fold(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Case-fold the string at this CDT path (locale-independent lowercase).

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.case_fold(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_normalize_nfc(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Normalize the string at this CDT path to Unicode NFC in place.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.normalize_nfc(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_trim_start(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Strip leading whitespace from the string at this CDT path.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.trim_start(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_trim_end(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Strip trailing whitespace from the string at this CDT path.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.trim_end(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_trim(self, *, flags: int | StringWriteFlags = 0) -> T:
        """Strip whitespace from both ends of the string at this CDT path.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.trim(
            self._bin_name, flags=int(flags), ctx=self._context_list_for_nested_ops(),
        ))

    def str_pad_start(
        self, target_length: int, pad_string: str, *, flags: int | StringWriteFlags = 0,
    ) -> T:
        """Left-pad with ``pad_string`` to ``target_length`` codepoints.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.pad_start(
            self._bin_name, target_length, pad_string, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_pad_end(
        self, target_length: int, pad_string: str, *, flags: int | StringWriteFlags = 0,
    ) -> T:
        """Right-pad with ``pad_string`` to ``target_length`` codepoints.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.pad_end(
            self._bin_name, target_length, pad_string, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))

    def str_repeat(self, count: int, *, flags: int | StringWriteFlags = 0) -> T:
        """Repeat the string at this CDT path ``count`` times.

        Returns:
            The parent builder for chaining.
        """
        return self._emit_op(StringOperation.repeat(
            self._bin_name, count, flags=int(flags),
            ctx=self._context_list_for_nested_ops(),
        ))


class CdtWriteInvertableBuilder(CdtWriteBuilder[T], CdtReadInvertableBuilder[T]):
    """CDT action builder with read, inverted-read, remove, and nested write paths.

    Combines :class:`CdtWriteBuilder` navigation (including invertable selectors)
    with inverted read terminals from :class:`CdtReadInvertableBuilder`.

    Example::

        Remove everything except the selected range::

            .bin("m").on_map_value_range(0, 100).remove_all_others()
    """

    __slots__ = ()

    def __init__(
        self,
        parent: T,
        op_factory: Callable[[Any], Any],
        remove_factory: Callable[[Any], Any],
        return_type_cls: _ReturnTypeCls,
        *,
        is_map: bool,
        bin_name: str = "",
        ctx: Sequence[Any] = (),
        to_ctx: Callable[[], Any] | None = None,
    ) -> None:
        CdtWriteBuilder.__init__(
            self, parent, op_factory, remove_factory, return_type_cls,
            is_map=is_map, bin_name=bin_name, ctx=ctx, to_ctx=to_ctx,
            set_to_factory=None, add_factory=None,
        )

    def remove_all_others(self, *, return_type: Any = None) -> T:
        """Remove all CDT elements *except* the selected ones.

        The inverted selection flag is applied automatically; pass only the
        base return type (for example ``MapReturnType.COUNT``), not OR'd with
        ``INVERTED``.

        Example::

            await session.update(key).bin("m").on_map_key_range("b", "d").remove_all_others().execute()

            stream = await (
                session.update(key)
                    .bin("m")
                    .on_map_key_range("b", "d")
                    .remove_all_others(return_type=MapReturnType.VALUE)
                    .execute()
            )

        Args:
            return_type: What the server should return about the removed
                elements. When omitted, the server returns no removal metadata
                (``NONE``).

        Returns:
            The parent builder for chaining.

        See Also:
            :meth:`remove`: Remove only the current selection.
        """
        base = self._rt.NONE if return_type is None else return_type
        return self._emit_remove(base | self._rt.INVERTED)
