"""List-query parsing and keyset pagination, shared by ``Resource`` and the DRF-style generic views.

Everything a client can influence (filters, search, ordering, page size, cursor) is validated against an
allowlist here, so no caller can forget to.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .db import CursorSigner, Query, cursor_val, order_spec
from .errors import ValidationFailed
from .serializers import get_path


@dataclass(frozen=True, slots=True)
class Cursor:
    """Keyset pagination with signed, opaque cursors."""

    size: int = 50
    max: int = 100


LIST_KEYS = frozenset({"filter", "search", "order", "limit", "cursor"})


def normalize_filters(filters: Mapping[str, str | list[str] | tuple[str, ...] | set[str]]) -> dict[str, set[str]]:
    return {f: {lk} if isinstance(lk, str) else set(lk) for f, lk in filters.items()}


@dataclass(slots=True)
class ListParams:
    filters: list[tuple[str, str, Any]]
    search: tuple[list[str], str] | None
    order: list[str]
    names: list[str]
    size: int
    after: list[Any] | None


def parse_list_params(
    data: Mapping[str, Any],
    *,
    allow_filters: Mapping[str, set[str]],
    search_fields: list[str],
    order_allow: set[str],
    default_order: list[str],
    page: Cursor,
    pk_name: str,
    cursors: CursorSigner,
) -> ListParams:
    filters: list[tuple[str, str, Any]] = []
    flt = data.get("filter") or {}
    if not isinstance(flt, dict):
        raise ValidationFailed({"filter": ["Expected an object."]})
    for key, val in flt.items():
        fname, _, lookup = str(key).partition("__")
        lookup = lookup or "exact"
        if lookup not in allow_filters.get(fname, ()):
            raise ValidationFailed({"filter": [f"Filtering by '{key}' is not allowed."]})
        filters.append((fname, lookup, val))

    search = None
    term = data.get("search")
    if term is not None:
        if not search_fields or not isinstance(term, str):
            raise ValidationFailed({"search": ["Search is not available."]})
        search = (list(search_fields), term[:200])

    order = data.get("order")
    if order is None:
        order = default_order
    elif isinstance(order, str):
        order = [order]
    if not isinstance(order, list) or not order or any(
        not isinstance(o, str) or o.lstrip("-") not in order_allow for o in order
    ):
        raise ValidationFailed({"order": ["Ordering by this field is not allowed."]})
    names, _ = order_spec(order, pk_name)

    size = data.get("limit", page.size)
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        raise ValidationFailed({"limit": ["Expected a positive integer."]})
    size = min(size, page.max)

    after = None
    token = data.get("cursor")
    if token is not None:
        if not isinstance(token, str):
            raise ValidationFailed({"cursor": ["Invalid cursor."]})
        after = cursors.decode(token)
    return ListParams(filters, search, list(order), names, size, after)


def apply_to_query(q: Query, p: ListParams) -> Query:
    q.filters.extend(p.filters)
    q.search = p.search
    q.order = p.order
    q.after = p.after
    q.limit = p.size + 1  # one extra row tells us whether another page exists
    return q


def finish_page(rows: list[Any], p: ListParams, cursors: CursorSigner) -> tuple[list[Any], str | None]:
    if len(rows) <= p.size:
        return rows, None
    rows = rows[: p.size]
    return rows, cursors.encode([cursor_val(get_path(rows[-1], n)) for n in p.names])
