"""Stores for the APIs that keep what a client gives them, and give it back.

Many Databricks APIs describe something that a local emulator does not have: a cloud account, a
scan, a mail. Their objects are records here. A record has the fields of the client, the fields
that the server adds, and one name in one store.
"""

from typing import Any, Callable, Dict, Iterable, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake.services import identity
from minilake.services.accounts.store import (
    Record,
    clean,
    conflict,
    invalid,
    masked,
    new_id,
    not_found,
    now_iso,
    now_ms,
)
from minilake.services.paging import Page

State = Dict[str, Dict[str, Any]]


class Records:
    """One store of records. Names ignore case, as in Unity Catalog."""

    def __init__(self, state: State, store: str, label: str, key: str = "name"):
        self._state, self._store, self.label, self.key = state, store, label, key

    @property
    def _items(self) -> Dict[str, Record]:
        # A restore replaces the dict of the store, so it is looked up each time. A snapshot
        # of an older version does not have every store.
        return self._state.setdefault(self._store, {})

    def all(self, **fields: Any) -> List[Record]:
        """Every record, or those with these values. A value of None does not filter."""
        wanted = {k: v for k, v in fields.items() if v is not None}
        return [r for r in self._items.values() if all(r.get(k) == v for k, v in wanted.items())]

    def has(self, name: Any) -> bool:
        return str(name).lower() in self._items

    def get(self, name: Any) -> Record:
        record = self._items.get(str(name).lower())
        if record is None:
            raise not_found(f"{self.label} '{name}' does not exist.")
        return record

    def add(self, record: Record) -> Record:
        name = record.get(self.key)
        if not name:
            raise invalid(f"{self.key} is required")
        if self.has(name):
            raise conflict(f"{self.label} '{name}' already exists.", code="RESOURCE_ALREADY_EXISTS")
        return self.put(record)

    def put(self, record: Record) -> Record:
        record = clean(record)
        self._items[str(record[self.key]).lower()] = record
        return record

    def rename(self, name: Any, new_name: Optional[str]) -> str:
        """Give a record another name. The new name, or the old one when there is no change."""
        record = self.get(name)
        if not new_name or new_name == record[self.key]:
            return record[self.key]
        if new_name.lower() != str(record[self.key]).lower() and self.has(new_name):
            raise conflict(f"{self.label} '{new_name}' already exists.", code="RESOURCE_ALREADY_EXISTS")
        del self._items[str(name).lower()]
        self.put(record | {self.key: new_name})
        return new_name

    def remove(self, name: Any) -> Record:
        record = self.get(name)
        del self._items[str(name).lower()]
        return record

    def remove_where(self, matches: Callable[[Record], bool]) -> None:
        for name in [name for name, record in self._items.items() if matches(record)]:
            del self._items[name]


def picked(body: Record, fields: Iterable[str]) -> Record:
    """The fields that a client can set."""
    return {field: body[field] for field in fields if body.get(field) is not None}


def stamped(record: Record, created: bool = False) -> Record:
    """The record with who changed it and when, in the form of the Unity Catalog API 2.1."""
    stamp: Record = {"updated_at": now_ms(), "updated_by": identity.USER_NAME}
    if created:
        stamp |= {"created_at": stamp["updated_at"], "created_by": identity.USER_NAME}
    return record | stamp


def stamped_iso(record: Record, created: bool = False) -> Record:
    """The record with its times, in the form of the newer APIs."""
    now = now_iso()
    return record | ({"create_time": now} if created else {}) | {"update_time": now}


def add_routes(
    router: APIRouter,
    path: str,
    records: Records,
    items_key: str,
    fields: Iterable[str],
    *,
    item: str = "/{name:path}",
    required: Iterable[str] = (),
    new_key: Optional[Callable[[], str]] = None,
    defaults: Callable[[Record], Record] = lambda body: {},
    check: Callable[[Record, Optional[Record]], Record] = lambda record, before: record,
    view: Callable[[Record], Record] = lambda record: record,
    stamp: Callable[..., Record] = stamped,
    update: str = "PATCH",
    renamed: Callable[[str, str], None] = lambda old, new: None,
    removed: Callable[[Record], None] = lambda record: None,
) -> None:
    """Add create, list, get, update and delete for records that one name identifies.

    The client gives the name, unless `new_key` makes an id for each new record.
    `fields` are the ones that a client sets. `defaults` gives the fields that the server adds to
    a new record. `check` gets a new or changed record, and the one before. It returns the record
    to store, or raises an error.
    """
    fields, label = tuple(fields), records.label.lower()

    async def create(body: Record = Body(...)) -> Record:
        if new_key:
            body = body | {records.key: new_key()}
        for field in (records.key, *required):
            if body.get(field) in (None, ""):
                raise invalid(f"{field} is required")
        record = {**defaults(body), **picked(body, (records.key, *fields))}
        return view(records.add(stamp(check(record, None), created=True)))

    async def list_(page: Page = Depends()) -> Record:
        return page.of(items_key, [view(record) for record in records.all()])

    async def get(name: str) -> Record:
        return view(records.get(name))

    async def change(name: str, body: Record = Body(...), update_mask: Optional[str] = None) -> Record:
        before = records.get(name)
        body = {key: value for key, value in body.items() if key != records.key}
        new_name = body.pop("new_name", None)
        record = check(masked(before, body, update_mask, fields, whole_record=True), before)
        if new_name and new_name != before[records.key]:
            records.rename(name, new_name)
            renamed(before[records.key], new_name)
            record = record | {records.key: new_name}
        return view(records.put(stamp(record)))

    async def delete(name: str) -> Record:
        removed(records.remove(name))
        return {}

    def add(method: str, where: str, run: Callable[..., Any], summary: str) -> None:
        router.add_api_route(where, run, methods=[method], summary=summary, response_model=None)

    add("POST", path, create, f"Create a {label}")
    add("GET", path, list_, f"List each {label}")
    add("GET", path + item, get, f"Get a {label}")
    add(update, path + item, change, f"Update a {label}")
    add("DELETE", path + item, delete, f"Delete a {label}")


__all__ = [
    "add_routes",
    "Page",
    "Record",
    "Records",
    "State",
    "clean",
    "conflict",
    "invalid",
    "masked",
    "new_id",
    "not_found",
    "now_iso",
    "now_ms",
    "picked",
    "stamped",
    "stamped_iso",
]
