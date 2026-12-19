"""The two settings APIs of Databricks, which an account and a workspace both have.

The first has one route for each setting, with an etag. The second takes any setting by name.
"""

from typing import Any, Dict, List, Optional, Tuple

from minilake.services.accounts.store import Record, invalid, masked, not_found, require_version_etag, version_etag


class SettingTypes:
    """The settings with an etag, as route name -> (the field with the value, the first value).

    A first value of None means that a setting does not exist until somebody sets it. The
    settings in `without_etag` take any write.
    """

    def __init__(self, types: Dict[str, Tuple[str, Optional[Record]]], without_etag: Any = ()):
        self._types, self._without_etag = types, frozenset(without_etag)

    def _stored(self, store: Dict[str, Record], name: str) -> Tuple[str, Record]:
        if name not in self._types:
            raise not_found(f"Setting {name} does not exist.")
        field, default = self._types[name]
        return field, store.setdefault(name, {"version": 0, field: default})

    def _etag(self, name: str, stored: Record) -> Record:
        return {} if name in self._without_etag else {"etag": version_etag(name, stored)}

    def view(self, store: Dict[str, Record], name: str) -> Record:
        field, stored = self._stored(store, name)
        if stored[field] is None:
            raise not_found(f"Setting {name} is not set.")
        return {field: stored[field], "setting_name": "default", **self._etag(name, stored)}

    def update(self, store: Dict[str, Record], name: str, setting: Record, mask: Optional[str]) -> Record:
        """Change a setting. The body needs the current etag, and a 409 tells which one that is."""
        field, stored = self._stored(store, name)
        if name not in self._without_etag:
            require_version_etag("setting", name, stored, setting.get("etag"))
        value = None
        if isinstance(setting.get(field), dict):
            value = masked({field: stored[field]}, setting, mask, {field}).get(field, {})
            # A client leaves out a value that is false.
            default = self._types[name][1] or {}
            value = {k: False for k, v in default.items() if isinstance(v, bool)} | value
        if not value:
            raise invalid(f"{field} is required")
        stored.update({"version": stored["version"] + 1, field: value})
        return self.view(store, name)

    def delete(self, store: Dict[str, Record], name: str, etag: Optional[str]) -> Record:
        """Go back to the first value."""
        field, stored = self._stored(store, name)
        if etag:
            require_version_etag("setting", name, stored, etag)
        stored.update({"version": stored["version"] + 1, field: self._types[name][1]})
        return self._etag(name, stored)


# ----------------------------------------------------------------------- settings by name


def named_value(body: Record) -> Record:
    """The value of a setting: one field such as `boolean_val`, the name of which is its type."""
    values = {k: v for k, v in body.items() if v is not None and k not in ("name", "user_id")}
    values = {k: v for k, v in values.items() if not k.startswith("effective_")}
    if len(values) != 1:
        raise invalid("Give exactly one value, for example boolean_val.")
    return values


def named_setting(stored: Dict[str, Record], name: str) -> Record:
    if name not in stored:
        raise not_found(f"Setting {name} is not set.")
    values = stored[name]
    return {"name": name, **values, **{f"effective_{k}": v for k, v in values.items()}}


def named_metadata(stored: Dict[str, Record]) -> Dict[str, List[Record]]:
    """The settings that somebody set. minilake does not have the list that Databricks has."""
    return {"settings_metadata": [{"name": n, "type": next(iter(v))} for n, v in stored.items()]}
