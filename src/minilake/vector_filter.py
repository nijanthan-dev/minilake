"""The filters of Vector Search as a condition for DuckDB.

A STANDARD endpoint takes a JSON object, such as `{"price <": 10, "color": ["red", "blue"]}`. A
STORAGE_OPTIMIZED endpoint takes the text of a SQL condition.
"""

import re
from typing import Any, Dict, Iterable, List

_PATH = re.compile(r"(\w+)((?:\.\w+|\['[^']*'\])*)")
_PART = re.compile(r"\.(\w+)|\['([^']*)'\]")
_OPERATOR = re.compile(r"\s+(NOT LIKE|LIKE|NOT|<=|>=|<|>)$")


def quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value: Any) -> str:
    """A value as SQL. DuckDB converts a text to the type of the column that it is compared with."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).upper()
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise ValueError(f"'{value}' is not a value that a filter can have")


def _column(text: str, columns: Dict[str, str]) -> str:
    """A column, a field of a struct (`profile.age`), or a key of a map (`attrs['voltage']`)."""
    match = _PATH.fullmatch(text.strip())
    if match is None:
        raise ValueError(f"'{text}' is not a column")
    if match[1].lower() not in columns:
        raise ValueError(f"The index has no column '{match[1]}'")
    found = quoted(columns[match[1].lower()])
    for field, key in _PART.findall(match[2]):
        found += f"[{literal(field or key)}]"
    return found


def _tokens(value: Any) -> str:
    words = str(value).split()
    return f"[{', '.join(literal(word) for word in words)}]"


def _leaf(key: str, value: Any, columns: Dict[str, str]) -> str:
    match = _OPERATOR.search(key)
    operator = match[1] if match else ""
    column = _column(key[: match.start()] if match else key, columns)
    values: List[Any] = value if isinstance(value, list) else [value]
    if not values:
        raise ValueError(f"The filter '{key}' has no value")
    if operator.endswith("LIKE"):
        text = f"string_split_regex(CAST({column} AS VARCHAR), '\\s+')"
        tests = [f"list_has_all({text}, {_tokens(one)})" for one in values]
    elif operator in ("", "NOT"):
        tests = [f"{column} IS NULL" if one is None else f"{column} = {literal(one)}" for one in values]
    else:
        tests = [f"{column} {operator} {literal(one)}" for one in values]
    found = f"coalesce({' OR '.join(tests)}, FALSE)"
    return f"NOT {found}" if operator.startswith("NOT") else found


def from_json(filters: Dict[str, Any], names: Iterable[str]) -> str:
    """The condition of a filter for a STANDARD endpoint. Raises ValueError."""
    columns = {name.lower(): name for name in names}
    conditions = []
    for key, value in filters.items():
        keys = re.split(r"\s+OR\s+", key.strip())
        if len(keys) == 1:
            conditions.append(_leaf(keys[0], value, columns))
            continue
        # `{"a OR b": [1, 2]}` is true where a is 1 or b is 2.
        if not isinstance(value, list) or len(value) != len(keys):
            raise ValueError(f"The filter '{key}' needs a list with one value for each of its {len(keys)} columns")
        conditions.append(f"({' OR '.join(_leaf(k, v, columns) for k, v in zip(keys, value))})")
    return " AND ".join(conditions) or "TRUE"


def from_sql(text: str, names: Iterable[str]) -> str:
    """The condition of a filter for a STORAGE_OPTIMIZED endpoint. Raises ValueError."""
    import sqlglot
    from sqlglot import exp

    columns = {name.lower(): name for name in names}
    allowed = (
        *(exp.And, exp.Or, exp.Not, exp.Paren, exp.EQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE),
        *(exp.In, exp.Like, exp.Is, exp.Null, exp.Between, exp.Neg, exp.Literal, exp.Boolean),
        *(exp.Column, exp.Identifier, exp.Bracket, exp.Dot, exp.Cast, exp.DataType),
        *(exp.StrToTime, exp.TsOrDsToTimestamp, exp.Timestamp),
    )
    try:
        tree = sqlglot.parse_one(text, dialect="databricks", into=exp.Condition)
    except sqlglot.errors.SqlglotError as e:
        raise ValueError(f"The filter is not a SQL condition: {str(e).splitlines()[0]}") from e

    def convert(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.Anonymous) and node.name.upper() == "TO_TIMESTAMP":
            return exp.cast(node.expressions[0], "TIMESTAMP")
        if not isinstance(node, allowed):
            raise ValueError(f"A filter cannot have '{node.sql(dialect='databricks')}'")
        if isinstance(node, (exp.StrToTime, exp.TsOrDsToTimestamp)):
            return exp.cast(node.this, "TIMESTAMP")
        if isinstance(node, exp.Column):
            path = [part.name for part in node.parts]
            if path[0].lower() not in columns:
                raise ValueError(f"The index has no column '{path[0]}'")
            found: exp.Expression = exp.column(columns[path[0].lower()], quoted=True)
            for field in path[1:]:
                found = exp.Dot(this=found, expression=exp.to_identifier(field, quoted=True))
            return found
        for name, child in list(node.args.items()):
            if isinstance(child, exp.Expression):
                node.set(name, convert(child))
            elif isinstance(child, list):
                node.set(name, [convert(one) if isinstance(one, exp.Expression) else one for one in child])
        return node

    return convert(tree).sql(dialect="duckdb")
