"""Translate Databricks SQL to DuckDB SQL.

Active when `MINILAKE_SQL_DIALECT=databricks`. sqlglot parses the statement as Databricks SQL and
writes it as DuckDB SQL. That alone gives wrong answers or errors where the two engines differ in
meaning, so this module changes the syntax tree in between:

- `_rewrite_*` functions replace a node whose DuckDB form is different.
- `_MACROS` are DuckDB macros for functions that DuckDB does not have, or that depend on the type
  of a value. DuckDB selects the version of a macro by argument type. It cannot do that for an
  aggregate such as `max(day)`, so there the translator selects the version (see `_Columns`).

A statement that cannot be translated safely raises `UnsupportedSQLError`. It never runs with a
part left out, except for storage options that have no meaning in DuckDB (`USING DELTA`,
`PARTITIONED BY`, `CLUSTER BY`, `TBLPROPERTIES`).
"""

import re
from functools import cached_property
from typing import Any, Callable, Dict, List, Optional

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

# Holds the new rows of an INSERT OVERWRITE, because its query can read the table it replaces.
OVERWRITE_TABLE = "__minilake_overwrite"

_MACROS = (
    # Arithmetic: division by zero is an error, and casts to an integer cut the fraction.
    """spark_div(a, b) AS CASE WHEN b = 0 THEN error('[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead.') ELSE a / b END""",
    """spark_int_div(a, b) AS CASE WHEN b = 0 THEN error('[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL instead.') ELSE CAST(trunc(a // b) AS BIGINT) END""",
    """spark_mod(a, b) AS CASE WHEN b = 0 THEN error('[REMAINDER_BY_ZERO] Remainder by zero. Use `try_mod` to tolerate divisor being 0 and return NULL instead.') ELSE a % b END""",
    # A DECIMAL keeps all its digits, and text must be a whole number.
    """spark_trunc(x) AS CASE WHEN x IS NULL THEN NULL WHEN typeof(x) LIKE 'DECIMAL%' THEN coalesce(CAST(trunc(TRY_CAST(x AS DECIMAL(38, 18))) AS BIGINT), CAST(trunc(TRY_CAST(x AS DOUBLE)) AS BIGINT)) WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN CAST(trunc(TRY_CAST(x AS DOUBLE)) AS BIGINT) WHEN typeof(x) = 'VARCHAR' AND NOT regexp_full_match(CAST(x AS VARCHAR), '\\s*[+-]?[0-9]+\\s*') THEN error('[CAST_INVALID_INPUT] The value ''' || CAST(x AS VARCHAR) || ''' of the type "STRING" cannot be cast to an integer because it is malformed. Use `try_cast` to tolerate malformed input and return NULL instead.') WHEN typeof(x) = 'TIMESTAMP' THEN CAST(floor(epoch(TRY_CAST(x AS TIMESTAMP))) AS BIGINT) ELSE CAST(x AS BIGINT) END""",
    # For TRY_CAST: the same, with NULL in place of an error.
    """spark_try_trunc(x) AS CASE WHEN x IS NULL THEN NULL WHEN typeof(x) LIKE 'DECIMAL%' THEN coalesce(TRY_CAST(trunc(TRY_CAST(x AS DECIMAL(38, 18))) AS BIGINT), TRY_CAST(trunc(TRY_CAST(x AS DOUBLE)) AS BIGINT)) WHEN typeof(x) IN ('DOUBLE', 'FLOAT') THEN TRY_CAST(trunc(TRY_CAST(x AS DOUBLE)) AS BIGINT) WHEN typeof(x) = 'VARCHAR' AND NOT regexp_full_match(CAST(x AS VARCHAR), '\\s*[+-]?[0-9]+\\s*') THEN NULL WHEN typeof(x) = 'TIMESTAMP' THEN TRY_CAST(floor(epoch(TRY_CAST(x AS TIMESTAMP))) AS BIGINT) ELSE TRY_CAST(x AS BIGINT) END""",
    """pmod(a, b) AS CASE WHEN spark_mod(a, b) < 0 THEN spark_mod(spark_mod(a, b) + b, b) ELSE spark_mod(a, b) END""",
    """bround(x) AS round_even(x, 0), (x, d) AS round_even(x, d)""",
    """e() AS exp(1)""",
    """rint(x) AS round_even(x, 0)""",
    """hypot(a, b) AS sqrt(a * a + b * b)""",
    """zeroifnull(x) AS coalesce(x, 0)""",
    """nullifzero(x) AS nullif(x, 0)""",
    """try_mod(a, b) AS CASE WHEN b = 0 THEN NULL ELSE a % b END""",
    """nanvl(a, b) AS CASE WHEN isnan(CAST(a AS DOUBLE)) THEN b ELSE a END""",
    """width_bucket(v, lo, hi, n) AS CAST(CASE WHEN lo < hi THEN greatest(0, least(n + 1, floor((v - lo) * n / (hi - lo)) + 1)) ELSE greatest(0, least(n + 1, floor((lo - v) * n / (lo - hi)) + 1)) END AS BIGINT)""",
    """format_number(x, d) AS format('{:,.' || CAST(d AS VARCHAR) || 'f}', CAST(x AS DOUBLE))""",
    # Dates: a date plus whole days is a date.
    """spark_add_days(x DATE, i INTERVAL) AS CAST(x + i AS DATE), (x TIMESTAMP, i INTERVAL) AS x + i, (x, i) AS x + i""",
    """spark_unix(x) AS CASE WHEN typeof(x) = 'VARCHAR' THEN CAST(floor(epoch(strptime(CAST(x AS VARCHAR), '%Y-%m-%d %H:%M:%S'))) AS BIGINT) ELSE CAST(floor(epoch(TRY_CAST(x AS TIMESTAMP))) AS BIGINT) END""",
    # Each date is the start plus n steps. Repeated steps would lose the end of the month.
    """spark_dates(a, b, s) AS list_filter(list_transform(range(len(generate_series(a, b, s)) + 1), lambda i: CAST(a + s * CAST(i AS INTEGER) AS DATE)), lambda v: CASE WHEN a <= b THEN v <= b ELSE v >= b END)""",
    """spark_sequence(a DATE, b DATE, s INTERVAL) AS spark_dates(a, b, s), (a TIMESTAMP, b TIMESTAMP, s INTERVAL) AS generate_series(a, b, s), (a, b, s) AS generate_series(a, b, s), (a DATE, b DATE) AS spark_dates(a, b, CASE WHEN a <= b THEN INTERVAL 1 DAY ELSE INTERVAL (-1) DAY END), (a, b) AS generate_series(a, b, CASE WHEN a <= b THEN 1 ELSE -1 END)""",
    """timestamp_seconds(x) AS CAST(to_timestamp(x) AS TIMESTAMP)""",
    """timestamp_millis(x) AS epoch_ms(CAST(x AS BIGINT))""",
    # Arrays and maps.
    """spark_item(x, i) AS CASE WHEN i < 0 OR i >= len(x) THEN error('[INVALID_ARRAY_INDEX] The index ' || CAST(i AS VARCHAR) || ' is out of bounds. The array has ' || CAST(len(x) AS VARCHAR) || ' elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.') ELSE x[i + 1] END""",
    """spark_get(x, i VARCHAR) AS x[i], (x, i BIGINT) AS spark_item(x, i)""",
    """spark_element(x, i) AS CASE WHEN i = 0 OR abs(i) > len(x) THEN error('[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index ' || CAST(i AS VARCHAR) || ' is out of bounds. The array has ' || CAST(len(x) AS VARCHAR) || ' elements. Use `try_element_at` to tolerate accessing element at invalid index and return NULL instead.') ELSE x[i] END""",
    """get(x, i) AS CASE WHEN i < 0 THEN NULL ELSE x[i + 1] END""",
    """spark_position(x, v) AS CASE WHEN x IS NULL OR v IS NULL THEN NULL ELSE coalesce(list_position(x, v), 0) END""",
    """spark_distinct(x) AS list_filter(x, lambda v, i: list_position(x, v) = i)""",
    """spark_intersect(a, b) AS CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE spark_distinct(list_filter(a, lambda v: list_position(b, v) IS NOT NULL)) END""",
    """spark_except(a, b) AS CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE spark_distinct(list_filter(a, lambda v: list_position(b, v) IS NULL)) END""",
    """array_union(a, b) AS CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE spark_distinct(list_concat(a, b)) END""",
    """arrays_overlap(a, b) AS CASE WHEN a IS NULL OR b IS NULL THEN NULL WHEN list_has_any(a, b) THEN true WHEN len(a) > 0 AND len(b) > 0 AND (list_position(a, NULL) IS NOT NULL OR list_position(b, NULL) IS NOT NULL) THEN NULL ELSE false END""",
    """array_repeat(x, n) AS list_transform(range(n), lambda i: x)""",
    """spark_reverse(x VARCHAR) AS reverse(x), (x) AS list_reverse(x)""",
    """spark_or_null(x) AS CASE WHEN x IS NULL OR len(x) = 0 THEN [NULL] ELSE x END""",
    """spark_str_to_map(x, pair, kv) AS map_from_entries(list_transform(string_split_regex(x, pair), lambda p: {'key': string_split_regex(p, kv)[1], 'value': string_split_regex(p, kv)[2]}))""",
    """str_to_map(x) AS spark_str_to_map(x, ',', ':'), (x, pair) AS spark_str_to_map(x, pair, ':'), (x, pair, kv) AS spark_str_to_map(x, pair, kv)""",
    # Strings. These are SQL and not Python functions, because DuckDB needs numpy for those.
    """conv(x, b, t) AS upper(to_base(list_reduce(list_transform(string_split(lower(CAST(x AS VARCHAR)), ''), lambda c: CASE WHEN strpos('0123456789abcdefghijklmnopqrstuvwxyz', c) NOT BETWEEN 1 AND b THEN error('conv(): not a number in base ' || CAST(b AS VARCHAR)) ELSE CAST(strpos('0123456789abcdefghijklmnopqrstuvwxyz', c) - 1 AS BIGINT) END), lambda n, c: n * b + c, CAST(0 AS BIGINT)), t))""",
    """crc32(x) AS xor(list_reduce(list_transform(range(octet_length(encode(x))), lambda i: CAST('0x' || substr(hex(encode(x)), 2 * i + 1, 2) AS BIGINT)), lambda c, b: list_reduce(range(8), lambda r, k: CASE WHEN r & 1 = 1 THEN xor(r >> 1, 3988292384) ELSE r >> 1 END, xor(c, b)), CAST(4294967295 AS BIGINT)), 4294967295)""",
    """spark_words(x) AS CASE WHEN x IS NULL THEN CAST([] AS VARCHAR[]) WHEN typeof(x) LIKE '%[]' THEN list_filter(TRY_CAST(x AS VARCHAR[]), lambda v: v IS NOT NULL) ELSE [CAST(x AS VARCHAR)] END""",
    """substring_index(s, d, n) AS CASE WHEN n = 0 OR d = '' THEN '' WHEN n > 0 THEN array_to_string(string_split(s, d)[1:n], d) ELSE array_to_string(list_reverse(list_reverse(string_split(s, d))[1:-n]), d) END""",
    """find_in_set(x, s) AS CASE WHEN x IS NULL OR s IS NULL THEN NULL WHEN contains(x, ',') THEN 0 ELSE coalesce(list_position(string_split(s, ','), x), 0) END""",
    """spark_overlay(s, r, p) AS left(s, p - 1) || r || substr(s, p + length(r)), (s, r, p, n) AS left(s, p - 1) || r || substr(s, p + n)""",
    """assert_true(x) AS CASE WHEN x THEN NULL ELSE error('[USER_RAISED_EXCEPTION] assert_true failed') END, (x, m) AS CASE WHEN x THEN NULL ELSE error('[USER_RAISED_EXCEPTION] ' || m) END""",
    """spark_typeof(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(lower(typeof(x)), 'varchar', 'string', 'g'), '\\binteger\\b', 'int', 'g'), '\\bblob\\b', 'binary', 'g'), '^([a-z]+)\\[\\]$', 'array<\\1>')""",
)


class UnsupportedSQLError(ValueError):
    """The statement is valid for Databricks, or close to it, but has no safe DuckDB form."""


def prepare_connection(conn: Any) -> None:
    """Add the functions that translated SQL uses, and set the time zone to the Databricks default."""
    conn.execute("SET TimeZone = 'UTC'")
    for macro in _MACROS:
        conn.execute(f"CREATE OR REPLACE TEMP MACRO {macro}")


# --- small helpers -----------------------------------------------------------------------------


def _call(name: str, *args: Any) -> exp.Expression:
    """A function call on copies of the arguments, so that no node leaves its old parent."""
    return exp.Anonymous(this=name, expressions=[exp.convert(arg, copy=True) for arg in args])


def _cast(node: exp.Expression, to: str) -> exp.Expression:
    return exp.Cast(this=node, to=exp.DataType.build(to, dialect="duckdb"))


def _literal_number(node: Optional[exp.Expression]) -> Optional[float]:
    if isinstance(node, exp.Neg):
        value = _literal_number(node.this)
        return None if value is None else -value
    return float(node.name) if isinstance(node, exp.Literal) and not node.is_string else None


def _replace_names(body: exp.Expression, names: Dict[str, exp.Expression]) -> exp.Expression:
    """Replace lambda parameters in a lambda body."""

    def swap(node: exp.Expression) -> exp.Expression:
        if isinstance(node, (exp.Column, exp.Identifier)) and not (isinstance(node, exp.Column) and node.table):
            return names.get(node.name.lower(), node)
        return node

    return body.copy().transform(swap)


def _lambda(function: exp.Expression, count: int) -> tuple[List[str], exp.Expression]:
    if not isinstance(function, exp.Lambda) or len(function.expressions) != count:
        raise UnsupportedSQLError(f"Expected a lambda function with {count} parameters")
    return [param.name.lower() for param in function.expressions], function.this


def _has_aggregate(node: exp.Expression) -> bool:
    return node.find(exp.AggFunc) is not None


class _Columns:
    """The column types of the tables in a statement, as far as the names alone tell them."""

    _MAP_FUNCTIONS = {
        "map_concat",
        "map_filter",
        "map_from_entries",
        "str_to_map",
        "transform_keys",
        "transform_values",
    }
    _SAME_TYPE = (exp.Max, exp.Min, exp.First, exp.Last, exp.AnyValue, exp.Paren, exp.Coalesce)
    _DATES = (exp.CurrentDate, exp.TsOrDsToDate, exp.TsOrDsAdd, exp.AddMonths, exp.LastDay, exp.DateTrunc, exp.Date)

    def __init__(self, tree: exp.Expression, lookup: Callable[[str], Dict[str, str]]):
        self._lookup = lookup
        self._tables: List[str] = []  # collected now, because the tree changes later
        local = {cte.alias.lower() for cte in tree.find_all(exp.CTE)}
        for table in tree.find_all(exp.Table):
            if table.name and (table.db or table.name.lower() not in local):
                source = exp.table_(table.name, db=table.db or None, catalog=table.catalog or None, quoted=True)
                self._tables.append(source.sql(dialect="duckdb"))

    @cached_property
    def types(self) -> Dict[str, str]:
        """Read from the tables on the first use. Most statements do not need it."""
        found = [self._lookup(table) for table in self._tables]
        return {name.lower(): kind.upper() for columns in found for name, kind in columns.items()}

    def is_map(self, node: exp.Expression) -> bool:
        if isinstance(node, exp.Column):
            return self.types.get(node.name.lower(), "").startswith("MAP(")
        if isinstance(node, exp.Anonymous):
            return node.name.lower() in self._MAP_FUNCTIONS
        return isinstance(node, (exp.Map, exp.VarMap, exp.MapFromEntries, exp.MapCat))

    def is_date(self, node: exp.Expression) -> bool:
        if isinstance(node, exp.Column):
            return self.types.get(node.name.lower()) == "DATE"
        if isinstance(node, self._SAME_TYPE):
            return self.is_date(node.this)
        if isinstance(node, exp.Cast):
            return node.to.is_type("date")
        return isinstance(node, self._DATES)


# --- expressions -------------------------------------------------------------------------------

_TIMESTAMPS = {exp.DataType.Type.TIMESTAMPTZ, exp.DataType.Type.TIMESTAMPLTZ}
_INTEGERS = {exp.DataType.Type.TINYINT, exp.DataType.Type.SMALLINT, exp.DataType.Type.INT, exp.DataType.Type.BIGINT}
_DATE_UNITS = {"DAY", "DAYS", "WEEK", "WEEKS", "MONTH", "MONTHS", "QUARTER", "QUARTERS", "YEAR", "YEARS"}
_TRUNC_UNITS = {"MM": "MONTH", "MON": "MONTH", "YYYY": "YEAR", "YY": "YEAR", "Q": "QUARTER", "DD": "DAY"}


def _rewrite_type(node: exp.DataType) -> Optional[exp.Expression]:
    # MiniLake stores a Databricks TIMESTAMP as a DuckDB TIMESTAMP in UTC.
    if node.this in _TIMESTAMPS:
        node.set("this", exp.DataType.Type.TIMESTAMPNTZ)
    return None


def duckdb_type(kind: exp.DataType) -> str:
    """The DuckDB name of a Databricks type."""
    kind = kind.copy()
    for part in kind.find_all(exp.DataType):
        _rewrite_type(part)
    return kind.sql(dialect="duckdb")


def duckdb_date_format(java: str) -> str:
    """`yyyy-MM-dd` as `%Y-%m-%d`."""
    call = sqlglot.parse_one(
        f"to_timestamp(x, {exp.Literal.string(java).sql(dialect='databricks')})", read="databricks"
    )
    _rewrite_format(call)
    return sqlglot.parse_one(call.sql(dialect="duckdb"), read="duckdb").find(exp.Literal).name


def _rewrite_cast(node: exp.Cast) -> Optional[exp.Expression]:
    if node.to.this in (exp.DataType.Type.TIMESTAMP, *_TIMESTAMPS) and _literal_number(node.this) is not None:
        return _call("timestamp_seconds", node.this)
    if node.to.this in _INTEGERS:
        value = node.this
        if isinstance(value, exp.Literal) and value.is_string:
            plain = re.fullmatch(r"\s*[+-]?\d+\s*", value.name) is not None
        else:
            plain = isinstance(value, (exp.Literal, exp.Null))
        if not plain:
            node.set("this", _call("spark_try_trunc" if isinstance(node, exp.TryCast) else "spark_trunc", value))
        elif value.is_number and "." in value.name:
            node.set("this", _call("trunc", node.this))
    return None


def _rewrite_division(node: exp.Binary) -> Optional[exp.Expression]:
    # A divisor that is a number, and not zero, needs no check.
    if _literal_number(node.expression) and not isinstance(node, exp.IntDiv):
        return None
    name = {exp.Div: "spark_div", exp.IntDiv: "spark_int_div", exp.Mod: "spark_mod"}[type(node)]
    return _call(name, node.left, node.right)


def _rewrite_add(node: exp.Binary, columns: "_Columns") -> Optional[exp.Expression]:
    """`date + INTERVAL 1 DAY` is a date on Databricks and a timestamp on DuckDB."""
    interval = node.expression
    if not isinstance(interval, exp.Interval) or str(interval.args.get("unit", "")).upper() not in _DATE_UNITS:
        return None
    if _has_aggregate(node.this):
        return _cast(node.copy(), "DATE") if columns.is_date(node.this) else None
    if isinstance(node, exp.Sub):
        interval = exp.Neg(this=interval.copy())
    return _call("spark_add_days", node.this, interval)


def _rewrite_sequence(node: exp.GenerateSeries, columns: "_Columns") -> exp.Expression:
    args = [node.args[key].copy() for key in ("start", "end", "step") if node.args.get(key)]
    if not any(_has_aggregate(arg) for arg in args):
        return _call("spark_sequence", *args)
    if not columns.is_date(args[0]):
        return _call("generate_series", *args)
    if len(args) == 2:
        args.append(exp.Interval(this=exp.Literal.string("1"), unit=exp.var("DAY")))
    return _call("spark_dates", *args)


def _rewrite_reverse(node: exp.Reverse) -> exp.Expression:
    if node.find(exp.ArrayAgg, exp.ArrayUniqueAgg):
        return _call("list_reverse", node.this)
    return _call("spark_reverse", node.this)


def _rewrite_to_date(node: exp.Expression) -> exp.Expression:
    return _cast(node.copy(), "DATE")


def _rewrite_to_timestamp(node: exp.Expression) -> exp.Expression:
    return _cast(node.copy(), "TIMESTAMP")


def _rewrite_trunc(node: exp.Expression) -> exp.Expression:
    unit = node.args["unit"]
    if not isinstance(unit, (exp.Literal, exp.Var)):
        raise UnsupportedSQLError("The unit of trunc() and date_trunc() must be a literal")
    name = _TRUNC_UNITS.get(unit.name.upper(), unit.name.upper())
    is_date = isinstance(node, exp.DateTrunc)
    value = _cast(node.this.copy(), "DATE" if is_date else "TIMESTAMP")
    return _cast(_call("date_trunc", exp.Literal.string(name), value), "DATE" if is_date else "TIMESTAMP")


def _rewrite_group(node: exp.Group) -> None:
    """`GROUP BY a, b WITH ROLLUP` is the old form of `GROUP BY ROLLUP (a, b)`."""
    for key in ("rollup", "cube"):
        for group in node.args.get(key) or []:
            if not group.expressions:
                group.set("expressions", [column.copy() for column in node.expressions])
                node.set("expressions", [])


def _rewrite_values(node: exp.Values) -> None:
    """The columns of `VALUES` are `col1`, `col2`, ... on Databricks, and `col0`, `col1`, ... on DuckDB."""
    alias = node.args.get("alias")
    if isinstance(node.parent, exp.Insert) or (alias and alias.columns) or not node.expressions:
        return
    row = node.expressions[0]
    width = len(row.expressions) if isinstance(row, exp.Tuple) else 1
    names = [exp.to_identifier(f"col{i + 1}") for i in range(width)]
    node.set("alias", exp.TableAlias(this=alias.this.copy() if alias else exp.to_identifier("__values"), columns=names))


def _rewrite_unix(node: exp.StrToUnix) -> exp.Expression:
    layout = node.args.get("format")
    if layout is None or layout.name.replace("strict", "") == "%Y-%m-%d %H:%M:%S":
        return _call("spark_unix", node.this)
    return _cast(node.copy(), "BIGINT")


def _rewrite_bracket(node: exp.Bracket, columns: "_Columns") -> Optional[exp.Expression]:
    """`x[i]` counts from 0 for an array. For a map or a struct, `i` is a key."""
    if len(node.expressions) != 1 or isinstance(node.expressions[0], exp.Slice):
        return None
    key = node.expressions[0]
    if (isinstance(key, exp.Literal) and key.is_string) or columns.is_map(node.this):
        return None
    if node.args.get("source_offset"):  # element_at() and try_element_at()
        number = _literal_number(key) is not None and not node.args.get("safe")
        return _call("spark_element", node.this, key) if number else None
    return _call("spark_item" if _has_aggregate(key) else "spark_get", node.this, key)


def _rewrite_json_path(node: exp.JSONExtract) -> Optional[exp.Expression]:
    if not node.args.get("variant_extract"):
        return None
    return exp.JSONExtractScalar(this=node.this.copy(), expression=node.expression.copy())


def _rewrite_from_json(node: exp.FromJson) -> exp.Expression:
    schema = node.args.get("expression")
    if not (isinstance(schema, exp.Literal) and schema.is_string):
        raise UnsupportedSQLError("The schema of from_json() must be a string literal")
    text = schema.name
    if not re.match(r"\s*(array|map|struct)\s*<", text, re.IGNORECASE):
        text = f"STRUCT<{text}>"
    kind = exp.DataType.build(text, dialect="databricks")
    for part in kind.find_all(exp.DataType):
        _rewrite_type(part)
    json = exp.TryCast(this=node.this.copy(), to=exp.DataType.build("JSON"))
    return exp.TryCast(this=json, to=kind)


def _rewrite_format(node: exp.Expression) -> None:
    """Java quotes text in a date format: `yyyy-MM-dd'T'HH`. strftime has no quotes."""
    layout = node.args.get("format")
    if isinstance(layout, exp.Literal) and "'" in layout.name:
        parts = re.split(r"'((?:[^']|'')*)'", layout.name)
        if any("%" in quoted for quoted in parts[1::2]):
            raise UnsupportedSQLError("This quoted text in a date format is not available")
        parts[1::2] = [quoted or "'" for quoted in parts[1::2]]
        node.set("format", exp.Literal.string("".join(parts)))


def _rewrite_to_char(node: exp.ToChar) -> Optional[exp.Expression]:
    layout = node.args.get("format")
    if layout is None:
        return None
    if not isinstance(layout, exp.Literal) or re.search(r"[09]", layout.name):
        raise UnsupportedSQLError("to_char() is available only for dates, with a literal format")
    sample = sqlglot.parse_one(f"date_format(x, {layout.sql(dialect='databricks')})", read="databricks")
    sample.find(exp.Column).replace(node.this.copy())
    _rewrite_format(sample)
    return sample


def _to_number(value: exp.Expression, layout: exp.Expression, kind: type) -> exp.Expression:
    scale = (
        len(re.findall(r"[09]", re.split(r"[.D]", layout.name, maxsplit=1)[1]))
        if re.search(r"[.D]", layout.name)
        else 0
    )
    digits = _call("regexp_replace", value, exp.Literal.string("[$,]"), exp.Literal.string(""), exp.Literal.string("g"))
    return kind(this=digits, to=exp.DataType.build(f"DECIMAL(38, {scale})"))


def _rewrite_interval(node: exp.Interval) -> Optional[exp.Expression]:
    """`INTERVAL '1 2:30:00' DAY TO SECOND`: write the units in the text."""
    span = node.args.get("unit")
    if not isinstance(span, exp.IntervalSpan):
        return None
    units, text = span.sql().upper(), node.name
    if match := units == "YEAR TO MONTH" and re.fullmatch(r"(\d+)-(\d+)", text):
        text = f"{match[1]} years {match[2]} months"
    elif match := units.startswith("DAY TO") and re.fullmatch(r"(\d+) (\d+)(:\d+)?(:[\d.]+)?", text):
        text = f"{match[1]} days {match[2]}{match[3] or ':00'}{match[4] or ':00'}"
    elif not (units in ("HOUR TO SECOND", "HOUR TO MINUTE") and re.fullmatch(r"\d+:\d+(:[\d.]+)?", text)):
        raise UnsupportedSQLError(f"The interval '{text}' {units} is not available")
    return exp.Interval(this=exp.Literal.string(text))


def _rewrite_ignore_nulls(node: exp.IgnoreNulls) -> Optional[exp.Expression]:
    """DuckDB has IGNORE NULLS only for window functions, and not for `first` and `last`."""
    function = node.this
    if isinstance(node.parent, exp.Window):
        names = {exp.First: exp.FirstValue, exp.Last: exp.LastValue}
        if type(function) in names:
            return exp.IgnoreNulls(this=names[type(function)](this=function.this.copy()))
    elif isinstance(function, exp.Last):
        value = function.this
        return exp.Filter(this=function.copy(), expression=exp.Where(this=value.copy().is_(exp.null()).not_()))
    return None


def _rewrite_concat_ws(node: exp.ConcatWs) -> Optional[exp.Expression]:
    separator, *values = node.expressions
    values = [value for value in values if not isinstance(value, exp.Null)]
    if not values:
        return exp.Literal.string("")
    words = [_call("spark_words", value) for value in values]
    return _call("array_to_string", words[0] if len(words) == 1 else _call("list_concat", *words), separator)


def _rewrite_transform(node: exp.Expression) -> Optional[exp.Expression]:
    """The second parameter of a lambda is the position. DuckDB counts it from 1."""
    function = node.expression
    if isinstance(function, exp.Lambda) and len(function.expressions) == 2:
        index = function.expressions[1]
        position = exp.Paren(this=exp.Sub(this=index.copy(), expression=exp.Literal.number(1)))
        function.set("this", _replace_names(function.this, {index.name.lower(): position}))
    return None


def _rewrite_like(node: exp.Binary) -> Optional[exp.Expression]:
    """`\\` is the default escape character of LIKE on Databricks. DuckDB has no default."""
    pattern = node.expression
    if isinstance(node.parent, exp.Escape) or not isinstance(pattern, exp.Literal) or "\\" not in pattern.name:
        return None
    return exp.Escape(this=node.copy(), expression=exp.Literal.string("\\"))


def _rewrite_split(node: exp.Expression) -> None:
    limit = node.args.get("limit")
    if limit is not None:
        if (_literal_number(limit) or 1) > 0:
            raise UnsupportedSQLError("split() with a limit is not available")
        node.set("limit", None)


def _rewrite_array_sort(node: exp.Expression) -> None:
    if node.expression is not None and isinstance(node.expression, exp.Lambda):
        raise UnsupportedSQLError("array_sort() with a comparator is not available")


def _rewrite_table(node: exp.Table) -> None:
    """The column of `range()` is `id` on Databricks, and `range` on DuckDB."""
    if isinstance(node.this, exp.GenerateSeries) or (
        isinstance(node.this, exp.Func) and node.this.name.lower() == "range"
    ):
        alias = node.args.get("alias")
        if not (alias and alias.columns):
            name = alias.this.copy() if alias and alias.this else exp.to_identifier("range")
            node.set("alias", exp.TableAlias(this=name, columns=[exp.to_identifier("id")]))


def _rewrite_reduce(node: exp.Reduce) -> Optional[exp.Expression]:
    finish = node.args.get("finish")
    if finish is None:
        return None
    (name,), body = _lambda(finish, 1)
    bare = node.copy()
    bare.set("finish", None)
    return exp.Paren(this=_replace_names(body, {name: bare}))


def _rewrite_zip_with(node: exp.ZipWith) -> exp.Expression:
    names, body = _lambda(node.args["function"], 2)
    pair = exp.to_identifier("__pair")
    parts = {name: _call("struct_extract_at", pair, i + 1) for i, name in enumerate(names)}
    zipped = _call("list_zip", node.this, node.expression)
    return _call("list_transform", zipped, exp.Lambda(this=_replace_names(body, parts), expressions=[pair]))


def _map_lambda(name: str, node: exp.Anonymous) -> exp.Expression:
    """`map_filter`, `transform_keys` and `transform_values`: work on the entries of the map."""
    source, function = node.expressions
    names, body = _lambda(function, 2)
    entry = exp.to_identifier("__entry")
    key, value = (_call("struct_extract", entry, exp.Literal.string(part)) for part in ("key", "value"))
    body = _replace_names(body, {names[0]: key, names[1]: value})
    entries = _call("map_entries", source)
    if name == "map_filter":
        changed = _call("list_filter", entries, exp.Lambda(this=body, expressions=[entry]))
    else:
        pair = (body, value.copy()) if name == "transform_keys" else (key.copy(), body)
        row = _call(
            "struct_pack",
            *(exp.PropertyEQ(this=exp.to_identifier(k), expression=v) for k, v in zip(("key", "value"), pair)),
        )
        changed = _call("list_transform", entries, exp.Lambda(this=row, expressions=[entry]))
    return _call("map_from_entries", changed)


def _rewrite_function(node: exp.Anonymous) -> Optional[exp.Expression]:
    """Functions that sqlglot does not know, and that are more than a macro."""
    name, args = node.name.lower(), node.expressions
    if name in ("map_filter", "transform_keys", "transform_values") and len(args) == 2:
        return _map_lambda(name, node)
    if name == "isnull":
        return exp.Paren(this=exp.Is(this=args[0].copy(), expression=exp.Null()))
    if name == "isnotnull":
        return exp.Paren(this=exp.Not(this=exp.Is(this=args[0].copy(), expression=exp.Null())))
    if name in ("some", "every"):
        return _call("bool_or" if name == "some" else "bool_and", args[0])
    if name == "weekday":
        return exp.Paren(
            this=exp.Sub(this=_call("isodow", _cast(args[0].copy(), "DATE")), expression=exp.Literal.number(1))
        )
    if name == "forall":
        (item,), body = _lambda(args[1], 1)
        misses = exp.Lambda(this=exp.Not(this=exp.Paren(this=body.copy())), expressions=[exp.to_identifier(item)])
        return exp.Paren(
            this=exp.EQ(this=_call("len", _call("list_filter", args[0], misses)), expression=exp.Literal.number(0))
        )
    if name == "try_to_timestamp" and len(args) == 1:
        return exp.TryCast(this=args[0].copy(), to=exp.DataType.build("TIMESTAMP", dialect="duckdb"))
    if name == "try_to_number" and len(args) == 2:
        return _to_number(args[0], args[1], exp.TryCast)
    if name == "url_encode":
        return _call("replace", node, exp.Literal.string("%20"), exp.Literal.string("+"))
    if name in ("xxhash64", "input_file_name", "monotonically_increasing_id"):
        raise UnsupportedSQLError(f"The function {name}() is not available")
    return None


def _try(operator: type) -> Callable[[exp.Expression], exp.Expression]:
    return lambda node: _call("TRY", operator(this=node.this.copy(), expression=node.expression.copy()))


_REWRITES: Dict[type, Callable[[Any], Optional[exp.Expression]]] = {
    exp.DataType: _rewrite_type,
    exp.Cast: _rewrite_cast,
    exp.TryCast: _rewrite_cast,
    exp.Div: _rewrite_division,
    exp.IntDiv: _rewrite_division,
    exp.Mod: _rewrite_division,
    exp.SafeAdd: _try(exp.Add),
    exp.SafeSubtract: _try(exp.Sub),
    exp.SafeMultiply: _try(exp.Mul),
    exp.TsOrDsAdd: _rewrite_to_date,
    exp.AddMonths: _rewrite_to_date,
    exp.DateFromUnixDate: _rewrite_to_date,
    exp.TimestampAdd: _rewrite_to_timestamp,
    exp.DateAdd: _rewrite_to_timestamp,
    exp.DateTrunc: _rewrite_trunc,
    exp.TimestampTrunc: _rewrite_trunc,
    exp.StrToUnix: _rewrite_unix,
    exp.CurrentTimestamp: lambda node: _cast(node.copy(), "TIMESTAMP"),
    exp.JSONExtract: _rewrite_json_path,
    exp.FromJson: _rewrite_from_json,
    exp.ConcatWs: _rewrite_concat_ws,
    exp.Transform: _rewrite_transform,
    exp.ArrayFilter: _rewrite_transform,
    exp.Reduce: _rewrite_reduce,
    exp.ZipWith: _rewrite_zip_with,
    exp.ArrayDistinct: lambda node: _call("spark_distinct", node.this),
    exp.ArrayIntersect: lambda node: _call("spark_intersect", *(arg.copy() for arg in node.expressions)),
    exp.ArrayExcept: lambda node: _call("spark_except", node.this, node.expression),
    exp.Reverse: _rewrite_reverse,
    exp.Typeof: lambda node: _call("spark_typeof", node.this),
    exp.Overlay: lambda node: _call(
        "spark_overlay",
        *(node.args[key].copy() for key in ("this", "expression", "from_", "for_") if node.args.get(key)),
    ),
    exp.Like: _rewrite_like,
    exp.ILike: _rewrite_like,
    exp.Split: _rewrite_split,
    exp.RegexpSplit: _rewrite_split,
    exp.ArraySort: _rewrite_array_sort,
    exp.RegexpSubstr: lambda node: _call(
        "nullif", _call("regexp_extract", node.this, node.expression), exp.Literal.string("")
    ),
    exp.ArrayPosition: lambda node: _call("spark_position", node.this, node.expression),
    # arg_max() skips a row with a NULL value. max_by() does not.
    exp.ArgMax: lambda node: _call("arg_max_null", node.this, node.expression),
    exp.ArgMin: lambda node: _call("arg_min_null", node.this, node.expression),
    exp.Uuid: lambda node: _cast(node.copy(), "VARCHAR"),
    exp.Table: _rewrite_table,
    exp.TimeToStr: _rewrite_format,
    exp.StrToTime: _rewrite_format,
    exp.TsOrDsToDate: _rewrite_format,
    exp.UnixToStr: _rewrite_format,
    exp.ToChar: _rewrite_to_char,
    exp.ToNumber: lambda node: (
        _to_number(node.this, node.args["format"], exp.Cast) if node.args.get("format") else None
    ),
    exp.Interval: _rewrite_interval,
    exp.IgnoreNulls: _rewrite_ignore_nulls,
    exp.AtTimeZone: lambda node: exp.AtTimeZone(
        this=exp.AtTimeZone(this=node.this.copy(), zone=exp.Literal.string("UTC")), zone=node.args["zone"].copy()
    ),
    exp.MapContainsKey: lambda node: _call("map_contains", node.this, node.args["key"]),
    exp.Monthname: lambda node: _call("left", node, 3),
    exp.Dayname: lambda node: _call("left", node, 3),
    exp.Elt: lambda node: exp.Bracket(
        this=exp.Array(expressions=[value.copy() for value in node.expressions]),
        expressions=[node.this.copy()],
        offset=1,
    ),
    exp.Group: _rewrite_group,
    exp.Values: _rewrite_values,
    exp.Anonymous: _rewrite_function,
}


# --- generators: one row in, many rows out -----------------------------------------------------


def _generator_columns(node: exp.Expression, names: List[str], columns: _Columns) -> Optional[List[exp.Expression]]:
    """The projections that replace a generator, or None if sqlglot already writes it correctly."""

    def unnest(value: exp.Expression) -> exp.Expression:
        return _call("UNNEST", value)

    def named(values: List[exp.Expression], defaults: List[str]) -> List[exp.Expression]:
        if names and len(names) != len(values):
            raise UnsupportedSQLError(f"The function returns {len(values)} columns, but there are {len(names)} names")
        return [exp.alias_(value, name, quoted=True) for value, name in zip(values, names or defaults)]

    if isinstance(node, (exp.Explode, exp.ExplodeOuter)) and not isinstance(
        node, (exp.Posexplode, exp.PosexplodeOuter)
    ):
        outer = isinstance(node, exp.ExplodeOuter)
        source = node.this.copy()
        if len(names) == 2 or columns.is_map(source):
            parts = [_call(part, source) for part in ("map_keys", "map_values")]
            return named([unnest(_call("spark_or_null", part) if outer else part) for part in parts], ["key", "value"])
        return named([unnest(_call("spark_or_null", source) if outer else source)], ["col"])
    if isinstance(node, exp.Inline):
        if not names:
            # The names are the field names of the struct, which only DuckDB knows.
            depth = exp.PropertyEQ(this=exp.to_identifier("max_depth"), expression=exp.Literal.number(2))
            return [_call("UNNEST", node.this, depth)]
        item = exp.to_identifier("__row")
        fields = [
            exp.Lambda(this=_call("struct_extract_at", item, i + 1), expressions=[item.copy()])
            for i in range(len(names))
        ]
        return named([unnest(_call("list_transform", node.this, field)) for field in fields], [])
    if isinstance(node, exp.Stack):
        rows = _literal_number(node.this)
        if not rows:
            raise UnsupportedSQLError("The number of rows of stack() must be a literal")
        width = -(-len(node.expressions) // int(rows))
        cells = [value.copy() for value in node.expressions]
        cells += [exp.Null() for _ in range(width * int(rows) - len(cells))]
        values = [unnest(exp.Array(expressions=cells[column::width])) for column in range(width)]
        return named(values, [f"col{column}" for column in range(width)])
    if isinstance(node, exp.Anonymous) and node.name.lower() == "json_tuple":
        source, *fields = node.expressions
        values = [_call("json_extract_string", source, exp.Literal.string(f"$.{field.name}")) for field in fields]
        return named(values, [f"c{i}" for i in range(len(values))])
    return None


def _expand_generators(select: exp.Select, columns: _Columns) -> None:
    projections: List[exp.Expression] = []
    for item in select.expressions:
        names: List[str] = []
        node = item
        if isinstance(item, exp.Aliases):
            node, names = item.this, [name.name for name in item.expressions]
        elif isinstance(item, exp.Alias):
            node, names = item.this, [item.alias]
        projections += _generator_columns(node, names, columns) or [item]
    select.set("expressions", projections)

    for lateral in list(select.args.get("laterals") or []):
        alias = lateral.args.get("alias")
        names = [column.name for column in alias.columns] if alias else []
        generator = lateral.this
        if lateral.args.get("outer") and type(generator) is exp.Explode:
            generator = exp.func("explode_outer", generator.this.copy(), dialect="databricks")
        values = _generator_columns(generator, names, columns)
        if values is None:
            continue
        source = exp.Lateral(this=exp.Subquery(this=exp.Select(expressions=values)))
        source.set("alias", exp.TableAlias(this=alias.this.copy() if alias and alias.this else None))
        if lateral.args.get("outer"):
            join = exp.Join(this=source, side="LEFT", on=exp.true())
        else:
            join = exp.Join(this=source, kind="CROSS")
        select.append("joins", join)
        lateral.pop()


# --- column names ------------------------------------------------------------------------------

_NAMED = (exp.Alias, exp.Aliases, exp.Column, exp.Star, exp.Subquery)
_DATE_TYPES = {exp.DataType.Type.DATE, exp.DataType.Type.TIMESTAMP, *_TIMESTAMPS}
_GENERATORS = (exp.Explode, exp.ExplodeOuter, exp.Posexplode, exp.PosexplodeOuter, exp.Inline, exp.Stack)


def _expands(node: exp.Expression) -> bool:
    """True for `struct(*)` and similar, where one item in the text is many columns."""
    return any(not isinstance(star.parent, exp.Count) for star in node.find_all(exp.Star))


def _name_columns(select: exp.Select) -> None:
    """Give a column with no alias the name that Databricks gives it, such as `count(1)`."""
    projections = []
    for item in select.expressions:
        generator = isinstance(item, _GENERATORS) or (
            isinstance(item, exp.Anonymous) and item.name.lower() == "json_tuple"
        )
        field = isinstance(item, exp.Dot) and not item.find(exp.Func)
        if isinstance(item, _NAMED) or field or generator or _expands(item):
            projections.append(item)
            continue
        name = _spark_name(item)
        # A plain word could hide a real column with the same name.
        projections.append(item if re.fullmatch(r"[A-Za-z_]\w*", name) else exp.alias_(item.copy(), name, quoted=True))
    select.set("expressions", projections)


def _in_parens(node: exp.Expression) -> bool:
    """Databricks puts parentheses around an operator in a column name, but not around these."""
    return isinstance(node, exp.Connector) or (
        isinstance(node, exp.Binary) and not isinstance(node, (exp.Dot, exp.PropertyEQ, exp.Func, exp.Like, exp.ILike))
    )


def _spark_name(node: exp.Expression) -> str:
    root = exp.Paren(this=node.copy())
    typed_literals = False
    for part in reversed(list(root.walk())):
        inside = isinstance(part.parent, exp.Paren)
        if isinstance(part, exp.Literal) and part.is_string and not isinstance(part.parent, exp.Interval):
            part.replace(exp.Var(this=part.name))
        elif isinstance(part, exp.Identifier):
            part.set("quoted", False)
        elif isinstance(part, exp.Cast) and isinstance(part.this, exp.Var) and part.to.this in _DATE_TYPES:
            part.replace(exp.var(f"{part.to.sql(dialect='databricks')} '{part.this.name}'"))
            typed_literals = True
        elif isinstance(part, exp.Not) and isinstance(part.this.unnest(), exp.Is):
            text = part.this.unnest().this.sql(dialect="databricks", normalize_functions="lower")
            part.replace(exp.var(f"({text} IS NOT NULL)"))
        elif isinstance(part, exp.DPipe):
            part.replace(_call("concat", part.left, part.right))
        elif _in_parens(part) and not inside:
            parent, key, index = part.parent, part.arg_key, part.index
            parent.set(key, exp.Paren(this=part), index)
        elif isinstance(part, exp.Count) and isinstance(part.this, exp.Star):
            part.set("this", exp.Literal.number(1))
        elif isinstance(part, exp.Boolean):
            part.replace(exp.var(str(part.this).lower()))
    name = (root if _in_parens(root.this) else root.this).sql(
        dialect="databricks", normalize_functions="lower", comments=False
    )
    name = name.replace(" DIV ", " div ").replace("EXTRACT(", "extract(")
    return name if typed_literals or "INTERVAL" in name else name.replace("'", "")


# --- statements --------------------------------------------------------------------------------

# Databricks storage options. They change how files are stored, not what a query returns.
_STORAGE_PROPERTIES = (
    exp.FileFormatProperty,
    exp.PartitionedByProperty,
    exp.Cluster,
    exp.SchemaCommentProperty,
)


_OPERATORS = (exp.Binary, exp.Unary, exp.Between, exp.In)
_ATOMS = (exp.Anonymous, exp.Cast, exp.AggFunc, exp.Binary)


def _translate_expressions(tree: exp.Expression, column_types: Callable[[str], Dict[str, str]]) -> None:
    for table in tree.find_all(exp.Table):
        if table.args.get("version") or table.args.get("when"):
            raise UnsupportedSQLError("Time travel (VERSION AS OF, TIMESTAMP AS OF) is not available")
        alias = table.args.get("alias")
        if alias is not None and alias.find(exp.Placeholder, exp.Parameter):
            raise UnsupportedSQLError("Time travel (table@v1) is not available")

    if any(node.name.lower() == "ai_query" for node in tree.find_all(exp.Anonymous)):
        raise UnsupportedSQLError("ai_query is not available in MiniLake SQL. Use it in Spark, on serverless compute")

    columns = _Columns(tree, column_types)

    for select in list(tree.find_all(exp.Select)):
        _name_columns(select)
        _expand_generators(select, columns)

    # Children first, so that a replaced parent holds children that are already translated.
    for node in reversed(list(tree.walk())):
        if node is tree:
            continue
        if isinstance(node, exp.Bracket):
            new = _rewrite_bracket(node, columns)
        elif isinstance(node, (exp.Add, exp.Sub)):
            new = _rewrite_add(node, columns)
        elif isinstance(node, exp.GenerateSeries):
            new = _rewrite_sequence(node, columns)
        elif isinstance(node, (exp.ArraySize, exp.Cardinality)):
            new = _call("cardinality" if columns.is_map(node.this) else "len", node.this)
        else:
            rewrite = _REWRITES.get(type(node))
            new = rewrite(node) if rewrite else None
        new = new or node
        # sqlglot writes some functions as `a + b`. Keep that together in `f(x) / 12`.
        if isinstance(new, exp.Func) and not isinstance(new, _ATOMS) and isinstance(node.parent, _OPERATORS):
            new = exp.Paren(this=new.copy())
        if new is not node:
            node.replace(new)


def _write(tree: exp.Expression, copy: bool = True) -> str:
    """Without `copy`, the tree is not valid afterwards."""
    return tree.sql(dialect="duckdb", copy=copy, unsupported_level=sqlglot.ErrorLevel.IGNORE)


def _name_of(table: exp.Expression) -> str:
    table = table.find(exp.Table) or table
    bare = table.copy()
    bare.set("alias", None)
    return _write(bare)


def _translate_function(tree: exp.Create) -> str:
    """A SQL function becomes a DuckDB macro. A macro has no types, so cast the result."""
    for param in tree.this.expressions:
        if isinstance(param, exp.ColumnDef):
            param.replace(exp.to_identifier(param.name))
    body = tree.expression.this if isinstance(tree.expression, exp.Return) else tree.expression
    returns = tree.find(exp.ReturnsProperty)
    if returns and isinstance(returns.this, exp.DataType) and not isinstance(body, exp.Query):
        body = exp.Cast(this=body.copy(), to=returns.this.copy())
    tree.set("expression", body.copy())
    tree.set("properties", None)
    return _write(tree)


def translate_macro(signature: str, body: str) -> str:
    """The DuckDB macro for `signature`, which is in DuckDB SQL, from a Databricks expression or query."""
    try:
        tree = sqlglot.parse_one(f"SELECT ({body}) AS result", read="databricks")
    except SqlglotError as error:
        raise UnsupportedSQLError(f"[PARSE_SYNTAX_ERROR] {error}") from error
    _translate_expressions(tree, lambda table: {})
    return f"CREATE OR REPLACE MACRO {signature} AS {_write(tree.expressions[0].this)}"


def _translate_create(tree: exp.Create) -> List[str]:
    if tree.kind == "FUNCTION" and isinstance(tree.this, exp.UserDefinedFunction):
        return [_translate_function(tree)]
    comments = []
    properties = tree.args.get("properties")
    for prop in list(properties.expressions) if properties else []:
        if isinstance(prop, exp.LocationProperty):
            raise UnsupportedSQLError("LOCATION is available only for CREATE TABLE ... (columns) USING DELTA LOCATION")
        if isinstance(prop, exp.SchemaCommentProperty) and tree.kind in ("TABLE", "VIEW"):
            comments.append(f"COMMENT ON {tree.kind} {_name_of(tree.this)} IS {_write(prop.this)}")
        if isinstance(prop, _STORAGE_PROPERTIES) or type(prop) is exp.Property:
            prop.pop()
    if properties and not properties.expressions:
        tree.set("properties", None)
    if tree.args.get("clone"):
        clone = tree.args["clone"]
        tree.set("clone", None)
        tree.set("expression", exp.select("*").from_(clone.this.copy()))
    for column in tree.find_all(exp.ColumnDef):
        for constraint in list(column.args.get("constraints") or []):
            if isinstance(constraint.kind, exp.CommentColumnConstraint):
                name = exp.to_identifier(column.name, quoted=True).sql(dialect="duckdb")
                comments.append(f"COMMENT ON COLUMN {_name_of(tree.this)}.{name} IS {_write(constraint.kind.this)}")
                constraint.pop()
            elif isinstance(constraint.kind, exp.GeneratedAsIdentityColumnConstraint):
                raise UnsupportedSQLError("Identity and generated columns are not available")
    return [_write(tree), *comments]


def _translate_overwrite(tree: exp.Insert) -> List[str]:
    if tree.find(exp.Partition) or tree.args.get("partition") or tree.args.get("where"):
        raise UnsupportedSQLError("INSERT OVERWRITE with PARTITION or REPLACE WHERE is not available")
    insert = tree.copy()
    insert.set("overwrite", False)
    insert.set("expression", exp.select("*").from_(OVERWRITE_TABLE))
    count = "count(*) AS num_affected_rows, count(*) AS num_inserted_rows"
    return [
        f"CREATE OR REPLACE TEMP TABLE {OVERWRITE_TABLE} AS {_write(tree.expression)}",
        "BEGIN",
        f"DELETE FROM {_name_of(tree.this)}",
        _write(insert),
        "COMMIT",
        f"SELECT {count} FROM {OVERWRITE_TABLE}",
    ]


def _maintenance(table: str) -> List[str]:
    """OPTIMIZE and similar: nothing to do in DuckDB, but the table must exist."""
    return [f"SELECT NULL AS path, NULL AS metrics FROM (SELECT * FROM {table} LIMIT 0)"]


def _translate_alter(tree: exp.Alter) -> Optional[List[str]]:
    actions = tree.args.get("actions") or []
    table = _name_of(tree.this)
    if actions and all(isinstance(action, (exp.AlterSet, exp.Cluster)) for action in actions):
        return _maintenance(table)
    if len(actions) == 1 and isinstance(actions[0], exp.AlterColumn) and actions[0].args.get("comment"):
        return [f"COMMENT ON COLUMN {table}.{_write(actions[0].this)} IS {_write(actions[0].args['comment'])}"]
    columns = [column for action in actions for column in action.find_all(exp.ColumnDef)]
    if columns and all(isinstance(action, (exp.ColumnDef, exp.Schema)) for action in actions):
        return [f"ALTER TABLE {table} ADD COLUMN {_write(column)}" for column in columns]
    return [_write(tree)]


_NAME = r"([\w.`]+)"
_NO_OPERATION = re.compile(
    rf"\s*(?:VACUUM|ANALYZE\s+TABLE|OPTIMIZE|REFRESH(?:\s+TABLE)?|ALTER\s+TABLE(?=\s+{_NAME}\s+(?:CLUSTER\s+BY|(?:UN)?SET\s+TBLPROPERTIES)))"
    rf"\s+{_NAME}(?:\s.*)?",
    re.IGNORECASE | re.DOTALL,
)
_SHOW = re.compile(rf"\s*SHOW\s+(TABLES|SCHEMAS|DATABASES)(?:\s+(?:IN|FROM)\s+{_NAME})?\s*;?\s*", re.IGNORECASE)
_HISTORY = re.compile(r"\s*(DESCRIBE\s+HISTORY|RESTORE)\b", re.IGNORECASE)
# sqlglot knows `CLONE` and `SHALLOW CLONE`. MiniLake copies the rows for all three.
_DEEP_CLONE = re.compile(
    r"^(\s*CREATE\s[\w\s]*TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?[\w.`]+)\s+DEEP\s+CLONE\s", re.IGNORECASE
)


def _translate_command(sql: str) -> Optional[List[str]]:
    """Statements that sqlglot does not parse, or keeps as text."""
    if _HISTORY.match(sql):
        raise UnsupportedSQLError("The history of a table is not available")
    if match := _NO_OPERATION.fullmatch(sql):
        return _maintenance(match.group(2).replace("`", '"'))
    if match := _SHOW.fullmatch(sql):
        names = [f"'{name}'" for name in (match.group(2) or "").replace("`", "").split(".") if name]
        if match.group(1).upper() == "TABLES":
            schema = names[-1] if names else "current_schema()"
            catalog = names[0] if len(names) == 2 else "current_catalog()"
            return [
                'SELECT table_schema AS database, table_name AS "tableName", false AS "isTemporary" '
                f"FROM information_schema.tables WHERE table_catalog = {catalog} AND table_schema = {schema} ORDER BY 2"
            ]
        return [
            'SELECT schema_name AS "databaseName" FROM information_schema.schemata '
            f"WHERE catalog_name = {names[0] if names else 'current_catalog()'} "
            "AND schema_name NOT IN ('main', 'pg_catalog') ORDER BY 1"
        ]
    return None


# An INSERT of plain values means the same in both dialects. The parser needs more time for a
# large one than DuckDB needs to run it. A string with a backslash or a double quote character,
# a comment, and anything that is not in this list go to the parser.
_PLAIN_INSERT = re.compile(
    r"""\s*INSERT\s+INTO\s+[\w.]+\s*(?:\([\w\s,]*\)\s*)?VALUES\s*
    (?:[\s(),.\d]|-(?!-)|'[^'\\]*'(?!\s*')|\b(?:NULL|TRUE|FALSE|DATE)\b)*+;?\s*""",
    re.IGNORECASE | re.VERBOSE,
)


def translate(sql: str, column_types: Callable[[str], Dict[str, str]]) -> Optional[List[str]]:
    """Return the DuckDB statements for one Databricks SQL text, in the order to run them.

    The last statement gives the result. Returns None for a statement that has no Databricks
    expressions to translate (`SHOW`, `USE`, `DESCRIBE`, `GRANT`, an INSERT of plain values, ...),
    which the caller runs as it is.

    `column_types` returns the DuckDB type of each column of a table, or an empty dict if there is
    no such table. It is called only when the SQL has an operation that differs between arrays and maps.
    """
    if _PLAIN_INSERT.fullmatch(sql):
        return None
    if (statements := _translate_command(sql)) is not None:
        return statements
    sql = _DEEP_CLONE.sub(r"\1 CLONE ", sql)
    try:
        trees = [tree for tree in sqlglot.parse(sql, read="databricks") if tree is not None]
    except SqlglotError as error:
        detail = error.errors[0] if getattr(error, "errors", None) else {}
        where = f" near '{detail['highlight']}' (line {detail['line']})" if detail.get("highlight") else ""
        raise UnsupportedSQLError(f"[PARSE_SYNTAX_ERROR] Syntax error{where}") from error

    statements: List[str] = []
    for tree in trees:
        if isinstance(tree, exp.Alter):
            for node in tree.find_all(exp.DataType):
                _rewrite_type(node)
            statements += _translate_alter(tree) or []
            continue
        if not isinstance(tree, (exp.Query, exp.Create, exp.Insert, exp.Update, exp.Delete, exp.Merge)):
            if len(trees) == 1:
                return None
            statements.append(_write(tree))
            continue
        _translate_expressions(tree, column_types)
        if isinstance(tree, exp.Create):
            statements += _translate_create(tree)
        elif isinstance(tree, exp.Insert) and tree.args.get("overwrite"):
            statements += _translate_overwrite(tree)
        else:
            statements.append(_write(tree, copy=False))
    return statements
