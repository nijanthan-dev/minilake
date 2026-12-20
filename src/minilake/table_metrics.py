"""The metrics of a table monitor: what is in each column, and how that changed.

`profile` and `drift` fill the two tables that Databricks names `<table>_profile_metrics` and
`<table>_drift_metrics`, with the same columns. DuckDB computes both. The accuracy of a model is
computed from an inference log. These stay NULL: `log_loss`, `roc_auc_score` and the fairness metrics.
"""

import math
import re
from datetime import datetime
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple

import duckdb
import pyarrow as pa

from minilake.errors import DatabricksError

_GROUP = """
    "window" STRUCT("start" TIMESTAMP, "end" TIMESTAMP), granularity VARCHAR, model_id_col VARCHAR, slice_key VARCHAR,
    slice_value VARCHAR, column_name VARCHAR, data_type VARCHAR, monitor_version BIGINT, log_type VARCHAR"""
PROFILE_COLUMNS = f"""{_GROUP}, logging_table_commit_version INTEGER,
    "count" BIGINT, num_nulls BIGINT, "avg" DOUBLE, quantiles DOUBLE[], distinct_count BIGINT, "min" DOUBLE, "max" DOUBLE,
    "stddev" DOUBLE, num_zeros BIGINT, num_nan BIGINT, min_size DOUBLE, max_size DOUBLE, avg_size DOUBLE,
    min_len DOUBLE, max_len DOUBLE, avg_len DOUBLE, frequent_items STRUCT(item VARCHAR, "count" BIGINT)[],
    non_null_columns VARCHAR[], "median" DOUBLE, percent_null DOUBLE, percent_zeros DOUBLE, percent_distinct DOUBLE,
    accuracy_score DOUBLE, log_loss DOUBLE, roc_auc_score STRUCT(one_vs_one DOUBLE, macro DOUBLE),
    confusion_matrix STRUCT(prediction VARCHAR, label VARCHAR, "count" BIGINT)[],
    "precision" STRUCT(macro DOUBLE, weighted DOUBLE), recall STRUCT(macro DOUBLE, weighted DOUBLE),
    f1_score STRUCT(macro DOUBLE, weighted DOUBLE), mean_squared_error DOUBLE, root_mean_squared_error DOUBLE,
    mean_average_error DOUBLE, mean_absolute_percentage_error DOUBLE, r2_score DOUBLE"""
DRIFT_COLUMNS = f"""{_GROUP.replace(", log_type VARCHAR", "")},
    window_cmp STRUCT("start" TIMESTAMP, "end" TIMESTAMP), drift_type VARCHAR, count_delta DOUBLE, avg_delta DOUBLE,
    percent_null_delta DOUBLE, percent_zeros_delta DOUBLE, percent_distinct_delta DOUBLE,
    non_null_columns_delta STRUCT(added INTEGER, missing INTEGER), js_distance DOUBLE,
    ks_test STRUCT(statistic DOUBLE, pvalue DOUBLE), wasserstein_distance DOUBLE, population_stability_index DOUBLE,
    chi_squared_test STRUCT(statistic DOUBLE, pvalue DOUBLE), tv_distance DOUBLE, l_infinity_distance DOUBLE"""

_NUMBER = re.compile(r"(U?(TINY|SMALL|BIG|HUGE)?INT(EGER)?|FLOAT|DOUBLE|DECIMAL\(.*\))")
_INTERVAL = re.compile(r"(\d+) (minute|hour|day|week|month|year)s?")


class Column(NamedTuple):
    name: str
    duckdb_type: str
    shown_type: str

    @property
    def is_number(self) -> bool:
        return bool(_NUMBER.fullmatch(self.duckdb_type))

    @property
    def is_nested(self) -> bool:
        return self.duckdb_type.endswith("]") or self.duckdb_type.startswith(("STRUCT", "MAP"))


class Source(NamedTuple):
    """The rows to look at. `relation` is the name of a table or a view on the connection."""

    relation: str
    columns: List[Column]
    log_type: str = "INPUT"


class Plan(NamedTuple):
    """What a monitor asks for."""

    version: int
    now: datetime
    time_column: Optional[str] = None
    granularities: Tuple[str, ...] = ()
    slices: Tuple[str, ...] = ()
    model_column: Optional[str] = None
    prediction: Optional[str] = None
    label: Optional[str] = None
    classification: bool = False


def quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def interval(granularity: str) -> str:
    found = _INTERVAL.fullmatch(granularity.strip().lower())
    if not found:
        raise DatabricksError(
            "INVALID_PARAMETER_VALUE", f"'{granularity}' is not a granularity such as '30 minutes' or '1 day'"
        )
    return f"INTERVAL {found[1]} {found[2]}"


def _moment(now: datetime) -> str:
    return f"TIMESTAMP {text(now.isoformat(sep=' ', timespec='microseconds'))}"


def _cuts(source: Source, plan: Plan, boolean_slices: Dict[str, bool]) -> Iterable[Tuple[str, str, str, str]]:
    """Each way to cut the rows: (granularity, window, slice key, slice value) as SQL."""
    windows = []
    if source.log_type == "BASELINE" or not plan.time_column:
        now = _moment(plan.now)
        windows.append(("NULL", f"{{'start': {now}, 'end': {now}}}"))
    else:
        for granularity in plan.granularities:
            step = interval(granularity)
            start = f"time_bucket({step}, CAST({quoted(plan.time_column)} AS TIMESTAMP))"
            windows.append((text(granularity), f"{{'start': {start}, 'end': {start} + {step}}}"))
    for granularity, window in windows:
        yield granularity, window, "NULL", "NULL"
        for expression in plan.slices:
            value = f"coalesce({expression}, false)" if boolean_slices[expression] else f"({expression})"
            yield granularity, window, text(expression), f"CAST({value} AS VARCHAR)"


def _rows(conn: duckdb.DuckDBPyConnection, source: Source, plan: Plan) -> Iterable[Tuple[str, str]]:
    """(select of the rows with their group, filter) for each cut."""
    boolean = {
        e: str(conn.execute(f"SELECT typeof({e}) FROM {source.relation} LIMIT 1").fetchone() or "") == "('BOOLEAN',)"
        for e in plan.slices
    }
    model = f"CAST({quoted(plan.model_column)} AS VARCHAR)" if plan.model_column else "NULL::VARCHAR"
    for granularity, window, key, value in _cuts(source, plan, boolean):
        yield (
            f'SELECT {window} AS "window", {granularity}::VARCHAR AS granularity, {model} AS model_id_col, '
            f"{key}::VARCHAR AS slice_key, {value}::VARCHAR AS slice_value, * FROM {source.relation}",
            "WHERE slice_key IS NULL OR slice_value IS NOT NULL",
        )


_KEYS = '"window", granularity, model_id_col, slice_key, slice_value'


def profile(conn: duckdb.DuckDBPyConnection, table: str, source: Source, plan: Plan) -> None:
    """Add the profile of the rows to the table of the metrics."""
    for rows, where in _rows(conn, source, plan):
        for column in source.columns:
            conn.execute(f"INSERT INTO {table} BY NAME {_profile_of(column, rows, where, source, plan)}")
        known = ", ".join(f"CASE WHEN count({quoted(c.name)}) > 0 THEN {text(c.name)} END" for c in source.columns)
        fixed = f"':table' AS column_name, {plan.version} AS monitor_version, {text(source.log_type)} AS log_type"
        conn.execute(
            f"INSERT INTO {table} BY NAME WITH r AS ({rows}) SELECT {_KEYS}, {fixed}, "
            f'count(*) AS "count", list_filter([{known}], lambda c: c IS NOT NULL) AS non_null_columns '
            f"{_accuracy(plan, source)} FROM r {where} GROUP BY ALL"
        )
        if plan.classification and plan.label and source.log_type == "INPUT":
            _matrix(conn, table, rows, where, plan)


def _profile_of(column: Column, rows: str, where: str, source: Source, plan: Plan) -> str:
    c = quoted(column.name)
    found = [
        f'count({c}) AS "count"',
        f"count(*) - count({c}) AS num_nulls",
        f"100.0 * (count(*) - count({c})) / count(*) AS percent_null",
    ]
    if column.is_number:
        number = f"CASE WHEN isnan({c}::DOUBLE) THEN NULL ELSE {c}::DOUBLE END"
        steps = "list_transform(range(1001), lambda i: i / 1000.0)"
        found += [
            f'avg({number}) AS "avg"',
            f'min({number}) AS "min"',
            f'max({number}) AS "max"',
            f'stddev_samp({number}) AS "stddev"',
            f'median({number}) AS "median"',
            f"quantile_cont({number}, {steps}) AS quantiles",
            f"count_if({c} = 0) AS num_zeros",
            f"100.0 * count_if({c} = 0) / count(*) AS percent_zeros",
            f"count_if(isnan({c}::DOUBLE)) AS num_nan",
        ]
    elif column.is_nested:
        if column.duckdb_type.endswith("]") or column.duckdb_type.startswith("MAP"):
            size = f"len({c})" if column.duckdb_type.endswith("]") else f"cardinality({c})"
            found += [f"{kind}({size}) AS {kind}_size" for kind in ("min", "max", "avg")]
    elif column.duckdb_type in ("VARCHAR", "BLOB"):
        length = f"length({c})" if column.duckdb_type == "VARCHAR" else f"octet_length({c})"
        found += [f"{kind}({length}) AS {kind}_len" for kind in ("min", "max", "avg")]
    if not column.is_nested:
        found += [
            f"count(DISTINCT {c}) AS distinct_count",
            f"100.0 * count(DISTINCT {c}) / nullif(count({c}), 0) AS percent_distinct",
        ]
    fixed = (
        f"{text(column.name)} AS column_name, {text(column.shown_type)} AS data_type, "
        f"{plan.version} AS monitor_version, {text(source.log_type)} AS log_type"
    )
    values = f"WITH r AS ({rows}), p AS (SELECT {_KEYS}, {fixed}, {', '.join(found)} FROM r {where} GROUP BY ALL)"
    if column.is_nested or column.duckdb_type == "BLOB":
        return f"{values} SELECT * FROM p"
    same = " AND ".join(f"p.{key.strip()} IS NOT DISTINCT FROM f.{key.strip()}" for key in _KEYS.split(","))
    return f"""{values}, n AS (SELECT {_KEYS}, {c}::VARCHAR AS item, count(*) AS n FROM r {where} GROUP BY ALL),
        top AS (SELECT * FROM n WHERE item IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY {_KEYS} ORDER BY n DESC, item) <= 100),
        f AS (SELECT {_KEYS}, list({{'item': item, 'count': n}} ORDER BY n DESC, item) AS frequent_items
            FROM top GROUP BY ALL)
        SELECT p.*, f.frequent_items FROM p LEFT JOIN f ON {same}"""


def _accuracy(plan: Plan, source: Source) -> str:
    if not (plan.prediction and plan.label) or source.log_type != "INPUT":
        return ""
    p, y = quoted(plan.prediction), quoted(plan.label)
    if plan.classification:
        return f", avg(CASE WHEN {p} IS NOT NULL AND {y} IS NOT NULL THEN ({p} = {y})::INT END) AS accuracy_score"
    return f""", avg(({p} - {y}) ** 2) AS mean_squared_error, sqrt(avg(({p} - {y}) ** 2)) AS root_mean_squared_error,
        avg(abs({p} - {y})) AS mean_average_error,
        avg(abs(({p} - {y}) / nullif({y}, 0))) AS mean_absolute_percentage_error,
        1 - sum(({p} - {y}) ** 2) / nullif(var_pop({y}) FILTER ({p} IS NOT NULL) * count({p} - {y}), 0) AS r2_score"""


def _matrix(conn: duckdb.DuckDBPyConnection, table: str, rows: str, where: str, plan: Plan) -> None:
    """The confusion matrix, and the precision, recall and F1 score from it."""
    p, y = quoted(str(plan.prediction)), quoted(str(plan.label))
    same = " AND ".join(f"t.{k.strip()} IS NOT DISTINCT FROM s.{k.strip()}" for k in _KEYS.split(","))
    score = "{{'macro': avg({0}), 'weighted': sum({0} * support) / sum(support)}}"
    conn.execute(f"""
        UPDATE {table} AS t SET confusion_matrix = s.matrix, "precision" = s.p, recall = s.r, f1_score = s.f
        FROM (
            WITH r AS ({rows}),
            m AS (SELECT {_KEYS}, {p}::VARCHAR AS p, {y}::VARCHAR AS y, count(*) AS n FROM r {where}
                GROUP BY ALL HAVING p IS NOT NULL AND y IS NOT NULL),
            k AS (SELECT {_KEYS}, p AS c FROM m UNION SELECT {_KEYS}, y FROM m),
            c AS (SELECT k.*, coalesce(sum(n) FILTER (m.p = c AND m.y = c), 0) AS hit,
                    coalesce(sum(n) FILTER (m.p = c), 0) AS predicted, coalesce(sum(n) FILTER (m.y = c), 0) AS support
                FROM k JOIN m ON {same.replace("t.", "k.").replace("s.", "m.")} GROUP BY ALL),
            q AS (SELECT {_KEYS}, support, coalesce(hit / nullif(predicted, 0), 0) AS pr,
                    coalesce(hit / nullif(support, 0), 0) AS rc, coalesce(2 * hit / (predicted + support), 0) AS f1
                FROM c),
            a AS (SELECT {_KEYS}, {score.format("pr")} AS p, {score.format("rc")} AS r, {score.format("f1")} AS f
                FROM q GROUP BY ALL),
            l AS (SELECT {_KEYS}, list({{'prediction': p, 'label': y, 'count': n}} ORDER BY p, y) AS matrix
                FROM m GROUP BY ALL)
            SELECT a.*, l.matrix FROM a JOIN l ON {same.replace("t.", "a.").replace("s.", "l.")}
        ) AS s WHERE t.column_name = ':table' AND t.log_type = 'INPUT' AND {same}""")


# ---------------------------------------------------------------------------------------- drift


def drift(
    conn: duckdb.DuckDBPyConnection, profiles: str, table: str, source: Source, plan: Plan, baseline: Optional[Source]
) -> None:
    """Compare each window with the one before it, and with the baseline."""
    conn.execute(f"INSERT INTO {table} BY NAME {_differences(profiles, plan, baseline is not None)}")
    for rows, where in _rows(conn, source, plan):
        for column in source.columns:
            if column.is_nested or column.duckdb_type == "BLOB":
                continue
            if plan.time_column:
                _compare(conn, table, column, rows, where, None)
            other = baseline and next((c for c in baseline.columns if c.name.lower() == column.name.lower()), None)
            if baseline and other and other.is_number == column.is_number:
                _compare(conn, table, column, rows, where, baseline.relation)


def _differences(profiles: str, plan: Plan, has_baseline: bool) -> str:
    deltas = ", ".join(
        f"a.{quoted(name)} - b.{quoted(name)} AS {name}_delta"
        for name in ("count", "avg", "percent_null", "percent_zeros", "percent_distinct")
    )
    columns = f"""a."window", a.granularity, a.model_id_col, a.slice_key, a.slice_value, a.column_name, a.data_type,
        a.monitor_version, b."window" AS window_cmp, {deltas}, CASE WHEN a.column_name = ':table' THEN {{
            'added': len(list_filter(a.non_null_columns, lambda c: NOT list_contains(b.non_null_columns, c))),
            'missing': len(list_filter(b.non_null_columns, lambda c: NOT list_contains(a.non_null_columns, c)))
        }} END AS non_null_columns_delta"""
    same = " AND ".join(
        f"a.{name} IS NOT DISTINCT FROM b.{name}"
        for name in ("granularity", "model_id_col", "slice_key", "slice_value", "column_name")
    )
    if plan.time_column:
        follows = """b."window"."end" = a."window"."start\""""
    else:  # the refresh before this one
        follows = f"""a."window"."start" = {_moment(plan.now)} AND b."window"."start" =
            (SELECT max("window"."start") FROM {profiles} WHERE "window"."start" < {_moment(plan.now)})"""
    parts = [
        f"""SELECT {columns}, 'CONSECUTIVE' AS drift_type FROM {profiles} a JOIN {profiles} b ON {same}
        AND a.log_type = 'INPUT' AND b.log_type = 'INPUT' AND {follows}"""
    ]
    if has_baseline:
        parts.append(f"""SELECT {columns}, 'BASELINE' AS drift_type FROM {profiles} a JOIN {profiles} b
            ON a.log_type = 'INPUT' AND b.log_type = 'BASELINE' AND a.column_name = b.column_name
            AND a.slice_key IS NOT DISTINCT FROM b.slice_key AND a.slice_value IS NOT DISTINCT FROM b.slice_value
            {"" if plan.time_column else f'AND a."window"."start" = {_moment(plan.now)}'}
            AND b."window"."start" = {_moment(plan.now)}""")
    return " UNION ALL BY NAME ".join(parts)


def _compare(
    conn: duckdb.DuckDBPyConnection, table: str, column: Column, rows: str, where: str, baseline: Optional[str]
) -> None:
    """How far apart the values of two windows are. `baseline` is a relation to compare with."""
    c = f"{quoted(column.name)}::DOUBLE" if column.is_number else f"{quoted(column.name)}::VARCHAR"
    wanted = f"{c} IS NOT NULL" + (f" AND NOT isnan({c})" if column.is_number else "")
    other = (
        f"SELECT w.*, b.v, 0 AS a, b.n AS b FROM w, (SELECT {c} AS v, count(*) AS n FROM {baseline} "
        f"WHERE {wanted} GROUP BY ALL) b WHERE w.slice_key IS NULL"
        if baseline
        else """SELECT n.* REPLACE ({'start': n."window"."end", 'end': n."window"."end" +
            (n."window"."end" - n."window"."start")} AS "window", 0 AS a), n.a AS b FROM n"""
    )
    # The next window of a month is not as long as this month, so find it by its start.
    grid = f"""WITH r AS ({rows}),
        n AS (SELECT {_KEYS}, {c} AS v, count(*) AS a FROM (SELECT * FROM r {where}) WHERE {wanted} GROUP BY ALL),
        w AS (SELECT DISTINCT {_KEYS} FROM n),
        joined AS (SELECT * EXCLUDE (a), a, 0 AS b FROM n UNION ALL BY NAME {other}),
        g AS (SELECT * EXCLUDE ("window", a, b), "window"."start" AS s, sum(a) AS a, sum(b) AS b FROM joined GROUP BY ALL),
        t AS (SELECT *, sum(a) OVER k AS na, sum(b) OVER k AS nb, a / sum(a) OVER k AS pa, b / sum(b) OVER k AS pb,
                count(*) OVER k AS size
            FROM g WINDOW k AS (PARTITION BY s, granularity, model_id_col, slice_key, slice_value)
            QUALIFY na > 0 AND nb > 0)"""
    keys = "s, granularity, model_id_col, slice_key, slice_value, na, nb, size"
    js = """sqrt(greatest(0, 0.5 * sum(CASE WHEN pa > 0 THEN pa * ln(2 * pa / (pa + pb)) ELSE 0 END)
        + 0.5 * sum(CASE WHEN pb > 0 THEN pb * ln(2 * pb / (pa + pb)) ELSE 0 END)))"""
    if column.is_number:
        query = f"""{grid}, f AS (SELECT *, sum(pa) OVER o AS fa, sum(pb) OVER o AS fb, lead(v) OVER o - v AS step
                FROM t WINDOW o AS (PARTITION BY s, granularity, model_id_col, slice_key, slice_value ORDER BY v)),
            d AS (SELECT *, least(9, floor(10 * (fb - pb / 2))) AS bin FROM f),
            bins AS (SELECT {keys}, bin, greatest(sum(pa), 0.0001) AS qa, greatest(sum(pb), 0.0001) AS qb
                FROM d GROUP BY ALL),
            psi AS (SELECT {keys}, sum((qa - qb) * ln(qa / qb)) AS psi FROM bins GROUP BY ALL)
            SELECT f.s, f.granularity, f.model_id_col, f.slice_key, f.slice_value, f.na, f.nb, f.size,
                max(abs(fa - fb)), sum(abs(fa - fb) * coalesce(step, 0)), any_value(psi.psi), {js}
            FROM f JOIN psi ON f.s = psi.s AND f.granularity IS NOT DISTINCT FROM psi.granularity
                AND f.model_id_col IS NOT DISTINCT FROM psi.model_id_col
                AND f.slice_key IS NOT DISTINCT FROM psi.slice_key
                AND f.slice_value IS NOT DISTINCT FROM psi.slice_value
            GROUP BY ALL"""
    else:
        query = f"""{grid} SELECT {keys}, sum((a - na * (a + b) / (na + nb)) ** 2 / (na * (a + b) / (na + nb))
                + (b - nb * (a + b) / (na + nb)) ** 2 / (nb * (a + b) / (na + nb))),
                0.5 * sum(abs(pa - pb)), max(abs(pa - pb)), {js} FROM t GROUP BY ALL"""
    results: List[Dict[str, Any]] = []
    for start, granularity, model, key, value, na, nb, size, one, two, three, distance in conn.execute(
        query
    ).fetchall():
        found = {"s": start, "g": granularity, "m": model, "k": key, "v": value, "js": distance}
        if column.is_number:
            ks = {"statistic": one, "pvalue": ks_pvalue(one, float(na), float(nb))}
            found |= {"ks": ks, "wasserstein": two, "psi": three, "chi": None, "tv": None, "linf": None}
        else:
            chi = {"statistic": float(one), "pvalue": chi_squared_pvalue(float(one), size - 1)}
            found |= {"ks": None, "wasserstein": None, "psi": None, "chi": chi, "tv": two, "linf": three}
        results.append(found)
    if not results:
        return
    test = pa.struct([("statistic", pa.float64()), ("pvalue", pa.float64())])
    number = {name: pa.float64() for name in ("js", "wasserstein", "psi", "tv", "linf")}
    types = {"s": pa.timestamp("us"), **{n: pa.string() for n in "gmkv"}, **number, "ks": test, "chi": test}
    conn.register("drift_rows", pa.Table.from_pylist(results, schema=pa.schema(list(types.items()))))
    try:
        conn.execute(f"""UPDATE {table} t SET js_distance = d.js, ks_test = d.ks, wasserstein_distance = d.wasserstein,
                population_stability_index = d.psi, chi_squared_test = d.chi, tv_distance = d.tv,
                l_infinity_distance = d.linf
            FROM drift_rows d WHERE t.column_name = {text(column.name)} AND t."window"."start" = d.s
                AND t.drift_type = {text("BASELINE" if baseline else "CONSECUTIVE")}
                AND t.granularity IS NOT DISTINCT FROM d.g AND t.model_id_col IS NOT DISTINCT FROM d.m
                AND t.slice_key IS NOT DISTINCT FROM d.k AND t.slice_value IS NOT DISTINCT FROM d.v""")
    finally:
        conn.unregister("drift_rows")


def ks_pvalue(statistic: float, first: float, second: float) -> float:
    """The Kolmogorov-Smirnov probability for two samples, with the usual formula for many values."""
    size = math.sqrt(first * second / (first + second))
    x = (size + 0.12 + 0.11 / size) * statistic
    if x < 0.2:
        return 1.0
    return min(1.0, max(0.0, 2 * sum((-1) ** (k - 1) * math.exp(-2 * k * k * x * x) for k in range(1, 101))))


def chi_squared_pvalue(statistic: float, freedom: int) -> float:
    """The probability of at least this value, from the incomplete gamma function."""
    if freedom < 1 or statistic <= 0:
        return 1.0
    a, x = freedom / 2, statistic / 2
    scale = math.exp(-x + a * math.log(x) - math.lgamma(a))
    if x < a + 1:
        term = total = 1 / a
        n = a
        while abs(term) > abs(total) * 1e-12:
            n += 1
            term *= x / n
            total += term
        return max(0.0, 1 - total * scale)
    b = x + 1 - a
    c, d = 1e300, 1 / b
    h = d
    for i in range(1, 10000):
        step = -i * (i - a)
        b += 2
        d = 1 / (step * d + b or 1e-300)
        c = b + step / c or 1e-300
        h *= d * c
        if abs(d * c - 1) < 1e-12:
            break
    return min(1.0, h * scale)
