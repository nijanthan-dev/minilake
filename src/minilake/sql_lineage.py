"""Which tables and columns a SQL statement reads, and where it writes them.

This module knows only the text of the statement and the columns of the tables. It returns nothing
for text that sqlglot cannot read, because a statement that ran must not fail here.
"""

import re
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Set, Tuple

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope, traverse_scope

# The columns of a table, in order. Empty if there is no such table.
ColumnsOf = Callable[[str], List[str]]

_LONGEST_TEXT = 200_000
_FILE_READERS = ("read_files", "read_csv", "read_csv_auto", "read_json", "read_json_auto", "read_parquet", "delta_scan")
_FORMATS = ("delta", "parquet", "csv", "json", "text", "avro", "orc", "binaryfile")
_HAS_SOURCE = re.compile(r"\b(?:SELECT|FROM|USING|TABLE|CLONE)\b", re.IGNORECASE)


class Place(NamedTuple):
    """A table, or a path if the statement names files."""

    name: str
    is_path: bool = False


class ColumnFlow(NamedTuple):
    source: Place
    column: str
    target_column: Optional[str]  # None if the statement writes no table


class Flow(NamedTuple):
    sources: List[Place]
    target: Optional[Place]
    columns: List[ColumnFlow]
    is_view: bool = False


def find(sql: str, dialect: str, catalog: str, schema: str, columns_of: ColumnsOf) -> List[Flow]:
    """The flows of each statement in `sql`. `catalog` and `schema` complete short names."""
    if len(sql) > _LONGEST_TEXT or not _HAS_SOURCE.search(sql):
        return []
    for dialect in dict.fromkeys((dialect, "databricks")):
        try:
            trees = sqlglot.parse(sql, read=dialect)
            break
        except (SqlglotError, RecursionError):
            continue  # Time travel is Databricks SQL in both dialects of MiniLake.
    else:
        return []
    names = _Names(dialect, catalog, schema, columns_of)
    flows = []
    for tree in trees:
        try:
            flow = names.flow(tree) if tree is not None else None
        except (SqlglotError, RecursionError, KeyError, ValueError, AttributeError):
            flow = None
        if flow and (flow.sources or flow.target):
            flows.append(flow)
    return flows


class _Names:
    def __init__(self, dialect: str, catalog: str, schema: str, columns_of: ColumnsOf):
        self.dialect, self.catalog, self.schema, self.columns_of = dialect, catalog, schema, columns_of

    def flow(self, tree: exp.Expression) -> Optional[Flow]:
        if isinstance(tree, exp.Query):
            return self._from_query(tree, None, [])
        if isinstance(tree, exp.Create):
            return self._create(tree)
        if isinstance(tree, exp.Insert):
            target = tree.this
            query = tree.expression
            if not isinstance(query, exp.Query):
                return None
            if tree.args.get("with_"):
                query.set("with_", tree.args["with_"].copy())
            place = self.place(target)
            return self._from_query(query, place, _listed(target) or (self.columns_of(place.name) if place else []))
        if isinstance(tree, exp.Merge):
            return self._merge(tree)
        if isinstance(tree, exp.Update):
            return self._update(tree)
        return None

    def place(self, node: Any) -> Optional[Place]:
        """The table that a node names. None for a function that makes rows."""
        table = node if isinstance(node, exp.Table) else node.find(exp.Table) if node is not None else None
        if table is None:
            return None
        if isinstance(table.this, exp.Func):
            function = table.this
            called = (function.name if isinstance(function, exp.Anonymous) else function.sql_name()).lower()
            text = next((literal.name for literal in function.find_all(exp.Literal) if literal.is_string), None)
            return Place(text, True) if called in _FILE_READERS and text else None
        if not isinstance(table.this, exp.Identifier):
            return None
        if table.db.lower() in _FORMATS and "/" in table.name:
            return Place(table.name, True)
        if "/" in table.name:
            return Place(table.name, True)  # DuckDB reads `FROM 'folder/file.csv'`
        parts = [table.catalog or self.catalog, table.db or self.schema, table.name]
        if parts[0].lower() in ("system", "temp") or parts[1].lower() == "information_schema":
            return None
        return Place(".".join(parts).lower())

    def _create(self, tree: exp.Create) -> Optional[Flow]:
        kind = str(tree.args.get("kind")).upper()
        if kind not in ("TABLE", "VIEW") or tree.find(exp.TemporaryProperty):
            return None
        target = self.place(tree.this)
        if clone := tree.args.get("clone"):
            source = self.place(clone.this)
            if source is None or target is None:
                return None
            return Flow([source], target, [ColumnFlow(source, name, name) for name in self.columns_of(source.name)])
        query = tree.expression
        if isinstance(query, exp.Subquery):
            query = query.unnest()
        if not isinstance(query, exp.Query):
            return None
        flow = self._from_query(query, target, _listed(tree.this))
        return flow._replace(is_view=kind == "VIEW")

    def _merge(self, tree: exp.Merge) -> Optional[Flow]:
        """A MERGE is a join whose result is the new values of the columns."""
        target = self.place(tree.this)
        values: List[Tuple[exp.Expression, str]] = []
        star = False
        for when in tree.args["whens"].expressions:
            then = when.args.get("then")
            if isinstance(then, exp.Update):
                star = star or not then.expressions or isinstance(then.expressions[0], exp.Star)
                values += [(item.expression, item.this.name) for item in then.find_all(exp.EQ) if item.parent is then]
            elif isinstance(then, exp.Insert):
                listed = [] if isinstance(then.this, exp.Star) or then.this is None else then.this.expressions
                given = then.expression.expressions if isinstance(then.expression, exp.Tuple) else []
                star = star or not listed
                values += [(value, name.name) for name, value in zip(listed, given)]
        source = tree.args["using"].copy()
        if star:
            alias = source.alias_or_name
            theirs = {name.lower() for name in self._columns(source)}
            same = [name for name in self.columns_of(target.name) if name.lower() in theirs] if target else []
            values += [(exp.column(name, table=alias), name) for name in same]
        select = exp.select(*[exp.alias_(value.copy(), name) for value, name in values] or ["1"])
        select = select.from_(source).join(tree.this.copy(), join_type="cross")
        return self._from_query(select, target, [name for _value, name in values])

    def _update(self, tree: exp.Update) -> Optional[Flow]:
        """Without other tables, an UPDATE moves nothing."""
        target = self.place(tree.this)
        values = [(item.expression, item.this.name) for item in tree.expressions if isinstance(item, exp.EQ)]
        select = exp.select(*[exp.alias_(value.copy(), name) for value, name in values] or ["1"])
        select = select.from_(tree.this.copy())
        if more := tree.args.get("from_"):
            for table in [more.this, *more.this.args.get("joins", [])]:
                select = select.join(table.copy(), join_type="cross")
        if where := tree.args.get("where"):
            select = select.where(where.this.copy())
        flow = self._from_query(select, target, [name for _value, name in values])
        return flow if flow.sources else None

    def _columns(self, source: exp.Expression) -> List[str]:
        """The names of the columns of a table or a subquery after USING."""
        if isinstance(source, exp.Subquery):
            return self._qualified(source.unnest().copy()).named_selects
        place = self.place(source)
        return self.columns_of(place.name) if place else []

    def _qualified(self, query: exp.Expression) -> exp.Expression:
        """The query with full names, where `*` is the list of the columns."""
        shape: Dict[str, Any] = {}
        for table in query.find_all(exp.Table):
            place = self.place(table)
            if place and not place.is_path and (columns := self.columns_of(place.name)):
                catalog, schema, name = place.name.split(".", 2)
                shape.setdefault(catalog, {}).setdefault(schema, {})[name] = {c.lower(): "text" for c in columns}
        return qualify(
            query,
            dialect=self.dialect,
            catalog=self.catalog,
            db=self.schema,
            schema=shape or None,
            validate_qualify_columns=False,
            identify=False,
            quote_identifiers=False,
        )

    def _from_query(self, query: exp.Expression, target: Optional[Place], target_columns: List[str]) -> Flow:
        query = self._qualified(query.copy())
        sources: Dict[Place, None] = {}
        for scope in traverse_scope(query):
            for source in scope.sources.values():
                if isinstance(source, exp.Table) and (place := self.place(source)) and place != target:
                    sources[place] = None
        columns: Dict[ColumnFlow, None] = {}
        root = build_scope(query)
        for number, outputs in enumerate(_outputs(query)):
            shown = target_columns[number] if number < len(target_columns) else outputs[0].alias_or_name
            for output, operand in _with_scopes(outputs, root):
                for place, column in self._leaves(output, operand, set()):
                    if place != target:
                        columns[ColumnFlow(place, column, shown.lower() if target else None)] = None
        return Flow(list(sources), target, list(columns))

    def _leaves(self, node: exp.Expression, scope: Optional[Scope], seen: Set[Any]) -> Iterator[Tuple[Place, str]]:
        """The columns of real tables that an expression uses."""
        if scope is None:
            return
        for column in node.find_all(exp.Column):
            around = column.find_ancestor(exp.Select, exp.Where, exp.Join, exp.Having, exp.Group)
            if isinstance(around, (exp.Where, exp.Join, exp.Having, exp.Group)):
                continue  # It chooses the rows of a subquery, and does not give the value.
            inside = scope.sources.get(column.table)
            for nested in scope.subquery_scopes if inside is None else ():
                # A column in `(SELECT ...)` belongs to the query in the parentheses.
                if (inside := nested.sources.get(column.table)) is not None:
                    break
            if isinstance(inside, exp.Table):
                if (place := self.place(inside)) is not None:
                    yield place, column.name.lower()
            elif isinstance(inside, Scope) and (id(inside), column.name) not in seen:
                seen.add((id(inside), column.name))
                for outputs in _outputs(inside.expression):
                    if outputs[0].alias_or_name.lower() == column.name.lower():
                        for output, operand in _with_scopes(outputs, inside):
                            yield from self._leaves(output, operand, seen)


def _listed(target: Any) -> List[str]:
    """The columns in `INSERT INTO t (a, b)` or `CREATE VIEW v (a, b)`."""
    return [item.name for item in target.expressions] if isinstance(target, exp.Schema) else []


def _outputs(query: exp.Expression) -> List[List[exp.Expression]]:
    """For each column of the result: its expression in each operand of a UNION."""
    return [list(column) for column in zip(*(select.selects for select in _selects(query)))]


def _selects(query: exp.Expression) -> List[exp.Select]:
    query = query.unnest()
    if isinstance(query, exp.SetOperation):
        return [*_selects(query.left), *_selects(query.right)]
    return [query] if isinstance(query, exp.Select) else []


def _with_scopes(outputs: List[exp.Expression], scope: Optional[Scope]) -> Iterator[Tuple[exp.Expression, Scope]]:
    """Each expression with the scope of the SELECT that it is in."""
    scopes = {id(found.expression): found for found in scope.traverse()} if scope else {}
    for output in outputs:
        select = output.parent_select
        if (found := scopes.get(id(select))) is not None:
            yield output, found
