/**
 * SQL identifier quoting.
 *
 * minilake executes on DuckDB, whose parser rejects backticks outright: the
 * server rewrites them, but only for identifiers it recognises. Emitting
 * double quotes here keeps generated SQL valid whichever path it takes.
 */

const BARE_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;

// Reserved enough of the time that quoting them unconditionally is cheaper than
// being wrong. Not exhaustive: bare-word matching above already covers the
// common case, and over-quoting is harmless.
const RESERVED = new Set([
  "all", "and", "any", "array", "as", "asc", "between", "by", "case", "cast", "column", "create",
  "cross", "current", "default", "delete", "desc", "distinct", "drop", "else", "end", "except",
  "exists", "false", "for", "from", "full", "group", "having", "in", "inner", "insert", "intersect",
  "into", "is", "join", "left", "like", "limit", "not", "null", "offset", "on", "or", "order",
  "outer", "primary", "references", "right", "select", "set", "table", "then", "true", "union",
  "unique", "update", "using", "values", "when", "where", "window", "with",
]);

/** Quote one identifier if it needs it. */
export function quoteIdentifier(name: string): string {
  if (BARE_IDENTIFIER.test(name) && !RESERVED.has(name.toLowerCase())) return name;
  return `"${name.replace(/"/g, '""')}"`;
}

/** Split `cat."my schema".` before the cursor into its names, or null when no dot ends it. */
export function dottedPrefix(text: string): string[] | null {
  const dotted = /((?:\w+|"(?:[^"]|"")+")(?:\.(?:\w+|"(?:[^"]|"")+"))*)\.$/.exec(text);
  if (!dotted) return null;
  const parts = dotted[1].match(/\w+|"(?:[^"]|"")+"/g) ?? [];
  return parts.map((part) => (part.startsWith('"') ? part.slice(1, -1).replace(/""/g, '"') : part));
}

/** Build a dotted, individually quoted reference: `cat."my schema".tbl`. */
export function qualifiedName(...parts: (string | null | undefined)[]): string {
  return parts.filter((p): p is string => Boolean(p)).map(quoteIdentifier).join(".");
}

/** The three-part name of a table, for display and for SQL alike. */
export function tableRef(catalog: string, schema: string, table: string): string {
  return qualifiedName(catalog, schema, table);
}

/** A `SELECT *` preview statement for a table. */
export function previewStatement(catalog: string, schema: string, table: string, limit = 100): string {
  return `SELECT * FROM ${tableRef(catalog, schema, table)} LIMIT ${limit};`;
}

const STRING_OR_COMMENT = /'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n]*|\/\*[\s\S]*?\*\//g;

/**
 * Whether a statement ends with a LIMIT of its own. The auto limit then stays off,
 * because it would contradict what the user typed.
 */
export function hasOwnLimit(statement: string): boolean {
  const sql = statement.replace(STRING_OR_COMMENT, (token) => (/^['"]/.test(token) ? token : " "));
  return /\blimit\s+\d+(?:\s+offset\s+\d+)?\s*;?\s*$/i.test(sql);
}

const LEADING_COMMENTS = /^(?:\s+|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/)*/;

/**
 * Whether a statement can run a second time without a change to the data.
 *
 * "Download all rows" runs the statement again, so the check is strict: a single query
 * that does not contain the name of a write, also not inside a string. `nextval` counts as
 * a write, because it moves the sequence.
 */
export function isRepeatableQuery(statement: string): boolean {
  const sql = statement.replace(LEADING_COMMENTS, "").replace(/;\s*$/, "");
  if (sql.includes(";")) return false;
  return /^(select|with|from|values|show|describe)\b/i.test(sql) && !/\b(insert|update|delete|merge|nextval)\b/i.test(sql);
}
