import { apiFetch } from "./client";
import type { StatementResponse } from "./types";

/** Databricks sends every value as text. The grid and the charts need numbers. */
const TYPED = { "X-MiniLake-Values": "typed" };

export interface ExecuteOptions {
  warehouseId: string;
  statement: string;
  catalog?: string | null;
  schema?: string | null;
  /** The server stops after this many rows and sets `manifest.truncated`. */
  rowLimit?: number;
  signal?: AbortSignal;
}

/**
 * Execute a statement.
 *
 * INLINE + JSON_ARRAY is the only combination minilake serves inline, and it
 * returns all rows up to `rowLimit` in `data_array`: there is no follow-up chunk
 * fetch to do for display.
 */
export function executeStatement({
  warehouseId,
  statement,
  catalog,
  schema,
  rowLimit,
  signal,
}: ExecuteOptions): Promise<StatementResponse> {
  return apiFetch<StatementResponse>("/api/2.0/sql/statements", {
    method: "POST",
    headers: TYPED,
    signal,
    body: {
      warehouse_id: warehouseId,
      statement,
      catalog: catalog || undefined,
      schema: schema || undefined,
      row_limit: rowLimit,
      disposition: "INLINE",
      format: "JSON_ARRAY",
    },
  });
}

export function getStatement(statementId: string): Promise<StatementResponse> {
  return apiFetch<StatementResponse>(`/api/2.0/sql/statements/${statementId}`, { headers: TYPED });
}
