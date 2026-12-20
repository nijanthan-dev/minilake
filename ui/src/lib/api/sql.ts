import { apiFetch, MinilakeApiError } from "./client";
import type { StatementResponse } from "./types";

/** Databricks sends every value as text. The grid and the charts need numbers. */
const TYPED = { "X-MiniLake-Values": "typed" };

/** The time between two questions about a statement that has not ended. */
const POLL_MS = 500;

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
 *
 * The server answers RUNNING for a statement that takes long, such as a MERGE in
 * Spark. This asks again until it ends.
 */
export async function executeStatement({
  warehouseId,
  statement,
  catalog,
  schema,
  rowLimit,
  signal,
}: ExecuteOptions): Promise<StatementResponse> {
  let response = await apiFetch<StatementResponse>("/api/2.0/sql/statements", {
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
  while (response.status.state === "PENDING" || response.status.state === "RUNNING") {
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
    response = await getStatement(response.statement_id, signal);
  }
  if (response.status.state !== "SUCCEEDED") {
    const { state, error } = response.status;
    throw new MinilakeApiError(400, error?.error_code ?? state, error?.message ?? `The statement is ${state}`);
  }
  return response;
}

function getStatement(statementId: string, signal?: AbortSignal): Promise<StatementResponse> {
  return apiFetch<StatementResponse>(`/api/2.0/sql/statements/${statementId}`, { headers: TYPED, signal });
}
