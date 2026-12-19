"use client";

import { useQueryClient } from "@tanstack/react-query";
import { useCallback } from "react";
import { toast } from "sonner";

import { abortRequest, startRequest } from "@/lib/active-requests";
import { errorMessage } from "@/lib/api/client";
import { executeStatement } from "@/lib/api/sql";
import { hasOwnLimit } from "@/lib/sql-identifier";
import { useEditorTabsStore } from "@/stores/editor-tabs";
import { useWorkspaceStore } from "@/stores/workspace";

/**
 * Run the SQL of one editor tab and store the outcome against that tab.
 *
 * minilake executes statements synchronously: there is no PENDING/RUNNING to
 * poll for, so "running" here is the lifetime of a single HTTP request, and
 * cancelling means aborting that request. The server sends the statement id only with the
 * result, so there is no id to cancel while the statement runs.
 */
export function useQueryExecution() {
  const queryClient = useQueryClient();
  const setResult = useEditorTabsStore((s) => s.setResult);

  const run = useCallback(
    async (tabId: string, statement: string) => {
      const { warehouseId, catalog, schema, autoLimit, autoLimitRows } = useWorkspaceStore.getState();

      if (!statement.trim()) return;
      if (!warehouseId) {
        toast.error("Select or create a warehouse first");
        return;
      }

      const request = { warehouseId, statement, catalog, schema };
      const active = startRequest(tabId);

      setResult(tabId, { status: "running", executedSql: statement });
      const startedAt = performance.now();

      try {
        const response = await executeStatement({
          ...request,
          rowLimit: autoLimit && !hasOwnLimit(statement) ? autoLimitRows : undefined,
          signal: active.signal,
        });
        if (!active.isCurrent()) return;
        setResult(tabId, {
          status: "succeeded",
          response,
          request,
          elapsedMs: Math.round(performance.now() - startedAt),
          executedSql: statement,
        });
      } catch (error) {
        if (!active.isCurrent()) return;
        if (active.signal.aborted) {
          setResult(tabId, { status: "canceled", executedSql: statement });
        } else {
          setResult(tabId, {
            status: "failed",
            error: errorMessage(error),
            elapsedMs: Math.round(performance.now() - startedAt),
            executedSql: statement,
          });
        }
      } finally {
        active.finish();
        // Both successes and failures land in query history, so the panel is
        // stale either way.
        void queryClient.invalidateQueries({ queryKey: ["query-history"] });
      }
    },
    [queryClient, setResult],
  );

  return { run, cancel: abortRequest };
}
