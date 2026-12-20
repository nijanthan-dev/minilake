import { apiFetch, MinilakeApiError } from "./client";

export interface TableMonitor {
  table_name: string;
  output_schema_name: string;
  profile_metrics_table_name: string;
  drift_metrics_table_name: string;
  latest_monitor_failure_msg?: string | null;
  snapshot?: object | null;
  time_series?: { timestamp_col: string; granularities: string[] } | null;
  inference_log?: object | null;
}

export interface MonitorRefresh {
  refresh_id: number;
  state: "PENDING" | "RUNNING" | "SUCCESS" | "FAILED" | "CANCELED";
  start_time_ms: number;
  end_time_ms?: number | null;
  trigger?: string;
  message?: string | null;
}

function monitorUrl(fullName: string): string {
  return `/api/2.1/unity-catalog/tables/${encodeURIComponent(fullName)}/monitor`;
}

/** The monitor of a table, or null if it has none. */
export async function getMonitor(fullName: string): Promise<TableMonitor | null> {
  try {
    return await apiFetch<TableMonitor>(monitorUrl(fullName));
  } catch (error) {
    if (error instanceof MinilakeApiError && error.status === 404) return null;
    throw error;
  }
}

/** Watch the whole table. The tables with metrics go into the same schema. */
export function createMonitor(fullName: string, outputSchema: string): Promise<TableMonitor> {
  return apiFetch(monitorUrl(fullName), {
    method: "POST",
    body: { output_schema_name: outputSchema, assets_dir: "/Shared/monitors", snapshot: {} },
  });
}

export function deleteMonitor(fullName: string): Promise<void> {
  return apiFetch(monitorUrl(fullName), { method: "DELETE" });
}

export function refreshMonitor(fullName: string): Promise<MonitorRefresh> {
  return apiFetch(`${monitorUrl(fullName)}/refreshes`, { method: "POST" });
}

/** The refreshes, the newest first. */
export async function listMonitorRefreshes(fullName: string): Promise<MonitorRefresh[]> {
  const data = await apiFetch<{ refreshes?: MonitorRefresh[] }>(`${monitorUrl(fullName)}/refreshes`);
  return [...(data.refreshes ?? [])].sort((a, b) => b.refresh_id - a.refresh_id);
}
