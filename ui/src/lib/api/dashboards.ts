import { apiFetch } from "./client";
import type { Dashboard } from "./types";

const DASHBOARDS = "/api/2.0/lakeview/dashboards";

export async function listDashboards(): Promise<Dashboard[]> {
  const all: Dashboard[] = [];
  let pageToken: string | undefined;
  do {
    const page = await apiFetch<{ dashboards?: Dashboard[]; next_page_token?: string | null }>(DASHBOARDS, {
      query: { page_token: pageToken },
    });
    all.push(...(page.dashboards ?? []));
    pageToken = page.next_page_token ?? undefined;
  } while (pageToken);
  return all;
}

/** A list does not have the content, so the page reads the selected dashboard itself. */
export function getDashboard(id: string): Promise<Dashboard> {
  return apiFetch<Dashboard>(`${DASHBOARDS}/${id}`);
}

export function createDashboard(
  dashboard: Pick<Dashboard, "display_name" | "serialized_dashboard" | "warehouse_id">,
): Promise<Dashboard> {
  return apiFetch<Dashboard>(DASHBOARDS, { method: "POST", body: dashboard });
}

export function publishDashboard(id: string): Promise<unknown> {
  return apiFetch(`${DASHBOARDS}/${id}/published`, { method: "POST", body: {} });
}

export function trashDashboard(id: string): Promise<unknown> {
  return apiFetch(`${DASHBOARDS}/${id}`, { method: "DELETE" });
}
