import { apiFetch } from "./client";

const LINEAGE = "/api/2.0/lineage-tracking";

/** One table or folder before or after a table, with the programs that moved the data. */
export interface LineageNode {
  tableInfo?: { name: string; catalog_name: string; schema_name: string; table_type: string };
  fileInfo?: { path: string };
  jobInfos?: { job_id: string }[];
  pipelineInfos?: { pipeline_id: string }[];
  notebookInfos?: { notebook_id: string }[];
  dashboardInfos?: { dashboard_id: string }[];
}

export interface LineageColumn {
  name: string;
  catalog_name: string;
  schema_name: string;
  table_name: string;
}

export function getTableLineage(
  fullName: string,
): Promise<{ upstreams: LineageNode[]; downstreams: LineageNode[] }> {
  return apiFetch(`${LINEAGE}/table-lineage`, { query: { table_name: fullName, include_entity_lineage: true } });
}

export function getColumnLineage(
  fullName: string,
  column: string,
): Promise<{ upstream_cols: LineageColumn[]; downstream_cols: LineageColumn[] }> {
  return apiFetch(`${LINEAGE}/column-lineage`, { query: { table_name: fullName, column_name: column } });
}

/** What a node shows as its name: the full name of a table, a path, or nothing for a program that only read. */
export function nodeName(node: LineageNode): string | null {
  if (node.tableInfo) {
    return [node.tableInfo.catalog_name, node.tableInfo.schema_name, node.tableInfo.name].join(".");
  }
  return node.fileInfo?.path ?? null;
}

/** The programs of a node, such as `Job 7`. */
export function nodePrograms(node: LineageNode): string[] {
  return [
    ...(node.jobInfos ?? []).map((job) => `Job ${job.job_id}`),
    ...(node.pipelineInfos ?? []).map((pipeline) => `Pipeline ${pipeline.pipeline_id}`),
    ...(node.notebookInfos ?? []).map((notebook) => `Notebook ${notebook.notebook_id}`),
    ...(node.dashboardInfos ?? []).map((dashboard) => `Dashboard ${dashboard.dashboard_id}`),
  ];
}
