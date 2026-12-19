export interface DashboardDataset {
  name: string;
  title: string;
  sql: string;
}

interface StoredDataset {
  name?: string;
  displayName?: string;
  query?: string;
  queryLines?: string[];
}

/** The datasets in the text of a dashboard. Text that is not JSON has none. */
export function datasetsOf(serialized: string | null | undefined): DashboardDataset[] {
  let datasets: StoredDataset[] | undefined;
  try {
    datasets = JSON.parse(serialized || "{}").datasets;
  } catch {
    return [];
  }
  return (Array.isArray(datasets) ? datasets : []).map((dataset, index) => ({
    name: dataset.name ?? String(index),
    title: dataset.displayName || dataset.name || `Dataset ${index + 1}`,
    sql: (dataset.queryLines ?? []).join("") || dataset.query || "",
  }));
}

/** The text of a dashboard with one dataset and one table that shows it. */
export function newDashboard(sql: string): string {
  return JSON.stringify({
    datasets: [{ name: "main", displayName: "main", queryLines: [sql] }],
    pages: [{ name: "page", displayName: "Page 1", layout: [] }],
  });
}
