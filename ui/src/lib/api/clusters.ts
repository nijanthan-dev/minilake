import { apiFetch } from "./client";
import type { Cluster, ClusterEvent, CommandResults, Library, LibraryStatus, SparkVersion } from "./types";

const CLUSTERS = "/api/2.1/clusters";

export async function listClusters(): Promise<Cluster[]> {
  const data = await apiFetch<{ clusters?: Cluster[] }>(`${CLUSTERS}/list`);
  return data.clusters ?? [];
}

export async function listSparkVersions(): Promise<SparkVersion[]> {
  const data = await apiFetch<{ versions?: SparkVersion[] }>(`${CLUSTERS}/spark-versions`);
  return data.versions ?? [];
}

export function createCluster(params: {
  cluster_name: string;
  spark_version: string;
  num_workers?: number;
}): Promise<{ cluster_id: string }> {
  return apiFetch(`${CLUSTERS}/create`, { method: "POST", body: params });
}

export function startCluster(clusterId: string): Promise<unknown> {
  return apiFetch(`${CLUSTERS}/start`, { method: "POST", body: { cluster_id: clusterId } });
}

export function restartCluster(clusterId: string): Promise<unknown> {
  return apiFetch(`${CLUSTERS}/restart`, { method: "POST", body: { cluster_id: clusterId } });
}

/** Terminate. Real Databricks keeps the record for history, so does minilake. */
export function terminateCluster(clusterId: string): Promise<unknown> {
  return apiFetch(`${CLUSTERS}/delete`, { method: "POST", body: { cluster_id: clusterId } });
}

/** The only call that actually removes a terminated cluster from the list. */
export function permanentDeleteCluster(clusterId: string): Promise<unknown> {
  return apiFetch(`${CLUSTERS}/permanent-delete`, { method: "POST", body: { cluster_id: clusterId } });
}

export async function listClusterEvents(clusterId: string): Promise<ClusterEvent[]> {
  const data = await apiFetch<{ events?: ClusterEvent[] }>(`${CLUSTERS}/events`, {
    method: "POST",
    body: { cluster_id: clusterId, limit: 100 },
  });
  return data.events ?? [];
}

const LIBRARIES = "/api/2.0/libraries";

export async function listLibraries(clusterId: string): Promise<LibraryStatus[]> {
  const data = await apiFetch<{ library_statuses?: LibraryStatus[] }>(`${LIBRARIES}/cluster-status`, {
    query: { cluster_id: clusterId },
  });
  return data.library_statuses ?? [];
}

export function changeLibrary(action: "install" | "uninstall", clusterId: string, library: Library): Promise<unknown> {
  return apiFetch(`${LIBRARIES}/${action}`, { method: "POST", body: { cluster_id: clusterId, libraries: [library] } });
}

export type CommandLanguage = "python" | "sql";

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Start a context: variables stay between its commands. */
export async function createContext(clusterId: string, language: CommandLanguage): Promise<string> {
  const { id } = await apiFetch<{ id: string }>("/api/1.2/contexts/create", {
    method: "POST",
    body: { clusterId, language },
  });
  for (;;) {
    const context = await apiFetch<{ status: string }>("/api/1.2/contexts/status", {
      query: { clusterId, contextId: id },
    });
    if (context.status === "Running") return id;
    if (context.status === "Error") throw new Error("The context did not start");
    await pause(300);
  }
}

export function destroyContext(clusterId: string, contextId: string): Promise<unknown> {
  return apiFetch("/api/1.2/contexts/destroy", { method: "POST", body: { clusterId, contextId } });
}

/** Run a command in a context, and wait for its result. */
export async function runCommand(
  clusterId: string,
  contextId: string,
  language: CommandLanguage,
  command: string,
): Promise<CommandResults | null> {
  const { id } = await apiFetch<{ id: string }>("/api/1.2/commands/execute", {
    method: "POST",
    body: { clusterId, contextId, language, command },
  });
  for (;;) {
    const status = await apiFetch<{ status: string; results?: CommandResults | null }>("/api/1.2/commands/status", {
      query: { clusterId, contextId, commandId: id },
    });
    if (["Finished", "Error", "Cancelled"].includes(status.status)) return status.results ?? null;
    await pause(300);
  }
}
