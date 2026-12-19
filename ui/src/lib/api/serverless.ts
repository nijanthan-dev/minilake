import { apiFetch } from "./client";
import type { ServerlessInstance } from "./types";

const INSTANCES = "/_minilake/serverless/instances";

export interface ServerlessInstances {
  instances: ServerlessInstance[];
  environment_versions: string[];
}

export function listInstances(): Promise<ServerlessInstances> {
  return apiFetch(INSTANCES);
}

export function createInstance(params: {
  environment_version: string;
  name?: string;
  dependencies?: string[];
}): Promise<ServerlessInstance> {
  return apiFetch(INSTANCES, { method: "POST", body: params });
}

export function deleteInstance(name: string): Promise<unknown> {
  return apiFetch(`${INSTANCES}/${encodeURIComponent(name)}`, { method: "DELETE" });
}
