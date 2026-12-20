import type { RequestOptions } from "./api/client";

/** An object as the API returns it. Each kind has its own fields. */
export type ApiRecord = Record<string, unknown>;

/** One list of objects that the generic browser can show, create and delete. */
export interface RecordKind {
  id: string;
  label: string;
  singular: string;
  /** The list route. A create is a POST to the same route, unless `createPath` is set. */
  path: string;
  itemsKey: string;
  /** The field that names the object in a delete request. */
  key: string;
  /** The field with the name that a person knows. The default is `key`. */
  title?: string;
  columns: { label: string; field: string }[];
  createPath?: string;
  /** The request body that the create dialog starts with. Without it, there is no create button. */
  template?: ApiRecord;
  /** For the older APIs that delete with a POST and a body. The default is DELETE on path/key. */
  remove?: { path: string; field: string };
  /** The name of the page token in a list request. The default is `page_token`. */
  pageParam?: string;
  /** A button on each row that sends a POST to path/key/`path`. */
  start?: { label: string; path: string };
  note?: string;
}

const UC = "/api/2.1/unity-catalog";
const SCIM = "/api/2.0/preview/scim/v2";
const SCIM_SCHEMA = "urn:ietf:params:scim:schemas:core:2.0";
const COMMENT = { label: "Comment", field: "comment" };
const OWNER = { label: "Owner", field: "owner" };

export const CATALOG_OBJECTS: RecordKind[] = [
  {
    id: "models",
    label: "Models",
    singular: "registered model",
    path: `${UC}/models`,
    itemsKey: "registered_models",
    key: "full_name",
    columns: [OWNER, COMMENT],
    template: { catalog_name: "my_catalog", schema_name: "default", name: "my_model", comment: "" },
  },
  {
    id: "locations",
    label: "External locations",
    singular: "external location",
    path: `${UC}/external-locations`,
    itemsKey: "external_locations",
    key: "name",
    columns: [{ label: "URL", field: "url" }, { label: "Credential", field: "credential_name" }, COMMENT],
    template: { name: "landing", url: "s3://my-bucket/landing", credential_name: "my_credential" },
    note: "MiniLake keeps the record. It does not connect to the cloud account.",
  },
  {
    id: "credentials",
    label: "Credentials",
    singular: "credential",
    path: `${UC}/credentials`,
    itemsKey: "credentials",
    key: "name",
    columns: [{ label: "Purpose", field: "purpose" }, OWNER, COMMENT],
    template: {
      name: "my_credential",
      purpose: "STORAGE",
      aws_iam_role: { role_arn: "arn:aws:iam::123456789012:role/example" },
    },
    note: "MiniLake keeps the record. It does not connect to the cloud account.",
  },
  {
    id: "connections",
    label: "Connections",
    singular: "connection",
    path: `${UC}/connections`,
    itemsKey: "connections",
    key: "name",
    columns: [{ label: "Type", field: "connection_type" }, OWNER, COMMENT],
    template: { name: "my_postgres", connection_type: "POSTGRESQL", options: { host: "localhost", port: "5432" } },
    note: "MiniLake keeps the record. It does not query the other database.",
  },
  {
    id: "shares",
    label: "Shares",
    singular: "share",
    path: `${UC}/shares`,
    itemsKey: "shares",
    key: "name",
    columns: [OWNER, COMMENT],
    template: { name: "my_share", comment: "" },
    note: "MiniLake keeps the record. It has no Delta Sharing server.",
  },
  {
    id: "recipients",
    label: "Recipients",
    singular: "recipient",
    path: `${UC}/recipients`,
    itemsKey: "recipients",
    key: "name",
    columns: [{ label: "Authentication", field: "authentication_type" }, OWNER, COMMENT],
    template: { name: "my_recipient", authentication_type: "TOKEN" },
  },
  {
    id: "tag-policies",
    label: "Tag policies",
    singular: "tag policy",
    path: "/api/2.1/tag-policies",
    itemsKey: "tag_policies",
    key: "tag_key",
    columns: [{ label: "Description", field: "description" }, { label: "Values", field: "values" }],
    template: { tag_key: "sensitivity", values: [{ name: "public" }, { name: "private" }] },
  },
];

export const ALERTS: RecordKind[] = [
  {
    id: "alerts-v2",
    label: "Alerts",
    singular: "alert",
    path: "/api/2.0/alerts",
    itemsKey: "alerts",
    key: "id",
    title: "display_name",
    columns: [{ label: "Query", field: "query_text" }, { label: "State", field: "evaluation.state" }],
    template: {
      display_name: "Too many errors",
      query_text: "SELECT 5 AS errors",
      warehouse_id: "",
      evaluation: {
        source: { name: "errors" },
        comparison_operator: "GREATER_THAN",
        threshold: { value: { double_value: 3 } },
      },
      schedule: { quartz_cron_schedule: "0 0 8 * * ?", timezone_id: "UTC" },
    },
    note: "MiniLake does not run this schedule. A job with an alert task evaluates the alert, and the job can have a schedule.",
  },
  {
    id: "alerts",
    label: "Alerts of a saved query",
    singular: "alert",
    path: "/api/2.0/sql/alerts",
    itemsKey: "results",
    key: "id",
    title: "display_name",
    columns: [{ label: "Query ID", field: "query_id" }, { label: "State", field: "state" }],
    template: {
      alert: {
        display_name: "Too many errors",
        query_id: "",
        condition: {
          op: "GREATER_THAN",
          operand: { column: { name: "errors" } },
          threshold: { value: { double_value: 3 } },
        },
      },
    },
    note: "An alert is evaluated when a SQL task of a job with this alert runs.",
  },
];

export const ACCESS: RecordKind[] = [
  {
    id: "users",
    label: "Users",
    singular: "user",
    path: `${SCIM}/Users`,
    itemsKey: "Resources",
    key: "id",
    title: "userName",
    columns: [{ label: "Name", field: "displayName" }, { label: "Active", field: "active" }],
    template: { schemas: [`${SCIM_SCHEMA}:User`], userName: "ada@example.com", displayName: "Ada" },
    note: "These are records. Each request still has the rights of one user, and no password is necessary.",
  },
  {
    id: "groups",
    label: "Groups",
    singular: "group",
    path: `${SCIM}/Groups`,
    itemsKey: "Resources",
    key: "id",
    title: "displayName",
    columns: [{ label: "Members", field: "members" }],
    template: { schemas: [`${SCIM_SCHEMA}:Group`], displayName: "analysts" },
  },
  {
    id: "service-principals",
    label: "Service principals",
    singular: "service principal",
    path: `${SCIM}/ServicePrincipals`,
    itemsKey: "Resources",
    key: "id",
    title: "displayName",
    columns: [{ label: "Application ID", field: "applicationId" }, { label: "Active", field: "active" }],
    template: { schemas: [`${SCIM_SCHEMA}:ServicePrincipal`], displayName: "ci-robot" },
  },
  {
    id: "tokens",
    label: "Tokens",
    singular: "token",
    path: "/api/2.0/token-management/tokens",
    itemsKey: "token_infos",
    key: "token_id",
    title: "comment",
    columns: [{ label: "Token ID", field: "token_id" }, { label: "Created by", field: "created_by_username" }],
    createPath: "/api/2.0/token/create",
    template: { comment: "my token", lifetime_seconds: 86400 },
    note: "MiniLake accepts each token, so a token here protects nothing.",
  },
];

export const POLICIES: RecordKind[] = [
  {
    id: "cluster-policies",
    label: "Cluster policies",
    singular: "cluster policy",
    path: "/api/2.0/policies/clusters/list",
    itemsKey: "policies",
    key: "policy_id",
    title: "name",
    columns: [{ label: "Policy ID", field: "policy_id" }, { label: "Rules", field: "definition" }],
    createPath: "/api/2.0/policies/clusters/create",
    template: {
      name: "small clusters",
      definition: JSON.stringify({ autotermination_minutes: { type: "range", maxValue: 60, defaultValue: 30 } }),
    },
    remove: { path: "/api/2.0/policies/clusters/delete", field: "policy_id" },
  },
  {
    id: "compute-policies",
    label: "Serverless policies",
    singular: "serverless policy",
    path: "/api/2.0/policies/compute",
    itemsKey: "compute_policies",
    key: "compute_policy_id",
    title: "display_name",
    columns: [{ label: "Policy ID", field: "compute_policy_id" }, { label: "Tags", field: "tags" }],
    template: { display_name: "default", tags: { team: "data" } },
  },
  {
    id: "pools",
    label: "Instance pools",
    singular: "instance pool",
    path: "/api/2.0/instance-pools/list",
    itemsKey: "instance_pools",
    key: "instance_pool_id",
    title: "instance_pool_name",
    columns: [{ label: "Pool ID", field: "instance_pool_id" }, { label: "Node type", field: "node_type_id" }],
    createPath: "/api/2.0/instance-pools/create",
    template: { instance_pool_name: "my-pool", node_type_id: "i3.xlarge", min_idle_instances: 0 },
    remove: { path: "/api/2.0/instance-pools/delete", field: "instance_pool_id" },
  },
  {
    id: "init-scripts",
    label: "Init scripts",
    singular: "global init script",
    path: "/api/2.0/global-init-scripts",
    itemsKey: "scripts",
    key: "script_id",
    title: "name",
    columns: [{ label: "Enabled", field: "enabled" }, { label: "Position", field: "position" }],
    template: { name: "setup", script: "ZWNobyBoZWxsbw==", enabled: false },
    note: "MiniLake keeps the script (base64 text). No cluster runs it.",
  },
];

export const PROJECTS: RecordKind[] = [
  {
    id: "repos",
    label: "Git folders",
    singular: "Git folder",
    path: "/api/2.0/repos",
    itemsKey: "repos",
    key: "id",
    title: "path",
    columns: [{ label: "URL", field: "url" }, { label: "Branch", field: "branch" }],
    template: { url: "https://github.com/<owner>/<repository>", provider: "gitHub" },
    pageParam: "next_page_token",
    note: "The Git folders below /Repos. MiniLake clones the repository from its address. It does not commit or push.",
  },
  {
    id: "pipelines",
    label: "Pipelines",
    singular: "pipeline",
    path: "/api/2.0/pipelines",
    itemsKey: "statuses",
    key: "pipeline_id",
    title: "name",
    columns: [{ label: "State", field: "state" }, { label: "Newest update", field: "latest_updates.0.state" }],
    template: {
      name: "my_pipeline",
      catalog: "my_catalog",
      schema: "default",
      serverless: true,
      libraries: [{ file: { path: "/Workspace/Shared/my_pipeline/tables.sql" } }],
    },
    start: { label: "Start an update", path: "updates" },
    note: "An update runs on Spark in a container, so it needs Docker or Podman.",
  },
  {
    id: "experiments",
    label: "Experiments",
    singular: "experiment",
    path: "/api/2.0/mlflow/experiments/list",
    itemsKey: "experiments",
    key: "experiment_id",
    title: "name",
    columns: [{ label: "Experiment ID", field: "experiment_id" }, { label: "Files", field: "artifact_location" }],
    createPath: "/api/2.0/mlflow/experiments/create",
    template: { name: "/Shared/my_experiment" },
    remove: { path: "/api/2.0/mlflow/experiments/delete", field: "experiment_id" },
    note: "MLflow runs are in the API and in the MLflow client. Models of Unity Catalog are in Catalog objects.",
  },
  {
    id: "search-endpoints",
    label: "AI Search endpoints",
    singular: "AI Search endpoint",
    path: "/api/2.0/vector-search/endpoints",
    itemsKey: "endpoints",
    key: "name",
    columns: [
      { label: "Type", field: "endpoint_type" },
      { label: "State", field: "endpoint_status.state" },
      { label: "Indexes", field: "num_indexes" },
    ],
    template: { name: "my-endpoint", endpoint_type: "STANDARD" },
  },
];

/** The value of a field. A dot goes one level down: `evaluation.state`. */
export function fieldOf(record: ApiRecord, field: string): unknown {
  return field
    .split(".")
    .reduce<unknown>(
      (value, part) => (typeof value === "object" && value !== null ? (value as ApiRecord)[part] : undefined),
      record,
    );
}

/** A value as one line of text for a table cell. */
export function cellText(value: unknown): string {
  if (value === undefined || value === null || value === "") return "-";
  if (typeof value !== "object") return String(value);
  const names = Array.isArray(value) ? value.map((item) => item?.display ?? item?.name ?? item?.value) : [];
  return names.length > 0 && names.every(Boolean) ? names.join(", ") : JSON.stringify(value);
}

export function titleOf(kind: RecordKind, record: ApiRecord): string {
  const title = fieldOf(record, kind.title ?? kind.key);
  return cellText(title || record[kind.key]);
}

/** The request of the `start` button. */
export function startRequest(kind: RecordKind, record: ApiRecord): [path: string, options: RequestOptions] {
  const key = encodeURIComponent(String(record[kind.key]));
  return [`${kind.path}/${key}/${kind.start?.path}`, { method: "POST", body: {} }];
}

/** The request that deletes a record. */
export function removeRequest(kind: RecordKind, record: ApiRecord): [path: string, options: RequestOptions] {
  const key = String(record[kind.key]);
  if (kind.remove) return [kind.remove.path, { method: "POST", body: { [kind.remove.field]: key } }];
  return [`${kind.path}/${encodeURIComponent(key)}`, { method: "DELETE" }];
}
