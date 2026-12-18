# Terraform & Asset Bundles

## Terraform provider

Point the provider block at the local instance. Nothing else changes.

```hcl
provider "databricks" {
  host  = "http://localhost:8000"
  token = "dev"
}

resource "databricks_catalog" "sandbox" {
  name    = "sandbox"
  comment = "Local sandbox catalog"
}

resource "databricks_schema" "things" {
  catalog_name = databricks_catalog.sandbox.name
  name         = "things"
}

resource "databricks_sql_endpoint" "compute" {
  name         = "local-compute"
  cluster_size = "Small"
}
```

`terraform apply` creates real catalogs and real DuckDB databases. `terraform destroy`
removes them.

This is **tested, not asserted**: `tests/terraform/` runs the real provider through
`apply` → `plan` → `destroy` against a 15-resource config on every suite run, and fails
if the second plan is not empty. Permanent drift — a resource minilake accepts but
reports back differently — is worse than a 501, because it looks like it works until
someone runs `plan` twice.

Resources covered by that test, and therefore known to work:

| | |
|---|---|
| Unity Catalog | `databricks_catalog`, `databricks_schema`, `databricks_grants` |
| SQL | `databricks_sql_endpoint` |
| Identity | `databricks_user`, `databricks_group`, `databricks_group_member`, `databricks_service_principal`, `databricks_token` |
| Secrets | `databricks_secret_scope`, `databricks_secret`, `databricks_secret_acl` |
| Compute | `databricks_cluster_policy`, `databricks_instance_pool` |
| Workspace | `databricks_git_credential` |

Resource types that depend on APIs minilake does not emulate — pipelines/DLT, model
serving, Lakeview dashboards — fail with `501 NOT_IMPLEMENTED` rather than silently
succeeding.

### Account-level resources

The provider uses account-level resources only when the host says that it is an account
console. Give minilake a second name for that, for example with
`MINILAKE_ACCOUNT_HOSTS=127.0.0.1`, and use one provider block for each:

```hcl
provider "databricks" {
  host  = "http://localhost:8000"
  token = "dev"
}

provider "databricks" {
  alias      = "account"
  host       = "http://127.0.0.1:8000"
  account_id = "00000000-0000-0000-0000-000000000000" # any value
  token      = "dev"
}
```

With `provider = databricks.account`, the account-level resources for AWS work:

| Area | Resources |
|---|---|
| Workspaces | `databricks_mws_workspaces`, `databricks_mws_credentials`, `databricks_mws_storage_configurations`, `databricks_mws_customer_managed_keys`, `databricks_mws_networks`, `databricks_mws_vpc_endpoint`, `databricks_mws_private_access_settings`, `databricks_mws_log_delivery` |
| Unity Catalog | `databricks_metastore`, `databricks_metastore_assignment`, `databricks_metastore_data_access`, `databricks_storage_credential` |
| Identity | `databricks_user`, `databricks_group`, `databricks_group_member`, `databricks_service_principal`, their `_role` resources, `databricks_service_principal_secret`, `databricks_mws_permission_assignment`, `databricks_access_control_rule_set` |
| Sign-in | `databricks_account_federation_policy`, `databricks_service_principal_federation_policy`, `databricks_custom_app_integration` |
| Serverless | `databricks_mws_network_connectivity_config`, `databricks_mws_ncc_private_endpoint_rule`, `databricks_mws_ncc_binding`, `databricks_account_network_policy`, `databricks_workspace_network_option` |
| Cost and recovery | `databricks_budget`, `databricks_budget_policy`, `databricks_disaster_recovery_failover_group`, `databricks_disaster_recovery_stable_url` |

These are records: nothing is created in AWS. The `workspace_url` of a new workspace is the address
of this server, and every workspace shows the same data. The suite tests the API through the SDK.
`tests/terraform/` does not cover these resources yet.

As on Databricks, `terraform destroy` deactivates an account user or service principal and does
not delete it. To create the same user again, set `force = true` on `databricks_user`.

> Nothing Terraform creates here is enforced. A `databricks_grants` block is stored and
> read back faithfully, but no privilege is ever checked; the same goes for secret ACLs,
> cluster policies and IP access lists. A plan that applies cleanly against minilake
> says the *shape* of your config is right, not that its access control is.

> The Databricks CLI and provider prefer an `https://` host. minilake can serve TLS itself
> — see [Configuration → Native HTTPS](configuration.md#native-https).

## Databricks Asset Bundles

`databricks bundle deploy` and `bundle run` work against minilake end to end. The CLI uses
the Workspace file-sync endpoints (`workspace-files/import-file` and read) to upload the
bundle's `files/` and to store its Terraform state; the provider then creates `resources`
through minilake's real REST APIs.

Point a target at the local host:

```yaml
targets:
  dev:
    mode: development
    workspace:
      host: http://localhost:8000
```

```bash
databricks bundle deploy -t dev
databricks bundle run my_job -t dev
```

**Job** resources deploy *and execute for real* — a `spark_python_task` runs on real Spark
in a sibling container, and `bundle run` returns its actual output. Other resource types
(pipelines/DLT, serving, ...) depend on APIs minilake does not emulate and are not
supported.

A complete, runnable demo bundle lives in the sibling `databricks/` project.
