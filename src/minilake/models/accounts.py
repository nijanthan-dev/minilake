"""Request and response models for the account-level API."""

from enum import Enum
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict


class Flexible(BaseModel):
    """A body that keeps the fields it does not declare.

    The account API is wide and grows with each SDK version. A record gives back what a
    client stored, so only the fields that minilake reads or requires are declared.
    """

    model_config = ConfigDict(extra="allow")


class HostMetadata(BaseModel):
    """`/.well-known/databricks-config`: what kind of host this is."""

    host_type: str
    cloud: str


class NetworkVpcEndpoints(BaseModel):
    """Endpoints of a network, as IDs of registered VPC endpoints.

    `rest_api` is for the workspace REST API. `dataplane_relay` is for the secure
    cluster connectivity relay.
    """

    rest_api: List[str] = []
    dataplane_relay: List[str] = []


class CreateNetworkRequest(BaseModel):
    network_name: str
    vpc_id: Optional[str] = None
    subnet_ids: Optional[List[str]] = None
    security_group_ids: Optional[List[str]] = None
    vpc_endpoints: Optional[NetworkVpcEndpoints] = None
    gcp_network_info: Optional[Dict[str, Any]] = None


class PrivateAccessLevel(str, Enum):
    ACCOUNT = "ACCOUNT"
    ENDPOINT = "ENDPOINT"


class PrivateAccessSettingsRequest(BaseModel):
    """Body of both create (POST) and replace (PUT)."""

    private_access_settings_name: str
    region: str
    public_access_enabled: bool = False
    private_access_level: PrivateAccessLevel = PrivateAccessLevel.ACCOUNT
    allowed_vpc_endpoint_ids: Optional[List[str]] = None


class CreateVpcEndpointRequest(BaseModel):
    vpc_endpoint_name: str
    aws_vpc_endpoint_id: Optional[str] = None
    aws_account_id: Optional[str] = None
    region: Optional[str] = None
    gcp_vpc_endpoint_info: Optional[Dict[str, Any]] = None


# ------------------------------------------------------------------------- provisioning


class StsRole(BaseModel):
    role_arn: str


class AwsCredentials(BaseModel):
    sts_role: StsRole


class CreateCredentialRequest(BaseModel):
    credentials_name: str
    aws_credentials: AwsCredentials


class RootBucketInfo(BaseModel):
    bucket_name: str


class CreateStorageConfigurationRequest(BaseModel):
    storage_configuration_name: str
    root_bucket_info: RootBucketInfo
    role_arn: Optional[str] = None


class AwsKeyInfo(BaseModel):
    key_arn: str
    key_alias: Optional[str] = None
    key_region: Optional[str] = None
    reuse_key_for_cluster_volumes: Optional[bool] = None


class CustomerManagedKeyRequest(BaseModel):
    use_cases: List[Literal["MANAGED_SERVICES", "STORAGE"]]
    aws_key_info: Optional[AwsKeyInfo] = None
    azure_key_info: Optional[Dict[str, Any]] = None
    gcp_key_info: Optional[Dict[str, Any]] = None


class CreateWorkspaceRequest(Flexible):
    workspace_name: str
    deployment_name: Optional[str] = None
    pricing_tier: str = "ENTERPRISE"
    compute_mode: Literal["HYBRID", "SERVERLESS"] = "HYBRID"


# ---------------------------------------------------------------------------- metastores


class MetastoreFields(Flexible):
    name: str


class CreateMetastoreRequest(BaseModel):
    metastore_info: MetastoreFields


class UpdateMetastoreRequest(BaseModel):
    metastore_info: Dict[str, Any]


class MetastoreAssignmentRequest(BaseModel):
    metastore_assignment: Optional[Dict[str, Any]] = None


class StorageCredentialRequest(BaseModel):
    """Body of both create (POST) and update (PUT)."""

    credential_info: Dict[str, Any]


# ------------------------------------------------------------------------------ identity

Entitlement = Literal[
    "ALLOW_CLUSTER_CREATE",
    "ALLOW_INSTANCE_POOL_CREATE",
    "DATABRICKS_SQL_ACCESS",
    "WORKSPACE_ACCESS",
    "WORKSPACE_ADMIN",
    "WORKSPACE_CONSUME",
]


class ExternalIdRequest(BaseModel):
    external_id: str


class GroupMemberRequest(BaseModel):
    principal_id: int


class WorkspacePermissionsRequest(BaseModel):
    permissions: Optional[List[Literal["ADMIN", "USER"]]] = None


class WorkspaceAssignmentRequest(BaseModel):
    """Body of both create (POST) and update (PATCH). An update has the principal in its path."""

    principal_id: Optional[int] = None
    entitlements: Optional[List[Entitlement]] = None


class GrantRule(BaseModel):
    role: str
    principals: List[str] = []


class RuleSet(BaseModel):
    name: Optional[str] = None
    etag: str = ""
    grant_rules: Optional[List[GrantRule]] = None


class UpdateRuleSetRequest(BaseModel):
    name: str
    rule_set: RuleSet


# --------------------------------------------------------------------------------- OAuth


class FederationPolicyRequest(BaseModel):
    description: Optional[str] = None
    oidc_policy: Optional[Dict[str, Any]] = None


class CreateCustomAppRequest(BaseModel):
    name: str
    redirect_urls: List[str] = []
    confidential: bool = False
    scopes: Optional[List[str]] = None
    user_authorized_scopes: Optional[List[str]] = None
    token_access_policy: Optional[Dict[str, Any]] = None


class CreatePublishedAppRequest(BaseModel):
    app_id: str
    token_access_policy: Optional[Dict[str, Any]] = None


class UpdateAppRequest(BaseModel):
    redirect_urls: Optional[List[str]] = None
    scopes: Optional[List[str]] = None
    user_authorized_scopes: Optional[List[str]] = None
    token_access_policy: Optional[Dict[str, Any]] = None


class CreateSecretRequest(BaseModel):
    lifetime: Optional[str] = None
    scopes: Optional[List[str]] = None


# --------------------------------------------------------------------- serverless network


class CreateNetworkConnectivityRequest(BaseModel):
    name: str
    region: str


class CreatePrivateEndpointRuleRequest(BaseModel):
    domain_names: Optional[List[str]] = None
    endpoint_service: Optional[str] = None
    resource_names: Optional[List[str]] = None
    group_id: Optional[str] = None
    resource_id: Optional[str] = None
    gcp_endpoint: Optional[Dict[str, Any]] = None


class CreatePrivateNetworkGatewayRequest(Flexible):
    display_name: str
    traffic_mode: Literal["ALL_TRAFFIC", "SPECIFIC_DESTINATIONS"]


class CreateEndpointRequest(Flexible):
    display_name: str
    region: str


class NetworkPolicyRequest(Flexible):
    """Body of both create (POST) and replace (PUT)."""

    network_policy_id: Optional[str] = None


class WorkspaceNetworkOptionRequest(BaseModel):
    network_policy_id: Optional[str] = None


# ------------------------------------------------------------------------------ settings


class UpdateSettingRequest(BaseModel):
    setting: Dict[str, Any]
    field_mask: Optional[str] = None
    allow_missing: Optional[bool] = None


class IpAccessListRequest(BaseModel):
    label: str
    list_type: Literal["ALLOW", "BLOCK"]
    ip_addresses: Optional[List[str]] = None


class ReplaceIpAccessListRequest(IpAccessListRequest):
    enabled: bool


# ------------------------------------------------------------------------------- billing


class BudgetFields(Flexible):
    display_name: Optional[str] = None
    alert_configurations: Optional[List[Dict[str, Any]]] = None


class BudgetRequest(BaseModel):
    """Body of both create (POST) and replace (PUT)."""

    budget: BudgetFields


class BudgetPolicyRequest(BaseModel):
    policy_name: Optional[str] = None
    custom_tags: Optional[List[Dict[str, Any]]] = None
    binding_workspace_ids: Optional[List[int]] = None


class CreateBudgetPolicyRequest(BaseModel):
    policy: BudgetPolicyRequest
    request_id: Optional[str] = None


class LogDeliveryFields(BaseModel):
    log_type: Literal["AUDIT_LOGS", "BILLABLE_USAGE"]
    output_format: Literal["CSV", "JSON"]
    credentials_id: str
    storage_configuration_id: str
    config_name: Optional[str] = None
    delivery_path_prefix: Optional[str] = None
    delivery_start_time: Optional[str] = None
    status: Literal["ENABLED", "DISABLED"] = "ENABLED"
    workspace_ids_filter: Optional[List[int]] = None


class CreateLogDeliveryRequest(BaseModel):
    log_delivery_configuration: LogDeliveryFields


class LogDeliveryStatusRequest(BaseModel):
    status: Literal["ENABLED", "DISABLED"]


class UsageDashboardRequest(BaseModel):
    dashboard_type: Optional[str] = None
    workspace_id: Optional[int] = None


# --------------------------------------------------------------------- disaster recovery


class FailoverGroupRequest(BaseModel):
    initial_primary_region: str
    regions: List[str]
    workspace_sets: List[Dict[str, Any]]
    unity_catalog_assets: Optional[Dict[str, Any]] = None


class FailoverRequest(BaseModel):
    target_primary_region: str
    failover_type: Literal["FORCED"]
    etag: Optional[str] = None


class StableUrlRequest(BaseModel):
    initial_workspace_id: str
