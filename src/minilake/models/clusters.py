"""Clusters API models."""

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict


class CreateClusterRequest(BaseModel):
    """The fields that minilake acts on have a type here. `CLUSTER_FIELDS` names every other
    field of a cluster, such as aws_attributes or data_security_mode. Those come back unchanged."""

    model_config = ConfigDict(extra="allow")

    spark_version: str
    cluster_name: Optional[str] = None
    node_type_id: Optional[str] = None
    driver_node_type_id: Optional[str] = None
    num_workers: Optional[int] = None
    autotermination_minutes: Optional[int] = None
    spark_conf: Optional[Dict[str, str]] = None
    spark_env_vars: Optional[Dict[str, str]] = None
    custom_tags: Optional[Dict[str, str]] = None
    autoscale: Optional[Dict[str, Any]] = None
    policy_id: Optional[str] = None
    instance_pool_id: Optional[str] = None
    driver_instance_pool_id: Optional[str] = None
    apply_policy_default_values: Optional[bool] = None


# What a client can set, as in ClusterAttributes and ClusterSize of the SDK.
CLUSTER_FIELDS = frozenset(CreateClusterRequest.model_fields) - {"apply_policy_default_values"} | {
    "aws_attributes",
    "azure_attributes",
    "cluster_log_conf",
    "data_security_mode",
    "dependency_mode",
    "docker_image",
    "driver_node_type_flexibility",
    "enable_elastic_disk",
    "enable_local_disk_encryption",
    "gcp_attributes",
    "init_scripts",
    "is_single_node",
    "kind",
    "remote_disk_throughput",
    "runtime_engine",
    "single_user_name",
    "ssh_public_keys",
    "total_initial_remote_disk_size",
    "use_ml_runtime",
    "worker_node_type_flexibility",
    "workload_type",
}


class EditClusterRequest(CreateClusterRequest):
    cluster_id: str


class UpdateClusterRequest(BaseModel):
    """Partial edit. Unlike `edit`, only the fields named in `update_mask` are
    applied, which is what makes it safe to change one setting without resending
    (and thereby blanking) the rest of the spec."""

    cluster_id: str
    update_mask: Optional[str] = None
    cluster: Optional[Dict[str, Any]] = None

    class Config:
        extra = "allow"


class CreateClusterResponse(BaseModel):
    cluster_id: str


class ClusterInfo(BaseModel):
    model_config = ConfigDict(extra="allow")

    cluster_id: str
    cluster_name: Optional[str] = None
    spark_version: str
    node_type_id: Optional[str] = None
    driver_node_type_id: Optional[str] = None
    num_workers: Optional[int] = None
    autotermination_minutes: Optional[int] = None
    spark_conf: Optional[Dict[str, str]] = None
    spark_env_vars: Optional[Dict[str, str]] = None
    custom_tags: Optional[Dict[str, str]] = None
    autoscale: Optional[Dict[str, Any]] = None
    state: str
    state_message: str = ""
    creator_user_name: str = "minilake-user"
    start_time: Optional[int] = None
    terminated_time: Optional[int] = None
    last_restarted_time: Optional[int] = None
    default_tags: Optional[Dict[str, str]] = None
    pinned_by_user_name: Optional[str] = None
    policy_id: Optional[str] = None
    instance_pool_id: Optional[str] = None
    driver_instance_pool_id: Optional[str] = None


class ListClustersResponse(BaseModel):
    clusters: List[ClusterInfo] = []
    next_page_token: Optional[str] = None


class ClusterIdRequest(BaseModel):
    cluster_id: str


class RestartClusterRequest(BaseModel):
    cluster_id: str
    restart_user: Optional[str] = None


class ResizeClusterRequest(BaseModel):
    cluster_id: str
    num_workers: Optional[int] = None
    autoscale: Optional[Dict[str, Any]] = None


class ChangeClusterOwnerRequest(BaseModel):
    cluster_id: str
    owner_username: str


class ClusterEventsRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    cluster_id: str
    start_time: Optional[int] = None
    end_time: Optional[int] = None
    order: Optional[str] = None
    event_types: Optional[List[str]] = None
    offset: Optional[int] = None
    limit: Optional[int] = None
    page_size: Optional[int] = None
    page_token: Optional[str] = None


class ClusterEventsResponse(BaseModel):
    events: List[Dict[str, Any]] = []
    total_count: int = 0
    next_page_token: Optional[str] = None
    next_page: Optional[Dict[str, Any]] = None


class NodeType(BaseModel):
    node_type_id: str
    memory_mb: int
    num_cores: float
    description: str
    category: Optional[str] = None


class ListNodeTypesResponse(BaseModel):
    node_types: List[NodeType]


class ListZonesResponse(BaseModel):
    zones: List[str]
    default_zone: str


class SparkVersion(BaseModel):
    key: str
    name: str


class GetSparkVersionsResponse(BaseModel):
    versions: List[SparkVersion]
