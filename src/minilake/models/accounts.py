"""Request and response models for the account-level API."""

from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel


class HostMetadata(BaseModel):
    """`/.well-known/databricks-config`: what kind of host this is."""

    host_type: str
    cloud: str


class NetworkVpcEndpoints(BaseModel):
    """PrivateLink endpoints of a network, as IDs of registered VPC endpoints.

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
