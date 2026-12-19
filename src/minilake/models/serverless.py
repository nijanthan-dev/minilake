"""Pydantic models for the serverless engines that MiniLake starts."""

from typing import List, Literal, Optional

from pydantic import BaseModel, Field

from minilake import serverless

State = Literal["PENDING", "RUNNING", "FAILED"]


class CreateInstanceRequest(BaseModel):
    environment_version: str = serverless.LATEST_VERSION
    name: Optional[str] = Field(default=None, pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$")
    port: Optional[int] = Field(default=None, ge=1, le=65535)
    dependencies: List[str] = Field(default_factory=list)


class Instance(BaseModel):
    name: str
    environment_version: str
    dependencies: List[str] = Field(default_factory=list)
    state: State = "PENDING"
    state_message: str = ""
    port: int
    url: str
    container_name: str
    created_at: int


class ListInstancesResponse(BaseModel):
    instances: List[Instance] = Field(default_factory=list)
    environment_versions: List[str] = Field(default_factory=lambda: list(serverless.VERSIONS))


class Environment(BaseModel):
    """One environment version, and whether its image is on this machine."""

    environment_version: str
    state: Literal["NOT_SET_UP", "SETTING_UP", "READY", "FAILED", "UNAVAILABLE"]
    state_message: str = ""


class ListEnvironmentsResponse(BaseModel):
    environments: List[Environment] = Field(default_factory=list)
