"""Pydantic models for the local Kafka broker."""

from typing import Dict, List, Literal, Optional

from pydantic import BaseModel, Field

# PENDING while the image downloads or the broker starts. EXTERNAL is a broker of the user.
State = Literal["STOPPED", "PENDING", "RUNNING", "FAILED", "EXTERNAL", "UNAVAILABLE"]


class Broker(BaseModel):
    state: State
    state_message: str = ""
    # The address for jobs, notebooks and pipelines, and the one for programs on this machine.
    bootstrap_servers: Optional[str] = None
    local_bootstrap_servers: Optional[str] = None
    image: Optional[str] = None
    keeps_data: bool = False


class Topic(BaseModel):
    name: str
    partitions: int
    messages: int = Field(description="How many messages the topic has now")


class ListTopicsResponse(BaseModel):
    topics: List[Topic] = Field(default_factory=list)


class CreateTopicRequest(BaseModel):
    name: str = Field(pattern=r"^[a-zA-Z0-9._-]{1,249}$")
    partitions: int = Field(default=1, ge=1, le=100)
    configs: Dict[str, str] = Field(default_factory=dict)


class NewMessage(BaseModel):
    """A text, or with `encoding: base64` any bytes. A message without a value is a delete marker."""

    value: Optional[str] = None
    key: Optional[str] = None
    headers: Dict[str, str] = Field(default_factory=dict)
    partition: Optional[int] = Field(default=None, ge=0)
    encoding: Literal["utf-8", "base64"] = "utf-8"


class SendMessagesRequest(BaseModel):
    messages: List[NewMessage] = Field(min_length=1, max_length=10_000)


class SendMessagesResponse(BaseModel):
    sent: int


class Message(BaseModel):
    """A message of a topic. `encoding` is for the key and the value, when one of them is not text."""

    partition: int
    offset: int
    timestamp: Optional[int] = None
    key: Optional[str] = None
    value: Optional[str] = None
    headers: Dict[str, str] = Field(default_factory=dict)
    encoding: Literal["utf-8", "base64"] = "utf-8"


class ListMessagesResponse(BaseModel):
    messages: List[Message] = Field(default_factory=list)
