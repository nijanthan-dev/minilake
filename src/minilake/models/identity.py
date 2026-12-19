"""Identity/SCIM models."""

from pydantic import BaseModel


class User(BaseModel):
    """User object (minimal, internal use)."""

    id: str
    user_name: str = "minilake-user"
    display_name: str = "MiniLake Test User"
    active: bool = True
    emails: list[dict[str, str]] = [{"value": "test@minilake.local", "type": "work"}]
