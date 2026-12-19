"""Unity Catalog Pydantic models."""

from typing import Any, Dict, List, Optional

from pydantic import BaseModel

from minilake.errors import DatabricksError


class CatalogInfo(BaseModel):
    """Catalog metadata."""

    name: str
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    created_at: Optional[int] = None
    updated_at: Optional[int] = None

    class Config:
        extra = "allow"


class SchemaInfo(BaseModel):
    """Schema metadata."""

    name: str
    catalog_name: str
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    full_name: Optional[str] = None
    created_at: Optional[int] = None
    updated_at: Optional[int] = None

    class Config:
        extra = "allow"


class ColumnInfo(BaseModel):
    """Column metadata, matching the SDK's `catalog.ColumnInfo`.

    Every type field is optional because the SDK's is: callers legitimately send only
    `type_name`, only `type_text`, or both. `resolved_type_text()` picks whichever is
    present so the caller does not have to send a redundant pair.
    """

    name: str
    type_text: Optional[str] = None
    type_name: Optional[str] = None
    type_precision: Optional[int] = None
    type_scale: Optional[int] = None
    type_json: Optional[str] = None
    position: Optional[int] = None
    nullable: bool = True
    comment: Optional[str] = None

    class Config:
        extra = "allow"

    def resolved_type_text(self) -> str:
        """The type spelling to parse, preferring the explicit text over the enum name.

        DECIMAL is the one case where `type_name` alone is not enough: the precision and
        scale live in their own fields.
        """
        if self.type_text:
            return self.type_text
        if self.type_name:
            if self.type_name.upper() == "DECIMAL" and self.type_precision is not None:
                return f"DECIMAL({self.type_precision},{self.type_scale or 0})"
            return self.type_name
        raise DatabricksError("INVALID_REQUEST", f"Column '{self.name}' needs either type_text or type_name")


class TableInfo(BaseModel):
    """Table metadata."""

    name: str
    catalog_name: str
    schema_name: str
    full_name: Optional[str] = None
    # Spark's Unity Catalog connector reads this from the table it just fetched and sends
    # it back to /temporary-table-credentials, without it, it cannot request access.
    table_id: Optional[str] = None
    table_type: str = "MANAGED"
    data_source_format: Optional[str] = None
    storage_location: Optional[str] = None
    comment: Optional[str] = None
    columns: Optional[List[ColumnInfo]] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    created_at: Optional[int] = None
    updated_at: Optional[int] = None

    class Config:
        extra = "allow"


class VolumeInfo(BaseModel):
    """Volume metadata (external file storage)."""

    name: str
    catalog_name: str
    schema_name: str
    full_name: Optional[str] = None
    volume_type: str = "MANAGED"
    storage_location: Optional[str] = None
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    created_at: Optional[int] = None
    updated_at: Optional[int] = None

    class Config:
        extra = "allow"


class CreateCatalogRequest(BaseModel):
    """Request to create a catalog. The fields from `storage_root` on are records."""

    name: str
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    storage_root: Optional[str] = None
    options: Optional[Dict[str, str]] = None
    connection_name: Optional[str] = None
    provider_name: Optional[str] = None
    share_name: Optional[str] = None
    custom_max_retention_hours: Optional[int] = None
    managed_encryption_settings: Optional[Dict[str, Any]] = None


class CreateSchemaRequest(BaseModel):
    """Request to create a schema. The fields from `storage_root` on are records."""

    name: str
    catalog_name: str
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    storage_root: Optional[str] = None
    custom_max_retention_hours: Optional[int] = None
    secret_storage: Optional[Dict[str, Any]] = None


class UpdateSchemaRequest(BaseModel):
    """Request to update a schema."""

    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    custom_max_retention_hours: Optional[int] = None
    enable_predictive_optimization: Optional[str] = None
    secret_storage: Optional[Dict[str, Any]] = None
    new_name: Optional[str] = None


class UpdateCatalogRequest(BaseModel):
    """Request to update a catalog."""

    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    options: Optional[Dict[str, str]] = None
    isolation_mode: Optional[str] = None
    custom_max_retention_hours: Optional[int] = None
    enable_predictive_optimization: Optional[str] = None
    managed_encryption_settings: Optional[Dict[str, Any]] = None
    new_name: Optional[str] = None


class UpdateTableRequest(BaseModel):
    """Request to update a table's metadata."""

    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None


class UpdateVolumeRequest(BaseModel):
    """Request to update a volume's metadata."""

    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    owner: Optional[str] = None
    new_name: Optional[str] = None


class CreateTableRequest(BaseModel):
    """Request to create a table."""

    name: str
    catalog_name: str
    schema_name: str
    table_type: str = "MANAGED"
    data_source_format: Optional[str] = None
    storage_location: Optional[str] = None
    columns: Optional[List[ColumnInfo]] = None
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None
    # For a VIEW: its query in Spark SQL, and the tables that the query reads.
    view_definition: Optional[str] = None
    view_dependencies: Optional[Dict[str, Any]] = None


class CreateVolumeRequest(BaseModel):
    """Request to create a volume."""

    name: str
    catalog_name: str
    schema_name: str
    volume_type: str = "MANAGED"
    storage_location: Optional[str] = None
    comment: Optional[str] = None
    properties: Optional[Dict[str, str]] = None


class TemporaryCredentials(BaseModel):
    """Credentials vended for one table or path.

    Every field is null here, which is the same answer the reference Unity Catalog server
    gives for a `file://` location: there is nothing to vend, because the data sits on a
    filesystem the client already has. minilake's tables always live on the shared volume,
    so this is the only shape it ever needs to return.
    """

    aws_temp_credentials: Optional[Dict[str, str]] = None
    azure_user_delegation_sas: Optional[Dict[str, str]] = None
    gcp_oauth_token: Optional[Dict[str, str]] = None
    expiration_time: Optional[int] = None


class MetastoreAssignment(BaseModel):
    """Response to GET /current-metastore-assignment.

    Clients call this during setup to learn which metastore the workspace is
    attached to. minilake has exactly one, synthetic metastore.
    """

    metastore_id: str
    workspace_id: Optional[int] = None
    default_catalog_name: Optional[str] = None


class MetastoreInfo(BaseModel):
    """A metastore, as returned by metastore_summary / metastores list and get."""

    metastore_id: str
    name: str
    owner: Optional[str] = None
    global_metastore_id: Optional[str] = None
    cloud: Optional[str] = None
    region: Optional[str] = None
    storage_root: Optional[str] = None
    privilege_model_version: Optional[str] = None
    delta_sharing_scope: Optional[str] = None
    external_access_enabled: Optional[bool] = None
    created_at: Optional[int] = None
    created_by: Optional[str] = None
    updated_at: Optional[int] = None
    updated_by: Optional[str] = None


class ListMetastoresResponse(BaseModel):
    metastores: List[MetastoreInfo] = []
    next_page_token: Optional[str] = None


class FunctionParameterInfo(BaseModel):
    """One parameter of a UC function."""

    name: str
    type_text: Optional[str] = None
    type_name: Optional[str] = None
    type_json: Optional[str] = None
    position: Optional[int] = None
    comment: Optional[str] = None
    parameter_mode: Optional[str] = None
    parameter_type: Optional[str] = None
    parameter_default: Optional[str] = None


class FunctionParameterInfos(BaseModel):
    parameters: Optional[List[FunctionParameterInfo]] = None


class CreateFunctionRequest(BaseModel):
    """Body of POST /functions.

    The SDK nests the whole function under `function_info`, so that wrapper is
    accepted alongside a flat body: real clients send the wrapper.
    """

    function_info: Optional[Dict] = None

    class Config:
        extra = "allow"


class FunctionInfo(BaseModel):
    """A UC function. `routine_definition` holds the SQL body."""

    name: str
    catalog_name: str
    schema_name: str
    full_name: Optional[str] = None
    function_id: Optional[str] = None
    metastore_id: Optional[str] = None
    input_params: Optional[FunctionParameterInfos] = None
    return_params: Optional[FunctionParameterInfos] = None
    data_type: Optional[str] = None
    full_data_type: Optional[str] = None
    routine_body: Optional[str] = None
    routine_definition: Optional[str] = None
    parameter_style: Optional[str] = None
    is_deterministic: Optional[bool] = None
    sql_data_access: Optional[str] = None
    is_null_call: Optional[bool] = None
    security_type: Optional[str] = None
    specific_name: Optional[str] = None
    external_language: Optional[str] = None
    comment: Optional[str] = None
    properties: Optional[str] = None
    owner: Optional[str] = None
    created_at: Optional[int] = None
    created_by: Optional[str] = None
    updated_at: Optional[int] = None
    updated_by: Optional[str] = None


class UpdateFunctionRequest(BaseModel):
    owner: Optional[str] = None

    class Config:
        extra = "allow"


class ListFunctionsResponse(BaseModel):
    functions: List[FunctionInfo] = []
    next_page_token: Optional[str] = None
