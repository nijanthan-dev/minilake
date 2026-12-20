"""Service modules for minilake API groups.

Each service module exposes:
- router: FastAPI APIRouter with the endpoints. `routers` is a list of them, for a service whose
  paths have more than one prefix.
- _state: its data, a dict. A service without data leaves it out.
- get_state() -> dict, restore_state(data: dict) -> None, reset() -> None: for the snapshot and
  for /_minilake/reset. A service defines one only when the standard function is not enough.

Services are lazily imported and selectively enabled based on MINILAKE_SERVICES env var.
"""

import copy
import importlib
import logging
from typing import Any, Optional

from fastapi import APIRouter

from minilake.config import settings

logger = logging.getLogger(__name__)

# Registry of available services (name -> module name)
SERVICE_REGISTRY = {
    "identity": "minilake.services.identity",
    "scim": "minilake.services.scim",
    "tokens": "minilake.services.tokens",
    "dbfs": "minilake.services.dbfs",
    "files": "minilake.services.files",
    "sql_statements": "minilake.services.sql_statements",
    "sql_warehouses": "minilake.services.sql_warehouses",
    "saved_queries": "minilake.services.saved_queries",
    "visualizations": "minilake.services.visualizations",
    "alerts": "minilake.services.alerts",
    "alerts_v2": "minilake.services.alerts_v2",
    "preview_sql": "minilake.services.preview_sql",
    "unity_catalog": "minilake.services.unity_catalog",
    "grants": "minilake.services.grants",
    "uc_storage": "minilake.services.uc_storage",
    "uc_tables": "minilake.services.uc_tables",
    "data_quality": "minilake.services.data_quality",
    "lineage": "minilake.services.lineage",
    "uc_models": "minilake.services.uc_models",
    "uc_governance": "minilake.services.uc_governance",
    "sharing": "minilake.services.sharing",
    "workspace": "minilake.services.workspace",
    "repos": "minilake.services.repos",
    "clusters": "minilake.services.clusters",
    "cluster_policies": "minilake.services.cluster_policies",
    "workspace_settings": "minilake.services.workspace_settings",
    "dashboards": "minilake.services.dashboards",
    "compute_policies": "minilake.services.compute_policies",
    "policy_compliance": "minilake.services.policy_compliance",
    "libraries": "minilake.services.libraries",
    "command_execution": "minilake.services.command_execution",
    "instance_pools": "minilake.services.instance_pools",
    "jobs": "minilake.services.jobs",
    "pipelines": "minilake.services.pipelines",
    "mlflow_tracking": "minilake.services.mlflow_tracking",
    "model_registry": "minilake.services.model_registry",
    "mlflow_traces": "minilake.services.mlflow_traces",
    "mlflow_issues": "minilake.services.mlflow_issues",
    "uc_mlflow": "minilake.services.uc_mlflow",
    "vector_search": "minilake.services.vector_search",
    "ai_search": "minilake.services.ai_search",
    "secrets": "minilake.services.secrets",
    "permissions": "minilake.services.permissions",
    "workspace_identity": "minilake.services.workspace_identity",
    "workspace_admin": "minilake.services.workspace_admin",
    "serverless": "minilake.services.serverless",
    "kafka": "minilake.services.kafka",
    "ai": "minilake.services.ai",
    # FastAPI compares a request with the routes in this order. The account API has more than
    # 200 routes, so it comes after the services that get most of the requests.
    "accounts": "minilake.services.accounts",
    "catchall": "minilake.services.catchall",
}

_loaded_modules: dict[str, Any] = {}


def should_load_service(service_name: str) -> bool:
    """Check if a service should be loaded based on MINILAKE_SERVICES env var."""
    return settings.should_enable_service(service_name)


def _add_state_functions(module: Any) -> None:
    """Give a service the standard state functions that it does not define itself."""
    fresh = copy.deepcopy(getattr(module, "_state", {}))

    def get_state() -> dict[str, Any]:
        return getattr(module, "_state", {}).copy()

    def restore_state(data: dict[str, Any]) -> None:
        getattr(module, "_state", {}).update(data)

    async def reset() -> None:
        # The dict stays the same object, because other objects can hold it.
        state = getattr(module, "_state", {})
        state.clear()
        state.update(copy.deepcopy(fresh))

    for function in (get_state, restore_state, reset):
        if not hasattr(module, function.__name__):
            setattr(module, function.__name__, function)


def get_service_module(service_name: str) -> Optional[Any]:
    """Lazily import and cache a service module."""
    if service_name in _loaded_modules:
        return _loaded_modules[service_name]

    if service_name not in SERVICE_REGISTRY:
        logger.warning(f"Unknown service: {service_name}")
        return None

    if not should_load_service(service_name):
        logger.debug(f"Service {service_name} is disabled")
        return None

    try:
        module_name = SERVICE_REGISTRY[service_name]
        module = importlib.import_module(module_name)
        _add_state_functions(module)
        _loaded_modules[service_name] = module
        logger.info(f"Loaded service: {service_name}")
        return module
    except Exception as e:
        logger.error(f"Failed to load service {service_name}: {e}")
        return None


def get_enabled_routers() -> list[tuple[str, APIRouter]]:
    """Get list of (service_name, router) for all enabled services."""
    routers = []
    for service_name in SERVICE_REGISTRY.keys():
        module = get_service_module(service_name)
        if module:
            found = getattr(module, "routers", None) or [module.router]
            routers.extend((service_name, router) for router in found)
    return routers


def get_state_functions() -> dict[str, dict[str, Any]]:
    """Get state management functions (get_state/restore_state/reset) for all enabled services."""
    functions = {}
    for service_name in SERVICE_REGISTRY.keys():
        module = get_service_module(service_name)
        if module:
            functions[service_name] = {name: getattr(module, name) for name in ("get_state", "restore_state", "reset")}
    return functions
