"""Policy families, and whether clusters and jobs comply with their cluster policy.

`w.policy_families`, `w.policy_compliance_for_clusters` and `w.policy_compliance_for_jobs` use
these routes. A policy does not stop a create or an edit here. These routes compare the stored
settings with the rules of the policy, and `enforce-compliance` really changes them.
"""

import json
import re
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Body, Depends

from minilake.errors import DatabricksError
from minilake.services import cluster_policies
from minilake.services.paging import Page

router = APIRouter(tags=["policy_compliance"])
Spec = Dict[str, Any]
_MISSING = object()

# The families that Databricks names. The rules here are short examples, not a copy of its rules.
_FAMILIES: Dict[str, Tuple[str, str, Spec]] = {
    "personal-vm": (
        "Personal Compute",
        "A cluster with one node for one person",
        {
            "num_workers": {"type": "fixed", "value": 0},
            "data_security_mode": {"type": "fixed", "value": "SINGLE_USER"},
            "autotermination_minutes": {"type": "unlimited", "defaultValue": 4320},
        },
    ),
    "shared-compute": (
        "Shared Compute",
        "A cluster for a group of people",
        {
            "data_security_mode": {"type": "fixed", "value": "USER_ISOLATION"},
            "autotermination_minutes": {"type": "unlimited", "defaultValue": 120},
        },
    ),
    "power-user": (
        "Power User Compute",
        "A cluster with more nodes for one person",
        {
            "data_security_mode": {"type": "fixed", "value": "SINGLE_USER"},
            "autotermination_minutes": {"type": "unlimited", "defaultValue": 120},
        },
    ),
    "job-cluster": (
        "Job Compute",
        "A cluster for automated work",
        {"cluster_type": {"type": "fixed", "value": "job"}},
    ),
}


def _family(family_id: str) -> Dict[str, Any]:
    if family_id not in _FAMILIES:
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Policy family '{family_id}' does not exist")
    name, description, rules = _FAMILIES[family_id]
    return {
        "policy_family_id": family_id,
        "name": name,
        "description": description,
        "definition": json.dumps(rules),
    }


@router.get("/api/2.0/policy-families", summary="List the policy families")
async def list_families(page: Page = Depends()) -> Dict[str, Any]:
    return page.of("policy_families", [_family(family_id) for family_id in _FAMILIES])


@router.get("/api/2.0/policy-families/{policy_family_id}", summary="Get a policy family")
async def get_family(policy_family_id: str) -> Dict[str, Any]:
    return _family(policy_family_id)


# -------------------------------------------------------------------------------------- rules


def _rules(policy_id: str) -> Dict[str, Spec]:
    """The rules of a policy by attribute. Its own rules come after those of its family."""
    policy = cluster_policies._get_or_404(policy_id)
    family = policy.get("policy_family_id")
    rules = dict(_FAMILIES[family][2]) if family in _FAMILIES else {}
    for field in ("definition", "policy_family_definition_overrides"):
        rules |= json.loads(policy.get(field) or "{}")
    return rules


def _value(spec: Spec, path: str) -> Any:
    """The value at `custom_tags.team`. The key of a map such as spark_conf can have dots too."""
    if path in spec:
        return _MISSING if spec[path] is None else spec[path]
    head, _, rest = path.partition(".")
    inner = spec.get(head)
    if isinstance(inner, dict) and rest:
        return _value(inner, rest)
    return _MISSING


def _with(spec: Spec, path: str, value: Any) -> Spec:
    head, _, rest = path.partition(".")
    if not rest:
        return {**spec, path: value}
    # spark_conf, spark_env_vars and custom_tags are maps, so the rest of the path is one key.
    inner = spec.get(head) or {}
    is_map = head in ("spark_conf", "spark_env_vars", "custom_tags")
    return {**spec, head: {**inner, rest: value} if is_map else _with(inner, rest, value)}


def _problem(rule: Spec, value: Any) -> Optional[str]:
    """Why a value breaks a rule, or None."""
    kind, missing = rule.get("type"), value is _MISSING
    if missing:
        required = kind in ("fixed", "allowlist", "blocklist", "regex", "range") and not rule.get("isOptional")
        return "a value is required" if required or rule.get("isRequired") else None
    if kind == "forbidden":
        return "a value is not allowed"
    if kind == "fixed" and str(value) != str(rule.get("value")):
        return f"the value must be {rule.get('value')}, not {value}"
    if kind == "allowlist" and str(value) not in map(str, rule.get("values", [])):
        return f"{value} is not one of {', '.join(map(str, rule.get('values', [])))}"
    if kind == "blocklist" and str(value) in map(str, rule.get("values", [])):
        return f"{value} is not allowed"
    if kind == "regex" and not re.fullmatch(rule.get("pattern", ""), str(value)):
        return f"{value} does not match {rule.get('pattern')}"
    if kind == "range":
        low, high = rule.get("minValue", float("-inf")), rule.get("maxValue", float("inf"))
        if not isinstance(value, (int, float)) or not low <= value <= high:
            return f"{value} is not from {low} to {high}"
    return None


def _broken(spec: Spec, kind: str) -> Dict[str, Tuple[Spec, str]]:
    """(rule, problem) of each attribute that breaks the policy of a cluster."""
    facts = {**spec, "cluster_type": kind}
    broken = {}
    for path, rule in _rules(spec["policy_id"]).items():
        # MiniLake has no prices, and an init script rule can name any position with `*`.
        if path != "dbus_per_hour" and "*" not in path and (problem := _problem(rule, _value(facts, path))):
            broken[path] = (rule, problem)
    return broken


def with_defaults(spec: Spec) -> Spec:
    """The spec with the fixed and the default values of its policy where it has no value."""
    for path, rule in _rules(spec["policy_id"]).items():
        value = rule.get("value", rule.get("defaultValue"))
        if path != "cluster_type" and value is not None and _value(spec, path) is _MISSING:
            spec = _with(spec, path, value)
    return spec


def _enforced(spec: Spec, kind: str) -> Tuple[Spec, List[Dict[str, Any]]]:
    """The spec after the policy, and what changed."""
    fixed, changes = with_defaults(spec), []
    for path, (rule, problem) in _broken(fixed, kind).items():
        value = rule.get("value", rule.get("defaultValue"))
        if rule.get("type") != "forbidden" and (value is None or path == "cluster_type"):
            message = f"The policy cannot be enforced, because it has no value for {path}: {problem}"
            raise DatabricksError("INVALID_PARAMETER_VALUE", message)
        fixed = _with(fixed, path, None if rule.get("type") == "forbidden" else value)
    for path in _rules(spec["policy_id"]):
        before, after = (None if v is _MISSING else v for v in (_value(spec, path), _value(fixed, path)))
        if before != after:
            change = {"field": path, "previous_value": before, "new_value": after}
            changes.append({k: v if k == "field" else str(v) for k, v in change.items() if v is not None})
    return fixed, changes


def _compliance(violations: Dict[str, str]) -> Dict[str, Any]:
    return {"is_compliant": not violations} | ({"violations": violations} if violations else {})


# ----------------------------------------------------------------------------------- clusters

_CLUSTERS = "/api/2.0/policies/clusters"


def _cluster(cluster_id: str) -> Spec:
    from minilake.services import clusters

    return clusters._get_or_404(cluster_id)


def _cluster_compliance(cluster: Spec) -> Dict[str, Any]:
    return _compliance({path: problem for path, (_, problem) in _broken(cluster, "all-purpose").items()})


def _with_policy(spec: Spec, what: str) -> Spec:
    if not spec.get("policy_id"):
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"{what} has no policy")
    return spec


@router.get(_CLUSTERS + "/get-compliance", summary="Compare a cluster with its policy")
async def cluster_compliance(cluster_id: str) -> Dict[str, Any]:
    return _cluster_compliance(_with_policy(_cluster(cluster_id), f"Cluster '{cluster_id}'"))


@router.get(_CLUSTERS + "/list-compliance", summary="Compare every cluster of a policy with it")
async def list_cluster_compliance(policy_id: str, page: Page = Depends()) -> Dict[str, Any]:
    from minilake.services import clusters

    cluster_policies._get_or_404(policy_id)
    used = [c for c in clusters._state["clusters"].values() if c.get("policy_id") == policy_id]
    return page.of("clusters", [{"cluster_id": c["cluster_id"], **_cluster_compliance(c)} for c in used])


@router.post(_CLUSTERS + "/enforce-compliance", summary="Change a cluster so that it follows its policy")
async def enforce_cluster(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    from minilake.models.clusters import ClusterIdRequest
    from minilake.services import clusters

    cluster = _with_policy(_cluster(body.get("cluster_id")), f"Cluster '{body.get('cluster_id')}'")
    if cluster["state"] not in ("RUNNING", "TERMINATED"):
        raise DatabricksError("INVALID_STATE", f"The cluster is {cluster['state']}. It must be RUNNING or TERMINATED")
    fixed, changes = _enforced(cluster, "all-purpose")
    if changes and not body.get("validate_only"):
        cluster.update(fixed)
        clusters._event(cluster, "EDITED", user="minilake-user")
        await clusters.restart_cluster(ClusterIdRequest(cluster_id=cluster["cluster_id"]))
    return {"has_changes": bool(changes), "changes": changes}


@router.post(_CLUSTERS + ":cancelPendingClusterEnforcement", summary="Cancel an enforcement that waits")
async def cancel_enforcement(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    """MiniLake enforces a policy at once, so nothing ever waits."""
    _cluster(body.get("cluster_id"))
    if not body.get("allow_missing"):
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", "This cluster has no pending enforcement")
    return {}


# --------------------------------------------------------------------------------------- jobs

_JOBS = "/api/2.0/policies/jobs"


def _job_clusters(settings: Spec) -> Dict[str, Tuple[Spec, Spec]]:
    """(holder, cluster) by a name for each cluster of a job that has a policy."""
    holders = {h["job_cluster_key"]: h for h in settings.get("job_clusters") or []}
    holders |= {h["task_key"]: h for h in settings.get("tasks") or []}
    return {k: (h, h["new_cluster"]) for k, h in holders.items() if (h.get("new_cluster") or {}).get("policy_id")}


def _job_settings(job_id: Any) -> Spec:
    from minilake.services import jobs

    return jobs._job_or_404(int(job_id))["settings"]


def _job_compliance(settings: Spec) -> Dict[str, Any]:
    return _compliance(
        {
            f"{key}.{path}": problem
            for key, (_, cluster) in _job_clusters(settings).items()
            for path, (_, problem) in _broken(cluster, "job").items()
        }
    )


@router.get(_JOBS + "/get-compliance", summary="Compare the clusters of a job with their policies")
async def job_compliance(job_id: int) -> Dict[str, Any]:
    return _job_compliance(_job_settings(job_id))


@router.get(_JOBS + "/list-compliance", summary="Compare every job that uses a policy with it")
async def list_job_compliance(policy_id: str, page: Page = Depends()) -> Dict[str, Any]:
    from minilake.services import jobs

    cluster_policies._get_or_404(policy_id)
    found = []
    for job_id, job in jobs._state["jobs"].items():
        if any(cluster["policy_id"] == policy_id for _, cluster in _job_clusters(job["settings"]).values()):
            found.append({"job_id": int(job_id), **_job_compliance(job["settings"])})
    return page.of("jobs", found)


@router.post(_JOBS + "/enforce-compliance", summary="Change the clusters of a job so that they follow their policies")
async def enforce_job(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    settings = _job_settings(body.get("job_id"))
    changed = json.loads(json.dumps(settings))
    changes = []
    for key, (holder, cluster) in _job_clusters(changed).items():
        holder["new_cluster"], cluster_changes = _enforced(cluster, "job")
        changes += [{**change, "field": f"{key}.{change['field']}"} for change in cluster_changes]
    if changes and not body.get("validate_only"):
        settings.update(changed)
    return {"has_changes": bool(changes), "job_cluster_changes": changes, "settings": changed}
