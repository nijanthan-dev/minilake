"""Account state survives a restart when MINILAKE_PERSIST=1."""

import shutil
import tempfile

import pytest
from databricks.sdk import AccountClient
from persistence_helpers import _free_port, _start_minilake, _stop_minilake

from minilake.services.accounts import store


@pytest.mark.serial
def test_account_principals_and_networks_survive_restart():
    data_dir = tempfile.mkdtemp(prefix="minilake_accounts_persist_")
    port = _free_port()
    proc = None
    try:
        proc = _start_minilake(port, data_dir)
        client = AccountClient(host=f"http://127.0.0.1:{port}", account_id="acct", token="dev", auth_type="pat")
        group = client.groups.create(display_name="platform")
        endpoint = client.vpc_endpoints.create(vpc_endpoint_name="relay", aws_vpc_endpoint_id="vpce-1")

        _stop_minilake(proc)
        proc = _start_minilake(port, data_dir)

        assert client.groups.get(group.id).display_name == "platform"
        assert client.vpc_endpoints.get(endpoint.vpc_endpoint_id).aws_vpc_endpoint_id == "vpce-1"
    finally:
        if proc is not None:
            _stop_minilake(proc)
        shutil.rmtree(data_dir, ignore_errors=True)


@pytest.mark.crud
def test_state_of_an_older_version_gets_the_built_in_records(monkeypatch: pytest.MonkeyPatch):
    """Version 1.10 saved only principals and network records. The rest appears when it loads."""
    monkeypatch.setattr(store, "_state", {"accounts": {}})
    group = {"id": "1", "displayName": "platform"}
    saved = {"scim": {"Users": {}, "Groups": {"1": group}, "ServicePrincipals": {}}, "networks": {"n": {"a": 1}}}
    store.restore_state({"accounts": {"acct": saved}})

    acct = store.account("acct")
    assert acct["scim"]["Groups"] == {"1": group}
    assert acct["networks"] == {"n": {"a": 1}}
    assert len(acct["workspaces"]) == len(acct["metastores"]) == len(acct["metastore_assignments"]) == 1
    assert list(acct["network_policies"]) == ["default-policy"]
    assert acct["budgets"] == {}
