"""Regression tests for Unity Catalog, file APIs, secrets, pools and warehouses."""

import asyncio
import base64

import pytest
import requests

from minilake.errors import DatabricksError
from minilake.services import dbfs, files, secrets, unity_catalog, workspace

UC = "/api/2.1/unity-catalog"


@pytest.fixture
def api(minilake_server):
    """Call the server with plain HTTP, so a test can send what the SDK would not."""

    def call(method: str, path: str, **kwargs) -> requests.Response:
        return requests.request(method, minilake_server + path, timeout=30, **kwargs)

    return call


@pytest.fixture
def names(catalog_and_schema):
    cat, schema = catalog_and_schema
    return {"catalog_name": cat.name, "schema_name": schema.name}


@pytest.fixture
def prefix(names):
    return f"{names['catalog_name']}.{names['schema_name']}"


@pytest.fixture
def run_sql(api):
    warehouse = api("POST", "/api/2.0/sql/warehouses", json={"name": "w"}).json()["id"]

    def run(statement: str) -> requests.Response:
        return api("POST", "/api/2.0/sql/statements", json={"warehouse_id": warehouse, "statement": statement})

    return run


@pytest.fixture
def local_data_dir(monkeypatch, tmp_path):
    """For tests that call an endpoint function directly, without the server."""
    monkeypatch.setattr(files.settings, "data_dir", tmp_path)
    return tmp_path


def _b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def _table(api, names, name="t", **extra) -> requests.Response:
    body = {**names, "name": name, "columns": [{"name": "a", "type_text": "int"}], **extra}
    return api("POST", f"{UC}/tables", json=body)


# ---------------------------------------------------------------------------
# Volumes
# ---------------------------------------------------------------------------


@pytest.mark.error
@pytest.mark.parametrize("suffix", ["{catalog}.{schema}.", "{catalog}..", "%2E%2E"])
def test_empty_volume_name_deletes_nothing(api, names, suffix):
    api("POST", f"{UC}/volumes", json={**names, "name": "v"})
    path = f"/api/2.0/fs/files/Volumes/{names['catalog_name']}/{names['schema_name']}/v/f.txt"
    api("PUT", path, data=b"data")

    name = suffix.format(catalog=names["catalog_name"], schema=names["schema_name"])
    assert api("GET", f"{UC}/volumes/{name}").status_code == 400
    assert api("DELETE", f"{UC}/volumes/{name}").status_code == 400
    assert api("GET", path).content == b"data"


@pytest.mark.error
def test_file_apis_do_not_remove_the_volume_root(api, names, prefix):
    api("POST", f"{UC}/volumes", json={**names, "name": "v"})
    root = "/Volumes/" + prefix.replace(".", "/") + "/v"

    assert api("DELETE", f"/api/2.0/fs/directories{root}").status_code == 400
    assert api("POST", "/api/2.0/dbfs/delete", json={"path": root, "recursive": True}).status_code == 400
    move = api("POST", "/api/2.0/dbfs/move", json={"source_path": root, "destination_path": "/moved"})
    assert move.status_code == 400
    assert api("PUT", f"/api/2.0/fs/files{root}/a.txt", data=b"1").status_code == 204

    # Content below the root stays deletable.
    api("PUT", f"/api/2.0/fs/directories{root}/sub")
    assert api("DELETE", f"/api/2.0/fs/directories{root}/sub").status_code == 204


# ---------------------------------------------------------------------------
# Names ignore case
# ---------------------------------------------------------------------------


@pytest.mark.crud
def test_names_that_differ_in_case_are_the_same_object(api, run_sql):
    api("POST", f"{UC}/catalogs", json={"name": "Case_Cat"})
    try:
        api("POST", f"{UC}/schemas", json={"name": "Raw", "catalog_name": "case_cat"})
        names = {"catalog_name": "CASE_CAT", "schema_name": "RAW"}
        table = _table(api, names, "T1").json()
        assert table["full_name"] == "Case_Cat.Raw.T1"
        api("POST", f"{UC}/volumes", json={**names, "name": "Vol"})
        api("POST", f"{UC}/functions", json={**names, "name": "Fn", "routine_body": "SQL", "routine_definition": "1"})
        run_sql("INSERT INTO case_cat.raw.t1 VALUES (1)")
        run_sql("CREATE TABLE case_cat.raw.ViaSql (a int)")

        duplicates = [
            api("POST", f"{UC}/catalogs", json={"name": "case_cat"}),
            api("POST", f"{UC}/schemas", json={"name": "RAW", "catalog_name": "Case_Cat"}),
            _table(api, names, "t1"),
            _table(api, names, "VIASQL"),
            api("POST", f"{UC}/volumes", json={**names, "name": "VOL"}),
            api("POST", f"{UC}/functions", json={**names, "name": "FN"}),
        ]
        assert [r.status_code for r in duplicates] == [409] * 6

        for path, full_name in {
            "catalogs/CASE_CAT": "Case_Cat",
            "schemas/case_cat.raw": "Case_Cat.Raw",
            "tables/case_cat.raw.t1": "Case_Cat.Raw.T1",
            "tables/case_cat.raw.VIASQL": "Case_Cat.Raw.ViaSql",
            "volumes/case_cat.raw.vol": "Case_Cat.Raw.Vol",
            "functions/case_cat.raw.fn": "Case_Cat.Raw.Fn",
        }.items():
            found = api("GET", f"{UC}/{path}").json()
            assert found.get("full_name", found["name"]) == full_name

        assert len(api("GET", f"{UC}/schemas", params={"catalog_name": "CASE_CAT"}).json()["schemas"]) == 2
        assert len(api("GET", f"{UC}/tables", params=names).json()["tables"]) == 2
        assert len(api("GET", f"{UC}/volumes", params=names).json()["volumes"]) == 1
        assert len(api("GET", f"{UC}/functions", params=names).json()["functions"]) == 1
        assert api("PUT", "/api/2.0/fs/files/Volumes/case_cat/RAW/VOL/f", data=b"1").status_code == 204
        assert api("GET", "/api/2.0/fs/files/Volumes/Case_Cat/Raw/Vol/f").content == b"1"
        assert run_sql("SELECT a FROM case_cat.raw.t1").json()["result"]["data_array"] == [["1"]]
        assert api("DELETE", f"{UC}/tables/case_cat.raw.VIASQL").status_code == 200
        assert api("DELETE", f"{UC}/schemas/CASE_CAT.RAW", params={"force": "true"}).status_code == 200
        assert api("GET", f"{UC}/schemas/Case_Cat.Raw").status_code == 404
    finally:
        assert api("DELETE", f"{UC}/catalogs/CASE_CAT", params={"force": "true"}).status_code == 200


@pytest.mark.crud
def test_grants_ignore_case(api, names, prefix):
    change = {"changes": [{"principal": "bob", "add": ["USE_SCHEMA"]}]}
    api("PATCH", f"{UC}/permissions/SCHEMA/{prefix.upper()}", json=change)
    _table(api, names)

    direct = api("GET", f"{UC}/permissions/SCHEMA/{prefix}").json()
    assert direct["privilege_assignments"] == [{"principal": "bob", "privileges": ["USE_SCHEMA"]}]
    effective = api("GET", f"{UC}/effective-permissions/TABLE/{prefix.upper()}.T").json()
    assert effective["privilege_assignments"][0]["privileges"][0]["inherited_from_name"] == prefix


@pytest.mark.error
@pytest.mark.parametrize("name", ["system", "Unity_Catalog", "temp", "main"])
def test_reserved_catalog_name_is_rejected(api, name):
    response = api("POST", f"{UC}/catalogs", json={"name": name})
    assert response.status_code == 400
    assert "reserved" in response.json()["message"]
    assert api("GET", f"{UC}/catalogs/{name}").status_code == 404


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------


@pytest.mark.error
def test_struct_field_name_cannot_add_sql(api, names, prefix, run_sql):
    run_sql(f"CREATE TABLE {prefix}.victim (a int)")
    evil = f'STRUCT<a" INTEGER)); DROP TABLE {prefix}.victim; --:INT>'
    _table(api, names, "evil", columns=[{"name": "a", "type_text": evil}])
    assert run_sql(f"SELECT * FROM {prefix}.victim").status_code == 200


@pytest.mark.crud
def test_declared_columns_survive_the_round_trip(api, names, prefix, run_sql):
    columns = [
        {"name": "id", "type_text": "int", "nullable": False},
        {"name": "s", "type_text": "STRUCT<order:INT,my col:STRUCT<end:INT>,x:INT>"},
    ]
    created = _table(api, names, columns=columns).json()["columns"]
    fetched = api("GET", f"{UC}/tables/{prefix}.t").json()["columns"]

    assert [c["nullable"] for c in fetched] == [False, True]
    assert fetched[1]["type_text"] == "struct<order:int,my col:struct<end:int>,x:int>"
    assert [c["type_json"] for c in fetched] == [c["type_json"] for c in created]
    assert run_sql(f"INSERT INTO {prefix}.t VALUES (NULL, NULL)").status_code == 400


@pytest.mark.workflow
def test_table_dropped_with_sql_is_forgotten(api, names, prefix, run_sql):
    _table(api, names, "one", comment="old")
    _table(api, names, "two")
    api("PATCH", f"{UC}/permissions/TABLE/{prefix}.one", json={"changes": [{"principal": "bob", "add": ["SELECT"]}]})
    run_sql(f"DROP TABLE {prefix}.one")
    run_sql(f"DROP TABLE {prefix}.two")

    _table(api, {**names, "schema_name": "default"}, "three")
    run_sql(f"DROP TABLE {names['catalog_name']}.default.three")
    assert api("DELETE", f"{UC}/schemas/{names['catalog_name']}.default").status_code == 200

    assert api("GET", f"{UC}/tables/{prefix}.one/exists").json() == {"table_exists": False}
    assert api("GET", f"{UC}/tables/{prefix}.one").status_code == 404
    assert api("GET", f"{UC}/tables", params=names).json()["tables"] == []
    created = _table(api, names, "one")
    assert created.status_code == 200
    assert "comment" not in created.json()
    assert api("GET", f"{UC}/permissions/TABLE/{prefix}.one").json()["privilege_assignments"] == []


@pytest.mark.crud
def test_table_made_with_sql_can_be_updated(api, prefix, run_sql):
    run_sql(f"CREATE TABLE {prefix}.via_sql (a int)")
    table_id = api("GET", f"{UC}/tables/{prefix}.via_sql").json()["table_id"]
    assert api("PATCH", f"{UC}/tables/{prefix}.via_sql", json={"owner": "bob"}).json()["owner"] == "bob"
    fetched = api("GET", f"{UC}/tables/{prefix}.via_sql").json()
    assert (fetched["owner"], fetched["table_id"]) == ("bob", table_id)


@pytest.mark.crud
def test_delete_removes_a_view(api, prefix, run_sql):
    run_sql(f"CREATE VIEW {prefix}.vw AS SELECT 1 AS a")
    assert api("DELETE", f"{UC}/tables/{prefix}.vw").status_code == 200
    assert api("GET", f"{UC}/tables/{prefix}.vw").status_code == 404
    assert run_sql(f"SELECT * FROM {prefix}.vw").status_code == 400


def _external(api, names, location) -> requests.Response:
    return _table(api, names, "ext", table_type="EXTERNAL", data_source_format="DELTA", storage_location=str(location))


@pytest.mark.crud
def test_external_table_stays_without_native_table(api, names, prefix, tmp_path):
    assert _external(api, names, tmp_path / "ext").status_code == 200
    assert api("GET", f"{UC}/tables/{prefix}.ext").status_code == 200
    assert len(api("GET", f"{UC}/tables", params=names).json()["tables"]) == 1
    assert _external(api, names, tmp_path / "ext").status_code == 409
    assert api("DELETE", f"{UC}/tables/{prefix}.ext").status_code == 200
    assert api("GET", f"{UC}/tables/{prefix}.ext").status_code == 404


@pytest.mark.error
def test_storage_location_that_cannot_be_created_is_rejected(api, names, prefix):
    # A folder inside a file. The server can run in another container, so the file must exist there too.
    response = _external(api, names, "/etc/passwd/t")
    assert response.status_code == 400
    assert api("GET", f"{UC}/tables/{prefix}.ext").status_code == 404


@pytest.mark.crud
def test_storage_location_uri_makes_no_relative_folder(local_data_dir, monkeypatch, tmp_path):
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    unity_catalog._create_storage_dir("s3://bucket/t")
    unity_catalog._create_storage_dir(f"file://{tmp_path}/delta/a%20b")
    assert list(cwd.iterdir()) == []
    assert (tmp_path / "delta" / "a b").is_dir()


# ---------------------------------------------------------------------------
# Grants, rename, functions
# ---------------------------------------------------------------------------


@pytest.mark.crud
@pytest.mark.parametrize("kind", ["table", "volume", "function"])
def test_new_object_has_no_old_grants(api, names, prefix, kind):
    body = {**names, "name": "x", "routine_body": "SQL", "routine_definition": "1"}
    if kind == "table":
        body["columns"] = [{"name": "a", "type_text": "int"}]
    permissions = f"{UC}/permissions/{kind.upper()}/{prefix}.x"

    api("POST", f"{UC}/{kind}s", json=body)
    api("PATCH", permissions, json={"changes": [{"principal": "bob", "add": ["ALL_PRIVILEGES"]}]})
    assert api("DELETE", f"{UC}/{kind}s/{prefix}.x").status_code == 200
    assert api("POST", f"{UC}/{kind}s", json=body).status_code == 200
    assert api("GET", permissions).json()["privilege_assignments"] == []


@pytest.mark.error
def test_rejected_grant_request_changes_nothing(api, prefix):
    changes = [{"principal": "eve", "add": ["USE_SCHEMA"]}, {"add": ["USE_SCHEMA"]}]
    permissions = f"{UC}/permissions/SCHEMA/{prefix}"
    assert api("PATCH", permissions, json={"changes": changes}).status_code == 400
    assert api("GET", permissions).json()["privilege_assignments"] == []


@pytest.mark.crud
def test_owner_is_stored_and_rename_is_rejected(api, names, prefix):
    api("POST", f"{UC}/volumes", json={**names, "name": "v"})
    for path in (f"catalogs/{names['catalog_name']}", f"schemas/{prefix}", f"volumes/{prefix}.v"):
        name = path.rpartition("/")[2].rpartition(".")[2]
        renamed = api("PATCH", f"{UC}/{path}", json={"new_name": "other", "owner": "eve"})
        assert (renamed.status_code, renamed.json()["error_code"]) == (501, "NOT_IMPLEMENTED")
        assert api("GET", f"{UC}/{path}").json()["owner"] == "minilake-user"

        assert api("PATCH", f"{UC}/{path}", json={"new_name": name, "owner": "bob"}).status_code == 200
        assert api("GET", f"{UC}/{path}").json()["owner"] == "bob"


@pytest.mark.error
@pytest.mark.parametrize("bad", [{"input_params": {"parameters": [{"type_text": "int"}]}}, {"properties": {"a": "b"}}])
def test_invalid_function_is_not_stored(api, names, bad):
    body = {**names, "name": "f", "routine_body": "SQL", "routine_definition": "1", **bad}
    response = api("POST", f"{UC}/functions", json={"function_info": body})
    assert response.status_code == 400
    assert response.json()["error_code"] == "INVALID_PARAMETER_VALUE"
    assert api("GET", f"{UC}/functions", params=names).json()["functions"] == []


@pytest.mark.error
def test_restore_skips_an_invalid_function(monkeypatch):
    monkeypatch.setattr(unity_catalog, "_state", {**unity_catalog.get_state()})
    good = {"name": "f", "catalog_name": "c", "schema_name": "s", "full_name": "c.s.f"}
    unity_catalog.restore_state({"functions": {"c.s.f": good, "c.s.bad": {**good, "input_params": "x"}}})
    assert list(unity_catalog._state["functions"]) == ["c.s.f"]


@pytest.mark.crud
def test_functions_are_paged(api, names):
    for name in ("f1", "f2", "f3"):
        api("POST", f"{UC}/functions", json={**names, "name": name})

    seen, token = [], None
    while True:
        params = {**names, "max_results": 2, "page_token": token}
        page = api("GET", f"{UC}/functions", params=params).json()
        seen.append([f["name"] for f in page["functions"]])
        token = page.get("next_page_token")
        if token is None:
            break
    assert seen == [["f1", "f2"], ["f3"]]
    assert len(api("GET", f"{UC}/functions", params={**names, "max_results": 0}).json()["functions"]) == 3
    assert api("GET", f"{UC}/functions", params={**names, "max_results": -1}).status_code == 400
    assert api("GET", f"{UC}/functions", params={**names, "page_token": "x"}).status_code == 400


# ---------------------------------------------------------------------------
# Files, DBFS, workspace
# ---------------------------------------------------------------------------


@pytest.mark.error
def test_path_conflicts_are_client_errors(api):
    fs, db, ws = "/api/2.0/fs", "/api/2.0/dbfs", "/api/2.0/workspace"
    api("PUT", f"{fs}/directories/dir1")
    api("PUT", f"{fs}/files/file1", data=b"x")
    api("POST", f"{ws}/import", json={"path": "/wf", "content": ""})

    responses = [
        api("PUT", f"{fs}/files/dir1", data=b"x"),
        api("PUT", f"{fs}/files/file1/x", data=b"x"),
        api("PUT", f"{fs}/files/file1/x/y", data=b"x"),
        api("PUT", f"{fs}/directories/file1"),
        api("GET", f"{fs}/files/a%00b"),
        api("PUT", f"{fs}/files/{'n' * 300}", data=b"x"),
        api("POST", f"{db}/mkdirs", json={"path": "/file1"}),
        api("POST", f"{db}/mkdirs", json={"path": "/file1/x"}),
        api("POST", f"{db}/put", json={"path": "/dir1", "overwrite": True, "contents": ""}),
        api("POST", f"{db}/put", json={"path": "/file1/x", "contents": ""}),
        api("POST", f"{db}/create", json={"path": "/dir1", "overwrite": True}),
        api("POST", f"{db}/move", json={"source_path": "/dir1", "destination_path": "/file1/x"}),
        api("POST", f"{ws}/mkdirs", json={"path": "/wf"}),
        api("POST", f"{ws}/import", json={"path": "/wf/x", "content": ""}),
        api("POST", f"{ws}-files/import-file/wf/x", data=b"x"),
    ]
    assert [r.status_code for r in responses] == [400] * len(responses)
    assert responses[6].json()["error_code"] == "RESOURCE_ALREADY_EXISTS"

    handle = api("POST", f"{db}/create", json={"path": "/file1/x"}).json()
    assert api("POST", f"{db}/close", json=handle).status_code == 400


class _SlowUpload:
    """A request whose body arrives after the other upload started."""

    def __init__(self, content: bytes):
        self.content = content

    async def body(self) -> bytes:
        await asyncio.sleep(0)
        return self.content


@pytest.mark.error
@pytest.mark.parametrize("upload", [files.upload_file, workspace.import_file])
def test_only_one_concurrent_upload_without_overwrite_succeeds(local_data_dir, upload):
    async def both():
        uploads = [upload("lock", _SlowUpload(body), overwrite=False) for body in (b"first", b"second")]
        return await asyncio.gather(*uploads, return_exceptions=True)

    results = asyncio.run(both())
    errors = [r for r in results if isinstance(r, Exception)]
    assert len(errors) == 1
    assert errors[0].error_code == "RESOURCE_ALREADY_EXISTS"


@pytest.mark.crud
def test_lists_skip_links_without_a_target(local_data_dir):
    for root in ("dbfs", "workspace"):
        (local_data_dir / root / "d").mkdir(parents=True)
        (local_data_dir / root / "d" / "ok").write_text("x")
        (local_data_dir / root / "d" / "broken").symlink_to(local_data_dir / "missing")

    assert [f["name"] for f in asyncio.run(files.list_directory_contents("d"))["contents"]] == ["ok"]
    assert [f.path for f in asyncio.run(dbfs.list_files("/d")).files] == ["/d/ok"]
    assert [o.path for o in asyncio.run(workspace.list_objects("/d")).objects] == ["/d/ok"]


@pytest.mark.error
@pytest.mark.parametrize("params", [{"offset": -1}, {"length": -1}])
def test_dbfs_read_rejects_negative_range(api, params):
    api("POST", "/api/2.0/dbfs/put", json={"path": "/ten", "contents": _b64("0123456789")})
    response = api("GET", "/api/2.0/dbfs/read", params={"path": "/ten", **params})
    assert (response.status_code, response.json()["error_code"]) == (400, "INVALID_PARAMETER_VALUE")


# ---------------------------------------------------------------------------
# Secrets, pools, warehouses
# ---------------------------------------------------------------------------


@pytest.mark.crud
def test_secret_bytes_are_decoded(monkeypatch):
    monkeypatch.setattr(secrets, "_state", {"scopes": {"s": {"secrets": {}, "acls": {}}}})

    def put(**value):
        asyncio.run(secrets.put_secret(secrets.PutSecretRequest(scope="s", key="k", **value)))
        return secrets.resolve_secret_value("s", "k")

    assert put(bytes_value=_b64("hunter2")) == "hunter2"
    assert put(string_value="hunter2") == "hunter2"
    assert put(string_value=_b64("hunter2")) == _b64("hunter2")
    with pytest.raises(DatabricksError) as error:
        put(bytes_value="!!not base64!!")
    assert error.value.status_code == 400


@pytest.mark.error
def test_pool_edit_rejects_a_name_in_use(api):
    path = "/api/2.0/instance-pools"
    for name in ("p1", "p2"):
        pool_id = api("POST", f"{path}/create", json={"instance_pool_name": name}).json()["instance_pool_id"]
    taken = api("POST", f"{path}/edit", json={"instance_pool_id": pool_id, "instance_pool_name": "p1"})
    assert (taken.status_code, taken.json()["error_code"]) == (400, "RESOURCE_ALREADY_EXISTS")
    same = api("POST", f"{path}/edit", json={"instance_pool_id": pool_id, "instance_pool_name": "p2"})
    assert same.status_code == 200


@pytest.mark.crud
def test_warehouse_returns_tags_and_channel(api):
    path = "/api/2.0/sql/warehouses"
    config = {"tags": {"custom_tags": [{"key": "team", "value": "x"}]}, "channel": {"name": "CHANNEL_NAME_PREVIEW"}}
    warehouse_id = api("POST", path, json={"name": "w", **config}).json()["id"]
    fetched = api("GET", f"{path}/{warehouse_id}").json()
    assert {key: fetched.get(key) for key in config} == config
