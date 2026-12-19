"""Tests for configuration and settings."""

import stat
from pathlib import Path

import pytest

from minilake import docker_executor
from minilake.config import ensure_writable_dir, settings


@pytest.mark.smoke
def test_settings_loaded():
    """Test: Settings are loaded from environment or defaults."""
    assert settings is not None
    assert hasattr(settings, "data_dir")
    assert hasattr(settings, "host")
    assert hasattr(settings, "port")
    print("✓ Settings loaded")


@pytest.mark.smoke
def test_data_dir_is_valid():
    """Test: Data directory setting is valid."""
    assert settings.data_dir is not None
    # Should be a path or string
    data_dir_str = str(settings.data_dir)
    assert len(data_dir_str) > 0
    print(f"✓ Data dir: {data_dir_str}")


@pytest.mark.smoke
def test_host_and_port():
    """Test: Host and port settings."""
    assert settings.host in ["127.0.0.1", "localhost", "0.0.0.0"]
    assert isinstance(settings.port, int)
    assert settings.port > 0
    print(f"✓ Server: {settings.host}:{settings.port}")


@pytest.mark.crud
def test_ensure_writable_dir_opens_up_intermediate_dirs(monkeypatch, tmp_path: Path):
    """Every level from data_dir down to the leaf ends up world-writable.

    Sibling containers run as their own UID (Spark uses 185), so a root-owned
    0755 directory anywhere in the chain makes their writes fail.
    """
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    leaf = tmp_path / "delta" / "cat" / "sch" / "tbl"

    ensure_writable_dir(leaf)

    for path in (tmp_path, tmp_path / "delta", tmp_path / "delta" / "cat", leaf):
        mode = stat.S_IMODE(path.stat().st_mode)
        assert mode & 0o777 == 0o777, f"{path} is {oct(mode)}, not world-writable"

    print("✓ ensure_writable_dir chmods the whole chain up to data_dir")


@pytest.mark.crud
def test_ensure_writable_dir_stops_at_data_dir(monkeypatch, tmp_path: Path):
    """Directories above data_dir are left alone."""
    root = tmp_path / "outer"
    data_dir = root / "data"
    data_dir.mkdir(parents=True)
    root.chmod(0o755)
    monkeypatch.setattr(settings, "data_dir", data_dir)

    ensure_writable_dir(data_dir / "delta")

    assert stat.S_IMODE(root.stat().st_mode) == 0o755
    print("✓ ensure_writable_dir does not walk above data_dir")


@pytest.mark.crud
def test_ensure_writable_dir_keeps_the_permissions_of_a_users_directory(monkeypatch, tmp_path: Path):
    """A directory outside data_dir belongs to the user, also when a link or `..` leads to it."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    monkeypatch.setattr(settings, "data_dir", data_dir)
    external = tmp_path / "mine" / "delta"
    external.mkdir(parents=True)
    external.chmod(0o750)
    (data_dir / "link").symlink_to(external)

    for path in (external, data_dir / "link", data_dir / ".." / "mine" / "delta"):
        ensure_writable_dir(path)
        assert stat.S_IMODE(external.stat().st_mode) == 0o750, f"{path} changed the mode"

    missing = tmp_path / "mine" / "new"
    ensure_writable_dir(missing)
    assert missing.is_dir()
    assert not stat.S_IMODE(missing.stat().st_mode) & 0o002, "a new external directory is not world-writable"


@pytest.mark.crud
@pytest.mark.parametrize("inside,dir_mode,file_mode", [(False, 0o750, 0o640), (True, 0o777, 0o666)])
def test_delta_write_keeps_the_permissions_of_a_users_table(monkeypatch, tmp_path: Path, inside, dir_mode, file_mode):
    """INSERT, UPDATE and DELETE open up a table for the job container only inside data_dir."""
    from minilake.services.sql_statements import _ensure_delta_tree_writable

    data_dir = tmp_path / "data"
    monkeypatch.setattr(settings, "data_dir", data_dir)
    table = (data_dir if inside else tmp_path / "mine") / "table"
    log = table / "_delta_log"
    log.mkdir(parents=True)
    commit = log / "00000000000000000000.json"
    commit.write_text("{}")
    commit.chmod(0o640)
    for path in (table, log):
        path.chmod(0o750)

    _ensure_delta_tree_writable(str(table))

    assert [stat.S_IMODE(p.stat().st_mode) for p in (table, log, commit)] == [dir_mode, dir_mode, file_mode]


@pytest.mark.workflow
def test_make_tree_writable(tmp_path):
    (tmp_path / "cat" / "schema").mkdir(parents=True, mode=0o755)
    file = tmp_path / "cat" / "schema" / "data.csv"
    file.write_text("a")
    file.chmod(0o644)
    docker_executor.make_tree_writable(tmp_path)
    assert stat.S_IMODE(file.parent.stat().st_mode) == 0o777
    assert stat.S_IMODE(file.stat().st_mode) == 0o666
