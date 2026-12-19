"""The build step that makes the jars of the serverless image smaller."""

import runpy
import zipfile
from pathlib import Path

import pytest

import minilake

SCRIPT = Path(minilake.__file__).parent / "serverless_image" / "slim_jars.py"


@pytest.mark.workflow
@pytest.mark.parametrize("processor, own", [("aarch64", "linux-aarch64"), ("x86_64", "linux64")])
def test_only_the_libraries_of_this_processor_stay(tmp_path, monkeypatch, processor, own):
    monkeypatch.setattr("platform.machine", lambda: processor)
    systems = ["linux-aarch64", "linux64", "linux-aarch64-musl", "linux64-musl", "osx-arm64", "win64", "linux-riscv64"]
    files = {f"librocksdbjni-{system}.so": system.encode() * 50 for system in systems}
    files |= {"org/rocksdb/RocksDB.class": b"\xca\xfe" * 500, "META-INF/LICENSE": b"text"}
    jar = tmp_path / "rocksdbjni-9.8.4.jar"
    with zipfile.ZipFile(jar, "w", zipfile.ZIP_DEFLATED) as out:
        for name, data in files.items():
            out.writestr(name, data)

    assert runpy.run_path(str(SCRIPT))["slim"](jar) == len(systems) - 1

    kept = {f"librocksdbjni-{own}.so", "org/rocksdb/RocksDB.class", "META-INF/LICENSE"}
    with zipfile.ZipFile(jar) as result:
        assert {name: result.read(name) for name in result.namelist()} == {name: files[name] for name in kept}
        assert {entry.compress_type for entry in result.infolist()} == {zipfile.ZIP_STORED}
    assert list(tmp_path.iterdir()) == [jar]


@pytest.mark.workflow
def test_the_system_can_be_in_the_name_of_the_jar(monkeypatch):
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    keep = runpy.run_path(str(SCRIPT))["is_for_this_system"]
    library = "META-INF/native/libnetty_transport_native_epoll_x86_64.so"
    assert keep("netty-transport-native-epoll-4.2.13.Final-linux-x86_64.jar", library)
    assert not keep("netty-transport-native-kqueue-4.2.13.Final-osx-x86_64.jar", library)
