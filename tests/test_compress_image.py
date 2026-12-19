"""scripts/compress_image.py makes the layers of a release image smaller and changes nothing else."""

import hashlib
import importlib.util
import json
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / "scripts" / "compress_image.py"
TAR = "application/vnd.oci.image.layer.v1.tar"

pytestmark = [
    pytest.mark.skipif(sys.version_info < (3, 14), reason="zstd is in the standard library from Python 3.14"),
    pytest.mark.skipif(not SCRIPT.exists(), reason="the scripts folder is not in this image"),
]


@pytest.fixture
def script():
    spec = importlib.util.spec_from_file_location("compress_image", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _add(layout, data: bytes, **fields) -> dict:
    digest = hashlib.sha256(data).hexdigest()
    (layout / "blobs" / "sha256" / digest).write_bytes(data)
    return {**fields, "digest": f"sha256:{digest}", "size": len(data)}


def _read(layout, digest: str) -> bytes:
    data = (layout / "blobs" / digest.replace(":", "/")).read_bytes()
    assert hashlib.sha256(data).hexdigest() == digest.removeprefix("sha256:")
    return data


def _layout(path, layers, media_type=TAR):
    (path / "blobs" / "sha256").mkdir(parents=True)
    config = _add(path, b'{"os": "linux"}', mediaType="application/vnd.oci.image.config.v1+json")
    manifest = {"config": config, "layers": [_add(path, data, mediaType=media_type) for data in layers]}
    entry = _add(path, json.dumps(manifest).encode(), platform={"os": "linux"})
    (path / "index.json").write_text(json.dumps({"manifests": [entry]}))
    return config


@pytest.mark.crud
def test_layers_get_smaller_and_keep_their_content(script, tmp_path):
    from compression import zstd

    layers = [b"a" * 100_000, b"b" * 50_000, b"a" * 100_000]
    config = _layout(tmp_path, layers)

    digest = script.compress_image(tmp_path)

    (entry,) = json.loads((tmp_path / "index.json").read_text())["manifests"]
    assert (entry["digest"], entry["platform"]) == (digest, {"os": "linux"})
    raw = _read(tmp_path, digest)
    assert entry["size"] == len(raw)
    manifest = json.loads(raw)
    assert manifest["config"] == config
    for layer, content in zip(manifest["layers"], layers, strict=True):
        packed = _read(tmp_path, layer["digest"])
        assert layer["mediaType"] == f"{TAR}+zstd"
        assert layer["size"] == len(packed) < 1000
        assert zstd.decompress(packed) == content


@pytest.mark.error
def test_compressed_input_is_an_error(script, tmp_path):
    """Otherwise the release would keep the weaker compression and nobody would see it."""
    _layout(tmp_path, [b"x"], media_type=f"{TAR}+gzip")
    with pytest.raises(ValueError, match="uncompressed"):
        script.compress_image(tmp_path)


@pytest.mark.error
def test_several_platforms_are_an_error(script, tmp_path):
    _layout(tmp_path, [b"x"])
    index = json.loads((tmp_path / "index.json").read_text())
    (tmp_path / "index.json").write_text(json.dumps({"manifests": index["manifests"] * 2}))
    with pytest.raises(ValueError, match="one platform"):
        script.compress_image(tmp_path)
