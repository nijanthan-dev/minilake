#!/usr/bin/env python3
"""Compress the layers of an image as small as zstd can. Used by the release workflow.

BuildKit has its own zstd encoder, and its best level is far from the best of the zstd
library. So the build writes the image with uncompressed layers into an OCI layout folder:

    docker buildx build --provenance=false \\
        --output type=oci,dest=image,tar=false,compression=uncompressed,force-compression=true .
    python scripts/compress_image.py image

This replaces each layer with a compressed copy and prints the digest of the new manifest.
The files in the layers do not change, and neither does the image ID. Needs Python 3.14.
"""

import hashlib
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

LEVEL = 22
LAYER_TYPE = "application/vnd.oci.image.layer.v1.tar"


def _blob(layout: Path, digest: str) -> Path:
    return layout / "blobs" / digest.replace(":", "/")


def _write_blob(layout: Path, data: bytes) -> dict:
    digest = f"sha256:{hashlib.sha256(data).hexdigest()}"
    _blob(layout, digest).write_bytes(data)
    return {"digest": digest, "size": len(data)}


def compress_layer(layout: Path, layer: dict) -> dict:
    from compression import zstd  # new in Python 3.14, and the package supports older versions

    if layer["mediaType"] != LAYER_TYPE:
        raise ValueError(f"expected an uncompressed layer, not {layer['mediaType']}")
    path = _blob(layout, layer["digest"])
    data = path.read_bytes()
    packed = zstd.compress(data, LEVEL)
    if zstd.decompress(packed) != data:
        raise ValueError(f"layer {layer['digest']} changed in compression")
    path.unlink()
    return {**layer, "mediaType": f"{LAYER_TYPE}+zstd", **_write_blob(layout, packed)}


def compress_image(layout: Path) -> str:
    index_path = layout / "index.json"
    index = json.loads(index_path.read_text())
    if len(index["manifests"]) != 1:
        raise ValueError("expected one platform, built with --provenance=false")
    entry = index["manifests"][0]
    manifest = json.loads(_blob(layout, entry["digest"]).read_text())
    if "layers" not in manifest:
        raise ValueError("expected one platform, built with --provenance=false")

    # The same content can be a layer twice, for example an empty one.
    layers = {layer["digest"]: layer for layer in manifest["layers"]}
    with ThreadPoolExecutor(max_workers=3) as pool:  # a large layer needs up to 2 GB of memory
        packed = dict(zip(layers, pool.map(compress_layer, [layout] * len(layers), layers.values())))
    manifest["layers"] = [packed[layer["digest"]] for layer in manifest["layers"]]
    entry.update(_write_blob(layout, json.dumps(manifest).encode()))
    index_path.write_text(json.dumps(index))

    before = sum(layer["size"] for layer in layers.values())
    after = sum(layer["size"] for layer in packed.values())
    print(f"{before / 1e6:.1f} MB of layers are now {after / 1e6:.1f} MB", file=sys.stderr)
    return entry["digest"]


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} <OCI layout folder>")
    print(compress_image(Path(sys.argv[1])))
