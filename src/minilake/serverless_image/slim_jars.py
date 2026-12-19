"""Make the Java part of the image smaller to download: python3 slim_jars.py <folder>

Some jars hold the same native library for up to 14 systems. This keeps the ones for Linux on
this processor. It also stores the files in the jars without compression, because the image
layer is compressed as a whole, and that works much better on files that are not compressed.
"""

import os
import platform
import re
import sys
import zipfile
from pathlib import Path

_NATIVE = re.compile(r"\.(so|dll|dylib|jnilib|a)$")
_THIS_PROCESSOR = {"aarch64": "aarch64|aarch_64|arm64", "x86_64": "x86_64|amd64|linux64"}[platform.machine()]


def is_for_this_system(jar: str, file: str) -> bool:
    # The name of the jar or of the file tells the system, for example librocksdbjni-linux64.so.
    place = f"{jar}/{file}".lower()
    return "linux" in place and "musl" not in place and re.search(_THIS_PROCESSOR, place) is not None


def slim(jar: Path) -> int:
    """Write the jar again. Returns how many native libraries it had, minus how many it has."""
    target = jar.with_suffix(".new")
    dropped = 0
    with zipfile.ZipFile(jar) as old, zipfile.ZipFile(target, "w") as new:
        for entry in old.infolist():
            if _NATIVE.search(entry.filename) and not is_for_this_system(jar.name, entry.filename):
                dropped += 1
                continue
            data = old.read(entry)
            entry.compress_type = zipfile.ZIP_STORED
            new.writestr(entry, data)
    os.replace(target, jar)
    return dropped


if __name__ == "__main__":
    print(
        sum(slim(jar) for jar in sorted(Path(sys.argv[1]).glob("*.jar"))), "native libraries for other systems removed"
    )
