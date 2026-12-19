"""Guards on what gets published, which cannot be checked after the fact.

A PyPI release is immutable: the rendered README of a published version can never be
corrected, only superseded by a new version. So the cheap structural checks belong here,
where they fail before a tag is pushed rather than on the project page afterwards.
"""

import pathlib
import re

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
README = REPO_ROOT / "README.md"

# Markdown links and HTML src/href attributes, capturing the target.
_TARGETS = re.compile(r'\]\(([^)]+)\)|(?:src|href)="([^"]+)"')

_ABSOLUTE = ("http://", "https://", "mailto:", "#")


def _readme_targets() -> list[str]:
    text = README.read_text(encoding="utf-8")
    return [markdown or html for markdown, html in _TARGETS.findall(text)]


@pytest.mark.workflow
@pytest.mark.skipif(not README.exists(), reason="running outside a source checkout")
def test_readme_has_no_relative_links():
    """PyPI renders the README with no base URL, so a relative path resolves to nothing.

    The logo and the whole documentation index were dead on the project page for exactly
    this reason: the file is correct on GitHub, where relative paths do resolve, which is
    what makes the breakage invisible until it is permanent.
    """
    relative = [t for t in _readme_targets() if not t.startswith(_ABSOLUTE)]

    assert not relative, f"README.md must use absolute URLs so it renders on PyPI. Relative targets found: {relative}"


@pytest.mark.workflow
@pytest.mark.skipif(not README.exists(), reason="running outside a source checkout")
def test_readme_image_is_served_raw():
    """A github.com/blob URL returns an HTML page, not an image; only raw. does."""
    images = re.findall(r'<img[^>]+src="([^"]+)"', README.read_text(encoding="utf-8"))
    repo_images = [i for i in images if "github.com/dmux/minilake" in i]

    assert not repo_images, f"Serve repository images from raw.githubusercontent.com: {repo_images}"


# `-p 8000:8000` and `- "8000:8000"` publish a port on every network interface of the host.
_OPEN_PORT = re.compile(r'(?:-p |--publish[ =]|^\s*#?\s*- ")(?!127\.0\.0\.1:)\d+:\d+', re.MULTILINE)


@pytest.mark.workflow
@pytest.mark.skipif(not README.exists(), reason="running outside a source checkout")
def test_published_ports_stay_on_this_machine():
    """MiniLake has no authentication and runs notebook code, so no example may open a port."""
    files = [
        README,
        *REPO_ROOT.glob("docker-compose*.yml"),
        *REPO_ROOT.glob("docs/**/*.md"),
        REPO_ROOT / "site/index.html",
    ]
    found = {f.name: _OPEN_PORT.findall(f.read_text(encoding="utf-8")) for f in files if f.exists()}

    assert _OPEN_PORT.search('      - "8000:8000"') and _OPEN_PORT.search("docker run -p 8000:8000")
    assert not {name: ports for name, ports in found.items() if ports}
