"""The rules of CONTRIBUTING.md that a program can check."""

import ast
from pathlib import Path

import pytest

from minilake.services import SERVICE_REGISTRY

TESTS = Path(__file__).parent
SERVICES = TESTS.parent / "src" / "minilake" / "services"
MARKERS = {"crud", "workflow", "error", "serial", "smoke"}

# Where the tests of a service are, when the name of the file does not say it.
TEST_FILE = {
    "catchall": "error_handling",
    "sql_warehouses": "test_warehouses",
    "instance_pools": "test_cluster_policies",
    "unity_catalog": "test_catalogs",
    "ai": "test_ai_query",
}


def _test_files() -> list[Path]:
    return [path for path in TESTS.rglob("test_*.py") if "terraform" not in path.parts]


def _has_marker(decorators: list[ast.expr]) -> bool:
    return any(node.attr in MARKERS for d in decorators for node in ast.walk(d) if isinstance(node, ast.Attribute))


@pytest.mark.smoke
def test_every_test_has_a_marker():
    missing = []
    for path in _test_files():
        tree = ast.parse(path.read_text())
        # `pytestmark = pytest.mark.crud` marks the whole file.
        if _has_marker([n.value for n in tree.body if isinstance(n, ast.Assign) and "pytestmark" in ast.unparse(n)]):
            continue
        for node in ast.walk(tree):
            is_test = isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_")
            if is_test and not _has_marker(node.decorator_list):
                missing.append(f"{path.relative_to(TESTS)}::{node.name}")
    assert not missing, f"Add one of {sorted(MARKERS)} to: {missing}"


@pytest.mark.smoke
def test_models_are_not_in_the_services():
    found = [
        f"{path.relative_to(SERVICES)}::{node.name}"
        for path in SERVICES.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.ClassDef) and any(ast.unparse(base) == "BaseModel" for base in node.bases)
    ]
    assert not found, f"Move to src/minilake/models: {found}"


@pytest.mark.smoke
def test_every_service_has_tests():
    names = {path.stem for path in TESTS.rglob("*") if path.suffix == ".py" or path.is_dir()}
    missing = [name for name in SERVICE_REGISTRY if TEST_FILE.get(name, f"test_{name}") not in names]
    assert not missing, f"These services have no test file: {missing}"
