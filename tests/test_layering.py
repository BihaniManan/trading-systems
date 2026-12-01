"""Guards the architecture: a layer may import layers below it, never above.

    transport / api  ->  handlers  ->  services  ->  repositories / gateways
              mappers and domain may be used by anyone; domain imports nothing.

If this test fails, a change has made the dependency arrows point the wrong way.
"""

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

# For each package: which other packages of the same module it must NOT import.
FORBIDDEN = {
    "domain": {"transport", "api", "handlers", "services", "repositories", "gateways",
               "mappers", "strategies", "publisher", "app"},
    "mappers": {"transport", "handlers", "services", "repositories", "gateways", "app"},
    "repositories": {"transport", "api", "handlers", "services", "gateways", "app"},
    "gateways": {"transport", "api", "handlers", "services", "app"},
    "services": {"transport", "api", "handlers", "app"},
    "handlers": {"transport", "api", "app"},
    "strategies": {"transport", "handlers", "app"},
    "publisher": {"transport", "handlers", "services", "repositories", "strategies", "app"},
}


def internal_imports(path: Path, module: str) -> set[str]:
    """Second-level package names imported from the same module, e.g. 'services'."""
    found = set()
    for node in ast.walk(ast.parse(path.read_text())):
        names = []
        if isinstance(node, ast.ImportFrom) and node.module:
            names = [node.module]
        elif isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        for name in names:
            parts = name.split(".")
            if parts[0] == module and len(parts) > 1:
                found.add(parts[1])
    return found


CASES = [
    (module, package, path)
    for module in ("market_data", "order_executor")
    for package in FORBIDDEN
    for path in sorted((ROOT / module / package).glob("*.py"))
]


@pytest.mark.parametrize(
    ("module", "package", "path"), CASES, ids=[f"{m}/{p}/{f.name}" for m, p, f in CASES]
)
def test_layer_does_not_import_layers_above_it(module, package, path):
    illegal = internal_imports(path, module) & FORBIDDEN[package]
    assert not illegal, f"{module}/{package}/{path.name} imports {sorted(illegal)}"


def test_the_two_modules_are_independent():
    for module, other in (("market_data", "order_executor"), ("order_executor", "market_data")):
        for path in (ROOT / module).rglob("*.py"):
            source = path.read_text()
            assert f"import {other}" not in source and f"from {other}" not in source, path
