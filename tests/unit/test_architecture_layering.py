"""Architectural layering guards for foundation packages."""

import ast
from pathlib import Path

from vuzol.config.models import SUPPORTED_CLI_PROVIDERS
from vuzol.providers.catalog import CLI_ADAPTERS


def _vuzol_external_imports(
    package_dir: Path,
    package_name: str,
    *,
    allowed_packages: frozenset[str] = frozenset(),
    allowed_modules: frozenset[str] = frozenset(),
) -> list[str]:
    violations: list[str] = []
    for path in sorted(package_dir.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        rel = path.relative_to(package_dir)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.ImportFrom)
                and node.module
                and node.module.startswith("vuzol.")
            ):
                target = node.module.split(".")[1]
                if (
                    target != package_name
                    and target not in allowed_packages
                    and node.module not in allowed_modules
                ):
                    violations.append(f"{rel}:{node.lineno} imports {node.module}")
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith("vuzol."):
                        target = alias.name.split(".")[1]
                        if (
                            target != package_name
                            and target not in allowed_packages
                            and alias.name not in allowed_modules
                        ):
                            violations.append(f"{rel}:{node.lineno} imports {alias.name}")
    return violations


def test_config_package_has_no_reverse_dependencies() -> None:
    config_dir = Path(__file__).parents[2] / "src/vuzol/config"
    assert _vuzol_external_imports(config_dir, "config") == []


def test_storage_package_has_no_unapproved_reverse_dependencies() -> None:
    """Storage may only depend on config/observability plus explicit ORM metadata modules."""

    storage_dir = Path(__file__).parents[2] / "src/vuzol/storage"
    # Remaining narrow ORM table registrations (ManagedGoal / account pool rows);
    # discussion, ops, workflows, execution, telegram, etc. must never enter storage.
    allowed_orm_modules = frozenset(
        {
            "vuzol.leadership",
            "vuzol.leadership.persistence",
            "vuzol.providers",
        }
    )
    assert (
        _vuzol_external_imports(
            storage_dir,
            "storage",
            allowed_packages=frozenset({"config", "observability"}),
            allowed_modules=allowed_orm_modules,
        )
        == []
    )


def test_supported_cli_providers_match_registered_adapters() -> None:
    assert set(CLI_ADAPTERS) == set(SUPPORTED_CLI_PROVIDERS)
