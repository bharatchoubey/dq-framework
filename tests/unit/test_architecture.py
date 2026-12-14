"""Keeps core/ free of Spark so it stays fast to test and easy to reason about."""

import ast
from pathlib import Path

import dq_framework.core

FORBIDDEN = ("pyspark", "pydeequ", "py4j")


def _is_type_checking_block(node: ast.AST) -> bool:
    return isinstance(node, ast.If) and getattr(node.test, "id", None) == "TYPE_CHECKING"


def _runtime_imports(node: ast.AST) -> set[str]:
    """Modules imported by `node`, ignoring `if TYPE_CHECKING:` blocks (they never run)."""
    if _is_type_checking_block(node):
        return set()
    if isinstance(node, ast.Import):
        return {alias.name for alias in node.names}
    if isinstance(node, ast.ImportFrom) and node.module:
        return {node.module}
    modules: set[str] = set()
    for child in ast.iter_child_nodes(node):
        modules |= _runtime_imports(child)
    return modules


def test_core_does_not_import_spark_or_deequ_at_runtime():
    core_dir = Path(dq_framework.core.__file__).parent
    offenders = [
        f"{path.name} imports {module}"
        for path in core_dir.rglob("*.py")
        for module in _runtime_imports(ast.parse(path.read_text()))
        if module.split(".")[0] in FORBIDDEN
    ]

    assert offenders == []
