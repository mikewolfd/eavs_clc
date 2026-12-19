"""AST-enforced runtime dependency allowlist across all packaged EAVS & companion modules."""

from __future__ import annotations

import ast
from pathlib import Path
import sys

PROJ_ROOT = Path(__file__).resolve().parents[1]

PACKAGED_ROOTS: tuple[str, ...] = (
    "eavs",
    "usda_ers",
    "medsl",
    "verified_voting",
    "census_context",
    "companions",
)

# Strictly pinned runtime dependencies from pyproject.toml + first-party packages.
ALLOWED_THIRD_PARTY_MODULES: frozenset[str] = frozenset(
    {
        "httpx",
        "loguru",
        "numpy",
        "pandas",
        "pandera",
        "pyarrow",
        "python_calamine",
        "yaml",
    }
)

FIRST_PARTY_MODULES: frozenset[str] = frozenset(PACKAGED_ROOTS)

EXPLICITLY_FORBIDDEN_MODULES: frozenset[str] = frozenset(
    {
        "birdie",
        "bs4",
        "camelot",
        "ddk",
        "defusedxml",
        "docling",
        "dotenv",
        "duckdb",
        "fitz",
        "geopandas",
        "ipumspy",
        "openpyxl",
        "pdfminer",
        "pdfplumber",
        "pymc",
        "pyogrio",
        "pypdf",
        "pypdfium2",
        "pyreadstat",
        "requests",
        "scipy",
        "shapely",
        "statsmodels",
        "tabula",
        "xlrd",
    }
)


def _extract_top_level_imports(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                found.add(node.module.split(".", 1)[0])
    return found


def test_runtime_imports_strictly_within_allowlist() -> None:
    """Every packaged `.py` module imports ONLY Python stdlib, first-party, or 8 pinned deps."""
    allowed = set(sys.stdlib_module_names) | ALLOWED_THIRD_PARTY_MODULES | FIRST_PARTY_MODULES
    violations: list[str] = []

    for pkg in PACKAGED_ROOTS:
        pkg_dir = PROJ_ROOT / pkg
        if not pkg_dir.is_dir():
            continue
        for py_file in sorted(pkg_dir.rglob("*.py")):
            imports = _extract_top_level_imports(py_file)
            bad = sorted(imports - allowed)
            if bad:
                rel = py_file.relative_to(PROJ_ROOT).as_posix()
                violations.append(f"{rel}: forbidden import(s) {bad}")
            explicit = sorted(imports & EXPLICITLY_FORBIDDEN_MODULES)
            if explicit:
                rel = py_file.relative_to(PROJ_ROOT).as_posix()
                violations.append(f"{rel}: explicitly blocked import(s) {explicit}")

    assert not violations, "Runtime dependency allowlist violated:\n" + "\n".join(violations)
