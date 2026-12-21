"""Custom lint check: keep the CLI out of the library layers.

``src/cli/`` is the entrypoint layer: it parses arguments, binds the
environment, prints and decides exit codes. A service, API router, monitoring
gate or repository that imports it has the dependency backwards -- the library
can then only run through the command line, and the API ends up importing the
healer's private query helpers at request time, which is exactly what happened
before the freshness/auto-healer queries moved into ``src/services``.

Every file under ``src/`` is in scope except the CLI itself and the
composition roots listed in ``EXCLUDED_PACKAGES``, which legitimately drive CLI
entrypoints today and are tracked separately. A new package is in scope by
default: the safe state is "no import", so silence has to be earned by an
explicit exclusion, not by forgetting to add a directory.

The check only looks at imports. A subprocess invocation such as
``python3 -m src.cli.kbo ...`` is a legitimate use of the CLI and is not a
violation; it is also not an import, so it is never seen here.

Escape hatch: a file containing ``# cli-layer-bypass: <reason>`` is exempt. Use
it for a genuine composition-root need, not to silence a fixable inversion.

Usage: python scripts/lint_cli_layer_boundary.py [FILE ...]
"""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

SRC_ROOT = Path("src")

#: Packages that may import the CLI, with the reason. Everything else under
#: ``src/`` must not.
EXCLUDED_PACKAGES: dict[str, str] = {
    "src.cli": "the CLI itself",
    "src.crawlers": "crawlers call CLI maintenance helpers; pending Phase 4b",
    "src.orchestration": "composition root: the master DAG drives CLI stages; pending Phase 4b",
    "src.pipeline": "the daily pipeline composes CLI steps; pending Phase 4b",
    "src.scheduler": "composition root that schedules CLI entrypoints; pending Phase 4b",
    "src.sync": "the sync daemon drives CLI sync entrypoints; pending Phase 4b",
}

CLI_PACKAGE = "src.cli"

#: Explicit, reviewable escape hatch for a legitimate CLI dependency.
BYPASS_MARKER = "cli-layer-bypass"


def package_of(relative_path: str) -> str:
    """Return the ``src`` subpackage a repo-relative path belongs to.

    Args:
        relative_path: POSIX path such as ``src/services/freshness_gate.py``.

    Returns:
        Dotted package name, e.g. ``src.services``.

    """
    parts = relative_path.split("/")
    return ".".join(parts[:2]) if len(parts) >= 2 else relative_path


def is_in_scope(relative_path: str) -> bool:
    """Return whether the CLI boundary applies to this file.

    Args:
        relative_path: POSIX path relative to the repository root.

    Returns:
        True when the file lives under ``src/`` and not in an excluded package.

    """
    if not relative_path.startswith(SRC_ROOT.as_posix() + "/"):
        return False
    return package_of(relative_path) not in EXCLUDED_PACKAGES


def _cli_imports(source: str, filename: str = "<unknown>") -> list[tuple[int, str]]:
    """Return ``(line, imported module)`` for every CLI import in one file.

    ``from src.cli.x import y``, ``import src.cli.x`` and ``from src import cli``
    are all reported; nothing else is.
    """
    imports: list[tuple[int, str]] = []
    for node in ast.walk(ast.parse(source, filename=filename)):
        if isinstance(node, ast.ImportFrom) and node.module:
            if node.module == CLI_PACKAGE or node.module.startswith(CLI_PACKAGE + "."):
                imports.append((node.lineno, node.module))
            elif node.module == "src" and any(alias.name == "cli" for alias in node.names):
                imports.append((node.lineno, CLI_PACKAGE))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == CLI_PACKAGE or alias.name.startswith(CLI_PACKAGE + "."):
                    imports.append((node.lineno, alias.name))
    return imports


def scan(path: Path, relative_path: str | None = None) -> list[str]:
    """Return the CLI-boundary violations in one file.

    Args:
        path: The file to inspect.
        relative_path: Repo-relative POSIX path; defaults to ``path`` itself.

    Returns:
        One message per violation; empty when clean, out of scope or exempt.

    """
    relative = relative_path or path.as_posix()
    if not is_in_scope(relative):
        return []

    source = path.read_text(encoding="utf-8")
    if BYPASS_MARKER in source:
        return []

    return [
        f"{line}: imports '{module}'; a library layer must not depend on the CLI "
        f"(move the logic into src/services, src/validators or another library module, "
        f"or add `# {BYPASS_MARKER}: <reason>` if this is a genuine composition-root need)"
        for line, module in _cli_imports(source, str(path))
    ]


def _normalize(path: Path) -> str:
    """Return a repo-relative POSIX path for comparison."""
    try:
        return path.resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def _targets(explicit: list[str]) -> list[Path]:
    if explicit:
        return [Path(arg) for arg in explicit]
    try:
        result = subprocess.run(
            ["git", "ls-files", SRC_ROOT.as_posix()],
            check=True,
            capture_output=True,
            text=True,
        )
    except subprocess.SubprocessError, OSError:
        return sorted(SRC_ROOT.rglob("*.py"))
    return [Path(line) for line in result.stdout.splitlines() if line.endswith(".py")]


def main(argv: list[str] | None = None) -> int:
    """Report library files that import the CLI.

    Args:
        argv: Optional explicit file list.

    Returns:
        0 when no violation exists, 1 otherwise.

    """
    args = list(sys.argv[1:] if argv is None else argv)
    issues: list[str] = []
    for path in _targets(args):
        if not path.is_file() or path.suffix != ".py":
            continue
        relative = _normalize(path)
        issues.extend(f"{relative}:{issue}" for issue in scan(path, relative))

    for issue in issues:
        print(f"ERROR: {issue}")

    if issues:
        print(f"\n{len(issues)} CLI-layer inversion(s). See scripts/lint_cli_layer_boundary.py.")
        return 1

    print("No CLI-layer inversions.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
