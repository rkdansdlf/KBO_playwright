"""Regression tests for the CLI-layer boundary lint gate."""

from __future__ import annotations

from pathlib import Path

from scripts.lint_cli_layer_boundary import (
    BYPASS_MARKER,
    EXCLUDED_PACKAGES,
    _cli_imports,
    is_in_scope,
    main as lint_main,
    package_of,
    scan,
)

ROOT = Path(__file__).resolve().parents[2]


def _write(root: Path, relative: str, body: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


class TestImportDetection:
    def test_from_import_of_a_cli_submodule_is_reported(self) -> None:
        imports = _cli_imports("from src.cli.reports.freshness_gate import evaluate_freshness_gate\n")

        assert imports == [(1, "src.cli.reports.freshness_gate")]

    def test_plain_import_of_the_cli_package_is_reported(self) -> None:
        assert _cli_imports("import src.cli.kbo\n") == [(1, "src.cli.kbo")]

    def test_from_src_import_cli_is_reported(self) -> None:
        assert _cli_imports("from src import cli\n") == [(1, "src.cli")]

    def test_a_subprocess_command_string_is_not_an_import(self) -> None:
        """`python3 -m src.cli.kbo ...` is a legitimate CLI use, not a dependency."""
        assert _cli_imports('CMD = ["python3", "-m", "src.cli.kbo", "dlq", "list"]\n') == []

    def test_importing_another_src_module_is_not_reported(self) -> None:
        assert _cli_imports("from src.services.freshness_gate import collect_freshness_issues\n") == []


class TestScope:
    def test_services_are_in_scope(self) -> None:
        assert is_in_scope("src/services/freshness_gate.py") is True

    def test_the_cli_itself_is_out_of_scope(self) -> None:
        assert is_in_scope("src/cli/reports/freshness_gate.py") is False

    def test_composition_roots_are_out_of_scope(self) -> None:
        for package in EXCLUDED_PACKAGES:
            relative = package.replace(".", "/") + "/anything.py"
            assert is_in_scope(relative) is False, package

    def test_a_new_package_is_in_scope_by_default(self) -> None:
        """Silence has to be earned by an exclusion, not by forgetting to list a directory."""
        assert is_in_scope("src/brand_new_package/module.py") is True

    def test_files_outside_src_are_out_of_scope(self) -> None:
        assert is_in_scope("tests/cli/test_freshness_gate.py") is False
        assert is_in_scope("scripts/scheduler.py") is False

    def test_package_of_uses_the_first_two_segments(self) -> None:
        assert package_of("src/services/nested/module.py") == "src.services"


class TestScan:
    def test_a_service_importing_the_cli_is_a_violation(self, tmp_path: Path) -> None:
        path = _write(
            tmp_path, "src/services/bad.py", "from src.cli.reports.freshness_gate import evaluate_freshness_gate\n"
        )

        issues = scan(path, "src/services/bad.py")

        assert len(issues) == 1
        assert "1: imports 'src.cli.reports.freshness_gate'" in issues[0]

    def test_a_clean_service_is_not_a_violation(self, tmp_path: Path) -> None:
        path = _write(tmp_path, "src/services/good.py", "from src.services.other import thing\n")

        assert scan(path, "src/services/good.py") == []

    def test_the_cli_is_not_checked_against_itself(self, tmp_path: Path) -> None:
        path = _write(tmp_path, "src/cli/foo.py", "from src.cli.common import helper\n")

        assert scan(path, "src/cli/foo.py") == []

    def test_the_bypass_marker_exempts_the_file(self, tmp_path: Path) -> None:
        body = (
            f"# {BYPASS_MARKER}: the API triggers the operator pipeline and owns no copy of it.\n"
            "from src.cli.pipelines.run_daily_update import main\n"
        )
        path = _write(tmp_path, "src/api/routers/games.py", body)

        assert scan(path, "src/api/routers/games.py") == []


class TestRepository:
    def test_the_repository_passes_the_gate(self, capsys) -> None:
        """The real tree is clean: only the reviewed bypass keeps a CLI import."""
        assert lint_main([]) == 0
        assert "No CLI-layer inversions." in capsys.readouterr().out
