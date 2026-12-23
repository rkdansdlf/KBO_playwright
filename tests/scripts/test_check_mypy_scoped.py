"""Regression tests for the scoped mypy gate's result classification.

The gate once reported "198 files clean" while mypy never checked anything: the
SQLAlchemy mypy plugin it configured was removed in SQLAlchemy 2.1, mypy exited
with a configuration error, and every error line named ``pyproject.toml``
instead of a scoped file. The exit code is what distinguishes "errors elsewhere"
from "nothing was checked".
"""

from __future__ import annotations

from scripts.check_mypy_scoped import SCOPED_FILES, classify_mypy_result


def _scoped_line(message: str = "Incompatible return value type") -> str:
    return f"{SCOPED_FILES[0]}:12: error: {message}  [return-value]"


class TestClassifyMypyResult:
    def test_clean_run_passes(self) -> None:
        assert classify_mypy_result(0, "Success: no issues found in 198 source files") == (0, [])

    def test_error_attributed_to_a_scoped_file_fails(self) -> None:
        code, attributed = classify_mypy_result(1, _scoped_line())

        assert code == 1
        assert attributed == [_scoped_line()]

    def test_error_only_in_a_transitive_dependency_is_ignored(self) -> None:
        """A file outside the allowlist is a dependency, not a certified module."""
        output = "src/transitive_dependency_example.py:40: error: Incompatible types  [assignment]\n"

        assert classify_mypy_result(1, output) == (0, [])

    def test_configuration_error_is_not_silence(self) -> None:
        """Exit 2 means mypy could not check anything, whatever the output says."""
        output = (
            'pyproject.toml:1: error: Error importing plugin "sqlalchemy.ext.mypy.plugin": '
            "No module named 'sqlalchemy.ext.mypy'  [misc]\n"
            "Found 1 error in 1 file (errors prevented further checking)\n"
        )

        assert classify_mypy_result(2, output) == (2, [])

    def test_a_note_about_a_scoped_file_is_not_an_error(self) -> None:
        output = f'{SCOPED_FILES[0]}:20: note: Revealed type is "builtins.int"\n'

        assert classify_mypy_result(0, output) == (0, [])
