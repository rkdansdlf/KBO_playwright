"""Repository-root hygiene contract.

The project root accumulated one-off analysis scripts, SQL dumps, result files
and Docker backup copies that were committed by accident. They were removed on
2026-12-21; this contract keeps them (and their future siblings) out of the
tracked tree and pins the ignore rules that are supposed to catch them.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

#: Root-level tracked filenames that are never product code.
FORBIDDEN_ROOT_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"^_tmp_.*\.py$"),
    re.compile(r"^_check_schema.*\.py$"),
    re.compile(r"^\.commit_msg\.txt$"),
    re.compile(r"^d4[_-].*"),
    re.compile(r"^run_d4_sql\.py$"),
    re.compile(r"^inspect_result\.py$"),
    re.compile(r"^compare_nemotron_embed\.py$"),
    re.compile(r".*\.bak_.*"),
)

#: Representative names the ignore rules must keep out of `git add -A`.
IGNORED_NAMES: tuple[str, ...] = (
    "_tmp_d4_probe.py",
    "_check_schema2.py",
    ".commit_msg.txt",
    "d4_check_final.py",
    "d4-readonly-check-2026-10-26.sql",
    "d4_result.txt",
    "run_d4_sql.py",
    "inspect_result.py",
    "compare_nemotron_embed.py",
    "docker-compose.dev.yml.bak_20261022_bind",
)


def _git() -> str:
    git_bin = shutil.which("git")
    if not git_bin:
        pytest.skip("git is required for repository hygiene checks")
    return git_bin


def _root_tracked_files() -> list[str]:
    result = subprocess.run(
        [_git(), "ls-files", "-z"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    return [name for name in result.stdout.split("\0") if name and "/" not in name]


def test_root_has_no_tracked_one_off_artifacts() -> None:
    offenders = [
        name for name in _root_tracked_files() if any(pattern.match(name) for pattern in FORBIDDEN_ROOT_PATTERNS)
    ]
    assert offenders == [], f"one-off artifacts tracked at repo root: {offenders}"


def test_root_scratch_names_are_gitignored() -> None:
    result = subprocess.run(
        [_git(), "check-ignore", "--no-index", *IGNORED_NAMES],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    ignored = set(result.stdout.splitlines())
    assert ignored == set(IGNORED_NAMES)
