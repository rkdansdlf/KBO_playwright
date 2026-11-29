"""Contract tests for Docker reproducibility, entrypoint UID/GID validation, and mandatory CI actionlint."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENTRYPOINT = ROOT / "docker" / "entrypoint.sh"
DOCKERFILE = ROOT / "Dockerfile"
PLAYWRIGHT_DOCKERFILE = ROOT / "Dockerfile.playwright"
TEST_SUITE_WORKFLOW = ROOT / ".github" / "workflows" / "test_suite.yml"


def _uid_validation_block() -> str:
    text = ENTRYPOINT.read_text(encoding="utf-8")
    start = text.index("    TARGET_UID=${TARGET_UID:-1000}")
    end = text.index('    echo "🐳 Setting appuser to UID $TARGET_UID, GID $TARGET_GID"')
    return text[start:end]


def _run_uid_validation(puid: str, pgid: str) -> subprocess.CompletedProcess[str]:
    script = f"set -euo pipefail\nTARGET_UID={puid!r}\nTARGET_GID={pgid!r}\n" + _uid_validation_block()
    return subprocess.run(
        ["/bin/bash", "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )


class TestEntrypointUidValidation:
    @pytest.mark.parametrize(
        ("puid", "pgid"),
        [
            ("0", "1000"),
            ("1000", "0"),
            ("0", "0"),
            ("abc", "1000"),
            ("1000", "xyz"),
            ("-1", "1000"),
            ("1000;id", "1000"),
        ],
    )
    @pytest.mark.skipif(os.name != "posix" or shutil.which("bash") is None, reason="requires POSIX bash")
    def test_rejects_root_or_non_numeric_uid_gid(self, puid: str, pgid: str) -> None:
        proc = _run_uid_validation(puid, pgid)
        assert proc.returncode != 0, f"expected failure for PUID={puid!r}, PGID={pgid!r}"

    @pytest.mark.skipif(os.name != "posix" or shutil.which("bash") is None, reason="requires POSIX bash")
    def test_accepts_positive_numeric_uid_gid(self) -> None:
        proc = _run_uid_validation("1001", "1001")
        assert proc.returncode == 0, proc.stderr

    def test_entrypoint_verifies_non_root_after_privilege_drop(self) -> None:
        text = ENTRYPOINT.read_text(encoding="utf-8")
        assert "Privilege drop failed; refusing to execute as root" in text
        assert "Neither gosu nor runuser is available" in text


class TestDockerBuildReproducibility:
    @pytest.mark.parametrize("dockerfile", [DOCKERFILE, PLAYWRIGHT_DOCKERFILE], ids=lambda p: p.name)
    def test_dockerfile_pins_uv_and_uses_frozen_uv_lock(self, dockerfile: Path) -> None:
        import re

        text = dockerfile.read_text(encoding="utf-8")
        assert "ghcr.io/astral-sh/uv:latest" not in text
        assert "uv.lock" in text
        assert "uv export --frozen" in text
        assert "--require-hashes" in text
        assert "uv pip install --system setuptools" not in text

        from_lines = [line.strip() for line in text.splitlines() if line.strip().startswith("FROM ")]
        assert from_lines
        for line in from_lines:
            assert re.search(r"@sha256:[0-9a-f]{64}\b", line), f"unpinned FROM digest: {line}"

    def test_prod_compose_sets_production_environment(self) -> None:
        prod_compose = (ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8")
        assert prod_compose.count("ENVIRONMENT: production") >= 2


class TestActionlintIsMandatoryInCI:
    def test_test_suite_installs_pinned_actionlint_without_skip_fallback(self) -> None:
        text = TEST_SUITE_WORKFLOW.read_text(encoding="utf-8")
        assert "ACTIONLINT_VERSION:" in text
        assert "actionlint not installed, skipping" not in text
        assert "run: actionlint" in text


class TestSmartPollingExitCodeContract:
    def test_smart_polling_treats_exit_2_as_warning_and_fails_on_exit_1(self) -> None:
        workflow = (ROOT / ".github" / "workflows" / "kbo_smart_polling.yml").read_text(encoding="utf-8")
        assert 'RUN_EXIT="${PIPESTATUS[0]}"' in workflow
        assert 'if [ "${RUN_EXIT}" -eq 2 ]; then' in workflow
        assert 'exit "${RUN_EXIT}"' in workflow
