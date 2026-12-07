"""Tests for deployment provenance resolution."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.utils.build_info import get_build_info

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _no_deploy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear deploy env so each test controls the resolution path itself."""
    monkeypatch.delenv("KBO_GIT_SHA", raising=False)
    monkeypatch.delenv("KBO_BUILD_SHA", raising=False)


def test_env_wins_over_file_and_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An explicit deployer-provided revision outranks every other source."""
    info_file = tmp_path / "BUILD_INFO.json"
    info_file.write_text(json.dumps({"git_sha": "file-sha"}), encoding="utf-8")
    monkeypatch.setenv("KBO_GIT_SHA", "  env-sha  ")

    info = get_build_info(build_info_path=info_file, project_root=tmp_path)

    assert info == {"git_sha": "env-sha", "source": "env"}


def test_build_info_file_is_second_source(tmp_path: Path) -> None:
    """The image-stamped file resolves when no env revision is set."""
    info_file = tmp_path / "BUILD_INFO.json"
    info_file.write_text(json.dumps({"git_sha": "abc123"}), encoding="utf-8")

    info = get_build_info(build_info_path=info_file, project_root=tmp_path)

    assert info == {"git_sha": "abc123", "source": "build_info_file"}


def test_malformed_file_does_not_win(tmp_path: Path) -> None:
    """A corrupt BUILD_INFO.json falls through instead of reporting garbage."""
    info_file = tmp_path / "BUILD_INFO.json"
    info_file.write_text("{not json", encoding="utf-8")

    info = get_build_info(build_info_path=info_file, project_root=tmp_path)

    # tmp_path is not a git checkout, so nothing resolves.
    assert info == {"git_sha": "unknown", "source": "unknown"}


def test_missing_everything_reports_unknown(tmp_path: Path) -> None:
    """No env, no file, no git checkout -> honest unknown, never a guess."""
    info = get_build_info(build_info_path=tmp_path / "BUILD_INFO.json", project_root=tmp_path)

    assert info == {"git_sha": "unknown", "source": "unknown"}


def test_blank_env_is_ignored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Whitespace-only env values must not shadow a real file stamp."""
    monkeypatch.setenv("KBO_GIT_SHA", "   ")
    info_file = tmp_path / "BUILD_INFO.json"
    info_file.write_text(json.dumps({"git_sha": "from-file"}), encoding="utf-8")

    info = get_build_info(build_info_path=info_file, project_root=tmp_path)

    assert info["git_sha"] == "from-file"


def test_dockerfile_stamps_the_revision() -> None:
    """Both images carry the OCI revision label and BUILD_INFO.json."""
    for name in ("Dockerfile", "Dockerfile.playwright"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert "ARG GIT_SHA=unknown" in text, name
        assert "org.opencontainers.image.revision=$GIT_SHA" in text, name
        assert "BUILD_INFO.json" in text, name


def test_prod_compose_passes_the_revision() -> None:
    """Local compose builds receive the revision the deployer exports."""
    text = (ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8")
    assert text.count("GIT_SHA: ${KBO_GIT_SHA:-unknown}") == 2
