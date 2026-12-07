"""Resolve the revision this process was built/deployed from.

Provenance sources, in priority order:

1. ``KBO_GIT_SHA`` (or ``KBO_BUILD_SHA``) environment variable — set by the
   deployer who knows which revision they are starting.
2. ``BUILD_INFO.json`` written into the image at build time (see
   ``Dockerfile``; absent in a plain checkout).
3. ``git rev-parse HEAD`` — only works in a host checkout that still has
   ``.git``; container images do not carry it.

Anything unresolvable reports ``unknown`` rather than guessing: a wrong SHA
is worse than no SHA, because operators act on the answer.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

#: Environment variables accepted as an explicit deployment revision.
BUILD_SHA_ENVS = ("KBO_GIT_SHA", "KBO_BUILD_SHA")

UNKNOWN_SHA = "unknown"


def _clean(value: object) -> str | None:
    """Return a stripped SHA string, or ``None`` when the value is unusable."""
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned or None


def _sha_from_env() -> str | None:
    """Return the revision from the environment, when one is set."""
    for name in BUILD_SHA_ENVS:
        sha = _clean(os.getenv(name))
        if sha:
            return sha
    return None


def _sha_from_file(path: Path) -> str | None:
    """Return the revision recorded in a ``BUILD_INFO.json`` file."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except OSError, ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    return _clean(payload.get("git_sha"))


def _sha_from_git(root: Path) -> str | None:
    """Return the checkout revision via git, when ``.git`` is present."""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],  # noqa: S607
            cwd=root,
            capture_output=True,
            text=True,
            timeout=2,
            check=False,
        )
    except OSError, subprocess.SubprocessError:
        return None
    if result.returncode != 0:
        return None
    return _clean(result.stdout)


def get_build_info(
    *,
    build_info_path: Path | None = None,
    project_root: Path | None = None,
) -> dict[str, str]:
    """Return ``{"git_sha": ..., "source": ...}`` for the running process.

    Args:
        build_info_path: Override for the ``BUILD_INFO.json`` location
            (tests); defaults to ``<project_root>/BUILD_INFO.json``.
        project_root: Repository/image root; defaults to two levels above
            this file (``src/utils/build_info.py`` -> repo root).

    Returns:
        Mapping with ``git_sha`` (``unknown`` when unresolvable) and
        ``source`` naming where the value came from.

    """
    root = project_root or Path(__file__).resolve().parents[2]
    env_sha = _sha_from_env()
    if env_sha:
        return {"git_sha": env_sha, "source": "env"}
    file_sha = _sha_from_file(build_info_path or root / "BUILD_INFO.json")
    if file_sha:
        return {"git_sha": file_sha, "source": "build_info_file"}
    git_sha = _sha_from_git(root)
    if git_sha:
        return {"git_sha": git_sha, "source": "git"}
    return {"git_sha": UNKNOWN_SHA, "source": "unknown"}
