"""A crawler that names a KBO host must ask the robots policy before fetching.

The shared transport (``src/crawlers/http_client.py``) validates URLs and redirect
targets but never consults robots.txt. The guard therefore lives in each crawler,
which makes it a review obligation rather than something the transport enforces:
a new crawler that forgets it would fetch while every shared-layer check stayed
green. This binds the host literals in crawler source to the policy calls the way
``test_selector_gate_follows_the_crawlers.py`` binds selectors to code.

Deviations are allowed only with a written reason, and a stale reason fails too,
so a module that stops naming a host cannot keep an exemption as a hiding place.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CRAWLER_DIR = ROOT / "src" / "crawlers"

KBO_HOST = "koreabaseball.com"

#: The policy vocabulary. ``check_url`` is a guard: it returns a fail-closed
#: ComplianceResult the caller is expected to act on, and two crawlers use it
#: instead of the boolean helpers.
GUARD_CALLS = frozenset({"is_allowed", "is_allowed_sync", "check_url", "check_url_sync"})

#: Modules that name the host without gating a request, each with the reason.
#: An empty reason is not a reason -- that is what makes this list worth reading.
EXEMPT: dict[str, str] = {
    "http_client.py": (
        "Shared transport: it validates URLs and redirect targets but owns no site"
        " policy. The per-crawler guard is the contract being enforced here."
    ),
    "run_vocabulary.py": (
        "Names the host only inside a source-limited reason string; performs no requests of its own."
    ),
    "schedule_crawler.py": (
        "Deliberate fallback bypass documented in _kbo_fallback_allowed (verified"
        " 2026-10-29): a public schedule page used only when the primary source is"
        " unavailable. Other crawlers keep the gate."
    ),
    "selectors.py": ("Selector constants plus a docstring URL; holds no fetching code."),
}


def _names_kbo_host(tree: ast.Module) -> bool:
    """Return whether the module contains a literal naming the KBO host."""
    return any(
        isinstance(node, ast.Constant) and isinstance(node.value, str) and KBO_HOST in node.value
        for node in ast.walk(tree)
    )


def _calls_policy_guard(tree: ast.Module) -> bool:
    """Return whether the module calls the shared compliance object's gate.

    The receiver matters. ``self.check_url`` or an unrelated object's
    ``is_allowed`` is not the robots policy and must not silence this check.
    """
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            continue
        if node.func.attr not in GUARD_CALLS:
            continue
        if isinstance(node.func.value, ast.Name) and node.func.value.id == "compliance":
            return True
    return False


def _scan(crawler_dir: Path) -> dict[str, bool]:
    """Map each module naming a KBO host to whether it calls the policy gate."""
    states: dict[str, bool] = {}
    for path in sorted(crawler_dir.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if _names_kbo_host(tree):
            states[path.relative_to(crawler_dir).as_posix()] = _calls_policy_guard(tree)
    return states


def test_every_kbo_host_crawler_calls_the_policy_gate_or_has_a_reason() -> None:
    """The measured tree must have no unguarded host-naming crawler."""
    states = _scan(CRAWLER_DIR)
    assert states, "No KBO-host module was found: this check is watching nothing."

    missing = sorted(name for name, guarded in states.items() if not guarded and name not in EXEMPT)
    assert missing == [], (
        "These crawlers name a KBO host but never ask the robots policy; add the"
        f" compliance guard or a written reason in EXEMPT: {missing}"
    )


def test_exemptions_have_reasons_and_are_not_stale() -> None:
    """A reason must be written, and must still describe a host-naming module."""
    assert all(EXEMPT.values()), "Every exemption needs a reason, not just a name."

    stale = sorted(set(EXEMPT) - set(_scan(CRAWLER_DIR)))
    assert stale == [], f"Exemptions for modules that no longer name a KBO host: {stale}"


def test_a_new_host_naming_crawler_without_the_guard_is_caught(tmp_path: Path) -> None:
    """A module that names the host and fetches without asking must be reported."""
    (tmp_path / "new_crawler.py").write_text(
        'URL = "https://www.koreabaseball.com/Record/Player/Search.aspx"\n', encoding="utf-8"
    )
    assert _scan(tmp_path) == {"new_crawler.py": False}


def test_a_compliance_guard_silences_the_check(tmp_path: Path) -> None:
    """Both the boolean helper and the result-returning helper count as guards."""
    for name, call in (("bool_guard.py", "is_allowed"), ("result_guard.py", "check_url")):
        (tmp_path / name).write_text(
            f'URL = "https://www.koreabaseball.com/Record/Player/Search.aspx"\nallowed = compliance.{call}(URL)\n',
            encoding="utf-8",
        )
    assert _scan(tmp_path) == {"bool_guard.py": True, "result_guard.py": True}


def test_an_unrelated_objects_guard_does_not_count(tmp_path: Path) -> None:
    """A same-named method on another receiver must not silence the check."""
    (tmp_path / "self_guard.py").write_text(
        'URL = "https://www.koreabaseball.com/Record/Player/Search.aspx"\nallowed = self.is_allowed(URL)\n',
        encoding="utf-8",
    )
    assert _scan(tmp_path) == {"self_guard.py": False}


def test_a_non_kbo_host_is_out_of_scope(tmp_path: Path) -> None:
    """The check is about the KBO robots policy, not every HTTP call."""
    (tmp_path / "naver.py").write_text(
        'URL = "https://m.stadium.naver.com/api/schedule"\n',
        encoding="utf-8",
    )
    assert _scan(tmp_path) == {}
