"""Robots.txt compliance checker for KBO Data Crawler.

Ensure that we follow Disallow rules from koreabaseball.com.

"""

from __future__ import annotations

import asyncio
import logging
import os
import time
import urllib.robotparser
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from http import HTTPStatus
from pathlib import Path
from urllib.parse import urlparse

try:
    import httpx
except ImportError:
    httpx = None  # type: ignore[assignment]

from src.constants import KST
from src.crawlers.source_limited import KBO_ROBOTS_BLOCKED_REASON, ROBOTS_POLICY_UNAVAILABLE_REASON

logger = logging.getLogger(__name__)

#: The two names an operator can set. ``KBO_IGNORE_ROBOTS_TXT`` is the older one and
#: both are deployed, so both are accepted.
ROBOTS_OVERRIDE_ENV_VARS = ("KBO_ALLOW_ROBOTS_OVERRIDE", "KBO_IGNORE_ROBOTS_TXT")


def _robots_override_enabled() -> bool:
    """Return whether the operator has opted out of robots checks for this run.

    One helper rather than the same two ``os.getenv`` calls written into both
    ``is_allowed`` and ``is_allowed_sync``: they are read by the crawlers'
    synchronous and asynchronous paths, and a change applied to one of two copies
    is a change applied to half the crawlers. The override is intentional and
    operational (KBO serves ``Disallow: /`` while its pages remain the only source
    for some collections), so it stays an opt-in that lives in the deployment's
    ``.env`` where it is visible, rather than a check deleted from the code.
    """
    return any(os.getenv(name) == "1" for name in ROBOTS_OVERRIDE_ENV_VARS)


class ComplianceDecision(StrEnum):
    """What the cached robots policy says about one source URL."""

    ALLOWED = "allowed"
    ROBOTS_BLOCKED = "robots_blocked"
    POLICY_UNAVAILABLE = "policy_unavailable"


@dataclass(frozen=True)
class ComplianceResult:
    """A fail-closed policy decision and whether the source is resumable."""

    decision: ComplianceDecision
    policy_resumable: bool = False

    @property
    def allowed(self) -> bool:
        """Return whether the policy permits this request."""
        return self.decision is ComplianceDecision.ALLOWED

    @property
    def reason(self) -> str | None:
        """Return the bounded source-limited reason, when the request was refused."""
        if self.decision is ComplianceDecision.ROBOTS_BLOCKED:
            return KBO_ROBOTS_BLOCKED_REASON
        if self.decision is ComplianceDecision.POLICY_UNAVAILABLE:
            return ROBOTS_POLICY_UNAVAILABLE_REASON
        return None


def log_source_limited(source: str, url: str, *, reason: str = KBO_ROBOTS_BLOCKED_REASON) -> str:
    """Record a source-limited result caused by the KBO robots policy."""
    logger.warning(
        "[SOURCE_LIMITED] source=%s reason=%s url=%s",
        source,
        reason,
        url,
    )
    return reason


def _save_robots_snapshot(robots_url: str, content: str) -> Path:
    snapshot_dir = Path("Docs/robots")
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(KST).strftime("%Y%m%d_%H%M%S")
    snapshot_path = snapshot_dir / f"robots_{timestamp}.txt"
    with snapshot_path.open("w", encoding="utf-8") as f:
        f.write(f"# Source: {robots_url}\n")
        f.write(f"# Fetched at: {datetime.now(KST).isoformat()}\n\n")
        f.write(content)
    return snapshot_path


class ComplianceChecker:
    """Fetch and parses robots.txt to check crawling permissions."""

    _instance: ComplianceChecker | None = None

    def __init__(self, robots_url: str = "https://www.koreabaseball.com/robots.txt") -> None:
        """Initialize a new instance.

        Args:
            robots_url: Robots URL.
            robots_url: Robots URL.

        """
        self.robots_url = robots_url

        self.parser = urllib.robotparser.RobotFileParser()
        self.last_fetch_time = 0.0
        self.fetch_interval = 86400  # 24 hours
        self._policy_fetch_available = True
        self._last_policy_decisions: dict[tuple[str, str], ComplianceDecision] = {}
        self._lock = asyncio.Lock()

    @classmethod
    def get_instance(cls) -> ComplianceChecker:
        """Get instance.

        Returns:
            ComplianceChecker instance.

        """
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    async def _ensure_loaded(self) -> bool:
        """Fetch and parse robots.txt when stale; return whether a refresh ran."""
        now = time.time()
        if now - self.last_fetch_time > self.fetch_interval:
            async with self._lock:
                # Double check inside lock
                if time.time() - self.last_fetch_time > self.fetch_interval:
                    logger.info("[COMPLIANCE] Fetching robots.txt from %s", self.robots_url)
                    try:
                        async with httpx.AsyncClient() as client:
                            response = await client.get(self.robots_url, timeout=10.0)
                            if response.status_code == HTTPStatus.OK:
                                content = response.text
                                self._replace_policy(content.splitlines())
                                self._policy_fetch_available = True
                                self.last_fetch_time = time.time()

                                # Save snapshot
                                try:
                                    snapshot_path = await asyncio.to_thread(
                                        _save_robots_snapshot, self.robots_url, content
                                    )
                                    logger.info("[COMPLIANCE] robots.txt snapshot saved to %s", snapshot_path)
                                except OSError:
                                    logger.exception("[COMPLIANCE] Failed to save snapshot")

                                logger.info("[COMPLIANCE] robots.txt loaded successfully.")
                            else:
                                logger.warning(
                                    "Failed to fetch robots.txt (Status %s). Blocking KBO requests.",
                                    response.status_code,
                                )
                                self._replace_policy(["User-agent: *", "Disallow: /"])
                                self._policy_fetch_available = False
                                self.last_fetch_time = time.time()
                    except httpx.HTTPError:
                        logger.exception("[COMPLIANCE] Error fetching robots.txt")
                        self._replace_policy(["User-agent: *", "Disallow: /"])
                        self._policy_fetch_available = False
                        self.last_fetch_time = time.time()
                    return True
        return False

    async def check_url(self, url: str, user_agent: str = "*") -> ComplianceResult:
        """Return a detailed, fail-closed robots decision for a URL.

        Policy-fetch failures remain blocked, but are not mislabeled as an
        explicit ``Disallow``. A policy lift is reported only when a refresh
        changes a previously observed refusal into an allowed decision.
        """
        if _robots_override_enabled():
            return ComplianceResult(ComplianceDecision.ALLOWED)

        if not self._is_same_site(url):
            return ComplianceResult(ComplianceDecision.ALLOWED)

        refreshed = await self._ensure_loaded()
        key = self._policy_decision_key(url, user_agent)
        previous = self._last_policy_decisions.get(key)
        if not self._policy_fetch_available:
            return ComplianceResult(ComplianceDecision.POLICY_UNAVAILABLE)

        decision = (
            ComplianceDecision.ALLOWED if self.parser.can_fetch(user_agent, url) else ComplianceDecision.ROBOTS_BLOCKED
        )
        self._last_policy_decisions[key] = decision
        return ComplianceResult(
            decision,
            policy_resumable=bool(
                refreshed and previous is ComplianceDecision.ROBOTS_BLOCKED and decision is ComplianceDecision.ALLOWED
            ),
        )

    async def is_allowed(self, url: str, user_agent: str = "*") -> bool:
        """Check if the given URL is allowed for crawling.

        Args:
            url: Url.
            user_agent: User Agent.

        """
        result = await self.check_url(url, user_agent)
        if not result.allowed:
            logger.info("[COMPLIANCE] BLOCKED: %s is DISALLOWED by robots.txt", url)
        return result.allowed

    def _ensure_loaded_sync(self) -> bool:
        """Refresh the synchronous policy cache; return whether a refresh ran."""
        if time.time() - self.last_fetch_time <= self.fetch_interval:
            return False
        logger.info("[COMPLIANCE] Sync fetching robots.txt from %s", self.robots_url)
        try:
            if httpx is None:
                logger.warning("[COMPLIANCE] httpx not installed, blocking KBO requests")
                self._replace_policy(["User-agent: *", "Disallow: /"])
                self._policy_fetch_available = False
            else:
                response = httpx.get(self.robots_url, timeout=10.0)
                if response.status_code == HTTPStatus.OK:
                    self._replace_policy(response.text.splitlines())
                    self._policy_fetch_available = True
                else:
                    self._replace_policy(["User-agent: *", "Disallow: /"])
                    self._policy_fetch_available = False
        except httpx.HTTPError:
            logger.exception("[COMPLIANCE] Error sync fetching robots.txt")
            self._replace_policy(["User-agent: *", "Disallow: /"])
            self._policy_fetch_available = False
        self.last_fetch_time = time.time()
        return True

    def check_url_sync(self, url: str, user_agent: str = "*") -> ComplianceResult:
        """Return the synchronous equivalent of :meth:`check_url`."""
        if _robots_override_enabled():
            return ComplianceResult(ComplianceDecision.ALLOWED)

        if not self._is_same_site(url):
            return ComplianceResult(ComplianceDecision.ALLOWED)

        refreshed = self._ensure_loaded_sync()
        key = self._policy_decision_key(url, user_agent)
        previous = self._last_policy_decisions.get(key)
        if not self._policy_fetch_available:
            return ComplianceResult(ComplianceDecision.POLICY_UNAVAILABLE)

        decision = (
            ComplianceDecision.ALLOWED if self.parser.can_fetch(user_agent, url) else ComplianceDecision.ROBOTS_BLOCKED
        )
        self._last_policy_decisions[key] = decision
        return ComplianceResult(
            decision,
            policy_resumable=bool(
                refreshed and previous is ComplianceDecision.ROBOTS_BLOCKED and decision is ComplianceDecision.ALLOWED
            ),
        )

    def is_allowed_sync(self, url: str, user_agent: str = "*") -> bool:
        """Provide synchronous version of is_allowed (Wait if not loaded).

        Args:
            url: Url.
            user_agent: User Agent.

        """
        result = self.check_url_sync(url, user_agent)
        if not result.allowed:
            logger.info("[COMPLIANCE] BLOCKED (sync): %s is DISALLOWED by robots.txt", url)
        return result.allowed

    def _replace_policy(self, lines: list[str]) -> None:
        """Replace, rather than append to, the cached robots policy."""
        parser = urllib.robotparser.RobotFileParser()
        parser.set_url(self.robots_url)
        parser.parse(lines)
        self.parser = parser

    @staticmethod
    def _policy_decision_key(url: str, user_agent: str) -> tuple[str, str]:
        """Bound policy transition memory to user-agent and robots path."""
        return user_agent, urlparse(url).path or "/"

    def _is_same_site(self, url: str) -> bool:
        """Return whether a URL belongs to the site covered by this robots file."""
        robots_host = (urlparse(self.robots_url).hostname or "").removeprefix("www.")
        target_host = (urlparse(url).hostname or "").removeprefix("www.")
        return bool(robots_host and (target_host == robots_host or target_host.endswith(f".{robots_host}")))


# Global instance
compliance = ComplianceChecker.get_instance()
