"""Contract between the L3 capture alerts and the metrics they read.

``promtool check rules`` proves the expressions parse; it does not prove the
metric names exist, that the file is loaded by Prometheus and mounted in both
compose stacks, or that the rules fire. A renamed counter would leave a green
CI and a permanently silent measurement gate, which is exactly the failure this
file exists to prevent.

The ledger is best-effort by contract, so a selective audit-write failure is
indistinguishable from low traffic without these series. Every counter the
measurement path exports is therefore either read by a rule here or exempted
with a written reason.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
PROM_DIR = ROOT / "monitoring" / "prometheus"
RULES = PROM_DIR / "alert_rules_rag.yml"
PROM_CONFIG = PROM_DIR / "prometheus.yml"
FIXTURES = sorted((PROM_DIR / "tests").glob("rag_alert_*_test.yml"))
COMPOSE_FILES = ("docker-compose.dev.yml", "docker-compose.prod.yml")
GROUP = "kbo_rag_measurement_alerts"

PROMTOOL = shutil.which("promtool")

EXPECTED_ALERTS = frozenset(
    {
        "RagQueryLogCaptureRateLow",
        "RagQueryLogCoverageGap",
        "RagQueryLogFailureBurst",
        "RagQueryLogSamplingDrop",
    },
)

#: Latency SLO work is a separate track; the histogram is diagnostic here.
UNREFERENCED_METRIC_EXEMPTIONS = {
    "kbo_rag_query_log_duration_seconds": (
        "latency SLO work is a separate track; capture alerts read the ratio counters"
    ),
}


def _declared_names() -> set[str]:
    from src.utils import metrics

    names: set[str] = set()
    for value in vars(metrics).values():
        name = getattr(value, "_name", None)
        if not isinstance(name, str) or not name.startswith("kbo_rag"):
            continue
        names.add(f"{name}_total" if getattr(value, "_type", None) == "counter" else name)
    return names


def _rules() -> list[dict]:
    document = yaml.safe_load(RULES.read_text(encoding="utf-8"))
    assert [group["name"] for group in document["groups"]] == [GROUP]
    return [rule for group in document["groups"] for rule in group["rules"]]


def _expressions() -> str:
    return "\n".join(str(rule.get("expr", "")) for rule in _rules())


def _referenced_names() -> set[str]:
    return set(re.findall(r"\bkbo_rag_[a-z0-9_]+", _expressions()))


class TestRulesReferenceRealMetrics:
    def test_every_referenced_metric_is_declared(self) -> None:
        missing = sorted(_referenced_names() - _declared_names())
        assert not missing, f"capture rules reference missing metrics: {missing}"

    def test_every_declared_metric_is_read_or_exempted(self) -> None:
        orphans = sorted(_declared_names() - _referenced_names() - set(UNREFERENCED_METRIC_EXEMPTIONS))
        assert not orphans, f"capture metrics exported but never read: {orphans}"

    def test_exemptions_are_still_real_metrics_with_reasons(self) -> None:
        stale = sorted(set(UNREFERENCED_METRIC_EXEMPTIONS) - _declared_names())
        assert not stale, f"exemptions name metrics that no longer exist: {stale}"
        assert all(reason.strip() for reason in UNREFERENCED_METRIC_EXEMPTIONS.values())


class TestTheRulesAreDeployed:
    def test_prometheus_loads_the_file(self) -> None:
        document = yaml.safe_load(PROM_CONFIG.read_text(encoding="utf-8"))
        assert "/etc/prometheus/alert_rules_rag.yml" in document.get("rule_files", [])

    @pytest.mark.parametrize("compose_file", COMPOSE_FILES)
    def test_both_compose_stacks_mount_the_file(self, compose_file: str) -> None:
        text = (ROOT / compose_file).read_text(encoding="utf-8")
        assert "./monitoring/prometheus/alert_rules_rag.yml:/etc/prometheus/alert_rules_rag.yml:ro" in text


class TestAlertContents:
    def test_the_expected_alerts_exist(self) -> None:
        assert {rule["alert"] for rule in _rules()} == EXPECTED_ALERTS

    def test_every_alert_is_warning_severity(self) -> None:
        # A degraded measurement is not a user-facing RAG outage; paging it as
        # critical would train operators to ignore the louder pages.
        assert {rule["labels"]["severity"] for rule in _rules()} == {"warning"}

    def test_fixtures_cover_every_alert(self) -> None:
        covered: set[str] = set()
        for fixture in FIXTURES:
            document = yaml.safe_load(fixture.read_text(encoding="utf-8"))
            assert document["rule_files"] == ["../alert_rules_rag.yml"]
            for test in document["tests"]:
                for case in test["alert_rule_test"]:
                    if case["exp_alerts"]:
                        covered.add(case["alertname"])
        assert covered >= EXPECTED_ALERTS, f"alerts with no firing fixture: {sorted(EXPECTED_ALERTS - covered)}"


@pytest.mark.skipif(PROMTOOL is None, reason="promtool is not installed")
class TestPromtool:
    def test_rules_parse(self) -> None:
        result = subprocess.run([PROMTOOL, "check", "rules", str(RULES)], check=False, capture_output=True, text=True)
        assert result.returncode == 0, result.stdout + result.stderr

    @pytest.mark.parametrize("fixture", FIXTURES, ids=lambda path: path.name)
    def test_fixtures_fire_and_stay_quiet(self, fixture: Path) -> None:
        result = subprocess.run([PROMTOOL, "test", "rules", str(fixture)], check=False, capture_output=True, text=True)
        assert result.returncode == 0, result.stdout + result.stderr
