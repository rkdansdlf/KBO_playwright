"""Content rendering and derived metrics for RAG chunk building.

Pure formatting: one chunk's metrics and prose, plus the label/alias helpers
they share. Nothing here reads a database or writes an index, so the builder in
:mod:`src.cli.rag.build_rag_index` can change without touching it.
"""

from __future__ import annotations

from collections import (
    Counter,
)
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import (
    text,
)

from src.services.stat_calculator import (
    BattingStatCalculator,
    PitchingStatCalculator,
)

if TYPE_CHECKING:
    from collections.abc import (
        Mapping,
    )

    from sqlalchemy.orm import (
        Session,
    )

# 정규 시즌 리그 코드 (kbo_seasons.league_type_code 0 = 정규시즌)
_REGULAR_SEASON_CODE = 0


# ─── 청크 생성 함수 ────────────────────────────────────────────────────────────

# Values a source uses to say "I do not have this". They are truthy strings, so a
# plain `a or b` fallback never reaches the next candidate.
_SENTINEL_TEXT_VALUES = frozenset({"unknown", "none", "null", "nan", "undefined", "n/a"})


def _real_text(value: object | None) -> str | None:
    """Return the value only when it carries information rather than a placeholder.

    `game_lineups.standard_position` holds the literal string ``UNKNOWN`` for every
    2026 row (20,919 of them) instead of NULL, so `standard_position or position`
    never falls through. Rendering that sentinel as a position states a fact the
    row does not support, which is how ``(UNKNOWN)`` reached the index.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in _SENTINEL_TEXT_VALUES:
        return None
    return text


def _team_label_map(session: Session) -> dict[str, str]:
    """Map ``team_id`` to the short Korean name used in index text.

    ``player_basic.team`` carries codes (``SS``, ``HT``, ``KIA``), but the index is
    searched in Korean, so a chunk reading ``팀: SS`` is not reachable by someone
    typing ``삼성``.
    """
    from src.models.team import Team

    return {team.team_id: (team.team_short_name or team.team_name) for team in session.query(Team).all()}


def _team_name_map(session: Session) -> dict[str, str]:
    """Map ``team_id`` to the full Korean name a line score is written with.

    Line scores read ``롯데 자이언츠 9 - 9 kt wiz``. The short name the player chunks
    use (``롯데``) would rewrite every line score the index already holds, so the two
    conventions stay apart: player rows are labelled for the person, line scores for
    the club as it appears in a scoreboard.

    The name is the club's current one, taken from the code the ``game`` row carries
    (``SSG``, ``KH``), not the name the club played under that season (``SK``,
    ``넥센``). A 2018 line score therefore reads ``키움 히어로즈``. Era names stay
    reachable because the search path resolves them to the same code — ``extract_kbo_entities``
    maps ``넥센`` and ``와이번스`` to ``KH`` and ``SSG`` — while the reverse is not true:
    naming per season would tie every historical chunk to ``team_history`` rows whose
    ranges overlap, so a later franchise edit would rewrite text the index has embedded.
    """
    from src.models.team import Team

    return {team.team_id: (team.team_name or team.team_short_name) for team in session.query(Team).all()}


def _colliding_player_labels(session: Session, team_labels: dict[str, str]) -> set[tuple[str, str]]:
    """``(name, club)`` pairs produced by more than one ``player_basic`` row.

    A shared name alone is not ambiguity: ``김태훈 (삼성)`` and ``김태훈 (두산)`` are
    already distinct. Suffixing every same-name row would put an id on 4,595 titles
    for no gain, when only 1,976 rows in 784 pairs still collide once the club is
    part of the label.
    """
    rows = session.execute(text("SELECT name, team FROM player_basic WHERE name IS NOT NULL")).fetchall()
    counts = Counter((name, team_labels.get(team or "") or _real_text(team) or "") for name, team in rows)
    return {key for key, count in counts.items() if count > 1}


def _season_league_metadata(league: str | None) -> tuple[str, int]:
    """Return ``(korean_label, league_type_code)`` for a season record's league."""
    key = (league or "REGULAR").strip().upper()
    return _SEASON_LEAGUE_METADATA.get(key, (key, _REGULAR_SEASON_CODE))


def _numeric_or_none(value: object) -> float | None:
    """Return ``float(value)`` for real numbers, excluding booleans and ``None``."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def _format_team_with_code(team_names: Mapping[str, str], team_code: str | None) -> tuple[str, str]:
    """Return ``(team_name, display_label)`` resolving team codes to Korean club names."""
    code = team_code or "-"
    team_name = team_names.get(code, code)
    if team_code and team_name != team_code:
        return team_name, f"{team_name}({code})"
    return team_name, team_name


def _build_aliases(name: str, team_name: str, team_code: str | None, player_id: object) -> list[str]:
    """Return deduplicated non-empty search aliases for a player season record."""
    aliases: list[str] = []
    seen: set[str] = set()
    for candidate in (name, team_name, team_code, str(player_id) if player_id is not None else None):
        if not candidate:
            continue
        cleaned = str(candidate).strip()
        if not cleaned or cleaned == "-" or cleaned in seen:
            continue
        seen.add(cleaned)
        aliases.append(cleaned)
    return aliases


def _format_stat(val: float | None, decimals: int) -> str:
    """Format a floating-point statistic or return '-' when missing."""
    return f"{val:.{decimals}f}" if val is not None else "-"


def _non_none_entries(mapping: Mapping[str, object]) -> dict[str, object]:
    """Return a dict excluding entries whose value is ``None``."""
    return {key: value for key, value in mapping.items() if value is not None}


@dataclass(frozen=True, slots=True)
class _SeasonRecordContext:
    """Resolved player, league, and club labels shared by season chunk builders."""

    player_name: str
    league_label: str
    league_code: int
    team_name: str
    team_display: str


def _derive_batting_metrics(batting: object) -> dict[str, float | None]:
    """Compute stored-first batting ratio and sabermetric metrics for one row."""
    pa_num = _numeric_or_none(getattr(batting, "plate_appearances", None))
    ab_num = _numeric_or_none(getattr(batting, "at_bats", None))
    avg_num = _numeric_or_none(getattr(batting, "avg", None))
    obp_num = _numeric_or_none(getattr(batting, "obp", None))
    slg_num = _numeric_or_none(getattr(batting, "slg", None))
    ops_num = _numeric_or_none(getattr(batting, "ops", None))
    raw_extra = getattr(batting, "extra_stats", None)
    extra: dict[str, Any] = raw_extra if isinstance(raw_extra, dict) else {}

    hits = getattr(batting, "hits", None)
    doubles = getattr(batting, "doubles", None)
    triples = getattr(batting, "triples", None)
    home_runs = getattr(batting, "home_runs", None)
    walks = getattr(batting, "walks", None)
    ibb = getattr(batting, "intentional_walks", None)
    hbp = getattr(batting, "hbp", None)
    sf = getattr(batting, "sacrifice_flies", None)
    sh = getattr(batting, "sacrifice_hits", None)
    strikeouts = getattr(batting, "strikeouts", None)
    sb = getattr(batting, "stolen_bases", None)
    cs = getattr(batting, "caught_stealing", None)
    gdp = getattr(batting, "gdp", None)

    has_pa_or_ab = (ab_num is not None and ab_num > 0) or (pa_num is not None and pa_num > 0)
    # XR is an event sum, not a rate: it stays meaningful when PA/AB are zero
    # but hits/walks/HBP were recorded. Every other ratio below keeps its own
    # has_pa_or_ab guard, so only XR changes for those rows.
    has_xr_inputs = hits is not None or walks is not None or hbp is not None
    ratios: dict[str, float | None] = {}
    if has_pa_or_ab or has_xr_inputs:
        ratios = BattingStatCalculator.calculate_ratios(
            {
                "at_bats": ab_num or 0,
                "hits": hits or 0,
                "doubles": doubles or 0,
                "triples": triples or 0,
                "home_runs": home_runs or 0,
                "walks": walks or 0,
                "intentional_walks": ibb or 0,
                "hbp": hbp or 0,
                "sacrifice_flies": sf or 0,
                "sacrifice_hits": sh or 0,
                "strikeouts": strikeouts or 0,
                "stolen_bases": sb or 0,
                "caught_stealing": cs or 0,
                "gdp": gdp or 0,
            }
        )

    if avg_num is None and ab_num is not None and ab_num > 0 and hits is not None:
        avg_num = ratios.get("avg")
    if obp_num is None and has_pa_or_ab:
        obp_num = ratios.get("obp")
    if slg_num is None and has_pa_or_ab and (ab_num or 0) > 0:
        slg_num = ratios.get("slg")
    if ops_num is None and obp_num is not None and slg_num is not None:
        ops_num = round(obp_num + slg_num, 3)

    iso = _numeric_or_none(getattr(batting, "iso", None))
    if iso is None and has_pa_or_ab:
        iso = ratios.get("iso")
    if iso is None and slg_num is not None and avg_num is not None:
        iso = round(slg_num - avg_num, 3)

    babip = _numeric_or_none(getattr(batting, "babip", None))
    if babip is None and has_pa_or_ab:
        babip = ratios.get("babip")

    xr = _numeric_or_none(extra.get("xr"))
    if xr is None and has_xr_inputs:
        xr = ratios.get("xr")

    return {
        "pa": pa_num,
        "ab": ab_num,
        "avg": avg_num,
        "obp": obp_num,
        "slg": slg_num,
        "ops": ops_num,
        "iso": iso,
        "babip": babip,
        "xr": xr,
        "wrc_plus": _numeric_or_none(extra.get("wrc_plus")),
        "ops_plus": _numeric_or_none(extra.get("ops_plus")),
        "war": _numeric_or_none(extra.get("war")),
        "woba": _numeric_or_none(extra.get("woba")),
    }


def _format_batting_content(
    batting: object,
    context: _SeasonRecordContext,
    metrics: Mapping[str, float | None],
) -> str:
    """Render structured markdown prose for a season batting chunk."""
    name = context.player_name
    league_label = context.league_label
    team_name = context.team_name
    team_display = context.team_display
    games = getattr(batting, "games", None) or 0
    hits = getattr(batting, "hits", None) or 0
    hr = getattr(batting, "home_runs", None) or 0
    rbi = getattr(batting, "rbi", None) or 0
    runs = getattr(batting, "runs", None) or 0
    sb = getattr(batting, "stolen_bases", None) or 0
    bb = getattr(batting, "walks", None) or 0
    so = getattr(batting, "strikeouts", None) or 0
    pa = getattr(batting, "plate_appearances", None)
    ab = getattr(batting, "at_bats", None)
    optional_counts = (
        ("타석(PA)", pa),
        ("타수(AB)", ab),
        ("안타", hits),
        ("2루타", getattr(batting, "doubles", None)),
        ("3루타", getattr(batting, "triples", None)),
        ("홈런", hr),
        ("타점", rbi),
        ("득점", runs),
        ("도루", sb),
        ("볼넷", bb),
        ("고의4구", getattr(batting, "intentional_walks", None)),
        ("사구", getattr(batting, "hbp", None)),
        ("삼진", so),
        ("희생플라이", getattr(batting, "sacrifice_flies", None)),
    )
    avg_str = _format_stat(metrics["avg"], 3)
    obp_str = _format_stat(metrics["obp"], 3)
    slg_str = _format_stat(metrics["slg"], 3)
    ops_str = _format_stat(metrics["ops"], 3)

    basic_parts = [
        f"선수: {name}",
        f"시즌: {getattr(batting, 'season', '')}년({league_label})",
        f"팀: {team_display}",
        f"경기: {games}",
        *(f"{label}: {val}" for label, val in optional_counts if val is not None),
        f"타율: {avg_str}",
        f"출루율: {obp_str}",
        f"장타율: {slg_str}",
        f"OPS: {ops_str}",
    ]
    saber_specs = (
        ("순수장타율(ISO)", "iso", 3),
        ("인플레이 타구 타율(BABIP)", "babip", 3),
        ("추정 득점(XR)", "xr", 2),
        ("wRC+", "wrc_plus", 1),
        ("OPS+", "ops_plus", 1),
        ("WAR", "war", 2),
        ("wOBA", "woba", 3),
    )
    saber_parts = [
        f"{label}: {val:.{decimals}f}" for label, key, decimals in saber_specs if (val := metrics.get(key)) is not None
    ]

    season = getattr(batting, "season", "")
    lines = [
        (
            f"[TL;DR] {season}년 {league_label} {team_name} {name}: "
            f"{games}경기 타율 {avg_str} 출루율 {obp_str} 장타율 {slg_str} "
            f"OPS {ops_str} 홈런 {hr} 타점 {rbi} 도루 {sb}"
        ),
        (
            f"[핵심 문장] {season}년 {league_label} {team_name} {name}은(는) "
            f"{games}경기 타율 {avg_str}, OPS {ops_str}, 안타 {hits}, 홈런 {hr}, 타점 {rbi}, "
            f"득점 {runs}, 도루 {sb}, 볼넷 {bb}, 삼진 {so}을(를) 기록했습니다."
        ),
        "[상세]",
        "- 기본 기록: " + ", ".join(basic_parts),
    ]
    if saber_parts:
        lines.append("- 세이버메트릭스: " + ", ".join(saber_parts))
    return "\n".join(lines)


def _derive_pitching_metrics(pitching: object) -> dict[str, Any]:
    """Compute stored-first pitching ratio, sabermetric, and role fields for one row."""
    raw_extra = getattr(pitching, "extra_stats", None)
    extra: dict[str, Any] = raw_extra if isinstance(raw_extra, dict) else {}
    raw_metrics = extra.get("metrics")
    metrics: dict[str, Any] = raw_metrics if isinstance(raw_metrics, dict) else {}

    innings_outs = getattr(pitching, "innings_outs", None)
    if innings_outs is None:
        innings_outs = extra.get("innings_outs")
    innings_outs_num = _numeric_or_none(innings_outs)
    ip_col_num = _numeric_or_none(getattr(pitching, "innings_pitched", None))
    ip_decimal = innings_outs_num / 3.0 if innings_outs_num and innings_outs_num > 0 else (ip_col_num or 0.0)
    if ip_decimal < 0:
        ip_decimal = 0.0

    so = getattr(pitching, "strikeouts", None)
    bb = getattr(pitching, "walks_allowed", None)
    hits_allowed = getattr(pitching, "hits_allowed", None)
    earned_runs = getattr(pitching, "earned_runs", None)
    hr_allowed = getattr(pitching, "home_runs_allowed", None)
    hit_batters = getattr(pitching, "hit_batters", None)
    tbf = getattr(pitching, "tbf", None)

    derived: dict[str, float | None] = {}
    if ip_decimal > 0:
        derived = PitchingStatCalculator.calculate_ratios(
            {
                "innings_outs": round(ip_decimal * 3),
                "earned_runs": earned_runs or 0,
                "hits_allowed": hits_allowed or 0,
                "walks_allowed": bb or 0,
                "strikeouts": so or 0,
                "home_runs_allowed": hr_allowed or 0,
                "hit_batters": hit_batters or 0,
            }
        )

    whip = _numeric_or_none(getattr(pitching, "whip", None))
    if whip is None and ip_decimal > 0 and hits_allowed is not None and bb is not None:
        whip = derived.get("whip")

    fip = _numeric_or_none(getattr(pitching, "fip", None)) or _numeric_or_none(metrics.get("fip_adj"))
    if fip is None and ip_decimal > 0 and hr_allowed is not None and bb is not None and so is not None:
        fip = derived.get("fip")

    k_per_nine = _numeric_or_none(getattr(pitching, "k_per_nine", None))
    if k_per_nine is None and ip_decimal > 0 and so is not None:
        k_per_nine = round((so / ip_decimal) * 9, 2)

    bb_per_nine = _numeric_or_none(getattr(pitching, "bb_per_nine", None))
    if bb_per_nine is None and ip_decimal > 0 and bb is not None:
        bb_per_nine = round((bb / ip_decimal) * 9, 2)

    k_bb_ratio = _numeric_or_none(getattr(pitching, "kbb", None))
    if k_bb_ratio is None and so is not None and bb is not None and bb > 0:
        k_bb_ratio = round(so / bb, 2)

    kbb_pct = round(((so - bb) / tbf) * 100, 2) if tbf and tbf > 0 and so is not None and bb is not None else None
    games = getattr(pitching, "games", None) or 0
    gs = getattr(pitching, "games_started", None) or 0
    role = "SP" if gs > 0 and gs * 2 >= games else ("RP" if games > 0 else None)

    return {
        "era": _numeric_or_none(getattr(pitching, "era", None)),
        "ip_display": ip_col_num if ip_col_num is not None else (ip_decimal if ip_decimal > 0 else None),
        "whip": whip,
        "fip": fip,
        "k_per_nine": k_per_nine,
        "bb_per_nine": bb_per_nine,
        "k_bb_ratio": k_bb_ratio,
        "kbb_pct": kbb_pct,
        "era_minus": _numeric_or_none(metrics.get("era_minus") or extra.get("era_minus")),
        "fip_minus": _numeric_or_none(metrics.get("fip_minus") or extra.get("fip_minus")),
        "war": _numeric_or_none(metrics.get("war") or extra.get("war")),
        "role": role,
    }


def _format_pitching_content(
    pitching: object,
    context: _SeasonRecordContext,
    metrics: Mapping[str, Any],
) -> str:
    """Render structured markdown prose for a season pitching chunk."""
    name = context.player_name
    league_label = context.league_label
    team_name = context.team_name
    team_display = context.team_display
    games = getattr(pitching, "games", None) or 0
    gs = getattr(pitching, "games_started", None) or 0
    wins = getattr(pitching, "wins", None) or 0
    losses = getattr(pitching, "losses", None) or 0
    saves = getattr(pitching, "saves", None) or 0
    holds = getattr(pitching, "holds", None) or 0
    so_val = getattr(pitching, "strikeouts", None) or 0
    bb_val = getattr(pitching, "walks_allowed", None) or 0
    era_str = _format_stat(metrics["era"], 2)
    ip_str = _format_stat(metrics["ip_display"], 2)
    whip_str = _format_stat(metrics["whip"], 2)

    extra_counts = (
        ("상대타자(TBF)", getattr(pitching, "tbf", None)),
        ("피안타", getattr(pitching, "hits_allowed", None)),
        ("자책점", getattr(pitching, "earned_runs", None)),
        ("피홈런", getattr(pitching, "home_runs_allowed", None)),
        ("사구", getattr(pitching, "hit_batters", None)),
    )
    basic_parts = [
        f"선수: {name}",
        f"시즌: {getattr(pitching, 'season', '')}년({league_label})",
        f"팀: {team_display}",
        f"경기: {games}",
        f"선발: {gs}",
        f"승: {wins}",
        f"패: {losses}",
        f"세이브: {saves}",
        f"홀드: {holds}",
        f"이닝: {ip_str}",
        f"ERA: {era_str}",
        f"WHIP: {whip_str}",
        f"삼진: {so_val}",
        f"볼넷: {bb_val}",
        *(f"{label}: {val}" for label, val in extra_counts if val is not None),
    ]
    saber_specs = (
        ("FIP", "fip", 2, ""),
        ("9이닝당 탈삼진(K/9)", "k_per_nine", 2, ""),
        ("9이닝당 볼넷(BB/9)", "bb_per_nine", 2, ""),
        ("삼진/볼넷 비율(K/BB)", "k_bb_ratio", 2, ""),
        ("K-BB%", "kbb_pct", 1, "%"),
        ("ERA-", "era_minus", 1, ""),
        ("FIP-", "fip_minus", 1, ""),
        ("WAR", "war", 2, ""),
    )
    saber_parts = [
        f"{label}: {val:.{decimals}f}{suffix}"
        for label, key, decimals, suffix in saber_specs
        if (val := metrics.get(key)) is not None
    ]

    season = getattr(pitching, "season", "")
    lines = [
        (
            f"[TL;DR] {season}년 {league_label} {team_name} {name}: "
            f"{games}경기 {ip_str}이닝 평균자책점(ERA) {era_str} "
            f"{wins}승 {losses}패 {saves}세이브 {holds}홀드"
        ),
        (
            f"[핵심 문장] {season}년 {league_label} {team_name} {name}은(는) "
            f"{games}경기(선발 {gs}) {ip_str}이닝 ERA {era_str}, WHIP {whip_str}, "
            f"{wins}승 {losses}패 {saves}세이브 {holds}홀드, 탈삼진 {so_val}, 볼넷 {bb_val}을(를) 기록했습니다."
        ),
        "[상세]",
        "- 기본 기록: " + ", ".join(basic_parts),
    ]
    if saber_parts:
        lines.append("- 세이버메트릭스: " + ", ".join(saber_parts))
    return "\n".join(lines)


_SEASON_LEAGUE_METADATA: dict[str, tuple[str, int]] = {
    "REGULAR": ("정규시즌", 0),
    "KBO": ("정규시즌", 0),
    "EXHIBITION": ("시범경기", 1),
    "WILDCARD": ("와일드카드", 2),
    "SEMI_PLAYOFF": ("준플레이오프", 3),
    "PLAYOFF": ("플레이오프", 4),
    "KOREAN_SERIES": ("한국시리즈", 5),
}
