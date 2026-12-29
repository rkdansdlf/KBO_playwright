r"""Pair legacy ``id=N`` RAG chunks with their source rows by reading the chunk text.

Why this exists: the ``id=N`` keys in ``rag_chunks`` are **not** source primary
keys. Measured 2026-11-02, ``player_movements:id=3901`` describes 구자욱
2022-05-04 while that table's ``id=3901`` is 권혁경 2022-07-21, and
``awards:id=130`` describes the 2021 Golden Glove catcher while
``awards.id=130`` is the 1987 first baseman. The identity census matched them
anyway, because it looked the number up in a map keyed by the source's ``id`` —
so its ``SAFE_REKEY`` verdict cannot be applied and its ``existing natural
target`` count is not evidence of a duplicate.

The chunk text, however, carries every field the source row keys on. Parsed over
the whole population (4,503 movements / 486 awards / 385 team histories) the
parse failures were **zero**; the only misses were naming differences, which this
module resolves:

* ``player_movements`` — a franchise appears under both its era code (``HT``
  해태) and its current one (``KIA`` 기아), so 643 rows matched twice. The chunk
  names the team (``팀: 해태 타이거즈``), which splits every pair.
* ``team_history`` — the chunk names the short form (``삼미``) while the source
  column holds ``삼미\\n슈퍼스타즈``.
* ``awards`` — the legacy text says ``Golden Glove`` where the column says
  ``골든글러브``. Three aliases cover every legacy award chunk; the table's other
  three kinds (``수비상``, ``올스타전MVP``, ``한국시리즈MVP``) have no legacy
  chunks at all.

``player_season_batting``/``pitching`` were deliberately **not** here until
2026-12-24/29. Their key ends in ``_{league}`` and the legacy text does not carry
the league, so a name alone narrows the row rather than identifying it. The
respective matchers now split same-name candidates by the numbers the chunk text
states (batting: 타율·홈런·타점·도루·타석, pitching: 평균자책점·승·패·세이브) — a
candidate whose stored numbers are absent can never agree, so an unknown record
cannot pass by being unknown.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

#: ``matched`` — exactly one source row. ``ambiguous`` — two or more, and the
#: team name did not split them. ``unmatched`` — none. ``parse_failed`` — the
#: text did not carry the fields, which is a different claim from "the row is
#: gone" and must not be reported as one. ``field_conflict`` — candidate found
#: but contradictory metadata (e.g. team or position mismatch).
MATCHED = "matched"
AMBIGUOUS = "ambiguous"
UNMATCHED = "unmatched"
PARSE_FAILED = "parse_failed"
FIELD_CONFLICT = "field_conflict"
IDENTITY_VERIFIED = "identity_verified"

#: What a matched chunk means for the store, once its natural key is known.
#: ``REKEY`` — the natural key is free, so the identity can move onto it.
#: ``DUPLICATE`` — the natural key already exists, so this chunk is a second
#: copy of a row that is indexed; re-keying it would merge two identities into
#: one and is refused rather than resolved.
REKEY = "REKEY"
DUPLICATE = "DUPLICATE"


def disposition(natural_source_row_id: str | None, existing_keys: frozenset[str]) -> str:
    """Say what a matched chunk means for the store.

    A missing natural key is not ``UNMATCHED``: the chunk was paired with its
    source row, and the row simply has no index entry yet. Keeping the two
    apart matters because only one of them is actionable.
    """
    if natural_source_row_id is None:
        return UNMATCHED
    return DUPLICATE if natural_source_row_id in existing_keys else REKEY


#: ``팀`` is **not** required: one live chunk (``id=4549``, 서준원 2023-03-30) was
#: written without it. Requiring it turned that chunk into a parse failure, which
#: reads as "the text is unusable" rather than "the team is unknown" — and the
#: team is only needed to split era/current twins, so a chunk without it still
#: matches whenever the rest is unique.
MOVEMENT_FIELDS = {
    "date": re.compile(r"날짜:\s*([0-9]{4}-[0-9]{2}-[0-9]{2})"),
    "section": re.compile(r"이동 유형:\s*([^\n]+)"),
    "player": re.compile(r"선수:\s*([^\n]+)"),
}
MOVEMENT_TEAM_FIELD = re.compile(r"팀:\s*([^\n]+)")
AWARD_FIELDS = {
    "year": re.compile(r"시즌:\s*([0-9]{4})"),
    "award_type": re.compile(r"수상 종류:\s*([^\n]+)"),
    "player": re.compile(r"선수:\s*([^\n]+)"),
}
AWARD_TEAM_FIELD = re.compile(r"팀:\s*([^\n]+)")
AWARD_CATEGORY_FIELD = re.compile(r"(?:포지션|부문):\s*([^\n]+)")

AWARD_POSITION_ALIASES: Mapping[str, str] = {
    "C": "포수",
    "1B": "1루수",
    "2B": "2루수",
    "3B": "3루수",
    "SS": "유격수",
    "OF": "외야수",
    "DH": "지명타자",
    "P": "투수",
    # The table spells the same position both ways (``지명 타자`` 40 rows,
    # ``지명타자`` 4) and splits the outfield three ways while the legacy text
    # says only ``OF``. Folding both here keeps the comparison about the
    # position rather than about which of two spellings a row happens to carry.
    "지명 타자": "지명타자",
    "좌익수": "외야수",
    "우익수": "외야수",
    "중견수": "외야수",
}


def normalize_award_category(raw: str | None) -> str:
    """Normalize position/category name across English code and Korean text."""
    if not raw:
        return ""
    return AWARD_POSITION_ALIASES.get(raw.strip(), raw.strip())


def team_franchise_ids(
    label: str | None,
    resolver: Mapping[str, frozenset[int]] | None = None,
) -> frozenset[int]:
    """Resolve one team label -- a code or a Korean name, any era -- to franchises.

    A precomputed map cannot do this job: the labels come from both sides at match
    time, and a code the map happens not to carry compares as "no team", which
    reads as a conflict. Resolving per label means an unlisted code still finds its
    franchise.

    ``HT``/``KIA`` (franchise 5), ``WO``/``NX``/``KH`` (11) and ``SM``/``CB``/``TP``/
    ``HU`` (6) are the same club in different decades; ``franchise_id_for_team_code``
    holds that table, and it is the reason ``team_franchises`` alone is not enough —
    that table omits ``NX``, ``CB`` and ``TP``.

    Args:
        label: A team code or name as stored on either side of the comparison.
        resolver: Test seam. A label present here wins over the built-in table.

    Returns:
        Franchise ids for the label, or an empty set when nothing claims it — the
        caller's cue to fall back to a literal string match.

    """
    if not label:
        return frozenset()
    if resolver is not None and label in resolver:
        return resolver[label]
    from src.utils.team_codes import TEAM_NAME_TO_CODE
    from src.utils.team_history import franchise_id_for_team_code

    code = TEAM_NAME_TO_CODE.get(label) or TEAM_NAME_TO_CODE.get(label.upper()) or label
    franchise = franchise_id_for_team_code(code)
    return frozenset({franchise}) if franchise is not None else frozenset()


PLAYER_SEASON_CORE = re.compile(r"\[핵심 문장\]\s*(\d{4})년\s+(.+?)\s+([^\s]+?)[은는]")
BATTING_STAT_PATTERNS: Mapping[str, re.Pattern[str]] = {
    "avg": re.compile(r"타율 ([0-9.]+)"),
    "home_runs": re.compile(r"홈런 ([0-9]+)"),
    "rbi": re.compile(r"타점 ([0-9]+)"),
    "stolen_bases": re.compile(r"도루 ([0-9]+)"),
    "plate_appearances": re.compile(r"([0-9]+)타석"),
}
PITCHING_STAT_PATTERNS: Mapping[str, re.Pattern[str]] = {
    "era": re.compile(r"평균자책점 ([0-9.]+)"),
    "wins": re.compile(r"(\d+)승"),
    "losses": re.compile(r"(\d+)패"),
    "saves": re.compile(r"(\d+)세이브"),
}
#: A legacy label and a source column are the same fact when they agree this closely.
STAT_TOLERANCE = 0.0015

TEAM_HISTORY_FIELDS = {
    "team": re.compile(r"구단:\s*([^\n]+)"),
    "season": re.compile(r"시즌:\s*([0-9]{4})"),
}
TEAM_HISTORY_RANKING_FIELD = re.compile(r"순위:\s*([0-9]+)")
TEAM_HISTORY_CITY_FIELD = re.compile(r"도시:\s*([^\n]+)")

#: Team-event chunks are one pipe-separated line: ``이벤트: … | 유형: … | 팀: … | 상태: …``.
#: Only the title is required to pair a chunk; the team splits rows that share a title
#: (the same promotion run for two clubs) and the type is descriptive.
TEAM_EVENT_FIELDS = {
    "title": re.compile(r"이벤트:\s*([^|\n]+)"),
}
TEAM_EVENT_TEAM_FIELD = re.compile(r"팀:\s*([^|\n]+)")

#: Legacy key shapes. ``id=N`` is the old pipeline's convention, but ``team_events``
#: wrote the bare source id as the key (``1``, ``10``), so digits alone mark it there.
DEFAULT_LEGACY_KEY_PATTERN = r"^id=[0-9]+$"
LEGACY_KEY_PATTERNS: Mapping[str, str] = {"team_events": r"^[0-9]+$"}


def legacy_key_pattern(source_table: str) -> str:
    """Return the key shape that marks a legacy row for one source."""
    return LEGACY_KEY_PATTERNS.get(source_table, DEFAULT_LEGACY_KEY_PATTERN)


def normalize_event_title(title: str | None) -> str:
    """Collapse whitespace so the chunk text and the column compare as one value."""
    return " ".join((title or "").split())


#: The legacy award generator wrote English names; the column holds Korean ones.
AWARD_TYPE_ALIASES: Mapping[str, str] = {
    "Golden Glove": "골든글러브",
    "Rookie of the Year": "신인상",
    "MVP": "MVP",
}


@dataclass(frozen=True, slots=True)
class LegacySourceRow:
    """One candidate source row, as the matcher needs to see it."""

    source_row_id: int
    identity: str
    team_code: str | None = None
    player_name: str | None = None
    team_name: str | None = None
    category: str | None = None
    season: int | None = None
    ranking: int | None = None
    city: str | None = None
    stats: Mapping[str, float | int | None] | None = None
    source_snapshot_hash: str | None = None


@dataclass(frozen=True, slots=True)
class LegacyMatchOutcome:
    """What one legacy chunk's text says about where it came from."""

    reason: str
    natural_source_row_id: str | None = None
    source_row_id: int | None = None
    candidates: tuple[int, ...] = ()
    matched_fields: tuple[str, ...] = ()
    source_snapshot_hash: str | None = None
    chunk_content_hash: str | None = None


def parse_fields(content: str, patterns: Mapping[str, re.Pattern[str]]) -> dict[str, str] | None:
    """Return every named field, or None when any of them is missing.

    None rather than a partial dict: a chunk missing one field cannot be paired,
    and returning the rest would invite a caller to match on a subset.
    """
    parsed: dict[str, str] = {}
    for name, pattern in patterns.items():
        match = pattern.search(content)
        if match is None:
            return None
        parsed[name] = match.group(1).strip()
    return parsed


def normalize_source_team_name(name: str | None) -> str:
    r"""Collapse a source team name to the short form the chunks use.

    ``team_history.team_name`` stores names with an embedded newline —
    ``삼미\\n슈퍼스타즈``, ``해태\\n타이거즈`` — while the legacy text says ``삼미``.
    The first whitespace-delimited token is the common form.
    """
    parts = (name or "").split()
    return parts[0] if parts else ""


def normalize_award_type(raw: str) -> str:
    """Map a legacy English award name onto the column's Korean one."""
    return AWARD_TYPE_ALIASES.get(raw.strip(), raw.strip())


def _unique_or_ambiguous(
    candidates: Sequence[LegacySourceRow],
    matched_fields: tuple[str, ...] = (),
    content: str | None = None,
) -> LegacyMatchOutcome:
    """Return the single candidate, or an ambiguity that names all of them."""
    if len(candidates) == 1:
        row = candidates[0]
        chunk_hash = hashlib.sha256(content.strip().encode("utf-8")).hexdigest() if content else None
        return LegacyMatchOutcome(
            MATCHED,
            row.identity,
            row.source_row_id,
            matched_fields=matched_fields,
            source_snapshot_hash=row.source_snapshot_hash,
            chunk_content_hash=chunk_hash,
        )
    return LegacyMatchOutcome(AMBIGUOUS, candidates=tuple(row.source_row_id for row in candidates))


def match_movement(
    content: str,
    by_key: Mapping[tuple[str, str, str], Sequence[LegacySourceRow]],
    team_name_to_code: Mapping[str, str],
) -> LegacyMatchOutcome:
    """Pair a legacy movement chunk with its row, using the team name to split twins."""
    fields = parse_fields(content, MOVEMENT_FIELDS)
    if fields is None:
        return LegacyMatchOutcome(PARSE_FAILED)
    candidates = by_key.get((fields["date"], fields["player"], fields["section"]), ())
    if not candidates:
        return LegacyMatchOutcome(UNMATCHED)

    team_match = MOVEMENT_TEAM_FIELD.search(content)
    chunk_team = team_match.group(1).strip() if team_match else None
    chunk_code = team_name_to_code.get(chunk_team) if chunk_team else None

    if chunk_team is None:
        matched_fields = ("date", "player", "section")
        return _unique_or_ambiguous(candidates, matched_fields=matched_fields, content=content)

    matching = [
        row
        for row in candidates
        if (row.team_code in (chunk_team, chunk_code) or row.team_name in (chunk_team, chunk_code))
    ]
    if len(matching) == 1:
        return _unique_or_ambiguous(matching, matched_fields=("date", "player", "section", "team"), content=content)
    if not matching:
        return LegacyMatchOutcome(FIELD_CONFLICT, candidates=tuple(row.source_row_id for row in candidates))
    return LegacyMatchOutcome(AMBIGUOUS, candidates=tuple(row.source_row_id for row in candidates))


def _is_award_candidate_valid(
    cand: LegacySourceRow,
    chunk_team: str | None,
    chunk_cat_norm: str | None,
    team_franchises: Mapping[str, frozenset[int]] | None,
) -> bool:
    """Reject a candidate whose team or position disagrees with the chunk.

    Team agreement is decided by **franchise**, not by the string: the same club
    appears as an era code in one place and a Korean name in the other, and a
    literal comparison reads that as a conflict. When neither side resolves to a
    franchise the comparison falls back to the literal string, so an unknown
    label cannot pass by being unknown.
    """
    if chunk_team is not None:
        cand_labels = {cand.team_code, cand.team_name} - {None}
        if cand_labels and chunk_team not in cand_labels:
            chunk_franchises = team_franchise_ids(chunk_team, team_franchises)
            cand_franchises = frozenset().union(
                *(team_franchise_ids(label, team_franchises) for label in cand_labels),
            )
            if not (chunk_franchises & cand_franchises):
                return False
    return not (chunk_cat_norm and cand.category and normalize_award_category(cand.category) != chunk_cat_norm)


def match_award(
    content: str,
    by_key: Mapping[tuple[int, str, str], Sequence[LegacySourceRow]],
    by_year_type: Mapping[tuple[int, str], Sequence[LegacySourceRow]] | None = None,
    team_franchises: Mapping[str, frozenset[int]] | None = None,
) -> LegacyMatchOutcome:
    """Pair a legacy award chunk with its row, cross-checking position and team.

    ``team_franchises`` comes from :func:`team_franchise_map`; without it the team
    check compares strings and rejects the era-code/name pairs that name one club.
    """
    fields = parse_fields(content, AWARD_FIELDS)
    if fields is None:
        return LegacyMatchOutcome(PARSE_FAILED)
    year = int(fields["year"])
    award_type = normalize_award_type(fields["award_type"])
    player = fields["player"]

    candidates = by_key.get((year, award_type, player), ())
    if not candidates and by_year_type is not None:
        same_award = by_year_type.get((year, award_type), ())
        contained = [row for row in same_award if row.player_name and player in row.player_name]
        candidates = tuple(contained)

    if not candidates:
        return LegacyMatchOutcome(UNMATCHED)

    team_match = AWARD_TEAM_FIELD.search(content)
    chunk_team = team_match.group(1).strip() if team_match else None

    cat_match = AWARD_CATEGORY_FIELD.search(content)
    chunk_cat = cat_match.group(1).strip() if cat_match else None
    chunk_cat_norm = normalize_award_category(chunk_cat) if chunk_cat else None

    valid = [
        cand for cand in candidates if _is_award_candidate_valid(cand, chunk_team, chunk_cat_norm, team_franchises)
    ]
    if not valid:
        return LegacyMatchOutcome(FIELD_CONFLICT, candidates=tuple(row.source_row_id for row in candidates))

    if len(valid) == 1:
        matched_fields = ["year", "award_type", "player"]
        if chunk_team is not None:
            matched_fields.append("team")
        if chunk_cat_norm:
            matched_fields.append("category")
        return _unique_or_ambiguous(valid, matched_fields=tuple(matched_fields), content=content)

    return LegacyMatchOutcome(AMBIGUOUS, candidates=tuple(row.source_row_id for row in valid))


def _batting_stats(content: str) -> dict[str, float | int]:
    """Read the batting numbers the legacy text states, keeping only what it says."""
    stats: dict[str, float | int] = {}
    for name, pattern in BATTING_STAT_PATTERNS.items():
        matched = pattern.search(content)
        if matched is not None:
            stats[name] = float(matched.group(1)) if name == "avg" else int(matched.group(1))
    return stats


def _stats_agree(legacy: Mapping[str, float | int], candidate: Mapping[str, float | int | None] | None) -> bool:
    """Return whether the candidate row contradicts none of the stated legacy numbers."""
    if not candidate:
        return False
    for name, value in legacy.items():
        other = candidate.get(name)
        if other is None:
            continue
        if name == "avg":
            if abs(float(value) - float(other)) > STAT_TOLERANCE:
                return False
        elif int(value) != int(other):
            return False
    return True


def _pitching_stats(content: str) -> dict[str, float | int]:
    """Read the pitching numbers the legacy text states, keeping only what it says."""
    stats: dict[str, float | int] = {}
    for name, pattern in PITCHING_STAT_PATTERNS.items():
        matched = pattern.search(content)
        if matched is not None:
            stats[name] = float(matched.group(1)) if name == "era" else int(matched.group(1))
    return stats


def match_player_season_pitching(
    content: str,
    by_key: Mapping[tuple[int, str], Sequence[LegacySourceRow]],
    team_name_to_code: Mapping[str, str],
) -> LegacyMatchOutcome:
    """Pair a legacy pitching-season chunk with its row, using the stated numbers to split namesakes."""
    core = PLAYER_SEASON_CORE.search(content)
    if core is None:
        return LegacyMatchOutcome(PARSE_FAILED)
    season = int(core.group(1))
    team_name = core.group(2).strip()
    player = core.group(3).strip()
    team_code = team_name_to_code.get(team_name) or team_name_to_code.get(team_name.split()[0]) if team_name else None
    candidates = by_key.get((season, team_code), ()) if team_code else ()
    if not candidates:
        return LegacyMatchOutcome(UNMATCHED)
    named = [row for row in candidates if row.player_name == player]
    if not named:
        return LegacyMatchOutcome(UNMATCHED)
    if len(named) == 1:
        return _unique_or_ambiguous(named, matched_fields=("season", "team", "player"), content=content)
    return _match_named_season_rows(named, content, _pitching_stats)


def match_player_season_batting(
    content: str,
    by_key: Mapping[tuple[int, str], Sequence[LegacySourceRow]],
    team_name_to_code: Mapping[str, str],
) -> LegacyMatchOutcome:
    """Pair a legacy batting-season chunk with its row, using the stated numbers to split namesakes."""
    core = PLAYER_SEASON_CORE.search(content)
    if core is None:
        return LegacyMatchOutcome(PARSE_FAILED)
    season = int(core.group(1))
    team_name = core.group(2).strip()
    player = core.group(3).strip()
    team_code = team_name_to_code.get(team_name) or team_name_to_code.get(team_name.split()[0]) if team_name else None
    candidates = by_key.get((season, team_code), ()) if team_code else ()
    if not candidates:
        return LegacyMatchOutcome(UNMATCHED)
    named = [row for row in candidates if row.player_name == player]
    if not named:
        return LegacyMatchOutcome(UNMATCHED)
    if len(named) == 1:
        return _unique_or_ambiguous(named, matched_fields=("season", "team", "player"), content=content)
    return _match_named_season_rows(named, content, _batting_stats)


def _match_named_season_rows(
    named: Sequence[LegacySourceRow], content: str, read_stats: Callable[[str], Mapping[str, float | int]]
) -> LegacyMatchOutcome:
    """Split same-name rows by the numbers ``read_stats`` pulls from the legacy text."""
    if len(named) == 1:
        return _unique_or_ambiguous(named, matched_fields=("season", "team", "player"), content=content)
    legacy_stats = read_stats(content)
    agreeing = [row for row in named if _stats_agree(legacy_stats, row.stats)]
    if len(agreeing) == 1:
        return _unique_or_ambiguous(agreeing, matched_fields=("season", "team", "player", "stats"), content=content)
    if not agreeing:
        return LegacyMatchOutcome(FIELD_CONFLICT, candidates=tuple(row.source_row_id for row in named))
    return LegacyMatchOutcome(AMBIGUOUS, candidates=tuple(row.source_row_id for row in agreeing))


def _match_team_event_candidates(
    candidates: Sequence[LegacySourceRow],
    chunk_labels: set[str],
    content: str,
) -> LegacyMatchOutcome:
    """Narrow same-title candidates by the team the chunk names."""
    matching = [row for row in candidates if {row.team_code, row.team_name} & chunk_labels]
    if len(matching) == 1:
        return _unique_or_ambiguous(matching, matched_fields=("title", "team"), content=content)
    if matching:
        return LegacyMatchOutcome(AMBIGUOUS, candidates=tuple(row.source_row_id for row in matching))
    # A candidate with no team label cannot contradict the chunk's team; only a
    # claimed-but-different team is a conflict.
    if any({row.team_code, row.team_name} - {None} for row in candidates):
        return LegacyMatchOutcome(FIELD_CONFLICT, candidates=tuple(row.source_row_id for row in candidates))
    return _unique_or_ambiguous(candidates, matched_fields=("title",), content=content)


def match_team_event(
    content: str,
    by_title: Mapping[str, Sequence[LegacySourceRow]],
    team_name_to_code: Mapping[str, str],
) -> LegacyMatchOutcome:
    """Pair a legacy team-event chunk with its row, using the team to split twins.

    The title is the identifying field: one line carries no date, scope or
    publication time, which is what the natural key is built from. The team is
    checked when the chunk names it, so a chunk claiming a club the candidate
    does not belong to is a conflict rather than a match.
    """
    fields = parse_fields(content, TEAM_EVENT_FIELDS)
    if fields is None:
        return LegacyMatchOutcome(PARSE_FAILED)
    candidates = by_title.get(normalize_event_title(fields["title"]), ())
    if not candidates:
        return LegacyMatchOutcome(UNMATCHED)

    team_match = TEAM_EVENT_TEAM_FIELD.search(content)
    chunk_team = team_match.group(1).strip() if team_match else None
    chunk_code = team_name_to_code.get(chunk_team) if chunk_team else None
    # ``None`` is not a label: a tuple containing it would match a candidate
    # whose team is also unknown, which reads as agreement between two blanks.
    chunk_labels = {label for label in (chunk_team, chunk_code) if label}
    if not chunk_labels:
        return _unique_or_ambiguous(candidates, matched_fields=("title",), content=content)
    return _match_team_event_candidates(candidates, chunk_labels, content)


def match_team_history(
    content: str,
    by_key: Mapping[tuple[int, str], Sequence[LegacySourceRow]],
) -> LegacyMatchOutcome:
    """Pair a legacy team-history chunk with its row by ``(season, short name)`` and verify fields."""
    fields = parse_fields(content, TEAM_HISTORY_FIELDS)
    if fields is None:
        return LegacyMatchOutcome(PARSE_FAILED)
    key = (int(fields["season"]), normalize_source_team_name(fields["team"]))
    candidates = by_key.get(key, ())
    if not candidates:
        return LegacyMatchOutcome(UNMATCHED)

    rank_match = TEAM_HISTORY_RANKING_FIELD.search(content)
    chunk_rank = int(rank_match.group(1).strip()) if rank_match else None

    city_match = TEAM_HISTORY_CITY_FIELD.search(content)
    chunk_city = city_match.group(1).strip() if city_match else None

    valid: list[LegacySourceRow] = []
    for cand in candidates:
        if chunk_rank is not None and cand.ranking is not None and cand.ranking != chunk_rank:
            continue
        if chunk_city is not None and cand.city is not None and cand.city.strip() != chunk_city:
            continue
        valid.append(cand)

    if not valid:
        return LegacyMatchOutcome(FIELD_CONFLICT, candidates=tuple(row.source_row_id for row in candidates))

    if len(valid) == 1:
        matched_fields = ["season", "team"]
        if chunk_rank is not None:
            matched_fields.append("ranking")
        if chunk_city is not None:
            matched_fields.append("city")
        return _unique_or_ambiguous(valid, matched_fields=tuple(matched_fields), content=content)

    return LegacyMatchOutcome(AMBIGUOUS, candidates=tuple(row.source_row_id for row in valid))
