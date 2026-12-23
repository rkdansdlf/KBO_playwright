"""Game, inning, lineup, ranking, team, highlight, and play-by-play chunk builders.

Extracted from :mod:`src.cli.rag.build_rag_index`. Shared row helpers and the
standings/event/movement/award/history iterators live in
:mod:`src.cli.rag.build_rag_source_iterators`; nothing here imports the
entrypoint back.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import select

from src.cli.rag.build_rag_chunk_formatting import (
    _REGULAR_SEASON_CODE,
    _real_text,
    _team_name_map,
)
from src.cli.rag.build_rag_source_iterators import (
    _clean_aliases,
    _game_minutes_by_id,
    _game_result_text,
    _last_scoring_inning,
    _pbp_inning_evidence,
)
from src.cli.rag.rag_document_chunk_builders import (
    _DEFAULT_LANGUAGE,
)
from src.services.rag_index_identity import (
    PbpSourceIdentity,
    stable_highlight_source_row_id,
    stable_pbp_source_row_id,
)
from src.utils.season_classification import (
    POSTSEASON_STAGES,
    REGULAR,
    SEASON_TYPE_TO_LEAGUE_CODE,
)

if TYPE_CHECKING:
    from collections.abc import (
        Callable,
        Iterator,
    )

    from sqlalchemy.orm import (
        Session,
    )
    from sqlalchemy.sql import (
        Select,
    )

#: Season types a ``--season`` build reads: the regular season and every
#: postseason round. Derived from the canonical map rather than written as
#: ``(0, 2, 3, 4, 5)`` so a round added there is picked up here instead of
#: silently never being indexed -- which is how the postseason was missed.
#: Exhibition play (code 1) is left out on purpose: 886 spring-training games
#: are not what a season query asks about.
_INDEXED_SEASON_TYPE_CODES: tuple[int, ...] = (
    SEASON_TYPE_TO_LEAGUE_CODE[REGULAR],
    *(SEASON_TYPE_TO_LEAGUE_CODE[stage] for stage in POSTSEASON_STAGES),
)
# 순위 청크당 상위 N위까지만 포함
_RANKING_TOP_N = 20
_PBP_SCAN_BATCH_SIZE = 5_000
_SEASON_ID_YEAR_THRESHOLD = 100_000
_SEASON_ID_YEAR_MULTIPLIER = 100
_PBP_KEYWORDS = (
    "홈런",
    "적시타",
    "안타",
    "삼진",
    "병살타",
    "도루",
    "결승타",
    "타점",
    "끝내기",
    "만루홈런",
    "역전타",
    "득점권",
)
#: 9회 경기는 통상 170분 이상 걸린다. 130분 이하는 조기 종료로 본다.
_SHORT_GAME_MINUTES = 130
#: 무승부가 아니면 경기가 반드시 치르는 이닝 수.
_REGULATION_INNINGS = 9


def _season_ids(season: int) -> Select:
    """Return every stored season ID for a year, postseason rounds included.

    A ``--season 2026`` build has to see the Korean Series. The filter used to
    keep only ``league_type_code == 0``, so the postseason rounds were never
    read: 2026's 14 postseason games held 32 chunks between them while the
    regular season held 140,000. The audits could not see the loss, because they
    compare the index against itself rather than against the calendar -- which
    is why the gap survived until someone counted the games by hand.

    """
    from src.models.season import KboSeason

    return select(KboSeason.season_id).where(
        KboSeason.season_year == season,
        KboSeason.league_type_code.in_(_INDEXED_SEASON_TYPE_CODES),
    )


def _game_season_codes(session: Session) -> dict[str, int]:
    """Return ``game_id -> league_type_code`` for every stored game.

    A chunk's ``league_type_code`` is what a search filters on to tell a Korean
    Series game from a regular-season one. Every game-level generator wrote the
    regular-season constant instead, so the field was a constant: a postseason
    chunk could not be told apart from a regular-season one, and
    ``WHERE league_type_code = 5`` returned nothing at all.

    Keyed on the game because most of these sources only know the game they came
    from, and one lookup here is cheaper than joining ``kbo_seasons`` into six
    separate queries.

    Returns:
        A mapping of game id to its season's league type code. A game missing
        from the map has no code, and callers must not substitute 0: "I do not
        know" and "this is the regular season" are different claims.

    """
    from src.models.game import Game
    from src.models.season import KboSeason

    rows = (
        session.query(Game.game_id, KboSeason.league_type_code)
        .join(KboSeason, Game.season_id == KboSeason.season_id)
        .all()
    )
    return {str(game_id): int(code) for game_id, code in rows}


def _season_year_from_id(season_id: int | None) -> int | None:
    """Return the calendar year represented by a canonical season ID."""
    if season_id is None:
        return None
    return season_id // _SEASON_ID_YEAR_MULTIPLIER if season_id >= _SEASON_ID_YEAR_THRESHOLD else season_id


def _iter_game_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Game 테이블에서 경기 결과 청크를 생성합니다."""
    season_codes = _game_season_codes(session)
    from src.models.game import Game
    from src.utils.game_status import COMPLETED_LIKE_GAME_STATUSES

    query = session.query(Game).filter(Game.game_status.in_(tuple(COMPLETED_LIKE_GAME_STATUSES)))
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))
    query = query.order_by(Game.game_date.desc())
    if limit:
        query = query.limit(limit)

    for game in query.yield_per(500):
        date_str = str(game.game_date) if game.game_date else "날짜불명"
        home = game.home_team or "?"
        away = game.away_team or "?"
        home_score = game.home_score if game.home_score is not None else "?"
        away_score = game.away_score if game.away_score is not None else "?"
        result_text = _game_result_text(game)
        stadium = game.stadium or "-"

        content = (
            f"{date_str} KBO 경기: {away} {away_score} - {home} {home_score} (구장: {stadium}, 결과: {result_text})"
        )
        yield {
            "source_table": "game",
            "source_row_id": game.game_id,
            "title": f"{date_str} {away} vs {home}",
            "content": content,
            "team_id": None,
            "player_id": None,
            "season_year": (
                game.game_date.year if game.game_date else _season_year_from_id(cast("int | None", game.season_id))
            ),
            "document_type": "game_result",
            "game_date": game.game_date,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game.game_id)),
            "meta": {
                "home_team": home,
                "away_team": away,
                "home_score": game.home_score,
                "away_score": game.away_score,
                # The column's own value, not the rendered phrase: a caller that
                # filters on this wants the name the source gave, and None where
                # it gave none.
                "winner": game.winning_team,
                "stadium": stadium,
            },
        }


def _decided_inning(by_inning: dict[int, dict[str, int]]) -> int | None:
    """Return the inning a game was decided in, or ``None`` when it ended tied.

    A game cannot end before the ninth, and the home team does not bat once it is
    already ahead in the top half. Both facts are needed: without the first, the
    earliest lead would end the game; without the second, a 3-2 game would look
    undecided only because the bottom of the ninth was never recorded.
    """
    away = home = 0
    for inning in range(1, max(by_inning, default=0) + 1):
        halves = by_inning.get(inning, {})
        away += halves.get("away", 0)
        if inning >= _REGULATION_INNINGS and home > away:
            return inning
        home += halves.get("home", 0)
        if inning >= _REGULATION_INNINGS and away != home:
            return inning
    return None


def _played_innings(
    by_inning: dict[int, dict[str, int]],
    *,
    domain_max: int,
    pbp_max: int,
    game_minutes: int | None,
    curtailed: bool,
) -> tuple[int, str]:
    """Return how many innings were played, with the evidence behind that number.

    ``game_inning_scores`` fills every game out to 12 innings in 2002~2019 and
    2024~2025 — 0-0 rows for innings nobody played — and stops at the real inning in
    2021~2023, so the table alone cannot say how far a game went. Believing it either
    way has already put false text in the index: ``20240630SSKT1`` was called after
    nine innings and its chunk read ``연장 3회``. Two things settle it instead. The
    score ends a game exactly when the game ends, which trims the filling; and a
    curtailment caption or a running time no full game fits in says play stopped early,
    which trims the innings nobody played at all.
    """
    if curtailed or (game_minutes is not None and game_minutes <= _SHORT_GAME_MINUTES):
        if pbp_max:
            return min(pbp_max, domain_max), "curtailed"
        # 조기 종료는 확실하지만 몇 회까지 치렀는지 기록이 없다. 득점이 확인된
        # 마지막 이닝까지만 적으면 적힌 모든 줄이 실제로 치른 이닝이 된다.
        return _last_scoring_inning(by_inning), "curtailed_unknown"
    decided = _decided_inning(by_inning)
    if decided:
        return decided, "decided"
    if pbp_max >= _REGULATION_INNINGS:
        return pbp_max, "pbp"
    return domain_max, "domain"


def _line_score_notes(innings: int, away_score: int | None, home_score: int | None, evidence: str) -> str:
    """Add only the notes the innings count and the score support.

    A tie is a fact of the score, not of ``game_status``: ``20210529NCLT1`` is stored
    ``COMPLETED`` at 10-10 and would otherwise read like a win.
    """
    notes: list[str] = []
    if innings > _REGULATION_INNINGS:
        notes.append(f"연장 {innings - _REGULATION_INNINGS}회")
    if away_score is not None and home_score is not None and away_score == home_score:
        notes.append("무승부")
    elif evidence == "curtailed_unknown":
        notes.append("조기 종료")
    elif innings < _REGULATION_INNINGS:
        notes.append(f"{innings}회 종료")
    return f" ({', '.join(notes)})" if notes else ""


def _iter_inning_score_chunks(
    session: Session,
    season: int | None,
    limit: int | None,
    *,
    team_name_map_fn: Callable[[Session], dict[str, str]] = _team_name_map,
) -> Iterator[dict[str, Any]]:
    """game_inning_scores에서 경기 라인스코어 청크를 생성합니다 (경기당 1청크)."""
    season_codes = _game_season_codes(session)
    from itertools import groupby

    from sqlalchemy import or_

    from src.models.game import Game, GameInningScore

    query = (
        session.query(GameInningScore, Game)
        .join(Game, GameInningScore.game_id == Game.game_id)
        .filter(or_(Game.game_status.is_(None), Game.game_status.notin_(("CANCELLED", "POSTPONED"))))
        .order_by(
            Game.game_date,
            Game.game_id,
            GameInningScore.inning,
            GameInningScore.team_side,
        )
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))

    pbp_maxima, curtailed_games = _pbp_inning_evidence(session)
    minutes_by_game = _game_minutes_by_id(session)
    team_names = team_name_map_fn(session)

    for count, (game_id, group) in enumerate(
        groupby(query.yield_per(5000), key=lambda row: row[0].game_id),
        start=1,
    ):
        if limit and count > limit:
            break
        by_inning: dict[int, dict[str, int]] = {}
        game = None
        for inning_row, game_row in group:
            game = game_row
            by_inning.setdefault(inning_row.inning, {})[inning_row.team_side] = inning_row.runs or 0
        if game is None or not by_inning:
            continue

        innings, evidence = _played_innings(
            by_inning,
            domain_max=max(by_inning),
            pbp_max=pbp_maxima.get(game_id, 0),
            game_minutes=minutes_by_game.get(game_id),
            curtailed=game_id in curtailed_games,
        )
        away = team_names.get(game.away_team or "", game.away_team or "?")
        home = team_names.get(game.home_team or "", game.home_team or "?")
        date_str = str(game.game_date) if game.game_date else "날짜불명"
        away_score = game.away_score if game.away_score is not None else "?"
        home_score = game.home_score if game.home_score is not None else "?"
        notes = _line_score_notes(innings, game.away_score, game.home_score, evidence)
        inning_runs = [
            (number, by_inning.get(number, {}).get("away", 0), by_inning.get(number, {}).get("home", 0))
            for number in range(1, innings + 1)
        ]
        content = "\n".join(
            [
                "경기 라인스코어",
                f"경기: {game_id}",
                f"경기일: {date_str}",
                f"{away} {away_score} - {home_score} {home}{notes}",
                "이닝별: " + ", ".join(f"{number}회 {a}-{h}" for number, a, h in inning_runs),
            ]
        )
        yield {
            "source_table": "game_inning_scores",
            "source_row_id": f"{game_id}_line",
            "title": f"[{date_str}] {away} vs {home} 라인스코어",
            "content": content,
            "team_id": game.home_team,
            "player_id": None,
            "season_year": (
                game.game_date.year if game.game_date else _season_year_from_id(cast("int | None", game.season_id))
            ),
            "document_type": "game_line_score",
            "game_date": game.game_date,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game_id)),
            "meta": {
                "kind": "game_line_score",
                "game_id": game_id,
                "innings_played": innings,
                "innings_evidence": evidence,
                "innings": [
                    {"inning": number, "away_runs": runs_away, "home_runs": runs_home}
                    for number, runs_away, runs_home in inning_runs
                ],
            },
        }


def _iter_lineup_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_lineups에서 경기 라인업 청크를 생성합니다 (게임+팀별 1청크)."""
    season_codes = _game_season_codes(session)
    from itertools import groupby

    from src.models.game import Game, GameLineup

    query = (
        session.query(GameLineup, Game)
        .join(Game, GameLineup.game_id == Game.game_id)
        .order_by(
            Game.game_date,
            GameLineup.game_id,
            GameLineup.team_side,
            GameLineup.batting_order,
            GameLineup.appearance_seq,
        )
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))

    for count, (key, group) in enumerate(
        groupby(query.yield_per(2000), key=lambda row: (row[0].game_id, row[0].team_side)),
        start=1,
    ):
        game_id, team_side = key
        lines: list[str] = []
        game_date = None
        season_id = None
        team_code = None
        for lineup, game in group:
            game_date = game.game_date
            season_id = game.season_id
            team_code = lineup.team_code or game.home_team if lineup.team_side == "home" else game.away_team
            pos = _real_text(lineup.standard_position) or _real_text(lineup.position) or ""
            # A missing batting order is a source-data gap, not a substitution. Rendering it as
            # "None번" and tagging it "[교체]" states two facts the row does not support: every
            # one of the 2,278 such rows (2,201 of them in 2001) carries neither a slot nor a
            # starter flag, so the index has never seen a real substitute through this branch.
            slot = f"{lineup.batting_order}번 " if lineup.batting_order is not None else ""
            substitute = " [교체]" if lineup.is_starter is False and lineup.batting_order is not None else ""
            lines.append(
                f"{slot}{lineup.player_name} ({pos}){substitute}" if pos else f"{slot}{lineup.player_name}{substitute}"
            )
        content = (
            f"경기일: {game_date}, 경기 ID: {game_id}, "
            f"{'홈' if team_side == 'home' else '원정'}팀 {team_code} 라인업: " + ", ".join(lines)
        )
        yield {
            "source_table": "game_lineups",
            "source_row_id": f"{game_id}_{team_side}",
            "title": f"[{game_date}] {team_code} 라인업 ({game_id})",
            "content": content,
            "team_id": team_code,
            "player_id": None,
            "season_year": game_date.year if game_date else _season_year_from_id(season_id),
            "document_type": "lineup",
            "game_date": str(game_date) if game_date else None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game_id)),
            "meta": {"game_id": game_id, "team_side": team_side, "team_code": team_code},
        }
        if limit and count >= limit:
            break


def _iter_rankings_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """stat_rankings에서 시즌별/지표별 상위 순위 청크를 생성합니다."""
    from itertools import groupby

    from src.models.rankings import StatRanking

    query = session.query(StatRanking)
    if season:
        query = query.filter(StatRanking.season == season)
    query = query.order_by(
        StatRanking.season.desc(),
        StatRanking.metric,
        StatRanking.rank.asc(),
        StatRanking.entity_label,
        StatRanking.entity_id,
        StatRanking.team_id,
    )
    if limit:
        query = query.limit(limit)

    for count, (r_season, metric, group) in enumerate(
        (
            (r_season, metric, tuple(rows))
            for (r_season, metric), rows in groupby(query.yield_per(1000), key=lambda r: (r.season, r.metric))
        ),
        start=1,
    ):
        top = [
            f"{row.rank}위 {row.entity_label}" + (f" ({row.team_id})" if row.team_id else "") + f" {row.value}"
            for row in group
            if row.rank <= _RANKING_TOP_N
        ]
        if not top:
            continue
        content = f"{r_season}시즌 KBO {metric} 순위: " + ", ".join(top)
        yield {
            "source_table": "stat_rankings",
            "source_row_id": f"{r_season}_{metric}",
            "title": f"{r_season}시즌 {metric} 순위",
            "content": content,
            "team_id": None,
            "player_id": None,
            "season_year": r_season,
            "document_type": "ranking",
            "game_date": None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": _REGULAR_SEASON_CODE,
            "meta": {"metric": metric, "season": r_season},
        }
        if limit and count >= limit:
            break


def _iter_team_chunks(session: Session, _season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """teams에서 구단 정보 청크를 생성합니다."""
    from src.models.team import Team

    query = session.query(Team)
    if limit:
        query = query.limit(limit)

    for team in query.yield_per(100):
        aliases = _clean_aliases(team.aliases)
        aliases_str = f" (별칭: {', '.join(aliases)})" if aliases else ""
        status_str = "" if team.is_active else " (해체/휴면 구단)"
        content = (
            f"구단: {team.team_name} ({team.team_short_name}){status_str} — "
            f"연고: {team.city}, 창단: {team.founded_year}년"
            + (f", 홈구장: {team.stadium_name}" if team.stadium_name else "")
            + aliases_str
        )
        yield {
            "source_table": "teams",
            "source_row_id": team.team_id,
            "title": f"구단 정보: {team.team_name}",
            "content": content,
            "team_id": team.team_id,
            "player_id": None,
            "season_year": None,
            "document_type": "team_info",
            "game_date": None,
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": None,
            "meta": {
                "team_id": team.team_id,
                "team_name": team.team_name,
                "city": team.city,
                "is_active": team.is_active,
            },
        }


def _iter_highlight_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_highlights에서 경기 명장면 청크를 생성합니다."""
    season_codes = _game_season_codes(session)
    from src.models.game import Game, GameHighlight

    query = (
        session.query(GameHighlight, Game)
        .join(Game, GameHighlight.game_id == Game.game_id)
        .order_by(Game.game_date.desc(), GameHighlight.wpa.desc())
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))
    if limit:
        query = query.limit(limit)

    for highlight, game in query.yield_per(200):
        tags_str = f" [태그: {', '.join(highlight.tags)}]" if highlight.tags else ""
        wpa_str = f" (WPA {highlight.wpa:+.3f})" if highlight.wpa is not None else ""
        content = (
            f"{game.game_date} {game.away_team} vs {game.home_team} "
            f"{highlight.inning}회{highlight.inning_half or ''} "
            f"{highlight.highlight_type}: {highlight.description}{tags_str}{wpa_str}"
        )
        yield {
            "source_table": "game_highlights",
            "source_row_id": stable_highlight_source_row_id(
                game.game_id,
                highlight.highlight_type,
                highlight.event_seq,
                highlight.description,
            ),
            "title": f"[{game.game_date}] {game.away_team} vs {game.home_team} 하이라이트",
            "content": content,
            "team_id": game.home_team,
            "player_id": None,
            "season_year": game.game_date.year if game.game_date else _season_year_from_id(game.season_id),
            "document_type": "highlight",
            "game_date": str(game.game_date),
            "published_at": None,
            "source_url": None,
            "language": _DEFAULT_LANGUAGE,
            "league_type_code": season_codes.get(str(game.game_id)),
            "meta": {
                "game_id": game.game_id,
                "highlight_type": highlight.highlight_type,
                "inning": highlight.inning,
                "tags": highlight.tags,
            },
        }


def _iter_pbp_chunks(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """game_play_by_play에서 주요 승부처 및 득점 이벤트 청크를 생성합니다."""
    season_codes = _game_season_codes(session)
    from src.models.game import Game, GamePlayByPlay

    query = (
        session.query(GamePlayByPlay, Game)
        .join(Game, GamePlayByPlay.game_id == Game.game_id)
        .filter(GamePlayByPlay.play_description.is_not(None))
    )
    if season:
        query = query.filter(Game.season_id.in_(_season_ids(season)))

    keywords = [
        "홈런",
        "적시타",
        "안타",
        "삼진",
        "병살타",
        "도루",
        "결승타",
        "타점",
        "끝내기",
        "만루홈런",
        "역전타",
        "득점권",
    ]
    count = 0
    for pbp, game in query.yield_per(500):
        desc = pbp.play_description or ""
        if not any(kw in desc for kw in keywords):
            continue

        content = (
            f"경기일: {game.game_date}, 경기: {game.away_team} vs {game.home_team}, "
            f"이닝: {pbp.inning}회{pbp.inning_half or ''}, "
            f"투수: {pbp.pitcher_name or '미상'}, 타자: {pbp.batter_name or '미상'}, "
            f"내용: {desc}"
        )
        yield {
            "source_table": "game_play_by_play",
            "source_row_id": stable_pbp_source_row_id(
                PbpSourceIdentity(
                    game_id=pbp.game_id,
                    source_row_index=pbp.source_row_index,
                    inning=pbp.inning,
                    inning_half=pbp.inning_half,
                    pitcher_name=pbp.pitcher_name,
                    batter_name=pbp.batter_name,
                    play_description=desc,
                    event_type=pbp.event_type,
                    result=pbp.result,
                    source_name=pbp.source_name,
                )
            ),
            "title": (
                f"[{game.game_date}] {game.away_team} vs {game.home_team} "
                f"{pbp.inning}회{pbp.inning_half or ''} {pbp.batter_name or ''}"
            ),
            "content": content,
            "team_id": game.home_team,
            "player_id": str(pbp.player_id) if pbp.player_id else None,
            "season_year": game.game_date.year if game.game_date else _season_year_from_id(game.season_id),
            "document_type": "game_play_by_play",
            "game_date": str(game.game_date),
            "published_at": None,
            "source_url": None,
            "language": "ko",
            "league_type_code": season_codes.get(str(game.game_id)),
            "meta": {
                "game_id": game.game_id,
                "inning": pbp.inning,
                "event_type": pbp.event_type,
            },
        }
        count += 1
        if limit and count >= limit:
            break


def _iter_pbp_chunks_keyset(session: Session, season: int | None, limit: int | None) -> Iterator[dict[str, Any]]:
    """Stream PBP rows with SQL keyword filtering and an integer keyset."""
    season_codes = _game_season_codes(session)
    from sqlalchemy import or_

    from src.models.game import Game, GamePlayByPlay

    last_id = 0
    emitted = 0
    keyword_filter = or_(*(GamePlayByPlay.play_description.contains(keyword) for keyword in _PBP_KEYWORDS))
    while True:
        query = (
            session.query(
                GamePlayByPlay.id,
                GamePlayByPlay.game_id,
                GamePlayByPlay.inning,
                GamePlayByPlay.inning_half,
                GamePlayByPlay.pitcher_name,
                GamePlayByPlay.batter_name,
                GamePlayByPlay.play_description,
                GamePlayByPlay.event_type,
                GamePlayByPlay.result,
                GamePlayByPlay.player_id,
                GamePlayByPlay.source_row_index,
                GamePlayByPlay.source_name,
                Game.game_date,
                Game.away_team,
                Game.home_team,
                Game.season_id,
            )
            .join(Game, GamePlayByPlay.game_id == Game.game_id)
            .filter(GamePlayByPlay.id > last_id, GamePlayByPlay.play_description.is_not(None), keyword_filter)
        )
        if season:
            query = query.filter(Game.season_id.in_(_season_ids(season)))
        rows = query.order_by(GamePlayByPlay.id.asc()).limit(_PBP_SCAN_BATCH_SIZE).all()
        if not rows:
            return
        for row in rows:
            (
                pbp_id,
                game_id,
                inning,
                inning_half,
                pitcher_name,
                batter_name,
                desc,
                event_type,
                result,
                player_id,
                source_row_index,
                source_name,
                game_date,
                away_team,
                home_team,
                season_id,
            ) = row
            last_id = int(pbp_id)
            content = (
                f"경기일: {game_date}, 경기: {away_team} vs {home_team}, "
                f"이닝: {inning}회{inning_half or ''}, "
                f"투수: {pitcher_name or '미상'}, 타자: {batter_name or '미상'}, 내용: {desc}"
            )
            yield {
                "source_table": "game_play_by_play",
                "source_row_id": stable_pbp_source_row_id(
                    PbpSourceIdentity(
                        game_id=game_id,
                        source_row_index=source_row_index,
                        inning=inning,
                        inning_half=inning_half,
                        pitcher_name=pitcher_name,
                        batter_name=batter_name,
                        play_description=desc,
                        event_type=event_type,
                        result=result,
                        source_name=source_name,
                    )
                ),
                "title": f"[{game_date}] {away_team} vs {home_team} {inning}회{inning_half or ''} {batter_name or ''}",
                "content": content,
                "team_id": home_team,
                "player_id": str(player_id) if player_id else None,
                "season_year": game_date.year if game_date else _season_year_from_id(season_id),
                "document_type": "game_play_by_play",
                "game_date": str(game_date),
                "published_at": None,
                "source_url": None,
                "language": _DEFAULT_LANGUAGE,
                "league_type_code": season_codes.get(str(game_id)),
                "meta": {"game_id": game_id, "inning": inning, "event_type": event_type},
            }
            emitted += 1
            if limit and emitted >= limit:
                return
