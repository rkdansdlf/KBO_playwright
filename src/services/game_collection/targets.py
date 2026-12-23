"""Target loading, dead-letter filtering, and existing-dataset inspection helpers."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from sqlalchemy import and_, exists, or_, select

from src.constants import FINAL_PBP_MARKER
from src.models.crawl_dead_letter import SETTLED_DLQ_STATUSES, CrawlDeadLetter, DlqStatus
from src.models.game import Game, GameBattingStat, GameEvent, GamePitchingStat, GamePlayByPlay
from src.services.game_collection.models import (
    DETAIL_IMPOSSIBLE_STATUSES,
    ROW_FIELD_COUNT,
    ExistingGameData,
    GameCollectionTarget,
    build_game_id_range,
    format_game_date,
    get_value,
)
from src.services.game_detail_runs import GAME_DETAIL_CRAWLER_NAME, GAME_DETAIL_TARGET_TYPE

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from sqlalchemy.orm import Session
    from sqlalchemy.sql.elements import ColumnElement
    from sqlalchemy.sql.expression import Exists


#: Days an ``exhausted`` letter keeps a game out of collection (``0`` = forever).
#: Five failed attempts are evidence about those attempts, not a verdict on the
#: source: a record that was unpublished in October can exist in December.
DEFAULT_DLQ_RECHECK_DAYS = 30


def dlq_recheck_days() -> int:
    """Return the settled-letter re-check interval in days (``0`` disables it)."""
    raw = os.getenv("DLQ_RECHECK_DAYS")
    if raw is None:
        return DEFAULT_DLQ_RECHECK_DAYS
    try:
        return max(0, int(raw))
    except ValueError:
        return DEFAULT_DLQ_RECHECK_DAYS


def settled_recheck_cutoff(now: datetime | None = None) -> datetime | None:
    """Return the cutoff before which an exhausted letter stops excluding.

    ``None`` means no cutoff: the letter excludes forever
    (``DLQ_RECHECK_DAYS=0``). ``crawl_dead_letters.updated_at`` is naive UTC --
    ``func.now()`` written into a timestamp-without-timezone column under a UTC
    session -- so the cutoff is naive UTC too (the schema-wide convention).
    """
    days = dlq_recheck_days()
    if days <= 0:
        return None
    reference = now or datetime.now(UTC).replace(tzinfo=None)
    return reference - timedelta(days=days)


def _settled_conditions() -> list[ColumnElement[bool]]:
    """Return the predicates for a settled letter that still excludes a game.

    ``exhausted`` is re-checked after the interval; ``ignored`` is not. The
    first is the system's own conclusion after five attempts, and a machine
    rule may revisit the machine's conclusion. The second is an operator's
    explicit decision that the work is not worth doing -- bringing it back on
    a timer would silently overrule the person who made it.
    """
    cutoff = settled_recheck_cutoff()
    if cutoff is None:
        return [CrawlDeadLetter.status.in_(SETTLED_DLQ_STATUSES)]
    return [
        or_(
            and_(
                CrawlDeadLetter.status == DlqStatus.EXHAUSTED.value,
                CrawlDeadLetter.updated_at >= cutoff,
            ),
            CrawlDeadLetter.status == DlqStatus.IGNORED.value,
        ),
    ]


def settled_dead_letter_exists() -> Exists:
    """Return correlated ``EXISTS`` matching a settled ``game_detail`` dead letter."""
    return exists().where(
        CrawlDeadLetter.target_type == GAME_DETAIL_TARGET_TYPE,
        CrawlDeadLetter.crawler == GAME_DETAIL_CRAWLER_NAME,
        or_(
            CrawlDeadLetter.game_id == Game.game_id,
            CrawlDeadLetter.target_id == Game.game_id,
        ),
        *_settled_conditions(),
    )


def settled_game_ids(session: Session, game_ids: Iterable[str]) -> set[str]:
    """Return the subset of ``game_ids`` whose ``game_detail`` dead letter is settled."""
    wanted = {gid for gid in game_ids if gid}
    if not wanted:
        return set()
    rows = session.execute(
        select(CrawlDeadLetter.game_id, CrawlDeadLetter.target_id)
        .where(
            CrawlDeadLetter.target_type == GAME_DETAIL_TARGET_TYPE,
            CrawlDeadLetter.crawler == GAME_DETAIL_CRAWLER_NAME,
            *_settled_conditions(),
            or_(
                CrawlDeadLetter.game_id.in_(list(wanted)),
                CrawlDeadLetter.target_id.in_(list(wanted)),
            ),
        )
        .distinct(),
    ).all()
    return {gid for row in rows for gid in row if gid in wanted}


def relay_finished_game_ids(session: Session, game_ids: Iterable[str]) -> set[str]:
    """Return the subset of ``game_ids`` whose play-by-play reached the closing marker."""
    wanted = {gid for gid in game_ids if gid}
    if not wanted:
        return set()
    rows = session.execute(
        select(GamePlayByPlay.game_id)
        .where(
            GamePlayByPlay.game_id.in_(list(wanted)),
            GamePlayByPlay.play_description.like(f"%{FINAL_PBP_MARKER}%"),
        )
        .distinct(),
    ).all()
    return {row[0] for row in rows if row[0] in wanted}


def settled_unless_relay_finished(session: Session, game_ids: Iterable[str]) -> set[str]:
    """Return game IDs with a settled detail dead letter and no finished relay."""
    settled = settled_game_ids(session, game_ids)
    if not settled:
        return set()
    return settled - relay_finished_game_ids(session, settled)


def ids_with_rows(session: Session, model: type[Any], game_ids: list[str]) -> set[str]:
    """Return distinct game IDs that already have at least one row in ``model``."""
    return {row[0] for row in session.query(model.game_id).filter(model.game_id.in_(game_ids)).distinct().all()}


def ids_with_complete_sides(session: Session, model: type[Any], game_ids: list[str]) -> set[str]:
    """Return game IDs carrying both away and home rows in ``model``."""
    rows = (
        session.query(model.game_id, model.team_side)
        .filter(model.game_id.in_(game_ids), model.team_side.in_(("away", "home")))
        .distinct()
        .all()
    )
    sides_by_game: dict[str, set[str]] = {}
    for row in rows:
        if len(row) < ROW_FIELD_COUNT:
            continue
        sides_by_game.setdefault(str(row[0]), set()).add(str(row[1]))
    return {game_id for game_id, sides in sides_by_game.items() if sides == {"away", "home"}}


def load_game_targets_from_db(
    year: int,
    month: int | None,
    *,
    session_factory: Callable[[], Any],
    normalizer: Callable[[str], str],
) -> list[GameCollectionTarget]:
    """Query collectible game targets for a year/month, honoring relay overrides and settled DLQs."""
    start_id, end_id = build_game_id_range(year, month)
    finished_relay = exists().where(
        GamePlayByPlay.game_id == Game.game_id,
        GamePlayByPlay.play_description.like(f"%{FINAL_PBP_MARKER}%"),
    )
    settled_dead_letter = settled_dead_letter_exists()

    with session_factory() as session:
        rows = (
            session.query(Game.game_id, Game.game_date)
            .filter(
                Game.game_id >= start_id,
                Game.game_id < end_id,
                or_(
                    Game.game_status.is_(None),
                    Game.game_status.notin_(DETAIL_IMPOSSIBLE_STATUSES),
                    finished_relay,
                ),
                or_(~settled_dead_letter, finished_relay),
            )
            .order_by(Game.game_id.asc())
            .all()
        )
    return [
        GameCollectionTarget(
            game_id=normalizer(game_id),
            game_date=format_game_date(game_date, fallback_game_id=game_id),
        )
        for game_id, game_date in rows
    ]


def load_game_targets_by_ids(
    game_ids: list[str],
    *,
    session_factory: Callable[[], Any],
    normalizer: Callable[[str], str],
) -> list[GameCollectionTarget]:
    """Load :class:`GameCollectionTarget` rows for an explicit list of game IDs."""
    with session_factory() as session:
        rows = (
            session.query(Game.game_id, Game.game_date)
            .filter(Game.game_id.in_(game_ids))
            .order_by(Game.game_id.asc())
            .all()
        )
    return [
        GameCollectionTarget(
            game_id=normalizer(game_id),
            game_date=format_game_date(game_date, fallback_game_id=game_id),
        )
        for game_id, game_date in rows
    ]


def normalize_game_targets(
    games: Iterable[Any],
    *,
    normalizer: Callable[[str], str],
) -> list[GameCollectionTarget]:
    """Deduplicate and normalize an iterable of game dicts or ORM rows."""
    targets: list[GameCollectionTarget] = []
    seen: set[str] = set()
    for game in games:
        game_id = get_value(game, "game_id")
        if not game_id:
            continue
        normalized_id = normalizer(str(game_id))
        if not normalized_id or normalized_id in seen:
            continue
        game_date = format_game_date(get_value(game, "game_date"), fallback_game_id=normalized_id)
        targets.append(GameCollectionTarget(game_id=normalized_id, game_date=game_date))
        seen.add(normalized_id)
    return targets


def inspect_existing_game_data(
    targets: Iterable[GameCollectionTarget],
    *,
    session_factory: Callable[[], Any],
) -> dict[str, ExistingGameData]:
    """Check which targets already have complete detail stats and/or relay rows."""
    target_list = list(targets)
    game_ids = [target.game_id for target in target_list]
    if not game_ids:
        return {}

    with session_factory() as session:
        batting_ids = ids_with_complete_sides(session, GameBattingStat, game_ids)
        pitching_ids = ids_with_complete_sides(session, GamePitchingStat, game_ids)
        event_ids = ids_with_rows(session, GameEvent, game_ids)
        pbp_ids = ids_with_rows(session, GamePlayByPlay, game_ids)

    relay_ids = event_ids | pbp_ids
    return {
        game_id: ExistingGameData(
            has_detail=game_id in batting_ids and game_id in pitching_ids,
            has_relay=game_id in relay_ids,
        )
        for game_id in game_ids
    }
