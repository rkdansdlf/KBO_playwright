"""KBO 순위 자동 연산 엔진 (Standings Calculator) CLI.

순위 연산 자체는 :mod:`src.services.standings_calculator` 가 소유한다. 이 모듈은
DB 세션과 인자를 묶는 CLI 진입점이며, 기존 호출부 호환을 위해 계산기 심볼을
그대로 재수출한다.

"""

from __future__ import annotations

import argparse
import logging
from datetime import date, datetime

from src.constants import KST
from src.db.engine import SessionLocal
from src.models.season import KboSeason
from src.models.standings import TeamStandingsDaily
from src.services.standings_calculator import (
    STANDINGS_CALC_EXCEPTIONS,
    TOP_STANDINGS_RANK_LIMIT,
    GameResultData,
    StandingsCalculator,
    TeamState,
    _apply_game_to_standings,
    _build_daily_snapshots,
    _build_snapshot,
    _group_games_by_date,
    _standings_team_code,
    _team_state_for,
    _weekly_win_pcts,
    calculate_games_behind,
    iso_week_number,
)

logger = logging.getLogger(__name__)

#: Compatibility surface: callers and tests import the calculator's helpers
#: from this module (and from the ``src.cli.calculate_standings`` shim), so the
#: names stay importable here even though the implementation moved.
__all__ = [
    "STANDINGS_CALC_EXCEPTIONS",
    "TOP_STANDINGS_RANK_LIMIT",
    "GameResultData",
    "StandingsCalculator",
    "TeamStandingsDaily",
    "TeamState",
    "_apply_game_to_standings",
    "_build_daily_snapshots",
    "_build_snapshot",
    "_group_games_by_date",
    "_standings_team_code",
    "_team_state_for",
    "_weekly_win_pcts",
    "calculate_games_behind",
    "iso_week_number",
    "main",
]


def main(argv: list[str] | None = None) -> int:
    """Run the main entry point for this CLI command."""
    parser = argparse.ArgumentParser(description="KBO Standings Calculator")
    parser.add_argument("--year", type=int, default=datetime.now(KST).year, help="대상 년도")
    parser.add_argument("--all", action="store_true", help="전체 년도 재계산")
    parser.add_argument("--report", action="store_true", help="순위 리포트 출력")
    parser.add_argument("--trend", type=str, nargs="?", const="__all__", help="승률추이 (팀코드 지정 또는 전체)")
    parser.add_argument("--date", type=str, help="리포트 기준일 (YYYY-MM-DD)")

    args = parser.parse_args(argv)

    session = SessionLocal()
    try:
        calc = StandingsCalculator(session)

        if args.report:
            target_date = date.fromisoformat(args.date) if args.date else None
            calc.print_report(args.year, target_date)
        elif args.trend:
            team_code = None if args.trend == "__all__" else args.trend
            calc.print_trend(args.year, team_code)
        elif args.all:
            years = [y[0] for y in session.query(KboSeason.season_year).distinct().all()]
            for y in sorted(years):
                calc.calculate_year(y)
        else:
            calc.calculate_year(args.year)

    except STANDINGS_CALC_EXCEPTIONS:
        logger.exception("오류 발생")
        session.rollback()
        return 1
    finally:
        session.close()

    return 0


if __name__ == "__main__":
    main()
