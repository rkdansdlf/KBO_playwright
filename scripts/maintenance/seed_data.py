import logging

logger = logging.getLogger(__name__)

import csv
import sys
from datetime import date, datetime
from pathlib import Path

# Ensure project root is on sys.path when run as a script
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from sqlalchemy import and_, or_, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from src.db.engine import Engine, SessionLocal
from src.models.season import KboSeason
from src.models.stadium_food import StadiumFood
from src.models.team import Team
from src.utils.type_helpers import safe_int_or_none

from typing import Any

DEFAULT_TEAMS: list[dict[str, Any]] = [
    {
        "team_id": "SS",
        "team_name": "삼성 라이온즈",
        "team_short_name": "삼성",
        "city": "대구",
        "founded_year": 1982,
        "stadium_name": "대구 삼성 라이온즈 파크",
    },
    {
        "team_id": "LT",
        "team_name": "롯데 자이언츠",
        "team_short_name": "롯데",
        "city": "부산",
        "founded_year": 1982,
        "stadium_name": "부산 사직 야구장",
    },
    {
        "team_id": "MBC",
        "team_name": "MBC 청룡",
        "team_short_name": "MBC",
        "city": "서울",
        "founded_year": 1982,
        "stadium_name": "잠실야구장",
    },
    {
        "team_id": "LG",
        "team_name": "LG 트윈스",
        "team_short_name": "LG",
        "city": "서울",
        "founded_year": 1990,
        "stadium_name": "잠실야구장",
    },
    {
        "team_id": "OB",
        "team_name": "OB 베어스",
        "team_short_name": "OB",
        "city": "서울",
        "founded_year": 1982,
        "stadium_name": "잠실야구장",
    },
    {
        "team_id": "DO",
        "team_name": "두산 베어스",
        "team_short_name": "두산",
        "city": "서울",
        "founded_year": 1996,
        "stadium_name": "잠실야구장",
    },
    {
        "team_id": "DB",
        "team_name": "두산 베어스",
        "team_short_name": "두산",
        "city": "서울",
        "founded_year": 2015,
        "stadium_name": "잠실야구장",
    },
    {
        "team_id": "HT",
        "team_name": "해태 타이거즈",
        "team_short_name": "해태",
        "city": "광주",
        "founded_year": 1982,
        "stadium_name": "광주 무등경기장 야구장",
    },
    {
        "team_id": "KIA",
        "team_name": "KIA 타이거즈",
        "team_short_name": "KIA",
        "city": "광주",
        "founded_year": 2001,
        "stadium_name": "광주-기아 챔피언스 필드",
    },
    {
        "team_id": "SM",
        "team_name": "삼미 슈퍼스타즈",
        "team_short_name": "삼미",
        "city": "인천",
        "founded_year": 1982,
        "stadium_name": "인천공설운동장 야구장",
    },
    {
        "team_id": "CB",
        "team_name": "청보 핀토스",
        "team_short_name": "청보",
        "city": "인천",
        "founded_year": 1985,
        "stadium_name": "인천공설운동장 야구장",
    },
    {
        "team_id": "TP",
        "team_name": "태평양 돌핀스",
        "team_short_name": "태평양",
        "city": "인천",
        "founded_year": 1988,
        "stadium_name": "인천공설운동장 야구장",
    },
    {
        "team_id": "HU",
        "team_name": "현대 유니콘스",
        "team_short_name": "현대",
        "city": "수원",
        "founded_year": 1996,
        "stadium_name": "수원야구장",
    },
    {
        "team_id": "WO",
        "team_name": "우리 히어로즈",
        "team_short_name": "우리",
        "city": "서울",
        "founded_year": 2008,
        "stadium_name": "목동야구장",
    },
    {
        "team_id": "NX",
        "team_name": "넥센 히어로즈",
        "team_short_name": "넥센",
        "city": "서울",
        "founded_year": 2010,
        "stadium_name": "고척스카이돔",
    },
    {
        "team_id": "KI",
        "team_name": "키움 히어로즈",
        "team_short_name": "키움",
        "city": "서울",
        "founded_year": 2019,
        "stadium_name": "고척스카이돔",
    },
    {
        "team_id": "KH",
        "team_name": "키움 히어로즈",
        "team_short_name": "키움",
        "city": "서울",
        "founded_year": 2024,
        "stadium_name": "고척스카이돔",
    },
    {
        "team_id": "BE",
        "team_name": "빙그레 이글스",
        "team_short_name": "빙그레",
        "city": "대전",
        "founded_year": 1986,
        "stadium_name": "대전한밭야구장",
    },
    {
        "team_id": "HH",
        "team_name": "한화 이글스",
        "team_short_name": "한화",
        "city": "대전",
        "founded_year": 1993,
        "stadium_name": "대전 한화생명 이글스 파크",
    },
    {
        "team_id": "SL",
        "team_name": "쌍방울 레이더스",
        "team_short_name": "쌍방울",
        "city": "전주",
        "founded_year": 1990,
        "stadium_name": "전주야구장",
    },
    {
        "team_id": "SK",
        "team_name": "SK 와이번스",
        "team_short_name": "SK",
        "city": "인천",
        "founded_year": 2000,
        "stadium_name": "인천문학야구장",
    },
    {
        "team_id": "SSG",
        "team_name": "SSG 랜더스",
        "team_short_name": "SSG",
        "city": "인천",
        "founded_year": 2021,
        "stadium_name": "인천SSG랜더스필드",
    },
    {
        "team_id": "NC",
        "team_name": "NC 다이노스",
        "team_short_name": "NC",
        "city": "창원",
        "founded_year": 2011,
        "stadium_name": "창원NC파크",
    },
    {
        "team_id": "KT",
        "team_name": "kt wiz",
        "team_short_name": "kt",
        "city": "수원",
        "founded_year": 2013,
        "stadium_name": "수원 kt wiz 파크",
    },
    {
        "team_id": "EA",
        "team_name": "나눔 올스타",
        "team_short_name": "나눔",
        "city": "KBO",
        "founded_year": 1982,
        "stadium_name": "-",
    },
    {
        "team_id": "WE",
        "team_name": "드림 올스타",
        "team_short_name": "드림",
        "city": "KBO",
        "founded_year": 1982,
        "stadium_name": "-",
    },
    # National Teams
    {
        "team_id": "KR",
        "team_name": "대한민국",
        "team_short_name": "한국",
        "city": "Seoul",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "JP",
        "team_name": "Japan",
        "team_short_name": "일본",
        "city": "Tokyo",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "TW",
        "team_name": "Taiwan",
        "team_short_name": "대만",
        "city": "Taipei",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "CU",
        "team_name": "Cuba",
        "team_short_name": "쿠바",
        "city": "Havana",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "AU",
        "team_name": "Australia",
        "team_short_name": "호주",
        "city": "Canberra",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "DOM",
        "team_name": "Dominican Rep.",
        "team_short_name": "도미니카",
        "city": "Santo Domingo",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "PA",
        "team_name": "Panama",
        "team_short_name": "파나마",
        "city": "Panama City",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "NL",
        "team_name": "Netherlands",
        "team_short_name": "네덜란드",
        "city": "Amsterdam",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "US",
        "team_name": "USA",
        "team_short_name": "미국",
        "city": "Washington, D.C.",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "VE",
        "team_name": "Venezuela",
        "team_short_name": "베네수엘라",
        "city": "Caracas",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "MX",
        "team_name": "Mexico",
        "team_short_name": "멕시코",
        "city": "Mexico City",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "PR",
        "team_name": "Puerto Rico",
        "team_short_name": "푸에르토리코",
        "city": "San Juan",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "CN",
        "team_name": "China",
        "team_short_name": "중국",
        "city": "Beijing",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "CA",
        "team_name": "Canada",
        "team_short_name": "캐나다",
        "city": "Ottawa",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "IT",
        "team_name": "Italy",
        "team_short_name": "이탈리아",
        "city": "Rome",
        "founded_year": None,
        "stadium_name": None,
    },
    {
        "team_id": "CZ",
        "team_name": "Czechia",
        "team_short_name": "체코",
        "city": "Prague",
        "founded_year": None,
        "stadium_name": None,
    },
]


def get_project_root() -> Path:
    """Get the project root directory (2 levels up from scripts/maintenance/)."""
    return Path(__file__).resolve().parent.parent.parent


def to_date_or_none(value: str, fmt: str = "%Y-%m-%d") -> date | None:
    """Convert a string to a date object, returning None if conversion fails."""
    if not value:
        return None
    try:
        return datetime.strptime(value, fmt).date()
    except ValueError, TypeError:
        return None


INVALID_TOKENS = {"team_id", "team_name", "team_short_name", "city", "founded_year", "stadium_name"}


def _is_valid_team_row(row: dict) -> bool:
    team_id = (row.get("team_id") or "").strip()
    team_name = (row.get("team_name") or "").strip()
    if not team_id or not team_name:
        return False
    lowered = team_id.lower()
    lowered_name = team_name.lower()
    return not (
        lowered in INVALID_TOKENS or "varchar" in lowered or lowered_name in INVALID_TOKENS or "varchar" in lowered_name
    )


def _seed_default_teams(session: Session):
    logger.info("   ℹ️  Falling back to built-in team seed list.")
    for team_data in DEFAULT_TEAMS:
        session.merge(Team(**team_data))
    session.commit()
    logger.info(f"✅ Upserted {len(DEFAULT_TEAMS)} default teams.")


def seed_teams(session: Session, csv_path: str | Path):
    """Seed the teams table from a CSV file."""
    logger.info(f"\n🌱 Seeding teams from {csv_path}...")
    teams_to_upsert = []
    csv_path = Path(csv_path)

    if csv_path.exists():
        with csv_path.open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if not _is_valid_team_row(row):
                    continue
                team = Team(
                    team_id=row["team_id"].strip(),
                    team_name=row["team_name"].strip(),
                    team_short_name=row["team_short_name"].strip(),
                    city=row["city"].strip(),
                    founded_year=safe_int_or_none(row.get("founded_year")),
                    stadium_name=(row.get("stadium_name") or "").strip() or None,
                )
                session.merge(team)
                teams_to_upsert.append(team)

    if teams_to_upsert:
        session.commit()
        logger.info(f"✅ Upserted {len(teams_to_upsert)} teams from CSV.")
    else:
        logger.warning("⚠️  No valid teams in CSV; using default seed data.")
        _seed_default_teams(session)


LEAGUE_TYPES = [
    (0, "정규시즌"),
    (1, "시범경기"),
    (2, "와일드카드"),
    (3, "준플레이오프"),
    (4, "플레이오프"),
    (5, "한국시리즈"),
]


def _season_insert_sql(dialect_name: str) -> str | None:
    """Return the dialect's idempotent kbo_seasons insert, or None when it has none.

    Every variant ignores *any* conflict, not just a primary-key one: after the
    2026-12-17 dedupe the identity that can clash is the natural key
    ``(season_year, league_type_code)``, and targeting only ``season_id`` would
    abort the seed on exactly the duplicate the dedupe removed.
    """
    if dialect_name == "postgresql":
        return (
            "INSERT INTO kbo_seasons "
            "(season_id, season_year, league_type_code, league_type_name, created_at, updated_at) "
            "VALUES (:sid, :year, :code, :name, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) "
            "ON CONFLICT DO NOTHING"
        )
    if dialect_name in {"mysql", "mariadb"}:
        return (
            "INSERT IGNORE INTO kbo_seasons "
            "(season_id, season_year, league_type_code, league_type_name, created_at, updated_at) "
            "VALUES (:sid, :year, :code, :name, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        )
    if dialect_name == "sqlite":
        return (
            "INSERT OR IGNORE INTO kbo_seasons "
            "(season_id, season_year, league_type_code, league_type_name, created_at, updated_at) "
            "VALUES (:sid, :year, :code, :name, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        )
    return None


def _seed_default_seasons(session: Session):
    """Programmatically seed KBO season entries (1982-2030) idempotently."""
    insert_sql = _season_insert_sql(session.get_bind().dialect.name)

    count = 0
    for year in range(1982, 2031):
        for code, name in LEAGUE_TYPES:
            sid = year * 100 + code
            values = {"sid": sid, "year": year, "code": code, "name": name}
            if insert_sql is not None:
                session.execute(text(insert_sql), values)
            elif _season_row_exists(session, year, code, sid) is None:
                session.add(
                    KboSeason(
                        season_id=sid,
                        season_year=year,
                        league_type_code=code,
                        league_type_name=name,
                    ),
                )
            count += 1
    session.commit()
    logger.info(f"   ✅ Upserted {count} default season entries.")


def _season_row_exists(session: Session, year: int, code: int, sid: int) -> int | None:
    """Return the id of the row already holding the season (natural key or planned id)."""
    return (
        session.execute(
            select(KboSeason.season_id)
            .where(
                or_(
                    and_(KboSeason.season_year == year, KboSeason.league_type_code == code),
                    KboSeason.season_id == sid,
                ),
            )
            .order_by(KboSeason.season_id),
        )
        .scalars()
        .first()
    )


def seed_kbo_seasons(session: Session, csv_path: str | Path):
    """Seed the kbo_seasons table from a CSV file, with programmatic fallback."""
    logger.info(f"\n🌱 Seeding KBO seasons from {csv_path}...")
    csv_path = Path(csv_path)
    seasons_to_add = []

    if csv_path.exists():
        with csv_path.open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                season_id = safe_int_or_none(row.get("season_id") or row.get("필드명"))
                if not season_id:
                    continue

                exists = session.query(KboSeason).filter_by(season_id=season_id).first()
                if exists:
                    continue

                season_year = safe_int_or_none(row.get("season_year") or row.get("시즌 연도"))
                league_type_code = safe_int_or_none(row.get("league_type_code") or row.get("시즌 종류 코드"))
                if season_year is not None and league_type_code is not None:
                    # The natural key is the identity; merging by id alone would
                    # violate uq_kbo_seasons_year_code at commit.
                    natural = (
                        session.query(KboSeason)
                        .filter_by(season_year=season_year, league_type_code=league_type_code)
                        .first()
                    )
                    if natural is not None:
                        logger.info(
                            f"   ⏭️  season ({season_year}, {league_type_code}) already exists as "
                            f"{natural.season_id}; skipping CSV row {season_id}.",
                        )
                        continue

                season = KboSeason(
                    season_id=season_id,
                    season_year=season_year,
                    league_type_code=league_type_code,
                    league_type_name=row.get("league_type_name") or row.get("시즌 종류 이름"),
                    start_date=to_date_or_none(str(row.get("start_date") or row.get("시즌 시작일") or "")),
                    end_date=to_date_or_none(str(row.get("end_date") or row.get("시즌 종료일") or "")),
                )
                seasons_to_add.append(season)
    else:
        logger.warning(f"⚠️  Seasons CSV not found: {csv_path}. Generating defaults...")
        _seed_default_seasons(session)
        return

    if seasons_to_add:
        for s in seasons_to_add:
            session.merge(s)
        session.commit()
        logger.info(f"✅ Upserted {len(seasons_to_add)} seasons.")
    else:
        logger.info("✅ No new seasons to add.")


def seed_stadium_foods(session: Session, csv_path: str | Path):
    """Seed the stadium_foods table from a CSV file."""
    logger.info(f"\n🌱 Seeding stadium foods from {csv_path}...")
    csv_path = Path(csv_path)
    foods_to_upsert = []

    if csv_path.exists():
        with csv_path.open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                stadium_name = (row.get("stadium_name") or "").strip()
                restaurant_name = (row.get("restaurant_name") or "").strip()
                menu_item = (row.get("menu_item") or "").strip()
                if not stadium_name or not restaurant_name or not menu_item:
                    continue

                # Lookup existing record to avoid duplicate INSERT causing UNIQUE constraint error
                existing = (
                    session.query(StadiumFood)
                    .filter_by(stadium_name=stadium_name, restaurant_name=restaurant_name, menu_item=menu_item)
                    .first()
                )

                is_famous_val = row.get("is_famous", "False").strip().lower() in ("true", "1", "yes")
                location_val = (row.get("location") or "").strip() or None
                description_val = (row.get("description") or "").strip() or None
                rec_by_val = (row.get("recommended_by") or "").strip() or None

                if existing:
                    existing.location = location_val
                    existing.description = description_val
                    existing.is_famous = is_famous_val
                    existing.recommended_by = rec_by_val
                    existing.updated_at = datetime.now()
                    foods_to_upsert.append(existing)
                else:
                    food = StadiumFood(
                        stadium_name=stadium_name,
                        restaurant_name=restaurant_name,
                        menu_item=menu_item,
                        location=location_val,
                        description=description_val,
                        is_famous=is_famous_val,
                        recommended_by=rec_by_val,
                    )
                    session.add(food)
                    foods_to_upsert.append(food)

    if foods_to_upsert:
        session.commit()
        logger.info(f"✅ Upserted {len(foods_to_upsert)} stadium foods from CSV.")
    else:
        logger.warning("⚠️ No valid stadium foods found in CSV.")


def drop_raw_table(engine, table_name: str):
    """Drop a table if it exists."""
    logger.info(f"\n🗑️ Attempting to drop raw table: {table_name}...")
    try:
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS {table_name}"))
            logger.info(f"✅ Table {table_name} dropped successfully (if it existed).")
    except SQLAlchemyError:
        logger.exception(f"⚠️ Could not drop table {table_name}. It might not exist.")


if __name__ == "__main__":
    logger.info("--- Starting Database Seeding ---")
    project_root = get_project_root()

    # Define paths to CSV files
    teams_csv = project_root / "Docs" / "schema" / "teams (구단 정보).csv"
    seasons_csv = project_root / "Docs" / "schema" / "KBO_시즌별 메타 테이블 제약조건.csv"

    # Create a new session
    db_session = SessionLocal()

    try:
        # Seed data
        seed_teams(db_session, teams_csv)
        seed_kbo_seasons(db_session, seasons_csv)

        stadium_foods_csv = project_root / "data" / "stadium_foods.csv"
        seed_stadium_foods(db_session, stadium_foods_csv)

        # Drop the old raw table
        drop_raw_table(Engine, "kbo_season_pitching_raw")
        # Also drop batting raw table if it exists
        drop_raw_table(Engine, "kbo_season_batting_raw")

    except SQLAlchemyError, RuntimeError, ValueError, TypeError, OSError:
        logger.exception("\n❌ An error occurred during seeding")
        db_session.rollback()
        raise
    finally:
        db_session.close()
        logger.info("\n--- Database Seeding Complete ---")
