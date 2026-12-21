"""Contract tests for validated SQL identifier interpolation."""

from __future__ import annotations

import pytest

from src.db.sql_identifier import (
    UnsafeIdentifierError,
    is_plain_identifier,
    quote_identifier,
    quote_identifiers,
    validate_identifier,
)


@pytest.mark.parametrize("name", ["game", "_tmp", "player_season_batting", "Game2", "a_1_B"])
def test_plain_identifiers_are_accepted(name: str) -> None:
    assert is_plain_identifier(name) is True
    assert validate_identifier(name) == name
    assert quote_identifier(name) == f'"{name}"'


@pytest.mark.parametrize(
    "name",
    [
        "",
        "1game",
        "game; DROP TABLE game",
        'game"name',
        "game name",
        "game-name",
        "game.name",
        "game\n",
        "게임",
        None,
        42,
    ],
)
def test_unsafe_identifiers_are_rejected(name: object) -> None:
    assert is_plain_identifier(name) is False
    with pytest.raises(UnsafeIdentifierError):
        validate_identifier(name)  # type: ignore[arg-type]


def test_quote_identifiers_quotes_every_column() -> None:
    assert quote_identifiers(["id", "name"]) == '"id", "name"'
    assert quote_identifiers([]) == ""


def test_quote_identifiers_rejects_injection_in_any_column() -> None:
    with pytest.raises(UnsafeIdentifierError):
        quote_identifiers(["id", 'name" = 1 --'])
