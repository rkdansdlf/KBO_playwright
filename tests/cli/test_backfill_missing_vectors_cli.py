"""Tests for the backfill CLI's refusal rules.

The gap size is the one number that can turn this from a 127-chunk backfill
into a 188,000-chunk one that spends real money, and the failure looks exactly
like success: both are "identities the vector store does not have". These pin
the refusals that stand between those two outcomes.
"""

from __future__ import annotations

import json

import pytest
from src.cli.rag.backfill_missing_vectors import (
    DEFAULT_MAX_GAP,
    EXIT_GAP_TOO_LARGE,
    EXIT_GUARD_DENIED,
    gap_guard_message,
    main,
)


class TestGapGuard:
    """Pin when a gap is too large to embed without being told to."""

    def test_a_small_gap_is_allowed(self) -> None:
        """Let the expected 127-chunk gap through."""
        assert gap_guard_message(127, DEFAULT_MAX_GAP) is None

    def test_a_gap_equal_to_the_limit_is_allowed(self) -> None:
        """Treat the limit itself as allowed rather than exclusive."""
        assert gap_guard_message(DEFAULT_MAX_GAP, DEFAULT_MAX_GAP) is None

    def test_a_gap_beyond_the_limit_is_refused(self) -> None:
        """Refuse the shape a copy still in progress produces."""
        message = gap_guard_message(188014, DEFAULT_MAX_GAP)
        assert message is not None
        assert "188014" in message

    def test_the_refusal_names_the_way_out(self) -> None:
        """Say what to do rather than only what went wrong."""
        message = gap_guard_message(188014, DEFAULT_MAX_GAP)
        assert message is not None
        assert "--allow-large-gap" in message
        assert "--max-gap" in message


class TestSourceSelection:
    """Pin that only real ``rag_chunks.source_table`` names reach the gap scan."""

    def test_unknown_source_table_is_rejected(self, capsys: pytest.CaptureFixture[str]) -> None:
        """Refuse a misspelt --source instead of reporting an empty gap."""
        with pytest.raises(SystemExit) as exc:
            main(["--source", "player_season_battingg"])
        assert exc.value.code == 2
        captured = capsys.readouterr()
        assert "invalid choice" in captured.err
        assert "player_season_battingg" in captured.err

    def test_valid_source_tables_are_filtered_in_preview(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Pass the requested tables through and list them sorted in the preview."""
        import src.cli.rag.backfill_missing_vectors as cli_mod

        seen: list[frozenset[str] | None] = []
        monkeypatch.setenv("DATABASE_URL", "postgresql://source/db")
        monkeypatch.setenv("PGVECTOR_URL", "postgresql://target/db")
        monkeypatch.setattr(cli_mod, "create_engine_for_url", lambda _url: object())
        monkeypatch.setattr(cli_mod, "_count_gap", lambda _source, _target, tables: seen.append(tables) or 3)

        exit_code = main(["--source", "press_release", "--source", "game_summary", "--source", "game_play_by_play"])

        assert exit_code == EXIT_GUARD_DENIED
        assert seen == [frozenset({"press_release", "game_summary", "game_play_by_play"})]
        preview = json.loads(capsys.readouterr().out)
        assert preview["source_tables"] == ["game_play_by_play", "game_summary", "press_release"]
        assert preview["gap_rows"] == 3


class TestWriteRefusals:
    """Pin the exit codes an operator sees."""

    def test_missing_urls_is_a_configuration_error(self) -> None:
        """Refuse to guess which store to talk to."""
        assert main([]) == 1
