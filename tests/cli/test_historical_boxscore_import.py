"""Unit tests for historical_boxscore_import CLI."""

import hashlib
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.cli.historical_boxscore_import import (
    ImportContext,
    _process_single_entry,
    load_boxscore_manifest,
    main,
    normalize_json_boxscore_payload,
    process_historical_manifest,
    read_boxscore_manifest_entries,
    validate_boxscore_payload,
)

SAMPLE_MANIFEST = Path("data/manifests/samples/sample_2001_boxscore_manifest.json")
SAMPLE_PAYLOAD = SAMPLE_MANIFEST.parent / "payloads/20010405LTHU0.json"


def _write_manifest(tmp_path: Path, payload: object, name: str = "manifest.json") -> Path:
    manifest = tmp_path / name
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    return manifest


class TestHistoricalBoxscoreImportCli:
    def test_validate_boxscore_payload(self):
        data = {
            "teams": {"away": {"code": "HH"}, "home": {"code": "SSG"}},
            "hitters": {
                "away": [{"player_name": "김태균"}],
                "home": [{"player_name": "박재홍"}],
            },
            "pitchers": {
                "away": [{"player_name": "류현진"}],
                "home": [{"player_name": "김광현"}],
            },
        }
        valid, err = validate_boxscore_payload(data, strict=True)
        assert valid is True
        assert err is None

    def test_validate_boxscore_payload_incomplete(self):
        data = {
            "teams": {"away": {"code": "HH"}, "home": {"code": "SSG"}},
            "hitters": {"away": [], "home": []},
            "pitchers": {"away": [], "home": []},
        }
        valid, err = validate_boxscore_payload(data, strict=True)
        assert valid is False
        assert "incomplete" in (err or "")

    def test_process_historical_manifest_dry_run(self, tmp_path):
        html_content = """
        <html><body>
        <table><thead><tr><th>팀</th><th>R</th><th>H</th><th>E</th></tr></thead><tbody><tr><td>한화</td><td>1</td><td>5</td><td>0</td></tr><tr><td>SK</td><td>2</td><td>6</td><td>1</td></tr></tbody></table>
        <table><thead><tr><th>선수</th><th>타수</th><th>안타</th></tr></thead><tbody><tr><td>김태균</td><td>4</td><td>2</td></tr></tbody></table>
        <table><thead><tr><th>선수</th><th>이닝</th><th>삼진</th></tr></thead><tbody><tr><td>류현진</td><td>7</td><td>9</td></tr></tbody></table>
        </body></html>
        """
        html_file = tmp_path / "game_20090404.html"
        html_file.write_text(html_content, encoding="utf-8")
        sha256_val = hashlib.sha256(html_content.encode("utf-8")).hexdigest()

        manifest_file = tmp_path / "manifest.json"
        manifest_file.write_text(
            f"""
            [
              {{
                "game_id": "20090404HHSK0",
                "locator": "{html_file.name}",
                "season": 2009,
                "sha256": "{sha256_val}"
              }}
            ]
            """,
            encoding="utf-8",
        )

        entries = read_boxscore_manifest_entries(manifest_file)
        assert len(entries) == 1
        assert entries[0]["game_id"] == "20090404HHSK0"

        with patch(
            "src.cli.historical_boxscore_import._process_single_entry",
            return_value={"game_id": "20090404HHSK0", "season": 2009, "status": "valid"},
        ):
            report = process_historical_manifest(manifest_file, dry_run=True, strict=False)
        assert report["summary"]["total_entries"] == 1
        assert report["summary"]["valid"] == 1

    def test_main_cli_help(self, capsys):
        try:
            main(["--help"])
        except SystemExit as e:
            assert e.code == 0
        captured = capsys.readouterr()
        assert "Historical Boxscore Manifest Import CLI" in captured.out


class TestManifestLoading:
    def test_the_repository_sample_is_read_through_payload_path(self):
        result = load_boxscore_manifest(SAMPLE_MANIFEST)

        assert result.raw_entry_count == 1
        assert result.rejected_entry_count == 0
        assert result.diagnostics == []
        entry = result.entries[0]
        assert entry["game_id"] == "20010405LTHU0"
        assert entry["locator"] == "payloads/20010405LTHU0.json"
        assert entry["payload_type"] == "json_boxscore"
        assert entry["source_field"] == "payload_path"
        assert entry["season"] == 2001
        assert entry["sha256"] == "805b4de1bee8479b18ffc64141f254003e7450b9283e2cc925579680da72586b"
        assert (SAMPLE_MANIFEST.parent / entry["locator"]).is_file()

    def test_the_repository_sample_json_is_normalized_without_the_html_crawler(self):
        with patch("src.cli.historical_boxscore_import.LegacyGameDetailCrawler") as crawler_cls:
            report = process_historical_manifest(SAMPLE_MANIFEST, dry_run=True, strict=True)

        crawler_cls.return_value.extract_from_html.assert_not_called()
        assert report["summary"]["total_entries"] == 1
        assert report["summary"]["valid"] == 1
        assert report["summary"]["errors"] == 0
        assert report["load_diagnostics"] == []
        game = report["games"][0]
        assert game["status"] == "valid"
        assert (game["away_hitters"], game["home_hitters"]) == (1, 1)
        assert (game["away_pitchers"], game["home_pitchers"]) == (1, 1)

    def test_locator_wins_over_payload_path_and_the_conflict_is_reported(self, tmp_path):
        manifest = _write_manifest(
            tmp_path,
            [{"game_id": "20010405LTHU0", "locator": "a.html", "payload_path": "b.json"}],
        )

        result = load_boxscore_manifest(manifest)

        assert result.entries[0]["locator"] == "a.html"
        assert result.entries[0]["source_field"] == "locator"
        assert [(d.code, d.level) for d in result.diagnostics] == [("locator_payload_path_conflict", "warning")]

    def test_identical_locator_and_payload_path_are_not_a_conflict(self, tmp_path):
        manifest = _write_manifest(
            tmp_path,
            [{"game_id": "20010405LTHU0", "locator": "payloads/a.json", "payload_path": "./payloads/a.json"}],
        )

        result = load_boxscore_manifest(manifest)

        assert result.diagnostics == []
        assert result.entries[0]["locator"] == "payloads/a.json"

    def test_an_entry_without_a_source_field_is_rejected_with_a_reason(self, tmp_path):
        manifest = _write_manifest(tmp_path, [{"game_id": "20010405LTHU0"}])

        result = load_boxscore_manifest(manifest)

        assert result.entries == []
        assert result.rejected_entry_count == 1
        assert [(d.code, d.level) for d in result.diagnostics] == [("missing_source_field", "error")]

    def test_an_entry_without_a_game_id_is_rejected_with_a_reason(self, tmp_path):
        manifest = _write_manifest(tmp_path, [{"locator": "a.html"}])

        result = load_boxscore_manifest(manifest)

        assert result.entries == []
        assert result.rejected_entry_count == 1
        assert [(d.code, d.level) for d in result.diagnostics] == [("missing_game_id", "error")]

    def test_a_non_ok_status_is_skipped_not_rejected(self, tmp_path):
        manifest = _write_manifest(
            tmp_path,
            [
                {"game_id": "20010405LTHU0", "locator": "a.html", "status": "missing"},
                {"game_id": "20010405LTHU1", "locator": "b.html", "status": "ok"},
            ],
        )

        result = load_boxscore_manifest(manifest)

        assert [entry["game_id"] for entry in result.entries] == ["20010405LTHU1"]
        assert result.skipped_non_ok == 1
        assert result.rejected_entry_count == 0
        assert result.diagnostics == []

    def test_an_unsupported_manifest_shape_is_an_error_not_an_empty_success(self, tmp_path):
        manifest = _write_manifest(tmp_path, {"manifest_version": "1.0"})

        result = load_boxscore_manifest(manifest)

        assert result.entries == []
        assert result.raw_entry_count == 0
        assert [(d.code, d.level) for d in result.diagnostics] == [("invalid_manifest_shape", "error")]

    def test_an_empty_manifest_is_a_warning(self, tmp_path):
        manifest = _write_manifest(tmp_path, [])

        result = load_boxscore_manifest(manifest)

        assert result.entries == []
        assert [(d.code, d.level) for d in result.diagnostics] == [("empty_manifest", "warning")]

    def test_extensions_are_preserved_and_only_missing_ones_are_filled(self, tmp_path):
        manifest = _write_manifest(
            tmp_path,
            [
                {"game_id": "20010405LTHU0", "locator": "a.json"},
                {"game_id": "20010405LTHU0", "locator": "b"},
                {"game_id": "20010405LTHU0", "site_game_id": "12345"},
                {"game_id": "20010405LTHU0", "payload_path": "c", "payload_type": "json_boxscore"},
            ],
        )

        result = load_boxscore_manifest(manifest)

        assert [entry["locator"] for entry in result.entries] == ["a.json", "b.html", "12345.html", "c.json"]
        assert [entry["payload_type"] for entry in result.entries] == [
            "json_boxscore",
            "kbo_html",
            "kbo_html",
            "json_boxscore",
        ]

    def test_a_csv_manifest_still_reads_locator_rows(self, tmp_path):
        manifest = tmp_path / "manifest.csv"
        manifest.write_text(
            "game_id,season,locator,status\n20010405LTHU0,2001,a.html,ok\n20010405LTHU1,2001,b.html,missing\n",
            encoding="utf-8",
        )

        result = load_boxscore_manifest(manifest)

        assert [entry["game_id"] for entry in result.entries] == ["20010405LTHU0"]
        assert result.entries[0]["locator"] == "a.html"
        assert result.skipped_non_ok == 1

    def test_main_exits_non_zero_when_the_manifest_cannot_be_read(self, tmp_path, capsys):
        manifest = _write_manifest(tmp_path, {"manifest_version": "1.0"})

        exit_code = main(["--manifest", str(manifest), "--dry-run"])

        report = json.loads(capsys.readouterr().out)
        assert exit_code == 1
        assert report["summary"]["load_errors"] == 1
        assert report["summary"]["total_entries"] == 0
        assert report["load_diagnostics"][0]["code"] == "invalid_manifest_shape"


class TestJsonPayloadNormalization:
    def _sample(self) -> dict:
        return json.loads(SAMPLE_PAYLOAD.read_text(encoding="utf-8"))

    def test_the_sample_payload_maps_sides_from_team_codes(self):
        payload = normalize_json_boxscore_payload(self._sample(), game_id="20010405LTHU0", game_date="20010405")

        assert payload["game_id"] == "20010405LTHU0"
        assert payload["game_date"] == "20010405"
        assert payload["teams"]["home"]["code"] == "HU"
        assert payload["teams"]["away"]["code"] == "LT"
        assert (payload["teams"]["home"]["score"], payload["teams"]["away"]["score"]) == (6, 4)
        assert payload["home_team_code"] == "HU"
        assert payload["away_team_code"] == "LT"
        assert payload["metadata"] == {"stadium": "수원"}
        assert [row["player_name"] for row in payload["hitters"]["home"]] == ["박재홍"]
        assert [row["player_name"] for row in payload["hitters"]["away"]] == ["호세"]
        assert [row["player_name"] for row in payload["pitchers"]["home"]] == ["정민태"]
        assert [row["player_name"] for row in payload["pitchers"]["away"]] == ["손민한"]

    def test_a_row_from_an_unknown_team_is_refused(self):
        data = self._sample()
        data["batting"][0]["team_code"] = "XX"

        with pytest.raises(ValueError, match="unknown team_code"):
            normalize_json_boxscore_payload(data, game_id="20010405LTHU0", game_date="20010405")

    def test_a_payload_without_team_codes_is_refused(self):
        data = self._sample()
        del data["away_team"]

        with pytest.raises(ValueError, match="home_team/away_team"):
            normalize_json_boxscore_payload(data, game_id="20010405LTHU0", game_date="20010405")

    def test_the_same_team_on_both_sides_is_refused(self):
        data = self._sample()
        data["away_team"] = data["home_team"]

        with pytest.raises(ValueError, match="both"):
            normalize_json_boxscore_payload(data, game_id="20010405LTHU0", game_date="20010405")

    def test_a_non_list_table_is_refused(self):
        data = self._sample()
        data["pitching"] = {"player_name": "정민태"}

        with pytest.raises(TypeError, match="pitching must be a list"):
            normalize_json_boxscore_payload(data, game_id="20010405LTHU0", game_date="20010405")

    def test_a_non_object_payload_is_reported_not_raised(self, tmp_path):
        (tmp_path / "list.json").write_text("[]", encoding="utf-8")
        manifest = _write_manifest(tmp_path, [{"game_id": "20010405LTHU0", "locator": "list.json"}])

        report = process_historical_manifest(manifest, dry_run=True, strict=False)

        game = report["games"][0]
        assert game["status"] == "error"
        assert "invalid_json_payload: payload must be an object" in game["reason"]

    def test_a_malformed_json_payload_is_reported_not_raised(self, tmp_path):
        (tmp_path / "bad.json").write_text("{not json", encoding="utf-8")
        manifest = _write_manifest(
            tmp_path,
            [{"game_id": "20010405LTHU0", "payload_path": "bad.json", "payload_type": "json_boxscore"}],
        )

        report = process_historical_manifest(manifest, dry_run=True, strict=False)

        game = report["games"][0]
        assert game["status"] == "error"
        assert game["reason"].startswith("invalid_json_payload")
