"""Unit tests for historical_boxscore_import CLI."""

import hashlib
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from src.cli.historical_boxscore_import import (
    ImportContext,
    _process_single_entry,
    load_boxscore_manifest,
    main,
    process_historical_manifest,
    read_boxscore_manifest_entries,
    validate_boxscore_payload,
)

SAMPLE_MANIFEST = Path("data/manifests/samples/sample_2001_boxscore_manifest.json")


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

    def test_the_sample_payload_is_reported_instead_of_being_parsed_as_html(self):
        with patch("src.cli.historical_boxscore_import.LegacyGameDetailCrawler") as crawler_cls:
            report = process_historical_manifest(SAMPLE_MANIFEST, dry_run=True, strict=False)

        crawler_cls.return_value.extract_from_html.assert_not_called()
        assert report["summary"]["total_entries"] == 1
        assert report["load_diagnostics"] == []
        game = report["games"][0]
        assert game["status"] == "error"
        assert "unsupported_payload_type: json_boxscore" in game["reason"]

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
