"""The nightly PostgreSQL backup must keep running when one input is wrong.

A missing ``LOCAL_PG_URL_DOCKER`` used to raise ``KeyError`` before any dump, so ``bega_prod`` went
unbacked-up for days. Retention also matched every ``<label>_*.dump`` by name, so hand-made dumps
(``bega_prod_after_recovery_*``) sorted ahead of the real nightly ones and displaced them.

The dump path is also required to survive transient network failures: retries with backoff and
bounded timeouts, keepalive connection parameters, cleanup of the container scratch file on every
attempt, and an atomic ``.dump.part`` -> ``.dump`` rename that preserves the previous good backup.
"""

from __future__ import annotations

import logging
import subprocess
from pathlib import Path

import pytest
from scripts.maintenance import backup_postgres_databases as backup

URL = "postgresql://postgres:pw@127.0.0.1:5432/db"


@pytest.fixture
def backup_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(backup, "BACKUP_DIR", tmp_path)
    return tmp_path


def _make(directory: Path, name: str, size: int = 10) -> Path:
    path = directory / name
    path.write_bytes(b"x" * size)
    return path


class TestRetention:
    def test_keeps_the_newest_dated_dumps(self, backup_dir: Path) -> None:
        for day in ("20261018", "20261019", "20261020", "20261021"):
            _make(backup_dir, f"bega_prod_{day}.dump")

        backup._enforce_retention("bega_prod", 3, dry_run=False)

        assert sorted(p.name for p in backup_dir.iterdir()) == [
            "bega_prod_20261019.dump",
            "bega_prod_20261020.dump",
            "bega_prod_20261021.dump",
        ]

    def test_hand_made_dumps_are_never_candidates_and_do_not_displace_real_ones(self, backup_dir: Path) -> None:
        """``after_recovery`` sorts after ``2026...`` by name; it must not push the nightly dumps out."""
        for name in (
            "bega_prod_20261018.dump",
            "bega_prod_20261022.dump",
            "bega_prod_after_recovery_20261013.dump",
            "bega_prod_recovered_20261013.dump",
            "kbo_rag_bega_prod_20261011.dump",
        ):
            _make(backup_dir, name)

        backup._enforce_retention("bega_prod", 2, dry_run=False)

        assert {p.name for p in backup_dir.iterdir()} == {
            "bega_prod_20261018.dump",
            "bega_prod_20261022.dump",
            "bega_prod_after_recovery_20261013.dump",
            "bega_prod_recovered_20261013.dump",
            "kbo_rag_bega_prod_20261011.dump",
        }

    def test_an_empty_dump_does_not_count_as_a_backup(self, backup_dir: Path) -> None:
        _make(backup_dir, "kbo_rag_20261013.dump", size=0)
        _make(backup_dir, "kbo_rag_20261019.dump")
        _make(backup_dir, "kbo_rag_20261022.dump")

        backup._enforce_retention("kbo_rag", 2, dry_run=False)

        assert {p.name for p in backup_dir.iterdir()} == {
            "kbo_rag_20261013.dump",
            "kbo_rag_20261019.dump",
            "kbo_rag_20261022.dump",
        }

    def test_label_prefix_of_another_label_is_not_matched(self, backup_dir: Path) -> None:
        for day in ("20261019", "20261020", "20261021"):
            _make(backup_dir, f"bega_dev_{day}.dump")
        _make(backup_dir, "bega_prod_20261021.dump")

        backup._enforce_retention("bega_dev", 1, dry_run=False)

        assert (backup_dir / "bega_prod_20261021.dump").exists()
        assert sorted(p.name for p in backup_dir.glob("bega_dev_*")) == ["bega_dev_20261021.dump"]

    def test_dry_run_deletes_nothing(self, backup_dir: Path) -> None:
        for day in ("20261019", "20261020", "20261021"):
            _make(backup_dir, f"bega_prod_{day}.dump")

        backup._enforce_retention("bega_prod", 1, dry_run=True)

        assert len(list(backup_dir.iterdir())) == 3


class TestMainKeepsGoing:
    def _run(
        self,
        monkeypatch: pytest.MonkeyPatch,
        urls: dict[str, str | None],
        dumped: list[str],
        argv: list[str] | None = None,
    ) -> int:
        monkeypatch.setattr(backup, "_load_env", lambda: urls)

        def fake_dump(label: str, _url: str, _stamp: str, *, dry_run: bool, **_kwargs: object) -> None:
            assert not dry_run
            dumped.append(label)

        monkeypatch.setattr(backup, "_dump", fake_dump)
        return backup.main(argv or [])

    def test_a_missing_url_skips_only_that_database(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dumped: list[str] = []

        code = self._run(monkeypatch, {"bega_prod": URL, "bega_dev": None, "kbo_rag": URL}, dumped)

        assert dumped == ["bega_prod", "kbo_rag"]
        assert code == 1, "the missing database must still make the run exit non-zero"

    def test_all_urls_present_exits_zero(self, backup_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        dumped: list[str] = []

        code = self._run(monkeypatch, {"bega_prod": URL, "bega_dev": URL, "kbo_rag": URL}, dumped)

        assert dumped == ["bega_prod", "bega_dev", "kbo_rag"]
        assert code == 0

    def test_a_failed_dump_does_not_prune_existing_backups(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for day in ("20261019", "20261020", "20261021"):
            _make(backup_dir, f"bega_prod_{day}.dump")

        def failing_dump(_label: str, _url: str, _stamp: str, *, dry_run: bool, **_kwargs: object) -> None:
            raise subprocess.CalledProcessError(1, ["pg_dump"])

        monkeypatch.setattr(backup, "_load_env", lambda: {"bega_prod": URL})
        monkeypatch.setattr(backup, "_dump", failing_dump)

        assert backup.main(["--keep", "1"]) == 1
        assert len(list(backup_dir.glob("bega_prod_*.dump"))) == 3

    def test_only_restricts_the_run_to_one_database(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dumped: list[str] = []

        code = self._run(
            monkeypatch,
            {"bega_prod": URL, "bega_dev": None, "kbo_rag": URL},
            dumped,
            ["--only", "bega_prod"],
        )

        assert code == 0
        assert dumped == ["bega_prod"]

    def test_only_accepts_multiple_labels(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dumped: list[str] = []

        code = self._run(
            monkeypatch,
            {"bega_prod": URL, "bega_dev": URL, "kbo_rag": URL},
            dumped,
            ["--only", "bega_prod", "kbo_rag"],
        )

        assert code == 0
        assert dumped == ["bega_prod", "kbo_rag"]

    def test_retry_cli_options_are_forwarded_to_dump(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(backup, "_load_env", lambda: {"bega_prod": URL})
        seen: dict[str, object] = {}

        def fake_dump(
            _label: str,
            _url: str,
            _stamp: str,
            *,
            dry_run: bool,
            **kwargs: object,
        ) -> None:
            assert not dry_run
            seen.update(kwargs)

        monkeypatch.setattr(backup, "_dump", fake_dump)

        code = backup.main(
            [
                "--only",
                "bega_prod",
                "--retries",
                "5",
                "--retry-delay",
                "2.5",
                "--timeout",
                "90",
                "--compress-level",
                "9",
            ]
        )

        assert code == 0
        assert seen == {"retries": 5, "retry_delay": 2.5, "timeout": 90, "compress_level": 9}

    def test_default_options_keep_legacy_dump_call_signature(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Existing callers/tests monkeypatch ``_dump`` with only ``dry_run``; keep that working."""
        monkeypatch.setattr(backup, "_load_env", lambda: {"bega_prod": URL, "bega_dev": URL, "kbo_rag": URL})
        dumped: list[str] = []

        def legacy_fake_dump(label: str, _url: str, _stamp: str, *, dry_run: bool) -> None:
            assert not dry_run
            dumped.append(label)

        monkeypatch.setattr(backup, "_dump", legacy_fake_dump)

        assert backup.main([]) == 0
        assert dumped == ["bega_prod", "bega_dev", "kbo_rag"]

    def test_timeout_is_reported_without_leaking_the_password(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        secret = "super-secret-pw"
        url = f"postgresql://postgres:{secret}@127.0.0.1:5432/db"

        def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
            if "pg_dump" in cmd:
                raise subprocess.TimeoutExpired(cmd, 1)
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup, "_load_env", lambda: {"bega_prod": url})
        monkeypatch.setattr(backup.subprocess, "run", fake_run)

        with caplog.at_level(logging.WARNING):
            code = backup.main(["--retries", "1", "--retry-delay", "0"])

        assert code == 1
        assert secret not in caplog.text
        assert "TimeoutExpired" in caplog.text


class TestEmptyDumpIsAFailure:
    def test_zero_byte_artifact_is_removed_and_reported(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
            if cmd[:2] == ["docker", "cp"]:
                Path(cmd[3]).write_bytes(b"")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)

        with pytest.raises(RuntimeError, match="empty"):
            backup._dump("bega_prod", URL, "20261022", dry_run=False, retries=1)

        assert list(backup_dir.iterdir()) == []


class TestDumpRetryAndCleanup:
    @pytest.mark.parametrize("failure", ["called_process_error", "timeout_expired"])
    def test_a_transient_failure_is_retried_and_container_scratch_is_removed_each_attempt(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
        failure: str,
    ) -> None:
        calls: list[list[str]] = []
        sleeps: list[float] = []
        dump_attempts = 0

        def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
            nonlocal dump_attempts
            calls.append(list(cmd))
            if "pg_dump" in cmd:
                dump_attempts += 1
                if dump_attempts == 1:
                    if failure == "called_process_error":
                        raise subprocess.CalledProcessError(1, cmd)
                    raise subprocess.TimeoutExpired(cmd, 1)
            if cmd[:2] == ["docker", "cp"]:
                Path(cmd[3]).write_bytes(b"dump-payload")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)
        monkeypatch.setattr(backup.time, "sleep", sleeps.append)

        artifact = backup._dump("bega_prod", URL, "20261022", dry_run=False, retries=3, retry_delay=5.0)

        assert artifact == backup_dir / "bega_prod_20261022.dump"
        assert artifact.read_bytes() == b"dump-payload"
        assert dump_attempts == 2
        assert sleeps == [5.0]
        rm_calls = [cmd for cmd in calls if cmd[:4] == ["docker", "exec", "kbo_postgres", "rm"]]
        assert len(rm_calls) == 2
        assert all("-f" in cmd for cmd in rm_calls)
        toc_calls = [cmd for cmd in calls if "pg_restore" in cmd and "--list" in cmd]
        assert len(toc_calls) == 1

    def test_pg_dump_carries_keepalive_settings_and_timeout(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        seen: list[tuple[list[str], dict[str, object]]] = []

        def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
            seen.append((list(cmd), dict(kwargs)))
            if cmd[:2] == ["docker", "cp"]:
                Path(cmd[3]).write_bytes(b"dump-payload")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)

        backup._dump("bega_prod", URL, "20261022", dry_run=False, timeout=42)

        dump_cmd, dump_kwargs = next((cmd, kwargs) for cmd, kwargs in seen if "pg_dump" in cmd)
        assert dump_kwargs["timeout"] == 42
        assert "--lock-wait-timeout=60000" in dump_cmd
        assert "PGPASSWORD=pw" in dump_cmd
        assert "PGCONNECT_TIMEOUT=30" in dump_cmd
        # libpq has no PGKEEPALIVES* env vars; keepalives must travel via conninfo instead.
        assert not any(str(arg).startswith("PGKEEPALIVES") for arg in dump_cmd)
        conninfo = dump_cmd[dump_cmd.index("-d") + 1]
        for fragment in (
            "keepalives='1'",
            "keepalives_idle='60'",
            "keepalives_interval='10'",
            "keepalives_count='6'",
            "connect_timeout='30'",
        ):
            assert fragment in conninfo


class TestAtomicPartArtifact:
    def test_cp_failure_removes_only_the_part_file_and_preserves_the_existing_dump(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        existing = _make(backup_dir, "bega_prod_20261022.dump", size=17)

        def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
            if cmd[:2] == ["docker", "cp"]:
                Path(cmd[3]).write_bytes(b"partial-junk")
                raise subprocess.CalledProcessError(1, cmd)
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)

        with pytest.raises(subprocess.CalledProcessError):
            backup._dump("bega_prod", URL, "20261022", dry_run=False, retries=1)

        assert existing.read_bytes() == b"x" * 17
        assert not (backup_dir / "bega_prod_20261022.dump.part").exists()

    def test_zero_byte_part_does_not_replace_the_existing_dump(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        existing = _make(backup_dir, "bega_prod_20261022.dump", size=17)

        def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
            if cmd[:2] == ["docker", "cp"]:
                Path(cmd[3]).write_bytes(b"")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)

        with pytest.raises(RuntimeError, match="empty"):
            backup._dump("bega_prod", URL, "20261022", dry_run=False, retries=1)

        assert existing.read_bytes() == b"x" * 17
        assert not (backup_dir / "bega_prod_20261022.dump.part").exists()


class TestIsolatedRestoreGuard:
    @pytest.mark.parametrize(
        ("target_port", "target_db"),
        [(5432, "kbo_restore_rehearsal"), (55432, "bega_prod")],
    )
    def test_refuses_default_port_and_production_database(
        self,
        tmp_path: Path,
        target_port: int,
        target_db: str,
    ) -> None:
        with pytest.raises(ValueError, match="Refusing"):
            backup.build_isolated_restore_cmd(
                tmp_path / "bega_prod_20261022.dump",
                target_port=target_port,
                target_db=target_db,
            )

    def test_builds_restore_command_with_ann_safe_memory_and_exit_on_error(self, tmp_path: Path) -> None:
        dump_path = tmp_path / "bega_prod_20261022.dump"

        cmd = backup.build_isolated_restore_cmd(dump_path, target_port=55432, target_db="kbo_restore_rehearsal")

        assert cmd[0] == "env"
        assert "PGOPTIONS=-c maintenance_work_mem=256MB" in cmd
        assert "pg_restore" in cmd
        assert "--no-owner" in cmd
        assert "--no-privileges" in cmd
        assert "--exit-on-error" in cmd
        assert cmd[cmd.index("-h") + 1] == "127.0.0.1"
        assert cmd[cmd.index("-p") + 1] == "55432"
        assert cmd[cmd.index("-U") + 1] == "postgres"
        assert cmd[cmd.index("-d") + 1] == "kbo_restore_rehearsal"
        assert cmd[cmd.index("-j") + 1] == "1"
        assert cmd[-1] == str(dump_path)

    def test_custom_memory_jobs_user_and_host_are_honored(self, tmp_path: Path) -> None:
        cmd = backup.build_isolated_restore_cmd(
            tmp_path / "bega_prod_20261022.dump",
            target_port=55432,
            target_db="kbo_restore_rehearsal",
            target_user="rehearsal",
            target_host="127.0.0.2",
            maintenance_work_mem="512MB",
            jobs=4,
        )

        assert "PGOPTIONS=-c maintenance_work_mem=512MB" in cmd
        assert cmd[cmd.index("-h") + 1] == "127.0.0.2"
        assert cmd[cmd.index("-U") + 1] == "rehearsal"
        assert cmd[cmd.index("-j") + 1] == "4"

    @pytest.mark.parametrize("bad_memory", ["", "256", "256mb", "lots", "256MB; DROP TABLE x"])
    def test_invalid_maintenance_work_mem_is_rejected(self, tmp_path: Path, bad_memory: str) -> None:
        with pytest.raises(ValueError, match="maintenance_work_mem"):
            backup.build_isolated_restore_cmd(
                tmp_path / "bega_prod_20261022.dump",
                target_port=55432,
                target_db="kbo_restore_rehearsal",
                maintenance_work_mem=bad_memory,
            )

    def test_jobs_below_one_is_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="jobs must be >= 1"):
            backup.build_isolated_restore_cmd(
                tmp_path / "bega_prod_20261022.dump",
                target_port=55432,
                target_db="kbo_restore_rehearsal",
                jobs=0,
            )

    def test_verify_isolated_restore_dry_run_does_not_execute(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fail_run(*_args: object, **_kwargs: object) -> None:
            msg = "dry-run must not invoke pg_restore"
            raise AssertionError(msg)

        monkeypatch.setattr(backup.subprocess, "run", fail_run)
        dump_path = tmp_path / "bega_prod_20261022.dump"

        cmd = backup.verify_isolated_restore(
            dump_path,
            target_port=55432,
            target_db="kbo_restore_rehearsal",
            dry_run=True,
        )

        assert cmd == backup.build_isolated_restore_cmd(
            dump_path,
            target_port=55432,
            target_db="kbo_restore_rehearsal",
        )

    def test_verify_isolated_restore_runs_the_built_command(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls: list[tuple[list[str], dict[str, object]]] = []

        def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
            calls.append((list(cmd), dict(kwargs)))
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)
        dump_path = tmp_path / "bega_prod_20261022.dump"

        cmd = backup.verify_isolated_restore(
            dump_path,
            target_port=55432,
            target_db="kbo_restore_rehearsal",
            timeout=77,
        )

        assert len(calls) == 1
        ran_cmd, kwargs = calls[0]
        assert ran_cmd == cmd
        assert kwargs["check"] is True
        assert kwargs["capture_output"] is True
        assert kwargs["timeout"] == 77

    def test_verify_isolated_restore_refuses_production_before_executing(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def fail_run(*_args: object, **_kwargs: object) -> None:
            msg = "production guard must fail before executing pg_restore"
            raise AssertionError(msg)

        monkeypatch.setattr(backup.subprocess, "run", fail_run)

        with pytest.raises(ValueError, match="Refusing"):
            backup.verify_isolated_restore(
                tmp_path / "bega_prod_20261022.dump",
                target_port=5432,
                target_db="bega_prod",
            )


class TestDumpMaintenanceWorkMem:
    @staticmethod
    def _capture_dump_cmd(monkeypatch: pytest.MonkeyPatch, **kwargs: object) -> list[str]:
        seen: list[list[str]] = []

        def fake_run(cmd: list[str], **_run_kwargs: object) -> subprocess.CompletedProcess[bytes]:
            seen.append(list(cmd))
            if cmd[:2] == ["docker", "cp"]:
                Path(cmd[3]).write_bytes(b"dump-payload")
            return subprocess.CompletedProcess(cmd, 0)

        monkeypatch.setattr(backup.subprocess, "run", fake_run)
        backup._dump("bega_prod", URL, "20261022", dry_run=False, **kwargs)
        return next(cmd for cmd in seen if "pg_dump" in cmd)

    def test_pg_dump_sets_maintenance_work_mem_through_pgoptions(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dump_cmd = self._capture_dump_cmd(monkeypatch)

        pgoptions_index = dump_cmd.index("PGOPTIONS=-c maintenance_work_mem=256MB")
        assert dump_cmd[pgoptions_index - 1] == "-e"

    def test_custom_maintenance_work_mem_is_forwarded(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dump_cmd = self._capture_dump_cmd(monkeypatch, maintenance_work_mem="512MB")

        assert "PGOPTIONS=-c maintenance_work_mem=512MB" in dump_cmd

    @pytest.mark.parametrize("bad_memory", ["", "256", "256mb", "lots", "256MB; DROP TABLE x"])
    def test_invalid_maintenance_work_mem_is_rejected_before_pg_dump(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
        bad_memory: str,
    ) -> None:
        def fail_run(*_args: object, **_kwargs: object) -> None:
            msg = "invalid memory must be rejected before invoking pg_dump"
            raise AssertionError(msg)

        monkeypatch.setattr(backup.subprocess, "run", fail_run)

        with pytest.raises(ValueError, match="maintenance_work_mem"):
            backup._dump("bega_prod", URL, "20261022", dry_run=False, maintenance_work_mem=bad_memory)

    def test_dry_run_reports_the_memory_setting_without_running(
        self,
        backup_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        def fail_run(*_args: object, **_kwargs: object) -> None:
            msg = "dry-run must not invoke pg_dump"
            raise AssertionError(msg)

        monkeypatch.setattr(backup.subprocess, "run", fail_run)

        with caplog.at_level(logging.INFO, logger="pg_backup"):
            result = backup._dump("bega_prod", URL, "20261022", dry_run=True)

        assert result is None
        assert "maintenance_work_mem=256MB" in caplog.text
