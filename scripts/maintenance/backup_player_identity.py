"""Back up every row that references a player id, before an identity merge.

Read-only: writes CSV files under a timestamped directory and a manifest with
per-table row counts. Covers every table that has an exact ``player_id``
column (integer or varchar), plus the ``player_basic`` rows themselves.

Usage:
    python3 -m scripts.maintenance.backup_player_identity --ids 1784 64021
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import Connection, bindparam, create_engine, inspect, text


def _player_id_tables(conn: Connection) -> dict[str, str]:
    """Map table name -> column type string for every table with player_id."""
    inspector = inspect(conn)
    tables: dict[str, str] = {}
    for table in sorted(inspector.get_table_names()):
        for column in inspector.get_columns(table):
            if column["name"] == "player_id":
                tables[table] = str(column["type"])
                break
    return tables


def _dump_table(conn: Connection, table: str, column_type: str, ids: list[int], out_dir: Path) -> int:
    """Write every row of ``table`` whose player_id is one of ``ids``; return the count."""
    is_text = "char" in column_type.lower() or "text" in column_type.lower()
    params = {f"p{i}": (str(v) if is_text else v) for i, v in enumerate(ids)}
    placeholders = ", ".join(f":p{i}" for i in range(len(ids)))
    cast = "::text" if is_text else ""
    result = conn.execute(
        text(f"SELECT * FROM {table} WHERE player_id{cast} IN ({placeholders}) ORDER BY 1"),
        params,
    )
    columns = list(result.keys())
    rows = result.fetchall()
    path = out_dir / f"{table}.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        writer.writerows(rows)
    return len(rows)


def backup(database_url: str, ids: list[int], output_root: Path = Path("data/repair_backups")) -> Path:
    """Dump all referencing rows for ``ids`` and return the backup directory."""
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir = output_root / f"player_identity_backup_{stamp}"
    out_dir.mkdir(parents=True, exist_ok=False)
    engine = create_engine(database_url)
    manifest: dict[str, object] = {"ids": ids, "created_at": stamp, "tables": {}}
    with engine.connect() as conn:
        tables = _player_id_tables(conn)
        counts: dict[str, int] = {}
        for table, column_type in tables.items():
            count = _dump_table(conn, table, column_type, ids, out_dir)
            if count:
                counts[table] = count
            else:
                (out_dir / f"{table}.csv").unlink()
        basic = conn.execute(
            text("SELECT * FROM player_basic WHERE player_id IN :ids").bindparams(bindparam("ids", expanding=True)),
            {"ids": ids},
        )
        basic_columns = list(basic.keys())
        basic_rows = basic.fetchall()
        with (out_dir / "player_basic.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(basic_columns)
            writer.writerows(basic_rows)
        manifest["tables"] = counts
        manifest["player_basic_rows"] = len(basic_rows)
        manifest["total_rows"] = sum(counts.values()) + len(basic_rows)
        (out_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return out_dir


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Back up all rows referencing player ids (read-only)")
    parser.add_argument("--ids", type=int, nargs="+", required=True)
    parser.add_argument("--database-url", default=None)
    parser.add_argument("--output-root", default="data/repair_backups")
    args = parser.parse_args(argv)
    import os

    url = args.database_url or os.getenv("DATABASE_URL")
    if not url:
        parser.error("database URL is required via --database-url or DATABASE_URL")
    out_dir = backup(url, args.ids, Path(args.output_root))
    manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    print(f"backup written: {out_dir}")
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
