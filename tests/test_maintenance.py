"""Offline tests for ``cdsci.lake.maintenance`` against a local DuckLake."""

from __future__ import annotations

from pathlib import Path

from cdsci.lake import Settings, lake_connect
from cdsci.lake import maintenance as m


def test_schema_snapshot_ids_spans_recreated_schema(tmp_path: Path):
    """A schema dropped and recreated keeps one name but gets a new schema_id each
    time; the expire-safe set must include snapshots of the old incarnations' tables
    (the bug that resolved zero pmc snapshots on the shared lake, cdsci-lake#176)."""
    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}"))
    try:
        con.execute("CREATE SCHEMA lake.p")
        con.execute("CREATE TABLE lake.p.t AS SELECT range AS i FROM range(5)")
        con.execute("DROP SCHEMA lake.p CASCADE")
        con.execute("CREATE SCHEMA lake.p")
        con.execute("CREATE TABLE lake.p.t AS SELECT range AS i FROM range(5)")
        con.execute("INSERT INTO lake.p.t VALUES (9)")
        con.execute("CREATE SCHEMA lake.other")
        con.execute("CREATE TABLE lake.other.u AS SELECT 1 AS j")

        p_ids = m.schema_snapshot_ids(con, "p")
        other_ids = m.schema_snapshot_ids(con, "other")
        # create, ctas, drop, create, ctas, insert -> all six belong to p alone.
        assert len(p_ids) == 6
        assert len(other_ids) == 2
        assert not set(p_ids) & set(other_ids)
    finally:
        con.close()


def test_delete_orphaned_files_finds_unregistered_file(tmp_path: Path):
    """A Parquet file under the data path that no snapshot registered is an orphan."""
    settings = Settings(storage_base_uri=f"file://{tmp_path}")
    con = lake_connect(settings)
    try:
        con.execute("CREATE TABLE lake.main.t AS SELECT range AS i FROM range(5)")
        data_dir = Path(con.execute(
            "SELECT value FROM lake.options() WHERE option_name = 'data_path'"
        ).fetchone()[0])
        stray = data_dir / "main" / "t" / "stray.parquet"
        stray.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY (SELECT 1 AS i) TO '{stray}' (FORMAT parquet)")

        # default cutoff (1 day) spares a fresh file -- it could be an in-flight write.
        assert m.delete_orphaned_files(con, dry_run=True) == []
        rows = m.delete_orphaned_files(con, older_than="2999-01-01", dry_run=False)
        assert [Path(r[0]).name for r in rows] == ["stray.parquet"]
        assert not stray.exists()
        assert con.execute("SELECT count(*) FROM lake.main.t").fetchone()[0] == 5
    finally:
        con.close()
