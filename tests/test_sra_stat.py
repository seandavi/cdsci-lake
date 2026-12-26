"""Offline tests for SRA STAT: the split loses and duplicates nothing; loads can be repeated."""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pytest

from cdsci.lake import Settings, lake_connect, ops
from cdsci.lake.sources.sra_stat import land
from cdsci.lake.sources.sra_stat.ingest import local_name


def _snapshot(root: Path, extra: str = "") -> Path:
    """40 runs of one 3-taxon tree, over two files, in upstream's order (by taxon)."""
    for d in ("tax_analysis", "tax_analysis_info", "taxonomy"):
        (root / d).mkdir(parents=True)
    con = duckdb.connect()
    con.execute("""CREATE TABLE t AS
        SELECT 'SRR' || (100 + i) AS acc, x.tax_id::INTEGER AS tax_id, x.rank,
               -- the phylum was renamed: even runs have the old name
               CASE WHEN x.tax_id = 1239 AND i % 2 = 0 THEN 'Firmicutes' ELSE x.name END AS name,
               (100 * i + x.tax_id)::BIGINT AS total_count, i::BIGINT AS self_count,
               x.l::BIGINT AS ilevel, 0::BIGINT AS ileft, (3 - x.l)::BIGINT AS iright
        FROM range(40) r(i), (VALUES (2, 'domain', 'Bacteria', 1), (1239, 'phylum', 'Bacillota', 2),
                                     (1783272, NULL, 'clade', 3)) x(tax_id, rank, name, l)""")
    # A run its info table doesn't have yet, sorting between the others.
    con.execute("INSERT INTO t VALUES ('SRR1055', 2, 'domain', 'Bacteria', 7, 7, 1, 0, 0)")
    if extra:
        con.execute(extra)
    for n, where in enumerate(("tax_id < 1000", "tax_id >= 1000")):
        con.execute(
            f"COPY (FROM t WHERE {where} ORDER BY tax_id) TO '{root}/tax_analysis/{n}.parquet'"
        )
    con.execute(f"""COPY (SELECT DISTINCT acc, TIMESTAMP '2026-01-01' AS updated
                          FROM t WHERE acc <> 'SRR1055')
                    TO '{root}/tax_analysis_info/0.parquet'""")
    con.execute(f"""COPY (SELECT DISTINCT tax_id::BIGINT AS tax_id, name AS sci_name
                          FROM t WHERE name <> 'Firmicutes')
                    TO '{root}/taxonomy/0.parquet'""")
    return root


@pytest.fixture()
def con(tmp_path: Path):
    c = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}/lake", lake_backend="local"))
    yield c
    c.close()


def _land(con, root: Path, **kw) -> dict:
    with ops.run(con, source="sra_stat", target="lake.sra_stat.taxon_count", version=root.name):
        return land(con, root, **kw)


def _same(con, root: Path) -> None:
    cols = "acc, tax_id, name, rank, total_count, self_count, ilevel, ileft, iright"
    upstream = f"SELECT {cols} FROM '{root}/tax_analysis/*.parquet'"
    lake = """SELECT acc, tax_id, name, rank, total_count, self_count, ilevel, ileft, iright
              FROM lake.sra_stat.taxon_count
              JOIN lake.sra_stat.taxon_label USING (tax_id, label_no)"""
    for a, b in ((upstream, lake), (lake, upstream)):
        assert con.execute(f"SELECT count(*) FROM ({a} EXCEPT ALL {b})").fetchone()[0] == 0


def test_every_row_lands_once_whatever_the_shard_count(con, tmp_path: Path):
    root = _snapshot(tmp_path / "2026-01-01")
    for shards in (1, 7):
        rows = _land(con, root, shards=shards)
        assert rows == {"taxon": 3, "run": 40, "taxon_label": 4, "taxon_count": 121}
        _same(con, root)
    assert not list(root.glob("split-*"))


def test_a_new_snapshot_replaces_the_old_one(con, tmp_path: Path):
    _land(con, _snapshot(tmp_path / "2026-01-01"), shards=7)
    newer = _snapshot(
        tmp_path / "2026-02-01",
        "DELETE FROM t WHERE acc = 'SRR100'; UPDATE t SET total_count = 1 WHERE acc = 'SRR101'",
    )
    assert _land(con, newer, shards=5)["taxon_count"] == 118
    _same(con, newer)


def test_an_interrupted_load_can_be_run_again(con, tmp_path: Path, monkeypatch):
    root = _snapshot(tmp_path / "2026-01-01")
    module = sys.modules["cdsci.lake.sources.sra_stat.ingest"]
    real, calls = module.replace_rows, []

    def dies(con, target, *a):
        calls.append(target)
        if len(calls) == 6:  # the third range
            raise RuntimeError("killed")
        return real(con, target, *a)

    monkeypatch.setattr(module, "replace_rows", dies)
    with pytest.raises(RuntimeError, match="killed"):
        _land(con, root, shards=7)
    monkeypatch.undo()
    assert _land(con, root, shards=7)["taxon_count"] == 121
    _same(con, root)


def test_local_names_are_parquet():
    assert local_name("a/tax_analysis/20261225_x_1735") == "20261225_x_1735.parquet"
    assert (
        local_name("a/taxonomy/2026-08-11.000000000000.parquet.gz")
        == "2026-08-11.000000000000.parquet"
    )
    assert local_name("a/tax_analysis_info/2026-12-25_0.parquet") == "2026-12-25_0.parquet"
