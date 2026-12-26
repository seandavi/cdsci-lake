"""Offline tests for Sandpiper, on lines in the shape of release 2.1.0's files."""

from __future__ import annotations

import gzip
from pathlib import Path

import pytest

from cdsci.lake import Settings, lake_connect, ops
from cdsci.lake.sources.sandpiper import land

PROFILE = (
    "sample\tcoverage\ttaxonomy\nERR1\t2.32\tRoot; d__Bacteria\n"
    "ERR1\t0.41\tRoot; d__Bacteria; p__Bacillota\n"
)
SUMMARY = (
    "sample,root_coverage,species_coverage,top1_order_fraction,top3_order_fraction,low_complexity,"
    "known_species_fraction,bacterial_archaeal_bases,metagenome_size,singlem_prokaryotic_fraction,"
    "average_bacterial_archaeal_genome_size,warning,prediction,host_or_not,organism\n"
    "SRR34957302,0.4,0.0,,,no,0.0,1331267,4978129500.0,0.03,3328167,,,,aquatic metagenome\n"
)
LOCATION = (
    "run\tlatitude\tlongitude\tdepth\ttemperature\tcollection_year\tcollection_month\n"
    "DRR000713\t\t\t\t\t\t\nDRR2\t-10.5\t20\t\t\t2019\t3\n"
)


def _release(root: Path, globdb: str = PROFILE) -> Path:
    root.mkdir(parents=True)
    for name, text in (
        ("sandpiper2.0.1.gtdb.csv.gz", PROFILE),
        ("sandpiper2.1.0.globdb.csv.gz", globdb),
        ("sandpiper2.0.1.per_acc_summary.csv.gz", SUMMARY),
        ("sandpiper2.0.1.parsed_metadata.tsv.gz", LOCATION),
    ):
        (root / name).write_bytes(gzip.compress(text.encode()))
    return root


def test_a_release_lands_and_the_next_replaces_it(tmp_path: Path):
    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}/lake", lake_backend="local"))
    try:
        for version, globdb, n in (
            ("2.1.0", PROFILE, 4),
            ("2.2.0", PROFILE.rsplit("ERR1", 1)[0], 3),
        ):
            with ops.run(con, source="sandpiper", target="lake.sandpiper.profile", version=version):
                rows = land(con, _release(tmp_path / version, globdb), version)
            assert rows == {"profile": n, "run_summary": 1, "run_location": 2}
            assert con.execute(
                "SELECT count(*), any_value(snapshot_version), count(DISTINCT snapshot_version) "
                "FROM lake.sandpiper.profile"
            ).fetchone() == (n, version, 1)
        assert con.execute(
            "SELECT run, taxonomy, coverage FROM lake.sandpiper.profile WHERE reference = 'gtdb' "
            "ORDER BY coverage"
        ).fetchall() == [
            ("ERR1", "Root; d__Bacteria; p__Bacillota", 0.41),
            ("ERR1", "Root; d__Bacteria", 2.32),
        ]
        assert con.execute(
            "SELECT run, top1_order_fraction, metagenome_size, warning, organism "
            "FROM lake.sandpiper.run_summary"
        ).fetchone() == ("SRR34957302", None, 4978129500.0, None, "aquatic metagenome")
        assert con.execute(
            "SELECT latitude, collection_year FROM lake.sandpiper.run_location ORDER BY run"
        ).fetchall() == [(None, None), (-10.5, 2019.0)]
    finally:
        con.close()


def test_a_missing_file_is_an_error(tmp_path: Path):
    root = _release(tmp_path / "2.1.0")
    (root / "sandpiper2.1.0.globdb.csv.gz").unlink()
    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}/lake", lake_backend="local"))
    try:
        with (
            pytest.raises(ValueError, match="globdb"),
            ops.run(con, source="sandpiper", target="lake.sandpiper.profile", version="2.1.0"),
        ):
            land(con, root, "2.1.0")
    finally:
        con.close()
