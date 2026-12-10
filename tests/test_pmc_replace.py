"""PMC release reloads (mode="replace", cdsci-lake#174/#175) against a local lake."""

from __future__ import annotations

import io
import json
import tarfile
from pathlib import Path

import pytest

from cdsci.lake import Settings, lake_connect
from cdsci.lake.sources import pmc
from cdsci.lake.sources.pmc.ingest import (
    check_release,
    range_bounds,
    record_prior_releases,
    replace_range,
    tar_to_ndjson,
)

FIXTURES = Path(__file__).parent / "fixtures"
R0 = "PMC000XXXXX_json_unicode.tar.gz"
R30 = "PMC030XXXXX_json_unicode.tar.gz"
ALL = [R0, R30, "PMC035XXXXX_json_unicode.tar.gz"]


def _lines() -> dict[str, str]:
    out = {}
    for line in (FIXTURES / "pmc_sample.ndjson").read_text().splitlines():
        out[json.loads(line)["documents"][0]["id"]] = line
    return out


def _bronze(con, tmp_path: Path, name: str, pmcids: list[str]) -> Path:
    lines = _lines()
    nd = tmp_path / f"{name}.ndjson"
    nd.write_text("".join(lines[p] + "\n" for p in pmcids))
    return pmc.materialize_raw(con, nd)


def _keys(con, table: str) -> list[tuple]:
    return con.execute(
        f"SELECT pmcid, snapshot_version, count(*) FROM lake.pmc.{table} "
        "GROUP BY ALL ORDER BY ALL"
    ).fetchall()


def test_range_bounds():
    assert range_bounds(R0, ALL) == (0, 3_000_000)
    assert range_bounds(R30, ALL) == (3_000_000, 3_500_000)
    assert range_bounds(ALL[-1], ALL) == (3_500_000, None)
    with pytest.raises(ValueError):
        range_bounds("sum", ALL)


def test_tar_to_ndjson_keeps_one_copy_per_pmcid(tmp_path: Path):
    line = next(iter(_lines().values())).encode()
    tar = tmp_path / "t.tar.gz"
    with tarfile.open(tar, "w:gz") as tf:
        for name in ("a.xml", "b.xml"):  # the same article twice
            info = tarfile.TarInfo(name)
            info.size = len(line)
            tf.addfile(info, io.BytesIO(line))
    assert tar_to_ndjson(tar, tmp_path / "t.ndjson") == 1


def test_replace_release(tmp_path: Path):
    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}"))
    try:
        # The June state: an append bulk whose ranges overlapped -> duplicate keys.
        both = _bronze(con, tmp_path, "old", ["PMC1790863", "PMC13900"])
        pmc.curate(con, both, snapshot="r1", mode="append")
        pmc.curate(con, both, snapshot="r1", mode="append")
        assert check_release(con, "r1")["duplicate_passages"] > 0

        assert record_prior_releases(con) == 2
        assert record_prior_releases(con) == 0  # already recorded

        # r2's first range ships only PMC1790863: the duplicate collapses to one
        # copy, and PMC13900 (in the interval, gone from the release) is removed.
        one = _bronze(con, tmp_path, "new0", ["PMC1790863"])
        out = replace_range(con, one, release="r2", range_name=R0,
                            bounds=range_bounds(R0, ALL), md5="abc")
        assert out["documents"] == 1
        assert _keys(con, "documents") == [("PMC1790863", "r2", 1)]
        assert check_release(con, "r2") == {
            "duplicate_documents": 0, "duplicate_passages": 0, "invalid_pmcids": 0,
            "stale_documents": 0, "stale_passages": 0,
        }
        n_passages = con.execute("SELECT count(*) FROM lake.pmc.passages").fetchone()[0]

        # Re-running the range changes nothing (resume after a crash).
        replace_range(con, one, release="r2", range_name=R0,
                      bounds=range_bounds(R0, ALL), md5="abc")
        assert con.execute("SELECT count(*) FROM lake.pmc.passages").fetchone()[0] == n_passages

        # A later range that also ships PMC1790863 (outside its interval): last wins.
        again = _bronze(con, tmp_path, "new30", ["PMC1790863"])
        replace_range(con, again, release="r2", range_name=R30,
                      bounds=range_bounds(R30, ALL), md5="def")
        assert _keys(con, "documents") == [("PMC1790863", "r2", 1)]
        assert not any(check_release(con, "r2").values())

        manifest = con.execute(
            "SELECT pmcid, snapshot_version, source_range, tarball_md5 "
            "FROM lake.pmc.release_manifest ORDER BY ALL"
        ).fetchall()
        assert manifest == [
            ("PMC13900", "r1", None, None),
            ("PMC1790863", "r1", None, None),
            ("PMC1790863", "r2", R30, "def"),
        ]
    finally:
        con.close()


def test_replace_keeps_unparsed_members(tmp_path: Path):
    """A member the new tarball carries but that fails to parse keeps its old row."""
    line = _lines()["PMC13900"].encode()
    tar = tmp_path / "t.tar.gz"
    with tarfile.open(tar, "w:gz") as tf:
        for name, body in (("PMC13900.xml", line), ("PMC1790863.xml", b"{not json")):
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tf.addfile(info, io.BytesIO(body))
    unparsed: list[str] = []
    assert tar_to_ndjson(tar, tmp_path / "t.ndjson", unparsed=unparsed) == 1
    assert unparsed == ["PMC1790863.xml"]

    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}"))
    try:
        pmc.curate(con, _bronze(con, tmp_path, "old", ["PMC1790863", "PMC13900"]),
                   snapshot="r1", mode="append")
        new = pmc.materialize_raw(con, tmp_path / "t.ndjson")
        replace_range(con, new, release="r2", range_name=R0,
                      bounds=range_bounds(R0, ALL), keep=["PMC1790863"])
        assert _keys(con, "documents") == [("PMC13900", "r2", 1), ("PMC1790863", "r1", 1)]
    finally:
        con.close()


def test_bare_author_manuscript_ids_are_prefixed(tmp_path: Path):
    """BioC-PMC ships author manuscripts as '10641257'; the lake keys them as
    'PMC10641257', so they dedupe against the prefixed form and fall in the right
    range interval (a bare id read as 'PMC'-stripped was 41257, range 1)."""
    rec = json.loads(_lines()["PMC1790863"])
    rec["documents"][0]["id"] = "3100000"
    nd = tmp_path / "bare.ndjson"
    nd.write_text(json.dumps(rec) + "\n")
    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}"))
    try:
        raw = pmc.materialize_raw(con, nd)
        assert con.execute(f"SELECT pmcid FROM '{raw}'").fetchall() == [("PMC3100000",)]
        replace_range(con, raw, release="r2", range_name=R30, bounds=range_bounds(R30, ALL))
        # range 1 of a later release must not touch it: it lives in PMC030's interval.
        replace_range(con, _bronze(con, tmp_path, "r0", ["PMC13900"]), release="r3",
                      range_name=R0, bounds=range_bounds(R0, ALL))
        assert _keys(con, "documents") == [("PMC13900", "r3", 1), ("PMC3100000", "r2", 1)]
    finally:
        con.close()


def test_unknown_document_id_falls_back_to_member_name(tmp_path: Path):
    """PMC135XXXXX (October 2026) has every document id "unknown"; keyed on that,
    30k articles collapsed into one. The member name carries the PMCID."""
    tar = tmp_path / "t.tar.gz"
    with tarfile.open(tar, "w:gz") as tf:
        for name, pmcid in (("PMC13500019.xml", "unknown"), ("PMC13500061.xml", "unknown"),
                            ("x.xml", "unknown")):
            rec = json.loads(_lines()["PMC13900"])
            rec["documents"][0]["id"] = pmcid
            body = json.dumps(rec).encode()
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tf.addfile(info, io.BytesIO(body))
    unparsed: list[str] = []
    assert tar_to_ndjson(tar, tmp_path / "t.ndjson", unparsed=unparsed) == 2
    assert unparsed == ["x.xml"]  # no PMCID anywhere -> ingest() refuses the range
    con = lake_connect(Settings(storage_base_uri=f"file://{tmp_path}"))
    try:
        raw = pmc.materialize_raw(con, tmp_path / "t.ndjson")
        assert con.execute(f"SELECT pmcid FROM '{raw}' ORDER BY 1").fetchall() == [
            ("PMC13500019",), ("PMC13500061",)
        ]
    finally:
        con.close()
