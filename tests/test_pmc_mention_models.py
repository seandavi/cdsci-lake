"""Execute the pmc mention models on a few passages (the transform tests only parse them)."""

from pathlib import Path

import duckdb

MODEL = (
    Path(__file__).resolve().parents[1] / "transform" / "models" / "pmc" / "accession_mention.sql"
)
PASSAGES = """(SELECT * FROM (VALUES
    ('PMC1', 0, 'METHODS', 'Data are in GEO (GSE12345) and dbGaP phs000424.v8.p2; see ST001234.'),
    ('PMC1', 1, 'METHODS', 'Data are in GEO (GSE12345) and dbGaP phs000424.v8.p2; see ST001234.'),
    ('PMC2', 0, 'RESULTS', 'HuBMAP HBM123.ABCD.456 and doi 10.35079/HBM123.ABCD.456.')
) AS v(pmcid, passage_index, section_type, text))"""


def test_accession_mention_runs_and_anchors_match():
    sql = MODEL.read_text().replace("FROM lake.pmc.passages", "FROM " + PASSAGES)
    con = duckdb.connect()
    rows = con.execute(
        f"SELECT pmcid, accession_type, exact, start_offset, end_offset FROM ({sql}) ORDER BY 1, 4"
    ).fetchall()
    types = {r[1] for r in rows}
    assert {"geo_series", "dbgap_study", "mw_study", "hubmap_dataset", "doi_prefix_hubmap"} <= types
    assert all(r[1] is not None for r in rows)
    # duplicate passage (same pmcid + text) collapses: PMC1 yields 3 matches, not 6
    assert sum(r[0] == "PMC1" for r in rows) == 3
    texts = {
        "PMC1": "Data are in GEO (GSE12345) and dbGaP phs000424.v8.p2; see ST001234.",
        "PMC2": "HuBMAP HBM123.ABCD.456 and doi 10.35079/HBM123.ABCD.456.",
    }
    for pmcid, _, exact, start, end in rows:
        assert texts[pmcid][start:end] == exact
