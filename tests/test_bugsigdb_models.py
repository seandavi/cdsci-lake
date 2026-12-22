"""Execute the bugsigdb models and their .test.sql files on a small signatures table."""

from pathlib import Path

import duckdb

from cdsci.lake.sources.bugsigdb.ingest import COLUMNS

MODELS = Path(__file__).resolve().parents[1] / "transform" / "models" / "bugsigdb"


def test_study_with_a_signatureless_experiment_stays_one_row():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS lake; CREATE SCHEMA lake.bugsigdb")
    columns = ", ".join(f"{c} VARCHAR" for c in COLUMNS.values())
    con.execute(f"CREATE TABLE lake.bugsigdb.signatures ({columns})")
    # v1.4.0 shape: an experiment with no signature is a /NA row whose signature columns are NULL
    con.execute("""
        INSERT INTO lake.bugsigdb.signatures
            (bsdb_id, study, pmid, experiment, state, metaphlan_taxon_names, ncbi_taxonomy_ids)
        VALUES
            ('bsdb:1/1/1', '1', '1', 'Experiment 1', 'Complete', 'k__A|s__B,k__A', '2|3;2'),
            ('bsdb:1/2/NA', '1', '1', 'Experiment 2', NULL, NULL, NULL)
    """)
    counts = {}
    for name in ("study", "experiment", "signature", "signature_taxon"):
        sql = (MODELS / f"{name}.sql").read_text()
        con.execute(f"CREATE TABLE lake.bugsigdb.{name} AS ({sql})")
        assert con.execute((MODELS / f"{name}.test.sql").read_text()).fetchall() == []
        counts[name] = con.execute(f"SELECT count(*) FROM lake.bugsigdb.{name}").fetchone()[0]
    assert counts == {"study": 1, "experiment": 2, "signature": 2, "signature_taxon": 2}
    states = con.execute("SELECT bsdb_id, state FROM lake.bugsigdb.signature ORDER BY 1").fetchall()
    assert states == [("bsdb:1/1/1", "Complete"), ("bsdb:1/2/NA", None)]
