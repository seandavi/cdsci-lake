"""Sandpiper → ``lake.sandpiper``: SingleM community profiles of public metagenomes.

Woodcroft et al., Nature Biotechnology 2025. One Zenodo record per release:

* ``profile`` — ``(run, reference, taxonomy, coverage)``. "Unfilled condensed": ``coverage``
  is what was assigned to exactly that taxon, **not including its descendants**, so sum over
  ``starts_with(taxonomy, ...)`` for a clade. ``reference`` is the taxonomy used, ``gtdb`` or
  ``globdb``; the same runs are profiled against both, so always filter on it.
* ``run_summary`` — coverage, prokaryotic fraction, genome size and warnings per run.
* ``run_location`` — latitude, longitude, depth, temperature and date, parsed from metadata.

``kingfisher_metadata`` is downloaded but not loaded: it is BioSample attributes, which
``omicidx`` has. Every table mirrors the newest release;
``snapshot_version`` is the release in which a row last changed.
License: CC BY 4.0.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb

from ... import ops
from ...config import Settings, get_settings
from ...connect import LAKE, lake_connect, raw_dir, upsert
from ...download import download, get_json

_NULL = "nullstr = ''"
_PROFILE = {"sample": "VARCHAR", "coverage": "DOUBLE", "taxonomy": "VARCHAR"}
_SUMMARY = {
    "sample": "VARCHAR",
    "root_coverage": "DOUBLE",
    "species_coverage": "DOUBLE",
    "top1_order_fraction": "DOUBLE",
    "top3_order_fraction": "DOUBLE",
    "low_complexity": "VARCHAR",
    "known_species_fraction": "DOUBLE",
    "bacterial_archaeal_bases": "DOUBLE",
    "metagenome_size": "DOUBLE",
    "singlem_prokaryotic_fraction": "DOUBLE",
    "average_bacterial_archaeal_genome_size": "DOUBLE",
    "warning": "VARCHAR",
    "prediction": "VARCHAR",
    "host_or_not": "VARCHAR",
    "organism": "VARCHAR",
}
_LOCATION = {
    "run": "VARCHAR",
    "latitude": "DOUBLE",
    "longitude": "DOUBLE",
    "depth": "DOUBLE",
    "temperature": "DOUBLE",
    "collection_year": "DOUBLE",
    "collection_month": "DOUBLE",
}


def _types(columns: dict[str, str]) -> str:
    return "{" + ", ".join(f"'{c}': '{t}'" for c, t in columns.items()) + "}"


def download_release(settings: Settings | None = None) -> Path:
    """Download the newest release to ``raw/sandpiper/<version>``, checked against Zenodo's md5s."""
    s = settings or get_settings()
    record = get_json(f"https://zenodo.org/api/records/{s.sandpiper_zenodo_concept_record}")
    root = raw_dir("sandpiper", s) / record["metadata"]["version"]
    for f in record["files"]:
        path = download(f["links"]["self"], root / f["key"])
        with path.open("rb") as fh:
            md5 = hashlib.file_digest(fh, "md5").hexdigest()
        if f["checksum"] != f"md5:{md5}":
            raise RuntimeError(f"{path}: md5 {md5}, Zenodo says {f['checksum']}")
    return root


def _one(root: Path, pattern: str) -> Path:
    found = sorted(root.glob(pattern))
    if len(found) != 1:
        raise ValueError(f"expected one {pattern} in {root}, got {[p.name for p in found]}")
    return found[0]


def land(
    con: duckdb.DuckDBPyConnection, root: Path, version: str, *, schema: str = "sandpiper"
) -> dict[str, int]:
    """Load the release in ``root``; rows by table."""
    lake = f"{LAKE}.{schema}"
    stamp = f"'{version}' AS snapshot_version"
    rows = {}
    for reference in ("gtdb", "globdb"):
        # Tab-separated, whatever the name says.
        rows["profile"] = upsert(
            con,
            f"{lake}.profile",
            f"""
            SELECT sample AS run, '{reference}' AS reference, taxonomy, coverage, {stamp}
            FROM read_csv('{_one(root, f"*.{reference}.csv.gz")}', delim = '\t', header = true,
                 quote = '', escape = '', columns = {_types(_PROFILE)})""",
            ["run", "reference", "taxonomy"],
            exclude_change_cols=["snapshot_version"],
            prune=f"reference = '{reference}'",
        )
    rows["run_summary"] = upsert(
        con,
        f"{lake}.run_summary",
        f"""
        SELECT sample AS run, * EXCLUDE (sample), {stamp}
        FROM read_csv('{_one(root, "*.per_acc_summary.csv.gz")}', header = true, {_NULL},
                      columns = {_types(_SUMMARY)})""",
        "run",
        exclude_change_cols=["snapshot_version"],
        prune="true",
    )
    rows["run_location"] = upsert(
        con,
        f"{lake}.run_location",
        f"""
        SELECT *, {stamp}
        FROM read_csv('{_one(root, "*.parsed_metadata.tsv.gz")}', delim = '\t', header = true,
                      {_NULL},
                      columns = {_types(_LOCATION)})""",
        "run",
        exclude_change_cols=["snapshot_version"],
        prune="true",
    )
    return rows


def ingest(
    *, file: str | None = None, schema: str = "sandpiper", settings: Settings | None = None
) -> dict:
    """Download the newest release (unless ``file`` is a downloaded one's folder) and load it."""
    s = settings or get_settings()
    root = Path(file) if file else download_release(s)
    con = lake_connect(s)
    try:
        with ops.run(
            con, source="sandpiper", target=f"{LAKE}.{schema}.profile", version=root.name
        ) as r:
            rows = land(con, root, root.name, schema=schema)
            r.rows = rows["profile"]
    finally:
        con.close()
    return {**r.summary(), "tables": rows}
