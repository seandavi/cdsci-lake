"""SRA STAT → ``lake.sra_stat``: NCBI's taxon counts for every SRA run.

STAT matches each run's reads to a k-mer database and counts them per taxon (Katz et al.,
Genome Biology 2021). NCBI publishes the result as Parquet on S3, rebuilt whole.

* ``taxon_count`` — every row of ``tax_analysis`` (18.9 billion on 2026-12-25), one per run
  and taxon. Upstream has no partitions and isn't sorted by run; here it is sorted by
  ``(acc, ileft, ilevel)``. ``ilevel``/``ileft``/``iright`` place the taxon in that run's own
  tree, so they can't be rebuilt from ``taxon``.
* ``taxon_label`` — the names and ranks of ``tax_analysis``. One tax_id has up to five,
  because the taxonomy changed over the years, so a row's name is
  ``taxon_count JOIN taxon_label USING (tax_id, label_no)``.
* ``run`` — ``tax_analysis_info``: when each run was analyzed, against which database, and
  its spot counts.
* ``taxon`` — ``taxonomy``: the current tree.

Counts are k-mer matches, not abundances, and **old runs are not redone** when the database
changes: compare taxa across runs only within one ``run.dbss_mtime``.

Every table mirrors the snapshot (``upsert`` with ``prune``). ``taxon_count`` is loaded in
``SHARDS`` ranges of ``acc``, each its own transaction, so a load that stops can be run again;
until it finishes, the ranges can be from two snapshots. ``taxon_label`` only ever grows, and
a label keeps its number, so rows not reloaded yet still have the right names.
"""

from __future__ import annotations

import json
import re
import shutil
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import httpx

from ... import ops
from ...config import Settings, get_settings
from ...connect import LAKE, lake_connect, raw_dir, upsert
from ...download import download
from ...log import logger

_BUCKET = "https://sra-pub-metadata-us-east-1.s3.amazonaws.com/"
_PREFIX = "sra_tax_analysis_tool"
_PARTS = ("tax_analysis", "tax_analysis_info", "taxonomy")
SHARDS = 128
_log = logger.bind(ctx="sra_stat")


def list_snapshot() -> list[dict]:
    """The current files: ``part``, ``key``, ``modified``, ``etag``, ``size``."""
    out = []
    for part in _PARTS:
        resp = httpx.get(
            _BUCKET, params={"list-type": "2", "prefix": f"{_PREFIX}/{part}/"}, timeout=60
        )
        resp.raise_for_status()
        if "<IsTruncated>false" not in resp.text:
            raise RuntimeError(f"{part}: more than one page of files; add paging")
        out += [
            {"part": part, "key": k, "modified": m, "etag": e.replace("&quot;", ""), "size": int(z)}
            for k, m, e, z in re.findall(
                r"<Key>([^<]+)</Key><LastModified>([^<]+)</LastModified>"
                r"<ETag>([^<]+)</ETag>.*?<Size>(\d+)</Size>",
                resp.text,
            )
        ]
    return out


def local_name(key: str) -> str:
    """The ``tax_analysis`` files have no suffix and the others may end in ``.parquet.gz``;
    all are plain Parquet."""
    return key.rsplit("/", 1)[-1].removesuffix(".gz").removesuffix(".parquet") + ".parquet"


def download_snapshot(settings: Settings | None = None) -> Path:
    """Download the current snapshot to ``raw/sra_stat/<date>``; returns that folder.

    ``listing.json`` is written first and is what every file is checked against. NCBI
    replaces the files at each rebuild, so a download that spans one fails on a missing
    key; delete the folder and start again.
    """
    files = list_snapshot()
    version = max(f["modified"] for f in files if f["part"] == "tax_analysis")[:10]
    root = raw_dir("sra_stat", settings) / version
    root.mkdir(exist_ok=True)
    listing = root / "listing.json"
    if not listing.exists():
        listing.write_text(json.dumps(files, indent=1))
    files = json.loads(listing.read_text())

    def fetch(f: dict) -> None:
        path = download(_BUCKET + f["key"], root / f.get("part", f.get("t")) / local_name(f["key"]))
        if path.stat().st_size != f["size"]:
            raise RuntimeError(f"{path}: {path.stat().st_size} bytes, expected {f['size']}")

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(fetch, files))
    return root


def _exists(con: duckdb.DuckDBPyConnection, target: str) -> bool:
    return bool(con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_catalog = ? "
        "AND table_schema = ? AND table_name = ?", target.split("."),
    ).fetchone())


def label_sql(known: str | None, src: str) -> str:
    """Every (tax_id, name, rank) in ``src`` or ``known``, numbered per tax_id from 0, the
    commonest first. One in ``known`` keeps its number; new ones follow the highest."""
    new = f"SELECT tax_id, name, rank, count(*) AS n FROM {src} GROUP BY ALL"
    if known is None:
        known = "(SELECT 0 AS tax_id, 0 AS label_no, '' AS name, '' AS rank WHERE false)"
    return f"""
        SELECT tax_id, label_no::UTINYINT AS label_no, name, rank FROM {known}
        UNION ALL
        SELECT tax_id, (coalesce(top, -1) + row_number() OVER (
                   PARTITION BY tax_id ORDER BY n DESC, name, rank))::UTINYINT, name, rank
        FROM ({new}) f
        LEFT JOIN (SELECT tax_id, max(label_no)::INTEGER AS top FROM {known} GROUP BY 1)
             USING (tax_id)
        WHERE NOT EXISTS (SELECT 1 FROM {known} k WHERE k.tax_id = f.tax_id
                          AND k.name IS NOT DISTINCT FROM f.name
                          AND k.rank IS NOT DISTINCT FROM f.rank)"""


def bounds(con: duckdb.DuckDBPyConnection, shards: int) -> list[str]:
    """The first run of each shard after the first, splitting ``_run`` evenly."""
    return [
        r[0]
        for r in con.execute(
            "SELECT min(acc) FROM (SELECT acc, ntile(?) OVER (ORDER BY acc) AS n FROM _run) "
            "GROUP BY n HAVING n > 1 ORDER BY 1",
            [shards],
        ).fetchall()
    ]


def land(
    con: duckdb.DuckDBPyConnection, root: Path, *, schema: str = "sra_stat", shards: int = SHARDS
) -> dict[str, int]:
    """Load the snapshot in ``root``; rows by table. Raises if ``taxon_count`` doesn't end up
    with exactly the snapshot's rows."""
    lake = f"{LAKE}.{schema}"
    src = f"read_parquet('{root}/tax_analysis/*.parquet')"
    rows = {}
    rows["taxon"] = upsert(
        con, f"{lake}.taxon", f"SELECT * FROM '{root}/taxonomy/*.parquet'", "tax_id", prune="true"
    )
    rows["run"] = upsert(
        con, f"{lake}.run", f"SELECT * FROM '{root}/tax_analysis_info/*.parquet'", "acc",
        prune="true",
    )

    known = f"{lake}.taxon_label" if _exists(con, f"{lake}.taxon_label") else None
    con.execute(f"CREATE OR REPLACE TEMP TABLE _label AS {label_sql(known, src)}")
    rows["taxon_label"] = upsert(
        con, f"{lake}.taxon_label", "SELECT * FROM _label", ["tax_id", "label_no"]
    )

    # Split into acc ranges on local disk in one pass, then load a range at a time. A run
    # that `run` doesn't have yet gets its range from the bounds.
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE _run AS SELECT DISTINCT acc "
        f"FROM '{root}/tax_analysis_info/*.parquet'"
    )
    cuts = bounds(con, shards)
    cut_list = "[" + ", ".join(f"'{c}'" for c in cuts) + "]::VARCHAR[]"
    shard_of = f"len(list_filter({cut_list}, b -> b <= {{}}))"
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE _shard AS "
        f"SELECT acc, {shard_of.format('acc')} AS shard FROM _run"
    )
    split = root / f"split-{shards}"
    # A split left by a load that stopped is reused only if its label numbers are this lake's.
    done, labels = split / "DONE", str(con.execute(
        "SELECT sum(hash(tax_id, label_no, name, rank)) FROM _label").fetchone()[0])
    if not (done.exists() and done.read_text() == labels):
        shutil.rmtree(split, ignore_errors=True)
        con.execute(f"""COPY (
            SELECT c.acc, c.tax_id, l.label_no, c.total_count, c.self_count,
                   c.ilevel::UTINYINT AS ilevel,
                   c.ileft::INTEGER AS ileft, c.iright::INTEGER AS iright,
                   coalesce(s.shard, {shard_of.format("c.acc")}) AS shard
            FROM {src} c LEFT JOIN _shard s USING (acc)
            JOIN _label l ON l.tax_id = c.tax_id AND l.name IS NOT DISTINCT FROM c.name
                         AND l.rank IS NOT DISTINCT FROM c.rank
        ) TO '{split}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (shard))""")
        done.write_text(labels)

    target = f"{lake}.taxon_count"
    if not _exists(con, target):  # here, not in upsert, so that every insert is sorted
        with ops.active_run().attribute("create taxon_count"):
            con.execute(
                f"CREATE TABLE {target} (acc VARCHAR, tax_id INTEGER, label_no UTINYINT, "
                "total_count BIGINT, self_count BIGINT, ilevel UTINYINT, ileft INTEGER, "
                "iright INTEGER)"
            )
            con.execute(f"ALTER TABLE {target} SET SORTED BY (acc, ileft, ilevel)")
    for i in range(len(cuts) + 1):
        where = (
            " AND ".join(
                ([f"acc >= '{cuts[i - 1]}'"] if i else [])
                + ([f"acc < '{cuts[i]}'"] if i < len(cuts) else [])
            )
            or "true"
        )
        files = split / f"shard={i}"
        select = (
            f"SELECT * FROM read_parquet('{files}/*.parquet', hive_partitioning = false)"
            if files.exists()
            else f"SELECT * FROM {lake}.taxon_count WHERE false"
        )
        rows["taxon_count"] = upsert(con, target, select, ["acc", "tax_id"], prune=where,
                                     prune_by_key=True)
        _log.info("taxon_count {}/{}: {:,} rows", i + 1, len(cuts) + 1, rows["taxon_count"])

    want = con.execute(
        f"SELECT sum(num_rows) FROM parquet_file_metadata('{root}/tax_analysis/*.parquet')"
    ).fetchone()[0]
    if rows["taxon_count"] != want:
        raise RuntimeError(
            f"taxon_count: snapshot has {want:,} rows, table has {rows['taxon_count']:,}"
        )
    shutil.rmtree(split)
    return rows


def ingest(
    *, file: str | None = None, schema: str = "sra_stat", settings: Settings | None = None
) -> dict:
    """Download the current snapshot (unless ``file`` is a downloaded one's folder) and load it."""
    s = settings or get_settings()
    root = Path(file) if file else download_snapshot(s)
    con = lake_connect(s)
    try:
        with ops.run(
            con, source="sra_stat", target=f"{LAKE}.{schema}.taxon_count", version=root.name
        ) as r:
            rows = land(con, root, schema=schema)
            r.rows = rows["taxon_count"]
    finally:
        con.close()
    return {**r.summary(), "tables": rows}
