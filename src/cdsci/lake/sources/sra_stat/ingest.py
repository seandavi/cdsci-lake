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

Not ``upsert``: a snapshot replaces the tables. ``taxon_count`` is loaded in ``SHARDS``
ranges of ``acc``, each its own transaction, so a load that stops can be run again; until it
finishes, the ranges can be from two snapshots.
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
from ...connect import LAKE, lake_connect, raw_dir, replace_rows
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
    rows["taxon"] = replace_rows(
        con, f"{lake}.taxon", f"SELECT * FROM '{root}/taxonomy/*.parquet'", "tax_id"
    )
    rows["run"] = replace_rows(
        con, f"{lake}.run", f"SELECT * FROM '{root}/tax_analysis_info/*.parquet'", "acc"
    )

    con.execute(f"""CREATE OR REPLACE TEMP TABLE _label AS
        SELECT tax_id,
               (row_number() OVER (PARTITION BY tax_id ORDER BY n DESC, name, rank) - 1)::UTINYINT
               AS label_no, name, rank, n AS n_rows
        FROM (SELECT tax_id, name, rank, count(*) AS n FROM {src} GROUP BY ALL)""")
    rows["taxon_label"] = replace_rows(con, f"{lake}.taxon_label", "SELECT * FROM _label", "tax_id")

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
    if not (split / "DONE").exists():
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
        (split / "DONE").touch()

    rows["taxon_count"] = 0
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
        n = replace_rows(con, f"{lake}.taxon_count", select, "acc, ileft, ilevel", where)
        rows["taxon_count"] += n
        _log.info("taxon_count {}/{}: {:,} rows", i + 1, len(cuts) + 1, n)

    want = con.execute(
        f"SELECT sum(num_rows) FROM parquet_file_metadata('{root}/tax_analysis/*.parquet')"
    ).fetchone()[0]
    have = con.execute(f"SELECT count(*) FROM {lake}.taxon_count").fetchone()[0]
    if not want == have == rows["taxon_count"]:
        raise RuntimeError(
            f"taxon_count: snapshot has {want:,} rows, loaded {rows['taxon_count']:,}, "
            f"table has {have:,}"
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
