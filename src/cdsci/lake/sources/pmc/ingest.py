"""Ingest BioC-PMC full text into ``pmc.documents`` + ``pmc.passages``.

Bulk = per-PMCID-range tarballs at the BioC-PMC FTP (``PMC{range}XXXXX_json_unicode
.tar.gz``); each tarball holds one BioC *collection* JSON per article (the inner
files are named ``.xml`` but the content is JSON). The whole json-unicode set is
~130 GB / ~6M articles, so we process **one range at a time** to bound local disk.

Per range (medallion, ADR-0012):
1. **download** the tarball.
2. **stream → NDJSON** (Python ``tarfile``; one compact collection per line).
3. **materialize** a bronze Parquet ``(pmcid, record)`` (a per-range transient).
4. **curate** two normalized silver tables from it, both keyed off ``pmcid``:
   * ``pmc.documents`` — one row per article (pmid/doi/license/title/n_passages).
   * ``pmc.passages`` — one row per BioC passage (the full text, exploded out of
     the nested ``record`` into ``(pmcid, passage_index)`` rows). The one-to-many
     ``documents`` → ``passages`` relationship replaces the old flat ``fulltext``
     table that carried the whole BioC ``record`` as a nested blob.
Then delete the local tarball + NDJSON and move to the next range.

A new BioC-PMC release is loaded with ``mode="replace"`` (:func:`replace_range`):
each range replaces its articles in one snapshot and is recorded in
``pmc.release_manifest``. See ``docs/design/pmc.md`` for the procedure.
"""

from __future__ import annotations

import functools
import gzip
import hashlib
import json
import re
import tarfile
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from pathlib import Path

import duckdb
import httpx

from ... import ops
from ...config import Settings, get_settings
from ...connect import LAKE, csv_source, lake_connect, raw_dir, upsert
from ...download import download
from ...log import logger

_DOCUMENTS = "documents"
_PASSAGES = "passages"
_MANIFEST = "release_manifest"
_RANGE = re.compile(r"PMC(\d+)XXXXX_")
_PMC_NUM = "TRY_CAST(substr(pmcid, 4) AS BIGINT)"  # 'PMC1790863' -> 1790863 (pmcid normalized)


def normalize_pmcid(pmcid: str) -> str:
    """``PMC``-prefixed form of a BioC document id.

    BioC-PMC gives author manuscripts their PMCID without the prefix
    (``'10641257'`` is PMC10641257); the 2026-06 load stored ~840k of them bare.
    """
    return pmcid if pmcid.startswith("PMC") else f"PMC{pmcid}"


_PMCID = re.compile(r"PMC\d+")


def article_pmcid(doc_id: object, member_name: str) -> str | None:
    """The article's PMCID: the BioC document id, else the tarball member's name.

    The October 2026 release has ~200k documents whose id is the literal
    ``"unknown"`` (all of ``PMC135XXXXX``); their member is still named
    ``PMC13500019.xml``. None when neither names a PMCID.
    """
    if isinstance(doc_id, str) and doc_id:
        pmcid = normalize_pmcid(doc_id)
        if _PMCID.fullmatch(pmcid):
            return pmcid
    stem = normalize_pmcid(Path(member_name).name.removesuffix(".xml"))
    return stem if _PMCID.fullmatch(stem) else None

_DOC = "$.documents[0]"
_P0 = f"{_DOC}.passages[0]"

_log = logger.bind(ctx="pmc")


def list_ranges(settings: Settings | None = None) -> list[str]:
    """Return the json-unicode tarball filenames available on the BioC-PMC FTP."""
    s = settings or get_settings()
    html = httpx.get(s.biocpmc_ftp, timeout=60, follow_redirects=True).text
    pattern = rf"PMC\d+XXXXX_{re.escape(s.biocpmc_variant)}\.tar\.gz"
    found = sorted(set(re.findall(pattern, html)))
    _log.info("discovered {} json-unicode range tarballs on the BioC-PMC FTP", len(found))
    return found


def download_range(filename: str, settings: Settings | None = None) -> Path:
    """Download one range tarball to the raw layer (resumable)."""
    s = settings or get_settings()
    _log.info("downloading range {}", filename)
    path = download(s.biocpmc_ftp + filename, raw_dir("pmc", s) / filename)
    _log.info("downloaded {} ({:.1f} GB)", filename, path.stat().st_size / 1024**3)
    return path


def tar_to_ndjson(
    tar_path: Path, ndjson_path: Path, *, unparsed: list[str] | None = None
) -> int:
    """Stream a BioC tarball → gzipped NDJSON (one compact BioC collection per line).

    Gzip keeps the transient extract ~4 GB/range instead of ~20 GB; DuckDB reads
    ``.ndjson.gz`` directly. The article id is :func:`article_pmcid`, written back
    into the record. A member that isn't valid JSON or has no PMCID is skipped
    rather than aborting the range; pass ``unparsed`` to collect those
    members' names (``PMC123.xml``) so a replace can keep the old copy of them.
    Some tarballs list a member twice; the first copy of each PMCID wins.
    """
    n = 0
    skipped = 0
    dupes = 0
    fixed = 0
    seen: set[str] = set()
    # compresslevel=1: gzip's default 9 was ~60% of a range's wall time (25 min
    # per range in 2026-12); the file is a transient, read once.
    opener = (functools.partial(gzip.open, compresslevel=1)
              if str(ndjson_path).endswith(".gz") else open)
    with tarfile.open(tar_path, "r:gz") as tf, opener(ndjson_path, "wt") as out:
        for member in tf:
            if not member.isfile():
                continue
            fh = tf.extractfile(member)
            if fh is None:
                continue
            try:
                obj = json.loads(fh.read())
                doc = obj["documents"][0]
                pmcid = article_pmcid(doc.get("id"), member.name)
                if pmcid is None:
                    raise ValueError("no PMCID in the document id or the member name")
                if doc.get("id") != pmcid:
                    fixed += 1
                    doc["id"] = pmcid  # materialize_raw keys the bronze on this
            except (ValueError, UnicodeDecodeError, KeyError, IndexError, TypeError,
                    AttributeError):
                skipped += 1
                if unparsed is not None:
                    unparsed.append(Path(member.name).name)
                continue
            if pmcid in seen:
                dupes += 1
                continue
            seen.add(pmcid)
            out.write(json.dumps(obj, separators=(",", ":")) + "\n")
            n += 1
    _log.info("streamed {} → {} articles ({} malformed, {} duplicate pmcids skipped, "
              "{} ids taken from the member name or prefixed)", tar_path.name, n, skipped,
              dupes, fixed)
    return n


def materialize_raw(con: duckdb.DuckDBPyConnection, ndjson: Path | str) -> Path:
    """Bronze: compact Parquet ``(pmcid, record)`` from the NDJSON extract.

    ``pmcid`` is always ``PMC``-prefixed (:func:`normalize_pmcid`); ``record`` is
    the collection as published.
    """
    ndjson = Path(ndjson)
    base = ndjson.name
    for suffix in (".ndjson.gz", ".ndjson", ".gz"):
        if base.endswith(suffix):
            base = base[: -len(suffix)]
            break
    raw = ndjson.with_name(base + ".parquet")
    con.execute(
        f"""
        COPY (
            SELECT CASE WHEN json_extract_string(json, '{_DOC}.id') LIKE 'PMC%'
                        THEN json_extract_string(json, '{_DOC}.id')
                        ELSE 'PMC' || json_extract_string(json, '{_DOC}.id') END AS pmcid,
                   CAST(json AS VARCHAR) AS record
            FROM read_json_objects('{ndjson}')
            WHERE json_extract_string(json, '{_DOC}.id') IS NOT NULL
        ) TO '{raw}' (FORMAT parquet);
        """
    )
    _log.info("materialized bronze {} ({:.1f} GB)", raw.name, raw.stat().st_size / 1024**3)
    return raw


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _documents_sql(src: str, snapshot: str, limit: int | None) -> str:
    """One row per article: crosswalk ids + document-level metadata (no passages)."""
    limit_sql = f" LIMIT {int(limit)}" if limit else ""
    return f"""
        SELECT
            pmcid,
            TRY_CAST(json_extract_string(record, '{_P0}.infons."article-id_pmid"') AS BIGINT) AS pmid,
            json_extract_string(record, '{_P0}.infons."article-id_doi"')  AS doi,
            json_extract_string(record, '{_DOC}.infons.license')          AS license,
            json_extract_string(record, '{_P0}.text')                     AS title,
            json_array_length(json_extract(record, '{_DOC}.passages'))    AS n_passages,
            CAST({_sql_str(snapshot)} AS VARCHAR)                         AS snapshot_version
        FROM read_parquet({src}){limit_sql}
    """


def _passages_sql(
    src: str, snapshot: str, limit: int | None, *, batch: tuple[int, int] | None = None
) -> str:
    """One row per BioC passage, exploded from the nested ``record`` array.

    ``passages`` is cast to a list of JSON values, then zipped against its index
    range so each passage becomes ``(pmcid, passage_index)`` — the composite key.
    The full passage ``infons`` is kept as JSON so nothing passage-level is lost.

    ``batch=(i, n)`` restricts the **bronze read** to the ``i``-th of ``n`` pmcid
    shards (``hash(pmcid) % n = i``). Filtering before the unnest is what bounds
    peak memory: only 1/n of the range's documents are exploded per pass, so the
    passages spill stays a fraction of the whole-range explosion.
    """
    where = []
    if batch is not None:
        i, n = batch
        where.append(f"(hash(pmcid) % {int(n)}) = {int(i)}")
    where_sql = (" WHERE " + " AND ".join(where)) if where else ""
    limit_sql = f" LIMIT {int(limit)}" if limit else ""
    return f"""
        WITH docs AS (
            SELECT
                pmcid,
                CAST(json_extract(record, '{_DOC}.passages') AS JSON[]) AS passages
            FROM read_parquet({src}){where_sql}{limit_sql}
        ),
        exploded AS (
            SELECT
                pmcid,
                unnest(range(0, len(passages))) AS passage_index,
                unnest(passages)                AS passage
            FROM docs
        )
        SELECT
            pmcid,
            passage_index,
            TRY_CAST(json_extract_string(passage, '$.offset') AS BIGINT) AS passage_offset,
            json_extract_string(passage, '$.infons.section_type')        AS section_type,
            json_extract_string(passage, '$.infons.type')                AS passage_type,
            json_extract_string(passage, '$.text')                       AS text,
            json_extract(passage, '$.infons')                            AS infons,
            CAST({_sql_str(snapshot)} AS VARCHAR)                        AS snapshot_version
        FROM exploded
    """


def _ensure_table(con: duckdb.DuckDBPyConnection, target: str, source_sql: str) -> None:
    """Create ``target`` (and its schema) with ``source_sql``'s columns if absent."""
    catalog, schema, _ = target.split(".")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema};")
    con.execute(f"CREATE TABLE IF NOT EXISTS {target} AS SELECT * FROM ({source_sql}) WHERE false;")


def _load(
    con: duckdb.DuckDBPyConnection,
    target: str,
    source_sql: str,
    key: list[str],
    *,
    mode: str,
) -> int:
    """Dispatch one table load to MERGE-upsert (idempotent) or append-INSERT (bulk).

    ``mode="merge"`` (default) MERGE-upserts on ``key`` — for incrementals/re-runs.
    ``mode="append"`` INSERTs without reading the target — for the initial bulk,
    whose PMCID ranges are disjoint, so a MERGE's whole-table read (growing to
    hundreds of GB by the last range) is pure waste. Append returns rows written
    this call (no full-table count, which would re-read the growing table from R2).
    """
    if mode == "merge":
        return upsert(con, target, source_sql, key, exclude_change_cols=["snapshot_version"])
    if mode != "append":
        raise ValueError(f"mode must be 'merge' or 'append', got {mode!r}")
    _ensure_table(con, target, source_sql)
    return con.execute(f"INSERT INTO {target} SELECT * FROM ({source_sql});").fetchone()[0]


def curate(
    con: duckdb.DuckDBPyConnection,
    raw_parquet: Path | str,
    *,
    schema: str = "pmc",
    snapshot: str = "bulk",
    limit: int | None = None,
    mode: str = "merge",
    passage_batches: int = 1,
    run: ops.Run | None = None,
) -> dict:
    """Load ``pmc.documents`` + ``pmc.passages`` from one bronze Parquet.

    Both tables are derived from the same bronze ``(pmcid, record)``: ``documents``
    is one row per article (key ``pmcid``); ``passages`` explodes the nested BioC
    passages into one row each (key ``(pmcid, passage_index)``). Returns the row
    counts keyed by table. See :func:`_load` for ``mode`` semantics.

    ``passage_batches`` > 1 (append mode only) splits the passages explosion into
    that many pmcid shards, each its own INSERT — a spill-reduction lever for the
    bulk load (peak memory ≈ whole-range / passage_batches). Default 1 is the
    original single-INSERT behavior; each shard is a separate snapshot.

    ``run`` (the live :class:`ops.Run`) makes each write a **self-describing**
    snapshot via :meth:`ops.Run.attribute` (ADR-0007); without it the writes run
    unattributed (the original behavior, used by tests).
    """
    def attr(op: str):
        return run.attribute(op) if run is not None else nullcontext()

    src = csv_source(str(raw_parquet))
    with attr("documents"):
        documents = _load(
            con,
            f"{LAKE}.{schema}.{_DOCUMENTS}",
            _documents_sql(src, snapshot, limit),
            ["pmcid"],
            mode=mode,
        )
    _log.info("documents: {:,} rows ({} mode)", documents, mode)

    target = f"{LAKE}.{schema}.{_PASSAGES}"
    if mode == "append" and passage_batches > 1:
        passages = 0
        for i in range(passage_batches):
            with attr(f"passages.shard{i + 1}/{passage_batches}"):
                n = _load(
                    con, target,
                    _passages_sql(src, snapshot, limit, batch=(i, passage_batches)),
                    ["pmcid", "passage_index"], mode=mode,
                )
            passages += n
            _log.info("passages shard {}/{}: {:,} rows (cumulative {:,})",
                      i + 1, passage_batches, n, passages)
    else:
        with attr("passages"):
            passages = _load(con, target, _passages_sql(src, snapshot, limit),
                             ["pmcid", "passage_index"], mode=mode)
        _log.info("passages: {:,} rows ({} mode)", passages, mode)
    return {"documents": documents, "passages": passages}


# --- Release reloads (mode="replace", cdsci-lake#175) ---


def range_bounds(filename: str, all_ranges: list[str]) -> tuple[int, int | None]:
    """The numeric PMCID interval ``[lo, hi)`` a range tarball is named for.

    ``PMC030XXXXX`` starts at PMC3000000 and ends where the next listed range
    starts; the last range is open-ended. The tarballs don't respect these bounds
    exactly (some PMCIDs ship in two tarballs), which is why :func:`replace_range`
    also deletes by the PMCIDs actually present.
    """
    def start(name: str) -> int:
        m = _RANGE.search(name)
        if m is None:
            raise ValueError(f"not a BioC-PMC range tarball: {name!r}")
        return int(m.group(1)) * 100_000

    lo = start(filename)
    later = sorted(x for x in map(start, all_ranges) if x > lo)
    return lo, (later[0] if later else None)


def release_md5s(settings: Settings | None = None) -> dict[str, str]:
    """``{tarball: md5}`` from the FTP's ``sum`` file (the release's only manifest)."""
    s = settings or get_settings()
    text = httpx.get(s.biocpmc_ftp + "sum", timeout=60, follow_redirects=True).text
    return {name: md5 for md5, name in (ln.split() for ln in text.splitlines() if ln.strip())}


def _md5(path: Path) -> str:
    h = hashlib.md5()  # noqa: S324 -- integrity check against the publisher's MD5, not security
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 24), b""):
            h.update(chunk)
    return h.hexdigest()


def _fetch_verified(filename: str, md5: str | None, settings: Settings) -> Path:
    """Download a range tarball and check it against the release MD5.

    A cached tarball from an earlier release (or a torn download) fails the check,
    is deleted, and is fetched once more; a second mismatch aborts the range.
    """
    for _ in range(2):
        tar = download_range(filename, settings)
        if md5 is None or _md5(tar) == md5:
            return tar
        _log.warning("{} does not match the release MD5 {}; re-downloading", filename, md5)
        tar.unlink()
    raise RuntimeError(f"{filename}: MD5 mismatch after re-download")


@contextmanager
def _one_snapshot(
    con: duckdb.DuckDBPyConnection, run: ops.Run | None, op: str
) -> Iterator[None]:
    """One transaction = one snapshot: attributed under ``run``, plain otherwise."""
    if run is not None:
        with run.attribute(op):
            yield
        return
    con.execute("BEGIN;")
    try:
        yield
    except BaseException:
        con.execute("ROLLBACK;")
        raise
    con.execute("COMMIT;")


_MANIFEST_SQL = """
    SELECT CAST(NULL AS VARCHAR) AS pmcid, CAST(NULL AS VARCHAR) AS snapshot_version,
           CAST(NULL AS VARCHAR) AS source_range, CAST(NULL AS VARCHAR) AS tarball_md5
"""


def _table_exists(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    return con.execute(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?",
        [LAKE, schema, table],
    ).fetchone() is not None


def record_prior_releases(
    con: duckdb.DuckDBPyConnection, *, schema: str = "pmc", run: ops.Run | None = None
) -> int:
    """Add each release still in ``documents`` but not yet in the manifest.

    Run before a reload replaces it, so the outgoing release's article list
    survives in ``release_manifest`` (``source_range``/``tarball_md5`` unknown for
    a release loaded before the manifest existed). Returns the rows added.
    """
    if not _table_exists(con, schema, _DOCUMENTS):
        return 0
    docs, manifest = f"{LAKE}.{schema}.{_DOCUMENTS}", f"{LAKE}.{schema}.{_MANIFEST}"
    _ensure_table(con, manifest, _MANIFEST_SQL)
    missing = f"""
        snapshot_version NOT IN (
            SELECT DISTINCT snapshot_version FROM {manifest} WHERE snapshot_version IS NOT NULL
        )
    """
    if not con.execute(f"SELECT count(*) FROM {docs} WHERE {missing}").fetchone()[0]:
        return 0
    with _one_snapshot(con, run, "release_manifest.backfill"):
        n = con.execute(
            f"INSERT INTO {manifest} SELECT DISTINCT pmcid, snapshot_version, NULL, NULL "
            f"FROM {docs} WHERE {missing}"
        ).fetchone()[0]
    _log.info("release_manifest: recorded {:,} articles of releases loaded before it", n)
    return n


def replace_range(
    con: duckdb.DuckDBPyConnection,
    raw_parquet: Path | str,
    *,
    release: str,
    range_name: str,
    bounds: tuple[int, int | None],
    md5: str | None = None,
    keep: list[str] | None = None,
    schema: str = "pmc",
    passage_batches: int = 1,
    run: ops.Run | None = None,
) -> dict:
    """Replace one range's articles with ``release``'s copy, in one snapshot.

    Deletes from ``documents`` + ``passages`` every row that is either
    (a) a PMCID present in this tarball, whichever range or release loaded it, or
    (b) an older release's row inside this range's PMCID interval ``bounds``
    (articles the new release dropped); then appends the tarball's rows tagged
    ``snapshot_version=release`` and records them in ``release_manifest``.

    (a) also removes PMCIDs an earlier range of the same release shipped, so the
    last range to carry a PMCID wins and the key stays unique (cdsci-lake#174).
    Re-running a range is a no-op in effect: its own earlier rows match (a).

    ``keep`` lists PMCIDs the tarball carries but that could not be parsed: their
    old rows survive (b), so a corrupt member never turns into a silent deletion.
    """
    src = csv_source(str(raw_parquet))
    rel = _sql_str(release)
    lo, hi = bounds
    in_range = f"{_PMC_NUM} >= {int(lo)}" + (f" AND {_PMC_NUM} < {int(hi)}" if hi else "")
    if keep:
        in_range += f" AND pmcid NOT IN ({', '.join(_sql_str(p) for p in keep)})"
    stale = (
        f"pmcid IN (SELECT pmcid FROM _pmc_new) "
        f"OR (snapshot_version <> {rel} AND {in_range})"
    )
    docs, passages, manifest = (
        f"{LAKE}.{schema}.{t}" for t in (_DOCUMENTS, _PASSAGES, _MANIFEST)
    )
    # Temp table before BEGIN: a transaction may write to one database only.
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE _pmc_new AS "
        f"SELECT DISTINCT pmcid FROM read_parquet({src}) WHERE pmcid IS NOT NULL"
    )
    with _one_snapshot(con, run, f"replace {range_name}"):
        _ensure_table(con, docs, _documents_sql(src, release, None))
        _ensure_table(con, passages, _passages_sql(src, release, None))
        _ensure_table(con, manifest, _MANIFEST_SQL)
        removed_docs = con.execute(f"DELETE FROM {docs} WHERE {stale}").fetchone()[0]
        removed_passages = con.execute(f"DELETE FROM {passages} WHERE {stale}").fetchone()[0]
        con.execute(
            f"DELETE FROM {manifest} WHERE snapshot_version = {rel} "
            "AND (source_range = ? OR pmcid IN (SELECT pmcid FROM _pmc_new))",
            [range_name],
        )
        counts = curate(con, raw_parquet, schema=schema, snapshot=release, mode="append",
                        passage_batches=passage_batches, run=run)
        con.execute(
            f"INSERT INTO {manifest} SELECT pmcid, {rel}, ?, ? FROM _pmc_new",
            [range_name, md5],
        )
    con.execute("DROP TABLE _pmc_new;")
    _log.info("replaced {}: -{:,}/+{:,} documents, -{:,}/+{:,} passages",
              range_name, removed_docs, counts["documents"], removed_passages, counts["passages"])
    return {**counts, "removed_documents": removed_docs, "removed_passages": removed_passages}


def check_release(con: duckdb.DuckDBPyConnection, release: str, *, schema: str = "pmc") -> dict:
    """Post-reload invariants; every count must be 0.

    Key uniqueness of ``documents`` (``pmcid``) and ``passages``
    (``pmcid, passage_index``), every ``pmcid`` a ``PMC<digits>`` (a placeholder
    id such as ``"unknown"`` would collapse many articles into one), and no rows
    left from another release.
    """
    docs, passages = f"{LAKE}.{schema}.{_DOCUMENTS}", f"{LAKE}.{schema}.{_PASSAGES}"
    rel = _sql_str(release)
    dup = "SELECT count(*) FROM (SELECT 1 FROM {t} GROUP BY {k} HAVING count(*) > 1)"
    return {
        "duplicate_documents": con.execute(dup.format(t=docs, k="pmcid")).fetchone()[0],
        "duplicate_passages": con.execute(
            dup.format(t=passages, k="pmcid, passage_index")
        ).fetchone()[0],
        "invalid_pmcids": con.execute(
            f"SELECT count(*) FROM {docs} WHERE NOT regexp_full_match(pmcid, 'PMC[0-9]+')"
        ).fetchone()[0],
        "stale_documents": con.execute(
            f"SELECT count(*) FROM {docs} WHERE snapshot_version IS DISTINCT FROM {rel}"
        ).fetchone()[0],
        "stale_passages": con.execute(
            f"SELECT count(*) FROM {passages} WHERE snapshot_version IS DISTINCT FROM {rel}"
        ).fetchone()[0],
    }


def ingest(
    *,
    ranges: list[str] | None = None,
    file: str | None = None,
    schema: str = "pmc",
    snapshot: str = "bulk",
    limit: int | None = None,
    mode: str = "merge",
    keep_raw: bool = False,
    passage_batches: int = 1,
    settings: Settings | None = None,
) -> dict:
    """Load BioC-PMC into ``pmc.documents`` + ``pmc.passages``, one range at a time.

    ``ranges`` selects tarball filenames (default: all json-unicode ranges).
    ``mode``:

    * ``"replace"`` -- load a new BioC-PMC **release** (``snapshot`` = its label,
      e.g. ``2026-10``): each range replaces its articles in one snapshot
      (:func:`replace_range`). Tarballs are checked against the FTP ``sum`` MD5s;
      a full run records progress in the ``release:<schema>/<snapshot>``
      watermark, so re-running it resumes after the last finished range. A full run (no ``ranges``) ends with
      :func:`check_release` and fails if any invariant is violated.
    * ``"append"`` -- the initial disjoint-range bulk (no target reads).
    * ``"merge"`` -- MERGE-upsert, for incrementals.

    ``file`` loads a single local NDJSON/Parquet (append/merge only). Local
    transients are deleted after each range unless ``keep_raw``.
    """
    s = settings or get_settings()
    replace = mode == "replace"
    if replace and (file or snapshot == "bulk"):
        raise ValueError("mode='replace' needs ranges (not file=) and a release snapshot label")
    con = lake_connect(s)
    summary: dict = {
        "schema": f"{LAKE}.{schema}",
        "ranges": [],
        "documents": 0,
        "passages": 0,
    }
    try:
        with ops.run(con, source="pmc", target=f"{LAKE}.{schema}", version=snapshot) as r:
            if file:
                _log.info("loading single file {} (mode={}, schema={})", file, mode, schema)
                raw = Path(file) if str(file).endswith(".parquet") else materialize_raw(con, file)
                counts = curate(con, raw, schema=schema, snapshot=snapshot, limit=limit,
                                mode=mode, passage_batches=passage_batches, run=r)
                summary["documents"] += counts["documents"]
                summary["passages"] += counts["passages"]
                summary["ranges"].append(Path(file).name)
            else:
                available = list_ranges(s)
                todo = ranges if ranges is not None else available
                mark = f"release:{schema}/{snapshot}"
                md5s: dict[str, str] = {}
                if replace:
                    md5s = release_md5s(s)
                    unverifiable = [f for f in todo if f not in md5s]
                    if unverifiable:
                        raise RuntimeError(f"no release MD5 in the FTP sum file for {unverifiable}")
                    record_prior_releases(con, schema=schema, run=r)
                    done = ops.get_watermark(con, "pmc", mark)
                    if ranges is None and done:
                        todo = [f for f in todo if f > done]
                        _log.info("resuming {} after {} ({} ranges left)", snapshot, done, len(todo))
                _log.info("loading {} range(s) into {}.{} (mode={}, passage_batches={})",
                          len(todo), LAKE, schema, mode, passage_batches)
                for idx, filename in enumerate(todo, 1):
                    _log.info("=== range {}/{}: {} ===", idx, len(todo), filename)
                    tar = (_fetch_verified(filename, md5s[filename], s) if replace
                           else download_range(filename, s))
                    ndjson = raw_dir("pmc", s) / (filename.replace(".tar.gz", ".ndjson.gz"))
                    unparsed: list[str] = []
                    n_files = tar_to_ndjson(tar, ndjson, unparsed=unparsed)
                    raw = materialize_raw(con, ndjson)
                    if replace:
                        keep = [normalize_pmcid(m.removesuffix(".xml")) for m in unparsed]
                        if any(not re.fullmatch(r"PMC\d+", k) for k in keep):
                            raise RuntimeError(f"{filename}: unparsed members {unparsed} don't "
                                               "name a PMCID; can't tell which rows to keep")
                        counts = replace_range(
                            con, raw, release=snapshot, range_name=filename,
                            bounds=range_bounds(filename, available), md5=md5s[filename],
                            keep=keep, schema=schema, passage_batches=passage_batches, run=r,
                        )
                        if ranges is None:
                            # Only a full run walks the ranges in order, so only it may
                            # advance the resume cursor (a subset would skip the gaps).
                            ops.set_watermark(con, "pmc", mark, filename, run_id=r.run_id)
                    else:
                        counts = curate(con, raw, schema=schema, snapshot=snapshot, limit=limit,
                                        mode=mode, passage_batches=passage_batches, run=r)
                    summary["documents"] += counts["documents"]
                    summary["passages"] += counts["passages"]
                    summary["ranges"].append({"file": filename, "articles": n_files, **counts})
                    _log.success(
                        "range {}/{} done: {} → documents={:,} passages={:,} "
                        "(running totals documents={:,} passages={:,})",
                        idx, len(todo), filename, counts["documents"], counts["passages"],
                        summary["documents"], summary["passages"],
                    )
                    if not keep_raw:
                        # The tarball is re-downloadable for the current release and
                        # pmc.passages keeps every passage's text + infons, so the
                        # local tarball / NDJSON / bronze Parquet are transient --
                        # delete per range so disk stays ~one range, not 23 x 7 GB.
                        tar.unlink(missing_ok=True)
                        ndjson.unlink(missing_ok=True)
                        raw.unlink(missing_ok=True)
                if replace and ranges is None:
                    checks = check_release(con, snapshot, schema=schema)
                    summary["checks"] = checks
                    if any(checks.values()):
                        raise RuntimeError(f"pmc release {snapshot} failed its checks: {checks}")
                    _log.success("release {} passes its checks: {}", snapshot, checks)
            for table in (_DOCUMENTS, _PASSAGES) + ((_MANIFEST,) if replace else ()):
                ops.register_asset(con, ref=f"{LAKE}.{schema}.{table}", writer=r.writer,
                                   asset_type="lake_table", name=f"{schema}.{table}",
                                   current_version=snapshot)
            r.rows = summary["documents"] + summary["passages"]
    finally:
        con.close()
    return {**r.summary(), **summary}
