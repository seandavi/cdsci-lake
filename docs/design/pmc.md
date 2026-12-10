# BioC-PMC full text — design

Ingest design + the planned mining layer. Decision to load the full corpus (and
why) is ADR-0002; write semantics are ADR-0003.

## Source

- **Bulk:** `https://ftp.ncbi.nlm.nih.gov/pub/wilbur/BioC-PMC/` — 23 tarballs for
  the `json_unicode` variant as of the October 2026 release
  (`PMC{range}XXXXX_json_unicode.tar.gz`, ~4.5–7.8 GB each), plus a `sum` file of
  MD5s. Each tarball = one BioC **collection** JSON per article (inner files named
  `.xml` but the content is JSON). ~140 GB compressed, ~8.4M articles.
- **Releases.** The README says the collection is "updated 3 to 4 times a year";
  each release rebuilds every tarball and may add a range. There is no change
  list, so a release is loaded as a full replacement (see *Release reloads*).
- **Incrementals:** `…/RESTful/pmcoa.cgi/BioC_json/{PMCID|PMID}/unicode` — one
  article per call, for PMCIDs newer than the last bulk; MERGE-on-`pmcid` makes
  bulk + API top-ups idempotent.

## BioC record shape (extraction map)

```
collection.documents[0]
  .id                                  -> pmcid          ("PMC1790863")
  .infons.license                      -> license        ("CC BY")
  .passages[0].text                    -> title
  .passages[0].infons."article-id_pmid"-> pmid           (93% present)
  .passages[0].infons."article-id_doi" -> doi            (74% present)
  .passages[*]                         -> full text (offset-tagged sections)
```

## Ingest flow (medallion, per range)

`download tarball → stream to gzipped NDJSON → bronze Parquet (pmcid, record) →
load both silver tables → delete local transients → next range`. The bronze
Parquet `(pmcid, record)` is a per-range transient: the two silver tables
(`pmc.documents`, `pmc.passages`) are derived from it in one curate pass — one row
per article and one row per passage — and then it is deleted (bounds disk to
~one range). Peak ~15 GB/range; ~12 min/range.

**What is retained.** `pmc.passages` keeps every passage's `text`, `offset` and
full `infons` JSON, so any passage-level extraction can be re-derived from the
lake. What is dropped is the collection wrapper and document-level `infons`
beyond `license`. The tarballs of the *current* release can be re-downloaded;
older releases are gone from the FTP, so `pmc.release_manifest` records which
articles (and which tarball, by MD5) each release had. Keep a range's bronze with
`--keep-raw` when you need it.

BioC-PMC gives author manuscripts their PMCID without the `PMC` prefix
(`"id": "10641257"` is PMC10641257). The loader prefixes them, so `pmcid` is
always `PMC<digits>`. The 2026-06 load stored ~840k of them bare, so joins on
`PMC…` missed them.

Some documents have the literal id `"unknown"` (in the October 2026 release,
every article in `PMC135XXXXX` and thousands in other ranges). Their tarball
member is still named `PMC<digits>.xml`, so the loader takes the PMCID from the
member name and writes it back into the record. `check_release` fails on any
`pmcid` that isn't `PMC<digits>`, since a placeholder id collapses many articles
into one row.

Some tarballs list the same article twice (the same member name, same size;
up to ~31k per range in October 2026). `tar_to_ndjson` keeps the first copy. That was
the source of the June 2026 duplicate keys (cdsci-lake#174).

**Bulk uses `append`, not `merge`.** The PMCID ranges are disjoint, so a MERGE's
whole-table target read (which DuckLake can't prune — `pmcid` is a string and
sorts lexically, not numerically) finds zero matches yet grows to ~200 GB of R2
reads by the last range (O(n²), and it timed out the first attempt). `mode=append`
(INSERT, no target read) makes the initial bulk write-only. **Incrementals use
`mode=merge`** (the per-article API fetches scattered PMCIDs that *do* exist) —
idempotent on `pmcid`. Loads also set a generous HTTP timeout + retries
(`lake.connect`) so large R2 parquet GETs survive the link.

## Release reloads

`--mode replace --snapshot <release>` (e.g. `2026-10`) loads a new release over
the current one, one range at a time, each range in **one snapshot**:

1. Download the tarball and check it against the release's `sum` MD5 (a cached
   tarball from an older release fails and is re-fetched).
2. Delete from `documents` and `passages` every row whose `pmcid` is in this
   tarball, plus older-release rows inside the range's numeric PMCID interval
   (`PMC030XXXXX` = PMC3000000 up to the next range's start). The second part
   removes articles the new release dropped. Members that fail to parse are
   logged and their old rows kept; every range must have an MD5 in `sum` before
   anything is deleted.
3. Append the tarball's rows with `snapshot_version = <release>`, and record its
   PMCIDs, range and MD5 in `pmc.release_manifest`.
4. In a full run, set the `lake_ops.watermark` `(pmc, release:pmc/<release>)` to
   the range, so re-running resumes after the last finished range (re-running a range is a no-op
   in effect: its own rows match step 2).

Before the first range, articles of releases not yet in the manifest are recorded
there (that is how the June 2026 release got its rows). A full run ends with
`check_release`: no duplicate `pmcid` / `(pmcid, passage_index)` keys and no rows
of another release; any violation fails the run.

```bash
CU_OPENALEX_LAKE_BACKEND=postgres uv run python -m cdsci.lake.sources.pmc run \
    --mode replace --snapshot 2026-10 --passage-batches 4
```

A delete scans `passages`' `pmcid` / `snapshot_version` columns (~3 min per range
on local storage). Storage: the outgoing release's files stay on disk until the
snapshots that can see them are expired. Expiring only `pmc` snapshots does not
free them, because other schemas' snapshots taken while they were live pin them
(see `maintenance.py`); they go with the next global `older_than` expiry
(cdsci-lake#176).

## Tables

Normalized into a **document → passage one-to-many** rather than a flat table that
carried the whole BioC `record` as a nested blob. The bronze Parquet `(pmcid,
record)` remains the faithful raw capture; both silver tables are derived from it
and recomputable as extraction patterns improve (no re-download).

- **`pmc.documents`** (key `pmcid`) — one row per article: `pmid`, `doi`,
  `license`, `title`, `n_passages`, `snapshot_version`. The crosswalk + article
  metadata, with no nested text.
- **`pmc.passages`** (key `(pmcid, passage_index)`) — one row per BioC passage,
  exploded out of `record.documents[0].passages[*]`: `passage_offset` (BioC char
  offset), `section_type` / `passage_type` (from passage `infons`), `text`, and the
  full passage `infons` JSON (nothing passage-level lost). `pmcid` →
  `documents.pmcid`. This is the full-text surface the mining layer reads.
- **`pmc.release_manifest`** `(pmcid, snapshot_version, source_range, tarball_md5)`
  — one row per article per release, kept across releases, so "which articles
  were in the corpus when report X ran" stays answerable after the release's
  passages are replaced. `source_range`/`tarball_md5` are NULL for 2026-06, which
  predates the manifest.

## Mining layer

Derived tables over `pmc.passages.text`, the reason the full corpus is loaded. Plain-SQL
models (ADR-0021) in `transform/models/pmc/`:

```bash
CU_OPENALEX_LAKE_BACKEND=postgres uv run python -m cdsci.lake.transform \
    run pmc.accession_mention pmc.name_mention --if-stale
```

1. **`pmc.accession_mention`**: repository accessions and dataset DOIs, one row per
   occurrence: GEO (`GSE`/`GSM`), SRA (`[SED]R[RPXS]`), BioProject (`PRJNA/PRJEB/PRJDB`),
   BioSample (`SAMN/SAMEA/SAMD`), dbGaP (`phs`), and the CFDE portals' ids (Metabolomics
   Workbench `ST`/`PR`, HuBMAP `HBM`, SenNet `SNT`, 4DN, LINCS `LDG-`, exRNA `EXR-`, and the
   DOI prefixes 10.35079, 10.60586, 10.26275, 10.21228). Joins to `omicidx` (same accession
   space) to link papers to data deposits.
2. **`pmc.name_mention`**: resource, program and repository names (a 255-entry dictionary
   in the model: CFDE programs, NIH repositories, major consortia), one row per occurrence,
   longest match, case-sensitive for ambiguous acronyms (SPARC, HMP, LINCS, ...). MIMIC and
   TARGET match only in full forms (MIMIC-III/IV, `TARGET program`, the spelled-out names):
   bare, they were the database / NCI program in 27 and 20 of 50 sampled mentions.
   Case removes only the cheapest false positives; consumers judge context.

Both carry **anchors that survive a release reload** (W3C Web Annotation selectors, the
standard Hypothesis uses; cfde-atlas-etl#106): `pmcid`, `section_type`, `passage_sha` (first
16 hex of sha256 of the passage text, NFC-normalized, whitespace runs collapsed to one space,
trimmed), `start_offset`/`end_offset` (TextPositionSelector, 0-based code points in that
normalized text), `exact`/`prefix`/`suffix` (TextQuoteSelector, 32 code points of context),
`sentence` (heuristic, evidence text) and `quote_sha` (sha256 of `exact`, 16 hex).
`passage_index` is a hint, never a key. To re-anchor after a reload, find the passage by
`(pmcid, passage_sha)`; if the text changed, search the article for `exact` with `prefix` and
`suffix`; if not found, the mention is orphaned. The text columns are the article's text:
republish them only where `pmc.documents.license` allows. Duplicate passages (#174) collapse
on `(pmcid, passage text)`.

Query shape matters more than the engine (cfde-atlas-etl `docs/reuse/text-engine-benchmark.md`):
every regex is a string literal (a pattern from a column compiles per row: 35-150x slower), one
alternation prefilters the raw text, and only candidate passages are normalized and hashed.
Full 2026-06 corpus (974M passages, a local zstd copy of the four columns, onclappc02, cold
page cache): `accession_mention` 7.1 min, 1,778,632 rows in 348,109 papers; `name_mention`
3.5 min, 13,845,840 rows in 1,971,520 papers. Over R2 expect the scan to be network-bound
(about 25 min each, benchmark extrapolation).

Planned, not built: **`pmc.software_mentions`** `(pmcid, url, host)`: URLs bucketed by host
(`github.com`, `bioconductor.org`, `cran.r-project.org`, `pypi.org`).

Plus **full-text search**: DuckDB's `fts` extension over `pmc.passages.text` gives
granular, section-aware search out of the box now that passages are first-class
rows (`section_type` / `passage_type` are filterable columns).

## Crosswalk

`pmcid` ↔ `pmid`/`doi` ties full text to `icite.metadata` (RCR), `reporter.publink`
(grants), `ctgov.references` (trials), and `omicidx.pubmed_article` — each a
direct join on the shared id, no crosswalk table in between (`ref.id_crosswalk`
was retired unused; see `docs/ROADMAP.md`). Note the recurring type reconciliation:
`pmc.documents.pmid` is BIGINT vs `omicidx.pubmed_article.pmid` VARCHAR.
