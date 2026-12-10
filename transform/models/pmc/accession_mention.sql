-- description: Repository accession and dataset-DOI mentions in PMC OA full text, one row per occurrence, with W3C Web Annotation anchors (TextPositionSelector start/end, TextQuoteSelector prefix/exact/suffix) that survive a PMC reload. Mining layer of docs/design/pmc.md; first consumer cfde-atlas-etl#135.
-- license: per-article OA license, see lake.pmc.documents.license; republish text columns (exact, prefix, suffix, sentence) only where that license allows
-- column pmcid: PMC article id (PMC<digits>)
-- column passage_sha: first 16 hex of sha256 of the normalized passage text (NFC, every run of RE2 \s whitespace collapsed to one space, trimmed); with pmcid, the passage key that survives a reload
-- column passage_index: lowest lake.pmc.passages.passage_index with this text in the release the model ran on; a hint, never a key
-- column section_type: BioC section of the passage (METHODS, REF, TABLE, ...)
-- column accession_type: pattern family (geo_series, sra, dbgap_study, bioproject, mw_study, hubmap_dataset, doi_prefix_mw, ...)
-- column accession: the matched identifier (same as exact)
-- column start_offset: TextPositionSelector start: 0-based offset of the match in the normalized passage text, in Unicode code points
-- column end_offset: TextPositionSelector end (exclusive)
-- column exact: TextQuoteSelector exact: the matched text
-- column prefix: TextQuoteSelector prefix: up to 32 code points before the match
-- column suffix: TextQuoteSelector suffix: up to 32 code points after the match
-- column sentence: the sentence around the match: from the last '. ', '! ' or '? ' up to 300 code points before it to the first one after it (heuristic; evidence text)
-- column quote_sha: first 16 hex of sha256 of exact; publishable for every license, so a re-finder can verify the quote
--
-- Shape (cfde-atlas-etl docs/reuse/text-engine-benchmark.md): one LITERAL alternation prefilter over
-- the raw text, then normalize and hash only the candidate passages, then extract every match with
-- the same literal and classify it with literal patterns. A regex taken from a column is compiled
-- per row (35x slower over the corpus, measured), so every pattern here is a string literal.
-- Offsets: '(.*?)(PATTERN)' extracts each match (group 2) with the text since the previous one
-- (group 1), so a match's start is the length of the gaps and matches before it.
-- (regexp_split_to_array would be simpler, but it drops the left context of \b after a match.)
-- Duplicate passages (cdsci-lake#174, articles listed twice in a tarball) collapse on
-- (pmcid, passage text): identical text is one anchor however often it occurs.
-- [0-9] not \d; DOIs end on a character other than '.', so a sentence-final period stays out.
WITH cand AS (
    SELECT pmcid, passage_index, section_type,
           trim(regexp_replace(nfc_normalize(text), '\s+', ' ', 'g')) AS t
    FROM lake.pmc.passages
    WHERE regexp_matches(text, '\b(?:GSE[0-9]+|GSM[0-9]+|phs[0-9]{6}|[SED]R[RPXS][0-9]{6,}|PRJ(?:NA|EB|DB)[0-9]+|SAM[NED][A-Z]?[0-9]+|HBM[0-9]{3}\.[A-Z]{4}\.[0-9]{3}|SNT[0-9]{3}\.[A-Z]{4}\.[0-9]{3}|ST[0-9]{6}|PR[0-9]{6}|4DN[A-Z]{2}[A-Z0-9]{7}|LDG-[0-9]+|EXR-[A-Za-z0-9]+-(?:ST|AN|BS)|10\.(?:35079|60586|26275|21228)/)')
),
passage AS (
    SELECT pmcid, t, left(sha256(t), 16) AS passage_sha,
           min(passage_index) AS passage_index, min(section_type) AS section_type,
           regexp_extract_all(t, '(.*?)(\b(?:GSE[0-9]+|GSM[0-9]+|phs[0-9]{6}|[SED]R[RPXS][0-9]{6,}|PRJ(?:NA|EB|DB)[0-9]+|SAM[NED][A-Z]?[0-9]+|HBM[0-9]{3}\.[A-Z]{4}\.[0-9]{3}|SNT[0-9]{3}\.[A-Z]{4}\.[0-9]{3}|ST[0-9]{6}|PR[0-9]{6}|4DN[A-Z]{2}[A-Z0-9]{7}|LDG-[0-9]+|EXR-[A-Za-z0-9]+-(?:ST|AN|BS)|10\.(?:35079|60586|26275|21228)/[^\s;,)\]]*[^\s;,)\].]))', 2) AS ms,
           regexp_extract_all(t, '(.*?)(\b(?:GSE[0-9]+|GSM[0-9]+|phs[0-9]{6}|[SED]R[RPXS][0-9]{6,}|PRJ(?:NA|EB|DB)[0-9]+|SAM[NED][A-Z]?[0-9]+|HBM[0-9]{3}\.[A-Z]{4}\.[0-9]{3}|SNT[0-9]{3}\.[A-Z]{4}\.[0-9]{3}|ST[0-9]{6}|PR[0-9]{6}|4DN[A-Z]{2}[A-Z0-9]{7}|LDG-[0-9]+|EXR-[A-Za-z0-9]+-(?:ST|AN|BS)|10\.(?:35079|60586|26275|21228)/[^\s;,)\]]*[^\s;,)\].]))', 1) AS gaps
    FROM cand
    GROUP BY pmcid, t
),
-- ponytail: a match's offset sums the lists before it, O(k^2) in a passage's k matches (k is
-- at most a few thousand, accession tables); a windowed running sum is the upgrade if that grows.
hit AS (
    SELECT pmcid, passage_sha, passage_index, section_type, t, ms[i + 1] AS exact,
           (list_sum(list_transform(gaps[1:i + 1], x -> length(x)))
             + coalesce(list_sum(list_transform(ms[1:i], x -> length(x))), 0))::BIGINT AS start_offset
    FROM passage, unnest(range(len(ms))) AS r(i)
),
typed AS (
    SELECT *, start_offset + length(exact) AS end_offset,
           CASE
               WHEN exact LIKE 'GSE%' THEN 'geo_series'
               WHEN exact LIKE 'GSM%' THEN 'geo_sample'
               WHEN exact LIKE 'phs%' THEN 'dbgap_study'
               WHEN regexp_matches(exact, '^[SED]RP') THEN 'sra_study'
               WHEN regexp_matches(exact, '^[SED]RX') THEN 'sra_experiment'
               WHEN regexp_matches(exact, '^[SED]RR') THEN 'sra_run'
               WHEN regexp_matches(exact, '^[SED]RS') THEN 'sra_sample'
               WHEN exact LIKE 'PRJ%' THEN 'bioproject'
               WHEN exact LIKE 'SAM%' THEN 'biosample'
               WHEN exact LIKE 'HBM%' THEN 'hubmap_dataset'
               WHEN exact LIKE 'SNT%' THEN 'sennet_dataset'
               WHEN exact LIKE 'ST%' THEN 'mw_study'
               WHEN exact LIKE 'PR%' THEN 'mw_project'
               WHEN exact LIKE '4DN%' THEN '4dn_accession'
               WHEN exact LIKE 'LDG-%' THEN 'lincs_dataset'
               WHEN exact LIKE 'EXR-%' THEN 'exrna_accession'
               WHEN exact LIKE '10.35079/%' THEN 'doi_prefix_hubmap'
               WHEN exact LIKE '10.60586/%' THEN 'doi_prefix_sennet'
               WHEN exact LIKE '10.26275/%' THEN 'doi_prefix_pennsieve'
               WHEN exact LIKE '10.21228/%' THEN 'doi_prefix_mw'
           END AS accession_type
    FROM hit
)
SELECT pmcid, passage_sha, passage_index, section_type, accession_type, exact AS accession,
       start_offset, end_offset, exact,
       t[greatest(start_offset - 31, 1):start_offset] AS prefix,
       t[end_offset + 1:end_offset + 32] AS suffix,
       trim(regexp_extract(t[greatest(start_offset - 299, 1):start_offset], '^(?:.*[.!?] )?(.*)$', 1)
            || exact
            || coalesce(nullif(regexp_extract(t[end_offset + 1:end_offset + 300], '^(.*?[.!?])(?: |$)', 1), ''),
                        t[end_offset + 1:end_offset + 300])) AS sentence,
       left(sha256(exact), 16) AS quote_sha
FROM typed
