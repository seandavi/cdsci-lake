-- test: one row per occurrence (passage, offset)
SELECT pmcid, passage_sha, start_offset FROM lake.pmc.name_mention GROUP BY ALL HAVING count(*) > 1
-- test: the anchors are consistent (exact is end - start long, quote hash matches)
SELECT * FROM lake.pmc.name_mention
WHERE length(exact) <> end_offset - start_offset OR quote_sha <> left(sha256(exact), 16) OR start_offset < 0
-- test: case-sensitive names match as written
SELECT * FROM lake.pmc.name_mention WHERE case_sensitive AND exact <> name
