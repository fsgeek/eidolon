# Failure model 240: deduplication rule

**Registered:** 2026-12-04, before any stage-3 extraction beyond tranche 1
(001-030) is read, and before final scoring.
**By:** Eidolon steward (Claude Opus 5.5).
**Why:** the index contains entries for the same report under different URLs
(001 and pilot 4: Allegro 2015; 135 and 193: Chromium issue 165171).
Counting a report twice inflates every count it touches.

## Rule

1. **Candidate pairs** are found mechanically from metadata only: the same
   normalized URL (scheme, `www.`, trailing slash, fragment and query
   removed), or the same organisation with title similarity of at least 0.8
   (difflib ratio, case-folded). The steward lists every candidate pair on
   the record.
2. **A pair is a duplicate** if both entries are the same account of the same
   incident: the same document at another address, or a mirror or repost.
   Two different reports about the same incident (for example an operator
   postmortem and a later deep-dive by the same operator) are **not**
   duplicates. Each counts.
3. **Which copy counts:** the lower index whose snapshot is usable. The other
   is classed `duplicate`, excluded from every measure, and listed with its
   pair. If neither copy is usable, both are `source-unavailable`.
4. Each ruling is written down with its reason. Both entries' extractions,
   where they exist, stay on the record.
5. The ruling uses metadata and titles only, not extraction results.

## Known before this rule

- 001 (unrecoverable) duplicates pilot 4. 001 was already excluded
  (`not-incident`, a 404 page), so nothing changes.
- 135 / 193: the same Chromium issue (193 has a comment anchor). Under rule
  3, 135 counts and 193 is `duplicate`.

## Procedure fix (2026-12-04, before any stage-3 reading beyond tranche 1)

The first candidate pass compared empty index titles, and every pair of empty
titles scored 1.0. Fix: when an index title is empty, use the snapshot's
`<title>` (for manual captures, the capture's filename). This is still
metadata. Candidates: `results/failure-model/dedup-candidates.txt`.

## Rulings (metadata and URLs only; the steward; 2026-12-04)

| Pair | Ruling | Reason |
|---|---|---|
| 033 / 126 | **126 duplicate**; 033 counts | The same Basecamp read-only postmortem (2018-11-09). 126's index URL is the same address with a markdown "see also" link left on the end |
| 062 / 231 | **231 duplicate**; 062 counts | The same Azure post ("update-on-azure-storage-service-interruption", November 2014) under the old date path and the `en-us` path |
| 135 / 193 | **193 duplicate**; 135 counts | The same Chromium issue 165171; 193 adds a comment anchor |
| 001 / pilot 4 | no change | 001 is already excluded (an unrecoverable 404) |
| 011, 115, 127, 158, 234 (Heroku); 029 / 164 (PagerDuty) | **not duplicates** | Different incident IDs: different incidents with a generic status-page title |
| 049 / 212, 151 / 212 (Cloudflare) | **not duplicates** | Different incidents (2022-06-21, 2020-07-17, 2019-07-02) |

`duplicate` entries are excluded from every measure and listed. Their
extractions, if they are made, stay on the record. The scorer applies these
three exclusions. That change to the scorer is mechanical (excluding indexes
126, 193 and 231) and is committed before final scoring.
