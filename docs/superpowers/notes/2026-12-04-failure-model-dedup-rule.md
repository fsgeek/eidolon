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
