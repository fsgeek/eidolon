# Extraction brief: recovery ladders in incident postmortems

You are one of two independent extractors. Work only from the snapshot files
named in your task: `results/failure-model/snapshots/NN.raw` (HTML or PDF; strip
the markup yourself; for a PDF use `pdftotext`). **Do not use the web.** Do
not read other extractors' outputs or any file under `docs/`. The snapshot
may come from the Internet Archive and may contain page chrome. Ignore
navigation, comments and ads.

For each report, write `NN.json` to your output directory with exactly this
structure:

```json
{
  "order": 7,
  "is_report": true,
  "incident": "one-line neutral description, or null",
  "recovery_attempts": [
    {"mechanism": "e.g. failover to standby", "outcome": "worked | failed | unavailable | partial | unknown",
     "duration": "as stated, or null", "quote": "verbatim text supporting this item", "location": "heading or nearby phrase",
     "epistemic_status": "reported_by_operator | inferred | unknown"}
  ],
  "safeguards": [
    {"protection": "e.g. nightly backups", "worked_when_needed": "yes | no | not-needed | unknown",
     "quote": "...", "location": "...", "epistemic_status": "..."}
  ],
  "recovery_outcome": {
    "time_to_correct_service": {"value": "as stated, or null", "quote": "... or null"},
    "data_or_work_lost": {"value": "as stated, or 'none stated', or null", "quote": "... or null"}
  },
  "ladder_class": "ladder | single-rung | no-ladder | source-unavailable",
  "unusable_rung": "yes | no | undeterminable",
  "unusable_rung_quote": "verbatim text, or null",
  "notes": "anything an adjudicator would need; uncertainties"
}
```

**Definitions.**
- A **rung** is a recovery mechanism: anything used, or expected to be
  usable, to restore service or data after the failure began. Examples are
  failover, restart, rollback, restore from backup, rebuilding a replica,
  manual repair, or traffic shifting. Preventive changes made *after* the
  incident are not rungs.
- `ladder` means at least two rungs are named, each with a stated outcome.
  `single-rung` means exactly one. `no-ladder` means no rung with a stated
  outcome. `source-unavailable` means the snapshot is not the incident report
  (an error page, a blog index, a paywall, a product page). In that case set
  `is_report` to false and leave the lists empty.
- `unusable_rung` = `yes` when the report says a mechanism existed or was
  expected to exist, but did not work or was not available when needed.
  `no` when every named rung worked as expected. `undeterminable` when the
  report does not say enough.

**Rules.**
- Every item needs a verbatim `quote` from the snapshot. If you cannot quote
  it, do not include it.
- Use `inferred` only where the report implies but does not state something.
  Prefer leaving an item out to inferring it.
- "Not disclosed" is not "did not happen". Use `null` or `unknown`; do not
  guess.
- Output valid JSON only, one file per report.
