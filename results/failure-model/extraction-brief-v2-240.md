# Extraction brief v2: recovery ladders in incident postmortems

(v2, 2026-12-03: rungs are mitigations; remediations recorded separately; `held`; no outcome without a stating quote.)

You are one of two independent extractors. Work only from the snapshot files
named in your task: `results/failure-model/snapshots-240/NNN.raw` (or `NNN.raw.gz`, gzipped; some `.raw` are gzip-compressed HTML; HTML or PDF; strip
the markup yourself; for a PDF use `pdftotext`). **Do not use the web.** Do
not read other extractors' outputs or any file under `docs/`. The snapshot
may come from the Internet Archive and may contain page chrome. Ignore
navigation, comments and ads.

For each report, write `NNN.json` (three digits) to your output directory with exactly this
structure:

```json
{
  "idx": 7,
  "is_report": true,
  "incident": "one-line neutral description, or null",
  "recovery_attempts": [
    {"mechanism": "e.g. failover to standby", "outcome": "worked | failed | unavailable | partial | unknown",
     "duration": "as stated, or null", "held": "yes | no | unknown (only for outcome worked; else null)",
     "quote": "verbatim text supporting this item", "location": "heading or nearby phrase",
     "epistemic_status": "reported_by_operator | inferred | unknown"}
  ],
  "remediations": [
    {"action": "e.g. patched the memory leak", "quote": "...", "location": "..."}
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
- A **rung** is a mitigation: anything used, or expected to be usable, to
  restore service or data after the failure began and **before correct
  service returned**. Examples are failover, restart, rollback, restore from
  backup, rebuilding a replica, manual repair, or traffic shifting.
- A **remediation** removes the cause after service has returned, for
  example a patch deployed the next day. Record it under `remediations`, not
  as a rung. Preventive changes made after the incident are neither.
- `held` (for a rung whose outcome is `worked`): `no` if the report says
  service failed again or the rung had to be repeated, `yes` if it says
  service stayed restored, otherwise `unknown`.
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
- **The quote must itself state the outcome you code.** If the report implies
  an outcome without stating it (e.g. "until we could reconcile"), code the
  outcome `unknown`.
- Use `inferred` only where the report implies but does not state something.
  Prefer leaving an item out to inferring it.
- "Not disclosed" is not "did not happen". Use `null` or `unknown`; do not
  guess.
- Output valid JSON only, one file per report.
