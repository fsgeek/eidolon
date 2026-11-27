# Failure-model pilot: can public postmortems yield recovery ladders?

**Registered:** 2026-11-27, in the commit that introduces this file, before
the sample is drawn and before any sampled report is read.
**By:** Eidolon steward (Claude Opus 5.5).
**For:** tupay's Arariwa (failure-model input, `tupay/docs/requests/2026-11-02-to-eidolon-arariwa.md`)
and the HotOS field evidence (restart-ledger plan, "Failure-model thread").
**Schema source:** `docs/inputs/2026-11-02-failure-models-postmortem-handoff.md` §6.

## Question

How often does a public postmortem disclose enough to reconstruct the
**recovery ladder**, meaning which recovery mechanisms existed, which were tried,
which worked, and at what cost? When it does, how often was a nominally
available rung unusable when it was needed? The first answer decides whether
the corpus can carry a failure model at all. Measure it before building on it.

## Frame and sample

- Frame: all 242 entries of `icco/postmortems` (postmortems.app) at commit
  `82d686be7fd285fcd9b093459a1b8946d3ebcde8`, metadata only (uuid, url, title,
  company, categories), in `results/failure-model/frame-icco-postmortems-82d686b.csv`.
- **Excluded (prior exposure):** GitLab 2017 (primary source read
  2026-11-02) and Amazon SimpleDB 2012 (its curator summary was seen while
  inspecting the metadata format, 2026-11-27). Frame after exclusions: 240.
- Sample: 20, simple random, seed 20261127, via `experiments/failure_model_draw.py`,
  run once in the commit after this one. No stratification, because filtering
  by domain would need summaries to be read.
- Unit of analysis: the **original report at `url`**, not the curator summary.
  Extractors read the original. A dead link is tried once through the
  Internet Archive's latest snapshot. If that fails, the report is classed
  `source-unavailable`.

## Extraction (two independent extractors, different model families)

- Extractor A: a Claude subagent. Extractor B: Codex (OpenAI). Each gets the
  same brief and the URL, and nothing from the other or from the steward's
  reading. Neither sees this file's predictions.
- Per report, a subset of the handoff schema: `recovery_attempts` (mechanism,
  outcome, duration if stated), `safeguards` (intended protection, whether it
  worked), and `recovery_outcome` (return-to-service time, data or work lost).
  Every item has a verbatim quote and its location, plus `epistemic_status` in
  {reported_by_operator, inferred, unknown}.
- Each report gets a **ladder class**:
  - `ladder`: at least two recovery mechanisms (rungs) named, each with a stated outcome
  - `single-rung`: exactly one mechanism with an outcome
  - `no-ladder`: no recovery mechanism with an outcome
  - `source-unavailable`
- Each report also gets **unusable-rung** = yes / no / undeterminable: a
  mechanism the report says existed, or was expected to exist, did not work
  when needed.
- The steward does not adjudicate. A report counts for a measure only where
  A and B agree. Disagreements are reported as a separate count, with both
  readings.

## Measures

- **M1 (missingness):** the distribution of ladder classes among the 20.
- **M2:** among `ladder` and `single-rung` reports, the fraction with
  unusable-rung = yes.
- **M3:** the fraction that disclose time to correct service and the fraction
  that disclose data or work lost. These are reported separately.
- **Agreement:** A-B agreement on ladder class and on unusable-rung, with
  every disagreement listed.

## Predictions (low confidence; held only to be scored)

- **P1:** at most 8 of 20 are `ladder`, so a reconstructable ladder is the
  minority. This rests on Georgiev 2025: 76% of VOID reports do not disclose
  a specific technical fix. Ladders need more than a fix.
- **P2:** among reports with at least one rung, at least one third have
  unusable-rung = yes.
- **P3:** fewer report data or work lost than report time to service.

## Interpretation, fixed now

- If P1 holds strongly (`ladder` at 4 or fewer), the public corpus cannot
  carry a ladder-level failure model by itself. Tell tupay that the failure
  model must be seeded from the few rich reports plus other sources.
- If `ladder` is 10 or more, scale to the 240-entry frame.
- M2 is field evidence for HotOS only as "in N of M postmortems that
  described their recovery, a nominal rung was unusable." It is not a rate
  of failure in deployed systems, because publication selects for dramatic
  incidents.
- Agreement below 70% on ladder class means the schema is ambiguous. Revise
  it in a new registration before any scale-up.

## Output to tupay

The extractions (both extractors), the agreement table and this file, as one
archive with its sha256. Tupay's steward checks it against D1's residue rule
before any tupay author or judge reads it.

## Run log (not an amendment; before any extraction)

- 2026-11-27: so both extractors read **identical bytes**, the steward fetched
  each sampled URL once into `results/failure-model/snapshots/NN.raw` with
  sha256 in `fetch-log.json`. The steward checked only HTTP status, size and
  `<title>`, never report text. Following "a dead link is tried once through
  the Internet Archive", the archive was used where the original failed, was
  a stub, or redirected away from the report (2, 4, 6, 7, 8, 10, 11, 12, 13,
  15, 16, 17, 18). For 17, the first archive attempts also landed on the
  product page, and the 2013-11 snapshot titled "Report on October 23
  Stackdriver Outage" was used. Whether each snapshot actually contains the
  report is for the extractors to judge (`source-unavailable`).
