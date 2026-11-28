# Failure-model pilot: results

**Scored:** 2026-11-27 by the Eidolon steward (Claude Opus 5.5), using
`experiments/failure_model_score.py` as committed (a15505e) before any
extraction was read, against
[the registration](2026-11-27-failure-model-pilot-preregistration.md) (9ffe39d).
**Data:** `results/failure-model/`: the frame, the sample (seed 20261127),
`snapshots/` with sha256 values in `fetch-log.json`, `extraction-brief.md`,
`extract-A/` (Claude Opus 5.5, four subagents of five reports each),
`extract-B/` (Codex, sandboxed with no network), and `score.json`.

## Scored

| Measure / prediction | Result |
|---|---|
| Agreement, ladder class | 15/20 (75%), above the 70% schema-ambiguity threshold |
| Agreement, unusable rung | 17/20 |
| **M1** (agreed classes) | ladder 13, single-rung 1, source-unavailable 1; 5 disagreements |
| **P1** (at most 8 of 20 are `ladder`) | **fails**: 13 agreed, upper bound 15 |
| **M2** (rung-bearing reports with an unusable rung) | 11 of 15 agreed (0.73); no disputed "yes" |
| **P2** (at least 1/3) | **holds** |
| **M3** | time to correct service disclosed in 12 (agreed; 15 by either extractor); data or work lost disclosed in 6 (agreed; 11 by either) |
| **P3** (data loss disclosed less often than time) | **holds** |

## Disagreements (both readings kept in the extract files)

- 7 (Telstra exchange fire; a news article): A says no-ladder, B says source-unavailable.
- 9 (Sun cache-memory crashes; Forbes 2000): A says ladder, B says source-unavailable.
- 15 (Etsy Solr replication; an engineering post with one outage paragraph): A says no-ladder, B says source-unavailable.
- 10 (Skyliner): A says single-rung, B says ladder. They differ on whether the later library patch counts as a rung.
- 19 (Zerodha 2019): A says no-ladder, B says single-rung. They differ on whether "until we could reconcile" states an outcome.

Three of the five disagreements concern **what counts as a postmortem**:
press articles and engineering posts in the corpus. The schema itself was
not the problem.

## Interpretation (applying the rules fixed in the registration)

- **P1 fails.** I predicted that ladders would be the minority, reasoning
  from Georgiev 2025 (76% of VOID reports do not disclose a fix). In this
  corpus, 13 of 20 reports disclose at least two rungs with outcomes. The
  prediction was wrong. postmortems.app is curated, and VOID is broader,
  which may explain part of the gap. By the registered rule (`ladder` at 10
  or more), **scale to the 240-entry frame**.
- **HotOS may use exactly this sentence:** "In 11 of 15 public postmortems
  that described their recovery, a recovery mechanism expected to work did
  not, or was not available when needed." It describes published
  postmortems, which select for dramatic incidents. It is not a rate of
  failure in deployed systems.
- Data or work lost is disclosed about half as often as time to service
  (6 vs 12 agreed). The second column of the ladder table is the one
  operators report least.

## Caveats

- Extractor A flagged several unusable-rung "yes" calls as borderline
  (6, 14, 18). B independently agreed on all three. Agreement between two
  families is not ground truth.
- 13 (Therac-25) is a patient-safety accident series, not a service outage.
  Both extractors coded it `ladder` / `yes`. Excluding it gives M2 = 10/14.
  P2 still holds.
- A used OCR for 13 because `pdftotext` produced unreadable text. B's method
  for 13 is in its run log.
- In snapshot 03 the report contradicts itself (EU "remained unaffected"
  but also reports data loss for "US and EU"). Both readings are quoted in A's notes.

## Added after scoring (not registered; from an outside review, 2026-11-27)

A Claude Desktop instance reviewed the results through Tony. Computed on `score.json`:

| | Observed | Chance | Cohen's kappa |
|---|---|---|---|
| Ladder class | 0.75 | 0.51 | **0.49** (moderate) |
| Unusable rung | 0.85 | 0.42 | **0.74** (substantial) |

Raw agreement overstated ladder-class reliability. The registered 70% threshold
was on raw agreement, so the schema "passes" as registered, but kappa says the
denominator is the weak point. Most disagreements are about inclusion.

Wilson 95% intervals: M2 11/15 = 0.73 [0.48, 0.89]; without Therac-25, 10/14 =
0.71 [0.45, 0.88]; M1 13/20 = 0.65 [0.43, 0.82]. **HotOS must state the
interval with the 11-of-15 figure.**

Also noticed: the sample has three organisations with two reports each
(Zerodha 1 and 19, Allegro 4 and 12, AWS 5 and 18).

## Changes for the 240-report run (to be registered before it)

1. **An inclusion rule** (what counts as a postmortem: operator-authored or
   operator-sourced incident account vs press article, engineering post or
   index page), registered and timestamped. The 20 pilot reports are re-scored
   under it as a labelled, outcome-informed amendment. The original scores stand.
2. **The split is grouped by organisation and stratified by mechanism class**,
   so Arariwa cannot learn house style. A `mechanism_class` field is added,
   pending tupay's answer.
3. **Report kappa and Wilson intervals** for every headline count.
4. **P3 replication:** register in advance that data or work lost is disclosed
   less often than time to service in the 240. This tests the reading that the
   reporting genre favours availability over durability. At n=20 it is a
   hypothesis, not a finding.
