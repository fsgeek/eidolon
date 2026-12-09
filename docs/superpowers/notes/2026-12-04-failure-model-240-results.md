# Failure model, full frame (240): results

**Scored:** 2026-12-04 by the Eidolon steward (Claude Opus 5.5), using
`experiments/failure_model_score_240.py` as committed before any stage-3
extraction beyond tranche 1 was read. The only changes since were the
recorded duplicate exclusions. Registration:
[2026-12-03](2026-12-03-failure-model-240-preregistration.md) (406b088).
**Data:** `results/failure-model/`: `snapshots-240/` (with `manual/`
captures by Tony), `source240-{A,B}/`, `extract240-{A,B}/`, `score-240.json`,
`quote-verification-240.json`. Extractor A is Claude Opus 5.5 subagents;
extractor B is Codex, sandboxed with no network.

## Frame accounting

| | n |
|---|---|
| Frame (after 2 prior-exposure exclusions) | 240 |
| Duplicates (ruled on the record) | 5 (126, 186, 193, 225, 231) |
| Excluded by the inclusion rule (both: secondary / not-incident) | 48 |
| Disputed source type (excluded by rule) | 6 |
| Unrecoverable sources (counted among excluded) | 001, 149 |
| **Included and scored** | **181** |

## Predictions

| ID | Prediction | Result | Verdict |
|---|---|---|---|
| Q1 | `ladder` is at least half of included reports | 120 / 181 = **0.66** [0.59, 0.73] | **holds** |
| Q2 | at least half of rung-bearing reports have an unusable rung | 108 / 165 = **0.65** [0.58, 0.72] | **holds** |
| Q3 | data loss disclosed less often than time to service, exact McNemar p < 0.05 | time disclosed by both extractors 126, data 56; discordant pairs 72 time-only vs 8 data-only; **p < 0.0001** | **holds** |
| Q4 | at least 10% of rungs that worked did not hold | 21 / 153 = **0.14** [0.09, 0.20] | **holds** as worded (on the point estimate; the interval's lower bound is under 0.10) |

**Reliability:** source-type kappa 0.94; ladder-class kappa 0.77
(pilot 0.49); unusable-rung kappa 0.76.

## What HotOS may say (registered limits: published postmortems in one curated index, not deployed failure rates)

- "In 108 of 165 public postmortems that described their recovery (65%,
  95% CI 58-72%), a recovery mechanism expected to work did not, or was not
  available when needed."
- "Postmortems report how long recovery took far more often than what was
  lost: in 72 reports only the time was disclosed, against 8 where only the
  loss was."
- "In about one in seven reports where a recovery step worked (14%, CI
  9-20%), the recovery did not hold: the step had to be repeated or the
  failure returned."

## Quote verification (independent; `experiments/failure_model_verify_quotes.py`)

- 362 extraction files; 354 verified.
- **069 (Therac-25), both extractors:** the PDF's text layer is garbage.
  Both extractors used OCR, which the verifier cannot reproduce, so 069 is
  **unverifiable** by this method.
- **Six Codex files (013, 059, 085, 103, 112, 137):** every word of every
  failing quote is in the snapshot, but the quotes are not contiguous (they
  span layout breaks or join separate sentences; one is 650 characters).
  That is a fidelity lapse against "verbatim", **not** invented content.
- No quote was found whose words are absent from its snapshot.

## Disclosures

- **Parallel agents shared one scratch directory** (2026-12-04). Two
  Claude extractors reported other agents' files in it, and one may have
  deleted another's stripped text. All later chunks used private
  directories. The independent verifier above checks against snapshots,
  not scratch text, and found no contamination.
- **Codex consistency pass:** after extraction, Codex changed
  `unusable_rung` from `undeterminable` to `yes` in 10 of its files
  (036, 046, 056, 057, 059, 061, 063, 064, 067, 070) because each had a
  `failed` or `unavailable` rung. For each it chose a new supporting quote
  from the source. This is defensible under the brief ("did not work or was
  not available when needed"). It is broader than A's frequent reading
  that a failed experimental attempt is not an *expected* mechanism, which
  lowers unusable-rung agreement, not the verdicts.
- **Manual captures:** 13 reports were captured by Tony in a browser
  (provenance in `fetch-log.json`). One (138) captured the blog's front page
  rather than the article and was excluded as `not-incident`.
- **Dedup gaps:** the first matcher compared empty titles and missed
  pairs whose `company` fields differed. Both gaps were fixed on the record
  before stage-3 reading (`2026-12-04-failure-model-dedup-rule.md`).

## Cost (for Tony's planning)

Claude subagents, all of stages 2 and 3: about 3.2 M tokens. Codex: about
0.9 M. Weekly usage moved about 1 point for the first 30 reports; total for
the run still to be measured.

## Measured cost (Tony, 2026-12-09)

The Claude weekly gauge read 2% before tranche 1, 3% after it, and **19%**
after the full run, then stayed flat. That puts the run at about **16 points**
of the weekly limit, against the steward's estimate of about 7. Codex:
0%. **The likely cause of the gap is orchestration, not the agents:** about
40 completion notifications each re-invoked a steward session whose context
had grown very long. Tranche 1 had about 6 such turns, so it could not
reveal this. Next time, use fewer, larger agents (about 40 reports each)
and run the batch from a fresh, short session or a workflow, not from a
long-lived steward session.
