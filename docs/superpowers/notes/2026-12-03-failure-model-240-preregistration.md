# Failure model, full frame (240): registration

**Registered:** 2026-12-03, in the commit that introduces this file, before
any snapshot outside the pilot 20 is fetched or any new extraction is made.
**By:** Eidolon steward (Claude Opus 5.5).
**Builds on:** the [pilot](2026-11-27-failure-model-pilot-preregistration.md) and its
[results](2026-11-27-failure-model-pilot-results.md), and the
[inclusion rule](2026-11-28-failure-model-inclusion-rule.md) (a10f096) with its
forward rules for the 240 (4a91eec).
**Scope after tupay's reply (2026-11-28):** no `mechanism_class` field and no
train/hold-out split. Arariwa has neither yet, and a field it later needs can
be extracted from the same hashed snapshots.

## Frame

The 240 entries of `icco/postmortems` @ 82d686b remaining after the two
prior-exposure exclusions (GitLab 2017, SimpleDB 2012). The 20 pilot reports
are **re-extracted** under brief v2, so all 240 share one brief. Their pilot
extractions stay on record and are not merged.

## Stages (each committed before the next starts)

1. **Snapshots.** Same procedure as the pilot: the steward fetches once,
   checks only status, size and `<title>`, uses the Internet Archive for a
   dead, stub or off-report original, and records sha256 values.
2. **Source type.** Two blind classifiers (Claude subagents; Codex, sandboxed
   with no network) under the inclusion rule and the source-type brief,
   unchanged. Included means both say `operator` or `investigation`.
3. **Ladder extraction** of included reports by two blind extractors (same
   families) under `results/failure-model/extraction-brief-v2.md`, committed
   with this file. Changes from v1, all from rulings on the record:
   - **A rung is a mitigation** that acts before correct service returns. A
     remediation that removes the cause afterwards is recorded under
     `remediations`, not as a rung (Skyliner ruling).
   - **No outcome without a quote that states it.** An outcome the quote
     does not state is coded `unknown` (Zerodha 2019 ruling).
   - **New field `held`** per rung that worked: `yes`, `no` (service failed
     again or the rung had to be repeated) or `unknown`.
4. **Scoring** by `experiments/failure_model_score_240.py`, committed before
   stage 3 output is read. Stage 3 does not start until it is committed.

## Measures

- **M1:** the distribution of ladder classes among included reports.
- **M2:** among reports both extractors call rung-bearing, the fraction with
  agreed unusable-rung = yes.
- **M3:** disclosure of time to correct service and of data or work lost,
  paired per report.
- **M4 (new):** among rungs both extractors code `worked`, the fraction with
  agreed `held` = `no`.
- **Every headline count** comes with a Wilson 95% interval and Cohen's kappa
  for the classification it depends on. Disagreements are counted and listed,
  never resolved by the steward.

## Predictions (pilot-informed, said so)

| ID | Prediction | Basis |
|---|---|---|
| Q1 | M1: `ladder` is at least half of included reports | pilot 13/16 [0.57, 0.93] |
| Q2 | M2: at least half of rung-bearing reports have an unusable rung | pilot 11/15 [0.48, 0.89] |
| Q3 | M3 (replication of pilot P3): data or work lost is disclosed less often than time to service, and the paired difference is significant (exact McNemar, two-sided, p < 0.05) | pilot 6 vs 12 |
| Q4 | M4: at least 10% of rungs that worked did not hold | Skyliner only; low confidence |

## Interpretation, fixed now

- Ladder-class kappa below 0.6: the counts are reported, but HotOS may not
  use M1 or M2 without that caveat.
- If Q3 holds, the genre reading ("postmortems record availability more
  than durability") may appear in HotOS as an observation about postmortems.
  It is not a claim about systems.
- Any rate here describes **published postmortems in one curated index**. It
  is not a rate of failure in deployed systems.

## Cost (stated in advance)

The pilot used about 330k Claude subagent tokens plus a Codex run for 20
reports, classification excluded. For 240 the estimate is 4-5 M tokens
across both families, in batches of 10-20 reports, run over one to two days.

## Run log (not amendments)

- 2026-12-03, stage 1: 240 snapshots were fetched. 18 looked suspect (404s,
  bot challenges, redirects). A wider archive retry recovered 3. Tony captured
  12 more in a browser as PDFs: `snapshots-240/manual/NNN.pdf`, hashed, with
  provenance in `fetch-log.json` (`use: manual`). **001** (Allegro; probably a
  duplicate of pilot 4) and **149** (Etsy 2012) are **unrecoverable**: the
  originals are removed and absent from the Wayback Machine. They are counted
  as `source-unavailable`, never dropped. **174** (stackstatus, July 2016) is
  pending. 013 is stored gzipped (over 10 MiB).
- Classifier and extractor tasks for indexes with `use: manual` name
  `manual/NNN.pdf` explicitly. The failed `NNN.raw` stays as the record of
  the original fetch.
- **Duplicates noticed** (a ruling is owed before final scoring): 001
  duplicates pilot 4 (Allegro 2015, a different URL). 193 and 135 are the
  same Chromium issue. A deduplication rule will be written and applied on
  the record. It decides which copy counts, keeps both readings and stays
  visible.
- Tranche 1 (001-030), measured for cost. Claude: about 93k tokens
  (classification) plus about 321k (extraction). Codex: about 89k plus about
  123k. Kappa improved with brief v2: ladder class 0.76, unusable rung 0.93.
- 2026-12-03: **174** captured by Tony (a different browser saved it elsewhere); ingested with provenance. 13 manual captures in total; 2 unrecoverable.
