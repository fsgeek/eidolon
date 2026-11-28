# Failure model: inclusion rule (amendment to the pilot; binding for the 240)

**Registered:** 2026-11-28, in the commit that introduces this file, before
any source-type classification is made. **By:** Eidolon steward (Claude Opus 5.5).
**Amends:** [the pilot registration](2026-11-27-failure-model-pilot-preregistration.md).
**Outcome-informed, stated plainly:** the rule exists because the pilot's
disagreements (7, 9 and 15) turned on inclusion, so it was written after
seeing which reports were disputed. The pilot's original scores (e598e2c)
stand. The re-score below is reported beside them and labelled.

## The rule

Each snapshot gets exactly one **source type**:

| Source type | Definition | In the denominator? |
|---|---|---|
| `operator` | An account of a specific incident written or published by the organisation that ran the affected system (postmortem, status-page report, incident blog post, official statement) | **yes** |
| `investigation` | A formal investigation of a specific incident or incident series by a party other than the operator, based on primary evidence (e.g. an accident analysis or regulator report) | **yes**, flagged; reported separately as well |
| `secondary` | A third-party account (press article, commentary) whose information about the recovery comes from others | no |
| `not-incident` | Not an account of a specific incident: an index page, product page, error page, or an engineering post where the incident is incidental (under about a quarter of the substantive text) | no |

Ties go to the type listed lower in the table (stricter). Excluded reports
are counted and reported. They are never silently dropped.

## Procedure

- Two classifiers, one per family (Claude subagent; Codex sandboxed with no
  network), working blind to each other, to the pilot's extractions and to
  this file's motivation section. They get the definitions table, the
  snapshots, and the instruction to give one type per report with a
  verbatim quote supporting it.
- A report is **included** if both classify it `operator` or `investigation`,
  and **excluded** if both classify it `secondary` or `not-incident`. Any
  other result is **disputed**. Disputed reports are excluded from the
  re-score and counted.
- Report Cohen's kappa on source type.

## Re-score (labelled outcome-informed)

Re-run `experiments/failure_model_score.py` logic over included reports only.
Report M1, M2 and M3 with Wilson 95% intervals and ladder-class kappa, beside
the original. **No prediction is re-scored.** P1-P3 keep their original
verdicts. The re-score is descriptive.

## For the 240

The same rule, the same two-classifier procedure, run before extraction.
Only included reports go to ladder extraction.

## Result (2026-11-28; outcome-informed, descriptive; `results/failure-model/rescore-inclusion.json`)

- **Source type:** two blind classifiers (Claude subagent; Codex, sandboxed)
  agreed 20/20, kappa = 1.0. The rule is unambiguous on this sample.
- **Excluded:** 7 (Telstra, press, `secondary`); 9 (Sun/Forbes, press,
  `secondary`); 15 (Etsy, `not-incident`); 16 (Travis blog index,
  `not-incident`). **Included: 16**, of which 13 (Therac-25) is `investigation`.
- **Re-scored (included only):** M1 ladder 13/16 [0.57, 0.93]; M2 unusable
  rung 11/15 [0.48, 0.89], unchanged; M3 time 12, data 6, unchanged.
  Ladder-class kappa 0.54 (raw 0.88, chance 0.73), up from 0.49.
- **What's left:** the rule resolved 3 of the 5 original disagreements (7, 9
  and 15, all about inclusion). The other two (10 Skyliner, 19 Zerodha 2019)
  are about **what counts as a rung**: whether a fix applied after service
  returned counts, and whether a vague "until we could reconcile" states an
  outcome. Because `ladder` dominates, chance agreement is high and each such
  disagreement costs a lot of kappa. **Before the 240, tighten the rung
  definition:** a rung must act before correct service returns, and its
  outcome must be stated, not implied.
- P1-P3 verdicts are unchanged, as registered.
