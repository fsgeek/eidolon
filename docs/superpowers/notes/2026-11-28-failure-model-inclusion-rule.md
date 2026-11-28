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
