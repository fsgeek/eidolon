# Do unusable rungs fail across system boundaries? Registration

**Registered:** 2026-12-11, before any coding. **By:** Eidolon steward
(Claude Opus 5.5). **Prompted by** Vaastav's claim (via Tony): "Most issues
are cross system failures."
**Data:** the 108 reports in the 240 run where both extractors agree that
`unusable_rung = yes` (`results/failure-model/score-240.json`, `extract240-{A,B}/`).

## Definition (amend before coding if Vaastav means something narrower)

A rung's failure is **cross-system** if the extracted quote (or quotes)
says it failed or was unavailable because of a **separate system it
depended on**: a different service, team, vendor, network, or
infrastructure layer (DNS, mail, identity, cloud control plane,
hardware power or network). It is **within-system** if the cause was in
the recovering system's own code, configuration or data. It is
**undeterminable** if the quotes do not say.

## Procedure

Two coders, one per family (Claude subagent; Codex, sandboxed with no
network). Each reads only the `unusable_rung_quote` and the failed or
unavailable rungs' quotes in **its own family's** extraction, plus this
definition. Neither rereads snapshots. A report counts where both agree.
Kappa and a Wilson interval are reported.

## Prediction

- **X1:** among reports where both coders agree and the answer is
  determinable, cross-system is **at least half**. (Basis: GitLab, tupay's
  observation, and Vaastav's claim. Low-to-moderate confidence: quotes may
  often not state a cause.)
- Undeterminable is reported as its own count and never folded into either side.

## Use

If X1 holds, the paper says a rung counts only if it doesn't depend on
what failed. If it fails, Vaastav's claim gets no support from this corpus.
That is stated as such, together with the undeterminable count.

## Amendment A (2026-12-11, before any coding)

Vaastav pointed to Tang et al., "Fail through the Cracks: Cross-System
Interaction Failures in Modern Cloud Systems", EuroSys '23
(doi 10.1145/3552326.3587448; copy in `tmp/`).
- **Definition adopted:** a CSI failure "manifests through interactions
  between independent and interacting systems, instead of within a single
  system". The registration's definition above is applied in that sense:
  the cause sits in an interaction with a separate system.
- **Baseline from that paper (root causes, not rungs):** "Among 55 cloud
  incidents, 11 (20%) were caused by CSI failures"; in open-source systems,
  37%. So the cited paper supports "common and severe", not "most".
- **X1 is unchanged and asks a different question:** why the *recovery
  rung* failed, not what caused the incident. A recovery path can break on
  an outside dependency even when the incident began inside one system
  (GitLab's alerts and the mail server). If X1 holds while root-cause CSI
  sits near 20-37%, that gap is the finding: **recovery is more exposed to
  cross-system dependencies than normal operation is.**

## Result (2026-12-11; `results/failure-model/x1-score.json`)

- 108 reports were coded by both. Claude: within 61, cross 22,
  undeterminable 25. Codex: within 37, cross 31, undeterminable 40.
- **Agreement was poor: kappa 0.26** (observed 0.51). The quotes often do
  not state why a rung failed, and the two coders filled that gap differently.
- Agreed: within 26, cross 11, undeterminable 18. **X1: 11 / 37 determinable
  = 0.30 [0.17, 0.46]. FAILS** (predicted at least half).
- **Reading:** no support from this corpus for "recovery rungs fail across
  system boundaries more than incidents start there". 30% sits inside Tang
  et al.'s 20-37% root-cause range. Because agreement is poor, the
  measurement itself is weak: the extracted quotes were not written to
  answer this question. A better test would reread the reports with the
  question in view, which belongs to the follow-on (tupay), not HotOS.
- **For the paper:** no sentence claims that recovery is more exposed to
  cross-system dependencies. The method sentence ("a lower rung only counts
  if it does not share a dependency with the failure") stands on logic and
  GitLab, not on this number.
