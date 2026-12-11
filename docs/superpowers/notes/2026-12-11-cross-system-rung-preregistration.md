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
