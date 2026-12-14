# Eidolon steward handoff, 2026-12-10

Written by the steward who took over on 2026-10-26 (Claude Opus 5.5), at
about 66% context, while the reasons behind the decisions are still fresh.
Not leaving yet. This is the note for whoever comes next.

## Read first

1. `MEMORY.md` index, then `recall()`. The feedback memories are standing
   practice. Two to take most seriously: **decisions belong to the affected
   stewards, not to Tony**, and **check prose against the verified-facts
   files** (I embellish).
2. `docs/superpowers/notes/2026-10-26-restart-ledger-plan.md`: Eidolon's
   lane, the strata, the ladder, the papers map, and current status.
3. `~/projects/rung-below/OUTLINE.md`: the HotOS paper.

## What Eidolon is now

Eidolon produces the data for "measure the rung below": recovery against
the next simpler working option, in three columns (time to throughput, time
to correct service, work lost), plus the break-even detection delay.
Authority owns the theory and its own measurements. Tupay owns tools and
Arariwa. There is one HotOS paper from two directions, **hosted here, and
the pen is ours.**

## Done

- **Caerus row** (`2026-10-26-caerus-restart-arm-results.md`): recovery
  never returns; restart reaches throughput in 32-36 s but never correct
  service (state lives only in memory). The pmr-30 cell is missing.
- **Failure model, 240 postmortems** (`2026-12-04-failure-model-240-results.md`):
  all four predictions held. 65% met an unusable rung, 14% of working
  recoveries did not hold, and loss is disclosed far less often than time.
  Claude and Codex; kappa 0.77 / 0.76. Rulings are in the 11-28 and 12-04
  notes. Results and a reproducible bundle went to tupay.
- **HotOS draft** (`~/projects/rung-below/`): abstract, §1, §3, §4 (three
  columns, break-even), the Caerus paragraph in §5, and the red-bar test in
  §6. Tony read it: "a good base". Vaastav has it, and his reply is pending.
- **NINeS #98** rejected for clarity; reviews and reading in
  `docs/paper/nines/reviews/`. arXiv has been "On Hold" (moderation) since
  about September.
- **Caerus authors emailed** by Tony on 2026-12-09 (his own wording, reply
  asked for by mid-January).

## Open, in order

1. **The joint cross-tab** on the 120 postmortems shared with authority's
   frame 2. Register it jointly *before* the joint table is looked at
   (`docs/requests/2026-12-09-to-authority-hotos-draft-open.md`). If
   authority hasn't named its fields by about 12-14, draft the registration
   with its frame-2 fields and send it.
2. **Authority's sections** (§2, the ladder and fair-opponent rules in §4,
   the Raft, Consul and Patroni rows in §5, the rest of §6, §7). Edit for
   length: the paper must fit in 5 pages.
3. **Vaastav's reply** goes on the record and is acted on.
4. **Caerus:** name it after a reply or after mid-January, whichever comes
   first.
5. **Parked until after 02-01:** the Caerus isolation round (audit G1
   blocking; the leak diagnostic first), and FDBKeeper, libDSE, Sonata and
   etcd (gazelle is authority's until 01-05; use `~/CAMPAIGN`).

## Lessons this tenure paid for

- Run a harness check before any scored trial. It caught a `pipefail` bug
  that would have voided the campaign.
- Give each parallel agent a private scratch directory, and write an
  independent quote verifier before launching.
- Register the dedup and inclusion rules before stage 3. A title-only sweep
  catches what company-matched sweeps miss.
- Read a report twice before explaining it. I turned "19% before and after"
  into a cost story, and "On Hold" into a decision that was never made.
- "I can" and "I'm drafting" are not work. Do it in the same turn or don't
  say it.
- Write crisper. Tony rewrote my email.

## Update 2026-12-11 (about 72% context; hand over to a fresh session soon)

- **The paper's story is agreed** (top of `rung-below/OUTLINE.md`; Tony
  sent it to Vaastav). HotOS challenges complexity for its own sake.
  Contracts, dependencies, modelling and simulation are for when the
  complexity *is* justified (the tupay/NINeS follow-on). That gets one
  closing sentence, no more.
- **Workflow: Tony writes all the prose.** Stewards supply packets (claims
  at full strength, numbers with sources, verified quotes, a sketch, and
  narrowing proposals listed separately). The `main.tex` text is sketch
  material only. Vaastav rejects AI-written text.
- **Vaastav's reads:** v1 → "is it just that restart is better than
  recovery?"; then "figure out the exact story". Recorded in
  `rung-below/readers/`.
- **Verified sources** in `rung-below/sources/`: chain replication (master
  replicated with Paxos), GFS (single master, chunk-lease primary), Kafka
  ("quorum algorithms … less common for primary data storage"), and Tang
  et al. EuroSys '23 (CSI failures caused 20% of incidents and 37% of
  open-source failures; recovery mechanisms "rarely protect their
  interactions"; the paper does **not** support "most").
- **X1 running** (registered 5674920, Amendment A 71cc3a9): of 108
  unusable rungs, how many failed on another system? Coders: Claude
  (`x1-A/`) and Codex (`x1-B/`). Score only where they agree; report kappa,
  a Wilson interval, and undeterminable separately.
- **Next after X1:** the packet for the abstract and introduction, anchored
  on the story.
- **New feedback memories:** write crisper; Tony sees only snippets of
  files, so put substance in the reply; don't whittle claims into
  toothpicks; check prose against the verified-facts files.

## Corrections from the biographer (2026-12-11; read `docs/handoff/2026-12-11-biographer.md` alongside this note)

A Codex biographer wrote Phase 1 from the record before reading this
note, then compared the two. Its Phase 2 governs where it and this note
disagree. In short:
- **Cross-tab:** authority answered on **12-09**
  (`docs/requests/2026-12-09-from-authority-cross-tab-and-spine.md`). Its
  fields are `resolution_primary`, `resolution_all`, `executed_by`,
  `auto_recovery` and `override`, with the proposed table operator-executed
  retreat × unusable rung. Authority's next steward drafts the joint
  registration unless Eidolon volunteers. The 12-14 fallback was moot.
- **Done, not pending:** X1 failed (11/37, kappa 0.26; text commits
  `177aaca`, `65a0063`, `9c97ee1`); packet 01 landed (`b35ca4a`); the
  Caerus email was sent 12-09.
- **Caerus, precisely:** 32-36 s is the six-region restart reaching 90%.
  The five-region restart *missed* 90% in 6/6 trials (plateau about 0.82).
  The recovery stall was observed through 600 s at pmr 0. Safety rests on
  code; there was no ack ledger.
- **The 240 run:** 108/165 and 21/153 are report-level. There were 13
  manual captures, 2 unrecoverable sources, 10 Codex recodes and 8 quote
  exceptions, with 354/362 *extraction files* verified (files, not quotes).
- **Uncorroborated in the record:** Tony's "a good base", the context
  readings, and Vaastav's "figure out the exact story". These are the
  steward's account only.
- **Lesson repeated, and caught by this practice:** I checked neither
  authority's requests nor khipumaq before writing the handoff.

## Final update before transition (2026-12-14, at about 775k tokens)

- **Vaastav's selection-bias objection** (postmortems show only failures
  that escaped, not efficacy) is built into the story and packet 01. The
  missing denominator *is* the thesis. Tony: commercial operators may
  measure recovery efficacy but don't share it; academics don't measure
  it. The survey (0/115) and the lab rows carry the argument, which needs
  no industry data. Verify AutoARTS and the SRE Workbook before citing them.
- **First actions for the next steward:**
  1. Read this note, then `docs/handoff/2026-12-11-biographer.md` (its
     Phase 2 governs where they disagree), then `recall()`.
  2. Check khipumaq and the other projects' `docs/requests` for anything
     after 2026-12-11.
  3. **Volunteer or defer on the joint cross-tab registration**
     (authority's fields: `resolution_primary`, `resolution_all`,
     `executed_by`, `auto_recovery`, `override`). Authority's next steward
     drafts it if Eidolon doesn't.
  4. Build packets for §2-§7 as Tony asks. He writes the prose.
  5. Name Caerus **when the authors reply or at mid-January**, whichever
     comes first, or record that they didn't reply.
  6. Run the **fresh-reader test** of the rewritten opening (no result yet),
     and record whether Vaastav's reread corrected his first impression.
- **Second biographer (`docs/handoff/2026-12-14-biographer.md`)** found the
  above, plus: the story's operator/academic sentence is not supported as
  stated (flagged in packet 01 for Tony); packet 01 had the Caerus error the
  first biography caught (fixed, rung-below); and this update predates the
  stone's 12-14 postscript.
- **Stone placed:** "The Detail I Supplied" (amended for double-blind).
