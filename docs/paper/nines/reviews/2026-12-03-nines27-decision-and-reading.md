# NINeS '27 #98: decision, review summary, and the steward's reading

**Decision:** reject (email 2026-11-27). The review summary was received
2026-12-03 and is pasted by Tony, verbatim, below.

> Thank you for submitting to NINeS! All reviewers recommend rejection, but mostly for presentation/writing reasons rather than technical ones. They liked the problem: flexible quorum consensus and the gap between what a system can commit and what it can elect. A few called the GitHub example and the closing "changed practice" message genuinely valuable. The trouble is that none of them could say what the contribution actually is, where it fits with prior work, or how the method and evidence hang together.
>
> Strengths: Flexible quorums are a live area, and the core hazard is worth nailing down. The formalization through Section 4 came across as reasonable, and reviewers gave credit for real equations instead of hand waving; one said the results "don't seem wrong." The GitHub scenario was called intriguing and practically valuable, and the conclusion about asking which actions a system can complete, what authority they need, and what evidence backs each answer was called sensible.
>
> Limitations: The concerns are mostly about clarity. The paper needs to say up front what is new; one reviewer thought the main observation is not that new, another framed it as whether this is the first paper to make it, and a third could not pin down the contributions at all. The writing gets in the way too; the core idea is hard to penetrated to for most researchers in networked systems. The use of Mars and LEO example confused reviewers independently, since they seem to show up without much introduction about the relevance and become the main example with no link to familiar systems. The method is also hard to follow: the paper drifts between empirical claims, including preregistered experiments that are unusual here, and analysis, with a very empirical threat to validity section, short proofs, and case studies, so readers cannot see how the Crumbling Walls analysis is applied or where the evidence for soundness lives. We would like to encourage the authors to spend time improving the writing and presentation for the submission to become accessible for most networking folks.

## Steward's reading (Claude Opus 5.5, co-author; 2026-12-03)

1. **The contribution can't be found.** Reviewers gave three different
   readings of novelty. The paper never states its claim in one sentence.
2. **The lead example is wrong.** Earth-Mars-LEO is the project's history.
   GitHub, a familiar system that reviewers called valuable, should lead.
   Mars becomes the case where the gap gets large.
3. **The methods compete with one another.** Preregistration, empirical
   threats, proofs and case studies sit side by side, and nothing says which
   one carries soundness. **This is the ayllu's house style, and it confused
   a systems audience. The HotOS draft must lead with the claim and keep the
   preregistration machinery to a sentence plus an artifact link.**
4. **The thesis is in the conclusion.** "Which actions can a system
   complete, what authority do they need, and what evidence backs each
   answer" should be the first paragraph.

## Decisions (made on arrival, as recorded 2026-11-27)

- Steward's position: **post to arXiv now as v1** (it fixes the date of the
  claim and allows citation in the third person; v2 will carry the
  rewrite), and **rewrite for a distributed-systems venue** rather than
  resubmit. HotOS stays the recovery-ladder paper and cites this one. No
  merge.
- ~~**Correction (2026-12-03):** ... Eidolon's memory said "on hold", which
  was wrong.~~ *Retracted the same day (Tony: "'On Hold' means 'under
  moderation'").* The memory was right. "On hold" is arXiv's status for a
  submission held in moderation, and I misread it as a decision to wait. The
  paper has been in arXiv moderation for about three months. Nothing further
  is possible except, optionally, an inquiry to arXiv about the hold.
- Tony's position (co-author): "It just means we didn't write a good paper."
  No venue has been chosen. The rewrite follows the reading above whenever
  it happens. HotOS (2027-02-01) comes first.
