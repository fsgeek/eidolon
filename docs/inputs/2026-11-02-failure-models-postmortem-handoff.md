# Failure Models from Incident Postmortems
## Research handoff for Tupay / Eidolon / Authority

**Prepared:** 2026-11-02  
**Status:** Research background and proposed experiments; **not** a completed systematic review or a validated taxonomy.  
**Purpose:** Preserve the sources, distinctions, hypotheses, and experimental opportunities identified in discussions of the 2017 GitLab outage, postmortem corpora, recovery economics, and authority transitions. The document is written so a new research instance can use it without needing the original conversation.

---

## 1. Executive orientation

A rich public corpus of operational incident postmortems exists. It is already used in research to classify root causes, secondary contributing factors, remediation actions, and **metastable failures**. Repeating a general “LLMs cluster postmortems by cause” study is unlikely to be novel. A more focused opportunity is to reconstruct **failed assumptions and causal propagation across architectural boundaries**, especially:

1. **Recovery-path dependencies:** mechanisms intended to recover a service depend on resources or services that become unavailable in the failure being recovered from.
2. **Recovery-path transitions:** an operator or automated process tries one repair or restoration mechanism, discovers that its preconditions do not hold, and falls back to another; the transition itself can destroy options or consume significant time.
3. **Authority transitions:** old and new participants/configurations disagree, or dependent services act on stale views, about who may perform a state-changing operation. This is a *hypothesis to test*, not an explanation to retrofit onto every incident.
4. **Observation failures:** protective processes can fail silently because the signals conveying failure are themselves dependent on an unavailable or misconfigured mechanism.

The intended result is not merely an incident taxonomy. It is a way to turn **evidence-grounded, historically observed failure patterns** into explicit service-contract assumptions, abstract failure models, concrete test twins, and observable properties that **Tupay** can investigate. **Levadura** is a candidate mechanism for document analysis, evidence extraction, and cross-document pattern discovery. The document does **not** assume a particular implementation or remit for Eidolon; it is a shared research input.

### Keep three research threads distinct

- **HotOS / recovery COST:** A five-page provocation about measuring the incremental benefit of complex recovery mechanisms relative to the rung immediately below them. A reader should be able to run the proposed baseline test on their own system. Central measures: **return to correct useful service**, **acknowledged work/data lost**, costs, and failure coverage. This is not primarily an authority-transfer paper.
- **Authority-transfer research:** Examine when control actually moves between participants/configurations and whether *dependent services* respect that transition. Its novelty must be demonstrated against existing reconfiguration, fencing, lease, epoch, and leader-election work.
- **Tupay / failure-model verification:** Specify service contracts and failure assumptions; construct abstract/concrete **test case twins**; use heterogeneous review and observation/probes to check behavior, particularly across dependent services.

Postmortem mining could help all three, but should not cause their claims to collapse into a single, unfocused project.

---

## 2. Motivating case: GitLab's January 31, 2017 database outage

**Primary source:** [GitLab: *Postmortem of database outage of January 31* (published February 10, 2017)](https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/) [R1].

### Evidence-grounded sequence

1. Elevated production database load contributed to PostgreSQL standby replication lag. Required WAL segments had been discarded; WAL archiving was not enabled, so the standby needed a new base backup.
2. Engineers cleared the standby's data directory and attempted `pg_basebackup`. The tool appeared to hang; replication-connection and PostgreSQL configuration problems complicated recovery, and expected behavior was not documented clearly enough.
3. During a later attempt to clear the presumed standby database directory, an engineer accidentally operated on the **primary**. About 300 GB was removed before the command was stopped.
4. **Replication recovery was unavailable:** the secondary had already been cleared and the primary was now damaged.
5. **Conventional backups were absent:** `pg_dump` 9.2 ran against PostgreSQL 9.6 and failed. Because the backup command ran on an application server without a PostgreSQL data directory, packaging/version-selection behavior selected the older client.
6. **Backup failure alerts were not received:** cron-generated emails failed DMARC checks and were rejected. The failed backup path went unnoticed.
7. **Azure disk snapshots** were enabled for some other servers, but **not** the database servers.
8. **The remaining path was a staging LVM snapshot**, created roughly six hours before the destructive command. Restoration involved substantial data movement from relatively slow staging disks, selected partly for cost reasons. GitLab reports roughly **18 hours for the data copy** and an outage of roughly **18 hours**; these are related but distinct measurements.
9. The recovered database state was from **17:20 UTC**. GitLab estimated the loss of approximately **5,000 projects, 5,000 comments, and 700 user accounts**; repositories and wikis were not lost.

### Why this is a useful *recovery ladder* example

| Candidate recovery rung/path | Observed precondition or failure | Consequence |
|---|---|---|
| Live primary | Damaged by a recovery operation on the wrong host | Not a viable source |
| Replicated standby / failover | Standby was behind and had been cleared for rebuild | Unavailable |
| Scheduled `pg_dump` backups | Version mismatch caused dump failures | No recent dump to restore |
| Backup monitoring/alerts | DMARC rejection hid backup failures | Operators had an incorrect picture of readiness |
| Database disk snapshots | Not configured on database hosts | Unavailable |
| Staging LVM snapshot | Present and relatively fresh, but on slow storage | Worked, with long restoration time and lost changes |

This shows that **nominal recovery capabilities are not equivalent to usable recovery capabilities** and that *the effective recovery rung is discovered under the actual failure conditions*. Importantly, it does **not** demonstrate that a particular hypothetical recovery algorithm would have improved the incident.

### Candidate abstractions (interpretations; not quoted GitLab findings)

- A **recovery mechanism depends on preconditions** that may themselves be invalidated during failure.
- **Failure of a safeguard can be hidden by failure of its reporting path** (backup job → cron email → DMARC receiver).
- A recovery action can **reduce future recoverability**: state-changing repairs are part of the failure model, not necessarily outside it.
- **Identity/authority confusion** may be relevant when repair actions target a primary versus a replica. **Do not automatically code this as a consensus/authority-handover violation**; the postmortem more directly supports target confusion during manual recovery.
- Storage economics matter to realized recovery: low-cost staging storage contributed to long data-transfer time.

An analysis should separate documented events from interpretive, generalizable hypotheses.

---

## 3. Public corpora and reusable data resources

**Counts below are website-reported snapshots checked on 2026-11-02, not permanent dataset properties.** Corpora overlap substantially and may contain different levels of detail. Before bulk retrieval, check use terms, robots/access restrictions, and original authors' rights.

| Resource | What is available / size | Likely use | Limitations / cautions |
|---|---|---|---|
| **[postmortem.io](https://postmortem.io/)** [R2] | **839 total entries**: **767 incidents** and **72 shutdowns**; **262 companies**; tagged index (e.g., 191 database-tagged entries). | Discover candidate incidents across organizations/years; tags for targeted sampling. | Not all entries are incident postmortems. Index/metadata availability does not imply a sanctioned full-text API or bulk redistribution rights. |
| **[postmortems.app](https://postmortems.app/)** and **[source repository](https://github.com/icco/postmortems)** [R3] | **242 annotated postmortems**, **111 companies**, **8 categories**; **38** tagged `cascading-failure`. JSON exposed at **[postmortems.app/output/](https://postmortems.app/output/)**; repository contains entry data. Metadata repo states **GPL-3.0**. | Small machine-readable seed corpus; labels for comparison or an annotation smoke test. | Category tags are not exhaustive mechanism labels. **GitLab 2017 is not tagged `cascading-failure`** in this index despite its multi-stage recovery complications. Metadata license does not automatically license linked originals. |
| **[danluu/post-mortems](https://github.com/danluu/post-mortems)** [R4] | Long-running public list of links to postmortems. | Broad source discovery; cross-reference and deduplication. | Primarily an index, not a uniformly structured causal dataset. |
| **[The VOID](https://www.thevoid.community/)** — community incident database (formerly associated with Verica) [R5] | Large collection of publicly described software incidents; used as source material in several empirical studies. | Larger sampling frame; study-to-study comparability. | Confirm current export/API terms and full-text availability before writing an importer; incident narratives may be sparse. |
| **[BYU-SE post-incident-evolution replication data](https://github.com/BYU-SE/characterizing-post-incident-evolution)** [R6] | YAML annotations, extraction/coding guide, VOID selection/filtering files. | Reuse annotation methodology and inspect how another study maps narratives to system changes. | Incident text itself is deliberately **not** included; URLs point to original reports. |
| **[Google SRE Workbook: postmortem practices](https://sre.google/workbook/postmortem-culture/)** [R7] | Public templates, metadata fields, description of internal trend analysis, and tool design; not a public dump of Google's internal archive. | Reporting schema inspiration: incident timeline, affected components, severity, detection, and response. | An example of industry practice, **not** an openly retrievable corpus of thousands of internal reports. |

**Initial retrieval recommendation:** start with the explicitly machine-readable `postmortems.app` metadata, attach original-report links, sample substantive original reports through the indices, and add VOID only after confirming practical access and terms. Deduplicate by normalized primary-source URL, organization, approximate incident time, and canonical title—not by title alone.

### Important categorization caveat

“Cascading failure” is not always defined the same way. The `postmortems.app` category is commonly associated with resource exhaustion, retries, load propagation, etc. GitLab is a cascade of **failed recovery options and broken safeguards**. Do not treat the absence of that tag as proof the incident lacks cascading consequences; likewise do not force an expansive definition onto studies using narrower terminology.

---

## 4. Relevant prior research: this field is not empty

The general task of mining postmortems is established. Read these **before** claiming novelty.

| Work | Verified scale / result | What it covers | Residual opportunity |
|---|---|---|---|
| **Dogga et al., *AutoARTS: Taxonomy, Insights and Tools for Root Cause Labelling of Incidents in Microsoft Azure*** (USENIX ATC 2023) [R8] | **>2,000 incidents across >450 Azure services**. Hierarchical contributing-factor taxonomy and automated labeling aid. | Multi-factor root causes beyond an inadequate single label. | Causal **recovery-path** transitions and executable tests are a different target; don't imply AutoARTS ignores all contributing interactions. |
| **Huang et al., *Metastable Failures in the Wild*** (OSDI 2022) [R9] | Examined hundreds of public reports; conference abstract says **22 metastable cases from 11 organizations**. A related USENIX `;login:` article describes **21** identified cases; verify the paper's final definition/sample when reporting an exact count. | Mechanism-centric discovery: triggers, self-sustaining amplification, and recovery. Very relevant methodological precedent. | Can other recurring causal subgraphs be identified without merely renaming metastability or cascading failures? |
| **Muresan, *What Secondary Issues Contribute to Operational Problems?*** (TU Delft thesis 2025) [R10] | **1,500 public postmortems**; categories include communication, monitoring/transparency, and documentation failures; paper reports **81.9%** manual-annotation accuracy. | Secondary issues that amplify incidents. | Distinguish a generic “monitoring deficiency” from the exact broken **dependency chain** behind it. |
| **Georgiev, *Anatomy of a Fix: Analyzing Solution Patterns in Public IT Incident Reports*** (TU Delft thesis 2025) [R11] | **1,268 VOID reports**, six remediation categories; **76%** lacked disclosure of a specific technical solution. | Broad remediation classification. | The high missing-information rate may constrain any fine-grained recovery-ladder analysis. “Undisclosed” is not “no recovery.” |
| **Aldea, *Understanding Software Failures Through Incident Report Analysis*** (TU Delft thesis 2025) [R12] | **348 VOID reports**; LLM extraction of triggers, causes, impact, remediation; clustering into incident archetypes. | General incident characterization and clustering. | Test whether a causal/contract representation generalizes better than thematic clusters. |
| **Amvrosiadis & Bhadkamkar, *Getting Back Up: Understanding How Enterprise Data Backups Fail*** (USENIX ATC 2016) [R13] | **775 million backup jobs from >20,000 installations across 3 years**. | Empirical failure characteristics of backup jobs, especially configuration-related problems. | A backup **job** succeeding differs from a system completing a verified **restore to service**. Strong baseline context for recovery COST. |
| **McSherry, Isard & Murray, *Scalability! But at what COST?*** (HotOS 2015) [R14] | A competent single-threaded laptop baseline outperformed many published distributed graph-processing configurations. | How simple baselines can expose complexity without benefit. | Direct inspiration for the **recovery ladder test**, not evidence about recovery mechanisms. |

**Novelty assessment (provisional):** Incidents-as-data, multi-factor analysis, secondary-issue classification, and mechanism-specific searches have all been done. A plausible new *research question* is whether **evidence-grounded recovery and authority-transition patterns, extracted from held-out incidents, can generate tests that find weaknesses in independently specified systems**. This is not yet an established result, and there may be adjacent work still to identify.

---

## 5. Candidate *failure mechanisms* to look for

**These are a proposed working vocabulary, not a validated taxonomy.** Mechanisms may overlap; one incident may exhibit several.

| Working class | Characteristic causal pattern | Candidate test invariant or probe |
|---|---|---|
| **Protection depends on the protected service** | Recovery, failover, or control plane requires the resource it is supposed to rescue. | Disable the primary dependency and see whether the recovery path still meets its contract. |
| **Silent protection failure** | Backup/replication/monitoring fails and its failure signal is lost or untrusted. | Detect the absence of recent independently verified recovery points; break alert transport separately. |
| **Recovery destroys recovery options** | Repair changes or deletes state needed by alternative procedures. | After every step, check whether at least one usable recovery path remains, where such a property was promised. |
| **Repair/rollback creates a new failure** | An attempted fix changes configuration, identity, load, or durable state in an unsafe way. | Model recovery actions as state transitions with explicit preconditions, authorization, and postconditions. |
| **Stale configuration / stale authority** | A dependent component continues acting under an obsolete view during handover. | Delay updates and verify old-authority fencing and new-authority enablement. |
| **Split or missing operational authority** | Multiple actors can perform conflicting operations, or none can progress. | Test safety (no conflicting authorized state changes) separately from liveness (eventual progress). |
| **Feedback amplification / metastability** | Retries, queues, lock contention, or repair load sustain an outage after the original trigger disappears. | Remove the initiating fault; check whether goodput recovers without additional intervention. |
| **Hidden common-mode dependency** | Nominally redundant recovery paths share a failure domain. | Disable a shared dependency and check whether both nominal backups/failovers remain viable. |
| **Restoration bottleneck at the bottom rung** | Backup exists, but transfer, bootstrapping, schema repair, or validation dominates outage duration. | Measure end-to-end return-to-service, not just backup creation or copy completion. |
| **State survives but is not usable** | Restoration yields bytes but not an operationally valid system (IDs, secrets, permissions, downstream state, side effects). | Verify invariants and correct useful work after restore—not only process startup. |

A richer representation will identify the **edge** that carries the cascade: dependency, amplification, invalid assumption, stale observation, authority transition, destructive action, or shared failure domain. Avoid inferring an edge merely because two events occurred close together.

---

## 6. Concrete extraction schema for Levadura (suggested)

For each incident, store:

- `incident_id`, `canonical_source_url`, `source_title`, `organization`, `date_range`, `collection_ids`, `retrieval_timestamp`, `document_hash`, `content_rights_note`.
- `source_quality`: original operator postmortem / secondary summary / aggregator metadata / unclear; note redactions and missing details.
- `timeline_events`: event ID, bounded timestamp or ordering, actor/component, operation, observed outcome, **verbatim evidence excerpt with source location**, uncertainty.
- `component_contracts`: component, stated/assumed contract, dependents, failure boundary, evidence status (`explicit` / `inferred` / `unknown`).
- `causal_edges`: `source_event -> target_event`, *mechanism label*, evidence, alternative explanation, confidence justified by evidence.
- `safeguards`: intended protection, prerequisite, validation status, observed failure (if any), detection path.
- `recovery_attempts`: starting state; proposed action; preconditions; dependencies; authority required; outcome; new state; new/removed recovery options; duration when reported.
- `recovery_outcome`: return-to-service definition, time interval, acknowledged/committed data loss, approximate RTO/RPO if justified, not-reported fields.
- `authority_transitions`: prior authority, subsequent authority, effective-time rule, fencing/epoch evidence, stale dependents, actual violation, or `not_evidenced`.
- `candidate_patterns`: pattern ID, extraction rationale, source-backed nodes/edges, disconfirming evidence, domain-transfer hypothesis.
- `epistemic_status`: `observed`, `reported_by_operator`, `inferred`, `counterfactual`, `unknown`. Do not collapse these states.

**Minimal example (conceptual):**

```yaml
incident_id: gitlab-2017-01-31-db
source: https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/
claim:
  type: safeguard_dependency_failure
  text: Backup failure emails were rejected; the backup failures went unnoticed.
  epistemic_status: reported_by_operator
  evidence_locator: "Broken recovery procedures > Database backups using pg_dump"
mechanism:
  from: backup_job_failure
  via: rejected_failure_notification
  to: undetected_absence_of_backups
  edge_status: supported_by_source
candidate_test:
  action: reject_notification_messages
  check: independent_recency_alarm_for_restorable_backup
  status: proposed_not_executed
```

**Critical distinction:** a valid citation supports a *claim about the narrative*; it does not by itself validate a **causal inference** or demonstrate that a generated test detects the suspected flaw. Use at least four stages: source available → evidence retrieved → claim cited → independent assessment that the evidence supports the claim *and* the causal interpretation.

---

## 7. Suggested pilot and falsification plan

### Stage A — Preregister an extraction target

Ask a narrow question: **Can Levadura identify independently checkable recovery-path failure mechanisms and transitions more reliably than a generic incident-category approach?** Define scoring and exclusion rules *before* seeing the results. Include an explicit `insufficient evidence` outcome.

### Stage B — Build a small, deliberately diverse sample

- Begin with approximately **20 detailed reports** for schema development, then **50–100** for a preregistered pilot, if the reports are sufficiently detailed.
- Stratify by failure domain and decade: databases/storage, control planes, networks, cloud providers, distributed logs, security/configuration, and operational recovery.
- Include **negative controls**: incidents with an initiating fault but no documented recovery-path cascade or authority transition.
- Deduplicate across postmortem.io, postmortems.app, danluu, and VOID. Store original URLs and retrieval evidence.
- Record the **fraction of reports excluded because important causal or recovery facts are missing**. The 76% remediation nondisclosure result [R11] is a warning, not a prediction of the same rate under this schema.

### Stage C — Extract mechanisms, not just labels

Run separate passes: (1) timeline/events, (2) safeguards and recovery paths, (3) causal claims, (4) candidate recurring subgraphs. Keep prompts/models and corpus partitions stable, and preserve per-claim supporting text. Ask heterogeneous reviewers to challenge each proposed causal edge and seek alternative explanations. Do not select only the dramatic cases.

### Stage D — Evaluate on held-out incidents

Test whether patterns learned on one subset account for **previously unseen recovery transitions or propagation mechanisms**, judged by independently prepared annotations. Measure precision/recall or adjudicated support at the *edge / mechanism* level as well as at the incident level. Report negative results and disagreements; separate “not disclosed” from “not present.”

### Stage E — Make the *Tupay* jump

Take a small number of high-confidence abstract patterns and instantiate them as **test case twins** against independently specified service contracts. Compare whether the resulting tests expose a real contract violation versus random faults or familiar chaos-testing scenarios. A scenario is not a result until it is executed and the alleged violation is independently established.

### Stage F — Track outcomes without inflating claims

Useful outputs even if the main hypothesis fails:

- an evidence-backed corpus with documented uncertainty;
- a taxonomy of **unavailable versus unreported** recovery paths;
- a list of counterexamples disproving tempting generalizations;
- reusable test cases for the baseline recovery model;
- negative findings on the limits of public postmortems.

**Avoid this inferential error:** reported incident proportions are not probabilities of failure in deployed systems. Publication selection, organization size, impact severity, reporting style, changing technologies, and overlapping indices all bias the sample.

---

## 8. How this connects to the three active research directions

### A. HotOS: the recovery ladder is a *test the reader can run*

The planned provocation follows McSherry et al.'s COST methodology: compare a sophisticated mechanism with a **competent simple baseline** rather than rewarding complexity for its own sake. The proposed experiment for a safe test deployment is:

1. Select a failure the current recovery mechanism claims to tolerate and define the correctness target.
2. Inject it; measure elapsed time until **correct useful service** returns and the **acknowledged data/work lost**.
3. Descend **one rung** to the next simpler **viable** recovery mechanism; repeat under comparable conditions.
4. Measure incremental cost: hardware, steady-state overhead, state replication/backup expense, operational labor, complexity, and verified failure coverage.
5. Report tradeoffs, including failures the lower rung cannot handle; do **not** compress incompatible service/durability outcomes into one misleading number.

A backup restore is a useful bottom rung, but not a forced operation in every design. The historical **Episode vs. BSD FFS** lesson is that a system can eliminate a recovery operation rather than merely accelerate it: BSD FFS traditionally needed post-crash `fsck`; Episode integrated consistency/recovery work into mounting, so *time to a usable filesystem* was the meaningful comparison, not time spent performing a nonexistent `fsck`.

**Postmortem contribution to HotOS:** a memorable motivating case (GitLab) and perhaps a compact characterization of recovery paths found unavailable. A comprehensive corpus mining result is **not required** for a five-page argument and should not dilute it.

### B. Authority: operational handover as its own contract

Working conceptual distinction:

- **Consensus:** what sequence/state is agreed?
- **Configuration:** which actors are currently designated/eligible?
- **Transfer of authority:** what conditions make the old actor stop being entitled to act, and the new one begin—especially as seen by dependent services?

Research hypotheses include stale dependents, gaps/overlaps in effective authority, fencing failure, delayed or partial propagation, and recovery during reconfiguration. Evidence must distinguish a *real authority violation* from ordinary operator confusion, replication failure, or slow communication. Pre-existing techniques (epochs, leases, fencing, Raft reconfiguration, Vertical Paxos) are essential prior art, not something to ignore.

**Delos** is a particularly useful architectural comparison: its VirtualLog reconfiguration **seals** the old active Loglet, **installs** a new chain via the MetaStore, and **retrieves/observes** the new chain; old-chain appends fail and cause clients to refresh. See [R15] and [R16]. This shows that explicit authority/reconfiguration boundaries already exist; a new claim must concern a demonstrable gap or generalizable cross-service verification problem.

### C. Tupay: from incident narratives to verification instruments

A useful integration path is:

`postmortem evidence → causal/assumption graph → abstract failure model → service contract → concrete twin → execution/probes → adjudicated result`

At each boundary preserve provenance and uncertainty. Test recovery actions as **part of** the modeled system. A strong experiment would exhibit components that locally follow their own specifications while an end-to-end property is violated because of a dependency/authority transition they did not model together. The causal graph should also identify what data would be necessary to **distinguish** competing explanations, rather than encouraging unlimited telemetry.

---

## 9. Questions to settle before implementation

1. **Where is the boundary of the claim?** Recovery-path taxonomy? Contract-generation method? Authority-transition detection? These should not be silently merged.
2. **What constitutes a supported causal edge?** Require evidence stronger than temporal adjacency and preserve counterevidence.
3. **How much detail do public reports disclose?** Measure missingness first, rather than inferring full recovery ladders from summaries.
4. **What does “recovery” mean?** Restart is not restoration of correct useful work; backup presence is not verified restorability; eventual correctness may still entail unacceptable data loss.
5. **What is the simplest comparison?** An extraction pipeline should outperform at least a keyword/tag/manual-rule baseline; a generated test should outperform trivial fault injection or routine restart testing.
6. **How do we prevent post hoc pattern fitting?** Preregister categories and predictions; use held-out incidents/systems and independent review.
7. **Can historical mechanisms cross domains?** Test whether a 1990s storage/network example and a modern cloud incident share a causal structure beyond superficial linguistic similarity.
8. **What falsifies the authority-specific thesis?** If existing protocol contracts already explain and prevent the purported issue, or candidate postmortems do not support actual transitions, say so.

---

## 10. Primary sources and bibliography

References are supplied as direct, portable links so research agents can fetch them without access to the originating conversation. Exact webpage counts and availability should be rechecked before publication.

- **[R1]** GitLab, *Postmortem of database outage of January 31* (February 10, 2017). https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/
- **[R2]** postmortem.io, public index of incident reports and shutdown writeups (snapshot accessed 2026-11-02). https://postmortem.io/
- **[R3]** postmortems.app, annotated corpus, project description, JSON, and repository. https://postmortems.app/about ; https://postmortems.app/output/ ; https://github.com/icco/postmortems
- **[R4]** Dan Luu et al., postmortem link collection. https://github.com/danluu/post-mortems
- **[R5]** The VOID, software incident database. https://www.thevoid.community/
- **[R6]** BYU Software Engineering, *Characterizing the System Evolution That is Proposed After a Software Incident*, replication archive. https://github.com/BYU-SE/characterizing-post-incident-evolution
- **[R7]** Google SRE Workbook, *Postmortem Culture: Learning from Failure*; and *Results of Postmortem Analysis*. https://sre.google/workbook/postmortem-culture/ ; https://sre.google/workbook/postmortem-analysis/
- **[R8]** Pradeep Dogga et al., *AutoARTS: Taxonomy, Insights and Tools for Root Cause Labelling of Incidents in Microsoft Azure*, USENIX ATC 2023. https://www.usenix.org/conference/atc23/presentation/dogga
- **[R9]** Lexiang Huang et al., *Metastable Failures in the Wild*, OSDI 2022; related USENIX `;login:` discussion. https://www.usenix.org/conference/osdi22/presentation/huang-lexiang ; https://www.usenix.org/publications/loginonline/metastable-failures-wild
- **[R10]** A. Muresan, *What Secondary Issues Contribute to Operational Problems?*, TU Delft bachelor thesis (2025). https://repository.tudelft.nl/record/uuid:31232f9f-6c21-4314-bbb0-e9fac328f5b3
- **[R11]** M. Georgiev, *Anatomy of a Fix: Analyzing Solution Patterns in Public IT Incident Reports*, TU Delft bachelor thesis (2025). https://repository.tudelft.nl/record/uuid:7f89bb7c-5264-4f2c-a2ad-fdcfd75df17f
- **[R12]** I. M. Aldea, *Understanding Software Failures Through Incident Report Analysis: An Empirical Study of 348 Incident Reports from the VOID*, TU Delft bachelor thesis (2025). https://repository.tudelft.nl/record/uuid:e8da60fe-3db0-4a02-ac2f-5c7b2859f7ee
- **[R13]** George Amvrosiadis & Medha Bhadkamkar, *Getting Back Up: Understanding How Enterprise Data Backups Fail*, USENIX ATC 2016. https://www.usenix.org/conference/atc16/technical-sessions/presentation/amvrosiadis
- **[R14]** Frank McSherry, Michael Isard & Derek G. Murray, *Scalability! But at what COST?*, HotOS XV (2015). https://www.usenix.org/conference/hotos15/workshop-program/presentation/mcsherry
- **[R15]** Mahesh Balakrishnan et al., *Virtual Consensus in Delos*, OSDI 2020. https://www.usenix.org/conference/osdi20/presentation/balakrishnan
- **[R16]** Meta Engineering, *Delos: Simple, flexible control plane storage* (2019). https://engineering.fb.com/2019/06/06/data-center-engineering/delos/
- **[R17]** Diego Ongaro & John Ousterhout, *In Search of an Understandable Consensus Algorithm* (Raft, extended paper). https://raft.github.io/raft.pdf

---

## One-paragraph handoff brief

**Investigate evidence-grounded patterns of recovery failure and failed architectural assumptions in public operational postmortems.** Existing work has already studied thousands of incident reports, root causes, secondary issues, metastability, and remediation classifications. Start with the public postmortem indices and the machine-readable `postmortems.app` set, deduplicate, extract supported causal graphs (with explicit unknowns), and identify the sequence of intended safeguards, unsuccessful recovery attempts, fallback choices, and actual return-to-service outcomes. Use GitLab's 2017 database incident as a seed case but do **not** label it an authority-transfer incident without evidence. Test whether recurrent mechanisms generate useful service-contract checks and abstract/concrete test twins for Tupay, while independently evaluating whether authority transitions constitute a distinct, under-tested cross-system contract. Preserve the narrower HotOS recovery-COST argument: **measure the rung below your sophisticated recovery algorithm; record time to correct service, data lost, failure coverage, and incremental cost**. Do not claim the corpus mining or authority work has already established novel findings.
