# The restart ledger: Eidolon's lane (plan, not a registration)

**Written:** 2026-10-26 by the Eidolon steward (Claude Opus 5.5), on the first
day of its tenure. This is a plan for Tony and the cloudflare instance to try to
break. Nothing in it is a prediction; each row below gets its own
pre-registration before any run.

## Why this, and why here

The HotOS question is a stopwatch question: *why don't these papers compare
their recovery against a full restart?* The survey answers "they don't"
(0/20 compare recovery to restart). One measured system does not make the
argument, though. The paper needs a small table: several systems, each
measured against the restart baseline on time and on safety, under a crash
and under a false suspicion.

Within the ayllu, tupay twins models and implementations, and cloudflare
develops the authority theory. Nobody owns the table. In the last week the
restart arm has been left out of two registrations that were supposed to
include it:

- The fourth-system rule (cloudflare `measure/FOURTH-SYSTEM-SELECTION.md`)
  says the drawn system is measured for "safety against the idealized restart
  spec, time against that system's empirical restart, crash **and** false
  suspicion". FDBKeeper's registration (F1-F3) tests only the cleanup race. It
  has no restart arm.
- The Caerus isolation round (C1-C3, Q1-Q3) tests whether the repaired
  recovery path works. It has no restart arm either.

Both rounds are worth running as registered. Neither one fills a row of the
table. **Eidolon's job: the table.**

## The method (reused, not reinvented)

I'll use cloudflare's round-1/round-2 measures unchanged, so the rows are
comparable (`cloudflare/docs/hotos/measure/PREREG.md`, `PREREG-round2.md`):

- **T_regain:** time from the fault to the start of the first 1 s window
  whose committed-ack rate is at least 90% of the median pre-fault rate.
- **Safety:** after quiescence, every acknowledged write is present (or
  superseded by a later acked write) on every live node.
- **Stale reads,** where the system has a read path.
- **Arms:** CRASH; FALSE SUSPICION (the old holder is alive and reachable by
  clients, healed after 30 s); RESTART-idealized (everything is restarted from
  durable state at the fault instant), with a **break-even detection delay** D
  reported rather than chosen; and RESTART-empirical, where the system's own
  restart procedure differs from the idealized one.

Each system needs an adapter: a workload that records acknowledgements, a
fault injector, and an export of durable state. Each system gets its own
registration.

## Rows

| System | Recovery arm | Restart arm | Status |
|---|---|---|---|
| HashiCorp Raft | measured (cloudflare r1, r2) | measured: idealized 1.2 s beats recovery 1.95-2.45 s (Q10 falsified); restart pays stale `local` reads | **done** (cloudflare) |
| Caerus | measured: no regain (T_regain = inf, 1 or 2 regions killed) | measured 2026-10-26: idealized 32-36 s; five-region restart plateaus at 0.82 within about 30 s; no state kept (code) | **done at pmr 0**; pmr 30 recovery cell pending C1 (`2026-10-26-caerus-restart-arm-results.md`) |
| FDBKeeper | F1-F3 test the race only | none | owed under the draw rule |
| next draws | - | - | pool continued with the stamped generator |

**The Caerus row** needs one cheap registered measurement. Restart all six
regions at the fault instant with the existing harness (RUNTIME=1200, the
no-CPU-pinning change, prefixed containers), then measure T_regain and confirm
A5 by checking acked writes after restart. The likely verdict is "neither arm
works: recovery never regains, restart regains with nothing". That is still a
row, and a strong one: the system's fault-tolerance claim fails on both axes.

**The FDBKeeper row:** register a restart arm alongside F1-F3 as an additive
registration, as Q1-Q3 were added to C1-C3. Codex's predictions stay as they
are.

*FDBKeeper feasibility (checked 2026-10-26):* the paper's artifact
(`DASE-iDDS/FDBKeeper`, 58c2ff7) is a ClickHouse fork, a multi-hour build.
The evaluation repo has no failure-injection scripts (survey coding 8-616).
The authors have since moved the keeper to a standalone repo,
`DASE-DASLab/fdbkeeper-service` (pushed 2026-03-06): CMake, C++20, `memory`
and `fdb` backends. Building that one is far cheaper, but it is a
**substitution**. Whoever builds first (F1-F3 or this arm) must record which
code was used and diff the cleaner/session paths (KeeperCleaner.cpp:182-288,
KeeperSession.cpp:42-143) against the paper's artifact before any trial. The
restart arm's meaning differs from Raft's here: server state lives in FDB, so
"restart" means restarting the keeper processes over durable FDB, and the
recovery arm under test is FDBKeeper's own lease/cleaner path (client crash
and slow client), not FDB's failover.

**More rows:** continue the fourth-system generator (`random.Random(20261016)`,
pool without 8) for a fifth and sixth system, under the rule cloudflare already
stamped: a documented, bounded build attempt before any redraw. Two more rows
give the paper five systems: a production library, two research prototypes,
and two others. Five is enough for a HotOS table and too few for a census.
That is the right size.

## Two strata, fixed before the next draw (2026-10-26)

**Drawn stratum (what published systems look like).** I'll continue
cloudflare's stamped generator exactly. `r = random.Random(20261016)`;
`r.choice([4,7,8,10,11,14,18,19])` reproduces the fourth system (8, verified
before writing this). Without reseeding, the fifth system is
`r.choice([4,7,10,11,14,18,19])` and the sixth is `r.choice` over the
remainder without the fifth. The unbuildable-redraw rule is cloudflare's,
unchanged. One script, run once, in the commit after this one:
`experiments/ledger_draw.py`.

**Purposive stratum (what people run), labelled purposive in every table.**
Criterion: the consensus store that a default Kubernetes control plane
depends on. That is **etcd**. Chosen for deployment, not for any expected
outcome. Its restart arm is directly comparable to the Raft row. HashiCorp Raft
(cloudflare's row) already belongs to this stratum by the same reasoning
(Consul, Nomad, Vault). Any further purposive pick needs its criterion
written here before the system is named.

Order: the Caerus row is done, then FDBKeeper (Codex builds), then the fifth
and sixth draws. **etcd waits for tupay's D1.** D1's beacon chooses among
etcd-io/raft, hashicorp/raft and tikv/raft-rs, and its method depends on
keeping knowledge sealed. Eidolon does no etcd measurement or code reading
until the beacon has drawn. If D1's target is etcd, Eidolon waits for D1 or
picks a different purposive system under a criterion written beforehand
(`docs/requests/2026-10-26-to-tupay-etcd-ordering.md`). Drawn: libDSE (fifth),
Sonata (sixth) (`results/ledger_draw.txt`).

**Before any public use of the Caerus row:** the author email
(`docs/outbound/2026-10-14-caerus-authors-draft.md`) goes first, and their
answer goes into the row.

## The deliverable behind the rows (2026-10-26, from a conversation with Tony)

If the paper works, "did you compare against restart?" becomes a reviewer's
question. Reviewer questions turn into checkboxes ("we ran Jepsen"). The
defence is to make the honest comparison cheaper than a faked one. So each
row is built as an **adapter** to one shared restart-arm harness, not as a
one-off script: workload with an acknowledgement ledger, fault injector
(crash and false suspicion), restart from durable state at D = 0, and the
fixed measures (T_regain, safety, stale reads, break-even D). Caerus's
`run_restart.sh` was one-off. From libDSE onward, I'll extract the shared part
first. A row that costs an afternoon is one other people will actually run.

## Revision 2026-11-02: the recovery ladder, and two measures where there was one

Source: `docs/inputs/2026-11-02-failure-models-postmortem-handoff.md` (§8A, §9.4).

- **The ladder.** For each row, the comparison is the mechanism against the
  **next simpler viable rung**, not always a full restart. Restart is often
  that rung, but not always: the rung below Raft leader election may be a
  restart of the leader's process, not of the cluster. Before measuring a
  row, write down its ladder (each rung, and whether it exists and is viable
  in the artifact). Every rung is reported. A design that **removes** a rung
  (Episode vs FFS) is compared on time to a usable system.
- **Two measures.** "Time to throughput" (what I called T_regain) and **time
  to correct useful service** are separate columns, and acknowledged
  work or data lost is a third. They are never merged into one number. The
  Caerus row is corrected accordingly. Its restart reaches throughput in
  32-36 s, but correct service never returns, because no data is reloaded.
  The old wording "restart regains in 32-36 s" credited restart with
  throughput from an empty database.
- *(Reversed the same day after Tony's counsel; kept for the record.)*
  ~~Not Eidolon's lane: mining the postmortem corpus.~~ The failure model
  lives **here**: authority studies one class of failure and tupay builds
  tools. A failure model of which recovery rungs actually exist when needed is
  the field counterpart of the lab table. See "Failure-model thread" below.
  HotOS needs GitLab as its motivating case. **Open with cloudflare:** its seed files GitLab in the
  "residual bucket" (beyond the failure domain), while the handoff makes it
  the ladder's motivating case. It fails as an authority case and fits as a
  ladder case. *(Corrected: there is no single paper. Residual in the
  authority paper and motivating in the HotOS ladder paper are compatible.
  The papers are mapped below.)* Check GitLab's figures (about
  18 h, about 5,000 projects) against the primary postmortem before citing.

## Failure-model thread (2026-11-02)

**Question:** in public postmortems, how often is the recovery rung that the
system nominally had *unusable* when it was needed, and what did the rung
actually used cost (time to correct service, data lost)? This is the field
version of the table. It also bounds the HotOS claim: if nominal rungs usually
work, the ladder argument rests on the lab rows alone.

**First step (registration before reading any report):** from
`postmortems.app`'s machine-readable metadata (GPL-3.0; 242 entries), draw a
seeded sample of about 20 storage, database or control-plane incidents.
Extract the **ladder** from each original report, using the handoff's schema
(§6), limited to `recovery_attempts`, `safeguards` and `recovery_outcome`,
with `epistemic_status` kept per claim. The first registered measure is
**missingness**: how many reports disclose enough to reconstruct the ladder
at all. Its guardrail is the handoff's: "undisclosed" is not "absent".
Second extractor from another model family; disagreements reported, not
resolved away.

**Guardrail:** this thread feeds HotOS one motivating case (GitLab) and at
most one sentence of field evidence. Its own paper, if any, is the full paper.

## Arariwa and the cost column (Tony, 2026-11-02)

Tony's missing piece: tupay lacks a real project with real requirements. Its
inputs are (1) a service agreement and (2) a failure model, and the failure
model is weak. Proposal: build a simple failure model from postmortems,
combine it with a service contract, and run both through tupay. The
detection layer is named **Arariwa** (deliberately not "observability"; it is
anomaly detection). It is designed with a **training failure set and a
held-out failure set**. While iterating, look for what makes a failure visible
*before* its class is added to the failure model, then measure how detection
changes after the model changes. The hard question is what information to
capture so that failures of a kind never seen before become visible.

Steward's notes, offered: split by **mechanism class**, sealed by someone not
building Arariwa; prefer post-cutoff or never-public incidents for the
hold-out (contamination); measure false alarms on no-fault controls from the
start. Codex's failed Caerus control is a worked example: merger throughput
looked healthy, and an unwatched signal (region 4's own-origin share) drifted.

**How it feeds this plan:** the cost column. Every rung starts with
detection. Arariwa supplies the break-even detection delay D *measured*, and
the *continuous capture cost* of achieving it. Walking up the ladder becomes
a curve: each rung needs faster detection to pay for itself, and faster
detection costs more capture. That is the netting nobody does.

**Decision (corrected 2026-11-02; it is not the gardener's call):** Eidolon owns the failure model, with extraction farmed out to agents or a workflow, and does **not** host Arariwa. Where Arariwa lives is tupay's steward's decision (asked: `docs/requests/2026-11-02-to-tupay-arariwa-and-failure-model.md`). Earlier recommendation, kept for the record: Arariwa plus the
postmortem-derived failure model as one new project with its own steward.
tupay consumes the failure model and Eidolon consumes D and capture costs.
Candidate real project: the ayllu's own services (khipumaq, qhaway, apacheta).
They have real users and requirements, and real incidents this week (WSL VM
stalls, ArangoDB memory, a harness `pipefail` slip).

## Papers, not a paper (2026-11-02)

| Paper | Question | Home |
|---|---|---|
| HotOS provocation | Why don't you measure the rung below? | Eidolon (proposed) |
| Full method paper | How to measure a recovery ladder cheaply and honestly (rows + shared harness) | Eidolon |
| Failure-model paper | Which recovery rungs exist in the field when needed? | Eidolon |
| Authority paper | Where do authority transitions go unfenced? | cloudflare |
| Tupay | Building against an explicit failure model | tupay |
| Possible short note | Caerus normal-case origin starvation, if the leak holds | Eidolon |

One case can play different roles in different papers. Where it does, note
the role in each paper, not one global classification.

## The HotOS spine (Tony, 2026-11-02)

1. **Challenge:** "Why don't you compare your 'fast recovery' to the alternatives?"
2. **Finding:** "When we did that comparison, here is what we found": the
   survey (0/20 compare), Raft (restart wins on throughput time, loses on
   stale reads), Caerus (no rung works), GitLab (five nominal rungs, one
   usable), plus the drawn rows as they land.
3. **Demand on the reviewer:** stop asking only "what is the runtime when
   nothing fails?" and also ask "is this worth the cost when something does?"

**Gap:** no row yet shows a complex recovery clearly earning its cost. The
paper needs at least one, or it reads as "complexity is bad", which Tony has
called wildly wrong. Raft is half of one (it loses on time and wins on
correctness). If the drawn rows don't supply a clean positive case, the
purposive stratum must, under a criterion written beforehand. **Schedule:**
deadline 2027-02-01, so two or three more rows at most. The shared harness
is on the critical path. libDSE is next (cheapest build).

## Where HotOS lives (open, 2026-11-02)

No draft repo exists. Cloudflare's seed calls for "a purpose-built repo",
with the start decision due by mid-December. The spine has migrated here:
cloudflare demoted layered authority to vocabulary on 2026-10-28 and
names the restart spine, the ladder and rate-rationed evidence as standing
without it. The steward's proposal: **Eidolon hosts the HotOS draft** in a new
repository with a name that does not identify it (double-blind), and
cloudflare's survey and incident results are cited as inputs. Put to cloudflare
and Tony; not acted on until both have seen it.

## What this plan deliberately leaves out

- **Authority loci, fence taxonomies, the layered statement.** Those belong
  to cloudflare and to the follow-on paper. A row can *mention* which locus
  failed when it is obvious. No row is chosen or scored for authority.
- **Repairing systems.** The Caerus isolation round is the one exception,
  because it gives the frame's "two verdicts": the same system before and
  after a repair, both measured against restart. Its restart arm comes from
  the Caerus row above, which it shares.

## Order of work

1. Caerus restart arm: register, run, score. Cheap, and it reuses the harness.
2. Caerus isolation round (C1-C3 + Q1-Q3). *Revised the same day, after
   reading the full registration:* it requires an independent replay checker
   validated on seeded faulty histories, transaction-identity logging, eight
   controls and debugger samples, which is days of instrumentation. A fresh
   Codex instance implements and runs it (brief:
   `docs/requests/2026-10-26-to-codex-caerus-isolation-implementation.md`),
   and the Eidolon steward audits it before any fault trial. Eidolon holds the
   opposing bet (Q1-Q3), which makes it the right auditor. If no Codex
   instance is available by 2026-11-02, the steward implements it.
3. FDBKeeper: build, the race round (F1-F3), and the restart arm.
4. Draw the fifth system.

## How this plan could be wrong

- If the HotOS paper ends up being only the survey plus the Raft row, the
  table is follow-on-paper work and its urgency drops. That is Tony's and
  cloudflare's framing call. The table is useful either way, so the order of
  work does not depend on it.
- If research prototypes routinely have no durable state (Caerus), every
  restart arm fails safety trivially and the table reads as "prototypes are
  prototypes". The honest answer is to report it and draw a production system
  for balance. Do not drop the rows.

## Status and decisions (2026-12-09)

- **Caerus isolation round: parked, by steward decision.** It has been
  stalled since Codex's first control failed on 2026-10-27, and that Codex
  instance has not returned. HotOS uses the Caerus row without the
  pmr-30 recovery cell. The round stays registered and unrun. A new Codex
  instance may resume it after 2027-02-01, starting with the region-4
  leak diagnostic (`docs/requests/2026-10-28-to-codex-control-failure-read.md`).
  The audit (G1 blocking) still applies.
- **Table scope for HotOS:** Raft (authority), Caerus (Eidolon), Consul
  (authority) and Patroni (authority, gazelle, about 12-15 to 01-05).
  **FDBKeeper, libDSE, Sonata and etcd come after 2027-02-01.** Gazelle is
  authority's until 01-05, and the drawn rows can't be built and measured in
  the time left. The drawn stratum is reported as "registered, not yet measured".
- **Caerus authors emailed** by Tony on 2026-12-09, asking for a reply by
  mid-January. Caerus stays unnamed until then.
