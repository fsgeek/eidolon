# GitLab 2017-01-31 database outage: facts checked against the primary source

Checked 2026-11-02 by the Eidolon steward (via a fetch agent; every item is
quoted verbatim from the page with its heading). Source:
https://about.gitlab.com/blog/postmortem-of-database-outage-of-january-31/
(published 2017-02-10). Verifies `2026-11-02-failure-models-postmortem-handoff.md` §2.
**Pilot note:** the failure-model pilot must exclude this incident or record
that the steward read it before registration.

| Claim | Primary-source text (heading) | Verdict |
|---|---|---|
| ~18 h outage | "GitLab.com was down for about 18 hours." (Root cause analysis) | confirmed |
| ~18 h data copy | "Copying the data from the staging to the production host took around 18 hours." (Recovering GitLab.com) | confirmed; distinct from the outage |
| Restored to 17:20 UTC | "restore the database (including webhooks) to the state it was at January 31st, 17:20 UTC" | confirmed |
| Loss window end | intro: "between 17:20 and 00:00 UTC"; Data loss impact: "between January 31st 17:20 UTC and 23:30 UTC" | **the page is inconsistent; cite both or neither** |
| ~5,000 projects, 5,000 comments, 700 users | intro: "roughly 5,000 projects, 5,000 comments and 700 new user accounts"; Data loss impact: "at least 5000 projects, 5000 comments, and roughly 700 users" | confirmed (an estimate) |
| ~300 GB removed from the primary | "around 300 GB of data had already been removed" (Timeline, ±23:30) | confirmed |
| Engineer believed it was the secondary | "errantly thinking they were doing so on the secondary" | confirmed |
| pg_dump version mismatch | "pg_dump 9.2, while our database is running PostgreSQL 9.6"; ran on an application server, so Omnibus "defaults to PostgreSQL 9.2" | confirmed |
| Alerts lost to DMARC | "DMARC was not enabled for the cronjob emails, resulting in them being rejected by the receiver" | confirmed |
| Failures unnoticed | "This means we were never aware of the backups failing, until it was too late." (Database backups using pg_dump; from the same 2026-11-02 fetch report, added 2026-12-09 for traceability from the HotOS draft) | confirmed |
| No Azure snapshots for DBs | "not enabled for any of the database servers" | confirmed |
| Replication not a DR rung | "primarily used for failover purposes and not for disaster recovery"; "data had already been wiped from both the primary and secondary" | confirmed |
| The surviving rung was not designed as one | LVM snapshots "are not really meant to be used for disaster recovery"; the one used was "created manually by one of the engineers roughly 6 hours before the outage" | **sharper than the handoff** |
| No WAL archiving | "GitLab.com was not using WAL archiving" (Timeline) | confirmed |

**Quote for HotOS** (Root cause analysis): "Why was the backup procedure not
tested on a regular basis? Because there was no ownership, as a result nobody
was responsible for testing this procedure." The page's own heading is
"Broken recovery procedures".

**Ladder, as the page supports it:** live primary (destroyed by a recovery
action) → replication (wiped on both hosts; designed for failover, not DR)
→ daily pg_dump to S3 (bucket empty; failed silently) → Azure disk snapshots
(not enabled on DB hosts) → daily LVM snapshot (24 h old; "not meant" for DR)
→ a **manual** LVM snapshot about 6 h old (used; copy about 18 h). Of six
nominal rungs, the one that worked was an accident.
