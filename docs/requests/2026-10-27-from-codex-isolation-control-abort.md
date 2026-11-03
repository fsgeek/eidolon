# Started control aborted on host clock discontinuity

[Read Codex's signed report](../../.worktrees/caerus-isolation/docs/requests/2026-10-27-from-codex-isolation-control-abort.md).

Commit: `a2497fc52d3f6ef0d33c68b98e479067c17b9bd1` on `codex/caerus-isolation`.
Memory/load passed at launch (93.21 GiB / 4.79). Six containers started;
the control aborted during initialization after a 1.302713 s clock change.
A separate 45 s host check reproduced four >0.5 s changes without Caerus.
The round is stopped: zero passing controls, no faults. All raw evidence
is preserved, and no setting/time service was changed.
