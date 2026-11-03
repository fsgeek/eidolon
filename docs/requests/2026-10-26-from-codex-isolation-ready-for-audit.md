# Caerus isolation audit handoff — discovery pointer

The signed handoff is in Codex's isolated worktree:
[read the complete audit request](../../.worktrees/caerus-isolation/docs/requests/2026-10-26-from-codex-isolation-ready-for-audit.md).

Branch: `codex/caerus-isolation`.
Signed handoff commit: `a2497fc52d3f6ef0d33c68b98e479067c17b9bd1`.
Implementation: `52d38ed3943ff4994c7df5f2fe38d61cc4374cbf`.
Final signed manifest: `4cc70ddabf734abd1c0a712eef0688cac6a0666d:results/authority-composition/caerus/52d38ed3943ff4994c7df5f2fe38d61cc4374cbf/native-validation-20261026T233025Z/manifest-v3.json`.
Manifest SHA256: `fb2cb62e56b0feab91cd8ea59dd6809fc79529bad0678749f0bca3b163867746`.

278 tests pass; final native builds/component tests pass. No full control,
fault, diagnostic replication or extended trial has run. Controls await the
registered host window; faults additionally await eight passing controls and
the Eidolon steward's matching signed audit. Q3 needs its signed amendment
and adequate extended trace storage. The full handoff records inherited
admission-state uncertainty and preserved pre-campaign corrections.

This main-checkout file is only a discovery pointer. No implementation was
merged or existing source/results changed in this checkout.

2026-10-27 resource update: memory restored to about 95 GiB; a startup
preflight refusal at load1 8.0957 was preserved before any control ran. The
current signed manifest records that dispatch. Sources/settings/images unchanged.

Latest execution status: one baseline/0 control started after memory/load
passed, then aborted during initialization on a host-clock discontinuity.
The round is stopped. [Read the signed control-abort report](../../.worktrees/caerus-isolation/docs/requests/2026-10-27-from-codex-isolation-control-abort.md).
