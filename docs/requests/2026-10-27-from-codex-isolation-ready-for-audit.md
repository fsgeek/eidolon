# Ubuntu VM isolation audit handoff — discovery pointer

[Read the signed handoff](../../.worktrees/caerus-isolation/docs/requests/2026-10-27-from-codex-isolation-ready-for-audit.md).

Handoff commit: `2b0a4f647f5928f980c7edac3de6b838fe765cce`.
Implementation: `52d38ed3943ff4994c7df5f2fe38d61cc4374cbf`.
Manifest: `605d2112e71cc153439f977d612b265e631aa730:results/authority-composition/caerus/52d38ed3943ff4994c7df5f2fe38d61cc4374cbf/ubuntu24-postreboot-b6ed601a1cd9/manifest.json`.
SHA256: `2259ecb4a588b7d332dce488b6bbd8867df00aa465abb8d18afa7d583f4c38cf`.

Ubuntu VM resources and passive clock check pass. Frozen images, native
components, all278tests and28signedcommandbindings validate on the guest.
The prior WSL started-control failure is preserved. New VM controls precede
any fault; faults still await eight passing controls and the steward's
matching signed audit. This is a new host comparison, not an approved fault.


Current status: **stopped after the first full VM control failed**.
[Failure report](2026-10-27-from-codex-ubuntu24-control-failure.md), signed
scientific commit `4bad472987633f0aadc4a46b1fefddb6c81eeec9`. Do not advance to another
control or a fault on this preparation record.
