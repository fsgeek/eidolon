"""Draw the failure-model pilot sample (run once, in the commit after the registration).

Registration: docs/superpowers/notes/2026-11-27-failure-model-pilot-preregistration.md
Frame: results/failure-model/frame-icco-postmortems-82d686b.csv (icco/postmortems @ 82d686b, GPL-3.0 metadata).
"""

import csv
import random

FRAME = "results/failure-model/frame-icco-postmortems-82d686b.csv"
EXCLUDED = {  # read by the steward before registration
    "f70ce67c-0944-422e-b0bd-be38f0edb0cd",  # GitLab 2017 (primary source verified 2026-11-02)
    "00b7f759-21f8-4767-8803-f09d863005cd",  # Amazon SimpleDB 2012 (curator summary seen 2026-11-27)
}
SEED = 20261127
N = 20

rows = [r for r in csv.DictReader(open(FRAME)) if r["uuid"] not in EXCLUDED]
rows.sort(key=lambda r: r["uuid"])
sample = random.Random(SEED).sample(rows, N)
with open("results/failure-model/pilot-sample.csv", "w", newline="") as out:
    w = csv.DictWriter(out, fieldnames=["order", *rows[0].keys()])
    w.writeheader()
    for i, r in enumerate(sample, 1):
        w.writerow({"order": i, **r})
print(f"frame {len(rows)} (after {len(EXCLUDED)} exclusions); sample {N}; seed {SEED}")
