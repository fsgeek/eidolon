"""Descriptive re-score of the pilot under the inclusion rule (outcome-informed; labelled).

Rule: docs/superpowers/notes/2026-11-28-failure-model-inclusion-rule.md
Committed before any source-type classification was read. No prediction is re-scored.
"""

import json
import math
from collections import Counter
from pathlib import Path

ROOT = Path("results/failure-model")
IN = {"operator", "investigation"}
HAS_RUNG = {"ladder", "single-rung"}


def load(d: str) -> dict[int, dict]:
    return {int(p.stem): json.loads(p.read_text()) for p in sorted((ROOT / d).glob("[0-9][0-9].json"))}


def kappa(pairs):
    n = len(pairs)
    po = sum(a == b for a, b in pairs) / n
    ca, cb = Counter(a for a, _ in pairs), Counter(b for _, b in pairs)
    pe = sum(ca[k] * cb[k] for k in set(ca) | set(cb)) / n / n
    return round(po, 2), round(pe, 2), round((po - pe) / (1 - pe), 2) if pe < 1 else None


def wilson(k, n, z=1.96):
    if n == 0:
        return None
    p = k / n
    c = (p + z * z / 2 / n) / (1 + z * z / n)
    h = z * math.sqrt(p * (1 - p) / n + z * z / 4 / n / n) / (1 + z * z / n)
    return [round(c - h, 2), round(c + h, 2)]


def main() -> None:
    sa, sb = load("source-A"), load("source-B")
    rows = {r["order"]: r for r in json.loads((ROOT / "score.json").read_text())["rows"]}
    status = {}
    for o in range(1, 21):
        ta, tb = sa[o]["source_type"], sb[o]["source_type"]
        status[o] = "included" if ta in IN and tb in IN else "excluded" if ta not in IN and tb not in IN else "disputed"
    inc = [rows[o] for o in sorted(status) if status[o] == "included"]
    ladder = sum(r["class_a"] == r["class_b"] == "ladder" for r in inc)
    rb = [r for r in inc if r["class_a"] in HAS_RUNG and r["class_b"] in HAS_RUNG]
    yes = sum(r["unusable_a"] == r["unusable_b"] == "yes" for r in rb)
    out = dict(
        label="outcome-informed descriptive re-score; P1-P3 verdicts unchanged",
        source_type_kappa=kappa([(sa[o]["source_type"], sb[o]["source_type"]) for o in range(1, 21)]),
        source_types={o: [sa[o]["source_type"], sb[o]["source_type"], status[o]] for o in range(1, 21)},
        counts=dict(Counter(status.values())),
        included_n=len(inc),
        ladder_class_kappa_included=kappa([(r["class_a"], r["class_b"]) for r in inc]) if inc else None,
        M1_ladder_agreed=[ladder, len(inc), wilson(ladder, len(inc))],
        M2_unusable_yes=[yes, len(rb), wilson(yes, len(rb))],
        M3_time_agreed=sum(r["time_a"] and r["time_b"] for r in inc),
        M3_data_agreed=sum(r["data_a"] and r["data_b"] for r in inc),
    )
    (ROOT / "rescore-inclusion.json").write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
