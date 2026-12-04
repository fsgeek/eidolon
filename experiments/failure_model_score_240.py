"""Score the 240-report failure-model run (M1-M4, Q1-Q4).

Registration: docs/superpowers/notes/2026-12-03-failure-model-240-preregistration.md
Committed before any stage-3 extraction was read. Scores whatever reports have
both source types and both extractions present, so it also reports partial
tranches. Verdicts on Q1-Q4 are final only when all 240 are scored.
"""

import json
import math
from collections import Counter
from pathlib import Path

ROOT = Path("results/failure-model")
IN = {"operator", "investigation"}
HAS_RUNG = {"ladder", "single-rung"}
DUPLICATES = {126, 186, 193, 225, 231}  # rulings: docs/superpowers/notes/2026-12-04-failure-model-dedup-rule.md (85118d6 + second pass)


def load(d: str) -> dict[int, dict]:
    p = ROOT / d
    return {int(f.stem): json.loads(f.read_text()) for f in sorted(p.glob("[0-9][0-9][0-9].json"))} if p.exists() else {}


def kappa(pairs):
    if not pairs:
        return None
    n = len(pairs)
    po = sum(a == b for a, b in pairs) / n
    ca, cb = Counter(a for a, _ in pairs), Counter(b for _, b in pairs)
    pe = sum(ca[k] * cb[k] for k in set(ca) | set(cb)) / n / n
    return {"observed": round(po, 3), "chance": round(pe, 3), "kappa": round((po - pe) / (1 - pe), 3) if pe < 1 else None}


def wilson(k, n, z=1.96):
    if not n:
        return None
    p = k / n
    c = (p + z * z / 2 / n) / (1 + z * z / n)
    h = z * math.sqrt(p * (1 - p) / n + z * z / 4 / n / n) / (1 + z * z / n)
    return [round(c - h, 3), round(c + h, 3)]


def mcnemar_exact(b, c):
    """Two-sided exact binomial test on discordant pairs."""
    n = b + c
    if n == 0:
        return 1.0
    k = min(b, c)
    p = sum(math.comb(n, i) for i in range(k + 1)) / 2 ** n
    return min(1.0, 2 * p)


def disclosed(field):
    v = (field or {}).get("value")
    return v is not None and str(v).strip().lower() not in {"", "none stated", "null", "unknown"}


def main() -> None:
    sa, sb = load("source240-A"), load("source240-B")
    xa, xb = load("extract240-A"), load("extract240-B")
    classified = sorted(set(sa) & set(sb))
    status = {}
    for i in classified:
        if i in DUPLICATES:
            status[i] = "duplicate"
            continue
        ta, tb = sa[i]["source_type"], sb[i]["source_type"]
        status[i] = "included" if ta in IN and tb in IN else "excluded" if ta not in IN and tb not in IN else "disputed"
    inc = [i for i in classified if status[i] == "included" and i in xa and i in xb]
    rows = []
    for i in inc:
        a, b = xa[i], xb[i]
        rows.append(dict(idx=i, ca=a["ladder_class"], cb=b["ladder_class"], ua=a["unusable_rung"], ub=b["unusable_rung"],
                         ta=disclosed(a["recovery_outcome"].get("time_to_correct_service")),
                         tb=disclosed(b["recovery_outcome"].get("time_to_correct_service")),
                         da=disclosed(a["recovery_outcome"].get("data_or_work_lost")),
                         db=disclosed(b["recovery_outcome"].get("data_or_work_lost")),
                         wa=[r.get("held") for r in a["recovery_attempts"] if r.get("outcome") == "worked"],
                         wb=[r.get("held") for r in b["recovery_attempts"] if r.get("outcome") == "worked"]))
    n = len(rows)
    ladder = sum(r["ca"] == r["cb"] == "ladder" for r in rows)
    rb = [r for r in rows if r["ca"] in HAS_RUNG and r["cb"] in HAS_RUNG]
    unus = sum(r["ua"] == r["ub"] == "yes" for r in rb)
    # M3 paired on agreed disclosure: time-only vs data-only.
    t_agree = [r for r in rows if r["ta"] == r["tb"] and r["da"] == r["db"]]
    time_only = sum(r["ta"] and not r["da"] for r in t_agree)
    data_only = sum(r["da"] and not r["ta"] for r in t_agree)
    # M4: report-level, both extractors have >=1 worked rung; "did not hold" if both record any held == "no".
    m4 = [r for r in rows if r["wa"] and r["wb"]]
    not_held = sum(("no" in r["wa"]) and ("no" in r["wb"]) for r in m4)
    out = dict(
        scored_reports=n, classified=len(classified), source_status=dict(Counter(status.values())),
        source_type_kappa=kappa([(sa[i]["source_type"], sb[i]["source_type"]) for i in classified]),
        ladder_class_kappa=kappa([(r["ca"], r["cb"]) for r in rows]),
        unusable_kappa=kappa([(r["ua"], r["ub"]) for r in rows]),
        M1_ladder=[ladder, n, wilson(ladder, n)],
        M2_unusable=[unus, len(rb), wilson(unus, len(rb))],
        M3=dict(time_agreed=sum(r["ta"] and r["tb"] for r in rows), data_agreed=sum(r["da"] and r["db"] for r in rows),
                paired_n=len(t_agree), time_only=time_only, data_only=data_only, mcnemar_p=round(mcnemar_exact(time_only, data_only), 4)),
        M4_not_held=[not_held, len(m4), wilson(not_held, len(m4))],
        final=len(classified) == 240,
    )
    if out["final"]:
        out["Q1"] = "holds" if n and ladder / n >= 0.5 else "fails"
        out["Q2"] = "holds" if rb and unus / len(rb) >= 0.5 else "fails"
        out["Q3"] = "holds" if data_only < time_only and out["M3"]["mcnemar_p"] < 0.05 else "fails"
        out["Q4"] = "holds" if m4 and not_held / len(m4) >= 0.10 else "fails"
    out["disagreements"] = [(r["idx"], r["ca"], r["cb"]) for r in rows if r["ca"] != r["cb"]]
    (ROOT / "score-240.json").write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
