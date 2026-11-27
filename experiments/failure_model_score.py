"""Score the failure-model pilot (M1-M3, P1-P3, agreement).

Registration: docs/superpowers/notes/2026-11-27-failure-model-pilot-preregistration.md
Written and committed before any extraction was read.
A report counts for a measure only where extractors A and B agree. Each
prediction is scored against bounds: it holds only if it holds however every
disagreement resolves, fails only if it fails however they resolve, and is
otherwise indeterminate.
"""

import json
from collections import Counter
from pathlib import Path

ROOT = Path("results/failure-model")
HAS_RUNG = {"ladder", "single-rung"}


def load(side: str) -> dict[int, dict]:
    out = {}
    for p in sorted((ROOT / f"extract-{side}").glob("[0-9][0-9].json")):
        out[int(p.stem)] = json.loads(p.read_text())
    return out


def disclosed(field: dict | None) -> bool:
    v = (field or {}).get("value")
    return v is not None and str(v).strip().lower() not in {"", "none stated", "null", "unknown"}


def main() -> None:
    a, b = load("A"), load("B")
    orders = sorted(set(a) | set(b))
    missing = [o for o in range(1, 21) if o not in a or o not in b]
    rows, agree_cls, agree_unus = [], 0, 0
    for o in orders:
        if o not in a or o not in b:
            continue
        ca, cb = a[o]["ladder_class"], b[o]["ladder_class"]
        ua, ub = a[o]["unusable_rung"], b[o]["unusable_rung"]
        ta, tb = disclosed(a[o]["recovery_outcome"].get("time_to_correct_service")), disclosed(b[o]["recovery_outcome"].get("time_to_correct_service"))
        da, db = disclosed(a[o]["recovery_outcome"].get("data_or_work_lost")), disclosed(b[o]["recovery_outcome"].get("data_or_work_lost"))
        rows.append(dict(order=o, class_a=ca, class_b=cb, unusable_a=ua, unusable_b=ub,
                         time_a=ta, time_b=tb, data_a=da, data_b=db))
        agree_cls += ca == cb
        agree_unus += ua == ub
    n = len(rows)

    # M1: agreed classes; disagreements listed.
    m1 = Counter(r["class_a"] for r in rows if r["class_a"] == r["class_b"])
    dis_cls = [(r["order"], r["class_a"], r["class_b"]) for r in rows if r["class_a"] != r["class_b"]]
    # P1: at most 8 of 20 are 'ladder'.
    lo = m1.get("ladder", 0)
    hi = lo + sum(1 for _, x, y in dis_cls if "ladder" in (x, y))
    p1 = "holds" if hi <= 8 else "fails" if lo > 8 else "indeterminate"

    # M2/P2: among reports both call rung-bearing, fraction with agreed unusable=yes.
    rb = [r for r in rows if r["class_a"] in HAS_RUNG and r["class_b"] in HAS_RUNG]
    yes = sum(1 for r in rb if r["unusable_a"] == r["unusable_b"] == "yes")
    maybe = sum(1 for r in rb if "yes" in (r["unusable_a"], r["unusable_b"]) and r["unusable_a"] != r["unusable_b"])
    p2_lo, p2_hi = (yes / len(rb), (yes + maybe) / len(rb)) if rb else (None, None)
    p2 = "n/a" if not rb else "holds" if p2_lo >= 1 / 3 else "fails" if p2_hi < 1 / 3 else "indeterminate"

    # M3/P3: data-lost disclosure vs time-to-service disclosure, agreed only.
    t_agree = sum(1 for r in rows if r["time_a"] and r["time_b"])
    d_agree = sum(1 for r in rows if r["data_a"] and r["data_b"])
    t_any = sum(1 for r in rows if r["time_a"] or r["time_b"])
    d_any = sum(1 for r in rows if r["data_a"] or r["data_b"])
    p3 = "holds" if d_any < t_agree else "fails" if d_agree >= t_any else "indeterminate"

    result = dict(
        n_scored=n, missing_outputs=missing,
        agreement=dict(ladder_class=f"{agree_cls}/{n}", unusable_rung=f"{agree_unus}/{n}",
                       ladder_class_pct=round(100 * agree_cls / n, 1) if n else None),
        M1_agreed_classes=dict(m1), class_disagreements=dis_cls,
        P1=dict(verdict=p1, ladder_agreed=lo, ladder_upper_bound=hi),
        M2=dict(rung_bearing_agreed=len(rb), unusable_yes_agreed=yes, unusable_yes_disputed=maybe,
                fraction_bounds=[p2_lo, p2_hi]), P2=p2,
        M3=dict(time_disclosed_agreed=t_agree, time_disclosed_either=t_any,
                data_disclosed_agreed=d_agree, data_disclosed_either=d_any), P3=p3,
        schema_ambiguity_flag=(agree_cls / n < 0.70) if n else None,
        rows=rows,
    )
    (ROOT / "score.json").write_text(json.dumps(result, indent=1))
    print(json.dumps({k: v for k, v in result.items() if k != "rows"}, indent=1))


if __name__ == "__main__":
    main()
