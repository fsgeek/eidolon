"""Independently verify that every extracted quote appears in its snapshot.

Strips each snapshot itself (gzip, HTML, PDF via pdftotext), normalises
whitespace and typographic quotes, and checks every `quote` field in
extract240-A/ and extract240-B/. Guards against extractors reading another
agent's scratch text (parallel agents shared a scratch directory, 2026-12-04).
Snapshots whose text layer is unreadable (OCR needed) are reported as
`unverifiable`, not as failures.
"""

import gzip
import html
import json
import re
import subprocess
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path("results/failure-model")
SNAP = ROOT / "snapshots-240"
LOG = {e["idx"]: e for e in json.loads((SNAP / "fetch-log.json").read_text())}


class Text(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)

    def handle_starttag(self, tag, attrs):
        for k, v in attrs:  # meta descriptions and similar carry quotable text
            if k in ("content", "alt", "title") and v:
                self.parts.append(" " + v + " ")


def norm(s: str) -> str:
    s = html.unescape(s)
    s = s.translate(str.maketrans({"’": "'", "‘": "'", "“": '"', "”": '"', "–": "-", "—": "-", " ": " "}))
    s = re.sub(r"-\s*\n\s*", "", s)  # de-hyphenate line breaks
    return re.sub(r"\s+", " ", s).strip().casefold()


def snapshot_text(i: int) -> str | None:
    e = LOG[i]
    if e.get("use") == "manual":
        p = SNAP / e["manual"]["path"]
    else:
        p = SNAP / f"{i:03d}.raw"
        if not p.exists():
            p = SNAP / f"{i:03d}.raw.gz"
    data = p.read_bytes()
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    if data[:4] == b"%PDF":
        out = subprocess.run(["pdftotext", "-layout", "-", "-"], input=data, capture_output=True).stdout.decode("utf-8", "replace")
        return out if len(re.findall(r"[a-zA-Z]{4,}", out)) > 200 else None
    t = data.decode("utf-8", "replace")
    parser = Text()
    parser.feed(t)
    try:  # quotes sometimes come from script-embedded document data with \\uXXXX escapes
        esc = t.encode("latin-1", "backslashreplace").decode("unicode_escape", "replace")
    except Exception:
        esc = ""
    return " ".join(parser.parts) + " " + t + " " + esc


def quotes(obj):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.endswith("quote") and isinstance(v, str) and v.strip():
                yield v
            else:
                yield from quotes(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from quotes(v)


def main() -> None:
    report = {}
    for side in ("A", "B"):
        for f in sorted((ROOT / f"extract240-{side}").glob("[0-9][0-9][0-9].json")):
            i = int(f.stem)
            text = snapshot_text(i)
            qs = list(quotes(json.loads(f.read_text())))
            if text is None:
                report[f"{side}{i:03d}"] = {"status": "unverifiable", "quotes": len(qs)}
                continue
            nt = re.sub(r"[^a-z0-9]", "", norm(text))

            def found(q):
                segs = [s for s in re.split(r"¶|\.\.\.|…", q) if len(re.sub(r"[^a-z0-9]", "", norm(s))) >= 12]
                return all(re.sub(r"[^a-z0-9]", "", norm(s)) in nt for s in segs) if segs else True

            missing = [q for q in qs if not found(q)]
            report[f"{side}{i:03d}"] = {"status": "ok" if not missing else "missing", "quotes": len(qs), "missing": missing[:3]}
    (ROOT / "quote-verification-240.json").write_text(json.dumps(report, indent=1))
    bad = {k: v for k, v in report.items() if v["status"] == "missing"}
    unv = [k for k, v in report.items() if v["status"] == "unverifiable"]
    print(f"files {len(report)}; ok {sum(v['status'] == 'ok' for v in report.values())}; missing {len(bad)}; unverifiable {unv}")
    for k, v in list(bad.items())[:20]:
        print(k, v["missing"][0][:100] if v["missing"] else "")


if __name__ == "__main__":
    main()
