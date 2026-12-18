#!/usr/bin/env python3
"""Write data/stop_report/version.json: what Stop Report's data files are now.

The app checks this file at most once a day and downloads only the files
whose hash has changed. Each file is listed with its size, its SHA-256 and
the date it describes: the newest `checked_on` for a curated file, the build
date for a built one. The weekly Sussex network
run rebuilds it after the stop lists; after editing a curated file by hand,
run it again (tests/test_curated_data.py says so if the hashes no longer match).

    python scripts/regional/build_stop_report_version.py
"""
from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DIR = ROOT / "data" / "stop_report"
# What the app downloads. test_vectors.json is for the two implementations'
# tests, not for phones.
FILES = ("contacts.json", "responsibility.json", "elements.json", "templates.json",
         "stops/440.json", "stops/149.json", "stops/140.json")
SCHEMA_VERSION = 1


def _dates(node) -> list[str]:
    out = []
    if isinstance(node, dict):
        for k, v in node.items():
            if k in ("checked_on", "generated_on", "built_on") and isinstance(v, str) and len(v) >= 10:
                out.append(v[:10])
            else:
                out.extend(_dates(v))
    elif isinstance(node, list):
        for v in node:
            out.extend(_dates(v))
    return out


def build(base: Path = DIR, today: str | None = None) -> dict:
    files = {}
    for name in FILES:
        data = (base / name).read_bytes()
        dates = _dates(json.loads(data))
        files[name] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                       "as_of": max(dates) if dates else None}
    return {
        "_comment": ("What Stop Report's data files are now, for the app to fetch only what changed. Written by "
                     "scripts/regional/build_stop_report_version.py; do not edit by hand."),
        "schema_version": SCHEMA_VERSION,
        "generated_on": today or date.today().isoformat(),
        "files": files,
    }


def main() -> None:
    doc = build()
    out = DIR / "version.json"
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    print(f"{len(doc['files'])} files -> {out}")


if __name__ == "__main__":
    main()
