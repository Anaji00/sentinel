"""Turns the fetched T1(c) releases into the owner's labelling sheet (a CSV that opens in a spreadsheet) and keeps the texts beside it.

Never overwrites a sheet that already exists: it may hold the owner's labels.
Run from the repository root: python scripts/write_t1c_sheet.py <fetch output>
"""
import csv
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / "reports" / "agent_tests"
SHEET = OUT / "T1c labelling sheet.csv"
COLUMNS = ("no", "ticker", "company", "filed", "direction", "new_or_repeat", "note", "passage", "release_url", "accession")


def safe(value: str) -> str:
    """A cell a spreadsheet will not read as a formula."""
    return "'" + value if value[:1] in ("=", "+", "-", "@") else value


def main(raw_path: str) -> None:
    if SHEET.exists():
        raise SystemExit(f"{SHEET} already exists and may hold labels; not overwritten")
    lines = pathlib.Path(raw_path).read_text(encoding="utf-8", errors="replace").splitlines()
    rows = [json.loads(line[4:]) for line in lines if line.startswith("ROW ")]
    (OUT / "t1c_releases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8", newline="\n")
    with SHEET.open("w", encoding="utf-8-sig", newline="") as f:
        out = csv.DictWriter(f, fieldnames=COLUMNS)
        out.writeheader()
        for n, r in enumerate(rows, 1):
            out.writerow({"no": n, "direction": "", "new_or_repeat": "", "note": "",
                          **{k: safe(str(r[k])) for k in ("ticker", "company", "filed", "passage", "release_url", "accession")}})
    print(f"{len(rows)} releases written to {SHEET}")


if __name__ == "__main__":
    main(sys.argv[1])
