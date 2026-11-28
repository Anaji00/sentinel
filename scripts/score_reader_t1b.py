"""Read-only. Scores the free keyword rule on the fetched T1(b) filings (scripts/fetch_reader_test_filings.py). No model call.

Writes the filings that were read to reports/agent_tests/t1b_filings.jsonl, so a model Reader is later judged on exactly the same texts, and the score to
reports/agent_tests/t1b_keyword_rule.json.
Run from the repository root: python scripts/score_reader_t1b.py reports/agent_tests/t1b_fetch_raw.txt
"""
import json
import pathlib
import sys
from collections import Counter

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from shared.utils import reader as rd  # noqa: E402

OUT = ROOT / "reports" / "agent_tests"


def main(raw_path: str) -> None:
    lines = pathlib.Path(raw_path).read_text(encoding="utf-8", errors="replace").splitlines()
    rows = [json.loads(line[4:]) for line in lines if line.startswith("ROW ")]
    read = [r for r in rows if "error" not in r]
    (OUT / "t1b_filings.jsonl").write_text("".join(json.dumps(r) + "\n" for r in read), encoding="utf-8", newline="\n")
    truth = {r["accession"]: rd.true_types(r["items"]) for r in read}
    predicted = {r["accession"]: rd.keyword_types(r["body"]) for r in read}
    result = rd.score(truth, predicted)
    # A heading that survived masking would hand the label to whoever reads the text: counted here, never used to change the rule after the fetch.
    leaks = sum(1 for r in read if rd._HEADING.search(r["body"]) or rd._ITEM_NUMBER.search(r["body"]))
    result.update(reader_version=rd.READER_VERSION, rule="keyword_types", fetched=len(rows), not_read=len(rows) - len(read),
                  not_read_reasons=dict(Counter(r["error"][:60] for r in rows if "error" in r).most_common(6)),
                  not_read_by_type=dict(Counter(t for r in rows if "error" in r for t in rd.true_types(r["items"]))),
                  texts_with_a_surviving_heading=leaks, texts_cut_at_the_cap=sum(1 for r in read if len(r["body"]) >= rd.MAX_BODY_CHARS),
                  median_chars=sorted(len(r["body"]) for r in read)[len(read) // 2] if read else 0)
    (OUT / "t1b_keyword_rule.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main(sys.argv[1])
