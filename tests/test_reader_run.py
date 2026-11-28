"""The model Reader's T1(b) run (owner approved 28 Nov 2026; reports/Agent retool plan - 27 Nov.md, note 7): what one answer counts as, and the score."""
import json

from shared.utils import reader_run as run

_BODY = "On November 3, the Company received a notice from Nasdaq stating that it is not in compliance with the minimum bid price requirement."
_QUOTE = "the Company received a notice from Nasdaq stating that it is not in compliance with the minimum bid price requirement"


def _filing(acc="a-1", items=("3.01",)):
    return {"accession": acc, "ticker": "ABC", "cik": "1", "filed": "2026-11-03", "items": list(items), "body": _BODY}


def _reply(quote=_QUOTE, kind="delisting"):
    return json.dumps({"events": [{"quote": quote, "kind": kind}]})


def test_a_grounded_event_counts_and_a_fenced_reply_is_read():
    for text in (_reply(), f"```json\n{_reply()}\n```"):
        rec = run.read_answer(_filing(), text, truncated=False)
        assert rec["status"] == run.ANSWERED and rec["types"] == ["delisting"] and rec["ungrounded"] == 0


def test_a_quote_not_in_the_text_is_discarded_and_counted():
    rec = run.read_answer(_filing(), _reply(quote="the Company sold ten million shares in a private placement to investors"), truncated=False)
    assert rec["status"] == run.ANSWERED and rec["types"] == [] and rec["ungrounded"] == 1


def test_a_guidance_event_is_not_a_tested_type():
    assert run.read_answer(_filing(), _reply(kind="guidance"), truncated=False)["types"] == []


def test_a_cut_off_or_malformed_reply_counts_as_finding_nothing():
    for text, truncated in ((_reply(), True), ("not json", False), (json.dumps({"events": [{"kind": "delisting"}]}), False)):
        rec = run.read_answer(_filing(), text, truncated)
        assert rec["status"] == run.INVALID and rec["types"] == [] and rec["why"]


def _many(n):
    return [_filing(f"a-{i}", items=("3.01",) if i < 40 else ("5.02",)) for i in range(n)]


def test_nothing_is_scored_until_every_filing_was_attempted():
    filings = _many(240)
    out = run.score_run(filings, {"a-0": run.read_answer(filings[0], _reply(), False)})
    assert out["state"] == "incomplete" and "model_scores" not in out


def test_unanswered_filings_are_left_out_of_both_scores_and_counted():
    filings = _many(240)
    records = {f["accession"]: run.read_answer(f, _reply() if "3.01" in f["items"] else '{"events": []}', False) for f in filings}
    records["a-0"] = run.no_answer("a-0", "timeout")
    del records["a-239"]                                  # sent, and its record lost
    out = run.score_run(filings, records, attempted=240)
    assert out["state"] == "judged" and out["no_answer"] == 2
    assert out["model_scores"]["filings"] == out["keyword_rule_same_filings"]["filings"] == 238
    assert out["model_scores"]["types"]["delisting"] == {"cases": 39, "predicted": 39, "right": 39, "precision": 1.0, "recall": 1.0,
                                                          "judged": True, "passed": True}


def test_too_many_unanswered_means_not_judged():
    filings = _many(240)
    records = {f["accession"]: run.read_answer(f, _reply(), False) for f in filings}
    for i in range(13):                                   # 13 of 240 is over 5%
        records[f"a-{i}"] = run.no_answer(f"a-{i}", "timeout")
    out = run.score_run(filings, records, attempted=240)
    assert out["state"].startswith("not judged")
    assert all(row["passed"] is None and not row["judged"] for row in out["model_scores"]["types"].values())
