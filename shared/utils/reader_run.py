"""The model Reader's one T1(b) run: what one answer counts as, and the score over all of them (reports/Agent retool plan - 27 Nov.md, note 7). Pure; no I/O.

Kept apart from shared/utils/reader.py, which was frozen before the test filings were fetched and is not edited.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Mapping, Optional

from pydantic import ValidationError

from shared.utils import reader as rd

# Chosen before any answer: no use on 26-28 Nov and no graded series runs on it. One model for the whole run.
MODEL = "gemini/gemini-3.1-flash-lite"
MAX_TOKENS = 1500
TEMPERATURE = 0.0
DAILY_CAP = 100
RESERVE = 0.3                   # the share of every limit left for the other agents
STOP_AFTER_NO_ANSWER = 3        # that many unanswered calls in a row end the day's batch
MAX_NO_ANSWER_SHARE = 0.05      # above this share of filings unanswered, the run is reported and not judged

ANSWERED, INVALID, NO_ANSWER = "answered", "invalid_answer", "no_answer"


def _json_text(text: str) -> str:
    t = (text or "").strip()
    if t.startswith("```"):
        t = t.split("\n", 1)[1] if "\n" in t else ""
        t = t.rsplit("```", 1)[0]
    return t.strip()


def read_answer(filing: Mapping[str, Any], text: str, truncated: bool) -> Dict[str, Any]:
    """The record for a reply the model sent. A reply cut off or not in the schema counts as the model finding nothing."""
    out: Dict[str, Any] = {"accession": filing["accession"], "status": INVALID, "types": [], "facts": [], "ungrounded": 0, "why": ""}
    if truncated:
        out["why"] = "cut off at the token limit"
        return out
    try:
        answer = rd.ReaderAnswer.model_validate_json(_json_text(text))
        typed = rd.typed_facts(answer, ticker=str(filing.get("ticker") or ""), cik=str(filing.get("cik") or ""), accession=filing["accession"],
                               published=date.fromisoformat(str(filing["filed"])[:10]), body=filing["body"])
    except (ValidationError, ValueError) as exc:
        out["why"] = f"{type(exc).__name__}: {exc}"[:200]
        return out
    out.update(status=ANSWERED, ungrounded=typed["ungrounded"], facts=[f.model_dump(mode="json") for f in typed["facts"]],
               types=sorted({f.kind for f in typed["facts"] if f.kind in rd.TYPES}))
    return out


def no_answer(accession: str, why: str) -> Dict[str, Any]:
    return {"accession": accession, "status": NO_ANSWER, "types": [], "facts": [], "ungrounded": 0, "why": why[:200]}


def score_run(filings: List[Mapping[str, Any]], records: Mapping[str, Mapping[str, Any]], attempted: Optional[int] = None) -> Dict[str, Any]:
    """The model's and the keyword rule's scores over the same answered filings. No score at all until every filing has been attempted, so nothing is read
    part way through. A filing with no answer (or whose record was lost) is left out of both scores and counted."""
    done = attempted if attempted is not None else len(records)
    out: Dict[str, Any] = {"model": MODEL, "reader_version": rd.READER_VERSION, "filings": len(filings), "attempted": done}
    if done < len(filings):
        out["state"] = "incomplete"
        return out
    scored = [f for f in filings if records.get(f["accession"], {}).get("status") in (ANSWERED, INVALID)]
    missing = len(filings) - len(scored)
    truth = {f["accession"]: rd.true_types(f["items"]) for f in scored}
    model = rd.score(truth, {a: set(records[a]["types"]) for a in truth})
    rule = rd.score(truth, {f["accession"]: rd.keyword_types(f["body"]) for f in scored})
    judged = missing <= MAX_NO_ANSWER_SHARE * len(filings)
    if not judged:
        for row in model["types"].values():
            row.update(judged=False, passed=None)
    out.update(state="judged" if judged else "not judged: too many unanswered", no_answer=missing,
               invalid_answers=sum(records[a]["status"] == INVALID for a in truth),
               ungrounded_quotes=sum(records[a]["ungrounded"] for a in truth), model_scores=model, keyword_rule_same_filings=rule)
    return out


__all__ = ["ANSWERED", "DAILY_CAP", "INVALID", "MAX_NO_ANSWER_SHARE", "MAX_TOKENS", "MODEL", "NO_ANSWER", "RESERVE", "STOP_AFTER_NO_ANSWER",
           "TEMPERATURE", "no_answer", "read_answer", "score_run"]
