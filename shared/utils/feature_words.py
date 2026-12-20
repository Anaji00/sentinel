"""
shared/utils/feature_words.py

How each stored stock feature reads in a case file: one plain sentence per
feature, with the value in the unit it is held in. The registry's descriptions
(shared/utils/stock_features.py) name the paper and the method for the weekly
feature screen; cut to fit a fact they ended "(Scherbina & Schl", beside the
internal name and a bare decimal (18 Dec 2026).

A sentence says what was measured and no more: no window ending "today", as the
fact's own date says when it was true. Every name in REGISTRY has an entry; a
test holds that. Pure.
"""
from __future__ import annotations

import re
from typing import Callable, Dict

from shared.utils.text import clip_words

FALLBACK_CHARS = 200
# "(Cohen & Frazzini 2008)", "(Da, Gurun & Warachka 2014)", "(Lopez-Lira & Tang)": a bracket holding a year or names joined by "&".
_CITATION = re.compile(r"\s*\((?:[^()]*\b(?:19|20)\d{2}\b[^()]*|[A-Z][^()]*&\s*[A-Z][^()]*)\)")


def _pct(v: float) -> str:
    return f"{v * 100:+.1f}%"


def _share(v: float) -> str:
    p = v * 100
    return "under 0.01%" if 0 < p < 0.01 else f"{p:.2f}%" if 0 < p < 1 else f"{p:.1f}%"


def _side(v: float, up: str, down: str, flat: str) -> str:
    return up if v > 0 else down if v < 0 else flat


def _count(v: float, one: str, many: str) -> str:
    n = int(round(v))
    return f"No {many}" if n == 0 else f"1 {one}" if n == 1 else f"{n} {many}"


def _commodity(sessions: int) -> Callable[[float], str]:
    # A mean log change, signed + for a maker and - for a buyer: shown as held, since no single price moved by it.
    return lambda v: (f"Prices of the commodities it makes or buys {_side(v, 'moved in its favour', 'moved against it', 'were flat')} "
                      f"over {sessions} sessions (average log change {v:+.2f}, plus meaning favourable)")


def _insider_balance(v: float) -> str:
    lean = ("all purchases" if v >= 1 else "all sales" if v <= -1 else
            _side(v, "mostly purchases", "mostly sales", "evenly split between purchases and sales"))
    return f"Insiders' open-market trades over 182 days, leaving out preset-plan sales, were {lean} (balance {v:+.2f}, from -1 all sales to +1 all purchases)"


def _tone(whose: str) -> Callable[[float], str]:
    return lambda v: (f"A hosted language model read {whose} headlines over 30 days as "
                      f"{_side(round(v, 2), 'good on balance', 'bad on balance', 'balanced')} (mean {v:+.2f}, from -1 bad to +1 good)")


def _guidance(v: float) -> str:
    # A fraction (0.05 is 5%); +1 / -1 is written when the release gives no figures (services/agents/filing_extractor.py).
    size = "" if abs(v) == 1 else f" by {abs(v) * 100:.1f}%"
    return f"An earnings release {_side(v, 'raised', 'lowered', 'left unchanged')} the company's own guidance{size}"


def _comment_letter(v: float) -> str:
    about = ("agreeing to restate or amend" if v >= 1 else "on a substantive accounting topic" if v >= 0.5
             else "on disclosure only" if v > 0 else "on procedure only")
    return f"Replied to an SEC comment letter, {about}"


def _eight_k(what: str, item: str) -> Callable[[float], str]:
    return lambda v: f"Filed an 8-K reporting {what} (Item {item})" if v else f"No 8-K reporting {what} (Item {item})"


FEATURE_SENTENCE: Dict[str, Callable[[float], str]] = {
    "cmdty_exposure_21": _commodity(21),
    "cmdty_exposure_63": _commodity(63),
    "ins_npr_182": _insider_balance,
    "ins_buyers_91": lambda v: f"{_count(v, 'insider', 'insiders')} bought on the open market over 91 days",
    "ins_opp_sells_91": lambda v: f"{_count(v, 'insider sale', 'insider sales')} outside a preset plan or a routine yearly pattern over 91 days",
    "ev_8k_dilution": _eight_k("an unregistered sale of shares", "3.02"),
    "ev_8k_delisting_notice": _eight_k("a delisting notice", "3.01"),
    "ev_8k_impairment": _eight_k("an impairment", "2.06"),
    "ev_8k_auditor_change": _eight_k("a change of auditor", "4.01"),
    "ev_8k_nonreliance": _eight_k("that past statements should not be relied on", "4.02"),
    "ev_8k_bankruptcy": _eight_k("a bankruptcy", "1.03"),
    "cust_mom_21": lambda v: f"Its major customers' shares moved {_pct(v)} on average over 21 sessions, weighted by share of revenue",
    "comention_mom_21": lambda v: f"Companies named in the same headlines as it over the past year moved {_pct(v)} on average over 21 sessions",
    "ev_13d_activist": lambda v: ("A Schedule 13D filed on it states an activist purpose" if v
                                  else "A Schedule 13D was filed on it, and the purpose it states is not activist"),
    "llm_news_30": _tone("its"),
    "ev_guidance": _guidance,
    "ev_comment_letter": _comment_letter,
    "cust_news_30": _tone("its major customers'"),
    "cust_fil_change": lambda v: f"Its major customers' latest 10-K or 10-Q wording differs {_share(v)} from the comparable filing before, weighted by share of revenue",
    "text_peer_mom_21": lambda v: f"Companies with the most similar 10-K business descriptions moved {_pct(v)} on average over 21 sessions",
    "fil_change": lambda v: f"Its latest 10-K or 10-Q wording differs {_share(v)} from the comparable filing before (0% is identical)",
    "fil_change_risk": lambda v: f"The risk-factor section of its latest 10-K or 10-Q differs {_share(v)} from the comparable filing before (0% is identical)",
    "ev_alert_drift_5": lambda v: (f"{_side(v, 'Beat', 'Lagged', 'Matched')} the S&P 500 in the session before an alert of a kind "
                                   "whose prior move had tended to continue over five sessions (on trial)"),
}


def sentence(feature: str, value: float, description: str = "") -> str:
    """The feature in words. One with no entry keeps its description, without the citation and cut between words, then its value."""
    told = FEATURE_SENTENCE.get(feature)
    if told:
        return told(value)
    label = _CITATION.sub("", description).strip() or feature.replace("_", " ")
    return f"{clip_words(label, FALLBACK_CHARS)}: {value:.4g}"


__all__ = ["FEATURE_SENTENCE", "sentence"]
