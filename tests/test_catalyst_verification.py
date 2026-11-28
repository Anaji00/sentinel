"""Phase 4.3: the catalyst-verification gate is off by default, bounded, point-in-time and refuses fabricated evidence."""
import json
from datetime import date, datetime, timedelta, timezone
from functools import partial

import pytest

from shared.utils import catalyst_verification as cv

D = date(2026, 11, 20)
AT = datetime(2026, 11, 20, 14, 30, tzinfo=timezone.utc)          # 09:30 New York: the decision time
KNOWN = AT - timedelta(hours=1)
C = partial(cv.Candidate, decision_at=AT)
ON = {cv.FLAG: "1"}


def _pkt(cand, n=4, future=False):
    raw = {k: (1.0, KNOWN) for k in cv.PACKET_KEYS[:n]}
    if future:
        raw["short_data"] = (0.2, AT + timedelta(hours=1))      # later the SAME day: a date comparison let this through
    return cv.build_packet(cand, raw)


def test_off_by_default_and_needs_budget():
    c = C("AAA", D, 1, 0.01)
    ranked = [(c, _pkt(c))]
    assert cv.Admission().admit(ranked, True, env={}) == []
    assert cv.Admission().admit(ranked, False, env=ON) == []
    assert len(cv.Admission().admit(ranked, True, env=ON)) == 1


def test_top_n_dedupe_and_daily_cap(monkeypatch):
    adm = cv.Admission()
    cs = [C(f"T{i}", D, 1, 0.001 * (i + 1)) for i in range(10)]
    ranked = [(c, _pkt(c)) for c in cs]
    got = adm.admit(ranked, True, env=ON)
    assert [c.ticker for c, _ in got] == ["T9", "T8", "T7", "T6", "T5"]                 # top five by EV only
    assert adm.admit(ranked, True, env=ON) == []                                       # same packets: no second call
    monkeypatch.setattr(cv, "DAILY_CAP", 6)
    c = C("NEW", D, 1, 1.0)
    assert len(adm.admit([(c, _pkt(c))], True, env=ON)) == 1
    c2 = C("NEW2", D, 1, 1.0)
    assert adm.admit([(c2, _pkt(c2))], True, env=ON) == []                             # cap reached


def test_thin_packets_and_non_positive_ev_are_not_admitted():
    thin = C("THIN", D, 1, 0.05)
    neg = C("NEG", D, 1, -0.01)
    assert cv.Admission().admit([(thin, _pkt(thin, n=2)), (neg, _pkt(neg))], True, env=ON) == []


def test_packet_is_point_in_time():
    c = C("AAA", D, 1, 0.01)
    p = _pkt(c, n=9, future=True)
    assert "short_data" not in p.fields and p.dropped_future == ["short_data"]
    assert cv.build_packet(c, {"gex": (None, KNOWN)}).fields == {}                      # missing is left out


def test_a_time_that_cannot_be_shown_to_precede_the_decision_is_refused():
    c = C("AAA", D, 1, 0.01)
    for known in (None, datetime(2026, 11, 20, 13, 0), D):               # unknown, no timezone, today's bare date
        p = cv.build_packet(c, {"gex": (1.0, known)})
        assert p.fields == {} and p.dropped_future == ["gex"], known
    assert "gex" in cv.build_packet(c, {"gex": (1.0, D - timedelta(days=1))}).fields     # yesterday is wholly past
    with pytest.raises(ValueError):
        cv.Candidate("AAA", D, 1, 0.01, datetime(2026, 11, 20, 14, 30))


def test_every_claim_and_every_number_must_be_in_the_packet():
    c = C("AAA", D, 1, 0.01)
    p = cv.build_packet(c, {"peer_residual": ({"z": -2.84}, KNOWN), "filing_change": ("8-K item 3.02 unregistered sale", KNOWN),
                            "gex": (1.0, KNOWN)})

    def verdict(claims, reason="no catalyst"):
        return cv.parse_verdict(json.dumps({"classification": cv.UNEXPLAINED_DISLOCATION, "claims": claims, "reason": reason}), p)

    z = {"key": "peer_residual", "quote": "-2.84"}
    assert verdict([z], "residual of -2.84 sigma") is not None
    assert verdict([{"key": "filing_change", "quote": "unregistered sale"}]) is not None
    assert verdict([{"key": "peer_residual", "quote": "-4.5"}]) is None            # a number the packet does not hold
    assert verdict([{"key": "filing_change", "quote": "going concern doubt"}]) is None   # words it does not hold
    assert verdict([z], "residual of -2.84 and revenue down 40 percent") is None   # an unclaimed number in the reason
    assert verdict([{"key": "rumour", "quote": "-2.84"}]) is None


def test_admission_state_survives_a_restart():
    c = C("AAA", D, 1, 0.01)
    adm = cv.Admission()
    assert len(adm.admit([(c, _pkt(c))], True, env=ON)) == 1
    again = cv.Admission.restore(json.loads(json.dumps(adm.state())))
    assert again.calls == 1 and again.admit([(c, _pkt(c))], True, env=ON) == []
    assert cv.Admission.restore(None).calls == 0
    with pytest.raises(KeyError):
        cv.Admission.restore({})


def test_verdict_parsing_rejects_malformed_and_fabricated():
    c = C("AAA", D, 1, 0.01)
    p = _pkt(c)

    def body(kind, claims):
        return json.dumps({"classification": kind, "claims": claims, "reason": "no news"})

    claim = [{"key": "peer_residual", "quote": "1.0"}]
    ok = cv.parse_verdict(body(cv.UNEXPLAINED_DISLOCATION, claim), p)
    assert ok is not None and ok.classification == cv.UNEXPLAINED_DISLOCATION and ok.evidence_keys == ["peer_residual"]
    assert cv.parse_verdict(body(cv.UNEXPLAINED_DISLOCATION, [{"key": "rumour", "quote": "1.0"}]), p) is None
    assert cv.parse_verdict(body("WHATEVER", claim), p) is None
    assert cv.parse_verdict("not json", p) is None
    assert cv.parse_verdict(body(cv.CROWDED_NO_EDGE, []), p) is None
    assert cv.parse_verdict("```json\n" + body(cv.CROWDED_NO_EDGE, claim) + "\n```", p) is not None


def test_consumer_outcomes():
    c = C("AAA", D, 1, 0.01)

    def verdict(kind):
        return cv.Verdict(classification=kind, claims=[{"key": "gex", "quote": "1.0"}], reason="r")

    assert cv.apply_verdict(c, verdict(cv.FUNDAMENTAL_IMPAIRMENT_TRAP)).keep is False
    assert cv.apply_verdict(c, verdict(cv.CROWDED_NO_EDGE)).keep is False
    assert cv.apply_verdict(c, verdict(cv.UNEXPLAINED_DISLOCATION)).family == "mean_reversion"
    assert cv.apply_verdict(c, verdict(cv.CONFIRMED_CATALYST_DRIFT)).family == "momentum"
    assert cv.apply_verdict(c, None).keep is True
