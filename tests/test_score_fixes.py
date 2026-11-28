"""OPT: small after-hours option trades no longer tie large ones. NUC: civil nuclear-energy stories lose the threat floor, conflict ones keep it."""
from pathlib import Path

import pytest

from services.enrichment.enrichers.news import THREAT_KEYWORDS, THREAT_REGEXES
from services.enrichment.enrichers.tradfi import _options_premium_score
from shared.utils import score_fixes as sf
from shared.utils.soft_ceiling import soft_ceiling

ROOT = Path(__file__).resolve().parents[1]
PREMIUMS = [40_000, 50_000, 55_000, 66_000, 100_000, 120_000, 270_000, 1_000_000, 5_000_000]


def test_flags_default_off(monkeypatch):
    monkeypatch.delenv(sf.OPTIONS_FLAG, raising=False)
    monkeypatch.delenv(sf.NUCLEAR_FLAG, raising=False)
    assert not sf.options_fix_enabled() and not sf.nuclear_fix_enabled()


@pytest.mark.parametrize("depth", [0.15, 0.10, 0.05])
def test_never_higher_than_before_ordered_and_small_trades_no_longer_tie_large_ones(depth):
    new = [sf.session_option_score(p, depth, _options_premium_score) for p in PREMIUMS]
    old = [soft_ceiling(_options_premium_score(p) / depth) if _options_premium_score(p) > 0 else 0.0 for p in PREMIUMS]
    assert all(n <= o + 1e-9 for n, o in zip(new, old))
    assert all(b >= a for a, b in zip(new, new[1:]))
    assert new[0] == 0.0 == new[1]
    assert sf.session_option_score(66_000, depth, _options_premium_score) < sf.session_option_score(5_000_000, depth, _options_premium_score)


def test_regular_hours_are_untouched():
    assert sf.session_option_score(270_000, 1.0, _options_premium_score) == _options_premium_score(270_000)


def _released(text):
    return sf.civil_nuclear_only(text, {rx.pattern for rx in THREAT_REGEXES if rx.search(text)})


CIVIL = [
    "UK Races to Rewrite Nuclear Rules for new power plants by 2027",
    "Google backs 50 MW geothermal power deal as utilities weigh nuclear energy",
    "Constellation signs nuclear power agreement to supply Microsoft data center",
    "Senate passes permitting overhaul for nuclear reactors",
    "Uranium miners rally as nuclear energy demand climbs",
]
DANGEROUS = [
    "Iran says nuclear talks stall as sanctions bite",
    "North Korea fires missile, vows to expand nuclear arsenal and weapons",
    "IAEA working on ceasefire to repair power link at Zaporizhzhia nuclear plant",
    "Radiation leak reported at nuclear power plant",
    "Drone attack hits nuclear reactor site",
    "Russia warns of nuclear war over energy grid strikes",
    "Court told of missile strike plan near nuclear submarine base",
    "Pakistan conducts nuclear test",
    "Nuclear plant explosion injures workers",
    "President threatens nuclear option",
    # the four NUC released and should not have (27 Nov read-through)
    "US nuclear revival faces scrutiny after incidents at flagship plant",
    "Xi, Trump, Putin promise to raise energy supplies and lower nuclear risk",
    "Trump-Xi-Putin summit on energy and nuclear arsenals: five takeaways",
    "Japan reopens taboo debate over nuclear-powered submarines",
]


def test_the_golden_lists():
    assert all(_released(t) for t in CIVIL), [t for t in CIVIL if not _released(t)]
    assert not any(_released(t) for t in DANGEROUS), [t for t in DANGEROUS if _released(t)]


def test_any_other_threat_match_keeps_the_floor():
    assert sf.BARE_NUCLEAR in THREAT_KEYWORDS
    assert not _released("Nuclear power utility warns of sovereign default")
    assert not _released("Weapons grade uranium found at nuclear energy site")
    assert not sf.civil_nuclear_only("Solar power plant opens", set())


def test_both_are_wired_behind_their_flags():
    news = (ROOT / "services/enrichment/enrichers/news.py").read_text(encoding="utf-8")
    tradfi = (ROOT / "services/enrichment/enrichers/tradfi.py").read_text(encoding="utf-8")
    assert "score_fixes.nuclear_fix_enabled() and score_fixes.civil_nuclear_only(" in news
    assert "if score_fixes.options_fix_enabled():" in tradfi
