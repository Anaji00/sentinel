"""Which stocks depend on a sensitive place (shared/utils/sensitive_places.py), which way, and why.

A closed strait used to widen the expected range of every stock by the same step. This list says who is touched. Each line rests on what the company
or a news report said, linked in `source`; a stock nobody could source is left out, so absence means "not on the list", not "unaffected".
Pure: the list and the rules for reading it. The caller decides whether it may move a range (CRISIS_CHECK_PLACE_LEVELS).
"""
from __future__ import annotations

from datetime import date
from typing import Any, Collection, Dict, List, Literal, Mapping, Optional, Tuple

from pydantic import BaseModel, HttpUrl

Side = Literal["hurt", "helped", "both"]

CHECKED = date(2026, 12, 25)
# The crisis patterns that are about a place. The others are about one company and always count for that company.
PLAYBOOK_PLACE: Dict[str, str] = {"hormuz_maritime_escalation": "hormuz", "taiwan_strait_semi_shock": "taiwan"}


class Exposure(BaseModel):
    ticker: str
    place: str
    side: Side
    reason: str
    source: HttpUrl


_AIRLINES = "https://www.hydrocarbonprocessing.com/news/2026/03/us-airlines-no-longer-hedge-fuel-costs-that-could-hurt-margins-if-iran-conflict-lingers/"
_TANKERS = "https://www.spglobal.com/energy/en/news-research/latest-news/crude-oil/050726-tanker-owners-post-record-earnings-as-hormuz-disruption-forces-detours"
_NITROGEN = "https://www.insurancejournal.com/news/midwest/2026/05/08/869199.htm"
_TSMC = "https://longyield.substack.com/p/the-taiwan-semiconductor-risk-the"
_FILINGS = "https://evidinvest.com/blog/geopolitical-supply-chain-sec-filings-2026"

_ROWS: Tuple[Tuple[str, str, Side, str, str], ...] = (
    ("XOM", "hormuz", "both", "Part-owns gas plants at Ras Laffan in Qatar, which stopped in March 2026. Higher oil prices help the rest of the company.",
     "https://blackmon.substack.com/p/exxonmobil-shell-report-big-hits"),
    ("CVX", "hormuz", "both", "Lost part of its Middle East output to the Iran war. Higher oil prices help the rest of the company.",
     "https://www.ogj.com/drilling-production/production-operations/news/55369829/chevron-expects-up-to-6-quarterly-production-drop-from-middle-east-disruptions"),
    ("COP", "hormuz", "both", "Took its Qatar gas out of its 2026 output forecast. Higher oil prices help the rest of the company.",
     "https://finance.yahoo.com/sectors/energy/articles/conocophillips-cuts-q1-2026-production-132416543.html"),
    ("OXY", "hormuz", "both", "Owns 40% of the Shah gas field in the United Arab Emirates, halted by an attack in March 2026. Higher oil prices help the rest of the company.",
     "https://www.boursorama.com/bourse/actualites-amp/occidental-revoit-a-la-baisse-ses-previsions-de-production-alors-que-la-guerre-en-iran-pese-sur-ses-activites-3a42d8b7163413773604642c383778a7"),
    ("TTE", "hormuz", "both", "About 15% of its oil and gas output could not leave through the strait. Higher oil prices made up for it.",
     "https://www.marinelink.com/news/totalenergies-pauses-middle-east-538609"),
    ("SHEL", "hormuz", "both", "Its Pearl plant in Qatar was hit and its Qatar output stopped. Higher oil prices help the rest of the company.",
     "https://thenationalnews.com/business/energy/2026/07/30/shell-says-qatar-lng-repairs-could-take-until-q1-2027"),
    ("FRO", "hormuz", "helped", "Owns oil tankers. Longer detours keep ships busy and raise the daily rates it earns.",
     "https://gcaptain.com/frontline-sees-strongest-quarter-in-two-decades-as-hormuz-crisis-reshapes-tanker-trade/"),
    ("INSW", "hormuz", "helped", "Owns oil tankers. Longer detours keep ships busy and raise the daily rates it earns.", _TANKERS),
    ("ASC", "hormuz", "helped", "Owns tankers for fuel and chemicals. Longer detours keep ships busy and raise the daily rates it earns.", _TANKERS),
    ("TNK", "hormuz", "helped", "Owns mid-size oil tankers. The closure pushed their daily rates close to a record.",
     "https://www.spglobal.com/energy/en/news-research/latest-news/crude-oil/051426-hormuz-closure-drives-record-tanker-rates-boosts-teekay-earnings"),
    ("DHT", "hormuz", "helped", "Owns very large oil tankers and keeps them out of the Gulf, so it earns the higher rates without ships trapped there.",
     "https://www.nasdaq.com/articles/dht-q1-earnings-call-highlights"),
    ("LNG", "hormuz", "helped", "Sells liquefied gas from the United States. Buyers turn to it when Qatar's gas can't ship.",
     "https://www.ajot.com/news/cheniere-boosts-forecast-as-middle-east-gas-disruptions-buoy-demand-for-us-lng"),
    ("VG", "hormuz", "helped", "Sells liquefied gas from the United States. Buyers turn to it when Qatar's gas can't ship.",
     "https://www.fool.com/investing/2026/05/12/why-venture-global-stock-gained-today/"),
    ("CF", "hormuz", "helped", "Makes nitrogen fertilizer from cheap US gas. Its prices rise when Gulf fertilizer can't ship.", _NITROGEN),
    ("NTR", "hormuz", "helped", "Makes nitrogen fertilizer in North America. Its prices rise when Gulf fertilizer can't ship.", _NITROGEN),
    ("MOS", "hormuz", "hurt", "Buys sulfur and ammonia to make phosphate fertilizer. War shortages raised both costs and it cut output.",
     "https://www.bnnbloomberg.ca/business/2026/05/11/mosaic-withdraws-2026-phosphate-output-forecast-curtails-production-amid-higher-costs/"),
    ("DOW", "hormuz", "hurt", "Owns 35% of the Sadara chemical plant on Saudi Arabia's Gulf coast, which shut for a time in 2026.",
     "https://www.hydrocarbonprocessing.com/news/2026/09/dow-weighs-exit-from-20-b-partnership-with-aramco/"),
    ("DAL", "hormuz", "hurt", "Pays more for jet fuel when oil rises. Its own refinery softens only part of that.", _AIRLINES),
    ("UAL", "hormuz", "hurt", "Pays more for jet fuel when oil rises. US airlines have largely stopped insuring against it.", _AIRLINES),
    ("AAL", "hormuz", "hurt", "Pays more for jet fuel when oil rises. US airlines have largely stopped insuring against it.", _AIRLINES),
    ("LUV", "hormuz", "hurt", "Pays more for jet fuel when oil rises. It stopped insuring against that in 2025.", _AIRLINES),
    ("ALK", "hormuz", "hurt", "Pays more for jet fuel when oil rises, and has less room to raise fares.", _AIRLINES),
    ("JBLU", "hormuz", "hurt", "Pays more for jet fuel when oil rises, and has less room to raise fares.", _AIRLINES),
    ("CCL", "hormuz", "hurt", "Pays more for ship fuel when oil rises. It is the one large US cruise line that doesn't insure against it.",
     "https://www.bnnbloomberg.ca/business/2026/03/16/us-cruises-sail-into-higher-costs-as-oil-prices-rally-carnival-could-be-hardest-hit/"),
    ("TSM", "taiwan", "hurt", "Makes over 90% of its chips in Taiwan.",
     "https://www.trefis.com/stock/nvda/articles/583581/the-5-trillion-ai-risk-sitting-in-the-taiwan-strait/2025-11-21"),
    ("NVDA", "taiwan", "hurt", "Its most advanced chips are made by TSMC, mostly in Taiwan.",
     "https://www.trefis.com/stock/nvda/articles/583581/the-5-trillion-ai-risk-sitting-in-the-taiwan-strait/2025-11-21"),
    ("AMD", "taiwan", "hurt", "TSMC makes all the wafers for its newer processors and graphics chips.", _FILINGS),
    ("AVGO", "taiwan", "hurt", "TSMC made about 95% of the wafers it bought in fiscal 2025.", _FILINGS),
    ("AAPL", "taiwan", "hurt", "TSMC's largest customer. No other factory can make its most advanced chips.", _TSMC),
    ("QCOM", "taiwan", "hurt", "Designs chips but owns no advanced factory, and relies on TSMC for the newest ones.", _TSMC),
    ("INTC", "taiwan", "hurt", "Has some of its most advanced products made only by TSMC.", _FILINGS),
    ("MU", "taiwan", "hurt", "Made most of its DRAM memory chips in Taiwan in fiscal 2026.",
     "https://s25.q4cdn.com/621799436/files/doc_events/2026/2026-Q4-10-K-Risk-Factors.pdf"),
)
EXPOSURES: Tuple[Exposure, ...] = tuple(
    Exposure(ticker=t, place=place, side=side, reason=reason, source=source) for t, place, side, reason, source in _ROWS)


def of_stock(ticker: str) -> List[Exposure]:
    return [e for e in EXPOSURES if e.ticker == ticker.strip().upper()]


def _exposure(ticker: str, place: Optional[str]) -> Optional[Exposure]:
    return next((e for e in of_stock(ticker) if e.place == place), None)


# A word of the strait's name, as PortWatch or our own keys spell it: (place on the list above, the strait among the mapped assets).
_STRAITS: Dict[str, Tuple[Optional[str], str]] = {
    "hormuz": ("hormuz", "chokepoint:hormuz"), "mandeb": (None, "chokepoint:bab_el_mandeb"), "suez": (None, "chokepoint:suez"),
    "malacca": (None, "chokepoint:malacca"), "panama": (None, "chokepoint:panama"), "taiwan": ("taiwan", "chokepoint:taiwan_strait"),
}


def hurt_by_strait(ticker: str, strait: str, asset_ids: Collection[str]) -> bool:
    """Whether trouble at this strait counts against this stock: the list says so, or the strait is among its mapped assets. A stock the list says is
    helped is not hurt, whatever the assets say."""
    place, asset = next((tie for word, tie in _STRAITS.items() if word in strait.lower()), (None, ""))
    listed = _exposure(ticker, place)
    return listed.side != "helped" if listed else asset in asset_ids


def with_listed_stocks(playbooks: Mapping[str, Any]) -> Dict[str, Any]:
    """The same playbooks, with the stocks of a pattern about a place taken from this list. A stock pulled both ways counts as exposed, not as a hedge."""
    out = []
    for p in playbooks["playbooks"]:
        place = PLAYBOOK_PLACE.get(p["playbook_id"])
        if place:
            there = [e for e in EXPOSURES if e.place == place]
            p = {**p, "short_or_hedge_exposures": [e.ticker for e in there if e.side != "helped"],
                 "long_beneficiaries": [e.ticker for e in there if e.side == "helped"]}
        out.append(p)
    return {**playbooks, "playbooks": out}


def for_stock(playbooks: Mapping[str, Any], ticker: str) -> Dict[str, Any]:
    """Only the playbooks that touch this stock: its own, and those about a place it depends on."""
    kept = [p for p in playbooks["playbooks"]
            if p["playbook_id"] not in PLAYBOOK_PLACE or _exposure(ticker, PLAYBOOK_PLACE[p["playbook_id"]])]
    return {"active_count": sum(p["status"] == "active" for p in kept), "debunked_count": sum(p["status"] == "debunked_by_confounder" for p in kept),
            "playbooks": kept}


def range_steps(playbooks: Mapping[str, Any], ticker: str) -> Tuple[int, int]:
    """(steps wider on the downside, steps wider on the upside) from the active playbooks that touch this stock."""
    down = up = 0
    for p in for_stock(playbooks, ticker)["playbooks"]:
        if p["status"] != "active":
            continue
        touched = _exposure(ticker, PLAYBOOK_PLACE.get(p["playbook_id"]))
        down += touched is None or touched.side != "helped"
        up += touched is not None and touched.side != "hurt"
    return down, up


__all__ = ["CHECKED", "EXPOSURES", "Exposure", "PLAYBOOK_PLACE", "Side", "for_stock", "hurt_by_strait", "of_stock", "range_steps", "with_listed_stocks"]
