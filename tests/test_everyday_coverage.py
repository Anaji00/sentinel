"""The everyday-coverage helpers (reports/Everyday coverage pre-registration - 16 Dec.md), on the cases seen on 16 Dec 2026."""
from datetime import date

import pytest

from shared.utils import auction_events as ae
from shared.utils import day_moves as dm
from shared.utils import filing_items as fi
from shared.utils import halts
from shared.utils import move_recap as mr
from shared.utils import sector_wave as sw
from shared.utils import stablecoins as sc
from shared.utils.named_subjects import named_tickers
from shared.utils.subject_tagging import stock_from_tags


# ── recaps: the five 16 Dec "causes" that were really descriptions of the move ──

@pytest.mark.parametrize("headline", [
    "Tower Semiconductor climbs 8% as chip stocks rally, rebounding from a monthly slide",
    "Seagate Technology climbs 9% as technology and storage peers rise",
    "Why Sandisk Stock Fell Today",
    "Biggest stock movers Wednesday: STM, WOR, and more",
    "Jumia Technologies loses 14% after a four-day gain of just over 4%",
    "Stocks making the biggest moves midday: Jabil, Lennar, General Mills",
])
def test_recaps_are_recaps(headline):
    assert mr.is_recap(headline)


@pytest.mark.parametrize("headline", [
    "Stellantis sinks 9% as suppliers reportedly face delayed payments",
    "GRAIL advances 13% on FDA approval of Galleri test",
    "Fervo Energy jumps after winning $4.8B DoE conditional loan commitment for geothermal project",
    "First Majestic Silver to buy Endeavour Silver in $2.6B all-stock deal",
    "Jabil shares jump after the beat and raise",
    "Xenon Pharmaceuticals Announces Positive Topline Results from Phase 3 X-NOVA2 Trial",
    "Cerebras Systems initiated with Positive rating, $150 price target at Susquehanna",
    "",
])
def test_causes_are_not_recaps(headline):
    assert not mr.is_recap(headline)


# ── 8-K items ──

def test_items_become_tags_and_labels_in_order():
    assert fi.item_tags(["2.02", "Item 9.01", "5.02", "2.02"]) == [
        "8k_item:2.02", "earnings_release", "8k_item:9.01", "8k_item:5.02", "officer_change"]


def test_unreadable_items_are_skipped_and_severity_is_read():
    assert fi.item_tags([None, "", "exhibits"]) == []
    assert fi.is_severe(["8.01", "4.02"]) and not fi.is_severe(["2.02", "9.01"])


# ── subjects ──

def test_a_headline_filed_under_its_publisher_takes_its_one_stock():
    tags = ["alks", "financial", "subject:stock:ALKS"]
    assert stock_from_tags("seekingalpha_currents", "media_source", "seekingalpha_currents", tags) == "ALKS"
    assert stock_from_tags("JUMIA TECHNOLOGIES", "unknown", "seekingalpha_currents", ["subject:stock:JMIA"]) == "JMIA"


def test_a_resolved_company_or_two_stocks_are_left_alone():
    assert stock_from_tags("AG", "company", "seekingalpha_currents", ["subject:stock:AG", "subject:stock:EXK"]) is None
    assert stock_from_tags("seekingalpha_currents", "media_source", "seekingalpha_currents",
                           ["subject:stock:AG", "subject:stock:EXK"]) is None
    assert stock_from_tags("seekingalpha_currents", "media_source", "seekingalpha_currents", ["financial"]) is None


def test_a_deal_target_tagged_as_a_subject_counts_as_named():
    tags = ["ag", "exk", "exposes:AG", "subject:stock:AG", "subject:stock:EXK", "subject:commodity:SI=F"]
    named = ["AG", "First Majestic Silver", "Endeavour Silver"]
    assert named_tickers(named, tags, "AG") == ["EXK"]


# ── sector waves ──

SECTORS = {t: "Information Technology" for t in ("CIEN", "CRWV", "CLS", "TSEM", "SNDK", "ENTG", "WDC", "STX")}
SECTORS.update({"ALKS": "Health Care", "XENE": "Health Care", "ZZZ": "Other"})


def test_five_or_more_in_one_sector_and_side_make_a_wave():
    movers = [("CIEN", 11.0), ("CRWV", 10.5), ("CLS", 10.4), ("TSEM", 9.5), ("SNDK", 9.2), ("ALKS", 25.8), ("XENE", 22.5),
              ("ZZZ", 12.0), ("UNKNOWN", 15.0), ("WDC", -9.0)]
    found = sw.waves(movers, SECTORS)
    assert len(found) == 1
    sector, side, members = found[0]
    assert (sector, side) == ("Information Technology", "up") and [m[0] for m in members][0] == "CIEN" and len(members) == 5


def test_a_wave_tags_every_member_and_carries_no_trade_fields():
    members = [("CIEN", 11.0), ("CRWV", 10.5), ("CLS", 10.4), ("TSEM", 9.5), ("SNDK", 9.2)]
    headline, tags = sw.describe("Information Technology", "up", members)
    assert "5 stocks up" in headline and {"cien", "sndk", "sector_wave", "sector:information_technology"} <= set(tags)
    p = sw.payload("Information Technology", "up", members, 1.3)
    assert not {"notional_usd", "notional", "premium_usd", "value_usd", "z_score"} & set(p)
    assert sw.score(5) == 0.6 and sw.score(40) == 0.9


# ── after hours ──

def test_after_hours_moves_need_two_sweeps_on_the_same_side():
    caps = {"MU": 5e11, "TINY": 2e8}
    now = {"MU": 9.5, "TINY": 30.0, "FDX": -12.0}
    caps["FDX"] = 7e10
    assert dm.after_hours_movers(now, caps, 1e9, previous={}) == []
    assert dm.after_hours_movers(now, caps, 1e9, previous={"MU": 8.4, "FDX": 3.0}) == [("MU", 9.5)]
    assert dm.after_hours_move(100.0, 91.0) == -9.0 and dm.after_hours_move(None, 91.0) is None


# ── Treasury auctions ──

def _auction(day, btc, dealer, term="10-Year", kind="Note"):
    return {"auction_date": day, "security_type": kind, "security_term": term, "bid_to_cover": btc, "dealer_share": dealer,
            "high_yield": 4.21, "cash_management": False}


def test_a_weak_auction_against_its_own_history_is_an_event():
    history = [_auction(date(2026, m, 10), btc, 12.0 + m % 3) for m, btc in zip(range(11, 5, -1), (2.55, 2.6, 2.5, 2.58, 2.52, 2.57))]
    weak = _auction(date(2026, 12, 10), 2.25, 24.0)
    s = ae.surprise(weak, ae.pick_history(history + [weak], weak))
    assert s and s["side"] == "weak" and s["demand_z"] < -1.5
    assert "Weak 10-Year Note auction" in ae.describe(weak, s)["headline"]
    assert ae.surprise(_auction(date(2026, 12, 10), 2.56, 13.0), history) is None


def test_bills_and_short_histories_are_not_judged():
    bill = _auction(date(2026, 12, 10), 1.5, 60.0, term="4-Week", kind="Bill")
    assert ae.surprise(bill, [bill] * 6) is None
    assert ae.surprise(_auction(date(2026, 12, 10), 1.0, 90.0), [_auction(date(2026, 11, 10), 2.5, 12.0)]) is None


# ── halts ──

FEED = """<?xml version="1.0" encoding="utf-8"?><rss version="2.0" xmlns:ndaq="http://www.nasdaqtrader.com/"><channel>
<item><title>XYZ</title><ndaq:HaltDate>12/16/2026</ndaq:HaltDate><ndaq:HaltTime>10:31:05</ndaq:HaltTime>
<ndaq:IssueSymbol>XYZ</ndaq:IssueSymbol><ndaq:IssueName>Xyz Therapeutics Inc</ndaq:IssueName><ndaq:Market>NASDAQ</ndaq:Market>
<ndaq:ReasonCode>T1</ndaq:ReasonCode><ndaq:ResumptionTradeTime></ndaq:ResumptionTradeTime></item>
<item><title>bad</title><ndaq:HaltDate></ndaq:HaltDate></item></channel></rss>"""


def test_the_halt_feed_parses_and_a_news_pending_halt_scores_high():
    rows = halts.parse(FEED)
    assert len(rows) == 1 and rows[0]["IssueSymbol"] == "XYZ"
    assert halts.halted_at(rows[0]).hour == 10
    d = halts.describe(rows[0])
    assert d["score"] == 0.8 and "news pending" in d["headline"] and "halt_code:t1" in d["tags"]
    assert halts.parse("<not xml") == []


# ── stablecoins ──

def test_a_depeg_needs_half_a_percent():
    assert sc.depeg("USDT", 0.99857) is None
    usdc = sc.depeg("USDC", 0.8774)
    assert usdc and usdc["off_peg_pct"] < -12 and usdc["score"] == 0.95 and "stablecoin_depeg_below" in usdc["tags"]
    assert sc.price_from("coinbase", {"price": "0.9985"}) == 0.9985
    assert sc.price_from("kraken", {"error": [], "result": {"USDCUSD": {"c": ["0.9997", "10"]}}}) == 0.9997
    assert sc.price_from("kraken", {"error": ["EGeneral"]}) is None and sc.off_peg_pct(5.0) is None
