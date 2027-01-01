"""The daily check of alerts against their sources (1 Jan 2027): it finds the faults people found by reading on 31 December 2026, and lets the
right form of each pass."""
import asyncio
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from services.agents import alert_check_job as job
from services.enrichment.enrichers import tradfi
from shared.utils import alert_check as ac
from shared.utils import divergence as dv
from shared.utils import intel_brief, switches
from tests.test_bet_words import _event, _Scorer

ROOT = Path(__file__).resolve().parents[1]
AT = datetime(2026, 12, 31, 21, 0, tzinfo=timezone.utc)
NAMES = {"FRO": ("frontline",), "NDAQ": ("nasdaq",), "V": ("visa",), "AAPL": ("apple",)}


def _row(headline, kind="headline", **more):
    return {"event_id": "e1", "type": kind, "headline": headline, "occurred_at": (AT - timedelta(minutes=5)).isoformat(), **more}


def _alert(event, **more):
    line = event["headline"]
    return {"correlation_id": "c1", "rule_id": "rule_x", "rule_name": "X", "alert_tier": 2, "detected_at": AT.isoformat(), "trigger_event_id": event["event_id"],
            "supporting_event_ids": [], "entity_ids": [], "summary_headline": "X: y", "supporting_headlines": [line],
            "description": f"Rule 'X' triggered by 'y': {line[:200]}. ", "metrics_summary": {}, **more}


def _codes(event, bars=None, **alert):
    return {f.code for f in ac.check(_alert(event, **alert), {"e1": event}, bars or {}, NAMES).flags}


def _bet(monkeypatch, on=False, **trade):
    for name in (switches.BET_HEADLINES_NAME_SIDE, switches.BIG_BETS_NEED_MONEY):
        monkeypatch.setenv(name, "1") if on else monkeypatch.delenv(name, raising=False)
    made = _event(_Scorer(trade.pop("score", 0.3)), **trade)
    return _row(made.headline, "prediction_market_trade", source="polymarket", prediction_market_data=made.prediction_market_data.model_dump())


# ── fault A, B and F: bets, through the enricher that writes them ────────────────────────────────────────────────────────────────────────

def test_a_no_shown_as_odds_of_yes_is_a_wrong_side_and_the_corrected_line_passes(monkeypatch):
    event = _bet(monkeypatch)
    flag = next(f for f in ac.check(_alert(event), {"e1": event}, {}, NAMES).flags if f.code == "bet_side")
    assert flag.kind == ac.SIDE and "at 100%" in flag.says and "NO at 99.9%" in flag.source and "0.1%" in flag.source
    assert _codes(_bet(monkeypatch, on=True)) == set()
    assert _codes(_bet(monkeypatch, outcome="Yes", price=0.42)) == set()


def test_seven_dollars_is_no_big_bet_and_five_thousand_is(monkeypatch):
    assert "small_bet" in _codes(_bet(monkeypatch, outcome="Yes", price=0.4, score=0.9))
    assert _codes(_bet(monkeypatch, outcome="Yes", price=0.4, score=0.9, notional=5_000.0)) == set()


@pytest.mark.parametrize("outcome,price", [("Yes", 0.004), ("No", 0.004), ("No", 0.5), ("Yes", 0.999), ("No change", 0.6)])
@pytest.mark.parametrize("score", [0.3, 0.6, 0.9])
def test_every_bet_line_written_with_the_switches_on_passes(monkeypatch, outcome, price, score):
    for choice in ("December 31", "", "January 15, 2027"):
        assert _codes(_bet(monkeypatch, on=True, outcome=outcome, price=price, score=score, notional=2_500.0, choice=choice)) == set()


@pytest.mark.parametrize("score", [0.6, 0.9])
def test_a_sale_worded_as_a_bet_is_a_wrong_side(monkeypatch, score):
    sold = {"outcome": "Yes", "price": 0.4, "score": score, "notional": 5_000.0, "side": "SELL"}
    assert _codes(_bet(monkeypatch, **sold)) == {"bet_sale"}
    assert _codes(_bet(monkeypatch, on=True, **sold)) == set() == _codes(_bet(monkeypatch, on=True, **{**sold, "side": "BUY"}))


def test_a_dollar_level_in_the_question_is_not_the_size_of_the_bet():
    """Found on 181 stored trades: the "$56,000 on December 31" of the question was read as the money and its side."""
    question = "Will the price of Bitcoin be above $56,000 on December 31?"
    event = _row(f'🎯 Busy betting on "{question}": $1,642 on No (Polymarket)', "prediction_market_trade", source="polymarket", prediction_market_data={
        "question": question, "outcome": "No", "price_usd": 0.998, "notional_usd": 1_642, "taker_side": "BUY"})
    assert _codes(event) == set()


def test_a_bet_traded_after_its_last_day_is_a_wrong_date():
    event = _row('🎯 Betting odds: "Will AAPL dip to $332 by December 28?", Yes at 2% (Polymarket)', "prediction_market_trade", source="polymarket",
                 prediction_market_data={"question": "Will AAPL dip to $332 by December 28?", "outcome": "Yes", "price_usd": 0.02, "notional_usd": 900})
    assert _codes(event) == {"bet_over"}
    event["prediction_market_data"]["question"] = event["headline"] = event["headline"].replace("December 28", "January 28, 2027")
    assert _codes(event) == set()


# ── fault G: a stray print ──────────────────────────────────────────────────────────────────────────────────────────────────────────────

def _move(headline, first, last, money, ticker="TLT"):
    return _row(headline, "market_anomaly", financial_data={"ticker": ticker, "open_price": first, "close_price": last, "notional_usd": money})


def test_a_move_on_one_stray_print_is_flagged_and_an_ordinary_one_is_not():
    assert _codes(_move("🔴 TLT fell 0.73% in 1 minute on $0.0M of trading", 79.20, 78.62, 39_310)) == {"tiny_trading"}
    assert _codes(_move("🔴 TLT fell 0.73% in 1 minute on $2.1M of trading", 79.20, 78.62, 2_100_000)) == set()
    assert _codes(_move("🔴 TLT fell 0.73% in 1 minute on $87K of trading", 79.20, 78.62, 87_210)) == set()


def test_direction_size_amount_and_symbol_of_a_move_are_each_compared():
    assert _codes(_move("🟢 TLT rose 0.73% in 1 minute on $2.1M of trading", 79.20, 78.62, 2_100_000)) == {"move_side"}
    assert _codes(_move("🔴 TLT fell 7.30% in 1 minute on $2.1M of trading", 79.20, 78.62, 2_100_000)) == {"move_size"}
    assert _codes(_move("🔴 TLT fell 0.73% in 1 minute on $21.0M of trading", 79.20, 78.62, 2_100_000)) == {"amount"}
    assert _codes(_move("🔴 TLT fell 0.73% in 1 minute on $2.1M of trading", 79.20, 78.62, 2_100_000, "TIP")) == {"symbol"}


# ── faults 5 and H: news given to the wrong company ─────────────────────────────────────────────────────────────────────────────────────

def _news(headline, ticker, **more):
    return _row(headline, primary_entity_id=ticker, primary_entity_type="company", primary_entity_name=ticker, tags=[], **more)


@pytest.mark.parametrize("headline,ticker,code", [
    ("Nasdaq falls 1% as chip stocks slide", "NDAQ", "everyday_word"), ("US tightens student visa rules for 2027", "V", "everyday_word"),
    ("Gamehaus (NASDAQ: GMHS) receives listing notice", "AAPL", "other_company"),
    ("Nasdaq Inc. reports record quarterly revenue", "NDAQ", None), ("Visa and Mastercard agree to cut swipe fees", "V", None),
    ("Apple supplier Foo (NASDAQ: FOO) jumps", "AAPL", None), ("iPhone sales rise in China", "AAPL", None)])
def test_a_headline_given_to_a_company_it_does_not_speak_of(headline, ticker, code):
    assert _codes(_news(headline, ticker)) == ({code} if code else set())


def test_an_oil_headline_given_to_a_tanker_owner_on_purpose_is_left_alone():
    event = _row("Iran warns ships near Hormuz, war at the frontline", primary_entity_id="Iran", tags=["exposes:FRO", "subject:stock:FRO"])
    assert _codes(event, entity_ids=["FRO"]) == set()


def test_the_advert_quoted_as_news_of_frontline_is_found_in_the_added_lines():
    event = _row("Senior Iranian security official tells CNN: widespread war", primary_entity_id="CNN")
    text = "x\nFRO -0.4% on 2026-12-30 (+0.5% against the S&P 500).\nHeadlines naming it: Frontline Report delivers fast, verified war updates | Frontline plc (FRO) rises"
    flags = ac.check(_alert(event, description=text), {"e1": event}, {}, NAMES).flags
    assert [f.code for f in flags] == ["everyday_word"] and "Frontline Report" in flags[0].says


def test_an_alert_titled_with_the_news_site_is_flagged():
    event = _row("Fed holds rates", primary_entity_id="marketwatch", primary_entity_type="media_source")
    assert _codes(event, primary_entity_id="marketwatch") == {"news_site"}


# ── faults 1 and E ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_a_net_marker_is_not_a_ship():
    def ship(name):
        return _row(f"Ship '{name}' went dark", "vessel_dark", primary_entity_name=name, vessel_data={"mmsi": "412345678"})
    assert _codes(ship("AIS NET MARK_92%")) == {"not_a_ship"} and _codes(ship("SAGA VOYAGER")) == set()


def test_a_cascade_held_together_by_the_label_us():
    events = {"e1": _row("US approves arms sale", primary_entity_id="United States"), "e2": {**_row("Far East Machinery files 13G on KBSX", "filing"),
              "event_id": "e2", "primary_entity_id": "KBSX"}}
    alert = _alert(events["e1"], rule_name="Geopolitical Cascade (Us)", supporting_event_ids=["e2"])
    flags = ac.check(alert, events, {}, NAMES).flags
    assert [f.code for f in flags] == ["country_label"] and "KBSX" in flags[0].source
    assert not ac.check({**alert, "rule_name": "Geopolitical Cascade (Strait Of Hormuz)"}, events, {}, NAMES).flags
    assert not ac.check({**alert, "supporting_event_ids": []}, events, {}, NAMES).flags


# ── fault C: peers over the wrong span ─────────────────────────────────────────────────────────────────────────────────────────────────

DAYS = [date(2026, 12, d) for d in (23, 24, 28, 29, 30, 31)]
PEERS = {"SCCO": (-0.012, 0.053), "TECK": (-0.02, 0.042), "NEM": (0.005, 0.031), "AA": (-0.008, 0.025)}       # (over five sessions, today)


def _bars():
    out = {"SPY": {d: (100.0, 100.0, 100.0) for d in DAYS}}
    for t, (five, today) in {**PEERS, "FCX": (0.1035, 0.02)}.items():
        before, last = 100 * (1 + five) / (1 + today), 100 * (1 + five)
        out[t] = {d: (before, before, before) for d in DAYS[1:-1]} | {DAYS[0]: (100.0, 100.0, 100.0), DAYS[-1]: (last * 0.998, last * 1.002, last)}
    return out


def _divergence(span, ret=0.1035):
    d = dv.PeerDivergence("FCX", "industry", ret, -0.0037, 0.1, 3.1, False, tuple(PEERS), horizon="5d", breadth=0.75, beta=1.0)
    brief = intel_brief.build(d, None, None, [(t, r[span]) for t, r in PEERS.items()])
    return {"correlation_id": "c2", "rule_id": "DIVERGENCE_UNEXPLAINED", "rule_name": "D", "detected_at": "2026-12-31T16:05:00+00:00", "trigger_event_id": "x",
            "primary_entity_id": "FCX", "entity_ids": ["FCX"], "summary_headline": d.headline(), "description": d.description(),
            "metrics_summary": {"return": ret, "horizon": "5d", "brief": brief}}


def test_todays_peer_moves_in_a_five_session_alert():
    flags = ac.check(_divergence(1), {}, _bars(), {}).flags
    assert [f.code for f in flags] == ["peer_moves"] and flags[0].kind == ac.SIDE
    assert "SCCO +5.3%" in flags[0].says and "SCCO -1.2%" in flags[0].source
    assert not ac.check(_divergence(0), {}, _bars(), {}).flags
    assert set(PEERS) | {"FCX"} <= set(ac.tickers_of(_divergence(1), {}))


def test_the_stocks_own_move_is_held_to_the_days_range():
    assert {f.kind for f in ac.check(_divergence(0, ret=-0.1035), {}, _bars(), {}).flags} == {ac.SIDE}
    assert {f.kind for f in ac.check(_divergence(0, ret=0.25), {}, _bars(), {}).flags} == {ac.SIZE}


def test_a_hole_in_the_price_history_settles_nothing():
    bars = _bars()
    del bars["FCX"][DAYS[0]], bars["SCCO"][DAYS[0]], bars["TECK"][DAYS[-1]]
    assert ac.check(_divergence(1), {}, bars, {}).compared == {}


# ── other lines ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_options_and_earnings_lines():
    def option(line, tags=("buyer_initiated",)):
        return _codes(_row(line, "options_flow", tags=list(tags), financial_data={"ticker": "TSLA", "option_type": "CALL", "premium_usd": 508_200}))
    assert option("TSLA: A buyer paid $508k for calls (a bet it rises)") == set()
    assert option("TSLA: A buyer paid $508k for puts (a bet it falls)") == {"option_side"}
    assert option("TSLA: Someone traded $508k of calls (buyer or seller not known)", ()) == set()
    miss = {"eps_actual": 1.0, "eps_estimate": 1.2}
    assert _codes(_row("Earnings beat | MU | EPS: 1.0 vs Est 1.2 (x)", "earnings_surprise", financial_data=miss)) == {"earnings_side"}
    assert _codes(_row("Earnings upcoming | MU | Date: 2026-12-20 (x) | Est EPS: 1", "earnings_report", financial_data={})) == {"report_over"}


def test_only_lines_the_alert_shows_are_compared_and_a_missing_event_is_counted():
    event = _move("🔴 TLT fell 0.73% in 1 minute on $0.0M of trading", 79.20, 78.62, 39_310)
    hidden = {**_alert(event), "supporting_headlines": [], "description": "Rule 'X'. 1 price move."}
    assert ac.check(hidden, {"e1": event}, {}, {}).compared == {}
    gone = ac.check(_alert(event), {}, {}, {})
    assert gone.missing == 1 and not gone.flags and ac.summary([gone])["settled"] == 0


# ── lines the check can't read ──────────────────────────────────────────────────────────────────────────────────────────────────────────

def _left(event, **alert):
    return [(kind, known) for kind, known, _ in ac.check(_alert(event, **alert), {"e1": event}, {}, NAMES).unread]


def _trade(line, source="polymarket", **data):
    return _row(line, "prediction_market_trade", source=source, prediction_market_data={"outcome": "No", "price_usd": 0.85, "notional_usd": 3_440, **data})


def test_the_joined_bet_lines_are_read_and_compared():
    """The wording of BIG_BETS_JOINED: the order's own money and odds come first, the day's total after them is not stored on the event."""
    line = '🐋 Big bet on NO for "Will it pay $56,000 at 5% by May?": $3,440 in 49 trades at 85% odds; $9,130 in 2 orders over 24 hours, odds 82% to 85% (Polymarket)'
    buy = _trade(line, taker_side="BUY")
    assert _codes(buy) == set() and _left(buy) == [] and ac.check(_alert(buy), {"e1": buy}, {}, {}).compared[ac.SIDE] == 2
    assert _codes(_trade(line, taker_side="SELL")) == {"bet_sale"}
    assert _codes(_trade(line, taker_side="BUY", price_usd=0.60)) == {"bet_odds"}
    assert _codes(_trade(line, taker_side="BUY", notional_usd=9_130)) == {"amount"}
    assert _codes(_trade(line.replace("bet on", "sale of"), taker_side="SELL")) == set()
    assert _codes(_trade(line.replace("bet on", "trade in"))) == set() == set(_left(_trade(line.replace("bet on", "trade in"))))
    kalshi = '🐋 Large new volume on "Oil above $90?": $6,000; $21,000 over 24 hours, odds steady at 40% (Kalshi)'
    assert _codes(_trade(kalshi, "kalshi", notional_usd=6_000)) == set() and _codes(_trade(kalshi, "kalshi", notional_usd=21_000)) == {"amount"}
    assert _left(_trade(kalshi, "kalshi")) == []


def test_a_reworded_line_is_counted_and_not_passed_over():
    assert _left(_trade('🐋 $3,440 went to NO in "Q?" (Polymarket)')) == [("prediction_market_trade", True)]
    assert _left(_move("TLT down 0.73% within 1 minute, $2.1M traded", 79.20, 78.62, 2_100_000)) == [("market_anomaly", True)]
    assert _left(_row("TSLA calls bought for $508k", "options_flow", financial_data={"premium_usd": 508_200})) == [("options_flow", True)]
    assert _left(_row("Block of TSLA worth $0.3M", "equity_block", financial_data={"notional_usd": 300_000})) == [("equity_block", True)]


def test_a_line_with_no_comparison_is_named_apart_from_a_reworded_one():
    assert _left(_trade("🎯 Odds of No jumped 4.0 points to 85%")) == [("odds moved", False)]
    assert _left(_row("Security alert: CVE-1", "security_alert")) == [("security_alert", False)]
    assert _left(_row("A headline", "headline")) == []
    hidden = _row("A headline", "headline")
    assert _left(hidden, supporting_headlines=[], description="x") == [("alert without its events' headlines", False)]


def test_the_lines_the_enrichers_write_today_are_all_read(monkeypatch):
    for kind in ("CALL", "PUT"):
        for side in ("buy", "sell", None):
            assert _left(_row(tradfi._options_headline("TSLA", kind, 508_200, side), "options_flow", financial_data={})) == []
    assert _left(_row(tradfi._equity_headline("Block Trade", "TSLA", 320_000, 0.5, None), "equity_block", financial_data={})) == []
    for score in (0.3, 0.6, 0.9):
        for on in (False, True):
            assert _left(_bet(monkeypatch, on, score=score)) == []


def test_the_day_counts_each_alert_once_a_kind_with_one_example():
    event = _trade('🐋 $3,440 went to NO in "Q?" (Polymarket)')
    done = ac.summary([ac.check(_alert(event), {"e1": event}, {}, {})] * 3)
    assert done["reworded"] == 3 and [(u["kind"], u["reworded"], u["lines"], u["alerts"]) for u in done["unread"]] == [("prediction_market_trade", True, 3, 3)]
    assert done["unread"][0]["example"].startswith("🐋 $3,440")


# ── titles that say what moved, when and where ──────────────────────────────────────────────────────────────────────────────────────────

STORY = "CNN reports talks on the strait have stalled"


def _titled(title, rule_id, events, trigger="s"):
    alert = {**_alert(events[0]), "rule_id": rule_id, "rule_name": "Headline Market Impact Convergence", "trigger_event_id": trigger, "summary_headline": title,
             "supporting_event_ids": [e["event_id"] for e in events if e["event_id"] != trigger], "supporting_headlines": [], "description": title}
    return ac.check(alert, {e["event_id"]: e for e in events}, {}, NAMES)


def _at(event, name, hours):
    return {**event, "event_id": name, "occurred_at": (AT - timedelta(hours=hours)).isoformat()}


def _news_case(title, rule_id="rule_news_financial_impact", bar_hours=(22, 15), story_hours=0):
    bars = [_move("🔴 DHT fell 2.14% in 15 minutes on $2.1M of trading", 10.0, 9.786, 2_100_000, "DHT"),
            _move("🟢 FRO rose 1.26% in 15 minutes on $2.1M of trading", 20.0, 20.252, 2_100_000, "FRO")]
    found = _titled(title, rule_id, [_at(_row(STORY, primary_entity_id="CNN", primary_entity_type="media_source", primary_entity_name="CNN"), "s", story_hours),
                                     *(_at(b, b["headline"][2:5], h) for b, h in zip(bars, bar_hours))])
    assert not [u for u in found.unread if u[1]]
    return {f.code for f in found.flags}, found.compared


def test_a_headline_title_is_held_to_the_bars_and_the_times():
    title = f"DHT fell 2.1% in 15 minutes and FRO rose 1.3% in 15 minutes, 15 to 22 hours before this story: {STORY}"
    flags, compared = _news_case(title)
    assert flags == set() and compared[ac.SIDE] == 2 and compared[ac.SIZE] == 2 and compared[ac.DATE] >= 2
    assert _news_case(title.replace("DHT fell", "DHT rose"))[0] == {"title_move"}
    assert _news_case(title.replace("1.3%", "3.1%"))[0] == {"title_move"}
    assert _news_case(title.replace("before", "after"))[0] == {"title_order"}
    assert _news_case(title.replace("15 to 22", "1 to 2"))[0] == {"title_gap"}


def test_a_move_after_its_headline_and_the_index_beside_it():
    title = f"DHT fell 2.1% in 15 minutes, 40 minutes after this story, S&P 500 -0.3%: {STORY}"
    assert _news_case(title, "rule_news_then_move", (0, 0), 40 / 60)[0] == set()
    assert _news_case(title, "rule_news_then_move", (2, 2), 40 / 60)[0] == {"title_order", "title_gap"}


def _ship(name="GOYA", number="352978150", kind="vessel_dark", **more):
    return _row(f"Tanker '{name}' went dark in Taiwan Strait after 24.5h of AIS silence", kind, **{
        "primary_entity_id": number, "primary_entity_name": name, "primary_entity_flags": ["sanctioned_kw:goya"], "region": "Taiwan Strait",
        "latitude": 24.0, "longitude": 119.0, "vessel_data": {"mmsi": number, "gap_hours": 24.5, "speed_knots": 0.2}, **more})


def _ships(title, rule_id="rule_maritime_chokepoint_evasion", trigger=None):
    near = _ship("MIN YU", "412000001", latitude=24.5, primary_entity_flags=[])
    found = _titled(title, rule_id, [_at(trigger or _ship(), "s", 0), _at(near, "n", 1)])
    assert not [u for u in found.unread if u[1]]
    return {f.code for f in found.flags}


def test_a_ship_title_is_held_to_the_stored_ship():
    title = ("Taiwan Strait: Tanker 'GOYA' (flag PA, its name is on a sanctions list) silent for 24 hours, last seen stopped. "
             "Alongside it: 1 vessel gone dark, 30 nautical miles away")
    assert _ships(title) == set()
    for old, wrong, code in (("GOYA", "NISSOS", "title_ship"), ("flag PA", "flag LR", "title_ship"), (", its name is on a sanctions list", "", "title_ship"),
                             ("Taiwan Strait:", "Persian Gulf:", "title_waters"), ("24 hours", "48 hours", "title_hours"),
                             ("last seen stopped", "last seen sailing at 9.0 knots", "title_speed"), ("30 nautical", "300 nautical", "title_distance")):
        assert _ships(title.replace(old, wrong)) == {code}, wrong
    pair = {**_ship("DETROIT", "215835000", "vessel_sts", primary_entity_flags=[]), "headline": "Possible STS: DETROIT alongside MMSI 352978150 for 7.13h at 0.022 nm"}
    beside = "Taiwan Strait: Ship 'DETROIT' (flag MT) beside ship 352978150 (flag PA) for 7 hours, a possible transfer"
    assert _ships(beside, trigger=pair) == set()
    assert _ships(beside.replace("352978150", "352978151"), trigger=pair) == {"title_partner"}


def test_the_line_for_a_stretch_of_water_counts_at_least_what_it_cites():
    title = "Taiwan Strait: 3 ships went silent in the last 24 hours, normal is 4. Worth a look: Tanker GOYA (PA, sanctions list), Ship X (LR)"
    assert _ships(title) == set()
    assert _ships(title.replace("3 ships", "0 ships")) == {"title_count"}
    assert _ships(title.replace("(PA, sanctions list)", "(PA)")) == {"title_ship"}


def test_a_title_of_these_rules_that_fits_no_form_is_counted_as_reworded():
    assert ("alert title", True) in [u[:2] for u in _titled("Ships are quiet near Taiwan", "rule_maritime_chokepoint_evasion", [_at(_ship(), "s", 0)]).unread]
    usual = "Headline Market Impact Convergence: GOYA [matched: maritime]"
    assert _titled(usual, "rule_maritime_chokepoint_evasion", [_at(_ship(), "s", 0)]).unread == [("alert without its events' headlines", False, usual)]


def test_the_lines_of_joined_blocks_and_option_legs_are_read():
    """The wording of STOCK_TRADE_WORDS, BLOCKS_JOINED and SPREAD_LEGS_NAMED: the trade's own amount comes first."""
    line = ("🐋 Large block trade | TSLA $50.38M | at the official closing price | 3 block trades minutes apart: $60.0M together, 0.3% of a normal day's trading | "
            "12 block trades ($210.0M) and 5 option trades ($3.4M) so far that day | Anomaly: 0.91")
    for money, codes in ((50_380_000, set()), (60_000_000, {"amount"})):
        block = _row(line, "equity_block", financial_data={"ticker": "TSLA", "notional_usd": money})
        assert _codes(block) == codes and _left(block) == []
    for line, tags in (("TSLA: A buyer paid $508k for calls, one part of a larger order", ["buyer_initiated"]),
                       ("TSLA: Someone traded $508k of calls, likely one part of a larger order (buyer or seller not known)", [])):
        leg = _row(line, "options_flow", tags=tags, financial_data={"ticker": "TSLA", "option_type": "CALL", "premium_usd": 508_200})
        assert _codes(leg) == set() and _left(leg) == []


# ── the job ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_a_day_is_due_once_its_prices_are_in():
    early, late = datetime(2027, 1, 5, 10, tzinfo=timezone.utc), datetime(2027, 1, 5, 11, tzinfo=timezone.utc)
    assert job.day_due([], early) == date(2027, 1, 3) and job.day_due([], late) == date(2027, 1, 4)
    assert job.day_due([date(2027, 1, 4)], late) == date(2027, 1, 3)
    assert job.day_due([date(2027, 1, d) for d in (2, 3, 4)], late) is None


class _Db:
    def __init__(self, alert, event, fail=False):
        self.alert, self.event, self.fail, self.spans, self.written = alert, event, fail, [], None

    async def query(self, sql, *args):
        if self.fail and sql == job._PICK_SQL:
            raise RuntimeError("down")
        if sql == job._EVENT_SQL:
            self.spans.append(args[2] - args[1])
            return [self.event] if len(self.spans) == 2 else []
        return {job._PICK_SQL: [{"correlation_id": "c1", "total": 900}], job._ALERT_SQL: [self.alert]}.get(sql, [])

    async def execute_together(self, writes):
        self.written = writes


def test_the_job_reads_events_a_day_at_a_time_and_stores_the_flag_with_the_day(monkeypatch):
    monkeypatch.setattr(job, "PAUSE_SEC", 0)
    event = _move("🔴 TLT fell 0.73% in 1 minute on $0.0M of trading", 79.20, 78.62, 39_310)
    db = _Db(_alert(event), event)
    assert asyncio.run(job.AlertCheckJob(db).step(datetime(2027, 1, 1, 12, tzinfo=timezone.utc))) == date(2026, 12, 31)
    assert len(db.spans) == 2 and max(db.spans) <= timedelta(hours=30)
    flags, day = db.written[1][1], db.written[2][1][0]
    assert flags[0][6:8] == (ac.SIZE, "tiny_trading") and day[1:5] == (900, 1, 1, 1)


def test_a_day_that_keeps_failing_is_left_after_three_tries():
    made = job.AlertCheckJob(_Db({}, {}, fail=True))
    for _ in range(3):
        with pytest.raises(RuntimeError):
            asyncio.run(made.step(datetime(2027, 1, 1, 12, tzinfo=timezone.utc)))
    assert job.day_due([d for d, n in made.failed.items() if n >= job.ATTEMPTS], datetime(2027, 1, 1, 12, tzinfo=timezone.utc)) == date(2026, 12, 30)


def test_nothing_but_the_operations_page_reads_the_result():
    """It may not reach a prompt, a score, a grade or the trader."""
    readers = {p.relative_to(ROOT).as_posix() for d in ("services", "shared") for p in (ROOT / d).rglob("*.py")
               if re.search(r"alert_check(?:_flags|_daily|_job)?\b", p.read_text(encoding="utf-8"))}
    assert readers == {"services/agents/alert_check_job.py", "services/agents/factor_engine.py", "services/api_gateway/routes/radar.py",
                       "shared/db/migrate.py", "shared/utils/alert_check.py", "shared/utils/ordinary_names.py"}
