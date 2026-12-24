"""The scenario research pack (30 Nov 2026): what stored data says about a scenario's stocks and events, with no model call."""
from __future__ import annotations

import asyncio
import json
import math
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import numpy as np

from shared.utils import research_pack as rpk

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 30, 5, tzinfo=timezone.utc)
DAYS = [date(2026, 8, 1) + timedelta(days=i) for i in range(121)]          # the last is 29 Nov


def series(returns, start=100.0, days=DAYS, volume=1000.0):
    closes = [start]
    for r in returns:
        closes.append(closes[-1] * (1 + r))
    return [(d, c, volume) for d, c in zip(days, closes)]


def world(seed=3):
    """A market, a stock, a peer that shares the stock's own moves, and one that only shares the market's."""
    rng = np.random.default_rng(seed)
    market, own, other = rng.normal(0, 0.01, 120), rng.normal(0, 0.02, 120), rng.normal(0, 0.02, 120)
    return {"SPY": series(market), "AAA": series(market + own), "TWIN": series(market + own + rng.normal(0, 0.005, 120)),
            "LONE": series(market + other)}


def test_a_usual_range_comes_from_the_stock_s_own_recent_moves() -> None:
    moves = [0.01, -0.01] * 60
    p = rpk.price_block(series(moves), series([0.0] * 120), NOW.date())
    daily = float(np.std(moves[-60:], ddof=1))
    assert math.isclose(p["usual_daily_move"], daily, abs_tol=1e-4) and p["sessions_measured"] == 60 and not p["stale"]
    band = p["usual_range_5d"]
    assert math.isclose(band["move"], 2 * daily * math.sqrt(5), abs_tol=1e-4)
    assert band["below"] < p["last_close"] < band["above"] and p["five_day_move_unusual"] is False
    jump = rpk.price_block(series(moves[:-1] + [0.25]), series([0.0] * 120), NOW.date())
    assert jump["five_day_move_unusual"] is True


def test_too_little_history_is_not_measured_rather_than_estimated() -> None:
    short = series([0.01, -0.01] * 15, days=DAYS[-31:])
    assert rpk.price_block(short, series([0.0] * 120), NOW.date()) is None
    assert rpk.link_check(short, short, series([0.0] * 120))["verdict"] == "not measured"


def test_old_prices_are_said_to_be_old() -> None:
    p = rpk.price_block(series([0.01, -0.01] * 60), series([0.0] * 120), date(2026, 12, 20))
    assert p["stale"] is True


def test_the_peer_check_takes_the_market_out_before_calling_two_stocks_linked() -> None:
    bars = world()
    twin = rpk.link_check(bars["AAA"], bars["TWIN"], bars["SPY"])
    lone = rpk.link_check(bars["AAA"], bars["LONE"], bars["SPY"])
    assert twin["verdict"] == "move together beyond the market" and twin["beyond_market"] > 0.8
    assert lone["verdict"] == "no visible link beyond the market" and abs(lone["beyond_market"]) < 0.2
    assert lone["correlation"] > lone["beyond_market"]                     # what they shared was the market


def test_a_missing_bar_is_left_out_and_does_not_shift_the_pairing() -> None:
    bars = world()
    holed = [row for i, row in enumerate(bars["TWIN"]) if i != 90]
    got = rpk.link_check(bars["AAA"], holed, bars["SPY"])
    assert got["sessions"] == 58 and got["beyond_market"] > 0.8


def pack(**over):
    args = dict(now=NOW, provenance={"scenario_id": "s"}, tickers=["AAA", "TWIN", "LONE", "NEWCO"], exposed=[], bars=world(),
                contexts={"AAA": {"next_earnings": {"date": "2026-12-03"}}, "TWIN": {"filings_8k": {"adverse": ["4.02"]}}},
                track=[{"family": "Peer", "n": 40, "verdict": "precedes_bigger_moves", "mean_ratio": 1.3}],
                events=[{"event_id": "e1", "type": "equity_block", "headline": "Block", "region": None, "anomaly_score": 0.8, "occurred_at": "x"}])
    args.update(over)
    return rpk.build(**args)


def test_the_findings_restate_the_figures_and_say_what_is_missing() -> None:
    p = pack()
    text = " | ".join(p["findings"])
    assert "TWIN moved with AAA beyond what the market explains" in text
    assert "No visible link beyond the market between AAA and LONE" in text
    assert "AAA reports earnings on 2026-12-03" in text and "TWIN filed an 8-K in the last 5 days with an adverse item (4.02)" in text
    assert "precedes bigger moves" in text and "not their direction" in text
    assert any(line.startswith("NEWCO: price behaviour") for line in p["not_measured"])
    assert p["subject"] == "AAA" and [s["role"] for s in p["stocks"]] == ["subject", "linked", "linked", "linked"]
    json.dumps(p, allow_nan=False)                                          # storable as it stands


def test_a_scenario_with_no_stock_describes_its_events_and_the_instruments_they_point_at() -> None:
    events = [{"event_id": str(i), "type": "vessel_dark", "headline": f"h{i}", "region": "TAIWAN STRAIT", "anomaly_score": i / 10,
               "occurred_at": f"2026-11-29T0{i}:00:00+00:00"} for i in range(8)]
    p = pack(tickers=[], exposed=["TWIN"], track=[], events=events, contexts={})
    assert p["subject"] is None and p["peer_check"] == [] and [s["role"] for s in p["stocks"]] == ["exposed"]
    assert p["events"]["count"] == 8 and p["events"]["by_type"] == {"vessel_dark": 8} and len(p["events"]["strongest"]) == 6
    assert p["events"]["strongest"][0]["headline"] == "h7"
    assert any("8 vessel dark" in line for line in p["findings"])
    assert "track record: this kind of alert has not been graded" in p["not_measured"]


class _Db:
    def __init__(self, fail=()):
        self.fail, self.saved = fail, None

    async def query(self, sql, *params):
        for word in self.fail:
            if word in sql:
                raise RuntimeError("down")
        if "FROM daily_bars" in sql:
            return [{"ticker": t, "day": d, "close": c, "volume": v} for t, rows in world().items() if t in params[0] for d, c, v in rows]
        return []

    async def query_one(self, sql, *params):
        return None

    async def execute(self, sql, *params):
        self.saved = params


class _Redis:
    async def get(self, key):
        return None


def _cluster(**over):
    base = dict(correlation_id=str(uuid.uuid4()), trace_id="t-1", rule_id="QUANT_PEER_DECOUPLING", rule_name="Peer", primary_domain="financial",
                primary_entity_id=None, entity_ids=["AAA", "TWIN"], tags=["quant_peer_discovery"], trigger_event_id=str(uuid.uuid4()),
                supporting_event_ids=["not-a-uuid"])
    base.update(over)
    return SimpleNamespace(**base)


def test_a_source_that_cannot_be_read_costs_only_its_own_part() -> None:
    from services.reasoning import research_pack_builder as builder

    db = _Db(fail=("earnings_estimates",))
    scenario = SimpleNamespace(scenario_id=str(uuid.uuid4()), trace_id="t-1")
    stored = asyncio.run(builder.build_for(db, _Redis(), _cluster(), scenario, NOW))
    assert "earnings dates: could not be read" in stored["not_measured"] and stored["peer_check"][0]["ticker"] == "TWIN"
    assert stored["provenance"]["same_trace_as_correlation"] is True


def test_place_codes_in_a_shipping_cluster_are_not_read_as_stocks() -> None:
    from services.reasoning import research_pack_builder as builder

    scenario = SimpleNamespace(scenario_id=str(uuid.uuid4()), trace_id="t")
    got = asyncio.run(builder.build_for(_Db(), _Redis(), _cluster(primary_domain="geopolitical", entity_ids=["LA", "SA"],
                                                                  tags=["exposes:TWIN"]), scenario, NOW))
    assert got["subject"] is None and [s["ticker"] for s in got["stocks"]] == ["TWIN"]


def test_a_scenario_carries_its_cluster_s_stocks_and_the_pack_follows_the_send() -> None:
    generator = (ROOT / "services/reasoning/scenario_generator.py").read_text(encoding="utf-8")
    assert 'entity_ids=[str(e) for e in (getattr(cluster, "entity_ids", None) or [])]' in generator
    main = (ROOT / "services/reasoning/main.py").read_text(encoding="utf-8")
    assert main.index("Topics.SCENARIOS_GENERATED, scenario.model_dump()") < main.index("scenario_research.follow_up(")
    assert "scenario_research.claim_check_loop(db, redis_client)" in main
