"""Owner's brief and follow-ups, 29 Nov 2026: 6 December overnight protection, the wider divergence scan, the trader waiting for the post-open
scan, dead cyber code removed and refused by the graph, prose words that are not tickers, map-region ties, and broker errors that are not "none"."""
import asyncio
import inspect
import pathlib
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import numpy as np
import pytest

from services.agents import auto_trader as tr
from services.agents import divergence_watch as dw
from shared.broker.alpaca import AlpacaBroker
from shared.utils import off_hours as oh
from shared.utils import universe_snapshot as us
from shared.utils.asset_universe import compact
from shared.utils.edge_proposals import is_cyber_artefact, refusal_reason
from shared.utils.equities import TICKER_SHAPED_STOPWORDS
from shared.utils.market_session import Session

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _utc(day, hour, minute=0):
    return datetime(2026, 12, day, hour, minute, tzinfo=timezone.utc)


# ── 6 December: overnight prints ──

def test_a_daily_bar_dated_tomorrow_is_never_final_during_the_overnight_session():
    import importlib.util
    spec = importlib.util.spec_from_file_location("backfill", ROOT / "services/collector-tradfi/historical_backfill.py")
    hb = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hb)
    at_0030_new_york = _utc(8, 5, 30)                     # 00:30 on Tuesday 8 December, inside the overnight session
    assert not hb.is_final(date(2026, 12, 8), at_0030_new_york) and hb.is_final(date(2026, 12, 7), at_0030_new_york)
    at_2130_new_york = _utc(8, 2, 30)                     # 21:30 on Monday 7 December: the SIPs have rolled to the 8th
    assert not hb.is_final(date(2026, 12, 8), at_2130_new_york)


def test_the_daily_rollup_of_minute_bars_counts_regular_hours_only():
    sql = (ROOT / "shared/db/migrate.py").read_text(encoding="utf-8")
    latest = sql[sql.rindex("CREATE MATERIALIZED VIEW tradfi_bars_1d WITH"):][:700]
    assert "BETWEEN '09:30' AND '16:00'" in latest and "America/New_York" in latest


def test_nothing_sends_an_extended_hours_order():
    for path in (ROOT / "shared/broker/alpaca.py", ROOT / "services/agents/auto_trader.py"):
        assert "extended_hours" not in path.read_text(encoding="utf-8")
    assert '"time_in_force": "day"' in inspect.getsource(AlpacaBroker.submit_order)


def test_overnight_flags_are_kept_with_the_asset_list_and_its_dated_copy():
    rows = compact([{"symbol": "AAA", "name": "A Inc. Common Stock", "shortable": True, "easy_to_borrow": True, "exchange": "NYSE",
                     "attributes": ["overnight_tradable", "fractional_eh_enabled", "overnight_halted"]}])
    assert rows["AAA"][5] == ["overnight_halted", "overnight_tradable"]
    stored, _ = us.build_snapshot({f"S{i}": rows["AAA"] for i in range(us.MIN_SYMBOLS)}, {})
    assert stored["S0"][5] == ["overnight_halted", "overnight_tradable"] and len(stored["S0"]) == len(us.FIELDS)
    old, _ = us.build_snapshot({f"S{i}": rows["AAA"][:5] for i in range(us.MIN_SYMBOLS)}, {})
    assert old["S0"][5] is None                            # a list cached before the flags reads as unknown, not as none set


# ── the wider scan ──

def test_each_session_window_is_new_york_time_in_winter_and_summer():
    assert oh.window(date(2026, 12, 7), Session.PRE_MARKET) == (_utc(7, 9), _utc(7, 14, 30))
    assert oh.window(date(2026, 7, 6), Session.AFTER_HOURS) == (datetime(2026, 7, 6, 20, tzinfo=timezone.utc), datetime(2026, 7, 7, 0, tzinfo=timezone.utc))


def test_a_missing_print_or_base_gives_no_move():
    got = oh.moves(["A", "B", "C"], {"A": 11.0, "C": 5.0}, np.array([10.0, 10.0, np.nan]))
    assert got[0] == pytest.approx(0.1) and np.isnan(got[1]) and np.isnan(got[2])


@pytest.mark.parametrize("when,runs", [(_utc(7, 10), True), (_utc(7, 15), True), (_utc(7, 22), True), (_utc(7, 6), False),
                                       (_utc(8, 2), False), (_utc(5, 15), False)])
def test_the_scan_runs_from_the_pre_market_to_the_end_of_after_hours_on_trading_days(when, runs):
    assert dw.in_scan_window(when) is runs


class _Db:
    def __init__(self, liquid=1600):
        self.liquid = [f"L{i}" for i in range(liquid)]
        self.asked = []

    async def query(self, sql, *args):
        self.asked.append((sql, args))
        if sql == dw._LIQUID_SQL:
            return [{"ticker": t} for t in self.liquid[:args[0]]]
        if sql == dw._HISTORY_SQL:
            return [{"ticker": t, "day": date(2026, 10, 1) + timedelta(days=i), "close": 10.0} for t in args[0][:3] for i in range(50)]
        if sql == dw._SIC_SQL:
            return [{"ticker": t, "sic": 1000 + int(t[1:]) % 5} for t in self.liquid]
        return []


def test_more_names_are_watched_without_changing_anyone_elses_yardstick():
    watch = dw.DivergenceWatch(_Db(), None)
    asyncio.run(watch._build(date(2026, 12, 7)))
    assert len(watch._tickers) == dw.WATCHED == 1500 and dw.UNIVERSE == 1000
    core = set(watch.db.liquid[:dw.UNIVERSE])
    assert all(set(members) <= core for refs in watch._refs.values() for members in refs.values())
    assert "L1499" in watch._refs and watch._refs["L1499"]


class _Raw:
    def __init__(self):
        self.data, self.hashes = {}, {}

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None, nx=False):
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True

    async def hgetall(self, key):
        return self.hashes.get(key, {})

    async def hset(self, key, mapping=None):
        self.hashes[key] = dict(mapping)

    async def expire(self, *a):
        return None


def test_an_early_flag_is_stored_but_never_published_and_moves_no_situation(monkeypatch):
    from shared.utils import divergence as dv

    saved, sent = [], []

    class Store:
        def __init__(self, *a):
            pass

        async def save_correlation(self, cluster):
            saved.append(cluster)
            return True                                                 # the store now says whether the row exists

    class Producer:
        async def send(self, *a, **k):
            sent.append(a)

    async def must_not(*a, **k):
        raise AssertionError("a flag neither advances a situation nor annotates a regime")

    monkeypatch.setattr(dw, "EventStore", Store)
    watch = dw.DivergenceWatch(None, _Raw())
    watch._producer = Producer()
    monkeypatch.setattr(watch, "_situation", must_not)
    monkeypatch.setattr(dw.regime_annotation, "annotate", must_not)
    d = dv.Divergence(ticker="AAA", reference="industry", ret=-0.08, ref_ret=0.02, gap=-0.10, z=-6.0, news=True, members=("B", "C", "D"))
    assert asyncio.run(watch._publish(d, _utc(7, 11), None, {}, Session.PRE_MARKET)) is True
    assert asyncio.run(watch._publish(d, _utc(7, 12), None, {}, Session.PRE_MARKET)) is False          # once a session
    cluster = saved[0]
    assert len(saved) == 1 and sent == [] and cluster.rule_id == dw.OFF_HOURS_RULE_ID and cluster.alert_tier.value.upper().endswith("ALERT")
    assert cluster.metrics_summary["flag_only"] is True and "off_hours" in cluster.tags and "changes no position" in cluster.description


def test_no_veto_or_alert_weight_query_reads_an_early_flag():
    for module in ("auto_trader", "shadow_ledger", "interaction_shadow"):
        src = (ROOT / f"services/agents/{module}.py").read_text(encoding="utf-8")
        assert "rule_id IN ('DIVERGENCE_NEWS', 'DIVERGENCE_UNEXPLAINED')" in src
    assert "rule_id IS DISTINCT FROM 'DIVERGENCE_OFF_HOURS'" in tr._RECENT_ALERTS_SQL


# ── the post-open scan and the trader ──

def test_the_watch_times_one_scan_for_the_open():
    new_york_0929 = _utc(7, 14, 29)
    assert dw.seconds_until_next_scan(new_york_0929) == pytest.approx(361, abs=2)
    assert dw.seconds_until_next_scan(_utc(7, 15, 30)) == dw.SCAN_SEC and dw.seconds_until_next_scan(_utc(7, 14, 0)) == dw.SCAN_SEC


@pytest.mark.parametrize("hour,minute,summary,marked", [
    (14, 35, {"priced": 900, "fired": 1, "regular": 1}, True), (14, 31, {"priced": 900, "regular": 1}, False),
    (14, 35, {"priced": 0, "regular": 1}, False), (21, 5, {"priced": 900, "flag_only": 1}, False)])
def test_only_a_priced_regular_scan_after_0935_counts_as_the_open_scan(hour, minute, summary, marked):
    raw = _Raw()
    asyncio.run(dw.DivergenceWatch(None, raw)._mark_open_scan(_utc(7, hour, minute), summary))
    assert bool(raw.data) is marked


@pytest.mark.parametrize("clock,on_record,waits", [((9, 41), False, True), ((9, 41), True, False), ((9, 56), False, False)])
def test_the_trader_waits_for_the_open_scan_only_until_0955(clock, on_record, waits, monkeypatch):
    from shared.utils.signal_store import DIVERGENCE_OPEN_SCAN_KEY

    raw = _Raw()
    if on_record:
        raw.data[DIVERGENCE_OPEN_SCAN_KEY.format(day="2026-12-07")] = "{}"
    trader = tr.AutoTrader(object(), raw, broker=SimpleNamespace(paper=True))
    now = datetime(2026, 12, 7, *clock, tzinfo=tr.NY)
    assert asyncio.run(trader._waiting_for_open_scan(now)) is waits
    monkeypatch.setenv("B1_VETO_SCALE", "1")
    assert asyncio.run(trader._waiting_for_open_scan(now)) is False


# ── broker errors ──

class _Resp:
    def __init__(self, status):
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


@pytest.mark.parametrize("status,raises", [(404, False), (500, True), (429, True)])
def test_only_not_found_means_no_such_order(monkeypatch, status, raises):
    class Http(_Resp):
        def __init__(self, **kw):
            super().__init__(status)

        def get(self, *a, **k):
            return _Resp(status)

    monkeypatch.setattr("shared.broker.alpaca.aiohttp.ClientSession", Http)
    broker = AlpacaBroker("k", "s")
    for call in (broker.get_order_status("o"), broker.get_order_by_client_id("c")):
        if raises:
            with pytest.raises(RuntimeError):
                asyncio.run(call)
        else:
            assert asyncio.run(call) is None


def test_an_unreachable_venue_counts_no_miss_against_an_order():
    class Db:
        writes = []

        async def query(self, sql, *args):
            if sql == tr._UNCHECKED_FILLS_SQL:
                return [{"id": 1, "order_id": "o1", "qty": 5}]
            if sql == tr._UNKNOWN_ORDERS_SQL:
                return [{"id": 2, "client_order_id": "c2"}]
            return []

        async def execute(self, sql, *args):
            self.writes.append(sql)

    class Down:
        paper = True

        async def get_order_status(self, oid):
            raise RuntimeError("HTTP 500")

        get_order_by_client_id = get_order_status

    db = Db()
    trader = tr.AutoTrader(db, None, broker=Down())
    assert asyncio.run(trader.record_fills(datetime(2026, 12, 7, 17, 0, tzinfo=tr.NY))) == 0 and db.writes == []
    assert asyncio.run(trader._await_fill("o1")) is False


# ── cyber, tickers, regions ──

@pytest.mark.parametrize("text", ["CVE-2026-72529", "BGP hijack: 102.205.252.0/22 via AS32952 (NOVEL AS-PATH)", "BGP hijack via AS213951",
                                  "Cyber Aviation Chokepoint Disruption", "Rule 'Cyber Aviation Chokepoint Disruption'",
                                  "Cyber Aviation Chokepoint Disruption Rule"])
def test_cyber_artefacts_are_refused_at_either_end_or_as_the_description(text):
    assert is_cyber_artefact(text)
    assert refusal_reason("AFFILIATED_WITH", text, "AAPL") == refusal_reason("AFFILIATED_WITH", "AAPL", text) == "cyber_domain_withdrawn"
    assert refusal_reason("HAS_EXPOSURE_IN", "AAA", "BBB", text) == "cyber_domain_withdrawn"


@pytest.mark.parametrize("text", ["THACKER SIDDHARTH", "CYBERUSDT", "CYBER CITADEL", "TEGO CYBER, INC.", "CRWD", "Cybersecurity sector sentiment",
                                  "Shared exposure to the cybersecurity sector", "", None])
def test_real_names_that_mention_cyber_are_not_refused(text):
    assert not is_cyber_artefact(text)


def test_the_dead_cyber_scorers_and_extractor_are_gone():
    scorer = (ROOT / "services/enrichment/anomaly_scorer.py").read_text(encoding="utf-8")
    detectors = (ROOT / "shared/utils/streaming_detectors.py").read_text(encoding="utf-8")
    for name in ("score_bgp_event", "score_cyber_event", "BGPGraphFeatureExtractor", "_bgp_extractor"):
        assert name not in scorer and name not in detectors


def test_alert_words_are_not_tickers():
    assert {"CRITICAL", "URGENT", "ELEVATED", "INTELLIGENCE", "ALERT", "WARNING", "BREAKING"} <= TICKER_SHAPED_STOPWORDS


def test_a_point_on_a_region_edge_is_inside_and_equal_areas_follow_the_file():
    from shared.utils.regions import classify_region

    assert classify_region(1.4, 103.0) == "Strait of Malacca"
    assert classify_region(24.50, 119.50) == "Taiwan Strait"
    assert classify_region(19.13, 35.33) == "Sudanese Airspace"
