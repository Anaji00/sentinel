"""Large stock and option trades: wording, joining, one line a day and the strong-item level, each off unless its switch is set (1 January 2027)."""
import asyncio
import importlib.util
import json
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from services.alert_manager import main as am
from services.alert_manager.formatters.telegram import format_correlation
from services.alert_manager.formatters.webhook import format_generic
from services.correlation import stock_strength
from services.enrichment.enrichers import tradfi
from shared.models import AlertTier, CorrelationCluster
from shared.utils import alert_wording, stock_trades as st, switches

NAMES = (switches.STOCK_TRADE_WORDS, switches.BLOCKS_JOINED, switches.STOCK_ONE_LINE_A_DAY, switches.SPREAD_LEGS_NAMED, switches.STOCK_ALERTS_NEED_STRONG)
AT = datetime(2026, 12, 30, 15, 0, tzinfo=timezone.utc)                  # 10:00 in New York
EVENING = datetime(2026, 12, 30, 21, 3, 58, tzinfo=timezone.utc)
DARK = "Dark Pool & Options Flow Accumulation"


@pytest.fixture(autouse=True)
def all_off(monkeypatch):
    for name in NAMES:
        monkeypatch.delenv(name, raising=False)


class Raw:
    """The few Redis calls used here, kept in memory."""

    def __init__(self):
        self.kv, self.hashes = {}, {}

    def pipeline(self, *_a, **_k):
        return Pipe(self)

    def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value

    async def hgetall(self, key):
        return {k.encode(): v.encode() for k, v in self.hashes.get(key, {}).items()}

    async def get(self, key):
        return self.kv.get(key)

    async def set(self, key, value, **_k):
        self.kv[key] = value
        return True

    async def exists(self, key):
        return key in self.kv


class Pipe:
    def __init__(self, raw):
        self.raw = raw

    def __getattr__(self, name):
        return self.raw.hset if name == "hset" else (lambda *a, **k: None)

    async def execute(self):
        return [0, 0]


def _enricher(raw=None, adv=20e9):
    e = tradfi.TradFiEnricher.__new__(tradfi.TradFiEnricher)
    e.redis_client, e.db, e._adv_cache = SimpleNamespace(raw=raw or Raw()), None, {}

    async def scores(_domain, trades):
        return [{"score": 0.6} for _ in trades]
    e.scorer = SimpleNamespace(score_financial_trade_batch=scores, check_watchlist=AsyncMock(return_value=False), track_frequency=AsyncMock(return_value=0.0),
                               get_hawkes_intensity=lambda _d: 0.0, record_hawkes_event=lambda _d: None)
    e.graph = SimpleNamespace(producer=SimpleNamespace(send=AsyncMock()), upsert_equity=AsyncMock())
    e._fetch_earnings_calendar, e._sync_geo_watchlist, e._update_volume_baseline = AsyncMock(return_value={}), AsyncMock(), AsyncMock()
    e._adv_usd, e._underlying_spot = AsyncMock(return_value=adv), AsyncMock(return_value=None)
    return e


def _block(n, usd, at, side="DownTick", ticker="TSLA", **more):
    return SimpleNamespace(event_id=f"00000000-0000-0000-0000-{n:012d}", trace_id="t", occurred_at=at, source="alpaca_extended_hours",
                           raw_payload={"ticker": ticker, "price": 100.0, "size_shares": usd / 100.0, "notional_usd": usd, "tick_direction": side, **more})


def _blocks(raws, enricher=None):
    return asyncio.run((enricher or _enricher())._enrich_equity_trade_batch(raws))


def _option(n, usd, at, enricher=None, **more):
    payload = {"ticker": "TSLA", "option_symbol": "", "price": 5.0, "volume": usd / 500.0, "premium_usd": usd, "option_type": "CALL", "strike": 400, "expiry": "2027-01-15",
               "aggressor": "buy", **more}
    raw = SimpleNamespace(event_id=f"00000000-0000-0000-0001-{n:012d}", trace_id="t", occurred_at=at, source="alpaca_options", raw_payload=payload)
    return asyncio.run((enricher or _enricher())._enrich_options_flow(raw, payload))


# ── words on the trades ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_with_every_switch_off_the_lines_and_tags_are_todays():
    raw = Raw()
    sale, = _blocks([_block(1, 50.38e6, EVENING, at_official_close=True)], _enricher(raw))
    assert sale.headline == f"🐋 Large block sale | TSLA $50.38M | Anomaly: {sale.anomaly_score:.2f}"
    assert sale.summary.startswith("TSLA: Large block sale of $50,380,000.00")
    assert not {st.LINE_TAG, st.NO_SIDE_TAG} & set(sale.tags) and not raw.hashes
    bought = _option(1, 508_200, AT, _enricher(raw))
    assert bought.headline == "TSLA: A buyer paid $508k for calls (a bet it rises)" and st.LINE_TAG not in bought.tags and not raw.hashes


def test_a_block_is_a_trade_and_keeps_its_score_and_side_tags(monkeypatch):
    before, = _blocks([_block(1, 50.38e6, EVENING, at_official_close=True)])
    monkeypatch.setenv(switches.STOCK_TRADE_WORDS, "1")
    after, = _blocks([_block(1, 50.38e6, EVENING, at_official_close=True)])
    assert after.headline == f"🐋 Large block trade | TSLA $50.38M | at the official closing price | Anomaly: {after.anomaly_score:.2f}"
    assert after.anomaly_score == before.anomaly_score and [t for t in after.tags if t != st.NO_SIDE_TAG] == before.tags
    assert not any(w in after.headline + after.summary for w in ("sale", "purchase"))
    bought, = _blocks([_block(2, 9e6, AT, side="UpTick")])
    assert "Large block trade | TSLA $9.00M |" in bought.headline and "closing" not in bought.headline


def test_blocks_minutes_apart_are_added_up_against_a_normal_day(monkeypatch):
    monkeypatch.setenv(switches.BLOCKS_JOINED, "1")
    raws = [_block(1, 1e6, AT), _block(2, 10e6, AT + timedelta(minutes=20)), _block(3, 20e6, AT + timedelta(minutes=24)), _block(4, 30e6, AT + timedelta(minutes=28))]
    one, _, _, last = _blocks(raws)
    assert "TSLA $1.00M | under 0.01% of a normal day's trading | Anomaly" in one.headline
    assert "TSLA $30.00M | 3 block trades minutes apart: $60.0M together, 0.3% of a normal day's trading | Anomaly" in last.headline
    unknown, = _blocks([_block(1, 1e6, AT)], _enricher(adv=None))
    assert "normal day" not in unknown.headline


def test_a_message_read_twice_counts_once_and_the_newest_line_counts_the_day(monkeypatch):
    monkeypatch.setenv(switches.STOCK_ONE_LINE_A_DAY, "1")
    e = _enricher()
    first, = _blocks([_block(1, 1e6, AT)], e)
    assert "so far that day" not in first.headline and st.LINE_TAG in first.tags
    _blocks([_block(1, 1e6, AT)], e)
    option = _option(1, 508_200, AT + timedelta(hours=1), e)
    assert option.headline == "TSLA: A buyer paid $508k for calls (a bet it rises) | 1 block trade ($1.0M) and 1 option trade ($508K) so far that day"
    again = _option(2, 508_200, AT + timedelta(hours=23), e, opening_confirmed=True)
    assert st.LINE_TAG not in again.tags and "so far" not in again.headline
    tomorrow, = _blocks([_block(5, 1e6, AT + timedelta(days=1))], e)
    assert "so far that day" not in tomorrow.headline


def test_a_failed_read_leaves_the_plain_line(monkeypatch):
    monkeypatch.setenv(switches.BLOCKS_JOINED, "1")
    e = _enricher()
    e.redis_client.raw.hgetall = AsyncMock(side_effect=ConnectionError("down"))
    made, = _blocks([_block(1, 1e6, AT)], e)
    assert made.headline.startswith("🐋 Block Trade | TSLA $1.00M | Anomaly")


@pytest.mark.parametrize("aggressor,mark,line", [
    ("buy", "exchange", "TSLA: A buyer paid $508k for calls, one part of a larger order"),
    ("sell", "matched", "TSLA: A seller collected $508k for calls, likely one part of a larger order"),
    (None, "exchange", "TSLA: Someone traded $508k of calls, one part of a larger order (buyer or seller not known)")])
def test_a_leg_of_a_larger_order_is_no_bet_but_keeps_its_side_tag_and_score(aggressor, mark, line):
    plain, leg = _option(1, 508_200, AT, aggressor=aggressor), _option(1, 508_200, AT, aggressor=aggressor, larger_order=mark)
    assert leg.headline == line and leg.tags == plain.tags and leg.anomaly_score == plain.anomaly_score


# ── the collector ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def _load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_legs_are_read_from_the_exchange_mark_or_matched_by_size_and_time():
    assert st.leg_condition("g") and st.leg_condition(["I", "n"]) and not st.leg_condition("I") and not st.leg_condition(None) and not st.leg_condition("S")
    later = AT + timedelta(seconds=1)
    assert st.matched_legs([("A", AT, 500), ("B", later, 500), ("C", later, 400), ("D", AT + timedelta(seconds=9), 500), ("E", None, 500)]) == {"A", "B"}


def test_the_official_close_marks_prints_at_it_and_is_asked_for_only_with_a_switch_on(monkeypatch):
    ep = _load("services/collector-tradfi/extended_prints.py", "extended_prints_closes")
    from shared.utils import block_prints as bp
    asked = []

    class Session:
        def get(self, url, params, **_k):
            asked.append(params)
            body = {"bars": {"TSLA": [{"t": "2026-12-29T05:00:00Z", "c": 440.0}, {"t": "2026-12-30T05:00:00Z", "c": 449.72}]}}
            return MagicMock(__aenter__=AsyncMock(return_value=SimpleNamespace(status=200, json=AsyncMock(return_value=body))), __aexit__=AsyncMock(return_value=False))
    rows = [{"t": "2026-12-30T21:03:58Z", "p": 449.72, "s": 112_000, "i": 1, "c": ["@"], "x": "D"}, {"t": "2026-12-30T21:05:00Z", "p": 450.10, "s": 9_000, "i": 2, "c": ["@"], "x": "D"}]
    monkeypatch.setattr(ep, "_fetch_window", AsyncMock(return_value=({"TSLA": rows}, "ok")))
    now = datetime(2026, 12, 30, 21, 25, tzinfo=timezone.utc)

    def run(closes):
        store = Raw()
        store.kv[bp.CURSOR_KEY] = (now - timedelta(minutes=25)).isoformat()
        store.delete = AsyncMock()
        producer = SimpleNamespace(send=AsyncMock())
        asyncio.run(ep.one_pass(Session(), {}, producer, store, ["TSLA"], lambda _t: None, {}, now, closes))
        return [c.args[1]["raw_payload"].get("at_official_close") for c in producer.send.call_args_list]
    assert run({}) == [None, None] and not asked
    monkeypatch.setenv(switches.STOCK_TRADE_WORDS, "1")
    known = {}
    assert run(known) == [True, False] and run(known) == [True, False] and len(asked) == 1
    assert asyncio.run(ep._official_closes(Session(), {}, ["TSLA"], "PRE_MARKET", now, {})) == {"TSLA": 440.0}


# ── the strong item ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────

NORMAL = st.Normal(usd=2e9, swing_pct=3.0, close=100.0)                  # 0.25% of a day is $5M


def _item(kind, usd=0.0, at=AT, n=1, **more):
    return st.Item(event_id=f"{kind}{n}{at}", kind=kind, at=at, usd=usd, **more)


@pytest.mark.parametrize("items,strong", [
    ([], False),
    ([_item(st.BLOCK, 4.9e6)], False),
    ([_item(st.BLOCK, 3e6), _item(st.BLOCK, 3e6, AT + timedelta(minutes=4))], True),
    ([_item(st.BLOCK, 3e6), _item(st.BLOCK, 3e6, AT + timedelta(minutes=6))], False),
    ([_item(st.BLOCK, 50e6, EVENING, at_close=True)], False),
    ([_item(st.BLOCK, 50e6, EVENING, at_close=False)], True),
    ([_item(st.BLOCK, 50e6, EVENING)], None),                            # nobody could say what the close was
    ([_item(st.BLOCK, 50e6, EVENING), _item(st.MOVE, move_pct=-3.1)], True),
    ([_item(st.BLOCK, 50e6, datetime(2026, 12, 30, 13, 0, tzinfo=timezone.utc), price=100.0)], False),
    ([_item(st.OPTION, 6e5, side_known=True, contract="a")], True),
    ([_item(st.OPTION, 6e5, contract="a")], False),
    ([_item(st.OPTION, 6e5, side_known=True, contract="a", larger_order=True)], False),
    ([_item(st.OPTION, 6e5, side_known=True, contract="a", size=500), _item(st.OPTION, 1e5, contract="b", size=500)], False),
    ([_item(st.MOVE, move_pct=2.9)], False)])
def test_what_counts_as_strong(items, strong):
    assert st.has_strong(items, NORMAL, {i.event_id for i in items}) is strong


def test_only_what_the_alert_cites_can_be_strong():
    small, large = _item(st.BLOCK, 3e6), _item(st.BLOCK, 3e6, AT + timedelta(minutes=4))
    bet, leg = _item(st.OPTION, 6e5, side_known=True, contract="a", size=500), _item(st.OPTION, 1e5, contract="b", size=500)
    move = _item(st.MOVE, move_pct=-3.1)
    for others in ([small, large], [bet], [move]):
        assert st.has_strong([*others, _item(st.BLOCK, 2e5, AT - timedelta(hours=5))], NORMAL, {"equity_block1" + str(AT - timedelta(hours=5))}) is False
    assert st.has_strong([small, large], NORMAL, {small.event_id}) is True                    # the rest of a cited run counts
    assert st.has_strong([bet, leg], NORMAL, {bet.event_id}) is False                         # a leg, by a trade the alert does not cite
    assert st.has_strong([_item(st.BLOCK, 50e6, EVENING), small], NORMAL, {small.event_id}) is False


def test_a_block_must_also_be_large_for_its_stock_and_no_bars_is_no_answer():
    big = _item(st.BLOCK, 50e6)
    assert st.has_strong([big], st.Normal(40e9, 3.0, 100.0), {big.event_id}) is False
    assert st.has_strong([big], None, {big.event_id}) is None
    bars = [(date(2026, 12, 1) + timedelta(days=i), 100.0 + i % 2, 1e6) for i in range(20)]
    assert st.normal_of(bars, date(2026, 12, 30)).usd == pytest.approx(100.5e6) and st.normal_of(bars[:8], date(2026, 12, 30)) is None


def _cluster(rule_id="rule_options_darkpool_surge", rule_name=DARK, who="TSLA", tier=AlertTier.ALERT, n=1, cites=("x",)):
    return CorrelationCluster(correlation_id=f"c{n}", rule_id=rule_id, rule_name=rule_name, alert_tier=tier, trigger_event_id="t", supporting_event_ids=list(cites), entity_ids=[who],
                              primary_entity_id=who, primary_entity_name=who, description=f"Rule '{rule_name}' triggered by '{who}'", tags=[], detected_at=AT,
                              summary_headline=f"{rule_name}: {who}")


class Db:
    def __init__(self, usd, fail=False):
        self.usd, self.fail = usd, fail

    async def query(self, sql, *_a):
        if self.fail:
            raise ConnectionError("down")
        if "daily_bars" in sql:
            return [{"day": date(2026, 12, 29) - timedelta(days=i), "close": 100.0 + i % 2, "volume": 2e7} for i in range(21)]
        return [{"event_id": "x", "type": "equity_block", "occurred_at": "2026-12-30T14:30:00+00:00", "tags": ["aggressor_sell"],      # ISO text, as the client returns it
                 "financial_data": json.dumps({"notional_usd": self.usd, "close_price": 101.0, "volume": 1}), "source_details": None}]


def _lowered(cluster, db):
    trigger, = _blocks([_block(7, 3e5, AT)])
    asyncio.run(stock_strength.lower_if_weak(cluster, trigger, db))
    return cluster.alert_tier


def test_a_weak_alert_is_lowered_only_with_the_switch_on_and_only_on_a_stocks_trades(monkeypatch):
    assert _lowered(_cluster(), Db(1e6)) == AlertTier.ALERT
    monkeypatch.setenv(switches.STOCK_ALERTS_NEED_STRONG, "1")
    assert _lowered(_cluster(), Db(1e6)) == AlertTier.WATCH
    assert _lowered(_cluster(rule_id="rule_x", rule_name="Market Anomaly Cluster (TSLA)"), Db(1e6)) == AlertTier.WATCH
    assert _lowered(_cluster(), Db(9e6)) == AlertTier.ALERT
    assert _lowered(_cluster(cites=()), Db(9e6)) == AlertTier.WATCH          # large, but not what this alert rests on
    assert _lowered(_cluster(), Db(1e6, fail=True)) == AlertTier.ALERT
    assert _lowered(_cluster(rule_id="rule_insider_options_convergence", rule_name="Insider"), Db(1e6)) == AlertTier.ALERT
    assert _lowered(_cluster(rule_name="Market Anomaly Cluster (BTCUSDT)", rule_id="r", who="BTCUSDT"), Db(1e6)) == AlertTier.ALERT


def test_lowering_changes_nothing_else_on_the_alert(monkeypatch):
    monkeypatch.setenv(switches.STOCK_ALERTS_NEED_STRONG, "1")
    c, same = _cluster(), _cluster()
    _lowered(c, Db(1e6))
    apart = {"alert_tier", "trace_id"}
    assert c.model_dump(exclude=apart) == same.model_dump(exclude=apart)


# ── names and delivery ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────

def test_the_dark_pool_name_goes_from_what_is_shown_and_stays_where_it_is_kept(monkeypatch):
    c = _cluster()
    assert alert_wording.shown(DARK) == DARK and "Dark Pool" in format_correlation(c)
    monkeypatch.setenv(switches.STOCK_TRADE_WORDS, "1")
    text, hook = format_correlation(c), format_generic(c)["sentinel_alert"]
    assert "Dark Pool" not in text and "Options Trades & Other Stock Activity" in text
    assert hook["rule"] == DARK and "Dark Pool" not in hook["description"] and c.rule_name == DARK


def _manager(monkeypatch):
    raw = Raw()
    m = am.AlertManager(None, None, SimpleNamespace(raw=raw))
    m._send_telegram, m._record_alert, m._record_alert_sent, m._check_rate_limit = AsyncMock(return_value=True), AsyncMock(), AsyncMock(), AsyncMock(return_value=True)
    m._records = SimpleNamespace(of=AsyncMock(return_value=None))
    monkeypatch.setattr(am, "add_reading", AsyncMock())
    monkeypatch.setattr(am, "read_locally", AsyncMock())
    return m


def test_telegram_gets_one_message_a_stock_and_day_unless_a_later_one_is_more_severe(monkeypatch):
    block = dict(rule_id="rule_financial_block_volume_spike", rule_name="Equity Block & Options Convergence")
    sent = [_cluster(), _cluster(**block, n=2), _cluster(**block, n=3, who="NVDA"), _cluster(rule_id="rule_x", rule_name="Market Anomaly Cluster (TSLA)", tier=AlertTier.ELEVATED, n=4),
            _cluster(rule_id="rule_insider", rule_name="Insider", n=5)]

    async def run(m):
        for c in sent:
            await m.handle_correlation(c)
        return m._send_telegram.await_count
    assert asyncio.run(run(_manager(monkeypatch))) == 5
    monkeypatch.setenv(switches.STOCK_ONE_LINE_A_DAY, "1")
    assert asyncio.run(run(_manager(monkeypatch))) == 4
