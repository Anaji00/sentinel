"""BIG_BETS_JOINED: trades that come together are one bet, on an outcome still open, and a market's day is one line (1 Jan 2027)."""
import asyncio
import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.enrichment.enrichers import prediction
from shared.utils import bet_orders as bo
from shared.utils import switches

T0 = datetime(2026, 12, 30, 21, 14, tzinfo=timezone.utc)
CUBA = "miguel-diaz-canel-out-as-leader-of-cuba-by-january-31-2027"
QUESTION = "Miguel Díaz-Canel out as leader of Cuba by January 31, 2027?"


def _trade(usd=200.0, price=0.82, side="BUY", asset="no-token", slug=CUBA, question=QUESTION, ends="2027-01-31T00:00:00Z", **more):
    return {"asset_id": asset, "asset_label": f"{slug} | {question} | No", "market_slug": slug, "market_question": question, "side": side, "price": price,
            "size_shares": usd / price, "notional_usd": usd, "resolution_date": ends, "outcome_names": ["Yes", "No"], "is_binary": True, **more}


def _run(trades, until=60.0):
    joiner, out = bo.OrderJoiner(), []
    for seconds, trade in trades:
        joiner.add(T0 + timedelta(seconds=seconds), trade)
    out += joiner.due(T0 + timedelta(seconds=until))
    return out


def test_pieces_become_one_order():
    (order,) = _run([(i * 3, _trade(usd=190.0, price=0.80 + i / 1000)) for i in range(30)], until=101)
    assert order.trades == 30 and order.usd == pytest.approx(5_700) and 0.80 < order.price < 0.83
    sent = order.as_payload()
    assert sent["joined_trades"] == 30 and sent["notional_usd"] == pytest.approx(5_700) and sent["side"] == "BUY"


def test_an_order_waits_for_its_trades_to_stop():
    joiner = bo.OrderJoiner()
    joiner.add(T0, _trade(usd=2_000))
    assert joiner.due(T0 + timedelta(seconds=10)) == []
    assert len(joiner.due(T0 + timedelta(seconds=11))) == 1 and joiner.due(T0 + timedelta(seconds=30)) == []


def test_a_pause_the_other_side_and_the_other_token_are_other_orders():
    assert _run([(0, _trade(usd=600)), (11, _trade(usd=600))]) == []
    assert _run([(0, _trade(usd=600)), (1, _trade(usd=600, side="SELL"))]) == []
    assert _run([(0, _trade(usd=600)), (1, _trade(usd=600, price=0.5, asset="yes-token"))]) == []


def test_a_market_that_never_pauses_still_reports():
    joiner = bo.OrderJoiner()
    for i in range(50):
        joiner.add(T0 + timedelta(seconds=5 * i), _trade(usd=100))
    assert [o.trades for o in joiner.due(T0 + timedelta(seconds=245))] == [25]


@pytest.mark.parametrize("price,big", [(0.04, False), (0.05, True), (0.95, True), (0.951, False), (0.999, False)])
def test_a_settled_outcome_is_not_a_bet(price, big):
    assert bool(_run([(0, _trade(usd=50_000, price=price))])) is big


@pytest.mark.parametrize("slug,question,ends,near", [
    ("btc-updown-5m-1798680000", "Bitcoin Up or Down - December 30, 8:20PM-8:25PM ET", "2026-12-31T01:25:00Z", True),
    ("will-bitcoin-reach-55k-in-december-2026", "Will Bitcoin reach $55,000 in December?", "2027-01-01T05:00:00Z", True),
    ("will-ethereum-dip-to-1500", "Will Ethereum dip to $1,500?", None, True),
    ("will-bitcoin-hit-100k-in-2027", "Will Bitcoin hit $100,000 in 2027?", "2027-12-31T00:00:00Z", False),
    ("us-bitcoin-reserve-by-january-31", "US strategic Bitcoin reserve by January 31?", "2027-01-31T00:00:00Z", False),
    ("will-bethlehem-steel-close", "Will Bethlehem close the plant?", "2027-01-10T00:00:00Z", False),
    (CUBA, QUESTION, "2027-01-31T00:00:00Z", False)])
def test_near_bets_on_a_coins_price(slug, question, ends, near):
    assert bo.is_near_coin_bet(slug, question, ends, T0) is near
    assert bool(_run([(0, _trade(usd=5_000, price=0.5, slug=slug, question=question, ends=ends))])) is not near


@pytest.mark.parametrize("slug,match", [
    ("cricbbl-psc-mst-2026-12-26", True), ("crint-aus-nzl-2026-12-16-draw", True), ("pdcdarts-gerwen-barry-2026-12-21", True),
    ("bkisrsl-mac3-hap5-2026-12-28", True), (CUBA, False), ("rut-up-or-down-on-december-22-2026", False),
    ("us-x-iran-effective-ceasefire-continues-through-december-31-20261130", False), ("will-nvidia-announce-bankruptcy-by-december-31-2028", False)])
def test_a_sports_match_is_never_a_big_bet(slug, match):
    assert bo.is_sports_match(slug) is match
    assert bool(_run([(0, _trade(usd=5_000, price=0.5, slug=slug, question="A vs B"))])) is not match


def test_one_trade_reported_on_both_tokens_counts_once():
    yes = _trade(usd=500.0, price=0.4, asset="yes-token")                       # 1,250 shares at 40%
    no = _trade(usd=750.0, price=0.6, asset="no-token")                         # the same 1,250 from the other side
    joiner = bo.OrderJoiner()
    for i in range(2):
        joiner.add(T0 + timedelta(seconds=i), yes)
        joiner.add(T0 + timedelta(seconds=i), no)
    (order,) = joiner.due(T0 + timedelta(seconds=30))
    assert order.usd == 1_000 and order.payload["asset_id"] == "yes-token"
    assert joiner._recent == {} and joiner._open == {}, "nothing is kept for a market that went quiet"


def test_flow_adds_up_a_day_and_lets_go_of_the_rest():
    entries = {b"a": bo.flow_entry(T0 - timedelta(hours=25), 9_000, 0.5).encode(), "b": bo.flow_entry(T0 - timedelta(hours=3), 16_000, 0.86),
               "c": bo.flow_entry(T0, 50_000, 0.89), "d": "junk"}
    flow, stale = bo.flow_of(entries, T0)
    assert flow == bo.Flow(66_000, 2, 0.86, 0.89) and sorted(stale) == ["a", "d"]
    assert bo.flow_of({}, T0) == (None, [])


# ---- enrichment

class _Raw:
    def __init__(self):
        self.kv, self.hashes = {}, {}

    async def get(self, key):
        return self.kv.get(key)

    async def set(self, key, value, ex=None):
        self.kv[key] = value

    async def sadd(self, key, *values):
        return len(values)

    async def hset(self, key, name, value):
        self.hashes.setdefault(key, {})[name] = value

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def hdel(self, key, *names):
        for n in names:
            self.hashes[key].pop(n, None)

    async def expire(self, key, seconds):
        return True


class _Scorer:
    def __init__(self, score=0.97, z_vol=4.0, z_prob=0.0):
        self.got = {"score": score, "z_score_volume": z_vol, "z_score_prob": z_prob}

    async def score_prediction_anomaly(self, **_):
        return dict(self.got)

    def record_hawkes_event(self, kind):
        return None


def _enricher(scorer=None, raw=None):
    e = prediction.PredictionEnricher(scorer or _Scorer(), SimpleNamespace(raw=raw or _Raw()), None)

    async def about(question, slug):
        return []
    e._about = about
    return e


def _enrich(e, payload, event_id="e1", at=T0, source="polymarket"):
    return asyncio.run(e.enrich(SimpleNamespace(source=source, event_id=event_id, trace_id="t", occurred_at=at, raw_payload=payload)))


@pytest.fixture
def joined(monkeypatch):
    monkeypatch.setenv(switches.BIG_BETS_JOINED, "1")


def test_switched_off_an_order_is_not_stored_and_a_trade_reads_as_before(monkeypatch):
    monkeypatch.delenv(switches.BIG_BETS_JOINED, raising=False)
    e = _enricher()
    assert _enrich(e, {**_trade(usd=5_690), "joined_trades": 30}) is None
    assert e.redis.raw.kv == {} and e.redis.raw.hashes == {}
    assert "Big bet" in _enrich(e, _trade(usd=7.0)).headline
    low = _enrich(_enricher(_Scorer(score=0.1, z_vol=0.0)), _trade(usd=7.0))
    assert low.anomaly_score == 0.1 and bo.QUIET_TAG not in low.tags, "the feed hides by this tag, so the site stays as it is"


def test_an_order_is_the_big_bet_and_its_trades_are_not(joined):
    e = _enricher()
    trade = _enrich(e, _trade(usd=5_000.0))
    assert "Big" not in trade.headline and trade.anomaly_score <= 0.15 and "whale_bet" not in trade.tags and bo.QUIET_TAG in trade.tags
    order = _enrich(e, {**_trade(usd=5_690.0), "joined_trades": 30}, "o1")
    assert order.headline == f'🐋 Big bet on NO for "{QUESTION}": $5,690 in 30 trades at 82% odds (Polymarket)'
    assert {"whale_bet", bo.FLOW_TAG} <= set(order.tags) and order.anomaly_score == 0.97 and bo.QUIET_TAG not in order.tags
    assert order.prediction_market_data.joined_trades == 30 and order.prediction_market_data.taker_side == "BUY"
    assert trade.prediction_market_data.joined_trades is None


def test_the_second_order_adds_up_the_day_and_a_repeat_does_not(joined):
    e = _enricher()
    order = {**_trade(usd=5_690.0), "joined_trades": 30}
    _enrich(e, order, "o1")
    later = _enrich(e, {**_trade(usd=3_440.0, price=0.85), "joined_trades": 49}, "o2", T0 + timedelta(hours=13))
    assert later.headline.endswith("$3,440 in 49 trades at 85% odds; $9,130 in 2 orders over 24 hours, odds 82% to 85% (Polymarket)")
    again = _enrich(e, {**_trade(usd=3_440.0, price=0.85), "joined_trades": 49}, "o2", T0 + timedelta(hours=13))
    assert again.headline == later.headline


def test_a_sale_says_so_and_has_its_own_day(joined):
    e = _enricher()
    _enrich(e, {**_trade(usd=5_690.0), "joined_trades": 30}, "o1")
    sale = _enrich(e, {**_trade(usd=2_564.0, price=0.85, side="SELL"), "joined_trades": 1}, "o2")
    assert sale.headline == f'🐋 Big sale of NO for "{QUESTION}": $2,564 at 85% odds (Polymarket)'


def test_an_order_does_not_move_the_last_price(joined):
    e = _enricher()
    _enrich(e, _trade(price=0.86))
    before = dict(e.redis.raw.kv)
    _enrich(e, {**_trade(usd=5_690.0, price=0.82), "joined_trades": 30}, "o1")
    assert {k: v for k, v in e.redis.raw.kv.items() if "last_price" in k} == {k: v for k, v in before.items() if "last_price" in k}


def test_a_single_trade_counts_for_a_real_move_in_a_well_traded_market_only(joined):
    def moved(volume, **more):
        e = _enricher(_Scorer(0.85, z_prob=3.0))
        e.redis.raw.kv[f"sentinel:prediction:last_price:{more.get('slug', CUBA)}:no-token"] = "0.60"
        return _enrich(e, _trade(usd=40.0, price=0.70, market_volume_usd=volume, **more))
    assert "probability_spike" in moved(300_000).tags and moved(300_000).anomaly_score == 0.85
    assert "odds_update" in moved(900).tags
    coin = moved(300_000, slug="bitcoin-above-52k-on-december-31-2026", question="Will the price of Bitcoin be above $52,000 on December 31?",
                 ends="2026-12-31T17:00:00Z")
    assert "odds_update" in coin.tags and coin.anomaly_score <= 0.15
    match = moved(300_000, slug="cricbbl-psc-mst-2026-12-26", question="Big Bash League: Perth Scorchers vs Melbourne Stars")
    assert "odds_update" in match.tags and match.anomaly_score <= 0.15


def test_redis_down_still_tells_the_order(joined):
    raw = _Raw()

    async def down(*_, **__):
        raise ConnectionError("down")
    raw.hset = down
    assert "$5,690 in 30 trades" in _enrich(_enricher(raw=raw), {**_trade(usd=5_690.0), "joined_trades": 30}).headline


def _kalshi(e, volume, yes, event_id, hours=0.0):
    return _enrich(e, {"ticker": "KXFEDDECISION-27JAN-H25", "title": "Will the Fed raise rates in January?", "total_volume": volume, "price": yes, "yes_bid": yes,
                       "no_bid": 1 - yes, "yes_probability": yes, "no_probability": 1 - yes}, event_id, T0 + timedelta(hours=hours), "kalshi")


def test_a_kalshi_markets_day_is_one_line(joined):
    e = _enricher()
    assert _kalshi(e, 1_000_000, 0.86, "k0") is None
    first = _kalshi(e, 1_020_000, 0.86, "k1")
    assert first.headline == '🐋 Large new volume on "Will the Fed raise rates in January?": $17,200 (Kalshi)'
    quiet = _kalshi(e, 1_021_000, 0.87, "k2", 1)
    assert "Large" not in quiet.headline and quiet.anomaly_score <= 0.15 and bo.QUIET_TAG in quiet.tags and bo.QUIET_TAG not in first.tags
    last = _kalshi(e, 1_077_000, 0.89, "k3", 20)
    assert last.headline.endswith("$49,840; $67,910 over 24 hours, odds 86% to 89% (Kalshi)") and bo.FLOW_TAG in last.tags
    settled = _kalshi(e, 1_200_000, 0.99, "k4", 21)
    assert "Large" not in settled.headline and bo.FLOW_TAG not in settled.tags


def test_kalshi_is_unchanged_with_the_switch_off(monkeypatch):
    monkeypatch.delenv(switches.BIG_BETS_JOINED, raising=False)
    e = _enricher()
    _kalshi(e, 1_000_000, 0.99, "k0")
    got = _kalshi(e, 1_020_000, 0.99, "k1")
    assert got.headline == "🐋 Large new volume on KXFEDDECISION-27JAN-H25: $19,800 (Kalshi)" and e.redis.raw.hashes == {}


def test_the_collector_sends_an_order_once(monkeypatch):
    path = Path(__file__).resolve().parents[1] / "services" / "collector-prediction" / "main.py"
    spec = importlib.util.spec_from_file_location("collector_prediction_orders", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "ORDER_CHECK_SEC", 0)
    joiner, sent = bo.OrderJoiner(), []
    old = datetime.now(timezone.utc) - timedelta(seconds=30)
    joiner.add(old, _trade(usd=700, ends="2099-01-01T00:00:00Z"))
    joiner.add(old, _trade(usd=700, ends="2099-01-01T00:00:00Z"))

    class Producer:
        async def send(self, topic, event, key=None):
            sent.append((topic, event, key))

    async def go():
        task = asyncio.create_task(mod.send_orders(Producer(), joiner))
        await asyncio.sleep(0.05)
        task.cancel()
    asyncio.run(go())
    ((topic, event, key),) = sent
    assert topic == mod.Topics.RAW_PREDICTION and key == "polymarket" and event["source"] == "polymarket"
    assert event["raw_payload"]["joined_trades"] == 2 and event["occurred_at"] in (old, old.isoformat())
    assert path.read_text(encoding="utf-8").count("orders.add(") == 1
