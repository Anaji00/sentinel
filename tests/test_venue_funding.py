"""OKX against Kraken, the two venues that answer from the United States. Offline."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest

from shared.models.events import RawEvent
from shared.utils import venue_funding as vf
from tests.collection_fakes import Resp, Session, load

crypto = load("services/collector-crypto/main.py", "collector_crypto_venues_test")
HOUR_MS = 3_600_000


def _okx(rate: str = "0.0001", hours: int = 8, price: str = "64000") -> vf.Quote:
    return vf.okx_quote({"fundingRate": rate, "fundingTime": "0", "nextFundingTime": str(hours * HOUR_MS)}, {"markPx": price})


def _kraken(**ticker) -> dict:
    return {"tickers": [{"symbol": "PF_XBTUSD", "markPrice": 64000.0, "indexPrice": 64000.0, **ticker}]}


def test_both_rates_are_put_on_eight_hours() -> None:
    assert _okx().rate_8h == pytest.approx(0.0001) and _okx(hours=4).rate_8h == pytest.approx(0.0002)
    assert vf.kraken_quotes(_kraken(relativeFundingRate=0.0000125))["BTC"].rate_8h == pytest.approx(0.0001)
    assert vf.kraken_quotes(_kraken(fundingRate=0.8))["BTC"].rate_8h == pytest.approx(0.0001)       # dollars a coin an hour
    # The same cost on both venues, which unscaled would differ eightfold.
    assert vf.divergence("BTC", _okx(), vf.kraken_quotes(_kraken(relativeFundingRate=0.0000125))["BTC"]) is None


def test_a_rate_that_cannot_be_scaled_is_no_quote() -> None:
    assert vf.okx_quote({"fundingRate": "0.0001", "fundingTime": "5"}, {"markPx": "64000"}) is None
    assert vf.okx_quote({"fundingRate": ""}, {"markPx": "64000"}) is None
    assert vf.kraken_quotes(_kraken()) == {} and vf.kraken_quotes({}) == {}


def test_a_lasting_spread_is_said_once_until_it_widens_or_a_period_passes() -> None:
    assert vf.worth_saying(4.0, 0.0, None)
    assert not vf.worth_saying(6.0, 60.0, (4.0, 0.0))
    assert vf.worth_saying(7.0, 60.0, (4.0, 0.0)) and vf.worth_saying(4.0, vf.REPEAT_SEC, (4.0, 0.0))


def _answer(url, _params) -> Resp:
    if "kraken" in url:
        return Resp(js=_kraken(relativeFundingRate=0.0001))
    if "ETH" in url:
        return Resp(status=500)
    row = {"markPx": "64100"} if "mark-price" in url else {"fundingRate": "0.0001", "fundingTime": "0", "nextFundingTime": str(8 * HOUR_MS)}
    return Resp(js={"code": "0", "data": [row]})


def test_the_event_names_its_two_venues() -> None:
    from services.enrichment.enrichers.crypto import CryptoEnricher
    pairs = asyncio.run(crypto.read_open_venues(Session(_answer)))
    assert list(pairs) == ["BTC"]
    payload = vf.divergence("BTC", *pairs["BTC"])
    assert payload["funding_spread_bps"] == 7.0
    raw = RawEvent(source="crypto_divergence", occurred_at=datetime.now(timezone.utc), raw_payload=payload)
    event = asyncio.run(CryptoEnricher.__new__(CryptoEnricher)._enrich_funding_divergence(raw, payload))
    assert "OKX 0.0100% vs Kraken 0.0800%" in event.headline and "Binance" not in event.headline


def test_a_refused_kraken_gives_no_pair() -> None:
    assert asyncio.run(crypto.read_open_venues(Session(lambda *_a: Resp(status=403)))) == {}
