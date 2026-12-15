"""Bitcoin exchange flows and listed wallets, what a crypto headline is tagged, and which coin moves are worth a brief."""
from __future__ import annotations

from shared.utils import crypto_topics as ct
from shared.utils import wallet_flows as wf

BINANCE = next(a for a, n in wf.EXCHANGE_WALLETS.items() if n == "Binance")
OKX = next(a for a, n in wf.EXCHANGE_WALLETS.items() if n == "OKX")
LISTED, OTHER, THIRD = "1" + "a" * 30, "1" + "b" * 30, "1" + "c" * 30
PRICE = 100_000.0


def _flow(senders, outputs, **listed):
    found = wf.classify(set(senders), outputs, PRICE, listed.get("sanctioned", set()), listed.get("watched", set()))
    return found["flow"] if found else None


def test_only_a_transfer_with_a_known_side_or_a_very_large_one_is_kept() -> None:
    assert _flow([OTHER], {BINANCE: 60.0}) == wf.INFLOW and _flow([BINANCE], {OTHER: 60.0}) == wf.OUTFLOW
    assert _flow([OTHER], {THIRD: 60.0}) is None and _flow([BINANCE], {OKX: 900.0}) is None
    assert _flow([OTHER], {BINANCE: 40.0}) is None
    assert _flow([OTHER], {THIRD: 1000.0}) == wf.LARGE
    assert _flow([LISTED], {OTHER: 0.2}, sanctioned={LISTED}) == wf.SANCTIONED
    assert _flow([LISTED], {OTHER: 0.05}, sanctioned={LISTED}) is None


def test_change_paid_back_to_the_sender_is_not_moved_money() -> None:
    tx = {"inputs": [{"prev_out": {"addr": OTHER}}], "out": [{"addr": OTHER, "value": int(5000 * 1e8)}, {"addr": THIRD, "value": int(2e8)}]}
    moved = wf.transfer_of(tx)
    assert moved["outputs"] == {THIRD: 2.0} and wf.classify(moved["senders"], moved["outputs"], PRICE, set()) is None


def test_listed_addresses_are_read_from_treasury_text() -> None:
    text = f"remarks: Digital Currency Address - XBT {LISTED}; Digital Currency Address - ETH 0x" + "A" * 40
    assert wf.sanctioned_addresses(text, "") == {LISTED}


def test_a_crypto_headline_names_its_coin_and_topic() -> None:
    tags = ct.topic_tags("Quantum Panic Spreads: Coinbase And Binance Rush Bitcoin Into Hiding")
    assert {"crypto_news", "exposes:BTC", "crypto_quantum", "crypto_threat"} <= set(tags)
    assert "crypto_macro" in ct.topic_tags("Ether slides as the Fed signals fewer rate cuts")
    assert ct.topic_tags("Hong Kong weighs post-quantum cryptography") == [] and ct.topic_tags("Oil rises") == []


def test_the_context_compares_coins_with_the_indexes() -> None:
    closes = {name: {f"2026-11-{d:02d}": 100.0 + d * (1 + d % 3) for d in range(1, 29)} for name in ("BTC", "QQQ")}
    line = ct.context_line(closes)
    assert "BTC" in line and "correlation with QQQ was +1.00" in line and ct.context_line({}) == ""


def test_the_brief_writer_skips_an_ordinary_bar_and_keeps_a_crash() -> None:
    from services.agents.knowledge_graph_engine import _no_prose_to_extract

    bar = {"type": "market_anomaly", "source": "coinbase_candles", "tags": ["crypto"]}
    assert _no_prose_to_extract(bar) and not _no_prose_to_extract({**bar, "tags": ["crypto", ct.SHARP_TAG]})


def test_a_flow_is_an_event_about_the_coin() -> None:
    from datetime import datetime, timezone

    from services.enrichment.enrichers.crypto import CryptoEnricher
    from shared.models import RawEvent

    raw = RawEvent(source="bitcoin_rpc", occurred_at=datetime.now(timezone.utc), raw_payload={})
    event = CryptoEnricher.__new__(CryptoEnricher)._enrich_flow(
        raw, {"flow": wf.INFLOW, "flow_party": "Binance", "notional_usd": 1.2e7, "amount": 120, "asset": "BTC"})
    assert event.primary_entity.id == "BTC" and {"exchange_inflow", "exposes:BTC"} <= set(event.tags)
    assert "onto Binance" in event.headline and event.anomaly_score >= 0.5
