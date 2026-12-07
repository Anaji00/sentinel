"""Full-domain E2E adversarial stress tests covering all remaining layers & domains:
  1. Prediction Markets (Polymarket + Kalshi parsing, expired markets, malformed JSON/NaN)
  2. Crypto & On-Chain Enricher (stablecoin de-peg, whale transfers, zero/NaN/negative amounts)
  3. Geopolitical Cascade Engine & Event Domain Boundaries (CONTEXT_ONLY_TYPES, RETIRED_DOMAINS, clusters)
  4. Reasoning ContextBuilder (financial facts formatting, prompt-injection & missing/NaN values)
  5. 24-Pattern Discovery & Epistemic Invariants (`shared/patterns/`)
  6. Immutable SHA-256 Audit Ledger Hash Chain & 1-Byte Tamper Detection
"""
from __future__ import annotations

import importlib.util
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from shared.models.events import (
    CONTEXT_ONLY_TYPES,
    EventType,
    NormalizedEvent,
    POSITION_TELEMETRY_TYPES,
    RETIRED_DOMAINS,
)
from shared.patterns import discover as discover_patterns
from shared.utils.audit_ledger import compute_entry_hash

ROOT = Path(__file__).resolve().parents[1]


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# 1. Prediction Markets (Polymarket + Kalshi) Adversarial Stress
# ---------------------------------------------------------------------------

def test_prediction_markets_kalshi_and_polymarket_edge_cases():
    mod = _load_module("collector_prediction_stress", "services/collector-prediction/main.py")

    # Malformed numeric inputs: None, NaN, Inf, non-numeric strings
    assert mod._kalshi_num(None) == 0.0
    assert mod._kalshi_num("not-a-num") == 0.0
    v_nan = mod._kalshi_num(float("nan"))
    assert math.isfinite(v_nan)
    v_inf = mod._kalshi_num(float("inf"))
    assert math.isfinite(v_inf)

    # Kalshi live market filtering: expired vs future vs missing close_time
    now = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    markets = [
        {"ticker": "CPI-OLD", "status": "active", "expiration_time": (now - timedelta(days=2)).isoformat(), "volume_fp": "1000"},
        {"ticker": "CPI-LIVE", "status": "active", "expiration_time": (now + timedelta(days=10)).isoformat(), "volume_fp": "5000"},
        {"ticker": "KXMVE-PARLAY", "status": "active", "expiration_time": (now + timedelta(days=10)).isoformat(), "volume_fp": "9000"},
        {"ticker": "CPI-ZERO-VOL", "status": "active", "expiration_time": (now + timedelta(days=10)).isoformat(), "volume_fp": "0"},
        {"ticker": "CPI-BAD-DATE", "status": "active", "expiration_time": "not-a-date", "volume_fp": "500"},
    ]
    live = mod.kalshi_live_markets(markets, now)
    live_tickers = {m["ticker"] for m in live}
    assert "CPI-LIVE" in live_tickers
    assert "CPI-OLD" not in live_tickers
    assert "KXMVE-PARLAY" not in live_tickers
    assert "CPI-ZERO-VOL" not in live_tickers

    # Polymarket JSON list & price map fuzzing
    assert mod._json_list('["Yes", "No"]') == ["Yes", "No"]
    assert mod._json_list("not valid json") == []
    assert mod._json_list(None) == []
    pm = mod._price_map(["Yes", "No"], ["0.72", "0.28"])
    assert pm["Yes"] == pytest.approx(0.72)
    pm_bad = mod._price_map(["Yes", "No"], ["bad", None])
    assert isinstance(pm_bad, dict)
    assert mod._is_binary_market(["Yes", "No"]) is True
    assert mod._is_binary_market(["Candidate A", "Candidate B", "Candidate C"]) is False


# ---------------------------------------------------------------------------
# 2. Crypto & On-Chain Enricher Stress (De-Peg, Whale Transfer, Zero/NaN)
# ---------------------------------------------------------------------------

def test_crypto_enricher_depeg_whale_and_degenerate_math():
    mod = _load_module("enrichment_crypto_stress", "services/enrichment/enrichers/crypto.py")

    # Zero / negative / NaN token amounts must NEVER divide by zero or return NaN
    p_zero = mod._implied_price(1_000_000.0, 0.0)
    assert math.isfinite(p_zero)
    p_neg = mod._implied_price(1_000_000.0, -50.0)
    assert math.isfinite(p_neg)
    p_nan = mod._implied_price(float("nan"), 100.0)
    assert math.isfinite(p_nan)

    # Notional anomaly score must stay bounded [0, 1] across $0, negative, $100M, and NaN
    for val in (0.0, -500.0, 10_000.0, 50_000_000.0, 1e12, float("nan"), float("inf")):
        s = mod._notional_score(val)
        assert math.isfinite(s) and 0.0 <= s <= 1.0, f"_notional_score({val})={s}"

    # Money formatting & base asset extraction
    assert "$" in mod._money(25_500_000.0)
    assert mod.coin_base("ETH-USD") == "ETH"
    assert mod.coin_base("BTCUSDT") in ("BTC", "BTCUSDT")


# ---------------------------------------------------------------------------
# 3. Geopolitical Cascade Engine & Event Domain Boundaries
# ---------------------------------------------------------------------------

def test_cascade_engine_and_event_domain_boundaries():
    # Epistemic boundaries: cyber retired; ALT_DATA_READING context-only; positions telemetry-only
    assert "cyber" in RETIRED_DOMAINS
    assert EventType.ALT_DATA_READING in CONTEXT_ONLY_TYPES
    assert len(POSITION_TELEMETRY_TYPES) >= 1

    mod = _load_module("correlation_cascade_stress", "services/correlation/cascade.py")

    # Cascade confidence must stay bounded [0, 1] across extreme flashpoint indices
    for fp in (-10.0, 0.0, 0.5, 5.0, 999.0, float("nan")):
        c_multi = mod._cascade_confidence(fp, True)
        c_single = mod._cascade_confidence(fp, False)
        assert math.isfinite(c_multi) and 0.0 <= c_multi <= 1.0
        assert math.isfinite(c_single) and 0.0 <= c_single <= 1.0

    # Extract event context from a real NormalizedEvent without crashing
    evt = NormalizedEvent.model_validate({
        "type": EventType.VESSEL_DARK,
        "occurred_at": datetime.now(timezone.utc),
        "source": "aisstream",
        "primary_entity": {"id": "IMO9123456", "type": "vessel", "name": "MV Hormuz Shadow"},
        "latitude": 26.5,
        "longitude": 56.3,
        "region": "strait_of_hormuz",
        "headline": "Tanker MV Hormuz Shadow went dark in Strait of Hormuz",
        "anomaly_score": 0.88,
        "tags": ["maritime", "strait_of_hormuz"],
    })
    ctx = mod._extract_event_context(evt)
    assert isinstance(ctx, dict)


# ---------------------------------------------------------------------------
# 4. Reasoning ContextBuilder Formatting & Adversarial Financial Facts
# ---------------------------------------------------------------------------

def test_reasoning_context_builder_financial_facts_extremes():
    mod = _load_module("reasoning_context_builder_stress", "services/reasoning/context_builder.py")

    # _money on extreme / None / NaN / negative values
    for val in (None, 0, -500, 1_500_000_000, float("nan"), float("inf"), "bad"):
        out = mod._money(val)
        assert isinstance(out, str)

    # _financial_facts on malformed / partial / rich event payloads
    assert isinstance(mod._financial_facts({}), str)
    rich = mod._financial_facts({
        "type": "sec_filing",
        "headline": "8-K Item 3.02 Equity Offering",
        "raw_payload": {"revenue_usd": 500_000_000, "notional_usd": float("nan")},
    })
    assert isinstance(rich, str)


# ---------------------------------------------------------------------------
# 5. All 24 Patterns Discovery Invariant
# ---------------------------------------------------------------------------

def test_all_24_patterns_discover_cleanly_with_zero_errors():
    patterns, errors = discover_patterns()
    assert errors == [], f"Pattern import/discovery errors: {errors}"
    assert len(patterns) >= 24
    # Every pattern has a unique non-empty id
    ids = [p.id for p in patterns]
    assert len(ids) == len(set(ids)) and all(ids)


# ---------------------------------------------------------------------------
# 6. Immutable SHA-256 Audit Ledger Hash Chain & 1-Byte Tamper Detection
# ---------------------------------------------------------------------------

def test_audit_ledger_100_entry_hash_chain_and_tamper_detection():
    import json as _json

    prev_hash = "0" * 64
    chain = []
    ts = datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc)
    for seq in range(1, 101):
        details = _json.dumps({"ticker": "NVDA", "qty": seq * 10}, sort_keys=True)
        stamp = (ts + timedelta(seconds=seq)).isoformat()
        h = compute_entry_hash(
            prev_hash=prev_hash,
            timestamp=stamp,
            actor="auto-trader",
            action="paper_order_submitted",
            details_json=details,
            resource_type="order",
            resource_id=f"paper-{seq}",
            ip_address="127.0.0.1",
        )
        assert len(h) == 64
        chain.append((prev_hash, stamp, details, f"paper-{seq}", h))
        prev_hash = h

    # Tamper 1 byte in details OR resource_id in entry #50 -> recomputed hash MUST diverge
    prev50, stamp50, details50, res50, orig_h50 = chain[49]
    recomputed_details = compute_entry_hash(
        prev_hash=prev50,
        timestamp=stamp50,
        actor="auto-trader",
        action="paper_order_submitted",
        details_json=details50.replace("500", "501"),
        resource_type="order",
        resource_id=res50,
        ip_address="127.0.0.1",
    )
    assert recomputed_details != orig_h50
    recomputed_res = compute_entry_hash(
        prev_hash=prev50,
        timestamp=stamp50,
        actor="auto-trader",
        action="paper_order_submitted",
        details_json=details50,
        resource_type="order",
        resource_id="paper-999",
        ip_address="127.0.0.1",
    )
    assert recomputed_res != orig_h50


def test_prediction_iv_divergence_and_telemetry_integrity_check():
    import asyncio
    from types import SimpleNamespace
    from shared.utils.user_intel import build_catalyst_calendar, compute_prediction_iv_divergence

    # 50/50 Fed rate decision (u=1.0) vs calm TLT IV (12%) -> macro_complacency
    # 95% consensus oil event (u=0.436) vs elevated XLE IV (35%) -> iv_overpricing
    divs = compute_prediction_iv_divergence(
        kalshi_markets=[
            {"indicator": "fed_rate_cut", "prob": 0.50, "close_time": "2026-12-18T19:00:00Z"},
            {"indicator": "wti_crude_80", "prob": 0.95, "close_time": "2026-12-20T19:00:00Z"},
        ],
        option_surfaces=[
            {"ticker": "TLT", "atm_iv": 0.12},
            {"ticker": "XLE", "atm_iv": 0.35},
        ],
    )
    by_ind = {d["indicator"]: d for d in divs}
    assert by_ind["fed rate cut"]["signal"] == "macro_complacency"
    assert by_ind["wti crude 80"]["signal"] == "iv_overpricing"

    cal = build_catalyst_calendar(
        kalshi_markets=[{"indicator": "fed_rate_cut", "prob": 0.50, "close_time": "2026-12-18T19:00:00Z"}],
        option_surfaces=[{"ticker": "TLT", "atm_iv": 0.12}],
    )
    assert len(cal["iv_divergences"]) == 1

    # Telemetry worker run_integrity_check runs replay_crisis + caches in Redis
    tw = _load_module("telemetry_worker_integrity_test", "services/telemetry-worker/main.py")
    stored = {}

    class _FakeRedis:
        async def set(self, k, v, ex=None):
            stored[k] = v

    rep = asyncio.run(tw.run_integrity_check(db=None, redis_client=SimpleNamespace(raw=_FakeRedis())))
    assert rep["ok"] is True
    assert rep["crisis_replay"]["failed"] == 0
    assert tw.INTEGRITY_CHECK_KEY in stored
