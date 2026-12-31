"""Wave 4 verification tests: new backend slices and statistical hardening."""
from __future__ import annotations

import base64
from datetime import date, datetime, timezone
from typing import Dict

import pytest

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


# ---------------------------------------------------------------------------
# 1. Maritime & Physical Gems: cargo_mix + satellite filmstrip PNG encoding
# ---------------------------------------------------------------------------


def test_compute_cargo_mix_averages_and_bitemporal_revisions():
    from services.api_gateway.routes.places import _compute_cargo_mix

    rows = [
        # Latest snapshot first (first_seen_at DESC)
        {
            "obs_date": date(2026, 12, 18),
            "n_total": 52,
            "n_tanker": 10.0,
            "n_container": 20.0,
            "n_dry_bulk": 15.0,
            "n_general_cargo": 5.0,
            "n_roro": 2.0,
            "import_tons": 100.0,
            "export_tons": 200.0,
        },
        # Earlier snapshot for the same day 2026-12-18 (shows a +8 vessel IMF revision!)
        {
            "obs_date": date(2026, 12, 18),
            "n_total": 44,
            "n_tanker": 8.0,
            "n_container": 18.0,
            "n_dry_bulk": 12.0,
            "n_general_cargo": 4.0,
            "n_roro": 2.0,
            "import_tons": 80.0,
            "export_tons": 180.0,
        },
        {
            "obs_date": date(2026, 12, 19),
            "n_total": 54,
            "n_tanker": 14.0,
            "n_container": 16.0,
            "n_dry_bulk": 15.0,
            "n_general_cargo": 5.0,
            "n_roro": 4.0,
            "import_tons": 120.0,
            "export_tons": 240.0,
        },
    ]

    mix = _compute_cargo_mix(rows)
    assert mix is not None
    assert mix.tanker_per_day == pytest.approx(12.0)
    assert mix.container_per_day == pytest.approx(18.0)
    assert mix.dry_bulk_per_day == pytest.approx(15.0)
    assert mix.general_cargo_per_day == pytest.approx(5.0)
    assert mix.roro_per_day == pytest.approx(3.0)
    assert mix.import_tons_per_day == pytest.approx(110.0)
    assert mix.export_tons_per_day == pytest.approx(220.0)
    assert len(mix.revisions) == 1
    rev = mix.revisions[0]
    assert rev.obs_date == date(2026, 12, 18)
    assert rev.delta == 8


def test_ships_encode_png_and_filmstrip_model():
    from services.api_gateway.routes.ships import FilmstripFrame, _encode_png

    raw = b"\x89PNG\r\n\x1a\n" + (b"fake" * 20)
    raw_b64 = base64.b64encode(raw).decode("ascii")
    # Postgres encode(picture, 'base64') inserts \n every 76 characters
    wrapped_b64 = raw_b64[:40] + "\n" + raw_b64[40:]
    encoded = _encode_png(wrapped_b64)
    assert "\n" not in encoded
    assert encoded == f"data:image/png;base64,{raw_b64}"

    frame = FilmstripFrame(
        id=42,
        seen_at=datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc),
        source="sentinel1",
        length_m=240.0,
        width_m=42.0,
        strength=18.5,
        picture=encoded,
    )
    assert frame.strength == 18.5
    assert frame.picture.startswith("data:image/png;base64,")


# ---------------------------------------------------------------------------
# 2. Portfolio orders endpoint & Rule Placebo health & Scenario Provenance
# ---------------------------------------------------------------------------


async def test_portfolio_orders_reads_broker_without_modifying_broker(monkeypatch):
    from services.api_gateway.routes import portfolio as portfolio_route

    class _FakeOrder:
        def __init__(self, oid: str, status: str, ts: str):
            self._d = {
                "order_id": oid,
                "symbol": "NVDA",
                "side": "BUY",
                "qty": 10,
                "order_type": "LIMIT",
                "limit_price": 120.0,
                "status": status,
                "submitted_at": ts,
            }

        def model_dump(self, mode="json"):
            return dict(self._d)

    # 1. PaperBroker._orders: working PENDING order stays ahead of 55 newer FILLED orders
    class _FakePaperBroker:
        def __init__(self) -> None:
            self._orders = {f"fill-{i}": _FakeOrder(f"fill-{i}", "FILLED", f"2026-12-28T15:{i:02d}:00Z") for i in range(55)}
            self._orders["ord-pending"] = _FakeOrder("ord-pending", "PENDING", "2026-12-28T09:30:00Z")

    monkeypatch.setattr(portfolio_route, "get_broker", lambda redis_client=None: _FakePaperBroker())
    out = await portfolio_route.list_portfolio_orders(redis=None)
    assert out["count"] == 56
    assert len(out["orders"]) == 50
    assert out["orders"][0]["order_id"] == "ord-pending"

    # 2. Alpaca-style adapter returning minimal list_open_orders dicts gets hydrated via get_order_status
    class _FakeAlpacaBroker:
        async def list_open_orders(self):
            return [{"order_id": "alp-1", "client_order_id": "cid-1", "symbol": "AAPL"}]

        async def get_order_status(self, order_id: str):
            return _FakeOrder(order_id, "PENDING", "2026-12-28T14:00:00Z")

    monkeypatch.setattr(portfolio_route, "get_broker", lambda redis_client=None: _FakeAlpacaBroker())
    out_alp = await portfolio_route.list_portfolio_orders(redis=None)
    assert out_alp["count"] == 1
    assert out_alp["orders"][0]["side"] == "BUY"
    assert out_alp["orders"][0]["qty"] == 10
    assert out_alp["orders"][0]["order_type"] == "LIMIT"


async def test_rule_placebo_health_computes_lift_and_warming_up_flag():
    from services.api_gateway.routes.system import rule_placebo_health

    class _DB:
        async def query(self, sql: str, *params):
            if "rule_placebo_daily" in sql:
                return [
                    {
                        "rule_id": "R1",
                        "rule_name": "Hormuz surge",
                        "days": 14,
                        "triggers": 50,
                        "matched": 20,
                        "matched_placebo": 5,
                        "matched_both": 2,
                    },
                    {
                        "rule_id": "R2",
                        "rule_name": "Zero placebo",
                        "days": 5,
                        "triggers": 10,
                        "matched": 3,
                        "matched_placebo": 0,
                        "matched_both": 0,
                    },
                ]
            return []

        async def query_one(self, sql: str, *params):
            if "correlation_rarity" in sql:
                return {
                    "total_checked": 120,
                    "rare_count": 18,
                    "median_weeks_checked": 3.0,
                }
            return None

    out = await rule_placebo_health(days=30, db=_DB(), redis=None)
    assert len(out["rules"]) == 2
    r = out["rules"][0]
    assert r["real_rate"] == pytest.approx(0.4)
    assert r["placebo_rate"] == pytest.approx(0.1)
    assert r["lift"] == pytest.approx(4.0)
    r2 = out["rules"][1]
    assert r2["lift"] is None
    assert out["rarity"]["warming_up_until"] == "2027-01-22"
    assert out["rarity"]["total_checked"] == 120


async def test_scenario_provenance_returns_trail_and_claims():
    from services.api_gateway.routes.scenarios import get_scenario_provenance

    class _DB:
        async def query_one(self, sql: str, *params):
            if "scenario_trails" in sql:
                return {
                    "trail": {
                        "sentences": [
                            {"text": "Tanker transit fell 35%.", "kind": "traced", "refs": ["E1"]},
                            {"text": "Margins may expand.", "kind": "projected", "refs": []},
                        ],
                        "items": {"E1": "PortWatch Hormuz daily count"},
                    },
                    "created_at": datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc),
                }
            return None

        async def query(self, sql: str, *params):
            if "scenario_claims" in sql:
                return [
                    {
                        "n": 1,
                        "hypothesis": 1,
                        "polarity": "confirm",
                        "ticker": "FRO",
                        "text": "FRO rises 8% in 10 sessions",
                        "status": "open",
                        "observed": None,
                        "move_chance": 0.28,
                        "move_chance_plain": 0.22,
                        "sessions": 10,
                        "base_day": date(2026, 12, 28),
                        "decided_on": None,
                    }
                ]
            return []

    out = await get_scenario_provenance(
        scenario_id="11111111-1111-1111-1111-111111111111",
        db=_DB(),
    )
    assert out["unavailable"] == []
    assert len(out["claims"]) == 1
    assert out["claims"][0]["move_chance"] == pytest.approx(0.28)
    assert len(out["trail"]["sentences"]) == 2


# ---------------------------------------------------------------------------
# 3. Stock Entity Graph & Short-Squeeze Cockpit
# ---------------------------------------------------------------------------


async def test_stock_entity_graph_returns_canonical_ids_and_helped_maritime_badge():
    from services.api_gateway.routes.stock_entity import get_stock_entity_graph

    class _DB:
        async def query(self, sql: str, *params):
            if "entity_canonical_registry" in sql:
                return [
                    {
                        "canonical_id": "ent-stng",
                        "name": "Scorpio Tankers Inc.",
                        "entity_type": "company",
                        "cik": "0001483934",
                        "lei": "549300SCORPIOLEI0001",
                        "imo": "9701234",
                        "icao24": None,
                        "uei": None,
                        "duns": None,
                        "ticker": "STNG",
                        "parent_ticker": "STNG",
                        "sanctioned": False,
                        "sanction_programs": [],
                        "source": "sec_gleif",
                        "updated_at": datetime(2026, 12, 28, tzinfo=timezone.utc),
                    }
                ]
            if "ship_register" in sql:
                return [
                    {
                        "ship_key": "imo:9701234",
                        "imo": "9701234",
                        "mmsi": "538005555",
                        "name": "STI BERING",
                        "vessel_type": "Product Tanker",
                        "flag": "MH",
                        "length_m": 183.0,
                        "dwt": 50000.0,
                        "destination": "SINGAPORE",
                        "last_seen": datetime(2026, 12, 28, tzinfo=timezone.utc),
                        "last_speed": 13.4,
                        "last_source": "ais",
                    }
                ]
            return []

    out = await get_stock_entity_graph(ticker="stng", db=_DB(), redis=None, user={"role": "viewer"})
    assert out["ticker"] == "STNG"
    assert out["entities"][0]["cik"] == "0001483934"
    assert len(out["vessels"]) == 1
    assert out["vessels"][0]["name"] == "STI BERING"
    # d0d67e6 maritime exposures: STNG is helped by Hormuz & Bab el-Mandeb disruption
    places = {e["place"]: e for e in out["place_exposures"]}
    assert "hormuz" in places and places["hormuz"]["side"] == "helped"
    assert "bab-el-mandeb" in places and places["bab-el-mandeb"]["side"] == "helped"


async def test_stock_squeeze_aggregates_ftd_reg_sho_borrow_and_short_vol():
    from services.api_gateway.routes.stock_entity import get_stock_squeeze

    class _DB:
        async def query(self, sql: str, *params):
            if "cusip_tickers" in sql:
                return [{"cusip": "36467W109", "last_day": date(2026, 12, 20)}]
            if "fails_to_deliver" in sql:
                return [
                    {"settle_day": date(2026, 12, 18), "ticker": "GME", "cusip": "36467W109", "quantity": 450000, "price": 24.5},
                    {"settle_day": date(2026, 12, 17), "ticker": "GME", "cusip": "36467W109", "quantity": 120000, "price": 23.0},
                ]
            if "reg_sho_threshold" in sql:
                return [
                    {"list_date": date(2026, 12, 28), "symbol": "GME", "security_name": "GameStop", "market_category": "N", "exchange": "NYSE"},
                    {"list_date": date(2026, 12, 27), "symbol": "GME", "security_name": "GameStop", "market_category": "N", "exchange": "NYSE"},
                ]
            if "borrow_rates" in sql:
                return [{"day": date(2026, 12, 28), "fee_rate": 18.25, "rebate_rate": -13.0, "available": 25000, "taken_at": datetime(2026, 12, 28, tzinfo=timezone.utc)}]
            if "finra_short_volume" in sql:
                return [{"day": date(2026, 12, 28), "short_volume": 620000.0, "exempt_volume": 40000.0, "total_volume": 1000000.0}]
            if "retail_attention_daily" in sql:
                return [{"day": date(2026, 12, 28), "source": "apewisdom", "metrics": {"mentions": 840, "rank": 2, "upvotes": 4100}}]
            return []

    out = await get_stock_squeeze(ticker="gme", db=_DB(), redis=None, user={"role": "viewer"})
    assert out["ticker"] == "GME"
    assert out["reg_sho"]["on_list_recent"] is True
    assert out["reg_sho"]["days_in_window"] == 2
    assert out["latest_ftd"]["quantity"] == 450000
    assert out["latest_ftd"]["notional_usd"] == pytest.approx(450000 * 24.5)
    assert out["latest_borrow"]["fee_rate"] == pytest.approx(18.25)
    assert out["latest_short_volume"]["short_ratio"] == pytest.approx(0.62)
    assert out["latest_short_volume"]["exempt_ratio"] == pytest.approx(0.04)
    assert out["retail_attention"] == []
    from services.api_gateway.routes.stock_entity import summarize_squeeze_metrics

    direct = summarize_squeeze_metrics(
        ftd_rows=[],
        reg_sho_rows=[],
        borrow_rows=[],
        short_vol_rows=[],
        retail_rows=[{"day": date(2026, 12, 28), "source": "apewisdom", "metrics": {"mentions": 0, "rank": 2, "sentiment": 0.0}}],
    )
    assert direct["retail_attention"][0]["mentions"] == 0
    assert direct["retail_attention"][0]["sentiment"] == 0.0


# ---------------------------------------------------------------------------
# 4. Explainability: calibrated_p_big_move & Redis score_health
# ---------------------------------------------------------------------------


async def test_explain_exposes_calibrated_p_big_move_and_score_health():
    from services.api_gateway.routes.explain import explain_event_alert
    from shared.utils.score_health import save_score_health

    class _FakeRedis:
        def __init__(self) -> None:
            self._store: Dict[str, str] = {}
            self.raw = self

        async def set(self, key: str, val: str, ex: int | None = None):
            self._store[key] = val

        async def get(self, key: str):
            return self._store.get(key)

    class _DB:
        async def query(self, sql: str, *params):
            return [
                {
                    "event_id": "evt-cal-1",
                    "type": "headline",
                    "source": "alpaca_news",
                    "occurred_at": "2026-12-28T10:00:00+00:00",
                    "primary_entity_name": "NVDA",
                    "anomaly_score": 0.72,
                    "financial_data": {},
                    "anomaly_breakdown": {
                        "volatility_z_score": 2.1,
                        "coverage_basis": "percentile",
                        "coverage_fraction": 0.95,
                        "calibrated_p_big_move": 0.3456,
                    },
                    "score_adjustments": [],
                }
            ]

    redis = _FakeRedis()
    await save_score_health(
        redis,
        [
            {
                "type": "headline",
                "source": "alpaca_news",
                "events": 500,
                "problems": ["only 1 distinct values over 500 events"],
                "known": "fixed at 0.5 until replay",
            }
        ],
    )

    out = await explain_event_alert("evt-cal-1", db=_DB(), redis=redis)
    assert out["calibrated_p_big_move"] == pytest.approx(0.3456)
    assert out["score_health"]["status"] == "known_issue"
    assert "only 1 distinct" in out["score_health"]["problems"][0]

    # When redis is absent, score_health must remain None (never invented)
    out_no_redis = await explain_event_alert("evt-cal-1", db=_DB(), redis=None)
    assert out_no_redis["score_health"] is None


# ---------------------------------------------------------------------------
# 5. Statistical Hardening: grades_v2 & signal_attribution
# ---------------------------------------------------------------------------


def test_grades_v2_newey_west_bh_fdr_strict_gates_and_verdict_flips():
    from shared.utils import grades_v2 as g2

    # Autocorrelated overlapping series: Newey-West lag 4 yields smaller |t| than naive lag 0
    autocorr = [0.1, 0.2, 0.3, 0.4, 0.5, 0.45, 0.4, 0.35, 0.3, 0.25, 0.2, 0.3, 0.4, 0.5, 0.6, 0.55, 0.5, 0.45, 0.4, 0.35]
    t_naive = g2.tstat(autocorr)
    t_hac = g2.newey_west_tstat(autocorr, max_lag=4)
    assert t_naive is not None and t_hac is not None
    assert t_hac < t_naive

    # Benjamini-Hochberg FDR preserves None and adjusts monotonically
    qs = g2.bh_fdr([0.001, 0.04, 0.50, None])
    assert qs[3] is None
    assert qs[0] is not None and qs[0] <= 0.01
    assert qs[1] is not None and qs[1] <= 0.06
    assert qs[2] == pytest.approx(0.50)

    # Strict verdict enforces MIN_DATES=20 and top3_date_share <= 0.50
    assert g2.strict_verdict(3.5, 0.4, 15, 0.30, 0.01) == "too few dates"
    assert g2.strict_verdict(3.5, 0.4, 25, 0.65, 0.01) == "concentrated in too few dates"
    assert g2.strict_verdict(3.5, 0.4, 25, 0.30, 0.25) == "no difference from the same-day control"
    assert g2.strict_verdict(3.5, 0.4, 25, 0.30, 0.02) == "moves more than the same-day control"

    # Verdict flips detects legacy positive producers that fail strict v2
    legacy = {
        "peer_decoupling": {"verdict": "informative", "informative": True},
        "peer_cointegration": {"verdict": "informative", "informative": True},
    }
    v2_rows = [
        {
            "family": "peer_decoupling",
            "k": 5,
            "dates": 13,
            "top3_date_share": 0.72,
            "q_value": 0.35,
            "verdict": "no difference from the same-day control",
            "strict_verdict": "too few dates",
        },
        {
            "family": "peer_cointegration",
            "k": 5,
            "dates": 24,
            "top3_date_share": 0.25,
            "q_value": 0.02,
            "verdict": "moves more than the same-day control",
            "strict_verdict": "moves more than the same-day control",
        },
    ]
    flips = g2.verdict_flips(legacy, v2_rows, horizon_k=5)
    assert len(flips) == 1
    assert flips[0]["family"] == "peer_decoupling"
    assert flips[0]["legacy_positive"] is True
    assert flips[0]["v2_positive"] is False


def test_signal_attribution_two_proportion_and_clustered_lift():
    from services.reasoning.signal_attribution import date_clustered_lift_test, two_proportion_p_value

    p_strong = two_proportion_p_value(80, 100, 40, 100)
    p_flat = two_proportion_p_value(50, 100, 50, 100)
    assert p_strong is not None and p_strong < 0.001
    assert p_flat == pytest.approx(1.0)

    clustered = date_clustered_lift_test([(0.70, 0.45), (0.68, 0.48), (0.72, 0.50), (0.65, 0.46), (0.71, 0.47)])
    assert clustered["days"] == 5
    assert clustered["mean_daily_lift"] > 0.20
    assert clustered["p_clustered"] is not None and clustered["p_clustered"] < 0.01
