"""Yachts going quiet, hulls moored side by side for days and two ships sharing a number set off nothing and support nothing."""
import asyncio

from services.correlation import main as correlation
from services.correlation.cascade import GeopoliticalCascadeEngine
from shared.models import EventType
from shared.utils import ship_noise
from shared.utils.switches import SMALL_CRAFT_SET_OFF_NOTHING
from tests.test_correlation_cascade import _evt

YACHT = "PleasureCraft 'ARROW' went dark in South China Sea after 2.2h of AIS silence"
TANKER = "Tanker 'GOYA' went dark in Turkish Straits after 24.5h of AIS silence"
MOORED = "Possible STS: LEADER S alongside MMSI 352978150 for 137.48h at 0.014 nm"
TRANSFER = "Possible STS: DETROIT EXPRESS alongside MMSI 215835000 for 7.13h at 0.022 nm"
CLASH = "AIS identity anomaly: OCEANIC 5 implies 1202.8 kn over 5998.25 nm"
LOCAL = "AIS identity anomaly: TOKYO EXPRESS implies 53.7 kn over 88.54 nm"


def test_each_kind_of_noise_is_named_and_its_ordinary_counterpart_is_kept():
    assert ship_noise.reason("vessel_dark", YACHT) and ship_noise.reason("vessel_dark", "Sailing 'X' went dark in Y after 1h of AIS silence")
    assert ship_noise.reason("vessel_sts", MOORED) and ship_noise.reason("vessel_spoof", CLASH)
    for kind, line in [("vessel_dark", TANKER), ("vessel_sts", TRANSFER), ("vessel_spoof", LOCAL), ("headline", CLASH),
                       ("vessel_dark", None), ("vessel_sts", "Possible STS: no figures")]:
        assert ship_noise.reason(kind, line) is None, line
    rows, n = ship_noise.kept([{"type": "vessel_dark", "headline": YACHT}, {"type": "vessel_dark", "headline": TANKER}])
    assert n == 1 and rows[0]["headline"] == TANKER


def _event(i, kind, name, headline, region="kharg"):
    return _evt(i, kind, name, 0.95, region=region).model_copy(update={"headline": headline})


def test_noise_forms_no_cascade_window():
    engine = GeopoliticalCascadeEngine()
    assert engine.ingest_event(_event(1, EventType.VESSEL_DARK, "ARROW", YACHT)) is None
    assert not engine._sliding_window.get("kharg")
    assert engine.ingest_event(_event(2, EventType.HEADLINE, "BRAVO", "Strait closed to tankers")) is None, "the yacht was not a second kind"


def test_a_noisy_trigger_reaches_no_rule(monkeypatch):
    rule = {"expires_at": 10**12, "trigger_event_type": ["vessel_dark"], "correlations": [{"event_types": ["headline"]}]}
    monkeypatch.setattr(correlation, "_dynamic_rules_cache", {"r": rule})

    class Store:
        async def get_recent(self, *a, **k):
            raise AssertionError("a leisure boat must not reach a rule")

    assert asyncio.run(correlation.evaluate_dynamic_rules(_event(3, EventType.VESSEL_DARK, "ARROW", YACHT), Store())) == []


def _quiet(kind, flagged=""):
    return f"{kind} 'X' went dark in Taiwan Strait after 12.1h of AIS silence{flagged}"


def test_small_craft_set_off_nothing_once_switched_on(monkeypatch):
    small = ("Fishing", "Passenger", "Towing", "Dredging", "Diving", "SpecialCraft")
    monkeypatch.delenv(SMALL_CRAFT_SET_OFF_NOTHING, raising=False)
    assert not any(ship_noise.reason("vessel_dark", _quiet(kind)) for kind in small), "off: as today"
    monkeypatch.setenv(SMALL_CRAFT_SET_OFF_NOTHING, "1")
    assert all(ship_noise.reason("vessel_dark", _quiet(kind)) for kind in small)
    for kind in ("Tanker", "CargoVessel", "Military", "Unknown", "Unknown(90)", "Vessel"):
        assert ship_noise.reason("vessel_dark", _quiet(kind)) is None, kind
    assert ship_noise.reason("vessel_dark", _quiet("Fishing", " (flagged: sanctioned_ofac, sanctioned_kw:madame gu (ex x))")) is None, "a listed ship is kept whatever it is"
    assert ship_noise.reason("vessel_dark", _quiet("Fishing", " (flagged: sanctions_adjacent_flag_state)")), "a flag state alone is no listing"
    rows, aside = ship_noise.kept([{"type": "vessel_dark", "headline": _quiet(kind)} for kind in small])
    assert aside == 5 and rows[0]["headline"].startswith("Fishing"), "a silent fishing vessel still counts beside another ship"
    assert ship_noise.kept([{"type": "vessel_dark", "headline": YACHT}])[1] == 1
    assert GeopoliticalCascadeEngine().ingest_event(_event(4, EventType.VESSEL_DARK, "X", _quiet("SpecialCraft"))) is None
