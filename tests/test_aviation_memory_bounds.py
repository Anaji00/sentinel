"""The long-running aircraft collector keeps only the history something still reads (audit finding, 5 December 2026)."""
from datetime import datetime, timedelta, timezone

from shared.utils.aviation_behavior import ORBIT_WINDOW_SEC, OrbitTracker
from shared.utils.aviation_registry import AircraftClassification
from shared.utils.corpjet_osint import ROUTINE_LOOKBACK_DAYS, CorporateJetTracker, JetArrivalEvent


def test_an_aircraft_that_stopped_reporting_is_forgotten():
    tracker = OrbitTracker()
    tanker = AircraftClassification(icao24="ae0001", category="military", is_military=True, is_tanker_or_isr=True, role="tanker")
    for icao24, ts in (("ae0001", 1_000_000.0), ("ae0002", 1_000_000.0 + ORBIT_WINDOW_SEC + 1)):
        tracker.observe(icao24=icao24, callsign=None, classification=tanker, lat=25.0, lon=55.0, heading_deg=90.0, ts=ts)
    assert list(tracker._tracks) == ["ae0002"]


def test_visits_older_than_the_routine_lookback_are_dropped():
    tracker = CorporateJetTracker()
    now = datetime(2026, 12, 5, tzinfo=timezone.utc)

    def visit(at):
        return JetArrivalEvent("abc123", "N1", "NVDA", 0.9, "KOMA", at, 41.3, -95.9, 100.0, 10.0)

    tracker.record_historical_visit(visit(now - timedelta(days=ROUTINE_LOOKBACK_DAYS + 1)))
    tracker.record_historical_visit(visit(now - timedelta(days=ROUTINE_LOOKBACK_DAYS)))
    tracker.evaluate_arrival(visit(now))
    assert [ev.arrived_at for ev in tracker._owner_history["NVDA"]] == [now - timedelta(days=ROUTINE_LOOKBACK_DAYS), now]
    assert len(tracker._airport_history["KOMA"]) == 2
