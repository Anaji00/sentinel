"""Owner, 5 Dec 2026 (reports/Correlation layer investigation - 5 Dec.md): a forecast with no instrument is recorded without alerting, and statistical discovery names a symbol as having no history only when it has none."""
import asyncio
from pathlib import Path

from services.correlation.statistical_discovery import StatisticalDiscoveryEngine

ROOT = Path(__file__).resolve().parent.parent


def test_block_and_options_convergence_still_alerts():
    """Demoted for a few hours on 5 Dec and restored the same day on the owner's word: keep the alert, make it carry its links."""
    src = (ROOT / "services/correlation/main.py").read_text(encoding="utf-8")
    rule = src.split('"rule_id": "rule_financial_block_volume_spike"')[1].split('"rule_id":')[0]
    assert '"alert_tier": "ELEVATED"' in rule
    assert "theme_watch.annotate(cluster)" in src


def test_the_hawkes_forecast_does_not_alert():
    src = (ROOT / "services/correlation/main.py").read_text(encoding="utf-8")
    block = src.split('rule_id="HAWKES_EXCITATION"')[1][:3000]
    assert "alert_tier=AlertTier.WATCH," in block and 'primary_entity_id="HAWKES"' in block


class _Db:
    def __init__(self, have, fail=False):
        self.have, self.fail, self.asked = set(have), fail, None

    async def query(self, sql, tickers):
        if self.fail:
            raise OSError("down")
        self.asked = list(tickers)
        return [{"ticker": t} for t in tickers if t in self.have]


def _engine(db):
    e = StatisticalDiscoveryEngine.__new__(StatisticalDiscoveryEngine)
    e.db = db
    return e


def test_only_symbols_with_no_bar_at_all_are_named():
    db = _Db({"XOM", "CVX"})
    assert asyncio.run(_engine(db)._without_any_bar({"XOM", "CVX", "DXY", "TNX"})) == ["DXY", "TNX"]
    assert db.asked == ["CVX", "DXY", "TNX", "XOM"]
    assert asyncio.run(_engine(db)._without_any_bar(set())) == []
    assert asyncio.run(_engine(_Db(set(), fail=True))._without_any_bar({"DXY"})) == [], "an unreadable store accuses nothing"
