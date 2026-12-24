"""13 Dec 2026: one agent call in ten named an alert, and the confidence cap left nearly all of them on one number."""
import asyncio
from types import SimpleNamespace

from services.agents import prediction_scoring as ps


def test_a_call_keeps_the_days_alert_on_its_stock_and_what_it_stated(monkeypatch):
    async def _large(*a, **k):
        return True

    monkeypatch.setattr(ps, "is_large_cap", _large)
    written = []

    class _Db:
        async def query_one(self, sql, *args):
            if "FROM correlations" in sql:
                return {"id": "alert-1"} if args == ("AAPL",) else None
            return None

        async def execute(self, sql, *args):
            written.append((sql, args))

    class _Raw:
        async def get(self, key):
            return None

        async def set(self, key, value, **kw):
            return True

    class _Redis:
        raw = _Raw()

    class _Agent(ps.PredictionScoringMixin):
        name, db, redis, logger = "t", _Db(), _Redis(), SimpleNamespace(debug=lambda *a, **k: None, info=lambda *a, **k: None,
                                                                       warning=lambda *a, **k: None, error=lambda *a, **k: None)

        async def get_scorecard(self):
            return ps.AgentScorecard(agent_name="t", predictions_made=100, predictions_correct=44)

    asyncio.run(_Agent().record_prediction(ticker="AAPL", direction="up", conviction=0.9, entry_price=100.0))
    values = next(args for sql, args in written if sql == ps._INSERT_PENDING_SQL)
    by_name = dict(zip((c.strip() for c in ps._CALL_COLUMNS.split(",")), values))
    assert by_name["related_correlation_id"] == "alert-1" and by_name["correlation_id"] is None   # near it, not caused by it
    assert by_name["stated_confidence"] == 0.9 and by_name["confidence"] < 0.5                    # the cap still applies
    assert "PATTERN" in ps._RELATED_ALERT_SQL and len(ps._CALL_PARAMS.split(",")) == len(values) == 16   # 16 since 0145 added answered_by


def test_the_migration_only_adds_nullable_columns():
    from shared.db.migrate import MIGRATIONS

    step = next(m for m in MIGRATIONS if m["version"] == "0130_prediction_related_alert")
    assert step["sql"].count("ADD COLUMN IF NOT EXISTS") == 2 and "NOT NULL" not in step["sql"]


def test_every_insert_numbers_its_values_in_one_run():
    """The result columns were hard-numbered from $14, which collided with the two new call columns."""
    for sql in (ps._INSERT_PENDING_SQL, ps._INSERT_RESOLVED_SQL, ps._INSERT_RESOLVED_RULE_SQL):
        columns = sql[sql.index("(") + 1:sql.index(") VALUES")].split(",")
        values = sql[sql.index("VALUES (") + 8:sql.index(") ON CONFLICT")].replace("NOW()", "$0").split(",")
        numbers = [int(v.strip()[1:]) for v in values if v.strip() != "$0"]
        assert len(columns) == len(values) and numbers == list(range(1, len(numbers) + 1)), sql

