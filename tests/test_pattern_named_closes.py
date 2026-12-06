"""A pattern may read prices for the stocks its rows name, beyond the liquid universe; each is asked for once."""
import asyncio
from datetime import date

from tests.test_pattern_runner import _Producer, _Redis, _Store, _runner


class _Db:
    def __init__(self):
        self.asked = []

    async def query(self, sql, *args):
        if "FROM daily_bars" in sql:
            self.asked.append(list(args[0]))
            return [{"ticker": t, "day": date(2026, 10, 1), "close": 5.0} for t in args[0] if t == "SMALL"]
        return []


def test_named_stocks_are_priced_and_not_asked_for_again():
    m, db = _runner(), _Db()
    r = m.Runner(db, _Redis(), _Store(), _Producer())
    r._closes, r._asked = (date(2026, 10, 2), {"SPY": {}}), {"SPY"}
    rows = {"a": [{"t": "SMALL"}, {"ticker": "NOBARS"}, {"t": "not a ticker"}]}
    got = asyncio.run(r._with_named(r._closes[1], rows))
    assert "SMALL" in got and "SMALL" in r._closes[1]
    reads = len(db.asked)
    asyncio.run(r._with_named(r._closes[1], rows))
    assert len(db.asked) == reads
