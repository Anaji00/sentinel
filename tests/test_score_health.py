"""Score health: constant, piled-up and ceiling-tied producers are flagged; healthy and thin ones are not."""
from shared.utils.score_health import KNOWN, MIN_EVENTS, check_all, check_producer


def _spread(n=300):
    return {round(i / n, 3): 1 for i in range(n)}


def test_a_spread_score_is_healthy_and_a_thin_one_is_not_judged():
    assert check_producer(_spread()) == []
    assert check_producer({0.5: MIN_EVENTS - 1}) == []


def test_constant_pileup_ceiling_and_range():
    assert "only 1 distinct" in check_producer({0.5: 400})[0]
    piled = _spread()
    piled[0.3] = 200
    assert "on one value, 0.300" in check_producer(piled)[0]
    tied = _spread()
    tied[0.995] = 20
    assert any("tied at 0.995" in p for p in check_producer(tied))
    broken = _spread()
    broken[1.2] = 5
    assert any("outside 0 to 1" in p for p in check_producer(broken))


def test_new_problems_come_first_and_known_ones_carry_their_reason():
    rows = [("headline", "alpaca_news", 0.5, 900), ("equity_block", "new_feed", 0.7, 200)]
    out = check_all(rows)
    assert [o["source"] for o in out] == ["new_feed", "alpaca_news"]
    assert out[0]["known"] is None and out[1]["known"] == KNOWN[("headline", "alpaca_news")]


def test_the_enrichment_loop_runs_it_and_warns_only_for_new_problems(caplog):
    import asyncio
    import logging

    from services.enrichment import main as enrichment

    class _Db:
        async def query(self, _sql):
            return [{"type": "headline", "source": "alpaca_news", "s": 0.5, "k": 900},
                    {"type": "equity_block", "source": "new_feed", "s": 0.7, "k": 200}]

    class _Broken:
        async def query(self, _sql):
            raise RuntimeError("down")

    records = []

    class _Catch(logging.Handler):
        def emit(self, record):
            records.append((record.levelno, record.getMessage()))

    handler = _Catch()
    enrichment.logger.addHandler(handler)
    try:
        asyncio.run(enrichment._report_score_health(_Db()))
        asyncio.run(enrichment._report_score_health(_Broken()))              # counted, never raises
    finally:
        enrichment.logger.removeHandler(handler)
    warnings = [m for lvl, m in records if lvl == logging.WARNING and m.startswith("Score health")]
    assert len(warnings) == 1 and "new_feed" in warnings[0]
    assert any("1 new problem feed(s), 1 known" in m for _, m in records)
    import inspect
    # Updated deliberately (Wave 4): _score_diversity_loop passes redis_client so checked_feeds & health persist to SCORE_HEALTH_KEY.
    assert "await _report_score_health(timescale, redis_client)" in inspect.getsource(enrichment._score_diversity_loop)
