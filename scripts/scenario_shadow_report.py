"""Read-only: the state of the scenario layer's shadow records. Counts, and each registered reading only once its size is reached.

  coverage       how many predictions could be settled before and after the futures, yields, dollar and coin rules, on every stored scenario
  macro          settled ones against how often the instrument makes that move anyway (registered: 200 over 20 starting days)
  probabilities  first written probabilities against settled hypotheses (registered: 200 over 20 days, after the verdict read)
  tracker        what the tracker's confirmations rested on, and, after the verdict read, whether they agree with settled prices
  headlines      expired signals looked up in headlines
  live           counts that show whether the 24 Dec changes work

The verdict read (reports/Scenario claims v2 and verdicts pre-registration - 4 Dec.md) happens once, at 100 hypotheses measured on both sides.
Until it has been done, anything that would show those verdicts early is refused; say it was done by adding verdicts-read.
Run: docker exec -i -w /app sentinel-reasoning python - < scripts/scenario_shadow_report.py"""
import asyncio
import json
import sys
from collections import Counter
from typing import Any, Dict, List

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import macro_claims, move_chance, reasoning_switches, scenario_claims, scenario_grading, scenario_labels  # noqa: E402

VERDICT_READ = 100
_CLAIMS = ("SELECT scenario_id::text AS scenario_id, n, text, unmeasurable, kind FROM scenario_claims WHERE version = $1")
_SCENARIOS = "SELECT scenario_id::text AS scenario_id, hypotheses FROM scenarios WHERE hypotheses IS NOT NULL"
_DAYS = ("SELECT symbol, day, close FROM (SELECT symbol, day, close FROM macro_daily_bars UNION ALL SELECT symbol, day, close FROM claim_daily_closes) c "
         "WHERE close > 0 AND day >= CURRENT_DATE - 60 ORDER BY symbol, day")
_MACRO = "SELECT polarity, status, move_chance, base_day FROM scenario_macro_claims WHERE version = $1"
_BOTH_SIDES = ("SELECT count(*) AS n FROM scenario_verdicts WHERE version = $1 AND verdict IN ('confirmed', 'ruled_out', 'mixed', 'neither')")
_PROBABILITIES = """
    SELECT s.created_at::date AS day, (s.initial_state->'probabilities'->>v.hypothesis)::float8 AS probability, v.verdict = 'confirmed' AS confirmed
    FROM scenario_verdicts v JOIN scenarios s ON s.scenario_id = v.scenario_id
    WHERE v.version = $1 AND v.verdict IN ('confirmed', 'ruled_out') AND s.initial_state IS NOT NULL
      AND COALESCE(s.research->'provenance'->'writer_switches' ? 'SCENARIO_ODDS_LAST', false) = $2      -- asked for the way they are asked for now
"""
_TRACKER = ("SELECT scenario_id::text AS scenario_id, status, confidence_history FROM scenarios WHERE confidence_history::text LIKE '%confirmed on H%'")
_AGREE = """
    SELECT lower(s.status) AS status, v.verdict, count(*) AS n FROM scenario_verdicts v JOIN scenarios s ON s.scenario_id = v.scenario_id
    WHERE v.version = $1 AND v.hypothesis = 0 AND lower(s.status) IN ('confirmed', 'denied') GROUP BY 1, 2 ORDER BY 1, 2
"""
_HEADLINES = "SELECT reading, count(*) AS n FROM scenario_signal_readings GROUP BY reading ORDER BY reading"
_LIVE = """
    SELECT (SELECT count(*) FROM scenarios WHERE created_at > NOW() - INTERVAL '24 hours') AS scenarios_24h,
           (SELECT count(*) FROM scenario_trails WHERE created_at > NOW() - INTERVAL '24 hours') AS trails_24h,
           (SELECT count(*) FROM scenario_macro_claims WHERE created_at > NOW() - INTERVAL '24 hours') AS macro_claims_24h,
           (SELECT count(DISTINCT symbol) FROM claim_daily_closes WHERE day >= CURRENT_DATE - 2) AS coins_with_recent_closes
"""


def _json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


async def coverage(db: Any) -> Dict[str, Any]:
    """Replays the new rules over the refused predictions of scenarios already stored. The level rule uses today's closes, so it is an estimate."""
    claims = await db.query(_CLAIMS, scenario_claims.version_in_use()) or []
    refused = {(r["scenario_id"], r["n"]) for r in claims if r["unmeasurable"] == scenario_claims.NO_STOCK}
    closes: Dict[str, List[tuple]] = {}
    for r in await db.query(_DAYS) or []:
        closes.setdefault(r["symbol"], []).append((r["day"], float(r["close"])))
    added, why = 0, Counter()
    for s in await db.query(_SCENARIOS) or []:
        for item in scenario_claims.signals_of(_json(s["hypotheses"]) or []):
            if (s["scenario_id"], item["n"]) not in refused:
                continue
            symbol = macro_claims.symbol_of(item["signal"].get("entity"))
            got = macro_claims.compile_claim(item, symbol, closes.get(symbol, [])) if symbol else {"kind": None, "unmeasurable": "names nothing with stored closes"}
            added += bool(got["kind"])
            why[got["unmeasurable"] or "settled by the new rules"] += 1
    before = sum(1 for r in claims if r["kind"])
    total = max(1, len(claims))
    return {"predictions": len(claims), "checkable_before": before, "share_before": round(before / total, 3), "checkable_after": before + added,
            "share_after": round((before + added) / total, 3), "refused_for_naming_no_stock": dict(why.most_common())}


async def macro(db: Any) -> Dict[str, Any]:
    rows = await db.query(_MACRO, macro_claims.VERSION) or []
    states = Counter(r["status"] for r in rows)
    settled = states.pop("met", 0) + states.pop("not_met", 0)       # apart, they would be the result before the registered size
    return {"by_state": {**states, "settled": settled}, "reading": move_chance.reading(rows)}


def rested_on(rows: List[Any]) -> Dict[str, Any]:
    """The confirmations made by the present matching rule: on which hypothesis, and on whether that pass found only signals that rule one out."""
    which, only_denials, total = Counter(), 0, 0
    for r in rows:
        for e in _json(r["confidence_history"]) or []:
            if not isinstance(e, dict) or e.get("rule") != scenario_labels.MATCH_RULE:
                continue
            note = next((n for n in e.get("notes") or [] if str(n).startswith("confirmed on H")), None)
            if note is None:
                continue
            total += 1
            which[str(note).split(":")[0].removeprefix("confirmed on ")] += 1
            found = [str(k) for k in e.get("counted") or []]
            only_denials += bool(found) and all(":deny:" in k for k in found)
    return {"confirmations": total, "by_hypothesis": dict(sorted(which.items())), "reached_by_ruling_out_a_rival": only_denials}


async def main(verdicts_read: bool) -> None:
    db = await get_timescale()
    both = int((await db.query(_BOTH_SIDES, scenario_claims.version_in_use()))[0]["n"])
    allowed = verdicts_read and both >= VERDICT_READ
    waiting = {"waiting_for": "the one verdict read", "hypotheses_measured_on_both_sides": both, "needed": VERDICT_READ}
    out: Dict[str, Any] = {"live": dict((await db.query(_LIVE))[0]), "coverage": await coverage(db), "macro": await macro(db)}
    out["probabilities"] = scenario_grading.grade_hypotheses(await db.query(_PROBABILITIES, scenario_claims.version_in_use(), reasoning_switches.on(reasoning_switches.ODDS_LAST)) or []) if allowed else waiting
    out["tracker"] = {**rested_on(await db.query(_TRACKER) or []),
                      "first_hypothesis_against_settled_prices": [dict(r) for r in await db.query(_AGREE, scenario_claims.version_in_use()) or []] if allowed else waiting}
    out["headlines"] = {r["reading"]: r["n"] for r in await db.query(_HEADLINES) or []}
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    asyncio.run(main("verdicts-read" in sys.argv[1:]))
