"""
services/reasoning/scenario_research.py

What follows a scenario once it is saved and sent (30 Nov 2026), in this order and in one background task:
  1. the research pack (no model);
  2. its signals compiled into claims that stored data can settle (rules; at most one hosted call for the sentences rules cannot place);
  3. for an unusual move with headlines, one hosted call naming the cause, kept only if its quote is in the headline;
  4. how often each of those moves happens by itself, and which evidence each statement stands on (no model; record only);
  5. on a few scenarios a day, a record-only second draft written WITH the pack, to measure whether the writer should be given it
     (reports/Pack-fed writer and claims pre-registration - 30 Nov.md).

Every model call here: hosted models only (a local stand-in would be a different series), a daily cap, a check that the hosted quota has
room to spare for the main writer, one attempt, and nothing else waits on it. Another part, the claim checker, runs on a timer.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional
from zoneinfo import ZoneInfo

from shared.utils import evidence_trail, fact_check, hosted_llm, move_cause, move_chance
from shared.utils import scenario_claims as sc
from shared.utils.market_session import _is_half_day, _is_market_holiday
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.scenario_sources import BREAKING_RULE_ID
from services.reasoning import research_pack_builder, shadow_settle

logger = logging.getLogger("reasoning.scenario_research")

NEW_YORK = ZoneInfo("America/New_York")
MODEL_ENV, DEFAULT_MODEL = "SCENARIO_RESEARCH_MODEL", "groq/openai/gpt-oss-120b"
CAPS = {"claim_labels": ("SCENARIO_CLAIM_LABEL_DAILY_CAP", 12), "move_cause": ("SCENARIO_CAUSE_DAILY_CAP", 6),
        "pack_shadow": ("SCENARIO_PACK_SHADOW_DAILY_CAP", 3), "headline_settle": (shadow_settle.CAP_ENV, 0)}
QUOTA_LEFT_FOR_WRITER = 0.4             # these calls only use a hosted limit below 60%
# These run seconds after the writer, in the minute whose allowance it has just used: on the first live scenario (30 Nov, 07:04) the
# cause finder and the second draft were both refused, as they would have been nearly every time. Nothing waits on them, so they look
# again after the minute has moved on, a few times at most. No call is made while waiting.
QUOTA_LOOKS = 4
QUOTA_LOOK_APART_SEC = 75
SHADOW_PROMPT_VERSION = 1
# The two instructions the weak signals were traced to (30 Nov), as (the live prompt's text, the text the record-only draft gets instead).
# The live prompt is not changed until the comparison says so.
REVISED_DIRECTIVES = (
    ("- Prioritize cross-domain convergence (e.g. maritime AIS dark + insider options sweep + cyber CVE).",
     "- Name a cause (insider activity, manipulation, a deal, an attack) only when the SIGNAL section or the calculated data shows evidence "
     "of it. Without such evidence, say what is not known."),
    ("- Ensure watch/deny signals specify concrete, observable events (entities, tickers, MMSI, locations, thresholds).",
     "- Ensure watch/deny signals specify concrete, observable events (entities, tickers, MMSI, locations, thresholds).\n"
     "- For a stock, write the observable as a few plain words (price rise, price drop, price move, trading volume spike, files an 8-K) and put "
     "the number only in threshold and unit. A price threshold smaller than the stock's usual range, given below, would be met by chance: "
     "do not use one."),
)


def revised_system(prompt: str) -> str:
    """The live system prompt with those two replaced. Raises if either is no longer there, so the comparison cannot silently test nothing."""
    for old, new in REVISED_DIRECTIVES:
        if prompt.count(old) != 1:
            raise ValueError("the live prompt no longer holds a directive the comparison replaces")
        prompt = prompt.replace(old, new)
    return prompt
CHECK_EVERY_SEC = 6 * 3600
HEADLINE_DAYS = 6

_INSERT_CLAIM_SQL = """
    INSERT INTO scenario_claims (scenario_id, n, hypothesis, polarity, ticker, text, kind, form, threshold, bound, threshold_from, negated,
        sessions, compiled_by, unmeasurable, version, base_day, status)
    VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17::date, $18)
    ON CONFLICT (scenario_id, n) DO NOTHING
"""
_HEADLINES_SQL = ("SELECT headline, url, created_at FROM stock_news WHERE $1 = ANY(symbols) AND created_at > $2::timestamptz "
                  "ORDER BY cardinality(symbols), created_at DESC LIMIT $3")
_SAVE_TRAIL_SQL = "INSERT INTO scenario_trails (scenario_id, trail) VALUES ($1::uuid, $2) ON CONFLICT (scenario_id) DO NOTHING"
_SAVE_PACK_SQL = "UPDATE scenarios SET research = $2 WHERE scenario_id = $1::uuid"
_SHADOW_SQL = """
    INSERT INTO scenario_pack_shadow (scenario_id, model, prompt_version, output, written_numbers, written_unsupported, shadow_numbers,
        shadow_unsupported, written_signals, written_checkable, shadow_signals, shadow_checkable, written_unfounded_causes,
        shadow_unfounded_causes, written_within_noise, written_price_claims, shadow_within_noise, shadow_price_claims)
    VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18) ON CONFLICT (scenario_id) DO NOTHING
"""
_OPEN_SQL = ("SELECT scenario_id::text AS scenario_id, n, ticker, kind, form, threshold, bound, negated, sessions, base_day FROM scenario_claims "
             "WHERE status = 'open' ORDER BY base_day LIMIT 2000")
_BARS_SQL = ("SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day")
_FILINGS_SQL = ("SELECT upper(coalesce(filing_data->>'ticker', primary_entity_id)) AS ticker, filing_data->>'form_type' AS form, occurred_at FROM events "
                "WHERE type = 'filing' AND occurred_at > $2::timestamptz AND upper(coalesce(filing_data->>'ticker', primary_entity_id)) = ANY($1::text[])")
_SETTLE_SQL = ("UPDATE scenario_claims SET status = $3, observed = $4, decided_on = $5::date, checked_at = NOW() "
               "WHERE scenario_id = $1::uuid AND n = $2 AND status = 'open'")


# Only hypotheses with nothing left open; the limit is on hypotheses so that none is read in part.
_UNJUDGED_SQL = """
    WITH due AS (
        SELECT c.scenario_id, c.hypothesis FROM scenario_claims c
        WHERE c.version = $1 AND NOT EXISTS (
            SELECT 1 FROM scenario_verdicts v WHERE v.scenario_id = c.scenario_id AND v.hypothesis = c.hypothesis)
        GROUP BY c.scenario_id, c.hypothesis HAVING count(*) FILTER (WHERE c.status = 'open') = 0 LIMIT 500)
    SELECT c.scenario_id::text AS scenario_id, c.hypothesis, c.polarity, c.status FROM scenario_claims c
    JOIN due USING (scenario_id, hypothesis)
"""
_VERDICT_SQL = """
    INSERT INTO scenario_verdicts (scenario_id, hypothesis, version, verdict, confirm_met, confirm_total, deny_met, deny_total)
    VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (scenario_id, hypothesis) DO NOTHING
"""

_UNPLACED_SQL = """
    SELECT scenario_id::text AS scenario_id, n, ticker, kind, form, threshold, bound, negated, sessions, base_day FROM scenario_claims
    WHERE version = ANY($1::int[]) AND kind = ANY($2::text[]) AND move_chance_version IS DISTINCT FROM $3
    ORDER BY base_day DESC, scenario_id, n LIMIT $4
"""
_CHANCE_SQL = ("UPDATE scenario_claims SET move_chance = $3, move_chance_plain = $4, move_chance_windows = $5, move_chance_version = $6 "
               "WHERE scenario_id = $1::uuid AND n = $2")
_PAST_BARS_SQL = ("SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day < $3::date AND close > 0 "
                  "ORDER BY ticker, day")
CHANCE_BATCH = 200
CHANCE_BATCHES = 10             # a pass: the claims stored before this record existed are filled in over the first passes
CHANCE_HISTORY_DAYS = 450       # a year of windows, the longest claim and the sessions before the first of them


def _day(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def claim_base_session(now: datetime) -> date:
    """The first New York session to close after `now`: where a claim's measurement starts, so that nothing already traded can settle it
    (until 4 Dec 2026 it was the last finished session, and the day under way counted)."""
    local = now.astimezone(NEW_YORK)
    day = local.date()
    if local.hour >= (13 if _is_half_day(day) else 16):
        day += timedelta(days=1)
    while day.weekday() >= 5 or _is_market_holiday(day):
        day += timedelta(days=1)
    return day


async def may_call(redis: Any, use: str, wait: Callable[[float], Awaitable[None]] = asyncio.sleep) -> Optional[str]:
    """The hosted model to use, or None with the reason counted: not hosted, no spare quota, or today's cap reached."""
    model = os.getenv(MODEL_ENV, DEFAULT_MODEL)
    if not hosted_llm.is_hosted(model):
        dropped(f"reasoning.scenario_research.{use}_not_hosted", f"{model} is not a hosted model", logger)
        return None
    raw = getattr(redis, "raw", redis)
    try:
        for look in range(1, QUOTA_LOOKS + 1):
            if await hosted_llm.has_capacity(raw, model, tokens=2000, reserve=QUOTA_LEFT_FOR_WRITER):
                break
            if look == QUOTA_LOOKS:
                dropped(f"reasoning.scenario_research.{use}_no_spare_quota", "left for the scenario writer", logger)
                return None
            await wait(QUOTA_LOOK_APART_SEC)
        env, default = CAPS[use]
        key = f"sentinel:scenario_research:{use}:{datetime.now(timezone.utc).date().isoformat()}"
        used = int(await raw.incr(key))
        await raw.expire(key, 172800)
        if used > int(os.getenv(env, str(default))):
            dropped(f"reasoning.scenario_research.{use}_daily_cap", "today's cap is used up", logger)
            return None
    except Exception as exc:
        swallowed(f"reasoning.scenario_research.{use}_admission", exc, logger)
        return None
    return model


async def _ask(redis: Any, session: Any, model: str, system: str, user: str, schema: Any, tokens: int) -> Any:
    from shared.utils.ollama import OllamaClient

    client = OllamaClient(session, model=model, redis_client=redis, service_name="scenario_research")
    if client.is_circuit_open(model):                     # that path would pick a local stand-in
        raise RuntimeError(f"the circuit for {model} is open")
    return await client.infer(system, user, schema, temperature=0.0, max_retries=1, model=model, num_predict=tokens)


async def compile_claims(db: Any, redis: Any, session: Any, scenario: Any, pack: Mapping[str, Any], base_day: date) -> List[Dict[str, Any]]:
    """Stores one row per signal. A signal naming a stock the pack does not cover is looked up for prices first."""
    items = sc.signals_of([h if isinstance(h, Mapping) else h.model_dump() for h in scenario.hypotheses])
    priced: Dict[str, Optional[float]] = {s["ticker"]: (s["price"] or {}).get("usual_daily_move")
                                          for s in pack.get("stocks") or [] if s.get("price")}
    unknown = sorted({str(i["signal"].get("entity") or "").strip().upper() for i in items} - set(priced) - {""})
    unknown = [t for t in unknown if research_pack_builder.clean_ticker(t)]
    if unknown:
        rows = await db.query("SELECT DISTINCT ticker FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 15", unknown) or []
        priced.update({r["ticker"]: None for r in rows})
    directed = sc.version_in_use() == sc.DIRECTED
    claims = [sc.compile_claim(i, priced, directed=directed) for i in items]
    waiting = [c for c in claims if sc.needs_model(c)]
    if waiting and (model := await may_call(redis, "claim_labels")):
        try:
            answer = await _ask(redis, session, model, sc.SYSTEM, sc.label_prompt(waiting), sc.KindAnswers, 1200)
            named = {a.n: a.kind for a in answer.answers}
            wanted = {c["n"] for c in waiting}
            claims = [sc.compile_claim(items[c["n"]], priced, model_kind=named.get(c["n"]), directed=directed) if c["n"] in wanted else c for c in claims]
        except Exception as exc:
            swallowed("reasoning.scenario_research.claim_labels", exc, logger)
    for c in claims:
        await db.execute(_INSERT_CLAIM_SQL, str(scenario.scenario_id), c["n"], c["hypothesis"], c["polarity"], c["ticker"], c["text"], c["kind"],
                         c["form"], c["threshold"], c["bound"], c["threshold_from"], bool(c["negated"]), c["sessions"], c["compiled_by"],
                         c["unmeasurable"], c["version"], base_day, "open" if c["kind"] else "unmeasurable")
    return claims


async def find_cause(db: Any, redis: Any, session: Any, scenario: Any, pack: Dict[str, Any], now: datetime) -> Optional[Dict[str, Any]]:
    """For the first stock of the pack with an unusual move and headlines. Adds `causes` to the stored pack."""
    for stock in pack.get("stocks") or []:
        price = stock.get("price") or {}
        move = (price.get("moves") or {}).get("5d")
        if not price.get("five_day_move_unusual") or price.get("stale") or move is None:
            continue
        headlines = await db.query(_HEADLINES_SQL, stock["ticker"], now - timedelta(days=HEADLINE_DAYS), move_cause.MAX_HEADLINES) or []
        if not headlines:
            continue
        model = await may_call(redis, "move_cause")
        if not model:
            return None
        try:
            answer = await _ask(redis, session, model, move_cause.SYSTEM, move_cause.prompt(stock["ticker"], move, headlines), move_cause.Cause, 800)
        except Exception as exc:
            swallowed("reasoning.scenario_research.move_cause", exc, logger, detail=stock["ticker"])
            return None
        cause = {"ticker": stock["ticker"], "move_5d": move, "model": model, **move_cause.checked(answer, headlines, move)}
        if cause["status"] == "rejected":
            dropped("reasoning.scenario_research.cause_quote_not_found", "the quoted words are not in the headline named", logger, detail=stock["ticker"])
        elif cause["status"] == "against_the_move":
            dropped("reasoning.scenario_research.cause_against_the_move", "that kind of cause does not explain a move this way", logger,
                    variant=str(cause["kind"]), detail=stock["ticker"])
        pack["causes"] = [cause]
        await db.execute(_SAVE_PACK_SQL, str(scenario.scenario_id), pack)
        return cause
    return None


def pack_prompt(user_prompt: str, pack: Mapping[str, Any]) -> str:
    """The writer's own prompt with the pack's statements added, and nothing else changed."""
    lines = list(pack.get("findings") or [])[:12]
    for s in (pack.get("stocks") or [])[:6]:
        p = s.get("price")
        if p:
            lines.append(f"{s['ticker']}: usually moves {p['usual_daily_move'] * 100:.1f}% a day; over 5 sessions a move beyond "
                         f"{p['usual_range_5d']['move'] * 100:.1f}% would be unusual for it.")
    return (user_prompt + "\n\n=== CALCULATED FROM STORED DATA (facts you may cite) ===\n" + "\n".join(f"- {line}" for line in lines)
            + "\nSet signal thresholds that this data makes meaningful.")


def _numbers(text: str, source: str) -> tuple:
    report = fact_check.check(text, source)
    return report.numbers_checked, len(report.unsupported_numbers)


async def pack_shadow(db: Any, redis: Any, generator: Any, cluster: Any, context: Mapping[str, Any], patterns: Any, scenario: Any,
                      pack: Mapping[str, Any], written_claims: List[Dict[str, Any]]) -> bool:
    """A second draft with the pack, stored beside the first and shown to nobody. True when stored."""
    if not pack.get("findings") or getattr(cluster, "rule_id", "") in ("USER_SCENARIO_REQUEST", "ANALYST_REQUEST", BREAKING_RULE_ID):
        return False                                    # breaking stories came after the comparison was registered
    if str(getattr(generator, "model", "")) != os.getenv(MODEL_ENV, DEFAULT_MODEL):
        return False                                    # only the same model may be compared with the scenario that was published
    model = await may_call(redis, "pack_shadow")
    if not model:
        return False
    from services.reasoning.scenario_generator import SCENARIO_TOKEN_BUDGET, _scenario_body_text, writer_schema, writer_system

    try:
        ids = [e for e in [cluster.trigger_event_id, *cluster.supporting_event_ids] if e]
        base = generator._build_user_prompt(cluster, context, patterns, await generator._fetch_events(ids))
        source = pack_prompt(base, pack)
        draft = await _ask(redis, generator._get_session(), model, revised_system(writer_system()), source, writer_schema(),
                           SCENARIO_TOKEN_BUDGET)
        written = [h if isinstance(h, Mapping) else h.model_dump() for h in scenario.hypotheses]
        shadow = [h.model_dump() for h in draft.hypotheses]
        priced = {s["ticker"]: s["price"]["usual_daily_move"] for s in pack.get("stocks") or [] if s.get("price")}
        shadow_claims = [sc.compile_claim(i, priced) for i in sc.signals_of(shadow)]
        by_rules = [sc.compile_claim(i, priced) for i in sc.signals_of(written)]   # both by rules alone, so neither gets a model's help
        written_text = " ".join([scenario.confidence_rationale or "", *(str(h.get("mechanism", "")) for h in written)])
        # Each draft's numbers are checked against what its writer was shown.
        wn, wu = _numbers(written_text, base)
        sn, su = _numbers(f"{draft.confidence_rationale} {_scenario_body_text(draft)}", source)
        written_all = f"{scenario.headline} {written_text} {json.dumps(written, default=str)}"
        shadow_all = f"{draft.headline} {draft.model_dump_json()}"
        (ws, wc), (ss, sc_n) = sc.within_noise(by_rules, priced), sc.within_noise(shadow_claims, priced)
        await db.execute(_SHADOW_SQL, str(scenario.scenario_id), model, SHADOW_PROMPT_VERSION, draft.model_dump(), wn, wu, sn, su, len(by_rules),
                         sum(1 for c in by_rules if c["kind"]), len(shadow_claims), sum(1 for c in shadow_claims if c["kind"]),
                         len(sc.causes_without_evidence(written_all, base)), len(sc.causes_without_evidence(shadow_all, source.split("=== CALCULATED")[0]
                         + "\n".join(pack.get("findings") or []))), ws, wc, ss, sc_n)
    except Exception as exc:
        swallowed("reasoning.scenario_research.pack_shadow", exc, logger)
        return False
    return True


async def follow_up(db: Any, redis: Any, generator: Any, cluster: Any, context: Mapping[str, Any], patterns: Any, scenario: Any) -> None:
    """Everything that follows a saved scenario. Each step fails on its own; none touches the scenario's text or confidence."""
    now = datetime.now(timezone.utc)
    try:
        await record_trail(db, cluster, context, scenario)
    except Exception as exc:
        dropped("reasoning.scenario_research.trail_not_stored", f"{type(exc).__name__}: {exc}", logger, detail=str(scenario.scenario_id))
    try:
        pack = await research_pack_builder.build_for(db, redis, cluster, scenario, now)
        await db.execute(_SAVE_PACK_SQL, str(scenario.scenario_id), pack)
    except Exception as exc:
        dropped("reasoning.research_pack.not_stored", f"{type(exc).__name__}: {exc}", logger, detail=str(scenario.scenario_id))
        return
    session = generator._get_session()
    claims: List[Dict[str, Any]] = []
    try:
        claims = await compile_claims(db, redis, session, scenario, pack, claim_base_session(now))
    except Exception as exc:
        dropped("reasoning.scenario_research.claims_not_stored", f"{type(exc).__name__}: {exc}", logger, detail=str(scenario.scenario_id))
    try:
        await shadow_settle.record_macro_claims(db, scenario, claims, now)
    except Exception as exc:
        dropped("reasoning.scenario_research.macro_claims_not_stored", f"{type(exc).__name__}: {exc}", logger, detail=str(scenario.scenario_id))
    try:
        await record_move_chances(db)
    except Exception as exc:
        swallowed("reasoning.scenario_research.move_chance", exc, logger)
    try:
        await find_cause(db, redis, session, scenario, pack, now)
    except Exception as exc:
        swallowed("reasoning.scenario_research.move_cause_step", exc, logger)
    await pack_shadow(db, redis, generator, cluster, context, patterns, scenario, pack, claims)
    logger.info("Scenario %s research: %s finding(s), %s of %s signal(s) checkable.", scenario.scenario_id, len(pack["findings"]),
                sum(1 for c in claims if c.get("kind")), len(claims))


async def check_claims(db: Any, now: Optional[datetime] = None) -> Dict[str, int]:
    """Settles every open claim the stored data can now settle."""
    now = now or datetime.now(timezone.utc)
    rows = await db.query(_OPEN_SQL) or []
    counts = {"open": 0, "met": 0, "not_met": 0, "no_data": 0}
    if not rows:
        return counts
    tickers = sorted({r["ticker"] for r in rows if r["ticker"]})
    start = min(_day(r["base_day"]) for r in rows)
    bars: Dict[str, List[tuple]] = {}
    for r in await db.query(_BARS_SQL, [*tickers, "SPY"], start - timedelta(days=45)) or []:
        bars.setdefault(r["ticker"], []).append((_day(r["day"]), float(r["close"]), None if r["volume"] is None else float(r["volume"])))
    market_days = [d for d, _, _ in bars.get("SPY", [])]
    filings: Dict[str, List[tuple]] = {}
    if any(r["kind"] == sc.FILING for r in rows):
        since = datetime.combine(start, datetime.min.time(), tzinfo=timezone.utc)
        for r in await db.query(_FILINGS_SQL, tickers, since) or []:
            when = r["occurred_at"] if isinstance(r["occurred_at"], datetime) else datetime.fromisoformat(str(r["occurred_at"]))
            filings.setdefault(r["ticker"], []).append((when.astimezone(NEW_YORK).date(), str(r["form"] or "")))
    for r in rows:
        verdict = sc.judge(r, _day(r["base_day"]), bars.get(r["ticker"], []), market_days, filings.get(r["ticker"], []))
        # Data that is merely late stays open until a few sessions past the claim's end.
        if verdict["status"] == "no_data" and len([d for d in market_days if d > _day(r["base_day"])]) < int(r["sessions"]) + 3:
            verdict = {"status": "open", "observed": None, "decided_on": None}
        counts[verdict["status"]] += 1
        if verdict["status"] != "open":
            await db.execute(_SETTLE_SQL, r["scenario_id"], r["n"], verdict["status"], verdict["observed"], verdict["decided_on"])
    return counts


async def record_move_chances(db: Any) -> int:
    """Stores, for each claim that has none, how often its stock makes that move by itself. Record only, and never the claim's status."""
    done = 0
    for _ in range(CHANCE_BATCHES):
        rows = await db.query(_UNPLACED_SQL, list(sc.VERSIONS), list(move_chance.KINDS), move_chance.VERSION, CHANCE_BATCH) or []
        if not rows:
            break
        first, last = min(_day(r["base_day"]) for r in rows), max(_day(r["base_day"]) for r in rows)
        bars: Dict[str, List[tuple]] = {}
        for r in await db.query(_PAST_BARS_SQL, sorted({r["ticker"] for r in rows} | {"SPY"}), first - timedelta(days=CHANCE_HISTORY_DAYS), last) or []:
            bars.setdefault(r["ticker"], []).append((_day(r["day"]), float(r["close"]), None if r["volume"] is None else float(r["volume"])))
        market_days = [d for d, _, _ in bars.get("SPY", [])]
        if not market_days:
            dropped("reasoning.scenario_research.move_chance_no_calendar", "no market closes are stored to replay a claim over", logger)
            break
        found = await asyncio.to_thread(lambda: [move_chance.chance(r, _day(r["base_day"]), bars.get(r["ticker"], []), market_days) for r in rows])
        for r, got in zip(rows, found):
            await db.execute(_CHANCE_SQL, r["scenario_id"], r["n"], got["share"], got["plain"], got["windows"], move_chance.VERSION)
        done += len(rows)
        if len(rows) < CHANCE_BATCH:
            break
    return done


async def record_trail(db: Any, cluster: Any, context: Mapping[str, Any], scenario: Any) -> Optional[Dict[str, Any]]:
    """Stores which evidence line each statement of the scenario stands on (shared/utils/evidence_trail.py)."""
    prompt = context.get("writer_prompt")
    if not prompt:
        dropped("reasoning.scenario_research.trail_without_prompt", "the writer's prompt was not kept", logger, detail=str(scenario.scenario_id))
        return None
    names = [cluster.primary_entity_id, cluster.primary_entity_name, *(cluster.entity_ids or []), *(cluster.entity_names or []),
             *(context.get("exposed_tickers") or [])]
    trail = await asyncio.to_thread(evidence_trail.build, scenario, prompt, context.get("event_rows") or {}, [n for n in names if n],
                                    context.get("writer_citations"))
    unknown = sum(len(c["unknown"]) for c in trail.get("writer_citations") or [])
    if unknown:
        dropped("reasoning.scenario_research.cited_no_such_line", "the writer cited an evidence line it was not shown", logger, detail=str(unknown))
    await db.execute(_SAVE_TRAIL_SQL, str(scenario.scenario_id), trail)
    return trail


async def record_verdicts(db: Any) -> Dict[str, int]:
    """Stores the verdict of every hypothesis whose claims have all been settled. Record only: no scenario's status or confidence changes."""
    grouped: Dict[tuple, List[Mapping[str, Any]]] = {}
    versions: Dict[tuple, int] = {}
    for version in sc.VERSIONS:
        for r in await db.query(_UNJUDGED_SQL, version) or []:
            key = (r["scenario_id"], r["hypothesis"])
            versions[key] = version
            grouped.setdefault(key, []).append(r)
    counts: Dict[str, int] = {}
    for (scenario_id, hypothesis), claims in grouped.items():
        got = sc.hypothesis_verdict(claims)
        if got is None:
            continue
        await db.execute(_VERDICT_SQL, scenario_id, hypothesis, versions[(scenario_id, hypothesis)], got["verdict"], got["confirm_met"], got["confirm_total"],
                         got["deny_met"], got["deny_total"])
        counts[got["verdict"]] = counts.get(got["verdict"], 0) + 1
    return counts


async def claim_check_loop(db: Any, redis: Any = None) -> None:
    await asyncio.sleep(120)
    while True:
        try:
            counts = await check_claims(db)
            if sum(counts.values()):
                # Read on 31 Dec 2026 as "none has ever settled": it counts this pass alone.
                logger.info("Scenario claims checked: %d settled in this pass, %d still inside their time window", sum(counts.values()) - counts["open"], counts["open"])
            verdicts = await record_verdicts(db)
            if verdicts:
                logger.info("Scenario hypotheses judged: %s", verdicts)
        except Exception as exc:
            swallowed("reasoning.scenario_research.claim_check", exc, logger)
        try:
            placed = await record_move_chances(db)
            if placed:
                logger.info("Scenario claims given a chance rate: %s", placed)
        except Exception as exc:
            swallowed("reasoning.scenario_research.move_chance", exc, logger)
        try:
            await shadow_settle.refresh_coins(db)
            shadow = await shadow_settle.check_macro_claims(db)
            if shadow:
                logger.info("Scenario signals on futures, yields, the dollar and coins checked: %s", shadow)
        except Exception as exc:
            swallowed("reasoning.scenario_research.macro_claims", exc, logger)
        try:
            readings = await shadow_settle.read_headlines(db, redis, may_call, _ask)
            if readings:
                logger.info("Expired scenario signals looked up in headlines: %s", readings)
        except Exception as exc:
            swallowed("reasoning.scenario_research.headline_settle", exc, logger)
        await asyncio.sleep(CHECK_EVERY_SEC)


__all__ = ["check_claims", "claim_base_session", "claim_check_loop", "compile_claims", "find_cause", "follow_up", "may_call", "pack_prompt",
           "pack_shadow", "record_move_chances", "record_trail", "record_verdicts"]
