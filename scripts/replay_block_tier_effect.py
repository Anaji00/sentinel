"""A1: what the R3 block rescore (SCORE_CALIBRATION_V2) would do at the gates that read an equity_block score.
Registered 22 Nov 2026 in reports/Upgrade pre-registrations - 12 Nov.md ("A1: tier effect ..."). Read-only; nothing is written or switched on.

Run in a container, outside 22:00 to 06:00 UTC:
    docker cp scripts/replay_block_tier_effect.py sentinel-factor-model:/tmp/rbt.py
    docker cp scripts/replay_score_rescale.py sentinel-factor-model:/tmp/replay_score_rescale.py
    docker exec -w /app -e PYTHONPATH=/app:/tmp sentinel-factor-model python /tmp/rbt.py [days]
"""
import asyncio
import collections
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from replay_score_rescale import adv_before, load_bars, ts, verdict  # noqa: E402
from shared.db import get_timescale  # noqa: E402
from shared.utils import score_rescale as sc  # noqa: E402
from shared.utils.score_resolution import ALERT_CUTS  # noqa: E402

DEFAULT_GATE = 0.25
MOVE_SIGMA = 2.0
NON_ENGINE_PREFIXES = ("QUANT_", "HAWKES_")        # emitted by statistical engines, not by the score-gated rule loop


def rule_gates(rules: List[dict]) -> Dict[str, Tuple[float, float]]:
    """rule_id -> (trigger gate, lowest partner gate for equity_block). Partner gate falls back to the trigger gate."""
    out: Dict[str, Tuple[float, float]] = {}
    for r in rules:
        trig = float((r.get("conditions") or {}).get("min_anomaly", 0.0) or 0.0)
        partner = [float(c.get("min_anomaly", 0.0) or 0.0) for c in r.get("correlations") or []
                   if "equity_block" in (c.get("event_types") or [])]
        out[r["rule_id"]] = (trig, min(partner) if partner else trig)
    return out


async def main() -> None:
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    from services.correlation.main import SHIPPED_RULES
    gates = rule_gates(SHIPPED_RULES)
    db = await get_timescale()
    blocks = await db.query(
        "SELECT event_id::text AS id, upper(primary_entity_id) AS t, occurred_at AS at, anomaly_score AS s, "
        "(financial_data->>'notional_usd')::float AS n FROM events WHERE type = 'equity_block' AND anomaly_score IS NOT NULL "
        "AND primary_entity_id IS NOT NULL AND created_at > NOW() - ($1 || ' days')::interval", str(days + 2)) or []
    bars = await load_bars(db, sorted({b["t"] for b in blocks}), date.today() - timedelta(days=400), date.today())
    ev: Dict[str, Tuple[float, float, Optional[float]]] = {}        # id -> (old, new, outcome)
    for b in blocks:
        d = ts(b["at"]).date()
        old = float(b["s"])
        new = sc.block_score(old, b["n"], adv_before(bars, b["t"], d))
        t = bars.get(b["t"])
        out = sc.normalized_abs_move(t[0], t[1], d) if t else None
        ev[b["id"]] = (old, new, out)
    print(f"equity_block events {len(ev)} ({days} days + 2); with an outcome {sum(1 for v in ev.values() if v[2] is not None)}")
    print("counts at or above each cut (old, new):", {c: (sum(1 for v in ev.values() if v[0] >= c), sum(1 for v in ev.values() if v[1] >= c)) for c in ALERT_CUTS})

    # Bar 1 and 4: block level, at the modal gate
    g = DEFAULT_GATE
    moved = [(o, n) for o, n, m in ev.values() if m is not None and m >= MOVE_SIGMA and o >= g]
    keep1 = sum(1 for o, n in moved if n >= g) / len(moved) if moved else 0.0
    print(f"\n=== bars (gate {g}) ===")
    verdict("1 block retention: blocks that preceded a >=2 sigma move with old >= 0.25 keep new >= 0.25 (>= 90%)",
            f"{keep1:.1%} of {len(moved)}", bool(moved) and keep1 >= 0.90)
    base = [(n, m) for o, n, m in ev.values() if m is not None and o >= g]
    stay = [m >= MOVE_SIGMA for n, m in base if n >= g]
    drop = [m >= MOVE_SIGMA for n, m in base if n < g]
    r_stay = sum(stay) / len(stay) if stay else 0.0
    r_drop = sum(drop) / len(drop) if drop else 0.0
    verdict("4 selection: move rate among blocks that stay >= 0.25 is at least that among those that drop below",
            f"stay {r_stay:.1%} of {len(stay)}; drop {r_drop:.1%} of {len(drop)}", bool(stay) and bool(drop) and r_stay >= r_drop)

    # Not registered (information): the same two questions at the higher cuts the rescore actually moves events across.
    # The new score is never below 0.35, so the registered 0.25 gate cannot lose a block and bars 1 and 4 are weak tests of it.
    print("\n(information, not a bar) per cut c, blocks with old >= c: share of >=2 sigma moves kept at new >= c | move rate if kept vs dropped")
    for c in (0.5, 0.6, 0.7, 0.8):
        rows = [(n, m >= MOVE_SIGMA) for o, n, m in ev.values() if m is not None and o >= c]
        mv = [n for n, hit in rows if hit]
        k = [hit for n, hit in rows if n >= c]
        d = [hit for n, hit in rows if n < c]
        print(f"  c={c}: blocks {len(rows)}; moves kept {sum(1 for n in mv if n >= c) / max(1, len(mv)):.1%} of {len(mv)}; "
              f"move rate kept {sum(k) / max(1, len(k)):.1%} (n {len(k)}) vs dropped {sum(d) / max(1, len(d)):.1%} (n {len(d)})")

    # Bars 2 and 3: stored correlations
    cors = await db.query(
        "SELECT correlation_id::text AS id, rule_id, alert_tier AS tier, trigger_event_id::text AS trig, supporting_event_ids AS sup "
        "FROM correlations WHERE detected_at > NOW() - ($1 || ' days')::interval", str(days)) or []
    tier2 = [c for c in cors if (c["tier"] or 0) >= 2]
    print(f"\nstored correlations {len(cors)}; tier >= 2: {len(tier2)}; with an equity_block trigger: {sum(1 for c in cors if c['trig'] in ev)}")

    def lost(c) -> Optional[bool]:
        """None when the trigger is not a stored block; otherwise whether the rescore takes it under the rule's gate."""
        e = ev.get(c["trig"])
        if e is None:
            return None
        gate = gates.get(c["rule_id"], (DEFAULT_GATE, DEFAULT_GATE))[0]
        if e[0] < gate:
            return None                    # the old score would not have fired the rule either
        return e[1] < gate

    blk = [(c, lost(c)) for c in tier2 if lost(c) is not None]
    kept = sum(1 for _, l in blk if not l)
    verdict("2 alert-tier retention: tier >= 2 correlations with an equity_block trigger keep it above the rule gate (>= 90%)",
            f"{kept / len(blk):.1%} of {len(blk)}" if blk else "no rows", bool(blk) and kept / len(blk) >= 0.90)
    eng = [(c, l) for c, l in blk if not c["rule_id"].startswith(NON_ENGINE_PREFIXES)]
    if eng:
        print(f"   (information) excluding QUANT_ and HAWKES_ rules, which the score gate does not apply to: "
              f"{sum(1 for _, l in eng if not l) / len(eng):.1%} of {len(eng)}")
    n_lost = sum(1 for c in tier2 if lost(c))
    verdict("3 agent-input retention: tier >= 2 correlations (any trigger) not lost (>= 95%)",
            f"{1 - n_lost / len(tier2):.1%} not lost; {n_lost} of {len(tier2)} lost" if tier2 else "no rows", bool(tier2) and n_lost / len(tier2) <= 0.05)
    by_rule = collections.Counter(c["rule_id"] for c in tier2 if lost(c))
    print("   lost tier >= 2 correlations by rule:", dict(by_rule.most_common(6)))

    # Information: all tiers, thinning of supporters
    all_blk = [(c, lost(c)) for c in cors if lost(c) is not None]
    print(f"\n(information) all tiers: blocks as trigger {len(all_blk)}, lost {sum(1 for _, l in all_blk if l)} "
          f"({sum(1 for _, l in all_blk if l) / max(1, len(all_blk)):.1%})")
    thin = tot = all_gone = with_blk = 0
    for c in cors:
        sup = [ev[s] for s in (c["sup"] or []) if s in ev]
        if not sup:
            continue
        with_blk += 1
        pg = gates.get(c["rule_id"], (DEFAULT_GATE, DEFAULT_GATE))[1]
        ok_old = [e for e in sup if e[0] >= pg]
        ok_new = [e for e in sup if e[1] >= pg]
        tot += len(ok_old)
        thin += len(ok_old) - len(ok_new)
        all_gone += bool(ok_old) and not ok_new
    print(f"(information) correlations with stored block supporters {with_blk}: supporters at or above the partner gate {tot}, "
          f"lost {thin} ({thin / max(1, tot):.1%}); correlations that lose every such supporter {all_gone}")


if __name__ == "__main__":
    asyncio.run(main())
