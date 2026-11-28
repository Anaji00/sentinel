"""Diagnostic for A1 (22 Nov): move rate (normalised 5-session outcome >= 2) of equity blocks kept at new >= 0.5 against dropped, by half-month.
Read-only. Run like scripts/replay_block_tier_effect.py (needs scripts/replay_score_rescale.py beside it)."""
import asyncio, sys
from datetime import date, timedelta
sys.path.insert(0,'/tmp')
from replay_score_rescale import adv_before, load_bars, ts
from shared.db import get_timescale
from shared.utils import score_rescale as sc
async def main():
    db = await get_timescale()
    blocks = await db.query("SELECT upper(primary_entity_id) t, occurred_at at, anomaly_score s, (financial_data->>'notional_usd')::float n, source FROM events WHERE type='equity_block' AND anomaly_score IS NOT NULL AND primary_entity_id IS NOT NULL AND created_at>NOW()-interval '90 days'")
    bars = await load_bars(db, sorted({b['t'] for b in blocks}), date.today()-timedelta(days=400), date.today())
    rows=[]
    for b in blocks:
        d=ts(b['at']).date(); t=bars.get(b['t'])
        m=sc.normalized_abs_move(t[0],t[1],d) if t else None
        adv=adv_before(bars,b['t'],d)
        if m is None or not adv or not b['n']: continue
        rows.append((float(b['s']), sc.block_score(float(b['s']),b['n'],adv), m, b['n']/adv, d, b['source']))
    import collections
    per=collections.defaultdict(lambda:[[0,0],[0,0]])
    for o,n,m,p,d,src in rows:
        k=(d.year,d.month,'H1' if d.day<=15 else 'H2')
        per[k][0 if n>=0.5 else 1][0]+=1; per[k][0 if n>=0.5 else 1][1]+= m>=2
    for k,v in sorted(per.items()):
        print(k, f"kept>=0.5 n={v[0][0]} hit={v[0][1]/max(1,v[0][0]):.1%} | dropped n={v[1][0]} hit={v[1][1]/max(1,v[1][0]):.1%}")
asyncio.run(main())
