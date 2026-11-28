"""Coverage probe for Alpaca's free option data (shared/utils/option_surface_alpaca.py). Read-only: GET requests only, nothing stored.
Prints, per name, how many contracts out to 45 days have open interest, a usable quote and a solvable volatility, and the summary.

    docker cp scripts/probe_alpaca_surface.py <container>:/tmp/probe.py
    MSYS_NO_PATHCONV=1 docker exec -w /app -e PYTHONPATH=/app <container> python /tmp/probe.py SPY AAPL
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import aiohttp

from shared.utils import option_chain as oc
from shared.utils.option_surface_alpaca import build_chain

TRADING = "https://paper-api.alpaca.markets/v2"
DATA = "https://data.alpaca.markets"
DAYS = 45


async def pages(session, url, params, key):
    token = None
    while True:
        p = dict(params, **({"page_token": token} if token else {}))
        async with session.get(url, params=p, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status} from {url.rsplit('/', 2)[-2]}")
            body = await resp.json()
        yield body.get(key)
        token = body.get("next_page_token")
        if not token:
            return
        await asyncio.sleep(0.4)


async def probe(session, ticker: str) -> dict:
    today = datetime.now(timezone.utc).date()
    until = (today + timedelta(days=DAYS)).isoformat()
    contracts = []
    async for page in pages(session, f"{TRADING}/options/contracts",
                            {"underlying_symbols": ticker, "expiration_date_gte": today.isoformat(), "expiration_date_lte": until,
                             "limit": "1000"}, "option_contracts"):
        contracts.extend(page or [])
    snapshots = {}
    async for page in pages(session, f"{DATA}/v1beta1/options/snapshots/{ticker}",
                            {"feed": "indicative", "expiration_date_lte": until, "limit": "1000"}, "snapshots"):
        snapshots.update(page or {})
    async with session.get(f"{DATA}/v2/stocks/{ticker}/trades/latest", params={"feed": "iex"}) as resp:
        spot = float(((await resp.json()).get("trade") or {}).get("p") or 0.0) if resp.status == 200 else 0.0
    chain, counts = build_chain(contracts, snapshots, spot, today)
    summary = oc.summarize(chain, today) if chain else None
    keep = ("iv30", "atm_iv", "skew_25d", "risk_reversal_25d", "net_gex", "gamma_flip", "net_charm", "contracts")
    return {"ticker": ticker, "spot": spot, **counts, "summary": {k: summary.get(k) for k in keep} if summary else None}


async def main(tickers) -> None:
    headers = {"APCA-API-KEY-ID": os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID") or "",
               "APCA-API-SECRET-KEY": os.getenv("ALPACA_SECRET_KEY") or os.getenv("APCA_API_SECRET_KEY") or ""}
    async with aiohttp.ClientSession(headers=headers) as session:
        for ticker in tickers:
            try:
                print(json.dumps(await probe(session, ticker.upper()), default=str), flush=True)
            except Exception as exc:
                print(json.dumps({"ticker": ticker, "error": f"{type(exc).__name__}: {exc}"}), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:] or ["SPY"]))
