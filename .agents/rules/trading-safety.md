---
trigger: glob
globs: "services/agents/auto_trader.py, shared/broker/**"
description: "Deterministic trading safety: no LLM sizing or live execution, paper-mode default, and order idempotency."
---

# Trading & Broker Safety Rules

1. **No LLM in the execution or risk path.** LLMs and agent prompts must **never** size positions, pick order quantities, weaken or bypass risk checks/kill-switches, or hold live broker execution tools. All sizing and order generation must remain deterministic code (e.g. `shared/utils/auto_trade.py`, `shared/utils/execution_policy.py`, `shared/utils/feature_flags.py`).
2. **Paper-mode default and hard live-trading interlock.**
   - `shared/broker/__init__.py` defaults `BROKER_TYPE` to `"paper"`. Live routing (`alpaca_live` / `live`) requires the independent second signal `ALPACA_LIVE_CONFIRM` equal to `LIVE_TRADING_CONFIRMATION` and must raise `LiveTradingNotArmed` if absent — never weaken the check or silently fall back.
   - `services/agents/auto_trader.py` runs unattended and must stay **pinned to Alpaca's paper endpoint** regardless of `BROKER_TYPE`, and remain off unless `AUTO_TRADE_ENABLED` is explicitly set.
   - Never run shell commands or scripts targeting `https://api.alpaca.markets` (the live host).
3. **Universe & approval boundaries.** The auto-trader trades the factor model's picks (**book B1**) only — never SPY, QQQ, or index funds. Any change to position sizing, exposure caps, kill-switch logic (`master_stop`), trading windows, or execution rules requires explicit user approval first.
4. **Order idempotency and state hygiene.**
   - Preserve deterministic client order IDs and `RESEND_SUFFIXES` when replacing cancelled or unfilled-rejected day orders; never blindly resubmit an order without checking its venue state first.
   - Preserve the single paper book per process (`_paper_broker` in `shared/broker/__init__.py`) and close/reuse `AlpacaBroker` HTTP sessions strictly as designed (`reuse_connection=False` for per-request gateway callers).
5. **Missing data is not "no filter."** If monthly factor scores, quotes, or risk state are missing or stale (see `trade_is_fresh`), fall back to the stored copy or refuse to trade — never widen eligibility or trade on stale prices.
6. **Test isolation.** `tests/conftest.py` clears `AUTO_TRADE_*` environment variables automatically; set any required trading env var explicitly via `monkeypatch` inside the test.
