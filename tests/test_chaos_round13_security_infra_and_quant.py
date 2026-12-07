"""Round-13 Unseen Security, Audit Ledger, Log Redaction, DLQ, HTTP Client,
Core Quant Utils & Supervisor Chaos Suite.

Verifies every newly hardened bug from our unseen Security/Infra + Core Quant/Supervisor audit:
  1. `rbac.parse_role(Role.ADMIN)` stays `Role.ADMIN` on Python 3.11+ (no silent downgrade to VIEWER!)
  2. `audit_ledger`: `record_entry` without `ip_address` verifies cleanly from Redis cache (no false `HASH_CORRUPTED`),
     and `get_entries(limit=2)` actually respects `limit`!
  3. `log_redaction`: redacts raw Exception `record.msg`, dict/list `record.args`, and Python 3.11 `exc.__notes__`!
  4. `dlq_payload`: rejects `b'{"a": NaN}'` / `b'null'` non-JSONB constants, and handles `""` cleanly
  5. `watchlists._decode_hash`: filters `"nan"`/`"inf"` to `None` (no FastAPI 500)
  6. `recommendations`, `trade_plan`, `quote_cache`, `market_quotes`, `supervisor`: blocks NaN/Inf/None/bool/zero crashes
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import logging
import math

import pytest

from services.agents import supervisor as sup
from services.api_gateway.routes.watchlists import _decode_hash
from shared.utils import (
    dlq_payload as dlq,
    market_quotes as mq,
    quote_cache as qc_mod,
    recommendations as rec,
    trade_plan as tp,
)
from shared.utils.audit_ledger import AuditLedger
from shared.utils.log_redaction import RedactingFilter
from shared.utils.rbac import Role, parse_role


def test_round13_rbac_log_redaction_dlq_and_watchlists_security():
    # 1. Python 3.11 RBAC enum bug: parse_role(Role.ADMIN) MUST stay Role.ADMIN!
    assert parse_role(Role.ADMIN) == Role.ADMIN
    assert parse_role(Role.ANALYST) == Role.ANALYST
    assert parse_role("admin") == Role.ADMIN

    # 2. Log Redaction: direct Exception msg, dict args, and Python 3.11 __notes__
    filt = RedactingFilter()
    rec_exc = logging.LogRecord("t", logging.ERROR, "", 0, ValueError("postgresql://u:SuperSecret123@db:5432/s"), (), None)
    filt.filter(rec_exc)
    assert "SuperSecret123" not in str(rec_exc.msg)

    rec_dict = logging.LogRecord("t", logging.INFO, "", 0, "Cfg: %s", ({"password": "postgresql://u:Secret999@h/d"},), None)
    filt.filter(rec_dict)
    assert "Secret999" not in str(rec_dict.args)

    e = ValueError("boom")
    e.add_note("DSN=postgresql://u:NoteSecret777@host/db")
    rec_note = logging.LogRecord("t", logging.ERROR, "", 0, "Failed", (), (ValueError, e, None))
    filt.filter(rec_note)
    assert rec_note.exc_text and "NoteSecret777" not in rec_note.exc_text

    # 3. DLQ payload rejects NaN/Inf and wraps JSON null
    assert isinstance(dlq.encode_dlq_payload(b'{"a": NaN}'), str)
    assert dlq.encode_dlq_payload(b"null") == {"_raw": "null"}
    assert dlq.decode_dlq_payload("") == ""

    # 4. Watchlists _decode_hash filters NaN/Inf to None
    decoded = _decode_hash({b"change_pct": b"nan", b"price": b"inf", b"ok": b"12.5"})
    assert decoded["change_pct"] is None and decoded["price"] is None and decoded["ok"] == 12.5


@pytest.mark.asyncio
async def test_round13_audit_ledger_redis_hash_consistency_and_limit():
    class _MemRedis:
        def __init__(self):
            self.lists = {}
            self.kv = {}

        def pipeline(self):
            return self

        def rpush(self, k, v):
            self.lists.setdefault(k, []).append(v)

        def set(self, k, v):
            self.kv[k] = v

        async def execute(self):
            return True

        async def get(self, k):
            return self.kv.get(k)

        async def lrange(self, k, start, end):
            lst = self.lists.get(k, [])
            n = len(lst)
            s = max(0, n + start) if start < 0 else start
            e = (n + end) if end < 0 else end
            return lst[s : e + 1] if e >= s else []

    class _MemDB:
        def __init__(self):
            self.last_hash = None

        async def execute(self, sql, *args, **kwargs):
            if args and "INSERT INTO audit_ledger" in sql:
                self.last_hash = args[0]
            return True

        async def query_one(self, *args, **kwargs):
            return {"hash": self.last_hash} if self.last_hash else None

    r = _MemRedis()
    writer = AuditLedger(db_client=_MemDB(), redis_client=r)
    for i in range(5):
        await writer.record_entry(actor="u", action=f"act_{i}", resource_type="t", resource_id=str(i))

    # Cache-only reader: verify_chain MUST pass (no ip_address "" vs "127.0.0.1" mismatch!)
    reader = AuditLedger(db_client=None, redis_client=r)
    ver = await reader.verify_chain()
    assert ver["valid"] is True and ver["entries_checked"] == 5

    # get_entries(limit=2) MUST return 2, NOT all 5!
    page = await reader.get_entries(limit=2, offset=0)
    assert len(page) == 2


def test_round13_quant_utils_quote_cache_market_quotes_and_supervisor():
    # recommendations.py
    assert rec.realized_vol([100.0] * 21 + [float("inf")], window=21) is None
    assert rec.realized_vol([100.0, 101.0], window=1) is None
    assert rec.atr([101.0], [99.0], [100.0], n=0) is None
    assert rec.iv_regime(float("nan"), 0.2) == "unknown"
    assert len(rec.stock_ideas({"AAPL": {"percentile": None}})) >= 1
    assert rec.idea_screen(-1, ["stock", True, True, "X"], float("nan"), float("nan"), float("nan")) is not None
    assert rec.idea_screen(-1, ["stock"], 20.0, 1e9, 0.2) is not None
    rt = rec.risk_terms(1, 100.0, 95.0, 1e8, float("nan"))
    assert rt["vol_sized_usd"] is None

    # trade_plan.py
    assert tp._num("1-2") is None and tp._num("²") is None
    assert tp.thesis_warranted("AAPL", None, None, set()) is False

    # quote_cache.py & market_quotes.py
    assert qc_mod.parse_quote(93.23) == pytest.approx(93.23)
    assert qc_mod.parse_quote('{"price": true}') is None
    q = mq.build_quote(
        "AAPL",
        (datetime(2026, 1, 2, 10, 0, tzinfo=timezone.utc), float("inf")),
        [(date(2026, 1, 1), None), (date(2026, 1, 2), 150.0)],
        datetime(2026, 1, 2, 10, 5),  # naive now must not raise TypeError!
    )
    assert q["price"] == 150.0

    # supervisor.py
    assert sup._edge_stats({"lag": float("inf")})["lag"] is None
    assert sup._edge_extras({"x": float("nan"), "y": 1.5}) == {"y": 1.5}
