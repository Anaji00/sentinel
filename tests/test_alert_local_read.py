"""The local model reads a CRITICAL alert only when both hosted models are used up, and never more than its few a day."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

from services.alert_manager import reader
from shared.models import AlertTier

ANSWER = {"what": "A tanker went dark near the strait.", "matters": "It could matter for crude supply.",
          "check": "Whether the ship reappears.", "facts": [1]}


class _Raw:
    def __init__(self):
        self.n = 0

    async def incr(self, _k):
        self.n += 1
        return self.n

    async def expire(self, *_a):
        return True

    async def get(self, _k):
        return None


class _Session:
    calls = 0

    def post(self, url, json=None, timeout=None):
        _Session.calls += 1

        class _Response:
            async def __aenter__(self_inner):
                return self_inner

            async def __aexit__(self_inner, *a):
                return False

            def raise_for_status(self_inner):
                return None

            async def json(self_inner):
                import json
                return {"response": json.dumps(ANSWER)}

        return _Response()


class _Db:
    async def execute(self, *_a):
        return None


def _alert(tier=AlertTier.CRITICAL):
    return SimpleNamespace(alert_tier=tier, metrics_summary={}, summary_headline="Tanker went dark near the strait",
                           rule_name="Dark ship", description="Tanker A dark; Tanker B dark", supporting_headlines=[],
                           primary_entity_id=None, correlation_id="c1", detected_at=datetime.now(timezone.utc))


def _run(monkeypatch, alert, hosted_room, raw=None):
    async def room(*_a, **_k):
        return hosted_room

    monkeypatch.setattr(reader.hosted_llm, "has_capacity", room)
    return asyncio.run(reader.read_locally(alert, _Session(), _Db(), raw or _Raw()))


def test_local_is_third_narrow_and_capped(monkeypatch) -> None:
    _Session.calls = 0
    assert _run(monkeypatch, _alert(), hosted_room=True) is None                      # a hosted model can still be used
    assert _run(monkeypatch, _alert(AlertTier.ELEVATED), hosted_room=False) is None   # CRITICAL only
    assert _Session.calls == 0
    got = _run(monkeypatch, _alert(), hosted_room=False)
    assert got["model"] == reader.LOCAL_MODEL and _Session.calls == 1
    spent = _Raw()
    spent.n = reader.LOCAL_DAILY_CAP
    assert _run(monkeypatch, _alert(), hosted_room=False, raw=spent) is None and _Session.calls == 1


def test_it_can_be_switched_off(monkeypatch) -> None:
    monkeypatch.setenv(reader.LOCAL_ENV, "")
    assert _run(monkeypatch, _alert(), hosted_room=False) is None
