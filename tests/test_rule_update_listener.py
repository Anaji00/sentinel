"""Rule changes reach a running engine however quiet the channel is, and after Redis has been away (24 Dec 2026)."""
import ast
import asyncio
import json
import re
from pathlib import Path

import pytest

from services.correlation import main as corr

ROOT = Path(__file__).resolve().parents[1]


class _Quiet:
    """A channel that behaves as redis-py's does: a wait without a timeout of its own raises when the socket's runs out."""

    def __init__(self, redis) -> None:
        self.redis, self.closed = redis, False

    async def subscribe(self, _channel):
        self.redis.subscribed += 1
        self.redis.on_subscribe(self.redis.subscribed)

    async def listen(self):
        raise TimeoutError("Timeout reading from redis:6379")
        yield

    async def get_message(self, ignore_subscribe_messages=False, timeout=None):
        assert timeout and timeout < self.redis.socket_timeout
        await asyncio.sleep(0)
        got = self.redis.messages.pop(0) if self.redis.messages else None
        if isinstance(got, Exception):
            raise got
        return None if got is None else {"type": "message", "data": json.dumps(got)}

    async def close(self):
        self.closed = True


class _Redis:
    socket_timeout = 10.0

    def __init__(self, stored, messages, on_subscribe=lambda _n: None) -> None:
        self.stored, self.messages, self.on_subscribe = stored, messages, on_subscribe
        self.subscribed, self.channels, self.raw = 0, [], self

    def pubsub(self):
        self.channels.append(_Quiet(self))
        return self.channels[-1]

    async def hvals(self, _key):
        return [json.dumps(r) for r in self.stored.values()]


@pytest.fixture(autouse=True)
def _rules(monkeypatch):
    saved = dict(corr._dynamic_rules_cache)
    corr._dynamic_rules_cache.clear()

    async def nothing(_redis):
        return None

    monkeypatch.setattr(corr, "_reconcile_shipped_rules", nothing)
    monkeypatch.setattr(corr, "RULE_LISTENER_RETRY_SEC", 0)
    yield
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache.update(saved)


def _run(redis, until) -> None:
    async def go():
        task = asyncio.create_task(corr._listen_for_rule_updates(redis))
        for _ in range(500):
            await asyncio.sleep(0)
            if until():
                break
        assert not task.done(), "the listener ended"
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(go())
    assert until()


def _rule(name, version=1):
    return {"rule_id": name, "v": version}


def test_a_change_after_a_quiet_spell_is_applied() -> None:
    redis = _Redis({"a": _rule("a"), "b": _rule("b")}, [None] * 20 + [_rule("a", 2), {"rule_id": "b", "deprecated": True}])
    _run(redis, lambda: corr._dynamic_rules_cache == {"a": _rule("a", 2)})
    assert redis.subscribed == 1


def test_a_lost_connection_is_reopened_and_what_was_missed_is_read_from_the_store() -> None:
    stored = {"a": _rule("a"), "b": _rule("b")}

    def changed_meanwhile(n):
        if n == 2:
            stored.pop("b")
            stored["c"] = _rule("c")

    redis = _Redis(stored, [None, ConnectionError("Redis restarted")], changed_meanwhile)
    _run(redis, lambda: set(corr._dynamic_rules_cache) == {"a", "c"})
    assert redis.subscribed == 2 and redis.channels[0].closed


def test_one_unreadable_rule_costs_neither_the_others_nor_the_check_of_the_shipped_set(monkeypatch) -> None:
    checked = []

    async def check(_redis):
        checked.append(set(corr._dynamic_rules_cache))

    monkeypatch.setattr(corr, "_reconcile_shipped_rules", check)
    redis = _Redis({"a": _rule("a"), "bad": ["not a rule"], "b": _rule("b")}, [None])
    _run(redis, lambda: redis.subscribed == 1)
    assert checked == [{"a", "b"}] and set(corr._dynamic_rules_cache) == {"a", "b"}


def test_an_emptied_store_does_not_empty_the_engine() -> None:
    stored = {"a": _rule("a")}
    redis = _Redis(stored, [ConnectionError("gone")], lambda n: stored.clear() if n == 2 else None)
    _run(redis, lambda: redis.subscribed == 2)
    assert corr._dynamic_rules_cache == {"a": _rule("a")}


def test_no_listener_waits_longer_than_the_clients_socket_allows() -> None:
    source = (ROOT / "shared/db/__init__.py").read_text(encoding="utf-8")
    limit = float(re.search(r"socket_timeout=([\d.]+)", source).group(1))
    assert corr.RULE_UPDATE_POLL_SEC < limit
    for path in [*(ROOT / "services").rglob("*.py"), *(ROOT / "shared").rglob("*.py")]:
        text = path.read_text(encoding="utf-8")
        if ".pubsub()" not in text:
            continue
        for call in (n for n in ast.walk(ast.parse(text)) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)):
            assert not (call.func.attr == "listen" and "pubsub" in ast.unparse(call.func.value)), f"{path}: listen() ends on a quiet channel"
            if call.func.attr == "get_message" and "pubsub" in ast.unparse(call.func.value):
                wait = next((k.value for k in call.keywords if k.arg == "timeout"), None)
                assert wait is not None, path
                assert not isinstance(wait, ast.Constant) or float(wait.value) < limit, path
