"""Offline stand-ins for the network, the broker and Redis, shared by the collection-layer tests."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parents[1]


def load(relative: str, name: str) -> Any:
    """A collector module loaded from its file, with its own directory importable as it is in the container."""
    path = ROOT / relative
    if str(path.parent) not in sys.path:
        sys.path.append(str(path.parent))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class Resp:
    def __init__(self, status: int = 200, js: Any = None, text: str = "", headers: Optional[Dict[str, str]] = None):
        self.status, self._js, self._text, self.headers = status, js, text, headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False

    async def json(self, **_k):
        return self._js

    async def text(self, **_k):
        return self._text

    async def read(self):
        return self._text.encode()

    def raise_for_status(self):
        if self.status >= 400:
            raise RuntimeError(f"HTTP {self.status}")


class Session:
    """`answer(url, params)` returns the Resp; every call is kept."""

    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def get(self, url, params=None, **_k):
        self.calls.append((url, params))
        return self.answer(url, params)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False


class Producer:
    def __init__(self):
        self.sent: List[Any] = []
        self.fail = False

    async def send(self, topic, payload, key=None, **_k):
        if self.fail:
            raise RuntimeError("broker down")
        self.sent.append((topic, payload, key))

    @property
    def payloads(self) -> List[Dict[str, Any]]:
        return [p for _, p, _ in self.sent]


class _Pipe:
    def __init__(self, redis):
        self.redis, self.queue = redis, []

    def __getattr__(self, name):
        def call(*a, **k):
            self.queue.append((name, a, k))
            return self
        return call

    async def execute(self):
        return [await getattr(self.redis, n)(*a, **k) for n, a, k in self.queue]


class Redis:
    def __init__(self):
        self.kv: Dict[str, Any] = {}
        self.z: Dict[str, Dict[str, float]] = {}
        self.down = False

    @property
    def raw(self):
        return self

    def _check(self):
        if self.down:
            raise ConnectionError("redis down")

    def pipeline(self, **_k):
        return _Pipe(self)

    async def get(self, key):
        self._check()
        return self.kv.get(key)

    async def set(self, key, value, ex=None, nx=False, **_k):
        self._check()
        if nx and key in self.kv:
            return None
        self.kv[key] = value
        return True

    async def exists(self, key):
        self._check()
        return int(key in self.kv)

    async def incr(self, key):
        self._check()
        self.kv[key] = int(self.kv.get(key, 0)) + 1
        return self.kv[key]

    async def expire(self, *_a):
        return 1

    async def delete(self, *keys):
        for k in keys:
            self.kv.pop(k, None)

    async def hset(self, key, field=None, value=None, mapping=None):
        self._check()
        self.kv.setdefault(key, {}).update(mapping or {field: value})

    async def hget(self, key, field):
        self._check()
        return self.kv.get(key, {}).get(field)

    async def hgetall(self, key):
        self._check()
        return dict(self.kv.get(key, {}))

    async def zadd(self, key, mapping, **_k):
        self._check()
        self.z.setdefault(key, {}).update(mapping)

    async def zscore(self, key, member):
        self._check()
        return self.z.get(key, {}).get(member)

    async def zremrangebyscore(self, key, _lo, hi):
        self.z[key] = {m: v for m, v in self.z.get(key, {}).items() if v > float(hi)}

    async def zremrangebyrank(self, *_a):
        return 0
