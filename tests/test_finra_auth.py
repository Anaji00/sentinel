"""FINRA OAuth2 client-credentials handling: credential parsing, token cache, one refresh on 401."""

import asyncio
import base64
from typing import Any, Dict, List, Optional

import pytest

from shared.utils import finra_auth as fa

ENV = {"FINRA_API_KEY": "myid:mysecret"}


class _Resp:
    def __init__(self, status: int, payload: Any = None) -> None:
        self.status = status
        self._payload = payload

    async def json(self, content_type: Optional[str] = None) -> Any:
        return self._payload

    async def __aenter__(self) -> "_Resp":
        return self

    async def __aexit__(self, *a: Any) -> None:
        return None


class _Session:
    """Scripted answers per URL kind; records every call."""

    def __init__(self, tokens: List[_Resp], data: List[_Resp]) -> None:
        self.tokens, self.data, self.calls = tokens, data, []

    def post(self, url: str, json: Any = None, headers: Optional[Dict[str, str]] = None) -> _Resp:
        self.calls.append((url, headers or {}))
        return (self.tokens if url == fa.FINRA_TOKEN_URL else self.data).pop(0)


def _tok(value: str, expires: Any = "43170") -> _Resp:
    return _Resp(200, {"access_token": value, "token_type": "Bearer", "expires_in": expires})


def _run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_parse_credential_forms() -> None:
    assert fa.parse_credential("id:secret") == ("id", "secret")
    assert fa.parse_credential(base64.b64encode(b"id:secret").decode()) == ("id", "secret")
    assert fa.parse_credential('"id:se:cret"') == ("id", "se:cret")
    for bad in (None, "", "   ", "justonetoken12345678", "id:", ":secret"):
        assert fa.parse_credential(bad) is None


def test_basic_header_matches_documented_form() -> None:
    assert fa.basic_header("a", "b") == "Basic " + base64.b64encode(b"a:b").decode()


def test_token_lifetime_is_capped_and_never_negative() -> None:
    assert fa.token_lifetime(43170) == 1800
    assert fa.token_lifetime(300) == 240
    assert fa.token_lifetime(10) == 0


def test_token_cached_then_used_as_bearer() -> None:
    s = _Session([_tok("T1")], [_Resp(200, [{"a": 1}]), _Resp(200, [])])
    auth = fa.FinraAuth("t", ENV)
    assert _run(auth.post_json(s, "https://x/d", {}, {})) == [{"a": 1}]
    _run(auth.post_json(s, "https://x/d", {}, {}))
    assert [u for u, _ in s.calls].count(fa.FINRA_TOKEN_URL) == 1
    assert s.calls[0][1]["Authorization"] == fa.basic_header("myid", "mysecret")
    assert s.calls[1][1]["Authorization"] == "Bearer T1"


def test_token_refreshed_after_expiry() -> None:
    now = [0.0]
    s = _Session([_tok("T1", 400), _tok("T2")], [_Resp(200, []), _Resp(200, [])])
    auth = fa.FinraAuth("t", ENV, clock=lambda: now[0])
    _run(auth.post_json(s, "https://x/d", {}, {}))
    now[0] = 1000.0
    _run(auth.post_json(s, "https://x/d", {}, {}))
    assert s.calls[-1][1]["Authorization"] == "Bearer T2"


def test_401_refreshes_once_and_retries() -> None:
    s = _Session([_tok("T1"), _tok("T2")], [_Resp(401), _Resp(200, [{"ok": 1}])])
    auth = fa.FinraAuth("t", ENV)
    assert _run(auth.post_json(s, "https://x/d", {}, {})) == [{"ok": 1}]
    assert s.calls[-1][1]["Authorization"] == "Bearer T2"


def test_second_401_raises_without_looping() -> None:
    s = _Session([_tok("T1"), _tok("T2")], [_Resp(401), _Resp(401)])
    with pytest.raises(RuntimeError, match="401"):
        _run(fa.FinraAuth("t", ENV).post_json(s, "https://x/d", {}, {}))
    assert len(s.calls) == 4


def test_missing_credential_makes_no_request() -> None:
    s = _Session([], [])
    with pytest.raises(fa.FinraAuthError):
        _run(fa.FinraAuth("t", {}).post_json(s, "https://x/d", {}, {}))
    assert s.calls == []


def test_token_failure_never_falls_back_to_unauthenticated_call() -> None:
    for tokens in ([_Resp(401)], [_Resp(200, {"nope": 1})], [_Resp(200, {"access_token": " ", "expires_in": 5})]):
        s = _Session(tokens, [_Resp(200, [])])
        with pytest.raises(fa.FinraAuthError):
            _run(fa.FinraAuth("t", ENV).post_json(s, "https://x/d", {}, {}))
        assert all(u == fa.FINRA_TOKEN_URL for u, _ in s.calls)


def test_credential_from_separate_variables_beats_combined_key() -> None:
    env = {"FINRA_CLIENT_ID": " cid ", "FINRA_SECRET": "'sec'", "FINRA_API_KEY": "a:b"}
    assert fa.credential_from_env(env) == ("cid", "sec")
    assert fa.credential_from_env({"FINRA_API_KEY": "a:b"}) == ("a", "b")
    assert fa.credential_from_env({"FINRA_CLIENT_ID": "cid"}) is None
