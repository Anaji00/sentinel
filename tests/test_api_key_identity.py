"""An API-key caller is stored under a fingerprint, never part of the key; a wrong key does not hide a valid session, and still counts as a failed
attempt (owner approved 27 Nov 2026)."""
import asyncio

import pytest
from fastapi import HTTPException, Request

from services.api_gateway import dependencies as deps
from shared.utils.rbac import Role

KEY = "sentinel-test-master-key-xyz"


class _App:
    def __init__(self):
        self.state = type("S", (), {"redis": object()})()


def _request(headers, app=None):
    raw = [(k.lower().encode(), v.encode()) for k, v in headers.items()]
    return Request(scope={"type": "http", "method": "GET", "path": "/api/v1/cases", "headers": raw, "query_string": b"", "state": {},
                          "client": ("10.0.0.9", 1), "app": app or _App()})


@pytest.fixture
def gate(monkeypatch):
    buckets = []
    monkeypatch.setattr(deps, "API_KEY", KEY)
    monkeypatch.setattr(deps, "verify_session_token", lambda c: (c == "good", "viewer@example.test", "VIEWER"))

    async def not_revoked(*a):
        return False

    async def limit(redis, bucket, **kw):
        buckets.append(bucket)
        return not (gate.exhausted and bucket.startswith("authfail:"))

    class gate:
        exhausted = False

    monkeypatch.setattr(deps, "_session_revoked", not_revoked)
    monkeypatch.setattr(deps, "check_rate_limit", limit)
    gate.buckets = buckets
    return gate


def _auth(headers):
    req = _request(headers)
    return asyncio.run(deps.verify_api_key(req)), req


def test_the_identity_holds_no_part_of_the_key():
    ident = deps.key_identity(KEY)
    assert ident.startswith("apikey:") and len(ident) == len("apikey:") + 16
    assert all(KEY[i:i + 4] not in ident for i in range(len(KEY) - 3))
    assert ident == deps.key_identity(KEY) != deps.key_identity(KEY + "x")


def test_the_right_key_is_admin_under_its_fingerprint(gate):
    ident, req = _auth({"X-API-KEY": KEY})
    assert ident == deps.key_identity(KEY) and req.state.role == Role.ADMIN
    assert gate.buckets == [ident]


def test_a_wrong_key_with_a_good_session_signs_in_as_the_session_and_is_still_counted(gate):
    ident, req = _auth({"X-API-KEY": "wrong", "cookie": "sentinel_session=good"})
    assert ident == "session:viewer@example.test" and req.state.role == Role.VIEWER
    assert gate.buckets[0] == "authfail:10.0.0.9"


def test_guessing_keys_behind_a_session_runs_out_of_attempts(gate):
    gate.exhausted = True
    with pytest.raises(HTTPException) as e:
        _auth({"X-API-KEY": "wrong", "cookie": "sentinel_session=good"})
    assert e.value.status_code == 429
    assert _auth({"cookie": "sentinel_session=good"})[0] == "session:viewer@example.test"      # no key presented: not throttled by it


def test_a_wrong_key_alone_or_with_a_bad_session_is_refused(gate):
    for headers in ({"X-API-KEY": "wrong"}, {"X-API-KEY": "wrong", "cookie": "sentinel_session=bad"}):
        with pytest.raises(HTTPException) as e:
            _auth(headers)
        assert e.value.status_code == 403
