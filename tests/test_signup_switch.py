"""New accounts are refused unless the operator switches signup on.

The API became reachable from the internet on 4 Dec 2026, and any account can read every dashboard.
"""
import asyncio

import pytest
from fastapi import HTTPException

from services.api_gateway.routes import auth, oidc
from shared.utils.accounts import SIGNUP_CLOSED_DETAIL, signup_enabled


class RecordingDb:
    """Answers a lookup with the next queued row and keeps every statement."""

    def __init__(self, *rows):
        self.rows = list(rows)
        self.statements: list[str] = []

    async def query_one(self, sql, *args):
        self.statements.append(sql)
        return self.rows.pop(0) if self.rows else None

    async def execute(self, sql, *args):
        self.statements.append(sql)

    def inserted_a_user(self) -> bool:
        return any("INSERT INTO users" in s for s in self.statements)


def _signup(db):
    body = auth.SignupRequest(email="stranger@example.com", password="a long enough password")
    return asyncio.run(auth.signup(body, request=None, db=db, redis=None))


def _identity():
    return {"issuer": "https://idp.example.com", "subject": "abc", "email": "stranger@example.com",
            "email_verified": True, "display_name": None, "role": "VIEWER"}


def _row():
    return dict(id=7, email="stranger@example.com", password_hash=None, display_name=None, role="VIEWER", is_active=True,
                subscription_tier="free", subscription_status="none", subscription_ends_at=None, stripe_customer_id=None)


@pytest.mark.parametrize("value", [None, "", "false", "1", "yes", "ture"])
def test_signup_is_closed_unless_the_setting_says_true(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("SIGNUP_ENABLED", raising=False)
    else:
        monkeypatch.setenv("SIGNUP_ENABLED", value)
    assert signup_enabled() is False


def test_a_closed_signup_refuses_without_touching_the_account_store(monkeypatch):
    monkeypatch.delenv("SIGNUP_ENABLED", raising=False)
    db = RecordingDb()
    with pytest.raises(HTTPException) as refused:
        _signup(db)
    assert refused.value.status_code == 403
    assert refused.value.detail == SIGNUP_CLOSED_DETAIL
    assert db.statements == []


def test_signup_creates_an_account_when_switched_on(monkeypatch):
    monkeypatch.setenv("SIGNUP_ENABLED", " TRUE ")
    sent = []

    async def record_verification(db, user_id, email):
        sent.append(user_id)
        return True

    monkeypatch.setattr(auth, "_send_verification", record_verification)
    db = RecordingDb(None, {"id": 7})
    assert _signup(db)["success"] is True
    assert db.inserted_a_user()
    assert sent == [7]


def test_single_sign_on_creates_no_account_while_closed(monkeypatch):
    monkeypatch.delenv("SIGNUP_ENABLED", raising=False)
    db = RecordingDb(None, None)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(oidc._resolve_account(db, _identity()))
    assert refused.value.status_code == 403
    assert not db.inserted_a_user()


def test_single_sign_on_still_signs_in_an_existing_account_while_closed(monkeypatch):
    monkeypatch.delenv("SIGNUP_ENABLED", raising=False)
    db = RecordingDb(_row())
    assert asyncio.run(oidc._resolve_account(db, _identity())).id == 7
    assert not db.inserted_a_user()


def test_single_sign_on_creates_an_account_when_switched_on(monkeypatch):
    monkeypatch.setenv("SIGNUP_ENABLED", "true")
    db = RecordingDb(None, None, _row())
    assert asyncio.run(oidc._resolve_account(db, _identity())).id == 7
    assert db.inserted_a_user()
