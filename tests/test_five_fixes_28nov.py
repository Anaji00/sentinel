"""Five contained fixes (28 Nov 2026, owner's go-ahead): USAspending window, AIS TLS, own-account lookup. The two map fixes are in vitest."""
import asyncio
import pathlib
from datetime import date
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from services.api_gateway.routes import auth
from shared.utils import surveillance as sv

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_the_usaspending_window_ends_today_unless_told_otherwise():
    period = sv.usaspending_query("contract", "Flock Group", 1)["filters"]["time_period"][0]
    assert period["end_date"] == date.today().isoformat()
    assert sv.usaspending_query("grant", "x", 1, end="2020-01-01")["filters"]["time_period"][0]["end_date"] == "2020-01-01"


def test_the_ais_collector_verifies_the_server_certificate():
    src = (ROOT / "services" / "collector-ais" / "main.py").read_text(encoding="utf-8")
    assert "CERT_NONE" not in src and "check_hostname = False" not in src


class _Db:
    def __init__(self):
        self.asked = []

    async def query_one(self, sql, email):
        self.asked.append(email)
        return None


def _call(identity, role, email):
    db = _Db()
    request = SimpleNamespace(state=SimpleNamespace(identity=identity, role=role))
    with pytest.raises(HTTPException) as caught:
        asyncio.run(auth.account(email=email, request=request, db=db))
    return caught.value.status_code, db.asked


@pytest.mark.parametrize("identity,role", [("session:me@example.test", "VIEWER"), ("session:me@example.test", "ANALYST"), ("anonymous", "VIEWER")])
def test_another_persons_account_is_refused_before_the_lookup(identity, role):
    assert _call(identity, role, "other@example.test") == (403, [])


@pytest.mark.parametrize("identity,role,email", [
    ("session:me@example.test", "VIEWER", "ME@example.test"), ("session:boss@example.test", "ADMIN", "other@example.test"),
    ("apikey:0123456789abcdef", "ADMIN", "other@example.test"), ("dev-client", "VIEWER", "other@example.test")])
def test_own_account_and_the_operator_reach_the_lookup(identity, role, email):
    status, asked = _call(identity, role, email)
    assert status == 404 and asked == [email.lower()]
