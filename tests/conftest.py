"""
tests/conftest.py

Shared pytest configuration & fixtures.

Sets required environment variables BEFORE any application modules are imported,
ensuring fail-closed secrets validation doesn't block the test suite.
"""

import os
import re

import dotenv
import pytest

# ── Required env vars for test suite ──────────────────────────────────────────
# These MUST be set before any imports of services.api_gateway.dependencies,
# because SESSION_SECRET is resolved at module load time with required=True.
os.environ.setdefault("SENTINEL_ENV", "test")
# No Redis to share a request pace through; tests/test_api_pace.py turns it on.
os.environ.setdefault("API_PACE", "0")
os.environ.setdefault("SESSION_SECRET", "test-session-secret-not-for-production")
os.environ.setdefault("API_GATEWAY_KEY", "test-api-key-not-for-production")
# The suite describes the code's defaults, not the machine it runs on. A dozen services load `.env` when imported, which put the owner's switches
# and keys into every test that ran after them: on 26 Dec 2026 four tests failed on the live host and passed in a clean copy.
dotenv.load_dotenv = lambda *_args, **_kwargs: False



def pytest_configure(config):
    """Register the marks used outside the unit suite.

    Unregistered marks are a warning, not an error, so a typo in one silently
    selects nothing -- `-m integraton` would run zero tests and exit green.
    """
    config.addinivalue_line(
        "markers", "integration: needs the compose stack running; skipped otherwise"
    )

@pytest.fixture(autouse=True)
def _trader_settings_are_the_defaults(monkeypatch):
    """The trader's tests describe the code's defaults, not this machine's settings. Some service modules load `.env` when imported, which
    put the owner's trader settings into the whole test run: on 1 Dec 2026, after 100/40 and the 6/20/10 stops were set there, 34 tests failed
    in a full run and passed alone. A test that needs a setting sets it itself."""
    for name in [n for n in os.environ if n.startswith("AUTO_TRADE_")]:
        monkeypatch.delenv(name, raising=False)


# Anything that would let a unit test authenticate to a live service. Matched by
# shape, so a provider added to the environment file later is covered without
# anyone remembering to come back here; the three the suite sets for itself stay.
_TEST_OWNED = {"SESSION_SECRET", "API_GATEWAY_KEY", "SENTINEL_ENV"}
_CREDENTIAL = re.compile(
    r"(_API_KEY|_API_SECRET|_SECRET_KEY|_ACCESS_KEY|_API_TOKEN|_CLIENT_SECRET|_PASSWORD)$"
    r"|^(APCA_|GROQ_|GEMINI_|OPENROUTER_)"
)


@pytest.fixture(autouse=True)
def _no_live_credentials_reach_a_unit_test(monkeypatch):
    """No test authenticates as the owner, whatever ran before it.

    The same route as the fixture above -- a service module calling load_dotenv() when
    it is imported -- with more at stake. services/agents/main.py does it, so the real
    broker keys are in os.environ for the rest of the process. On 23 Dec 2026 that made
    the auto-trader's "no asset metadata stored" check fetch the live asset list from
    Alpaca and rebuild the book it was meant to leave untouched: it passed alone and
    failed in a full run. The assertion was the visible part. A unit suite reaching a
    broker account with real credentials, depending on which test ran first, is the
    rest of it.

    A test that wants a key sets its own; this only clears what was left behind.
    """
    for name in [n for n in os.environ if n not in _TEST_OWNED and _CREDENTIAL.search(n)]:
        monkeypatch.delenv(name, raising=False)
    # Read from Redis and memoised for an hour, which is right in a service and wrong
    # in a suite where every test brings its own store.
    from shared.utils import asset_universe

    asset_universe.reset_caches()
    yield
    asset_universe.reset_caches()


@pytest.fixture
def anyio_backend():
    return 'asyncio'
