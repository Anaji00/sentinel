"""
shared/utils/finra_auth.py

FINRA API Platform authentication (developer.finra.org/docs, Authorization section):
OAuth2 client credentials. POST the token endpoint with `grant_type=client_credentials`
in the query string and `Authorization: Basic base64(client_id:client_secret)`; the JSON
answer carries `access_token` and `expires_in` seconds. Data calls then send
`Authorization: Bearer <access_token>`. A 401 means a missing, invalid or expired token.

The credential comes from FINRA_CLIENT_ID and FINRA_SECRET; failing those, FINRA_API_KEY as
"client_id:client_secret" (or that string base64-encoded). With no usable credential nothing is requested: the pass is skipped and
counted, never made without one.
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import logging
import os
import time
from typing import Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, ValidationError, field_validator

from shared.utils.quiet_failures import dropped

logger = logging.getLogger("shared.finra_auth")

FINRA_TOKEN_URL = "https://ews.fip.finra.org/fip/rest/ews/oauth2/access_token?grant_type=client_credentials"
CLIENT_ID_ENV = "FINRA_CLIENT_ID"
CLIENT_SECRET_ENV = "FINRA_SECRET"
CREDENTIAL_ENV = "FINRA_API_KEY"  # legacy combined form
# The docs advise caching a token about 30 minutes; refresh a little before it would expire.
MAX_TOKEN_AGE_SEC = 1800.0
EXPIRY_MARGIN_SEC = 60.0


class FinraAuthError(RuntimeError):
    """No usable credential, or FINRA refused to issue a token. Already counted where raised."""


class TokenResponse(BaseModel):
    access_token: str
    expires_in: float

    @field_validator("access_token")
    @classmethod
    def _non_empty(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("empty access_token")
        return v

    @field_validator("expires_in", mode="before")
    @classmethod
    def _seconds(cls, v: Any) -> float:
        # FINRA's own sample returns the number as a string ("43170").
        return float(v)


def parse_credential(raw: Optional[str]) -> Optional[Tuple[str, str]]:
    """"id:secret", or its base64 form, to (id, secret); None when it is neither."""
    value = (raw or "").strip().strip("\"'")
    if not value:
        return None
    if ":" not in value:
        try:
            value = base64.b64decode(value, validate=True).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError, ValueError):
            return None
    client_id, sep, secret = value.partition(":")
    if not sep or not client_id or not secret:
        return None
    return client_id, secret


def credential_from_env(env: Any) -> Optional[Tuple[str, str]]:
    """FINRA_CLIENT_ID + FINRA_SECRET, else the combined FINRA_API_KEY."""
    client_id = (env.get(CLIENT_ID_ENV) or "").strip().strip("\"'")
    secret = (env.get(CLIENT_SECRET_ENV) or "").strip().strip("\"'")
    if client_id and secret:
        return client_id, secret
    return parse_credential(env.get(CREDENTIAL_ENV))


def basic_header(client_id: str, client_secret: str) -> str:
    return "Basic " + base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")


def bearer_header(token: str) -> str:
    return f"Bearer {token}"


def token_lifetime(expires_in: float) -> float:
    """Seconds to keep a token: its life less a margin, at most the advised 30 minutes."""
    return max(0.0, min(expires_in - EXPIRY_MARGIN_SEC, MAX_TOKEN_AGE_SEC))


class FinraAuth:
    """Token cache plus authenticated POSTs. `session` is an aiohttp.ClientSession."""

    def __init__(self, site: str, env: Optional[Dict[str, str]] = None, clock: Any = time.monotonic) -> None:
        self._site = site
        self._env = env
        self._clock = clock
        self._token: Optional[str] = None
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    def _credential(self) -> Optional[Tuple[str, str]]:
        env = self._env if self._env is not None else os.environ
        return credential_from_env(env)

    def invalidate(self) -> None:
        self._token = None
        self._expires_at = 0.0

    def _cached(self) -> Optional[str]:
        return self._token if self._token and self._clock() < self._expires_at else None

    async def token(self, session: Any) -> str:
        async with self._lock:
            cached = self._cached()
            if cached:
                return cached
            cred = self._credential()
            if cred is None:
                dropped(self._site, "finra_credential_missing_or_malformed", logger,
                        detail=f"set {CLIENT_ID_ENV} and {CLIENT_SECRET_ENV}")
                raise FinraAuthError(f"{CLIENT_ID_ENV}/{CLIENT_SECRET_ENV} missing")
            try:
                async with session.post(FINRA_TOKEN_URL, headers={
                        "Authorization": basic_header(*cred), "Accept": "application/json"}) as resp:
                    status = resp.status
                    body = await resp.json(content_type=None) if status == 200 else None
                if status != 200:
                    raise FinraAuthError(f"token request HTTP {status}")
                parsed = TokenResponse.model_validate(body)
            except FinraAuthError as e:
                dropped(self._site, "finra_token_request_failed", logger, detail=str(e))
                raise
            except (ValidationError, ValueError, TypeError, asyncio.TimeoutError, OSError) as e:
                dropped(self._site, "finra_token_request_failed", logger, detail=type(e).__name__)
                raise FinraAuthError(f"token request failed: {type(e).__name__}") from e
            except Exception as e:  # aiohttp.ClientError and anything else from the transport
                dropped(self._site, "finra_token_request_failed", logger, detail=type(e).__name__)
                raise FinraAuthError(f"token request failed: {type(e).__name__}") from e
            self._token = parsed.access_token
            self._expires_at = self._clock() + token_lifetime(parsed.expires_in)
            return self._token

    async def post_json(self, session: Any, url: str, body: Dict[str, Any],
                        headers: Dict[str, str]) -> List[Dict[str, Any]]:
        """POST `body`; on a 401 drop the token, fetch a new one and retry once."""
        for attempt in (1, 2):
            token = await self.token(session)
            async with session.post(url, json=body, headers={**headers, "Authorization": bearer_header(token)}) as resp:
                if resp.status == 401 and attempt == 1:
                    self.invalidate()
                    continue
                if resp.status != 200:
                    raise RuntimeError(f"FINRA HTTP {resp.status}")
                data = await resp.json(content_type=None)
            return data if isinstance(data, list) else []
        raise RuntimeError("FINRA HTTP 401 after token refresh")  # unreachable guard


__all__ = ["FinraAuth", "FinraAuthError", "TokenResponse", "parse_credential", "basic_header",
           "bearer_header", "credential_from_env", "token_lifetime", "FINRA_TOKEN_URL", "CREDENTIAL_ENV"]
