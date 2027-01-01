"""
shared/utils/hosted_llm.py

Free hosted inference in front of the local Ollama, behind the same client.

Groq, Google AI Studio and OpenRouter all serve an OpenAI-compatible chat
endpoint, so one backend covers all three. A route maps a local model to an
ordered list of hosted ones; OllamaClient._call_ollama tries the route first and
uses the local model only when every hosted step is unavailable:

    LLM_HOSTED_MODE=on
    LLM_ROUTES=qwen2.5:7b=groq/openai/gpt-oss-120b;qwen2.5:3b=groq/openai/gpt-oss-20b,gemini/gemini-3.5-flash-lite

Free tiers are quota-gated, not paid per token, so each hosted model has a
client-side bucket (requests a minute and a day, tokens a minute and a day,
0 = unlimited) checked before sending:

    LLM_QUOTAS=groq/openai/gpt-oss-20b=30,1000,8000,200000;...

A full bucket or a 429 is overload. Neither is retried: the step is skipped and,
on a 429, cooled down for the provider's Retry-After, and the next step runs.
Keys live in .env only (GROQ_API_KEY, GEMINI_API_KEY, OPENROUTER_API_KEY); a
provider without one is skipped. A model named as "provider/model" is
hosted-only (the analyst's shadow).

An OpenRouter step carries the vendor inside the model name
("openrouter/nvidia/<model>:free"), which is why every reader of a step uses
partition("/") and not split("/"): the provider is the first segment and the
whole remainder is the model the endpoint is asked for.

Its free tier is the tightest of the three -- 20 requests a minute and 50 a day
without a one-off top-up (reports/Free LLM providers.md) -- so its
":free" steps are held to that unless LLM_QUOTAS names them (step_quotas), or a
busy hour would spend the day's allowance and then earn a 429 a minute.

Only its ":free" models may be called (owner, 31 Dec 2026: "only use free models"). The account holds prepaid credit, so a paid
name would spend it. free_only() refuses one when the route is read and again before a request is built, and every request sets
a price ceiling of zero, so OpenRouter cannot pick a paid endpoint either.

Its models also reason by default, out of the same max_tokens the answer needs,
so every OpenRouter request switches thinking off (see request_body). Without
that a short-answer caller is billed for the thinking and reads back nothing.

Pure parsing and request shaping up top; the network call at the bottom.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import random
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

import aiohttp

from shared.utils.llm_policy import agent_pool, local_model_on
from shared.utils.llm_rotation import FIRST_ROUND_SENDS, LAST_ROUND_SENDS, plan_for
from shared.utils.quiet_failures import dropped, noted, swallowed

logger = logging.getLogger("sentinel.hosted_llm")

PROVIDERS: Dict[str, Tuple[str, str]] = {
    # name: (chat completions URL, env var holding the key)
    "groq": ("https://api.groq.com/openai/v1/chat/completions", "GROQ_API_KEY"),
    "gemini": ("https://generativelanguage.googleapis.com/v1beta/openai/chat/completions", "GEMINI_API_KEY"),
    # OpenRouter reaches many vendors behind one key, so its step names carry the
    # vendor too: "openrouter/nvidia/<model>:free". split_step partitions on the
    # first slash only, which leaves the rest of the slug intact.
    "openrouter": ("https://openrouter.ai/api/v1/chat/completions", "OPENROUTER_API_KEY"),
}
CHARS_PER_TOKEN = 4
HOSTED_TIMEOUT = aiohttp.ClientTimeout(total=float(os.getenv("LLM_HOSTED_TIMEOUT_SEC", "60")))
DEFAULT_MAX_TOKENS = 1024
COOLDOWN_KEY = "sentinel:hosted_llm:cooldown:{step}"
DUP_KEY = "sentinel:hosted_llm:dup:{day}"          # hash: site|calls, site|repeats (measured before any cache is built)
DUP_WINDOW_SEC = 600
FAILURE_COOLDOWN_SEC = 30       # a timeout, connection error or 5xx: stop sending to that step for a while
REFUSED_COOLDOWN_SEC = 300      # a 400, 401, 403 or 404: a bad key or a retired model does not fix itself in seconds
BUCKET_KEY = "sentinel:hosted_llm:{step}:{unit}:{window}"
MINUTE_LOOK_SEC = 5.0           # how often a full minute is looked at again while a call waits for it
CHARGED_COOLDOWN_SEC = 3600     # a free step that reported a cost: the longest pause _cool allows
_FREE_SLUG = re.compile(r"[\w.-]+/[\w.-]+:free")
# Free OpenRouter models may keep and train on what they are sent, so only the jobs whose whole prompt is a published SEC filing may use
# them (31 Dec 2026). Agents' prompts carry each other's conclusions, and the stock thesis and the researcher carry the model's results.
OPENROUTER_SITES = ("edgar_fundamentals_job", "customer_links_job", "comment_letter_job", "filing_extractor")
# Of those, the one that works through thousands of old reports (up to 192 calls a day) uses nothing else while its route has OpenRouter.
# Groq allows 100 calls a day per model, and the agents need them. A report OpenRouter cannot take stays in line.
OPENROUTER_ONLY_SITES = ("customer_links_job",)


@dataclass(frozen=True)
class Quota:
    rpm: int
    rpd: int
    tpm: int
    tpd: int


OPENROUTER_FREE_QUOTA = Quota(rpm=20, rpd=50, tpm=0, tpd=0)      # before the one-off top-up; an LLM_QUOTAS line replaces it


def parse_routes(spec: str) -> Dict[str, List[str]]:
    """'local=prov/model,prov/model;local2=...' -> {local: [steps]}."""
    out: Dict[str, List[str]] = {}
    for part in (spec or "").split(";"):
        local, _, steps = part.partition("=")
        named = [s.strip() for s in steps.split(",") if s.strip()]
        chain = [s for s in named if is_hosted(s)]
        for paid in (s for s in chain if not free_only(s)):
            dropped("utils.hosted_llm.paid_step", f"{paid!r} is not a free OpenRouter model and is never called", logger, variant=paid)
        chain = [s for s in chain if free_only(s)]
        for bad in (s for s in named if not is_hosted(s)):
            # Counted, because the route simply gets shorter: a typo in a long slug
            # ("openrouter/nvidia/<model>:free" has three parts) otherwise reads as a
            # provider that was never reached rather than one that was never asked.
            dropped("utils.hosted_llm.unknown_route_step", f"{bad!r} names no known provider",
                    logger, variant=bad)
        if local.strip() and chain:
            out[local.strip()] = chain
    return out


def parse_quotas(spec: str) -> Dict[str, Quota]:
    """'prov/model=rpm,rpd,tpm,tpd;...' -> {step: Quota}. Malformed entries are skipped."""
    out: Dict[str, Quota] = {}
    for part in (spec or "").split(";"):
        step, _, nums = part.partition("=")
        vals = [v.strip() for v in nums.split(",")]
        if step.strip() and len(vals) == 4 and all(v.isdigit() for v in vals):
            out[step.strip()] = Quota(*(int(v) for v in vals))
    return out


def step_quotas(spec: str, steps: List[str]) -> Dict[str, Quota]:
    """parse_quotas, plus OpenRouter's published free-tier limit for any ":free" step on it that `spec` leaves out. Unstated meant
    unlimited, and 50 requests is the whole day's allowance: past it every call is a wasted 429."""
    out = parse_quotas(spec)
    for step in steps:
        if step.startswith("openrouter/") and step.endswith(":free"):
            out.setdefault(step, OPENROUTER_FREE_QUOTA)
    return out


def is_hosted(model: Optional[str]) -> bool:
    """A step names a known provider before its first slash."""
    prov, sep, name = (model or "").partition("/")
    return bool(sep and name and prov in PROVIDERS)


def free_only(step: str) -> bool:
    """False for an OpenRouter step that is not one named ":free" model: a paid model, or a router that picks a model itself."""
    prov, _, name = step.partition("/")
    return prov != "openrouter" or _FREE_SLUG.fullmatch(name) is not None


def may_see(step: str, site: str) -> bool:
    """Whether the caller's text may go to this step: OpenRouter sees published filings only."""
    return not step.startswith("openrouter/") or site.partition(".py")[0] in OPENROUTER_SITES


def split_step(step: str) -> Tuple[str, str]:
    prov, _, name = step.partition("/")
    return prov, name


def estimate_tokens(prompt: str, max_tokens: int) -> int:
    return len(prompt) // CHARS_PER_TOKEN + max_tokens


def windows(now: float) -> Dict[str, str]:
    """The minute and UTC-day a request is counted in."""
    t = datetime.fromtimestamp(now, timezone.utc)
    return {"m": t.strftime("%Y%m%d%H%M"), "d": t.strftime("%Y%m%d")}


def prev_minute(now: float) -> str:
    """The minute before the one `now` is in, in the same form as windows()['m']."""
    return datetime.fromtimestamp(now - 60, timezone.utc).strftime("%Y%m%d%H%M")


def prev_weight(now: float) -> float:
    """How much of the previous minute still lies inside a sliding minute ending at `now`."""
    return 1.0 - (now % 60.0) / 60.0


def sliding(used: Dict[str, int], prev: Dict[str, int], now: float) -> Dict[str, int]:
    """`used` with the share of last minute's requests and tokens that a 60-second window ending now still covers.

    Counters are kept per calendar minute. Checked as they stand, a provider that limits per rolling minute
    sees twice the limit when a burst straddles a minute boundary (8,000 tokens at :59 and 8,000 at :00 is
    16,000 in two seconds), which is the 429 pattern seen on Groq at 22:00, 22:15 and 23:16 UTC on 6 Nov 2026."""
    w = prev_weight(now)
    out = dict(used)
    out["rm"] = used.get("rm", 0) + int(round(prev.get("rm", 0) * w))
    out["tm"] = used.get("tm", 0) + int(round(prev.get("tm", 0) * w))
    return out


_RETRY_DELAY = re.compile(r'"retryDelay"\s*:\s*"(\d+(?:\.\d+)?)s"')


def retry_seconds(retry_after: Optional[str], body: str = "", now: Optional[float] = None) -> Optional[int]:
    """Seconds a provider asks us to wait: the Retry-After header (seconds or an HTTP date), else Google's
    retryDelay in an error body. None when neither is usable."""
    if retry_after:
        t = retry_after.strip()
        try:
            return max(0, int(float(t)))
        except ValueError:
            try:
                dt = parsedate_to_datetime(t)
                return max(0, int(dt.timestamp() - (now if now is not None else time.time())))
            except (TypeError, ValueError) as exc:
                swallowed("utils.hosted_llm.retry_after_date", exc)      # an unreadable date falls through to the body's delay
    m = _RETRY_DELAY.search(body or "")
    return int(float(m.group(1))) + 1 if m else None


def over_quota(used: Dict[str, int], q: Quota, tokens: int) -> Optional[str]:
    """The limit this request would break, or None. `used` holds rm, rd, tm, td."""
    for name, lim, cur, add in (("rpm", q.rpm, used.get("rm", 0), 1), ("rpd", q.rpd, used.get("rd", 0), 1),
                                ("tpm", q.tpm, used.get("tm", 0), tokens), ("tpd", q.tpd, used.get("td", 0), tokens)):
        if lim and cur + add > lim:
            return name
    return None


STRICT_SITES_DEFAULT = "scenario_generator,scenario_research"
_SCHEMA_KEEPS = ("type", "enum", "const", "description", "$ref")
_BOUNDS = {"minLength": "at least {} character(s)", "maxLength": "at most {} characters", "minItems": "at least {} item(s)",
           "maxItems": "at most {} items", "minimum": "{} or more", "maximum": "{} or less", "pattern": "matching {}"}


def strict_schema(schema: Any) -> Optional[Dict[str, Any]]:
    """`schema` in the form strict decoding accepts, or None when it cannot be put that way.

    Every property is required and no other is allowed; a field that may be missing already says so with a null type. Bounds the
    decoder does not know (at most two signals) move into the description, where the model still reads them, and Pydantic still
    checks them. An object with no named properties (a free-form map) has no strict form."""
    if not isinstance(schema, dict):
        return None
    out: Dict[str, Any] = {k: schema[k] for k in _SCHEMA_KEEPS if k in schema}
    bounds = "; ".join(text.format(schema[k]) for k, text in _BOUNDS.items() if k in schema)
    if bounds:
        out["description"] = f"{out.get('description', '')} ({bounds})".strip()
    parts: List[Tuple[Dict[str, Any], str, Any]] = []
    if schema.get("type") == "object":
        props = schema.get("properties")
        if not props or schema.get("additionalProperties"):
            return None
        out.pop("description", None)          # a class docstring: notes for whoever reads the code
        out.update(properties={}, required=list(props), additionalProperties=False)
        parts += [(out["properties"], name, sub) for name, sub in props.items()]
    if schema.get("type") == "array":
        parts.append((out, "items", schema.get("items")))
    if "anyOf" in schema:
        out["anyOf"] = [None] * len(schema["anyOf"])
        parts += [(out["anyOf"], i, sub) for i, sub in enumerate(schema["anyOf"])]      # type: ignore[misc]
    if "$defs" in schema:
        out["$defs"] = {}
        parts += [(out["$defs"], name, sub) for name, sub in schema["$defs"].items()]
    if not out:
        return None
    for holder, key, sub in parts:
        done = strict_schema(sub)
        if done is None:
            return None
        holder[key] = done
    return out


def strict_for(step: str, fmt: Any, site: str) -> Optional[Dict[str, Any]]:
    """The strict schema to send `step`, or None for JSON mode: the model takes one (Groq's gpt-oss pair), the caller is named in
    LLM_STRICT_SCHEMA_SITES, and this schema was not refused before."""
    prov, model = split_step(step)
    sites = [s.strip() for s in os.getenv("LLM_STRICT_SCHEMA_SITES", STRICT_SITES_DEFAULT).split(",") if s.strip()]
    if prov != "groq" or "gpt-oss" not in model or not isinstance(fmt, dict) or not any(site.startswith(s) for s in sites):
        return None
    strict = strict_schema(fmt)
    return None if strict is None or (step, _digest(strict)) in _strict_refused else strict


def _digest(schema: Dict[str, Any]) -> str:
    return hashlib.sha1(json.dumps(schema, sort_keys=True).encode(), usedforsecurity=False).hexdigest()


def malformed_reply(body: str) -> Optional[Tuple[str, bool]]:
    """(what the model wrote, whether it ran out of tokens) when a 400 says its answer was not valid JSON, else None. That is a bad
    sample, not a bad key or a retired model."""
    if "json_validate_failed" not in body:
        return None
    try:
        err = json.loads(body).get("error") or {}
        wrote = err.get("failed_generation") or ""
        message = str(err.get("message") or "")
    except (ValueError, AttributeError):
        wrote, message = "", body
    return str(wrote) or "(the provider returned no text)", "max completion tokens" in message.lower()


def request_body(model: str, prompt: str, temperature: float, fmt: Optional[Union[str, dict]],
                 max_tokens: int, system: Optional[str] = None, *, provider: str, strict: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The chat request. A JSON-schema `format` becomes json_object mode plus the
    schema stated in the prompt: the local path enforces the shape with a grammar
    and drops the prose schema, which these endpoints cannot replace. The system
    prompt goes in the system role (it was pasted above the user text, where a
    chat model weighs it as one more paragraph of input). With `strict` the provider
    does enforce the shape, so the schema goes once, as the decoder's."""
    if not free_only(f"{provider}/{model}"):
        raise ValueError(f"{model} is not a free OpenRouter model")
    if isinstance(fmt, dict) and strict is None:
        prompt = (f"{prompt}\n\nJSON SCHEMA:\n{json.dumps(fmt, separators=(',', ':'))}\n"
                  "Return ONLY a raw JSON object conforming to this schema.")
    messages = ([{"role": "system", "content": system}] if system else []) + [{"role": "user", "content": prompt}]
    body: Dict[str, Any] = {
        "model": model,
        "messages": messages,
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    if fmt:
        body["response_format"] = {"type": "json_object"} if strict is None else {
            "type": "json_schema", "json_schema": {"name": "answer", "strict": True, "schema": strict}}
    if "gpt-oss" in model or model.startswith("gemini-3"):
        # Both reason by default, and reasoning is counted against the same
        # token quota as the answer (measured: 30s for a five-token reply).
        body["reasoning_effort"] = "low"
    if provider == "openrouter":
        # Its models reason by default and the thinking is spent out of max_tokens,
        # so a caller asking for a short answer gets an empty one: Nemotron 3.5
        # Lightning took 129 output tokens to say "OK", and nothing at all came back
        # under a 16-token cap. OpenRouter's own effort dial barely moves that
        # (measured: 123 tokens at "low"); switching thinking off does (2 tokens,
        # 0.4s against 2.6s). These steps stand in for a local 3B that never reasons,
        # and they draw on the tightest free tier in the chain, so pay for answers only.
        # Provider-wide on purpose: OpenRouter asks for reasoning per request, and its
        # per-model ":thinking" suffix is deprecated, so a step that should think has
        # to say so here rather than by carrying a different slug.
        body["reasoning"] = {"enabled": False}
        body["provider"] = {"max_price": {"prompt": 0, "completion": 0, "request": 0}}
    return body


def usage_as_ollama(resp: Dict[str, Any], elapsed_sec: float) -> Dict[str, Any]:
    """The response's usage in the fields the usage meter reads."""
    u = resp.get("usage") or {}
    choices = resp.get("choices") or []
    finish = (choices[0] or {}).get("finish_reason") if choices else None
    cached = int((u.get("prompt_tokens_details") or {}).get("cached_tokens") or 0)
    return {**({"cached_count": cached} if cached else {}),
            "prompt_eval_count": int(u.get("prompt_tokens") or 0),
            "eval_count": int(u.get("completion_tokens") or 0),
            "total_duration": int(elapsed_sec * 1e9),
            # Ollama's name for it, so the caller's truncation handling applies:
            # a reasoning model can spend max_tokens before its JSON closes.
            "done_reason": "length" if finish == "length" else "stop"}


def reply_text(resp: Dict[str, Any]) -> Optional[str]:
    choices = resp.get("choices") or []
    msg = (choices[0] or {}).get("message") or {} if choices else {}
    content = msg.get("content")
    return content if isinstance(content, str) and content.strip() else None


def mode() -> str:
    return os.getenv("LLM_HOSTED_MODE", "off").strip().lower()


def fallback_chain(model: str, site: str = "") -> List[str]:
    """Other hosted steps a hosted-only `model` may fall to when it is cooling or full.

    Only for the call sites named in LLM_FALLBACK_SITES (comma-separated prefixes of the
    usage-meter site, e.g. "scenario_generator"). A caller whose answers are stored or graded
    per model (headline scores with one training cutoff, the analyst shadow) is left off that
    list, so its series never mixes models. LLM_FALLBACKS="step=step,step;..." names the chain.
    A caller that rotates (llm_rotation.py) goes on to the rest of the agents' pool."""
    sites = [s.strip() for s in os.getenv("LLM_FALLBACK_SITES", "").split(",") if s.strip()]
    chain: List[str] = []
    if site and any(site.startswith(s) for s in sites):
        chain += parse_routes(os.getenv("LLM_FALLBACKS", "")).get(model, [])
    if plan_for(site).rotate:
        chain += agent_pool()
    return [s for s in dict.fromkeys(chain) if s != model]


def route_for(local_model: str, site: str = "") -> List[str]:
    """The hosted steps to try for a local model, in order; empty when off."""
    if is_hosted(local_model):
        steps = [local_model] + fallback_chain(local_model, site)
    elif mode() != "on":
        return []
    else:
        steps = parse_routes(os.getenv("LLM_ROUTES", "")).get(local_model, [])
    steps = [s for s in steps if may_see(s, site)]
    if site.partition(".py")[0] in OPENROUTER_ONLY_SITES:
        return [s for s in steps if s.startswith("openrouter/")] or steps
    return steps


# ── I/O ──────────────────────────────────────────────────────────────────────

_local_counts: Dict[str, int] = {}
_local_cooldown: Dict[str, float] = {}
# Steps already reported as keyless, so the fact is counted once and not once a call.
_keyless: set = set()
# (step, schema) pairs a provider would not decode strictly. Asked once a process: the same schema is refused the same way every time.
_strict_refused: set = set()


async def _reserve(raw: Any, step: str, q: Optional[Quota], tokens: int, now: Optional[float] = None) -> Optional[str]:
    """Counts this request against the step's buckets, unless it would overflow
    one; returns the limit it would break. Redis when the process has it, so the
    containers share one quota; in-process otherwise. `now` fixes the moment the
    request is counted at, so _release can give back to the same minute."""
    if q is None:
        return None
    now = time.time() if now is None else now
    w = windows(now)
    pm = prev_minute(now)
    keys = {"rm": BUCKET_KEY.format(step=step, unit="r", window=w["m"]),
            "rd": BUCKET_KEY.format(step=step, unit="r", window=w["d"]),
            "tm": BUCKET_KEY.format(step=step, unit="t", window=w["m"]),
            "td": BUCKET_KEY.format(step=step, unit="t", window=w["d"])}
    prev_keys = {"rm": BUCKET_KEY.format(step=step, unit="r", window=pm), "tm": BUCKET_KEY.format(step=step, unit="t", window=pm)}
    adds = {"rm": 1, "rd": 1, "tm": tokens, "td": tokens}
    if raw is None:
        # Windows that have passed are dropped, or a long-lived process would
        # keep four keys for every minute it ever called a hosted model. The
        # minute before this one is kept: the sliding minute still counts part of it.
        live = (w["m"], w["d"], pm)
        for stale in [k for k in _local_counts if not k.endswith(live)]:
            del _local_counts[stale]
        used = sliding({k: _local_counts.get(v, 0) for k, v in keys.items()},
                       {k: _local_counts.get(v, 0) for k, v in prev_keys.items()}, now)
        broken = over_quota(used, q, tokens)
        if broken:
            return broken
        for k, v in keys.items():
            _local_counts[v] = _local_counts.get(v, 0) + adds[k]
        return None
    # Increment first, then check, and give it back if it overflowed: a read
    # followed by a separate increment let containers reserving in the same
    # moment all pass on the same count and overrun the shared quota.
    async with raw.pipeline() as pipe:
        for k, v in keys.items():
            pipe.incrby(v, adds[k])
            pipe.expire(v, 120 if k.endswith("m") else 90000)
        res = await pipe.execute()
    after = {k: int(res[2 * i]) for i, k in enumerate(keys)}
    before = {k: after[k] - adds[k] for k in keys}
    try:
        pv = await raw.mget(list(prev_keys.values()))
        before = sliding(before, {k: int(v or 0) for k, v in zip(prev_keys, pv)}, now)
    except Exception as exc:                 # without the previous minute the check is the old fixed window
        swallowed("utils.hosted_llm.previous_window", exc, logger, detail=step)
    broken = over_quota(before, q, tokens)
    if broken:
        async with raw.pipeline() as pipe:
            for k, v in keys.items():
                pipe.decrby(v, adds[k])
            await pipe.execute()
    return broken


def unused_tokens(reserved: int, usage: Optional[Dict[str, Any]], step: str = "") -> int:
    """Tokens reserved for a request that it did not use: all of them when it
    was not served (usage None), else the reservation less prompt and
    completion as the provider counted them. Never negative.

    Groq does not count the part of a prompt it had cached against its limits
    (console.groq.com/docs/prompt-caching, read 24 Dec 2026), so for a Groq
    `step` that part is unused too. The scenario writer's rules open every
    prompt, and were charged in full to a bucket Groq had not charged."""
    if usage is None:
        return max(0, reserved)
    used = int(usage.get("prompt_eval_count") or 0) + int(usage.get("eval_count") or 0)
    if step.startswith("groq/"):
        used -= min(int(usage.get("cached_count") or 0), int(usage.get("prompt_eval_count") or 0))
    return max(0, reserved - used) if used else 0


async def _release(raw: Any, step: str, q: Optional[Quota], tokens: int, at: Optional[float] = None) -> None:
    """Gives unused tokens back to the step's minute and day buckets, the ones the request was counted in (`at`).

    Given back to the minute the call returned in, a request that straddled a minute boundary left its own minute
    over-counted and drove the next one negative (minute buckets of -1,193 to -6,080 tokens were found on 11 Nov 2026),
    which let that later minute pass the provider's limit.

    A request reserves its prompt plus max_tokens, and nothing gave back what
    it did not use: headline scoring reserved ~2,300 a call and used ~1,280,
    so three calls closed the 120B's 8,000-a-minute bucket and a 4,000-token
    scenario behind them was skipped (36 such skips on 30 Oct 2026)."""
    if q is None or tokens <= 0:
        return
    w = windows(time.time() if at is None else at)
    keys = [BUCKET_KEY.format(step=step, unit="t", window=w["m"]), BUCKET_KEY.format(step=step, unit="t", window=w["d"])]
    if raw is None:
        for k in keys:
            if k in _local_counts:
                _local_counts[k] = max(0, _local_counts[k] - tokens)
        return
    try:
        # Only a window still being counted. Taking tokens off one that had expired created a negative counter with no expiry, which
        # then let that bucket admit more than the provider's limit for good.
        live = [k for k in keys if await raw.exists(k)]
        if not live:
            return
        async with raw.pipeline() as pipe:
            for k in live:
                pipe.decrby(k, tokens)
            await pipe.execute()
    except Exception as exc:
        swallowed("utils.hosted_llm.release", exc, logger)


async def _cooling(raw: Any, step: str) -> bool:
    if raw is None:
        return _local_cooldown.get(step, 0.0) > time.time()
    return bool(await raw.exists(COOLDOWN_KEY.format(step=step)))


async def _cool(raw: Any, step: str, seconds: int) -> None:
    seconds = max(5, min(seconds, 3600))
    if raw is None:
        _local_cooldown[step] = time.time() + seconds
    else:
        await raw.set(COOLDOWN_KEY.format(step=step), "1", ex=seconds)


async def wait_for_room(raw: Any, model: str, tokens: int, max_wait: float, site: str = "") -> bool:
    """Waits up to `max_wait` seconds for a hosted step on this route to have room in its minute; False when none will.

    A second scenario-sized request does not fit the minute the first one was counted in, so the retry of a malformed answer was refused
    by this client's own bucket and the scenario was lost. Only a full minute is waited for. A cooldown is the provider asking to be left
    alone, a spent day will not refill, and a request larger than the whole minute never fits."""
    until = time.monotonic() + max_wait
    while True:
        blocks = [await _blocked(raw, step, tokens) for step in route_for(model, site)]
        if None in blocks:
            return True
        if not any(b in ("rpm", "tpm") for b in blocks) or time.monotonic() >= until:
            return False
        await asyncio.sleep(min(5.0, max(0.1, until - time.monotonic())))


async def _opens_in(raw: Any, step: str, tokens: int, reserve: float) -> Optional[float]:
    """Seconds until `step` may take this request: 0 now, None when that is not known or not soon (a spent day, no key, too large)."""
    why = await _blocked(raw, step, tokens, reserve)
    if why is None:
        return 0.0
    if why in ("rpm", "tpm"):
        return MINUTE_LOOK_SEC                    # the minute slides: looked at again until there is room
    if why != "cooling":
        return None
    if raw is None:
        return max(1.0, _local_cooldown.get(step, 0.0) - time.time())
    left = await raw.ttl(COOLDOWN_KEY.format(step=step))       # as long as the provider asked for
    return None if left == -1 else max(1.0, float(left))


async def wait_for_any(raw: Any, steps: Iterable[str], tokens: int, max_wait: float, reserve: float = 0.0) -> Optional[str]:
    """The first of `steps` with room, waiting for one to reopen; None at once when none will within `max_wait` seconds.

    Reads only, so waiting costs no request. The small random part keeps callers that wait for the same reset from all sending at it."""
    order, until = list(steps), time.monotonic() + max_wait
    while True:
        soonest: Optional[float] = None
        for step in order:
            opens = await _opens_in(raw, step, tokens, reserve)
            if opens == 0.0:
                return step
            if opens is not None and (soonest is None or opens < soonest):
                soonest = opens
        if soonest is None or time.monotonic() + soonest > until:
            return None
        await asyncio.sleep(soonest + random.uniform(0.0, 1.0))


def answer_room(model: str, sent_chars: int) -> Optional[int]:
    """The most answer tokens a request of this size can ask of a hosted-only model without exceeding its minute; None when unlimited."""
    q = step_quotas(os.getenv("LLM_QUOTAS", ""), [model]).get(model)
    return max(0, q.tpm - sent_chars // CHARS_PER_TOKEN) if q and q.tpm else None


async def _blocked(raw: Any, step: str, tokens: int, reserve: float = 0.0) -> Optional[str]:
    """What stops `step` taking this request now ("key", "cooling", "size" or the limit's name), or None. Reads only."""
    if not free_only(step):
        return "paid"
    if not os.getenv(PROVIDERS[split_step(step)[0]][1], "").strip():
        return "key"
    try:
        if await _cooling(raw, step):
            return "cooling"
        q = step_quotas(os.getenv("LLM_QUOTAS", ""), [step]).get(step)
        if q is None:
            return None
        now = time.time()
        w = windows(now)
        pm = prev_minute(now)
        keys = {"rm": BUCKET_KEY.format(step=step, unit="r", window=w["m"]),
                "rd": BUCKET_KEY.format(step=step, unit="r", window=w["d"]),
                "tm": BUCKET_KEY.format(step=step, unit="t", window=w["m"]),
                "td": BUCKET_KEY.format(step=step, unit="t", window=w["d"]),
                "prm": BUCKET_KEY.format(step=step, unit="r", window=pm),
                "ptm": BUCKET_KEY.format(step=step, unit="t", window=pm)}
        if raw is None:
            got = {k: _local_counts.get(v, 0) for k, v in keys.items()}
        else:
            got = {k: int(v or 0) for k, v in zip(keys, await raw.mget(list(keys.values())))}
        used = sliding({k: got[k] for k in ("rm", "rd", "tm", "td")}, {"rm": got["prm"], "tm": got["ptm"]}, now)
        share = max(0.0, 1.0 - float(reserve))
        q_avail = Quota(*(int(v * share) if v else 0 for v in (q.rpm, q.rpd, q.tpm, q.tpd))) if reserve else q
        if q_avail.tpm and tokens > q_avail.tpm:
            return "size"
        # The day first: a full minute is worth waiting for only while the day has room.
        day = over_quota({"rd": used["rd"], "td": used["td"]}, Quota(0, q_avail.rpd, 0, q_avail.tpd), tokens)
        return day or over_quota(used, q_avail, tokens)
    except Exception as exc:
        logger.debug("Hosted capacity check for %s failed: %s", step, exc)
        return "unreadable"


async def has_capacity(raw: Any, local_model: str, tokens: int = 1000, reserve: float = 0.0, site: str = "") -> bool:
    """Whether some hosted step on this model's route could take a call now:
    a key, no cooldown, and room in its buckets. Read only, nothing reserved.
    Lets callers skip the local CPU budget for work that will not run locally.
    `reserve` is the share of each limit a lower-priority caller must leave
    for others: at 0.3 it sees room only below 70% of every limit."""
    for step in route_for(local_model, site):
        if await _blocked(raw, step, tokens, reserve) is None:
            return True
    return False


async def _note_prompt(raw: Any, site: str, text: str) -> None:
    """Counts, by caller, the calls and the calls whose exact prompt was seen in the last DUP_WINDOW_SEC.

    Measurement only. A prompt-level response cache would also answer the schema-retry path (the same prompt
    sent again to get a new sample) with the same malformed text, so none is built until this says how often
    prompts repeat and from which callers."""
    if raw is None:
        return
    try:
        digest = hashlib.sha1(text.encode("utf-8", "replace"), usedforsecurity=False).hexdigest()[:20]
        fresh = await raw.set(f"sentinel:hosted_llm:seen:{digest}", "1", nx=True, ex=DUP_WINDOW_SEC)
        key = DUP_KEY.format(day=datetime.now(timezone.utc).strftime("%Y%m%d"))
        name = site or "unknown"
        async with raw.pipeline() as pipe:
            pipe.hincrby(key, f"{name}|calls", 1)
            if not fresh:
                pipe.hincrby(key, f"{name}|repeats", 1)
            pipe.expire(key, 3 * 86400)
            await pipe.execute()
    except Exception as exc:
        swallowed("utils.hosted_llm.prompt_repeat_count", exc, logger)


async def complete(session: Optional[aiohttp.ClientSession], raw: Any, local_model: str, prompt: str,
                   temperature: float, fmt: Optional[Union[str, dict]],
                   max_tokens: Optional[int], system: Optional[str] = None,
                   site: str = "") -> Optional[Tuple[str, str, Dict[str, Any]]]:
    """(text, step, usage) from the first hosted step that answers, or None when
    the route is empty or every step is unavailable (no key, cooling, over
    quota, 429, error). A caller with a plan (llm_rotation.py) then waits once for the
    first step to reopen, and tries once more; one with a local model to go to does not wait.
    `site` is the caller, for fallback_chain, strict_for and the plan."""
    plan = plan_for(site)
    await _note_prompt(raw, site, f"{system or ''}|{prompt}")
    ask = (session, raw, local_model, prompt, temperature, fmt, max_tokens, system, site)
    got = await _one_round(*ask, max_sends=FIRST_ROUND_SENDS if plan.wait_sec else 0)
    if got is not None or not plan.wait_sec or (not is_hosted(local_model) and local_model_on()):
        return got
    size = estimate_tokens(f"{system or ''}{prompt}{json.dumps(fmt) if isinstance(fmt, dict) else ''}", int(max_tokens or DEFAULT_MAX_TOKENS))
    if await wait_for_any(raw, route_for(local_model, site), size, plan.wait_sec) is not None:
        got = await _one_round(*ask, max_sends=LAST_ROUND_SENDS)
    if got is None:
        dropped("utils.hosted_llm.last_resort_failed", "no model answered, and none reopened in the time this caller can wait", logger, variant=site)
    else:
        noted("utils.hosted_llm.last_resort_answered", "a call every model had refused was answered after a wait", logger, variant=site)
    return got


async def _one_round(session: Optional[aiohttp.ClientSession], raw: Any, local_model: str, prompt: str, temperature: float,
                     fmt: Optional[Union[str, dict]], max_tokens: Optional[int], system: Optional[str], site: str,
                     max_sends: int = 0) -> Optional[Tuple[str, str, Dict[str, Any]]]:
    """Each step of the route in turn. Never retries a step, except once in JSON mode when it refuses the strict schema itself.
    `max_sends` caps the requests really sent; 0 is no cap."""
    steps = route_for(local_model, site)
    if not steps:
        if is_hosted(local_model):
            dropped("utils.hosted_llm.private_text", f"{local_model} is not sent the text of {site or 'an unnamed caller'}", logger, variant=site)
        return None
    quotas = step_quotas(os.getenv("LLM_QUOTAS", ""), steps)
    mt = int(max_tokens or DEFAULT_MAX_TOKENS)
    sends = 0
    own = session is None
    sess = session or aiohttp.ClientSession()
    try:
        tries: List[Tuple[str, Optional[Dict[str, Any]]]] = []
        for step in steps:
            strict = strict_for(step, fmt, site)
            tries += [(step, strict), (step, None)] if strict is not None else [(step, None)]
        refused_schema = False
        for i, (step, strict) in enumerate(tries):
            if i and tries[i - 1][0] == step and not refused_schema:
                continue                      # the JSON-mode try is only for a schema that was refused
            refused_schema = False
            if max_sends and sends >= max_sends:
                break
            if not free_only(step):           # a model setting can name a step without going through parse_routes
                dropped("utils.hosted_llm.paid_step", f"{step!r} is not a free OpenRouter model and is never called", logger, variant=step)
                continue
            prov, model = split_step(step)
            url, key_env = PROVIDERS[prov]
            key = os.getenv(key_env, "").strip()
            if not key:
                # Once per step, not once per call: a provider without a key is a
                # documented skip, and a drumbeat of it would bury the real drops in
                # the heartbeat. Silence is not the answer either -- a key spelled
                # OPEN_ROUTER_API_KEY took the whole provider out of the chain and
                # left a shorter route as the only evidence.
                if step not in _keyless:
                    _keyless.add(step)
                    dropped("utils.hosted_llm.no_key", f"{step} skipped: {key_env} is unset", logger,
                            variant=step)
                continue
            try:
                if await _cooling(raw, step):
                    continue
                # Sized from what is sent: the output schema is added to the prompt, and it counts against the token quota.
                body_out = request_body(model, prompt, temperature, fmt, mt, system, provider=prov, strict=strict)
                sent = "".join(m["content"] for m in body_out["messages"]) + (json.dumps(strict, separators=(",", ":")) if strict else "")
                reserved = estimate_tokens(sent, mt)
                reserved_at = time.time()
                broken = await _reserve(raw, step, quotas.get(step), reserved, now=reserved_at)
                if broken:
                    logger.info("Hosted %s skipped: %s quota would be exceeded", step, broken)
                    continue
                usage: Optional[Dict[str, Any]] = None
                sends += 1
                try:
                    t0 = time.monotonic()
                    async with sess.post(url, json=body_out,
                                         headers={"Authorization": f"Bearer {key}"}, timeout=HOSTED_TIMEOUT) as resp:
                        if resp.status == 429:
                            wait = retry_seconds(resp.headers.get("retry-after"), (await resp.text())[:600])
                            await _cool(raw, step, wait if wait is not None else 60)
                            logger.warning("Hosted %s rate-limited (429); cooling down %ss", step, wait if wait is not None else 60)
                            continue
                        if resp.status != 200:
                            # Any other refusal also cools the step, or every following call re-sends to it: a 503
                            # for the provider's own wait, a 5xx without one for FAILURE_COOLDOWN_SEC, a 400 to 404
                            # (bad key, retired model) for REFUSED_COOLDOWN_SEC.
                            full = await resp.text()
                            bad = malformed_reply(full) if resp.status == 400 else None
                            if bad is not None:
                                noted("utils.hosted_llm.malformed_reply", f"{step} rejected its own answer as invalid JSON", logger, variant=step)
                                usage = {"prompt_eval_count": len(sent) // CHARS_PER_TOKEN, "eval_count": mt if bad[1] else len(bad[0]) // CHARS_PER_TOKEN,
                                         "total_duration": int((time.monotonic() - t0) * 1e9), "done_reason": "length" if bad[1] else "stop"}
                                if is_hosted(local_model):
                                    return bad[0], step, usage        # the caller corrects and asks again, as for any malformed answer
                                continue                              # another step answers this one
                            if resp.status == 400 and strict is not None:
                                _strict_refused.add((step, _digest(strict)))
                                refused_schema = True
                                dropped("utils.hosted_llm.strict_refused", f"{step} would not take the schema; asking in JSON mode", logger,
                                        detail=full[:200], variant=step)
                                continue
                            body = full[:200]
                            wait = retry_seconds(resp.headers.get("retry-after"), body)
                            await _cool(raw, step, wait if wait is not None
                                        else (FAILURE_COOLDOWN_SEC if resp.status >= 500 else REFUSED_COOLDOWN_SEC))
                            dropped("utils.hosted_llm.refused", f"{step} answered HTTP {resp.status}", logger, detail=body)
                            continue
                        data = await resp.json(content_type=None)
                    usage = usage_as_ollama(data, time.monotonic() - t0)
                    if prov == "openrouter" and float((data.get("usage") or {}).get("cost") or 0) > 0:
                        dropped("utils.hosted_llm.free_step_charged", f"{step} reported a cost; paused for an hour", logger, variant=step)
                        await _cool(raw, step, CHARGED_COOLDOWN_SEC)
                    text = reply_text(data)
                    if text is None:
                        # An empty 200 spends a request and answers nothing, so it is a failure
                        # like the others: counted, and cooled so the next call does not buy the
                        # same silence. A model that spends max_tokens on reasoning lands here,
                        # which is how one stayed invisible behind a single warning line.
                        dropped("utils.hosted_llm.empty_reply", f"{step} answered HTTP 200 with no content",
                                logger, variant=step)
                        await _cool(raw, step, FAILURE_COOLDOWN_SEC)
                        continue
                    return text, step, usage
                finally:
                    # What the request did not use goes back to the bucket.
                    await _release(raw, step, quotas.get(step), unused_tokens(reserved, usage, step), at=reserved_at)
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                # A timeout cost this call HOSTED_TIMEOUT already; the cooldown stops the next one paying it too.
                swallowed("utils.hosted_llm.step_failed", exc, logger, detail=step)
                await _cool(raw, step, FAILURE_COOLDOWN_SEC)
                continue
        return None
    finally:
        if own:
            await sess.close()


__all__ = ["PROVIDERS", "Quota", "answer_room", "complete", "estimate_tokens", "fallback_chain", "free_only", "has_capacity", "wait_for_any", "is_hosted", "malformed_reply", "mode", "over_quota", "parse_quotas",
           "parse_routes", "prev_minute", "prev_weight", "reply_text", "request_body", "retry_seconds", "route_for", "sliding",
           "step_quotas", "strict_for", "strict_schema", "usage_as_ollama", "wait_for_room", "windows"]
