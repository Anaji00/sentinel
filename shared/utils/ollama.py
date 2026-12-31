"""
shared/utils/ollama.py
 
SENTINEL SHARED OLLAMA CLIENT (WITH DYNAMIC TIMEOUT OFFLOADING)
===============================================================
Single, shared HTTP client for all local inference across the platform.
Features:
  1. Performance Optimizations: Explicitly caps context size (`num_ctx: 4096`)
     to speed up prompt processing.
  2. Dynamic Offloading: Automatically switches and offloads requests to alternative
     pulled models (e.g. gemma:2b) upon detecting timeouts or inference errors.
"""

import asyncio
import contextlib
import hashlib
import json
import logging
import os
from functools import lru_cache
import re
import time
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Type, Union
 
import aiohttp
from pydantic import BaseModel, ValidationError
from shared.utils import hosted_llm, switches
from shared.utils.llm_policy import local_model_on
from shared.utils.metrics import MetricsCollector
from shared.utils.quiet_failures import noted, swallowed
 
logger = logging.getLogger("sentinel.ollama")

# Wall-clock budget for one inference request including every fallback hop.
# Shared across the chain rather than renewed per model.
CORRECTION_CHARS = 1300       # the correction added to a retry, at its longest
INFERENCE_CHAIN_DEADLINE_SEC = float(os.getenv("INFERENCE_CHAIN_DEADLINE_SEC", "900"))

# Default lifetime of a cached model response. Deliberately short: most prompts
# here describe market or telemetry conditions that move within minutes.
LLM_CACHE_TTL_SEC = int(os.getenv("LLM_CACHE_TTL_SEC", "300"))
 
OLLAMA_URL     = os.getenv("OLLAMA_URL", "http://sentinel-ollama:11434")
# The fallback when AGENT_MODEL is unset. Kept in step with what compose and
# .env actually name, because a default that disagrees with the deployment is a
# second configuration nobody is reading.
DEFAULT_MODEL_NAME = "qwen2.5:3b"
# Default is what the tiers actually run. "qwen2.5:7b" was a 4.7 GB image
# against a 4.5 GB container limit -- unloadable, so any caller that reached
# this default timed out rather than answering.
OLLAMA_MODEL   = os.getenv("AGENT_MODEL", DEFAULT_MODEL_NAME)
OLLAMA_FALLBACK_MODEL = os.getenv("OLLAMA_FALLBACK_MODEL", "qwen2.5:3b")

# Models this deployment is permitted to load, whatever `ollama list` returns.
#
# `_get_fallback_model` chose from every pulled tag, ranked "gemma" first, and
# `_resolve_model` step 3 took `available[0]`. Both could reach llama3:latest
# and qwen2.5:7b -- 4.7 GB images against the ollama container's 4.5 GB limit,
# so the request cannot load, produces nothing, and pays the full 600 s client
# timeout before the ladder moves on. main.py already says the heavy agents did
# exactly this; the ladder that did it was never narrowed.
#
# Six models are pulled on this host and four of them fit. Listing the four is
# the whole mechanism: an unloadable model is skipped at the point the choice is
# made rather than discovered by timing out.
#
# qwen3:0.6b and qwen3:1.7b added when the fleet moved to qwen3. The 0.6b is
# 522 MB against qwen2.5:1.5b's 986 MB, and CPU generation is bound by bytes
# moved per token, so roughly half the weights is roughly twice the tokens a
# second on the same cores. qwen2.5:1.5b stays listed as a manual escape hatch;
# nothing routes to it automatically any more, because the configured fallback
# now names qwen3:0.6b and a fallback to a *different* model would be an
# eviction and a reload against one model slot.
#
# Qwen3 emits a reasoning trace by default. See `_THINKING_ENABLED` -- every
# request sends `think: false`, without which a 400-token trace nobody reads
# costs 160 seconds here before the answer begins.
OLLAMA_ALLOWED_MODELS = frozenset(
    m.strip()
    for m in os.getenv(
        "OLLAMA_ALLOWED_MODELS",
        # One family, because only one model may be resident.
        #
        # `_get_fallback_model` picks any pulled model this list admits that is
        # not the one that just failed -- and under OLLAMA_MAX_LOADED_MODELS=1
        # loading it EVICTS the resident model and pays a reload. Observed
        # directly: qwen3:0.6b was configured everywhere, a single Ollama
        # connection error fired the discovery path, and gemma3:1b ended up
        # resident with UNTIL=Forever while every agent was asking for qwen3.
        #
        # The codebase already settled this for the tiers -- "Both tiers name
        # the same model for the same reason" -- but the discovery path was
        # still allowed to reach across families. With one entry it finds
        # nothing and the caller retries the primary, which is the behaviour
        # the log already describes as correct: "No secondary fallback model
        # pulled in local Ollama. Retrying on 'qwen3:0.6b'".
        #
        # Widen this only alongside OLLAMA_MAX_LOADED_MODELS.
        #
        # qwen2.5:3b since 8 October: the fleet moved to it together (see the
        # agent tiers in docker-compose.yml).
        "qwen2.5:3b",
    ).split(",")
    if m.strip()
)


def _permitted(models: list) -> list:
    """Pulled models the allowlist admits, in the order given.

    An empty allowlist means "no opinion" rather than "nothing allowed", so
    clearing the env var restores the old behaviour instead of stopping every
    inference.
    """
    if not OLLAMA_ALLOWED_MODELS:
        return list(models)
    return [m for m in models if m in OLLAMA_ALLOWED_MODELS]


# How long ollama holds a model in RAM after a request. Mirrors the server-side
# OLLAMA_KEEP_ALIVE so the client does not contradict it. Pinning permanently is
# the right trade on a CPU-only host with memory to spare: a cold load costs
# ~15s and the agent tiers are called in bursts.
#
# The env var and the REST field do NOT share a grammar. The server accepts the
# string "-1" to mean forever; the API's `keep_alive` field parses a *duration*,
# so "-1" fails with `time: missing unit in duration "-1"` and the request 400s.
# As a JSON number it is valid, and negative still means forever. Sending the
# env var through verbatim took the entire reasoning tier down: every inference
# returned 400, each agent burned its retry and fallback ladder on it, and the
# consumers wedged -- 0 messages/minute across every topic that calls a model.
def _coerce_keep_alive(raw: str):
    """Duration strings pass through; bare numbers become JSON numbers."""
    value = str(raw).strip()
    try:
        return int(value)
    except ValueError:
        return value


OLLAMA_KEEP_ALIVE = _coerce_keep_alive(os.getenv("OLLAMA_KEEP_ALIVE", "5m"))
# Dynamic timeout: Enforce 1200 seconds (20 mins) to allow local CPU/GPU heavy LLM inference completion
@lru_cache(maxsize=1)
def _inference_threads() -> Optional[int]:
    """llama.cpp worker threads, or None to let Ollama decide.

    Measured here: the ollama runner ran 16 threads against the 6-core cgroup
    quota in `cpus: '6.0'`. nproc and os.cpu_count() report the host's 12 CPUs
    and never see the quota, so llama.cpp sized its pool to CPUs the container
    may not use and the threads then contended for six cores' worth of
    scheduling -- visible as throughput below the cap (383% of 600%), not as an
    error.

    Read only from OLLAMA_NUM_THREAD, deliberately. The obvious implementation
    -- detect the quota from cgroup -- reads the *caller's* cgroup, and the
    caller is an agent container, not the model server: agents-heavy is capped
    at 2.5 cores, so it would have told a 6-core Ollama to use 2 threads and
    made inference slower than leaving it alone. Only the deployment knows the
    server's allocation, so it is stated rather than inferred.

    None means "send no num_thread", preserving Ollama's own default.
    """
    raw = os.getenv("OLLAMA_NUM_THREAD")
    if not raw:
        return None
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Ignoring non-numeric OLLAMA_NUM_THREAD=%r", raw)
        return None
    if value < 1:
        logger.warning("Ignoring OLLAMA_NUM_THREAD=%s: must be >= 1", value)
        return None
    return value


# Token budgets for structured output.
#
# The ceilings exist because generation is linear in tokens on a CPU-only host.
# The defaults stay low for callers that do not state a need; a caller that asks
# for more has a schema that requires it, and truncating that request produces
# text no parser can use.
# 640, and the arithmetic that halved it to 192 was wrong.
#
# The claim was that "every 100 tokens is 40 seconds at 2.5 tok/s, so halving
# the budget roughly doubles answers per hour". That treats num_predict as a
# target. It is a maximum: with schema-constrained decoding the model stops
# when the JSON object closes, and it was measured stopping early -- a request
# for 120 tokens returned after 67. An answer that completes in 200 tokens
# costs 200 tokens whether the budget says 192, 384 or 640, so lowering the
# ceiling buys nothing from the answers that already fit.
#
# What lowering it does buy is truncation. A truncated answer is not a shorter
# answer: `_extract_json` needs a closing brace, so the response is unusable,
# and the retry doubles the budget and runs the whole inference again. On a
# host affording ~43 inferences an hour that is two slots spent for one result
# -- so the cut made throughput worse in exactly the cases where it bit.
#
# 640 rather than higher because `max_deliverable_tokens()` is 900 at the
# current measured rate, and a default sitting at the ceiling leaves the retry
# nothing to double into. That cap is computed from the observed generation
# rate rather than configured, so a faster model raises it without this number
# changing.
SMALL_MODEL_DEFAULT_TOKENS = int(os.getenv("OLLAMA_SMALL_DEFAULT_TOKENS", "640"))
# Measured: a scenario at 1024 tokens produced 4,056 characters and still had
# not closed its JSON. The schema is three nested hypotheses of seven fields
# each plus five top-level fields, so a complete answer runs past 1,500 tokens.
# Generation is linear in tokens -- 1024 took ~2m40s here -- which is why the
# default stays low and only a caller that declares a large schema pays for it.
SMALL_MODEL_MAX_TOKENS = int(os.getenv("OLLAMA_SMALL_MAX_TOKENS", "2048"))
LARGE_MODEL_DEFAULT_TOKENS = int(os.getenv("OLLAMA_LARGE_DEFAULT_TOKENS", "768"))
LARGE_MODEL_MAX_TOKENS = int(os.getenv("OLLAMA_LARGE_MAX_TOKENS", "2048"))


_raw_timeout = float(os.getenv("OLLAMA_TIMEOUT", "1200.0"))
OLLAMA_TIMEOUT = aiohttp.ClientTimeout(total=max(600.0, _raw_timeout))

# Measured generation rate for this deployment, in tokens per second.
#
# 2.5 tok/s, taken from the server's own completion times on a CPU-only 6-core
# allocation: 6m37s and 2m12s for agent-sized answers, and a 16-token request
# that could not complete because it queued behind one of them.
OLLAMA_TOKENS_PER_SEC = float(os.getenv("OLLAMA_TOKENS_PER_SEC", "2.5"))

# The rate the server reports for itself, which is not the same number.
#
# 2.5 was taken from *completion times* -- the comment above says so, and notes
# a 16-token request that could not complete because it queued. That is wall
# clock on a server running OLLAMA_NUM_PARALLEL=1 with eleven consumers, so it
# is mostly waiting. Measured agent-side: 313s, 487s, 1,237s, 1,654s, 2,085s for
# single calls, alongside 67 budget refusals in the same 45 minutes.
#
# Using a queue measurement as a generation rate makes the platform shorten its
# own answers: _generation_token_cap multiplies it by the timeout, which is how
# a 1,800-token request became 900. The model itself -- qwen2.5:1.5b at Q4 on
# six cores -- generates far faster than 2.5 tok/s; it simply rarely gets to.
#
# Ollama returns eval_count and eval_duration on every response: the tokens it
# produced and the nanoseconds it spent producing them, excluding queue and
# excluding prompt evaluation. That is the real generation rate, and it is
# already in every reply this client parses. Learned from it, the budget adapts
# to the host instead of encoding one afternoon's observation of a queue.
_OBSERVED_TOK_PER_SEC: Optional[float] = None

# Weight on the newest observation. Slow, because a single unusually short
# generation should not move a budget that governs timeouts.
_TOK_RATE_ALPHA = 0.2

# Bounds. The floor is the old constant, so a host that genuinely is this slow
# behaves exactly as before; the ceiling stops one anomalous reading from
# authorising a request that cannot finish.
_TOK_RATE_FLOOR = 2.5
_TOK_RATE_CEILING = 60.0

# Generations required before the learned rate is trusted over the floor.
_TOK_RATE_MIN_SAMPLES = 3
_tok_rate_samples = 0


def observe_generation_rate(data: dict) -> None:
    """Learns the server's own generation rate from a completed response.

    `eval_count / eval_duration` is what the model produced and how long it
    spent producing it. It excludes queueing and prompt evaluation, which is
    exactly what makes it the right number for sizing an answer.
    """
    global _OBSERVED_TOK_PER_SEC, _tok_rate_samples
    if not isinstance(data, dict):
        return
    try:
        count = float(data.get("eval_count") or 0)
        nanos = float(data.get("eval_duration") or 0)
    except (TypeError, ValueError):
        return
    if count < 16 or nanos <= 0:
        # Too few tokens to measure a rate from.
        return

    rate = count / (nanos / 1e9)
    if not (0 < rate < 1000):
        return
    rate = max(_TOK_RATE_FLOOR, min(_TOK_RATE_CEILING, rate))

    if _OBSERVED_TOK_PER_SEC is None:
        _OBSERVED_TOK_PER_SEC = rate
    else:
        _OBSERVED_TOK_PER_SEC = _TOK_RATE_ALPHA * rate + (1 - _TOK_RATE_ALPHA) * _OBSERVED_TOK_PER_SEC
    _tok_rate_samples += 1

    # Persisted as it is learned, so the next restart starts from the measured
    # rate instead of the floor. Fire-and-forget: sizing must not wait on Redis.
    if _tok_rate_redis is not None and _tok_rate_samples % 5 == 0:
        try:
            asyncio.get_running_loop().create_task(persist_generation_rate())
        except RuntimeError as exc:
            # No running loop -- a synchronous caller, or interpreter shutdown.
            # The next observation inside a loop persists it, so this costs the
            # memory and nothing else.
            swallowed("shared.utils.ollama.persist_generation_rate", exc, logger)

    if _tok_rate_samples in (1, 3, 10, 50) or _tok_rate_samples % 250 == 0:
        logger.info(
            "Generation rate measured from the server's own telemetry: %.1f tok/s "
            "over %d sample(s). The configured floor is %.1f, which was a "
            "wall-clock figure including queue time.",
            _OBSERVED_TOK_PER_SEC, _tok_rate_samples, _TOK_RATE_FLOOR,
        )


# Where the learned rate lives between restarts.
#
# `_OBSERVED_TOK_PER_SEC` is a module global in each of three separate
# processes, reset to None every time any of them restarts. Three samples are
# required before it is trusted and a generation takes about three minutes, so
# the deployment spends most of its life at the 2.5 floor -- while the host's
# own telemetry says 10.2 tok/s. Observed live, two consecutive log lines:
#
#   Generation rate measured from the server's own telemetry: 10.2 tok/s
#     over 1 sample(s). The configured floor is 2.5 ...
#   Capping num_predict 1800 -> 900: at 2.5 tok/s this host cannot produce
#     more before the 600s timeout ...
#
# At 2.5 tok/s the 600s timeout affords 900 tokens and the cap fires; at the
# measured 10.2 it affords 6,120 and no cap applies. So every answer the
# reasoning tier produced was sized against a number four times too pessimistic.
#
# Redis is already a dependency of every process that talks to Ollama, so one
# float under one key makes the measurement survive a restart and be shared
# rather than re-learned three times. Best-effort throughout: a Redis that is
# down must not stop a generation, it only costs the memory.
_TOK_RATE_REDIS_KEY = "sentinel:ollama:observed_tok_per_sec"
_tok_rate_redis: Any = None

# Set by a caller admitted on a hosted route, which holds no local inference slot (SentinelAgent._execute_with_telemetry). Awaited before this client
# touches the local model, on any attempt or fallback; it raises when the slot cannot be had, so a hosted failure never starts a second local call
# beside the one already holding the slot. Unset for every other caller.
before_local_inference: ContextVar[Optional[Callable[[], Awaitable[None]]]] = ContextVar("before_local_inference", default=None)
# The model that gave the answer this task last received ("provider/model" for a hosted one); None when it came from the prompt cache.
last_answered_by: ContextVar[Optional[str]] = ContextVar("last_answered_by", default=None)
_tok_rate_loaded = False


# Every generation's tokens, by calling site and model, per UTC day (28 Oct
# 2026): what the platform's inference would cost if it moved to a hosted API.
# Hash fields "<site>|<model>|calls", "|in" (prompt tokens), "|out" (generated
# tokens), "|ms" (Ollama's total duration) and "|cached" (prompt tokens a hosted
# provider had cached, part of "|in"). Best-effort: metering never
# fails a call.
USAGE_KEY = "sentinel:llm_usage:{day}"
USAGE_TTL_SEC = 120 * 86400


def usage_fields(site: str, model: str, data: dict) -> Dict[str, int]:
    """The counters one response adds. Pure."""
    base = f"{site}|{model}"
    return {
        f"{base}|calls": 1,
        f"{base}|in": int(data.get("prompt_eval_count") or 0),
        f"{base}|out": int(data.get("eval_count") or 0),
        f"{base}|ms": int((data.get("total_duration") or 0) / 1e6),
        **({f"{base}|cached": int(data["cached_count"])} if data.get("cached_count") else {}),
    }


async def record_usage(site: str, model: str, data: dict) -> None:
    if _tok_rate_redis is None or not isinstance(data, dict):
        return
    try:
        raw = getattr(_tok_rate_redis, "raw", _tok_rate_redis)
        key = USAGE_KEY.format(day=datetime.now(timezone.utc).date().isoformat())
        async with raw.pipeline() as pipe:
            for f, v in usage_fields(site, model, data).items():
                if v:
                    pipe.hincrby(key, f, v)
            pipe.expire(key, USAGE_TTL_SEC)
            await pipe.execute()
    except Exception as _exc:
        swallowed("utils.ollama.record_usage", _exc, logger)


def bind_rate_store(redis_client: Any) -> None:
    """Hands this process the Redis client to persist the learned rate through."""
    global _tok_rate_redis
    _tok_rate_redis = redis_client


async def load_generation_rate() -> Optional[float]:
    """Restores a rate learned by this process or another one, if there is one."""
    global _OBSERVED_TOK_PER_SEC, _tok_rate_samples, _tok_rate_loaded
    if _tok_rate_redis is None:
        return None
    try:
        raw = getattr(_tok_rate_redis, "raw", _tok_rate_redis)
        stored = await raw.get(_TOK_RATE_REDIS_KEY)
        if stored is None:
            return None
        value = float(stored.decode() if isinstance(stored, bytes) else stored)
        if not (_TOK_RATE_FLOOR <= value <= _TOK_RATE_CEILING):
            return None
        _OBSERVED_TOK_PER_SEC = value
        # A restored rate is already earned. Starting the sample count at the
        # trust threshold is the whole point: otherwise the first three
        # generations after every restart are sized against the floor again,
        # which is the defect.
        _tok_rate_samples = max(_tok_rate_samples, _TOK_RATE_MIN_SAMPLES)
        _tok_rate_loaded = True
        logger.info(
            "Restored generation rate %.1f tok/s from Redis; answers are sized "
            "against it rather than the %.1f floor.", value, _TOK_RATE_FLOOR,
        )
        return value
    except Exception as exc:
        logger.debug("Could not restore generation rate: %s", exc)
        return None


async def persist_generation_rate() -> None:
    """Writes the current learned rate back, so the next process starts there."""
    if _tok_rate_redis is None or _OBSERVED_TOK_PER_SEC is None:
        return
    try:
        raw = getattr(_tok_rate_redis, "raw", _tok_rate_redis)
        # Given a TTL deliberately. A host that is replaced or reconfigured
        # should re-learn rather than inherit a number from a machine that no
        # longer exists; a week is long enough to survive any restart.
        await raw.set(_TOK_RATE_REDIS_KEY, f"{_OBSERVED_TOK_PER_SEC:.4f}", ex=604800)
    except Exception as exc:
        logger.debug("Could not persist generation rate: %s", exc)


def generation_rate() -> float:
    """Tokens per second to size a request against.

    The learned rate once there is enough of it, the configured floor before
    then -- so a cold start behaves exactly as this deployment always has.
    """
    if _OBSERVED_TOK_PER_SEC is not None and _tok_rate_samples >= _TOK_RATE_MIN_SAMPLES:
        return _OBSERVED_TOK_PER_SEC
    return OLLAMA_TOKENS_PER_SEC

# Characters per token, for budgeting the prompt against the context window.
# English averages ~4. Kept conservative because overshooting num_ctx truncates
# on the *server* side, where there is no warning at all.
CHARS_PER_TOKEN = int(os.getenv("OLLAMA_CHARS_PER_TOKEN", "4"))

# Headroom for the chat scaffolding and the correction suffix a retry appends.
PROMPT_BUDGET_MARGIN_TOKENS = int(os.getenv("OLLAMA_PROMPT_MARGIN_TOKENS", "256"))

# The largest context this deployment will ask a model to hold.
#
# The window was `3072 if is_small_model else 4096`, a literal repeated at three
# sites and chosen by substring-matching the model tag. `ollama show
# qwen2.5:1.5b` reports a context length of 32768 -- the platform was using 9%
# of it. The consequence was not a missed optimisation, it was the product:
# scenario prompts run 8,000 characters against a 4,064-character budget, and
# `_truncate_middle` keeps the head and the tail, so what was discarded was the
# compressed event table, the entity graph, the precedents and the headlines --
# the evidence, in a prompt whose head and tail are instructions and schema.
#
# Live, before this: "truncated 8,031 -> 4,064 (49% discarded)", then the model
# naming "entities the cluster does not contain", then "every hypothesis carries
# the same watch and deny signals, so no observation could tell them apart", and
# scenarios_generated=0 across 2,100 seconds and 21 clusters.
#
# Capped rather than taken whole, because a context costs KV cache per parallel
# slot -- roughly 28 KB/token on a 1.5B model, so 8,192 is ~230 MB a slot
# against measured headroom of 2.7 GiB at OLLAMA_NUM_PARALLEL=2. 8,192 gives a
# ~24,500-character prompt budget, three times the largest prompt this platform
# builds. Raise it when the host has the memory; the model's own window is the
# other bound.
OLLAMA_MAX_CTX = int(os.getenv("OLLAMA_MAX_CTX", "8192"))

# What each resolved model actually declares, learned from /api/show once and
# reused. A model's context window is a fact about the model; asking it is
# strictly better than inferring it from characters in its name -- "2b" is a
# substring of "qwen2.5:32b".
_MODEL_CTX_CACHE: Dict[str, int] = {}


def _heuristic_ctx(model: str) -> int:
    """The old guess, kept only as the answer before /api/show has replied."""
    resolved = str(model or "").lower()
    is_small = any(tag in resolved for tag in ["1b", "1.5b", "2b", "gemma", "tiny"])
    return 3072 if is_small else 4096


def context_window_for(model: str) -> int:
    """The context this deployment will use for `model`, in tokens."""
    declared = _MODEL_CTX_CACHE.get(str(model or "").lower())
    if declared:
        return max(1024, min(declared, OLLAMA_MAX_CTX))
    return max(1024, min(_heuristic_ctx(model), OLLAMA_MAX_CTX))

# Fraction of the timeout generation may consume. The remainder covers queueing
# behind another request, model load and prompt evaluation -- all of which are
# inside the client's timeout and none of which produce a token.
_GENERATION_BUDGET_SHARE = float(os.getenv("OLLAMA_GENERATION_BUDGET_SHARE", "0.6"))


def max_deliverable_tokens() -> int:
    """The most tokens this host can actually produce before the client gives up.

    A request for more than this cannot succeed. It is not slow, it is
    arithmetically impossible: generation is linear in tokens, so asking for
    1,800 at 2.5 tok/s is a 720-second answer against a 600-second timeout, and
    the only possible outcome is a timeout that produces nothing while holding
    the single inference slot for the full duration.

    That was not hypothetical. SCENARIO_TOKEN_BUDGET was raised to 1800 to stop
    scenarios being truncated mid-object, which fixed the truncation by
    guaranteeing the timeout instead -- every agent and reasoning call on this
    host failed at 600s having produced nothing at all.

    Capping here rather than at each caller because every caller would otherwise
    have to know the host's token rate, and none of them do.
    """
    total = OLLAMA_TIMEOUT.total or 600.0
    return max(128, int(total * _GENERATION_BUDGET_SHARE * generation_rate()))

# Circuit breaker config
# How long the server may accept requests without completing one before this
# is called a stall rather than a queue.
#
# Ollama wedged for four hours and every check said it was fine. The
# container healthcheck runs `ollama list`, which answers from the model
# registry and never touches generation; it reported healthy throughout. The
# circuit breaker did not fire either -- it counts client timeouts, and the
# agents were starved by the inference budget at the time, so almost nothing
# was being sent to time out. Twelve hours of logs, zero OLLAMA TIMEOUT lines,
# through four hours of a dead model server.
#
# The obvious fix -- generate something in the healthcheck -- is worse than
# the bug on this host. OLLAMA_NUM_PARALLEL=1, so a probe queues behind real
# work: `ollama run` with a two-word prompt took over 400s under ordinary
# load. A healthcheck built on that would fail while the server was merely
# busy and restart it mid-inference, in a loop.
#
# So the detector lives where the evidence already is. This client sees every
# request and every response; a stall is requests going out and nothing
# coming back, which needs no extra load to observe.
STALL_AFTER_SEC = float(os.getenv("OLLAMA_STALL_AFTER_SEC", "900"))

CIRCUIT_BREAKER_THRESHOLD = int(os.getenv("OLLAMA_CB_THRESHOLD", "3"))
CIRCUIT_BREAKER_COOLDOWN  = float(os.getenv("OLLAMA_CB_COOLDOWN", "15.0"))  # 15 seconds adaptive cooldown

# OLLAMA CONCURRENCY CAP (Option A: Static capacity partitioning across replicas)
# Rule: Client-side concurrency per process MUST satisfy:
#       OLLAMA_NUM_PARALLEL <= server_side_parallelism // known_replica_count
# Assumptions for current topology:
#   - Server-side Ollama max parallel runners (OLLAMA_SERVER_PARALLEL) = 4
#   - Active local agent process replicas running concurrently (AGENT_REPLICA_COUNT) = 4
#   - Process-local cap = floor(4 / 4) = 1 (prevents server-side queue congestion)
# Note: For dynamic scaling in cloud, replace with Redis distributed semaphore (Option B).
DEFAULT_PARALLEL_CAP = max(1, int(os.getenv("OLLAMA_SERVER_PARALLEL", "4")) // int(os.getenv("AGENT_REPLICA_COUNT", "1")))
OLLAMA_NUM_PARALLEL  = int(os.getenv("OLLAMA_NUM_PARALLEL", str(DEFAULT_PARALLEL_CAP)))


# The model to use when nothing names one.
#
# This was the string "llama3", written out separately at five call sites. Every
# deployed service sets AGENT_MODEL, so the default looked harmless -- but
# llama3:latest is installed, so any service that forgot the variable would
# silently resolve to it and run. Nothing would have reported the substitution.
#
# It also mis-sizes prompts: the budget is computed from the *requested* model,
# and llama3 advertises 11,760 characters against qwen2.5:1.5b's 7,664. A
# service defaulting here would build prompts half again too large and have
# their middles cut on arrival.
DEFAULT_MODEL = "qwen2.5:3b"

# Model Tier Preference Lists
#
# llama3:latest was the first choice of the heavy tier and the last of the
# lightweight one, which made it reachable as a fallback from anywhere. Both
# tiers now list installed Qwen and Gemma models only, largest first in the
# heavy tier and smallest first in the lightweight one.
# Unused, and kept accurate rather than deleted while anything still imports
# them by name. They named gemma:2b first for the lightweight tier, which is
# neither what runs nor what should be reached for: see OLLAMA_ALLOWED_MODELS
# above for why a second family is an eviction rather than a fallback.
MODEL_TIER_LIGHTWEIGHT = ["qwen2.5:3b", "qwen3:1.7b"]
MODEL_TIER_HEAVY       = ["qwen2.5:3b", "qwen3:1.7b"]

_GLOBAL_OLLAMA_SEMAPHORE: Optional[asyncio.Semaphore] = None
_GLOBAL_SEMAPHORE_LOOP: Optional[asyncio.AbstractEventLoop] = None


def _local_queue(model: str, allow_hosted: bool = False) -> Any:
    """What a call waits on before it runs. A model named provider/model has no local fallback, so it cannot load this host and
    does not queue behind local calls that take minutes. Nor does a call with a hosted route to try first: it queues in
    _call_ollama, once every hosted step has refused it. Every other call runs locally, and queues."""
    if hosted_llm.is_hosted(model) or (allow_hosted and hosted_llm.route_for(model, _usage_site())):
        return contextlib.nullcontext()
    return get_ollama_semaphore(model)


def get_ollama_semaphore(model_name: str = "default") -> asyncio.Semaphore:
    """Returns the process-global Ollama semaphore to enforce process-wide concurrency caps across all models and fallback chains."""
    global _GLOBAL_OLLAMA_SEMAPHORE, _GLOBAL_SEMAPHORE_LOOP
    try:
        current_loop = asyncio.get_running_loop()
    except RuntimeError:
        current_loop = None

    if _GLOBAL_OLLAMA_SEMAPHORE is None or (current_loop is not None and _GLOBAL_SEMAPHORE_LOOP != current_loop):
        _GLOBAL_OLLAMA_SEMAPHORE = asyncio.Semaphore(OLLAMA_NUM_PARALLEL)
        _GLOBAL_SEMAPHORE_LOOP = current_loop
    return _GLOBAL_OLLAMA_SEMAPHORE



class InferenceError(Exception):
    """Ollama HTTP or network failure after retries."""


class LocalModelOff(InferenceError):
    """No hosted model took the call and the local one is switched off (LOCAL_LLM=0). Asking again at once changes nothing."""


class InferenceTimeout(InferenceError):
    """Ollama gave no answer within OLLAMA_TIMEOUT. On this host that is a
    saturated queue, not a bad request: resending it adds to the overload."""


_PARAMS_RE = re.compile(r":(\d+(?:\.\d+)?)b\b", re.I)


def _param_billions(model: Optional[str]) -> Optional[float]:
    """The parameter count a tag declares ("qwen2.5:7b" -> 7.0), if any."""
    m = _PARAMS_RE.search(model or "")
    return float(m.group(1)) if m else None


def smaller_model(candidate: Optional[str], than: str) -> bool:
    """True when `candidate` is declared smaller than `than`. A timeout may only
    fall back to a model that answers faster; an unknown size does not qualify."""
    a, b = _param_billions(candidate), _param_billions(than)
    return a is not None and b is not None and a < b

class SchemaViolationError(Exception):
    """LLM output could not be coerced to the required Pydantic schema."""


def deliverable_prompt_chars(model: Optional[str] = None, num_predict: Optional[int] = None) -> int:
    """The most prompt this host will actually send, in characters.

    The same argument as max_deliverable_tokens(), on the input side. Callers
    assemble context without knowing the window, so they overshoot and let
    truncation decide what survives -- a live scenario prompt reached 49,115
    characters against a budget of 7,664, and the 84% that did not fit was
    chosen by position rather than by worth.

    Exported so a builder can size its sections to what can be sent. Nothing
    about the budget changes here; this is the same arithmetic the send path
    applies, reachable before the prompt is built rather than after.
    """
    resolved = str(model or OLLAMA_MODEL or "").lower()
    is_small_model = any(tag in resolved for tag in ["1b", "1.5b", "2b", "gemma", "tiny"])
    context_tokens = context_window_for(resolved)
    effective_predict = _bounded_num_predict(num_predict, is_small_model)
    reserved = effective_predict + PROMPT_BUDGET_MARGIN_TOKENS
    return max(1024, (context_tokens - reserved) * CHARS_PER_TOKEN)


def _calling_site() -> str:
    """Which prompt is being cut, as file:function.

    The warning named the model and nothing else, so every truncation in the log
    looked alike and none could be traced to the code that built the prompt. One
    call site turned out to be unbudgeted; finding it meant reading seventeen by
    hand.

    Walking the stack is only worth it on a path that is meant to be rare, so it
    runs inside the truncation branch and nowhere else. It never raises: a
    diagnostic that can break the call it is diagnosing is worse than no label.
    """
    try:
        import traceback
        # No slicing: this function lives in ollama.py, so the filename filter
        # below already skips its own frame. Slicing a fixed number off the end
        # guesses at the call depth and was wrong -- it dropped the caller too,
        # and every label came back "unknown".
        for frame in reversed(traceback.extract_stack()):
            name = frame.filename.replace("\\", "/")
            if "/shared/utils/ollama.py" in name:
                continue
            return f"{name.rsplit('/', 1)[-1]}:{frame.name}"
    except Exception as _exc:
        swallowed("utils.ollama._calling_site", _exc, logger)
    return "unknown"


def _usage_site() -> str:
    """Who spent the tokens, for the usage meter: the agent's name when an agent
    made the call (every agent calls through base.py's _execute_with_telemetry,
    so a file:function label named that one frame for all of them), otherwise
    the first file:function outside this module. Never raises."""
    try:
        import sys

        f = sys._getframe(1)
        while f is not None:
            fn = f.f_code.co_filename.replace("\\", "/")
            if "/shared/utils/ollama.py" not in fn:
                agent = getattr(f.f_locals.get("self"), "name", None)
                if isinstance(agent, str) and agent and "/services/agents/" in fn:
                    return agent
                if "/services/agents/base.py" not in fn:
                    return f"{fn.rsplit('/', 1)[-1]}:{f.f_code.co_name}"
            f = f.f_back
    except Exception as _exc:
        swallowed("utils.ollama._usage_site", _exc, logger)
    return "unknown"


def model_threads(raw: Optional[str]) -> Dict[str, int]:
    """OLLAMA_MODEL_THREADS ("qwen2.5:7b=4,qwen2.5:3b=2") as {model: threads}. Pure."""
    out: Dict[str, int] = {}
    for part in (raw or "").split(","):
        name, _, n = part.strip().rpartition("=")
        if name and n.isdigit() and int(n) > 0:
            out[name.strip()] = int(n)
    return out


def threads_for(model: str) -> Optional[int]:
    """This model's thread count when OLLAMA_MODEL_THREADS names it, else the
    server-wide OLLAMA_NUM_THREAD.

    With two models resident (judgments on qwen2.5:7b, extraction on the 3B),
    each runner sized to all six cores would put twelve busy-waiting threads on
    six -- the collapse docker-compose.yml records. Split, the two together
    never exceed the quota."""
    return model_threads(os.getenv("OLLAMA_MODEL_THREADS")).get(model) or _inference_threads()


def _truncate_middle(prompt: str, budget: int) -> str:
    """Keeps the head and the tail, drops what is between them.

    Cutting the tail was removing the instructions. Every prompt in this system
    is assembled with the task last -- the rules, the output schema, "produce
    exactly 3 hypotheses" -- and a live scenario prompt of 49,115 characters
    reached the model as 7,664: an 84% cut taken entirely from the end. The
    model was being handed evidence and no question.

    That is the likeliest explanation for instructions that appeared to be
    ignored. Scenario headlines carried a concrete identifier 10 times in 83
    while the prompt had asked for a named subject throughout -- it was asking
    into a region of the prompt that never arrived.

    The head is kept because it carries the subject; the tail because it carries
    the task. Bulk context in between is what the budget cannot afford, and it
    is also the part any single line of which is least likely to matter.
    """
    if budget <= 0 or len(prompt) <= budget:
        return prompt

    marker = chr(10) + '...[middle of prompt dropped to fit the context window]...' + chr(10)
    room = budget - len(marker)
    if room <= 0:
        # No budget for both ends. The task is what makes a reply possible at
        # all, so it is the half that survives.
        return prompt[-budget:]

    # The instructions are the smaller and the less compressible half, so they
    # take the larger share.
    tail_chars = min(len(prompt), int(room * 0.6))
    head_chars = room - tail_chars
    return prompt[:head_chars] + marker + prompt[-tail_chars:]


def _schema_default_tokens(schema: Optional[Union[str, dict]], floor: int, ceiling: int) -> int:
    """How many tokens this schema's answer plausibly needs.

    Only ever used to raise the default for a caller that named no budget, and
    clamped to [floor, ceiling] so it cannot shrink one either. 11 of the 15
    agent call sites pass no num_predict, and every one of them was sized at a
    flat 512 whether it asked for three scalars or a dozen nested objects.

    The estimate is deliberately generous and deliberately cheap: it reads the
    JSON schema already being sent as `format`, so it costs one walk of a dict
    the caller has built anyway. Getting it wrong in the low direction is
    recoverable -- the truncation retry doubles and tries again -- so the
    clamp's lower bound is the old constant and the risk is one-sided.
    """
    if not isinstance(schema, dict):
        return floor

    def cost(node: dict, defs: dict, depth: int) -> int:
        if depth > 4 or not isinstance(node, dict):
            return 20

        ref = node.get("$ref")
        if isinstance(ref, str):
            target = defs.get(ref.rsplit("/", 1)[-1])
            return cost(target, defs, depth + 1) if isinstance(target, dict) else 40

        node_type = node.get("type")
        if node_type == "object" or "properties" in node:
            props = node.get("properties")
            if not isinstance(props, dict):
                return 60
            # Two tokens of punctuation and quoting per key, plus the key itself.
            return sum(
                len(str(name)) // 3 + 4 + cost(spec, defs, depth + 1)
                for name, spec in props.items()
                if isinstance(spec, dict)
            )
        if node_type == "array":
            items = node.get("items")
            per_item = cost(items, defs, depth + 1) if isinstance(items, dict) else 25
            # Unbounded lists are where models spend tokens; assume a handful.
            return per_item * int(node.get("maxItems") or 5)
        if node.get("enum"):
            return 8
        if node_type == "string":
            return 45
        if node_type in ("number", "integer", "boolean"):
            return 6
        return 30

    try:
        defs = schema.get("$defs") or schema.get("definitions") or {}
        # A margin over the estimate: the model writes whitespace, repeats keys
        # it was told to, and occasionally reasons in a string field.
        estimate = int(cost(schema, defs if isinstance(defs, dict) else {}, 0) * 1.6)
    except Exception:
        return floor

    return max(floor, min(estimate, ceiling))


# Whether models that support a reasoning trace should emit one.
#
def answer_budget(schema: Optional[dict]) -> int:
    """The tokens a complete answer to this JSON schema can need, for a caller that names no budget. A hosted model needs it named: left out,
    it gets hosted_llm.DEFAULT_MAX_TOKENS whatever the schema."""
    return _schema_default_tokens(schema, 512, LARGE_MODEL_MAX_TOKENS)


# Off. See the note at the `think` payload key: a trace costs the same tokens as
# an answer and this host has no spare ones. Left configurable so a deployment
# with a GPU can turn it on without editing code.
_THINKING_ENABLED = os.getenv("OLLAMA_THINKING", "0").strip().lower() in ("1", "true", "yes")


def _bounded_num_predict(
    requested: Optional[int],
    is_small_model: bool,
    schema: Optional[Union[str, dict]] = None,
) -> int:
    """The caller's request, honoured up to both the model's cap and the host's.

    Two separate limits, and the tighter one wins. The model ceiling says how
    much this model may produce at all; max_deliverable_tokens() says how many
    tokens this machine can produce before the client stops waiting. Asking past
    the second is not ambition, it is a guaranteed timeout that also occupies
    the one inference slot while it fails.

    The ceiling is a property of the model and the host, not of the schema --
    this docstring used to claim it expressed "how many tokens the answer could
    reasonably need", which nothing computed. The schema now sizes the
    *default*, which is the case that was actually wrong: it decides what a
    caller gets when it names no budget of its own.
    """
    ceiling = SMALL_MODEL_MAX_TOKENS if is_small_model else LARGE_MODEL_MAX_TOKENS
    flat_default = SMALL_MODEL_DEFAULT_TOKENS if is_small_model else LARGE_MODEL_DEFAULT_TOKENS
    default = _schema_default_tokens(schema, flat_default, ceiling)
    wanted = min(requested or default, ceiling)

    deliverable = max_deliverable_tokens()
    if wanted > deliverable:
        logger.warning(
            "Capping num_predict %s -> %s: at %.1f tok/s this host cannot produce "
            "more before the %.0fs timeout, and the request would fail having "
            "generated nothing.",
            wanted, deliverable, generation_rate(), OLLAMA_TIMEOUT.total or 600.0,
        )
        return deliverable
    return wanted


class OllamaClient:
    """
    Async Ollama client with schema enforcement, context sizing optimizations,
    adaptive circuit breaker, resilient model fallback retry chains, and optional Redis prompt caching.
    """
    def __init__(
        self,
        session: aiohttp.ClientSession,
        model: str = OLLAMA_MODEL,
        redis_client: Optional[Any] = None,
        service_name: Optional[str] = None,
    ):
        self._session = session
        self.model = model
        self.redis_client = redis_client
        # SENTINEL_SERVICE is what the deployment actually sets and what the
        # metrics key is namespaced by; SERVICE_NAME was never set anywhere, so
        # every service labelled its calls "default" and the gateway summed
        # three services into one series -- discarding the per-service
        # attribution the moment it was finally being published.
        self.service_name = service_name or os.getenv("SENTINEL_SERVICE") or os.getenv("SERVICE_NAME", "default")
        # Circuit breaker state (per-model)
        self._consecutive_timeouts: Dict[str, int] = {}
        # Set by _call_ollama when Ollama reports it stopped at the token limit,
        # so infer() can tell a truncated answer from a malformed one.
        self.last_truncated: bool = False
        # The output budget the most recent call ran with, so a truncation
        # retry can double the number that actually failed.
        self.last_effective_predict: int = 0
        self._circuit_open_until: Dict[str, float] = {}
        self.failures = self._consecutive_timeouts
        # Stall detection. Started at None rather than "now" so a client that
        # has never completed anything is not credited with a fresh success.
        self._last_completion: Optional[float] = None
        self._requests_since_completion: int = 0
        self._stall_reported: bool = False

        # The learned generation rate follows the client, because every
        # construction site already has the Redis handle and none of them
        # should have to remember this. First client to be built in a process
        # restores the rate; the rest are no-ops.
        if redis_client is not None and _tok_rate_redis is None:
            bind_rate_store(redis_client)
            try:
                asyncio.get_running_loop().create_task(load_generation_rate())
            except RuntimeError as exc:
                # Constructed outside a loop. The restore is best-effort and
                # the floor is a correct, merely pessimistic, starting point.
                swallowed("shared.utils.ollama.load_generation_rate", exc, logger)

    def _note_request(self) -> None:
        """Called as a request goes out. Reports a stall the first time it sees one."""
        import time as _time

        self._requests_since_completion += 1
        if self._last_completion is None:
            self._last_completion = _time.monotonic()
            return
        silent_for = _time.monotonic() - self._last_completion
        # Two requests, not one: a single slow inference is a queue, not a stall.
        if (
            not self._stall_reported
            and self._requests_since_completion > 1
            and silent_for > STALL_AFTER_SEC
        ):
            self._stall_reported = True
            logger.error(
                "🛑 OLLAMA STALLED: %d request(s) issued and none completed in %.0fs. "
                "The server may answer /api/tags and `ollama list` while generation "
                "is wedged -- neither is evidence that it can produce a token.",
                self._requests_since_completion, silent_for,
            )

    def _note_completion(self) -> None:
        """Called when a response actually arrives."""
        import time as _time

        if self._stall_reported:
            logger.warning("Ollama answered again after a reported stall.")
        self._last_completion = _time.monotonic()
        self._requests_since_completion = 0
        self._stall_reported = False

    def is_circuit_open(self, model_name: str) -> bool:
        import time as _time
        consecutive = self._consecutive_timeouts.get(model_name, 0)
        open_until = self._circuit_open_until.get(model_name, 0.0)
        if consecutive >= CIRCUIT_BREAKER_THRESHOLD and _time.monotonic() < open_until:
            return True
        # Half-Open State: Cooldown expired, allow trial request
        if consecutive >= CIRCUIT_BREAKER_THRESHOLD and _time.monotonic() >= open_until:
            logger.info(f"⚡ Circuit breaker HALF-OPEN for model '{model_name}'. Allowing recovery trial.")
            return False
        return False

    async def learn_context_window(self, model: str) -> None:
        """Know the model's window before a prompt is sized for it with `deliverable_prompt_chars`. It was learnt only when the first
        request was sent, so the first prompt after a restart was sized by the guess made from the model's name (25 Dec 2026)."""
        await self._learn_context_window(await self._resolve_model(model))

    async def _learn_context_window(self, resolved_model: str) -> None:
        """Ask the model what its context window is, once, and remember.

        `/api/show` returns a `model_info` map whose context-length key is
        namespaced by architecture -- "qwen2.architecture" style -- so the key
        is found by suffix rather than assumed. A failure here is not an error:
        `context_window_for` falls back to the old heuristic, which is what the
        platform used for every request before this existed.
        """
        key = str(resolved_model or "").lower()
        if not key or key in _MODEL_CTX_CACHE:
            return
        try:
            req_cm = self._session.post(
                f"{OLLAMA_URL}/api/show", json={"model": resolved_model}, timeout=aiohttp.ClientTimeout(total=10.0)
            )
            if hasattr(req_cm, "__aenter__"):
                async with req_cm as resp:
                    if resp.status != 200:
                        return
                    data = await resp.json()
            else:
                resp = await req_cm
                data = await resp.json() if hasattr(resp, "json") else None
            if not isinstance(data, dict):
                return
            info = data.get("model_info")
            if not isinstance(info, dict):
                return
            for name, value in info.items():
                if str(name).endswith(".context_length"):
                    declared = int(value)
                    if declared > 0:
                        _MODEL_CTX_CACHE[key] = declared
                        logger.info(
                            "Context window for %s: %s declared, using %s "
                            "(OLLAMA_MAX_CTX=%s)",
                            resolved_model, declared,
                            context_window_for(key), OLLAMA_MAX_CTX,
                        )
                    return
        except Exception as exc:
            # Counted rather than only whispered. The fallback is safe -- the
            # old heuristic, which is what every request used before this
            # existed -- but a lookup that fails on every call means the whole
            # deployment is silently back on a 3,072-token window, and a DEBUG
            # line in a deployment that emits none would never say so.
            swallowed("utils.ollama._learn_context_window", exc, logger)

    async def _resolve_model(self, requested_model: str, exclude_models: Optional[set] = None) -> str:
        """Checks if the requested model exists in Ollama's tags; matches short/family names (e.g. qwen -> qwen2.5:7b) and avoids excluded/open circuit models."""
        exclude = set(exclude_models or [])
        try:
            async with self._session.get(f"{OLLAMA_URL}/api/tags", timeout=aiohttp.ClientTimeout(total=5.0)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    # Only what this deployment may load, the requested model included: a name set in .env (qwen2.5:7b) is
                    # served by the permitted one of its family instead of evicting the resident model.
                    models = _permitted([m["name"] for m in data.get("models", [])])

                    if requested_model in models:
                        return requested_model
                        
                    short_model = requested_model.split(":")[0].lower()
                    # 1. Match by exact base name (e.g. "llama3" matches "llama3:latest")
                    for m in models:
                        if m.split(":")[0].lower() == short_model:
                            return m
                            
                    # 2. Substring/family match (e.g. "qwen" matches "qwen2.5:latest" or "qwen2.5:7b")
                    for m in models:
                        base = m.split(":")[0].lower()
                        if short_model in base or base.startswith(short_model) or short_model.startswith(base):
                            return m

                    # 3. Fall back to an available non-excluded model if primary model tag is missing
                    available = [
                        m for m in _permitted(models)
                        if m not in exclude and not self.is_circuit_open(m)
                    ]
                    if available:
                        fallback = available[0]
                        logger.warning(
                            f"Model '{requested_model}' not found in Ollama. "
                            f"Automatically falling back to available model: '{fallback}'"
                        )
                        return fallback
        except Exception as e:
            logger.warning(f"Failed to query Ollama tags API: {e}. Defaulting to '{requested_model}'.")
            
        return requested_model

    async def _get_fallback_model(self, failed_model: str, exclude_models: Optional[set] = None) -> Optional[str]:
        """Finds an alternative model currently pulled in Ollama, avoiding failed/excluded models and open circuits."""
        if not local_model_on():
            return None
        exclude = set(exclude_models or [])
        exclude.add(failed_model)
        try:
            req_cm = self._session.get(f"{OLLAMA_URL}/api/tags", timeout=aiohttp.ClientTimeout(total=5.0))
            if hasattr(req_cm, "__aenter__"):
                async with req_cm as resp:
                    status = resp.status
                    data = await resp.json() if status == 200 else {}
            else:
                resp = await req_cm
                status = getattr(resp, "status", 200)
                data = await resp.json() if (status == 200 and callable(getattr(resp, "json", None))) else {}

            if status == 200 and isinstance(data, dict):
                models = [m["name"] for m in data.get("models", [])]
                
                def _base_name(name: str) -> str:
                    return name.split(":")[0].lower() if name else ""

                exclude_bases = {_base_name(m) for m in exclude if m}
                
                # Filter out models that failed, are excluded, or have open circuits
                alternatives = [
                    m for m in _permitted(models)
                    if m not in exclude and _base_name(m) not in exclude_bases and not self.is_circuit_open(m)
                ]
                if not alternatives:
                    # Fallback recovery: Retry previously visited models if their circuit is half-open / recovered!
                    recovered = [m for m in _permitted(models) if not self.is_circuit_open(m)]
                    if recovered:
                        logger.info(f"🔄 All fallbacks attempted. Retrying recovered previous model: '{recovered[0]}'")
                        return recovered[0]
                    return None
                    
                # Prioritize lightweight models (gemma first, then 2b, 1.5b, 3b, qwen, tiny)
                priority_patterns = ["gemma", "2b", "1.5b", "3b", "qwen", "tiny"]
                for pattern in priority_patterns:
                    for alt in alternatives:
                        if pattern in alt.lower():
                            return alt
                            
                return alternatives[0]
        except Exception as e:
            logger.warning(f"Failed to fetch fallback models: {e}")
        return None

    async def infer(
        self, 
        system_prompt: str,
        user_prompt: str,
        schema: Type[BaseModel],
        temperature: float = 0.1,
        max_retries: int = 3,
        model: Optional[str] = None,
        fallback_model: Optional[str] = None,
        num_predict: Optional[int] = None,
        visited_models: Optional[set] = None,
        deadline: Optional[float] = None,
        cache_ttl: Optional[int] = None,
        allow_hosted: bool = True,
        hosted_wait_sec: float = 0.0,
    ) -> BaseModel:
        """
        Run inference and validate output against a Pydantic schema.
        Supports dynamic offloading to smaller models on timeout/inference failures.

        `hosted_wait_sec` is how long, over all attempts, a hosted-only model may be waited for while this client's own per-minute
        bucket is full. For work that is lost when refused; everything else is refused at once, as before.
        """
        visited = set(visited_models or [])
        active_model = model or self.model
        visited.add(active_model)

        # One wall-clock budget for the whole chain.
        #
        # Each fallback hop was handed `max_retries` unchanged, so a three-model
        # chain at three retries could make nine attempts, each with its own
        # timeout, with nothing bounding the total. On a host where a single
        # inference runs into the hundreds of seconds that is not a fallback,
        # it is an outage held open by retries. Set at the outermost call and
        # passed down, so the budget is shared rather than renewed.
        if deadline is None:
            deadline = time.monotonic() + INFERENCE_CHAIN_DEADLINE_SEC
        if time.monotonic() >= deadline:
            raise InferenceError(
                f"Inference budget exhausted before '{active_model}' was tried "
                f"({INFERENCE_CHAIN_DEADLINE_SEC:.0f}s across the model chain)."
            )

        if self.is_circuit_open(active_model):
            target_fallback = fallback_model if (fallback_model and fallback_model not in visited) else None
            if not target_fallback:
                target_fallback = await self._get_fallback_model(active_model, exclude_models=visited)
            if target_fallback and target_fallback not in visited:
                logger.warning(f"Circuit breaker OPEN for '{active_model}'. Offloading to fallback model: '{target_fallback}'")
                return await self.infer(
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    schema=schema,
                    temperature=temperature,
                    max_retries=max_retries,
                    model=target_fallback,
                    fallback_model=None,
                    num_predict=num_predict,
                    visited_models=visited,
                    deadline=deadline,
                    cache_ttl=cache_ttl,
                    allow_hosted=allow_hosted,
                    hosted_wait_sec=hosted_wait_sec,
                )
            raise InferenceError(f"Circuit breaker OPEN for model '{active_model}'")

        # Check Redis prompt cache if available
        cache_key = None
        # cache_ttl=0 means "ask the model": neither read nor written. Independent samples share one key, so a read made them one answer.
        if self.redis_client is not None and cache_ttl != 0:
            try:
                # Everything that changes the answer is in the key.
                #
                # The key was model + system + user only, so a call asking for a
                # different schema, a different temperature or a larger
                # num_predict was served the earlier answer. Two of those are
                # silent: a deliberately hotter sample returned the cached cold
                # one, and a call that raised its token budget because the last
                # reply was truncated received that same truncated reply back.
                schema_name = getattr(schema, "__name__", str(schema))
                schema_fields = ",".join(sorted(getattr(schema, "model_fields", {}) or {}))
                h = hashlib.sha256(
                    "|".join([
                        active_model, system_prompt, user_prompt,
                        schema_name, schema_fields,
                        f"{float(temperature):.4f}",
                        str(num_predict),
                    ]).encode("utf-8")
                ).hexdigest()
                cache_key = f"sentinel:llm_cache:{h}"
                cached_data = await self.redis_client.raw.get(cache_key)
                if cached_data:
                    parsed = json.loads(cached_data)
                    last_answered_by.set(None)
                    return schema(**parsed)
            except Exception as ce:
                logger.debug(f"Redis cache lookup bypass: {ce}")
                pass

        semaphore = _local_queue(active_model, allow_hosted)

        schema_dict = schema.model_json_schema() if hasattr(schema, "model_json_schema") else schema.schema()
        schema_dict.pop("title", None)
        schema_json = json.dumps(schema_dict, separators=(',', ':'))
        schema_instruction = (
            f"\n\nJSON SCHEMA:\n{schema_json}\n"
            "Return ONLY a raw JSON object conforming to this schema."
        )
        # The schema is stated twice on the first attempt, and the two are not
        # equivalent. Above it is prose in the prompt, which this host's 1.5B
        # model reads and ignores: asked for a FinancialAdviceBrief it answered
        # {"symbol": "XRPUSDT", "rsi": 61, ...} -- a flat echo of the inputs,
        # failing on the only two fields that carry no default:
        #
        #     loc=('market_regime',)            type=missing  Field required
        #     loc=('general_hedging_strategy',) type=missing  Field required
        #
        # Passed to Ollama as `format` the same dict stops being a request and
        # becomes a decoding constraint. `format="json"` compels only *valid*
        # JSON, which the model was already producing; it says nothing about
        # shape, so three attempts cost three inferences and returned nothing.
        #
        # First attempt only. If Ollama cannot build a grammar for a schema it
        # answers with an error, and attempts two and three then behave exactly
        # as every attempt does today -- so this can improve on the current
        # behaviour and cannot fall below it.

        whole = switches.set_on(switches.MODEL_ANSWERS_WHOLE)
        was_cut = False                # the last answer hit its token limit: its shape was not the fault, so the retry keeps the grammar
        last_error: Optional[str] = None
        room_until = time.monotonic() + hosted_wait_sec
        for attempt in range(max_retries):
            correction = ""
            if attempt > 0:
                correction = (
                    f"\n\n⚠️ CORRECTION REQUIRED (Attempt {attempt + 1}):\n"
                    f"Your previous response failed validation: {str(last_error)[:1000]}\n"
                    "You MUST return ONLY a raw JSON object.\n"
                    "No markdown. No explanation. No ```json fences.\n"
                    "Your entire response must start with { and end with }" 
                )

            # The prose schema is redundant on the attempt that carries the
            # grammar, and it is expensive: 2,715 characters of a 7,664-char
            # window, 35% of everything this host can be told.
            #
            # The note above already establishes that this model reads the
            # prose and ignores it, and that the same dict passed as `format`
            # stops being a request and becomes a decoding constraint.
            # Sending both on attempt 0 spends a third of the window
            # restating what the decoder is already enforcing structurally.
            #
            # Retries keep it. They fall back to format="json", which compels
            # valid JSON but says nothing about shape, so there the prose is
            # the only statement of the schema the model gets.
            with_grammar = attempt == 0 or (whole and was_cut)
            attempt_schema = "" if (with_grammar and schema_dict) else schema_instruction
            full_prompt = f"{system_prompt}\n\n{user_prompt}{attempt_schema}{correction}"

            if hosted_wait_sec and allow_hosted and hosted_llm.is_hosted(active_model):
                sent = len(full_prompt) + (len(schema_instruction) if not attempt_schema else 0)
                await hosted_llm.wait_for_room(getattr(_tok_rate_redis, "raw", _tok_rate_redis), active_model,
                                               sent // hosted_llm.CHARS_PER_TOKEN + int(num_predict or hosted_llm.DEFAULT_MAX_TOKENS),
                                               max(0.0, room_until - time.monotonic()), _usage_site())

            try:
                sem_start = time.monotonic()
                async with semaphore:
                    sem_wait = time.monotonic() - sem_start
                    # Both the aggregate and the per-service series, the way
                    # ollama_calls just below already does it.
                    #
                    # Only the per-service name was written, so the platform's
                    # one Grafana dashboard -- which asks for
                    # sentinel_ollama_semaphore_wait_seconds,
                    # sentinel_ollama_latency_seconds and
                    # sentinel_ollama_timeouts -- was bound to three series
                    # Prometheus has never held. Confirmed against the live
                    # scrape: of the four panels, one resolved. A panel on an
                    # unwritten name draws a flat zero, and a flat zero is
                    # what a calm, working system looks like.
                    MetricsCollector.observe_latency("ollama_semaphore_wait", sem_wait)
                    MetricsCollector.observe_latency(f"ollama_semaphore_wait_seconds_{self.service_name}", sem_wait)

                    MetricsCollector.increment("ollama_calls_total")
                    MetricsCollector.increment(f"ollama_calls_{self.service_name}")
                    call_start = time.monotonic()
                    try:
                        raw_text = await self._call_ollama(
                            full_prompt, temperature, active_model,
                            format=(schema_dict if with_grammar else "json"),
                            num_predict=num_predict, exclude_models=visited, system=system_prompt,
                            allow_hosted=allow_hosted,
                        )
                        # Read here, with no await between the call returning and
                        # this line, so nothing else can run in between.
                        #
                        # last_truncated is state on the client, and the
                        # semaphore guarding it is per-model: agents and
                        # reasoning share one OllamaClient across several models,
                        # so two inferences genuinely run at once. Reading the
                        # attribute after the semaphore released let one call's
                        # truncation be attributed to another's response -- which
                        # doubles num_predict for a request that was merely
                        # malformed, and never sends it the correction prompt it
                        # actually needed.
                        truncated = self.last_truncated
                        failed_budget = self.last_effective_predict
                        _elapsed = time.monotonic() - call_start
                        MetricsCollector.observe_latency("ollama_latency", _elapsed)
                        MetricsCollector.observe_latency(f"ollama_latency_{self.service_name}", _elapsed)
                    except (InferenceError, asyncio.TimeoutError) as call_err:
                        MetricsCollector.increment("ollama_timeouts_total")
                        MetricsCollector.increment(f"ollama_timeouts_{self.service_name}")
                        raise call_err

                was_cut = truncated
                parsed = self._finished_part(raw_text) if whole and truncated else self._extract_json(raw_text)
                if whole and truncated and parsed is not None:
                    noted("utils.ollama.answer_cut", "a model answer hit its token limit; its unfinished end was dropped", logger,
                          variant=self.service_name)
                    try:
                        schema(**self._coerce_parsed_json(dict(parsed), schema))
                    except ValidationError:
                        parsed = None             # what is left does not stand alone: asked again below with more room
                if parsed is None:
                    if truncated:
                        # Not a formatting failure. Retrying the same request
                        # reproduces it exactly, so the budget is raised first.
                        last_error = (
                            f"Response truncated at the token limit before the JSON closed "
                            f"({len(raw_text)} chars). Schema needs a larger num_predict."
                        )
                        logger.warning("Ollama attempt %s (%s): %s", attempt + 1, active_model, last_error)
                        # Doubled from the budget that actually failed, which is
                        # not the same as the one the caller asked for. Most
                        # callers ask for nothing, and this read
                        # SMALL_MODEL_DEFAULT_TOKENS in that case -- 384 -- so a
                        # large model truncating at its 512 default retried at
                        # 768: one and a half times the budget it had just
                        # exhausted, from a constant for a different model class.
                        base = failed_budget or num_predict or LARGE_MODEL_DEFAULT_TOKENS
                        num_predict = min(int(base * 2), LARGE_MODEL_MAX_TOKENS)
                        if hosted_llm.is_hosted(active_model):
                            # Doubled past the provider's minute, the request could never be sent at all.
                            room = hosted_llm.answer_room(active_model, len(full_prompt) + len(schema_instruction) + CORRECTION_CHARS)
                            num_predict = num_predict if room is None else max(int(base), min(num_predict, room))
                    else:
                        last_error = f"No valid JSON found in: {raw_text[:300]}"
                        logger.warning(f"Ollama attempt {attempt+1} ({active_model}): no JSON — {last_error[:100]}")
                    continue

                if isinstance(parsed, dict):
                    parsed = self._coerce_parsed_json(parsed, schema)

                if cache_key and self.redis_client is not None and not (whole and truncated):
                    try:
                        # An hour is a long time in a market.
                        #
                        # Every response was cached for 3600s regardless of what
                        # it was about, so an assessment of live conditions could
                        # be served an hour after the conditions changed. The
                        # default is now short; callers reasoning over something
                        # slow-moving pass a longer cache_ttl explicitly, and
                        # cache_ttl=0 disables caching for a prompt whose answer
                        # must be current.
                        ttl = LLM_CACHE_TTL_SEC if cache_ttl is None else int(cache_ttl)
                        if ttl > 0:
                            await self.redis_client.raw.set(cache_key, json.dumps(parsed), ex=ttl)
                    except Exception as _exc:
                        swallowed("utils.ollama.infer", _exc, logger)

                return schema(**parsed)
                
            except (InferenceError, asyncio.TimeoutError) as inf_err:
                last_error = f"Inference error: {inf_err}"
                logger.warning(f"Ollama attempt {attempt+1} ({active_model}) failed/timed out: {inf_err}")

                # A timeout is overload, and overload is not retried (Google SRE,
                # "Handling Overload"). It may hop once to a smaller, faster model;
                # it is never resent to the same one. Before this, one 7B timeout
                # became a 3B call and then three more 600s attempts: up to forty
                # minutes of a saturated host for a single request, with every
                # call queued behind it timing out in turn.
                timed_out = isinstance(inf_err, (InferenceTimeout, asyncio.TimeoutError))
                # A hosted-only model has no fallback: its answers are graded
                # against the local model's, and a local stand-in would be
                # scored as the hosted one.
                if hosted_llm.is_hosted(active_model):
                    raise InferenceError(f"{inf_err} -- hosted-only model, no local fallback")
                target_fallback = fallback_model if (fallback_model and fallback_model not in visited) else None
                if not target_fallback:
                    target_fallback = await self._get_fallback_model(active_model, exclude_models=visited)
                if isinstance(inf_err, LocalModelOff) and (not target_fallback or target_fallback in visited):
                    raise
                if timed_out and not smaller_model(target_fallback, active_model):
                    raise InferenceTimeout(f"{inf_err} -- not retried: the host is saturated")

                if target_fallback and target_fallback not in visited:
                    logger.warning(f"Failed calling '{active_model}'. Offloading to fallback model: '{target_fallback}'")
                    try:
                        return await self.infer(
                            system_prompt=system_prompt,
                            user_prompt=user_prompt,
                            schema=schema,
                            temperature=temperature,
                            max_retries=max_retries,
                            model=target_fallback,
                            fallback_model=None,
                            num_predict=num_predict,
                            visited_models=visited,
                            deadline=deadline,        # one time budget for the whole chain; this hop started a new one
                            cache_ttl=cache_ttl,      # and cache_ttl=0 means "ask again" on every model
                            allow_hosted=allow_hosted,
                            hosted_wait_sec=hosted_wait_sec,
                        )
                    except InferenceError as fe:
                        raise fe
                else:
                    logger.info(f"No secondary fallback model pulled in local Ollama. Retrying on '{active_model}' (attempt {attempt+1}/{max_retries})...")
                
                # Exponential backoff before retrying
                await asyncio.sleep(2 ** attempt)

            except ValidationError as e:
                last_error = str(e)
                logger.warning(f"Ollama attempt {attempt+1} ({active_model}): invalid JSON — {last_error[:100]}")
                await asyncio.sleep(1.0)

        raise SchemaViolationError(
            f"Schema enforcement failed after {max_retries} attempts. Last: {last_error}"
        )
    
    async def infer_raw(
        self, 
        system_prompt: str,
        user_prompt: str,
        temperature: float = 0.2,
        max_retries: int = 3,
        model: Optional[str] = None,
        fallback_model: Optional[str] = None,
        num_predict: Optional[int] = None,
        visited_models: Optional[set] = None,
        allow_hosted: bool = True,
    ) -> str:
        """Raw inference without schema enforcement, supporting fallback offloading."""
        visited = set(visited_models or [])
        active_model = model or self.model
        visited.add(active_model)

        semaphore = _local_queue(active_model, allow_hosted)
        full_prompt = f"{system_prompt}\n\n{user_prompt}"
        
        # Circuit breaker check
        if self.is_circuit_open(active_model):
            consecutive = self._consecutive_timeouts.get(active_model, 0)
            logger.warning(f"Circuit breaker OPEN for model '{active_model}' ({consecutive} consecutive timeouts).")
            
            target_fallback = fallback_model if (fallback_model and fallback_model not in visited) else None
            if not target_fallback:
                target_fallback = await self._get_fallback_model(active_model, exclude_models=visited)

            if target_fallback and target_fallback not in visited:
                logger.warning(f"Rerouting to fallback model: '{target_fallback}'")
                return await self.infer_raw(
                    system_prompt=system_prompt,
                    user_prompt=user_prompt,
                    temperature=temperature,
                    max_retries=max_retries,
                    model=target_fallback,
                    fallback_model=None,
                    num_predict=num_predict,
                    visited_models=visited,
                    allow_hosted=allow_hosted,
                )
            raise InferenceError(
                f"Circuit breaker OPEN for model '{active_model}' — Ollama had {consecutive} "
                f"consecutive timeouts. Cooling down."
            )
        
        for attempt in range(max_retries):
            try:
                async with semaphore:
                    return await self._call_ollama(full_prompt, temperature, active_model, num_predict=num_predict,
                                                   exclude_models=visited, system=system_prompt,
                                                   allow_hosted=allow_hosted)
            except (InferenceError, asyncio.TimeoutError) as inf_err:
                logger.warning(f"Raw Ollama attempt {attempt+1} ({active_model}) failed/timed out: {inf_err}")

                # As in infer(): a timeout hops once to a smaller model or stops.
                timed_out = isinstance(inf_err, (InferenceTimeout, asyncio.TimeoutError))
                if hosted_llm.is_hosted(active_model):
                    raise InferenceError(f"{inf_err} -- hosted-only model, no local fallback")
                target_fallback = fallback_model if (fallback_model and fallback_model not in visited) else None
                if not target_fallback:
                    target_fallback = await self._get_fallback_model(active_model, exclude_models=visited)
                if isinstance(inf_err, LocalModelOff) and (not target_fallback or target_fallback in visited):
                    raise
                if timed_out and not smaller_model(target_fallback, active_model):
                    raise InferenceTimeout(f"{inf_err} -- not retried: the host is saturated")

                if target_fallback and target_fallback not in visited:
                    logger.warning(f"Failed calling '{active_model}'. Recursively falling back to: '{target_fallback}'")
                    return await self.infer_raw(
                        system_prompt=system_prompt,
                        user_prompt=user_prompt,
                        temperature=temperature,
                        max_retries=max_retries,
                        model=target_fallback,
                        fallback_model=None,
                        num_predict=num_predict,
                        visited_models=visited,
                        allow_hosted=allow_hosted,
                    )

                await asyncio.sleep(2 ** attempt)
                
        raise InferenceError(f"Raw inference failed after {max_retries} attempts.")
        
    async def _call_ollama(self, prompt: str, temperature: float, active_model: str, format: Optional[Union[str, dict]] = None, num_predict: Optional[int] = None, exclude_models: Optional[set] = None, system: Optional[str] = None, allow_hosted: bool = True) -> str:
        import time as _time

        # A hosted route first, when one is configured for this model
        # (shared/utils/hosted_llm.py). None means every hosted step was
        # unavailable, and the local model answers as before; a model named
        # "provider/model" is hosted-only and has no local fallback.
        site = _usage_site()      # who is asking; a local model sent to a hosted route was counted as "unknown"
        if allow_hosted and hosted_llm.route_for(active_model, site):
            # `prompt` is system + user for the local model; a hosted chat
            # model gets the system part in its own role.
            user = prompt[len(system):].lstrip("\n") if system and prompt.startswith(system) else prompt
            got = await hosted_llm.complete(self._session, getattr(_tok_rate_redis, "raw", _tok_rate_redis),
                                            active_model, user, temperature, format, num_predict,
                                            system=system if user is not prompt else None, site=site)
            if got is not None:
                text, step, usage = got
                # Read by infer's retry, which raises the budget after a cut-off
                # answer instead of repeating it.
                await record_usage(site, step, usage)
                # Set after the last await, so no other call on this client can change them before the caller reads them.
                self.last_truncated = usage.get("done_reason") == "length"
                self.last_effective_predict = int(num_predict or hosted_llm.DEFAULT_MAX_TOKENS)
                last_answered_by.set(step)
                return text
            if not hosted_llm.is_hosted(active_model):
                async with get_ollama_semaphore(active_model):
                    return await self._call_ollama(prompt, temperature, active_model, format=format, num_predict=num_predict,
                                                   exclude_models=exclude_models, system=system, allow_hosted=False)
        if hosted_llm.is_hosted(active_model):
            raise InferenceError(f"Hosted model '{active_model}' unavailable (no key, quota, disabled, or error)")

        if not local_model_on():
            raise LocalModelOff(f"No hosted model took the call for '{active_model}' and the local model is off")

        gate = before_local_inference.get()
        if gate is not None:
            await gate()

        try:
            resolved_model = await self._resolve_model(active_model, exclude_models=exclude_models)
        except TypeError:
            resolved_model = await self._resolve_model(active_model)
        last_answered_by.set(resolved_model)

        # Prompt budget, derived from the context window rather than guessed.
        #
        # This was a flat 3,500 characters for small models -- about 875 tokens
        # against the 3,072-token window the same request asks for below. It
        # discarded 72% of the space the model had been given, and the cut was
        # silent: the marker goes into the prompt, not the log, so nothing
        # anywhere reported that it had happened.
        #
        # Traced on a live scenario call the effect was total. The full prompt
        # was 12,115 characters -- 4,049 of system prompt, 5,349 of signal data,
        # 2,715 of JSON schema -- and the model received the first 3,500, which
        # is 86% of the system prompt and *nothing else*. Every scenario was
        # generated from the instructions alone, without the events it was
        # reasoning about, the prompt ending mid-word inside a template slot.
        #
        # num_ctx covers prompt AND completion, so the budget is the window less
        # what generation may produce, less a margin for chat scaffolding and
        # the correction suffix a retry appends.
        model_lower = resolved_model.lower()
        is_small_model = any(tag in model_lower for tag in ["1b", "1.5b", "2b", "gemma", "tiny"])
        # What the model declares it can hold, capped by what this host will
        # spend on KV cache -- not a literal chosen from characters in its name.
        await self._learn_context_window(resolved_model)
        context_tokens = context_window_for(model_lower)
        # The *effective* output budget, not the requested one. num_predict is
        # capped below by _bounded_num_predict -- a scenario asks for 1800 and
        # this host can only deliver 900 -- so reserving the request rather than
        # the cap set aside twice the tokens generation could ever use and
        # halved the prompt. Measured: 4,064 chars of budget where 7,664 was
        # available, on a 12,546-char prompt.
        effective_predict = _bounded_num_predict(num_predict, is_small_model, schema=format)
        reserved = effective_predict + PROMPT_BUDGET_MARGIN_TOKENS
        max_prompt_chars = max(1024, (context_tokens - reserved) * CHARS_PER_TOKEN)

        # What this attempt was actually allowed to produce.
        #
        # The retry doubles the budget after a truncation, and it had nothing to
        # double: the caller's `num_predict` is None at 11 of 15 agent call
        # sites, so the escalation fell back to a constant belonging to a
        # different model class. Recorded here, beside last_truncated and under
        # the same lock discipline, because this is the only frame that knows
        # the number the request actually ran with.
        self.last_effective_predict = effective_predict

        clean_prompt = prompt
        if len(clean_prompt) > max_prompt_chars:
            discarded = len(clean_prompt) - max_prompt_chars
            # Said out loud. A silent cut is indistinguishable from a model that
            # ignored its instructions, and this one was removing the entire
            # input while every log line reported success.
            logger.warning(
                "Prompt truncated for %s at %s: %s chars -> %s (%s discarded, %.0f%%). "
                "Head and tail are preserved; the middle is dropped.",
                resolved_model, _calling_site(), len(clean_prompt), max_prompt_chars,
                discarded, 100.0 * discarded / len(clean_prompt),
            )
            clean_prompt = _truncate_middle(clean_prompt, max_prompt_chars)

        payload = {
            "model": resolved_model,
            "prompt": clean_prompt,
            "stream": False,
            # Residency is a deployment decision, not a per-request one. This
            # was hardcoded to -1, which silently overrode the server's
            # OLLAMA_KEEP_ALIVE and pinned every model forever regardless of
            # what the container was configured with. Deferring to the server
            # makes the declared config the operative one.
            "keep_alive": OLLAMA_KEEP_ALIVE,
            "options": {
                "temperature": temperature,
                # The caller's request is honoured up to a ceiling, rather than
                # silently halved.
                #
                # This read min(num_predict or 384, 512) for small models. The
                # scenario generator explicitly asks for 1024 because its schema
                # is a dozen fields with three nested hypotheses; it received
                # 512, the response was cut off mid-object, and _extract_json
                # needs a closing brace, so every scenario failed to parse. The
                # log then reported "No valid JSON found", which points at the
                # model's formatting rather than at the token budget that caused
                # it. Zero scenarios have ever been persisted.
                #
                # A slower complete answer beats a fast unusable one: nine
                # minutes spent producing unparseable text is nine minutes lost.
                # Also capped by what the timeout can actually deliver, so a
                # caller cannot ask for an answer this host has no way to finish.
                "num_predict": effective_predict,
                # The same number the prompt budget was computed from. These
                # were two separate literals sixty lines apart, which is how a
                # budget and the window it is a budget for come to disagree.
                "num_ctx": context_tokens,
                "stop": ["</json>", "Human:", "User:", "Assistant:"]
            }
        }
        _threads = threads_for(active_model)
        if _threads is not None:
            payload["options"]["num_thread"] = _threads

        # Thinking off, for models that have it.
        #
        # Qwen3 emits a <think> trace before its answer and does so by default.
        # On a GPU that is a good trade; here it is ruinous. This host generates
        # at ~2.5 tok/s under load, so a 400-token reasoning trace nobody reads
        # is 160 seconds of the platform's scarcest resource, spent before the
        # answer starts -- and the answer is then cut short by the same
        # num_predict budget the trace has just consumed.
        #
        # Sent unconditionally: Ollama ignores `think` for models that do not
        # support it, so one line covers the whole fleet rather than a table of
        # which models reason and which do not.
        payload["think"] = _THINKING_ENABLED

        if format:
            payload["format"] = format
            
        self._note_request()
        try:
            req_cm = self._session.post(
                f"{OLLAMA_URL}/api/generate",
                json=payload,
                timeout=OLLAMA_TIMEOUT,
            )
            if hasattr(req_cm, "__aenter__"):
                async with req_cm as resp:
                    if resp.status != 200:
                        body = await resp.text()
                        raise InferenceError(f"Ollama HTTP {resp.status}: {body[:300]}")
                    data = await resp.json()
            else:
                resp = await req_cm
                if isinstance(resp, str):
                    try:
                        data = json.loads(resp)
                    except Exception:
                        data = {"response": resp}
                elif hasattr(resp, "status") and isinstance(resp.status, int) and resp.status != 200:
                    body = await resp.text() if hasattr(resp, "text") else str(resp)
                    raise InferenceError(f"Ollama HTTP {resp.status}: {body[:300]}")
                elif hasattr(resp, "json"):
                    import inspect
                    if inspect.iscoroutinefunction(resp.json) or asyncio.iscoroutinefunction(resp.json):
                        data = await resp.json()
                    else:
                        res = resp.json()
                        if inspect.iscoroutine(res) or hasattr(res, "__await__"):
                            data = await res
                        elif isinstance(res, (dict, list, str)):
                            data = res
                        elif hasattr(res, "return_value") and isinstance(getattr(res, "return_value"), (dict, list, str)):
                            ret = res.return_value
                            if isinstance(ret, str):
                                try:
                                    data = json.loads(ret)
                                except Exception:
                                    data = {"response": ret}
                            else:
                                data = ret
                        else:
                            data = {"response": str(res)}
                else:
                    data = {"response": str(resp)}

            self._consecutive_timeouts[active_model] = 0
            self._note_completion()
            if not isinstance(data, dict):
                # Cleared before returning. This path left the flag at whatever
                # the previous call set it to, so a stale True made the caller
                # treat an ordinary formatting failure as a token-budget one.
                self.last_truncated = False
                return str(data)

            # Ollama says why it stopped. "length" means the answer was cut off
            # at num_predict, which for a JSON schema means an object with no
            # closing brace -- unparseable by construction. Recording it here
            # lets the caller report a token-budget problem instead of blaming
            # the model's formatting, which is what "No valid JSON found" did
            # for every scenario this service ever attempted.
            if data.get("done_reason") == "length":
                logger.warning(
                    "Ollama truncated '%s' at the token limit (%s tokens produced). "
                    "The response is incomplete; raise num_predict for this schema.",
                    active_model, data.get("eval_count"),
                )
                self.last_truncated = True
            else:
                self.last_truncated = False

            # Learn the server's real generation rate from what it just did.
            #
            # eval_count and eval_duration are on every response and describe
            # only the generation: not the queue, not the prompt evaluation.
            # That is the number a token budget should be sized against, and the
            # platform had been sizing against a wall-clock figure instead.
            observe_generation_rate(data)
            await record_usage(_usage_site(), active_model, data)

            return data.get("response", "")
            
        except asyncio.TimeoutError:
            self._consecutive_timeouts[active_model] = self._consecutive_timeouts.get(active_model, 0) + 1
            consec = self._consecutive_timeouts[active_model]
            
            # Extract first 150 chars of prompt for diagnostic preview
            prompt_preview = clean_prompt.replace("\n", " ")[:20]
            logger.error(
                f"⏱ OLLAMA TIMEOUT ({OLLAMA_TIMEOUT.total}s) | Model: '{active_model}' (resolved: '{resolved_model}') | "
                f"Prompt Length: {len(clean_prompt)} chars | Consecutive Timeouts: {consec} | "
                f"Prompt Snippet: '{prompt_preview}...'"
            )
            
            if consec >= CIRCUIT_BREAKER_THRESHOLD:
                self._circuit_open_until[active_model] = _time.monotonic() + CIRCUIT_BREAKER_COOLDOWN
                logger.warning(
                    f"🚨 CIRCUIT BREAKER OPENED for '{active_model}' after {consec} "
                    f"consecutive timeouts. Cooling down for {CIRCUIT_BREAKER_COOLDOWN}s."
                )
            raise InferenceTimeout(f"Ollama timed out after {OLLAMA_TIMEOUT.total}s for model '{active_model}' (prompt_len={len(clean_prompt)})")
        except aiohttp.ClientError as e:
            raise InferenceError(f"Ollama connection error: {e}")

    @staticmethod
    def _extract_json(text: str) -> Optional[Dict]:
        text = text.strip()
        try:
            direct = json.loads(text)
            # A model that wraps its object in an array still meant the object.
            # Returning the list violated this function's own contract and blew
            # up at schema(**parsed) one frame later.
            if isinstance(direct, list) and len(direct) == 1 and isinstance(direct[0], dict):
                return direct[0]
            if isinstance(direct, dict):
                return direct
        except json.JSONDecodeError as _exc:
            swallowed("utils.ollama._extract_json", _exc, logger)

        stripped = re.sub(r"```(?:json)?", "", text).strip().rstrip("`").strip()
        try:
            return json.loads(stripped)
        except json.JSONDecodeError as _exc:
            swallowed("utils.ollama._extract_json", _exc, logger)

        match = re.search(r"\{.*\}", text, re.DOTALL)
        if match:
            try:
                return json.loads(match.group(0))
            except json.JSONDecodeError as _exc:
                swallowed("utils.ollama._extract_json", _exc, logger)

        # Only a *top-level* array, anchored at the start of the response.
        #
        # Unanchored, this matched the nested "hypotheses" array of a truncated
        # scenario and returned its first element as the whole object -- so a
        # cut-off scenario came back as a lone hypothesis with none of the
        # required top-level fields.
        stripped_text = text.strip()
        if stripped_text.startswith("["):
            match = re.search(r"\[.*\]", stripped_text, re.DOTALL)
            if match:
                try:
                    result = json.loads(match.group(0))
                    if isinstance(result, list) and len(result) == 1 and isinstance(result[0], dict):
                        return result[0]
                except json.JSONDecodeError as _exc:
                    swallowed("utils.ollama._extract_json", _exc, logger)

        return OllamaClient._repair_truncated_json(text)

    @staticmethod
    def _repair_truncated_json(text: str) -> Optional[Dict]:
        """Closes a JSON object the model ran out of tokens to finish.

        Small models pad: a scenario schema that needs ~2,000 characters came
        back at 7,596 and still had not closed, so raising the budget only buys
        more padding. A truncated object is not a corrupt one -- the prefix is
        valid, and everything up to the cut is exactly what the model meant.

        The incomplete trailing element is discarded and the open structures are
        closed. Nothing is invented: no value is supplied that the model did not
        produce, so a scenario recovered this way has fewer hypotheses, never
        fabricated ones. If required fields are missing the schema rejects it,
        which is the correct outcome.
        """
        start = text.find("{")
        if start < 0:
            return None
        body = text[start:]

        # Walk the text tracking structure, ignoring braces inside strings.
        stack, in_string, escaped, last_safe = [], False, False, None
        for i, ch in enumerate(body):
            if escaped:
                escaped = False
                continue
            if ch == "\\":
                escaped = True
                continue
            if ch == '"':
                in_string = not in_string
                continue
            if in_string:
                continue
            if ch in "{[":
                stack.append(ch)
            elif ch in "}]":
                if stack:
                    stack.pop()
            elif ch == "," and len(stack) <= 2:
                # A comma at shallow depth ends a complete element, so this is a
                # point the text can be truncated back to without losing a
                # half-written one.
                last_safe = i

        if not stack:
            return None                      # not truncated; earlier passes failed for another reason

        for candidate in (len(body), last_safe):
            if candidate is None:
                continue
            prefix = body[:candidate].rstrip().rstrip(",")
            # Close whatever is still open, innermost first.
            depth, in_str, esc = [], False, False
            for ch in prefix:
                if esc:
                    esc = False
                    continue
                if ch == "\\":
                    esc = True
                    continue
                if ch == '"':
                    in_str = not in_str
                    continue
                if in_str:
                    continue
                if ch in "{[":
                    depth.append(ch)
                elif ch in "}]" and depth:
                    depth.pop()
            repaired = prefix + ('"' if in_str else "")
            repaired += "".join("}" if ch == "{" else "]" for ch in reversed(depth))
            try:
                parsed = json.loads(repaired)
                if isinstance(parsed, dict):
                    dropped = OllamaClient._drop_partial_tail(parsed)
                    logger.info(
                        "Recovered a truncated JSON object (%s of %s chars kept%s).",
                        len(prefix), len(body),
                        f", {dropped} incomplete element(s) dropped" if dropped else "",
                    )
                    return parsed
            except json.JSONDecodeError:
                continue

        return None

    @staticmethod
    def _finished_part(text: str) -> Optional[Dict]:
        """What an answer cut at its token limit had finished: everything up to its last complete element, closed.

        _repair_truncated_json keeps a value cut in the middle ("confidence": 8 of 85, a ticker short of a letter), because the closed text
        parses. A value is finished only when something follows it, a comma or its container's end."""
        start = text.find("{")
        if start < 0:
            return None
        body = text[start:]
        stack: List[str] = []
        in_string = escaped = False
        end, open_at_end = 0, []       # where the last complete element ends, and what is still open there
        for i, ch in enumerate(body):
            if escaped:
                escaped = False
            elif in_string:
                escaped, in_string = ch == "\\", ch != '"'
            elif ch == '"':
                in_string = True
            elif ch in "{[":
                stack.append(ch)
            elif ch in "}]" and stack:
                stack.pop()
                end, open_at_end = i + 1, list(stack)
                if not stack:
                    break              # the object closed; the limit fell on what came after it
            elif ch == ",":
                end, open_at_end = i, list(stack)
        if not end:
            return None
        try:
            parsed = json.loads(body[:end] + "".join("}" if ch == "{" else "]" for ch in reversed(open_at_end)))
        except json.JSONDecodeError:
            return None
        if not isinstance(parsed, dict):
            return None
        if open_at_end:
            OllamaClient._drop_partial_tail(parsed)
        return parsed

    @staticmethod
    def _drop_partial_tail(obj: Dict) -> int:
        """Removes a trailing list element that was cut off mid-write.

        Closing the structure recovers a final element that has only the fields
        the model managed to emit -- {"label": "h2"} where its siblings carry
        seven keys. That is not invented data, but it is incomplete, and a
        required-field schema rejects the whole object because of it, which
        turns a partial success back into a total loss.

        Elements of a schema-driven array share a shape, so a last element with
        strictly fewer keys than its predecessor was truncated and is dropped.
        """
        dropped = 0
        for value in obj.values():
            if not isinstance(value, list) or len(value) < 2:
                continue
            last, previous = value[-1], value[-2]
            if isinstance(last, dict) and isinstance(previous, dict):
                if set(last) < set(previous):
                    value.pop()
                    dropped += 1
        return dropped

    @staticmethod
    def _coerce_parsed_json(parsed: Any, schema: Type[BaseModel]) -> Any:
        if not isinstance(parsed, dict):
            return parsed

        model_fields = getattr(schema, "model_fields", None)
        if not model_fields and hasattr(schema, "__fields__"):
            model_fields = schema.__fields__
        if not model_fields:
            return parsed

        coerced = dict(parsed)
        for field_name, field_info in model_fields.items():
            if field_name not in coerced or coerced[field_name] is None:
                continue

            val = coerced[field_name]
            annotation = getattr(field_info, "annotation", None) or getattr(field_info, "type_", None)
            if annotation is None:
                continue
            annotation_str = str(annotation)

            # 1. List fields receiving str or dict
            if "List[" in annotation_str or "list[" in annotation_str or annotation is list:
                if isinstance(val, str):
                    if "," in val:
                        coerced[field_name] = [x.strip() for x in val.split(",") if x.strip()]
                    elif val.strip():
                        coerced[field_name] = [val.strip()]
                    else:
                        coerced[field_name] = []
                elif isinstance(val, dict):
                    coerced[field_name] = [val]

            # 2. String fields receiving list or dict
            elif annotation is str or "str" in annotation_str:
                if isinstance(val, list):
                    coerced[field_name] = " ".join(str(x) for x in val)
                elif isinstance(val, dict):
                    coerced[field_name] = json.dumps(val)

            # 3. Numeric fields receiving str or float
            elif annotation is int or "int" in annotation_str:
                if isinstance(val, (str, float)):
                    try:
                        coerced[field_name] = int(float(val))
                    except (ValueError, TypeError) as _exc:
                        swallowed("utils.ollama._coerce_parsed_json", _exc, logger)

        return coerced