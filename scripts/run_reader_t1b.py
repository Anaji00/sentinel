"""One day's batch of the model Reader's T1(b) calls (reports/Agent retool plan - 27 Nov.md, note 7; owner approved 28 Nov 2026).

At most DAILY_CAP calls a UTC day, one hosted model, only when it has room under the reserve other agents leave, no retry, never the local model. Writes
nothing but its own Redis keys (what has been sent) and the shared hosted quota counters. One "RES {json}" line per call; the facts go nowhere else.
Run through scripts/reader_t1b_daily.py. Directly: docker cp reports/agent_tests/t1b_filings.jsonl sentinel-agents-heavy:/tmp/ ;
docker exec -i -w /app sentinel-agents-heavy python -u - < scripts/run_reader_t1b.py
"""
import asyncio
import json
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/app")
from shared.db import get_redis  # noqa: E402
from shared.utils import hosted_llm  # noqa: E402
from shared.utils import reader as rd  # noqa: E402
from shared.utils import reader_run as run  # noqa: E402
from shared.utils.quiet_failures import dropped  # noqa: E402

FILINGS = "/tmp/t1b_filings.jsonl"
ATTEMPTED_KEY = "sentinel:reader_t1b:attempted"
SENT_KEY = "sentinel:reader_t1b:sent:{day}"
KEEP_SEC = 60 * 86400
GAP_SEC = 10.0                 # under the model's 10 a minute with the reserve left free
MAX_WAIT_SEC = 1800


async def main() -> None:
    with open(FILINGS, encoding="utf-8") as fh:
        filings = [json.loads(line) for line in fh if line.strip()]
    redis = await get_redis()
    raw = getattr(redis, "raw", redis)
    schema = rd.ReaderAnswer.model_json_schema()
    sent_now = in_a_row = waited = 0
    stop = "all filings attempted"
    for filing in filings:
        acc = filing["accession"]
        if await raw.sismember(ATTEMPTED_KEY, acc):
            continue
        prompt = rd.user_prompt(filing.get("company") or filing.get("ticker") or "unknown", filing["body"])
        tokens = hosted_llm.estimate_tokens(rd.SYSTEM + prompt + json.dumps(schema), run.MAX_TOKENS)
        started = time.monotonic()
        while not await hosted_llm.has_capacity(raw, run.MODEL, tokens=tokens, reserve=run.RESERVE):
            if time.monotonic() - started > MAX_WAIT_SEC:
                break
            await asyncio.sleep(20)
        else:
            day_key = SENT_KEY.format(day=datetime.now(timezone.utc).strftime("%Y%m%d"))
            if int(await raw.get(day_key) or 0) >= run.DAILY_CAP:
                stop = "daily cap reached"
                break
            # Counted and marked before sending, so a crash or restart can neither pass the cap nor send a filing twice.
            await raw.incr(day_key)
            await raw.expire(day_key, 3 * 86400)
            await raw.sadd(ATTEMPTED_KEY, acc)
            await raw.expire(ATTEMPTED_KEY, KEEP_SEC)
            got = await hosted_llm.complete(None, raw, run.MODEL, prompt, run.TEMPERATURE, schema, run.MAX_TOKENS, system=rd.SYSTEM,
                                            site="reader_t1b")
            sent_now += 1
            if got is None:
                record = run.no_answer(acc, "timeout, refusal or empty reply")
                dropped("scripts.reader_t1b.no_answer", f"no answer for {acc}")
                in_a_row += 1
            else:
                text, step, usage = got
                record = run.read_answer(filing, text, usage.get("done_reason") == "length")
                record.update(model=step, prompt_tokens=usage.get("prompt_eval_count"), answer_tokens=usage.get("eval_count"))
                if record["status"] == run.INVALID:
                    dropped("scripts.reader_t1b.invalid_answer", record["why"])
                in_a_row = 0
            record["at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            print("RES " + json.dumps(record), flush=True)
            if in_a_row >= run.STOP_AFTER_NO_ANSWER:
                stop = f"{in_a_row} unanswered calls in a row"
                break
            await asyncio.sleep(GAP_SEC)
            continue
        stop = "no spare capacity"
        waited = 1
        break
    attempted = int(await raw.scard(ATTEMPTED_KEY) or 0)
    print(f"END sent={sent_now} attempted={attempted} of={len(filings)} waited_out={waited} why={stop}", flush=True)


asyncio.run(main())
