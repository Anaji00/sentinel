"""Host runner for the model Reader's T1(b) calls: one batch a UTC day until every filing has been attempted, then the score. Safe to stop and start again:
what has been sent, and today's count, are held in Redis. A batch starts just after 00:00 UTC (outside US market hours) except the first, run at once.

Run from the repository root: python scripts/reader_t1b_daily.py
"""
import json
import pathlib
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from shared.utils import reader_run as run  # noqa: E402

OUT = ROOT / "reports" / "agent_tests"
FILINGS = OUT / "t1b_filings.jsonl"
LOG = OUT / "t1b_model_run.log"
SCORE = OUT / "t1b_model_reader.json"
CONTAINER = "sentinel-agents-heavy"
MAX_DAYS = 12


def batch() -> str:
    """Runs one batch, appending its output to the log. Returns the END line, or "" when the batch did not finish."""
    subprocess.run(["docker", "cp", str(FILINGS), f"{CONTAINER}:/tmp/t1b_filings.jsonl"], check=True, capture_output=True)
    end = ""
    with open(ROOT / "scripts" / "run_reader_t1b.py", "rb") as script, open(LOG, "a", encoding="utf-8", newline="\n") as log:
        proc = subprocess.Popen(["docker", "exec", "-i", "-w", "/app", CONTAINER, "python", "-u", "-"], stdin=script, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")
        for line in proc.stdout:
            log.write(line)
            log.flush()
            if line.startswith("END "):
                end = line.strip()
        proc.wait()
    return end


def score(attempted: int) -> dict:
    filings = [json.loads(x) for x in FILINGS.read_text(encoding="utf-8").splitlines() if x.strip()]
    records = {}
    for line in LOG.read_text(encoding="utf-8").splitlines():
        if line.startswith("RES "):
            r = json.loads(line[4:])
            records[r["accession"]] = r
    result = run.score_run(filings, records, attempted=attempted)
    SCORE.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")
    return result


def main() -> None:
    for _ in range(MAX_DAYS):
        try:
            end = batch()
        except (subprocess.CalledProcessError, OSError) as exc:
            end = ""
            print(f"batch failed: {type(exc).__name__}", flush=True)
        print(end or "batch ended without an END line (see the log)", flush=True)
        fields = dict(p.split("=", 1) for p in end.split()[1:4]) if end else {}
        if fields and int(fields["attempted"]) >= int(fields["of"]):
            print(json.dumps(score(int(fields["attempted"])), indent=2), flush=True)
            return
        if "unanswered calls in a row" in end:
            print("stopped: unanswered calls in a row need a look before any more are sent", flush=True)
            raise SystemExit(1)
        now = datetime.now(timezone.utc)
        resume = (now + timedelta(days=1)).replace(hour=0, minute=10, second=0, microsecond=0)
        print(f"next batch at {resume.isoformat(timespec='minutes')}", flush=True)
        while datetime.now(timezone.utc) < resume:      # wall clock, checked often: a laptop that slept wakes into the right day
            time.sleep(60)
    raise SystemExit(f"not finished after {MAX_DAYS} batches")


if __name__ == "__main__":
    main()
