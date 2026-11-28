"""R11 (27 Nov 2026): four long-interval loops retry a failed pass soon instead of waiting 6 to 24 hours."""
import pathlib
import re

import pytest

from shared.utils.retry_sleep import CAP, RETRY_SEC, next_delay

ROOT = pathlib.Path(__file__).resolve().parents[1] / "services"
LOOPS = {
    "collector-filings/insider_history.py": "PASS_SEC",
    "collector-filings/ownership.py": "REFRESH_SEC",
    "collector-filings/contracts.py": "POLL_SEC",
    "collector-tradfi/sec_holdings.py": "POLL_SEC",
}


@pytest.mark.parametrize("path,interval", sorted(LOOPS.items()))
def test_the_loop_counts_failures_resets_on_success_and_sleeps_by_next_delay(path, interval):
    src = (ROOT / path).read_text(encoding="utf-8")
    loop = src[src.index("    failures = 0\n    while True:"):]
    loop = loop[: loop.index(f"await asyncio.sleep(next_delay(failures, {interval}))")]
    assert "failures += 1" in loop and re.search(r"^\s+failures = 0$", loop.split("while True:", 1)[1], re.M)
    assert f"await asyncio.sleep({interval})" not in src
    assert "from shared.utils.retry_sleep import next_delay" in src


def test_next_delay_behaviour_the_loops_rely_on():
    day = 86400.0
    assert next_delay(0, day) == day and next_delay(1, day) == RETRY_SEC and next_delay(CAP + 1, day) == day
