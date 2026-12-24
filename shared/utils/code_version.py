"""Which code and which rule text a recorded count came from. Reads the source files once.

The containers hold no git history, so the version is a hash of the files that decide whether a rule matches. The same value means the same
code; a different one may be only a comment."""
from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping, Optional, Tuple

ROOT = Path(__file__).resolve().parents[2]
MATCHING_FILES = ("services/correlation/main.py", "services/correlation/event_store.py", "services/correlation/placebo_job.py")


@lru_cache(maxsize=1)
def matching_code() -> str:
    digest = hashlib.sha256()
    for name in MATCHING_FILES:
        digest.update((ROOT / name).read_bytes().replace(b"\r\n", b"\n"))
    return digest.hexdigest()[:8]


def rule_text(rule: Mapping[str, Any]) -> str:
    """The parts of a rule that decide a match, as a hash."""
    text = json.dumps({k: rule.get(k) for k in ("trigger_event_type", "conditions", "correlations", "named_subjects")}, sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:8]


def of_rule(rule: Mapping[str, Any]) -> str:
    """`code-rule`: the matching code, then the parts of the rule that decide a match."""
    return f"{matching_code()}-{rule_text(rule)}"


def of_file(path: str) -> str:
    """For an alert that no stored rule raised: the file that built it. Call it at import (`CODE = of_file(__file__)`), so the version is that
    of the running code and not of files pulled since."""
    return hashlib.sha256(Path(path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()[:8]


def split(stamp: str) -> Tuple[str, Optional[str]]:
    """(code, rule text) of a stamp; no rule text on an alert that no stored rule raised."""
    code, _, text = stamp.partition("-")
    return code, text or None


__all__ = ["MATCHING_FILES", "matching_code", "of_file", "of_rule", "rule_text", "split"]
