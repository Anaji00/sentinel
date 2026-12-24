"""Which code and which rule text a recorded count came from. Reads the source files once.

The containers hold no git history, so the version is a hash of the files that decide whether a rule matches. The same value means the same
code; a different one may be only a comment."""
from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parents[2]
MATCHING_FILES = ("services/correlation/main.py", "services/correlation/event_store.py", "services/correlation/placebo_job.py")


@lru_cache(maxsize=1)
def matching_code() -> str:
    digest = hashlib.sha256()
    for name in MATCHING_FILES:
        digest.update((ROOT / name).read_bytes().replace(b"\r\n", b"\n"))
    return digest.hexdigest()[:8]


def of_rule(rule: Mapping[str, Any]) -> str:
    """`code-rule`: the matching code, then the parts of the rule that decide a match."""
    text = json.dumps({k: rule.get(k) for k in ("trigger_event_type", "conditions", "correlations", "named_subjects")}, sort_keys=True, default=str)
    return f"{matching_code()}-{hashlib.sha256(text.encode()).hexdigest()[:8]}"


__all__ = ["MATCHING_FILES", "matching_code", "of_rule"]
