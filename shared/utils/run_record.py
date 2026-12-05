"""What a service's last run looked like and how it ended, plus the sizes of its in-process containers. Pure apart from reading cgroup files.

Added 4 Dec 2026: correlation restarted with no error written. A process killed from outside (an out-of-memory kill) cannot log its own death,
so it writes a memory sample as it goes, and the next start reports a run that never recorded an end."""
from __future__ import annotations

from collections import deque
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

from pydantic import BaseModel

CGROUP = "/sys/fs/cgroup"
NESTED_LIMIT = 50_000          # values summed inside one dict of containers; keeps a sample cheap on the event loop
OWN_PACKAGES = ("services.", "shared.")
_CONTAINERS = (dict, list, set, deque)


class MemorySample(BaseModel):
    current: Optional[int] = None
    peak: Optional[int] = None
    limit: Optional[int] = None
    limit_hits: Optional[int] = None
    oom_kills: Optional[int] = None


class RunRecord(BaseModel):
    started: str
    sampled: str
    memory: MemorySample = MemorySample()
    ended: Optional[str] = None          # how it ended; None while running, and for good if it was killed from outside


def read_memory(base: str = CGROUP) -> MemorySample:
    """The container's cgroup v2 memory figures. A figure that cannot be read stays None, never zero."""
    def number(name: str) -> Optional[int]:
        try:
            return int((Path(base) / name).read_text().strip())
        except (OSError, ValueError):
            return None

    events: Dict[str, int] = {}
    try:
        for line in (Path(base) / "memory.events").read_text().splitlines():
            key, _, value = line.partition(" ")
            events[key] = int(value)
    except (OSError, ValueError):
        events = {}
    return MemorySample(current=number("memory.current"), peak=number("memory.peak"), limit=number("memory.max"),
                        limit_hits=events.get("max"), oom_kills=events.get("oom_kill"))


def _gib(value: Optional[int]) -> str:
    return "unknown" if value is None else f"{value / 2**30:.2f} GiB"


def describe_previous(previous: RunRecord) -> str:
    """One line on how the run before this one ended."""
    m = previous.memory
    sample = (f"last sample {previous.sampled}: memory {_gib(m.current)} of {_gib(m.limit)}, peak {_gib(m.peak)}, "
              f"limit hits {'unknown' if m.limit_hits is None else m.limit_hits}, OOM kills {'unknown' if m.oom_kills is None else m.oom_kills}")
    how = previous.ended or "stopped without saying why (killed from outside: out of memory, SIGKILL, or the host or engine stopped)"
    return f"run started {previous.started} {how}; {sample}"


def container_sizes(roots: Mapping[str, Any], top: int = 15) -> Dict[str, int]:
    """The largest containers held by the given objects: their own attributes, and those of attributes built from this repo's classes (one level).
    A dict of containers also reports the total held inside it, as "name (inside)"."""
    found: Dict[str, int] = {}
    seen: set = set()

    def measure(name: str, value: Any) -> None:
        found[name] = len(value)
        if isinstance(value, dict):
            inner = [len(v) for _, v in zip(range(NESTED_LIMIT), value.values()) if isinstance(v, _CONTAINERS)]
            if inner:
                found[f"{name} (inside)"] = sum(inner)

    def walk(name: str, obj: Any, depth: int) -> None:
        if isinstance(obj, _CONTAINERS):
            measure(name, obj)
            return
        attrs = getattr(obj, "__dict__", None)
        if attrs is None or id(obj) in seen:
            return
        seen.add(id(obj))
        for key, value in list(attrs.items()):
            if key.startswith("__"):
                continue
            if isinstance(value, _CONTAINERS):
                measure(f"{name}.{key}", value)
            elif depth > 0 and type(value).__module__.startswith(OWN_PACKAGES):
                walk(f"{name}.{key}", value, depth - 1)

    for name, obj in roots.items():
        walk(name, obj, 1)
    return dict(sorted(found.items(), key=lambda kv: (-kv[1], kv[0]))[:top])
