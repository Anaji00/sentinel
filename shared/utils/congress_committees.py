"""Which full committees a member of Congress sits on, from the public congress-legislators data set (unitedstates.github.io).

Replaces a hand-kept list matched on a fragment of the surname, which gave Mark Green's committees to Al Green and Rick Scott's to every Scott.
A member is matched on surname, first name, state and chamber. When that does not leave exactly one person, no committee is claimed.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple

BASE_URL = "https://unitedstates.github.io/congress-legislators/"
FILES = ("legislators-current.json", "committees-current.json", "committee-membership-current.json")

_NOT_NAMES = frozenset({"rep", "sen", "hon", "representative", "senator", "mr", "mrs", "ms", "dr", "jr", "sr", "ii", "iii", "iv", "md", "facs"})


@dataclass(frozen=True)
class Member:
    surname: Tuple[str, ...]
    given: FrozenSet[str]
    state: str
    chamber: str
    committees: Tuple[str, ...]


def _words(name: Any) -> List[str]:
    plain = unicodedata.normalize("NFKD", str(name or "")).encode("ascii", "ignore").decode().lower().replace("'", "").replace(".", " ")
    return [w for w in re.findall(r"[a-z]+", plain) if w not in _NOT_NAMES]


def build_roster(legislators: Iterable[Mapping[str, Any]], committees: Iterable[Mapping[str, Any]],
                 membership: Mapping[str, Sequence[Mapping[str, Any]]]) -> List[Member]:
    """Current members with the full committees they sit on (subcommittees have longer codes and are left out)."""
    names = {c["thomas_id"]: str(c["name"]) for c in committees if c.get("thomas_id") and c.get("name")}
    seats: Dict[str, List[str]] = {}
    for code, people in membership.items():
        if code in names:
            for person in people:
                if person.get("bioguide"):
                    seats.setdefault(person["bioguide"], []).append(names[code])
    out: List[Member] = []
    for leg in legislators:
        name, term = leg.get("name") or {}, (leg.get("terms") or [{}])[-1]
        surname = tuple(_words(name.get("last")))
        if not surname or not term.get("state"):
            continue
        given = set(_words(" ".join(str(name.get(k) or "") for k in ("first", "nickname", "middle", "official_full")))) - set(surname)
        out.append(Member(surname, frozenset(given), str(term["state"]).upper(), "Senate" if term.get("type") == "sen" else "House",
                          tuple(seats.get((leg.get("id") or {}).get("bioguide"), ()))))
    return out


def committees_of(roster: Sequence[Member], member: str, state: Optional[str], chamber: str) -> Tuple[str, ...]:
    """The committees of the one current member this name fits, or nothing."""
    words = _words(member)
    fits = []
    for m in roster:
        n = len(m.surname)
        if m.chamber != chamber or (state and m.state != state.upper()) or tuple(words[-n:]) != m.surname:
            continue
        given = [w for w in words[:-n] if len(w) > 1] or words[:-n]
        # Short forms both ways: Dan for Daniel, Rob for Robert, and an initial when that is all there is.
        if any(w == g or g.startswith(w) or (len(g) > 2 and w.startswith(g)) for w in given for g in m.given):
            fits.append(m)
    return fits[0].committees if len(fits) == 1 else ()


__all__ = ["BASE_URL", "FILES", "Member", "build_roster", "committees_of"]
