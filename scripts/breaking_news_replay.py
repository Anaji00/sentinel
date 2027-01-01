"""Counts breaking-news alerts on exported headlines, with the code that runs live. Reads a file, writes to the screen, touches no database.

    PYTHONPATH=. python scripts/breaking_news_replay.py breaking_export.txt [--list] [--early]

The file holds one stored headline a line, as JSON: id, source, at, seen, who, who_type, h, story, named, tags. The live service takes its list of
large companies from traded value; here LARGE stands in for it, so counts of company stories are approximate.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from shared.utils import breaking_news as bn

# Companies named in the week's headlines that trade about $200 million a day or more, picked by hand.
LARGE = frozenset("""NVDA GOOGL GOOG COIN AMZN MU META MSFT TSLA AAPL TSM IONQ LMT JD MRNA GS ORCL BA TGT DIS HD WFC SBUX UNH CVX BAC NFLX INTC JPM LLY SNDK AAL GE
AMD PLTR AVGO COST UBER RTX CRM CRWD XOM ACN DELL WMT MRVL JNJ KO UNP IBM NOC NKE C ABT LOW NOW GD ANET ABNB ABBV WDC NIO CRWV APP MSTR GM TTWO
CAT REGN RKLB RDDT ALAB PANW DAL MCD MRK PG KLAC DDOG UPS AZN AXP DE AMGN ADBE SMCI QCOM NEM SNAP TXN DVA AMAT GRAB FCX COP CSCO SHOP ASML BABA STLA
LRCX CDNS BKNG VRTX HON HPE FDX MA V NEE SNOW CMG INTU PYPL SQ BX BLK T VZ PEP F LULU HOOD MS SPGI""".split()) - {"SPGI"}


def parse(a: Dict[str, Any]) -> bn.Headline:
    story = a.get("story") or {}
    return bn.Headline(id=a["id"], title=a["h"], source=a["source"], at=datetime.fromisoformat(a["at"]).timestamp(),
                       seen=datetime.fromisoformat(a["seen"]).timestamp(), subject=a.get("who", ""), subject_type=a.get("who_type", ""),
                       named=tuple(a.get("named", ())), tags=frozenset(a.get("tags", ())),
                       facts=tuple((f["what"], f.get("status", "happened")) for f in story.get("facts", ())), known=(story.get("memory") or {}).get("kind", ""))


def load(path: str) -> List[bn.Headline]:
    out: List[bn.Headline] = []
    with open(path, encoding="utf-8") as lines:
        for line in lines:
            if line.startswith('{"k": "news"'):
                a = json.loads(line)
                if a.get("type") == "headline" and a.get("h") and a.get("source") and a.get("seen"):
                    out.append(parse(a))
    return sorted(out, key=lambda h: h.seen)


def _at(t: Optional[float]) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%m-%d %H:%M") if t else "never"


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("path")
    args.add_argument("--early", action="store_true")
    args.add_argument("--list", action="store_true")
    a = args.parse_args()
    room = bn.Newsroom(early=a.early)
    room.listed = LARGE
    shown: List[bn.Story] = []
    was_early: Dict[str, bool] = {}
    for h in load(a.path):
        change = room.read(h)
        if change and change[0] == bn.NEW:
            shown.append(change[1])
            was_early[change[1].id] = change[1].early

    def days(stories: List[bn.Story], when: str) -> Dict[str, int]:
        return dict(sorted(Counter(_at(getattr(s, when))[:5] for s in stories).items()))

    def middle(values: List[float]) -> str:
        return f"{sorted(values)[len(values) // 2] / 60:.0f} min" if values else "-"

    confirmed = [s for s in shown if s.confirmed_at]
    print("confirmed", len(confirmed), days(confirmed, "confirmed_at"), "median after the first report", middle([s.confirmed_at - s.first.at for s in confirmed]))
    first = [s for s in shown if was_early[s.id]]
    if a.early:
        rose = [s for s in first if s.confirmed_at]
        print("early", len(first), days(first, "at"), "median after the first report", middle([s.at - s.first.at for s in first]))
        print("of them confirmed later", len(rose), "median after the early line", middle([s.confirmed_at - s.at for s in rose]))
    if a.list:
        for s in shown:
            print(_at(s.at), f"+{(s.at - s.first.at) / 60:.0f}m", "EARLY" if was_early[s.id] else "", f"confirmed {_at(s.confirmed_at)}", len(s.outlets),
                  ",".join(s.companies), "|", s.title[:110], f"| {len(s.turns)} turns" if s.turns else "")


if __name__ == "__main__":
    main()
