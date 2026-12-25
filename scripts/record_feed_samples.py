"""Record a short real answer from each keyless feed, for the parser tests. Prints JSON; writes nothing and stores nothing.

    docker exec -w /app sentinel-collector-filings python scripts/record_feed_samples.py > tests\\recorded\\live.json

Several faults came from test data written by hand to match the parser. tests/test_recorded_feeds.py reads every file in tests/recorded with the parser
the collector uses. One request a feed, cut to a few rows; an address never carries a key. `--only name,name` records some of them. Progress and
refusals go to the error stream.
"""
from __future__ import annotations

import argparse
import asyncio
import io
import json
import os
import re
import sys
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils import altdata_publishers, altdata_series, altdata_wiki, aviation_registry, edgar_gap, public_consumer_corp
from shared.utils import public_cyber_health_infra, public_liquidity_credit, public_physical_dev, public_subsidies_trade, public_wave7
from shared.utils import congress_committees, house_ptr, public_accountability, retail_attention, venue_funding
from shared.utils.bar_holes import recent_sessions
from shared.utils.sec_rate import sec_slot

ROWS = 6
TEXT_LIMIT = 1_500
AGENT = "Mozilla/5.0 (compatible; feed-sample/1.0)"


def rows(body: Any) -> Any:
    """Every list cut to its first rows and every text to a readable length, at any depth."""
    if isinstance(body, list):
        return [rows(v) for v in body[:ROWS]]
    if isinstance(body, dict):
        return {k: rows(v) for k, v in body.items()}
    return body[:TEXT_LIMIT] if isinstance(body, str) else body


def lines(n: int = 12) -> Callable[[str], str]:
    return lambda text: "\n".join(text.splitlines()[:n]) + "\n"


def entries(text: str) -> str:
    """The first items of an Atom or RSS feed, the feed left well-formed."""
    seen = 0

    def keep(m: "re.Match[str]") -> str:
        nonlocal seen
        seen += 1
        return m.group(0) if seen <= ROWS else ""
    return re.sub(r"<(entry|item)\b.*?</\1>", keep, text, flags=re.S)


def both_perpetuals(body: Dict[str, Any]) -> Dict[str, Any]:
    wanted = set(venue_funding.KRAKEN_CONTRACTS.values())
    return {**body, "tickers": [t for t in body.get("tickers") or [] if t.get("symbol") in wanted]}


def rosters(body: Dict[str, Any]) -> Dict[str, Any]:
    """A few members with every full committee they sit on."""
    people, committees, seats = (body[name] for name in congress_committees.FILES)
    people = [{"id": {"bioguide": p["id"]["bioguide"]}, "name": p["name"], "terms": [{k: p["terms"][-1].get(k) for k in ("type", "state")}]}
              for p in people[:4 * ROWS]]
    kept = {p["id"]["bioguide"] for p in people}
    return dict(zip(congress_committees.FILES, (
        people, [{k: c.get(k) for k in ("type", "name", "thomas_id")} for c in committees],
        {code: here for code, who in seats.items() if (here := [w for w in who if w.get("bioguide") in kept])})))


class Feed(NamedTuple):
    name: str
    url: str
    parse: Callable[[Any], Any]         # the collector's own parser; its answer must not be empty
    text: bool = False
    trim: Callable[[Any], Any] = rows
    files: Sequence[str] = ()           # a feed in several files, read from `url` + each name
    collect: Optional[Callable[[str], Any]] = None      # a feed that takes more than one step


_RAW = "https://raw.githubusercontent.com/"


def feeds(now: datetime) -> List[Feed]:
    today = now.date()
    week_ago = today - timedelta(days=7)
    filing_day = recent_sessions(now, 1)[0]
    fdic = "CERT,NAME,STALP,REPDTE,ASSET,DEP,DEPUNA,LNRECONS,LNREMULT,LNRENRES,EQ"
    plc, pchi, ppd = public_liquidity_credit, public_cyber_health_infra, public_physical_dev
    return [
        Feed("indeed_postings", _RAW + "hiring-lab/job_postings_tracker/master/US/aggregate_job_postings_US.csv", altdata_series.parse_indeed, True, lines()),
        Feed("plane_alert", _RAW + "sdr-enthusiasts/plane-alert-db/main/plane-alert-mil.csv",
             lambda t: aviation_registry.parse_plane_alert_csv(t, "military"), True, lines()),
        Feed("congress_rosters", congress_committees.BASE_URL, lambda b: [m for m in congress_committees.build_roster(
            *(b[name] for name in congress_committees.FILES)) if m.committees], False, rosters, congress_committees.FILES),
        Feed("house_trade_reports", f"https://disclosures-clerk.house.gov/public_disc/financial-pdfs/{(today - timedelta(days=30)).year}FD.zip",
             lambda b: [t for text in b.values() for t in house_ptr.parse_trades(text)], False, dict, (), house_reports),
        Feed("fdic_financials", "https://banks.data.fdic.gov/api/financials?" + urllib.parse.urlencode(
            {"filters": "CERT:628 OR CERT:57512", "fields": fdic, "sort_by": "REPDTE", "sort_order": "DESC", "limit": "6"}), plc.parse_fdic_financials),
        Feed("fdic_failures", "https://banks.data.fdic.gov/api/failures?sort_by=FAILDATE&sort_order=DESC&limit=5", plc.parse_fdic_failures),
        Feed("okx_funding", "https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP",
             lambda b: venue_funding.okx_quote(b["data"][0], {"markPx": "1"})),
        Feed("kraken_tickers", "https://futures.kraken.com/derivatives/api/v3/tickers", venue_funding.kraken_quotes, False, both_perpetuals),
        Feed("nyfed_reverse_repo", f"https://markets.newyorkfed.org/api/rp/reverserepo/propositions/search.json?startDate={week_ago}",
             plc.parse_nyfed_repo_ops),
        Feed("nyfed_effr", "https://markets.newyorkfed.org/api/rates/unsecured/effr/last/5.json", altdata_publishers.parse_effr),
        Feed("treasury_cash", "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/operating_cash_balance?"
             + urllib.parse.urlencode({"filter": f"record_date:gte:{week_ago}", "page[size]": "6", "sort": "-record_date"}), plc.parse_treasury_dts_cash),
        Feed("nrc_reactors", "https://www.nrc.gov/reading-rm/doc-collections/event-status/reactor-status/PowerReactorStatusForLast365Days.txt",
             plc.parse_nrc_reactor_status, True, lines(110)),
        Feed("cisa_kev", "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json", pchi.parse_cisa_kev),
        Feed("noaa_kp", "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json", pchi.parse_noaa_kp_index),
        Feed("cms_medicare_drugs", "https://data.cms.gov/data-api/v1/dataset/7e0b4365-fd63-4a29-8f5e-e0ac9f66a81b/data?size=6&offset=0",
             public_subsidies_trade.parse_cms_medicare_drugs),
        Feed("openfda_recalls", "https://api.fda.gov/drug/enforcement.json?limit=5", lambda b: public_consumer_corp.parse_openfda_recalls(b, category="drug")),
        Feed("nhtsa_recalls", "https://api.nhtsa.gov/recalls/recallsByVehicle?make=tesla&model=model%203&modelYear=2023",
             public_consumer_corp.parse_nhtsa_recalls),
        Feed("defillama_fees", "https://api.llama.fi/overview/fees", lambda b: ppd.parse_defillama_fees(b, obs_date=today)),
        Feed("defillama_stablecoins", "https://stablecoins.llama.fi/stablecoins", lambda b: ppd.parse_defillama_stablecoins(b, obs_date=today)),
        Feed("tsa_passengers", "https://www.tsa.gov/travel/passenger-volumes", public_wave7.parse_tsa_passenger_html, True, lambda t: t[:120_000]),
        Feed("doj_antitrust", "https://www.justice.gov/feeds/justice-news.xml", public_wave7.parse_doj_antitrust_rss, True, entries),
        Feed("apewisdom", "https://apewisdom.io/api/v1.0/filter/all-stocks/page/1", retail_attention.parse_apewisdom),
        Feed("wiki_pageviews", "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/Nvidia/daily/"
             f"{week_ago:%Y%m%d}00/{today - timedelta(days=2):%Y%m%d}00", altdata_wiki.parse_views),
        Feed("sec_form_index", edgar_gap.daily_index_url(filing_day), edgar_gap.parse_form_index, True, index_sample),
    ]


def index_sample(text: str) -> str:
    """The index's heading and its first 8-Ks; the file is sorted by form."""
    all_lines = text.splitlines()
    head = next((i for i, line in enumerate(all_lines) if line.startswith("---")), 0) + 1
    return "\n".join(all_lines[:head] + [line for line in all_lines[head:] if line.startswith("8-K ")][:ROWS]) + "\n"


def house_reports(url: str) -> Dict[str, str]:
    """The text of the newest House trade reports, by address: the yearly index first, then each PDF. A scanned one has no text."""
    year = int(re.search(r"(\d{4})FD\.zip$", url).group(1))
    with zipfile.ZipFile(io.BytesIO(read_bytes(url))) as archive:
        index = archive.read(next(n for n in archive.namelist() if n.lower().endswith(".xml"))).decode("utf-8-sig", errors="replace")
    newest = sorted(public_accountability.parse_house_fd_xml(index, year=year), key=lambda r: r["filed_date"], reverse=True)[:ROWS]
    return {r["source_url"]: house_ptr.pdf_text(read_bytes(r["source_url"])) for r in newest}


def read(url: str) -> str:
    return read_bytes(url).decode("utf-8", errors="replace")


def read_bytes(url: str) -> bytes:
    sec = "sec.gov" in url
    if sec:
        asyncio.run(sec_slot())
    agent = os.getenv("SEC_USER_AGENT", "") if sec else AGENT
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": agent}), timeout=60) as resp:
        return resp.read()


def fetch(feed: Feed) -> Dict[str, Any]:
    if feed.collect:
        body: Any = feed.collect(feed.url)
    elif feed.files:
        body = {name: json.loads(read(feed.url + name)) for name in feed.files}
    else:
        body = read(feed.url) if feed.text else json.loads(read(feed.url))
    return {"feed": feed.name, "url": feed.url, "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "body": feed.trim(body)}


def main() -> None:
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--only", default="", help="names, separated by commas")
    only = {n for n in args.parse_args().only.split(",") if n}
    out = []
    for feed in feeds(datetime.now(timezone.utc)):
        if only and feed.name not in only:
            continue
        try:
            out.append(fetch(feed))
            print(f"{feed.name}: {'read' if feed.parse(out[-1]['body']) else 'READ, BUT THE PARSER FOUND NOTHING IN IT'}", file=sys.stderr)
        except Exception as exc:                # one feed that refuses does not cost the others
            print(f"{feed.name}: not recorded ({type(exc).__name__}: {str(exc)[:120]})", file=sys.stderr)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
