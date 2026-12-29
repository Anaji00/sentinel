"""
shared/utils/notifications.py

What is worth telling someone about the stocks they follow, and how much of it.

A person could follow a stock and never hear about it: alerts reached only the
operator's Telegram. These are the pure parts of the inbox that changes that.
The job in services/alert_manager/notifications_job.py does the I/O.

  call     the model has a new call on a stock, or reversed one
  signal   the signal board's evidence reached higher confidence, or flipped
  filing   a filing on the stock (Schedule 13D/13G and the like)
  holders  several large institutions moved the same way last quarter

Tier and grading gates apply here as to any alert: calls only from a horizon
whose model passed validation, verdicts only at higher confidence. No model is
called, so this costs no inference. Nothing here is advice or an order.

Missing data is not "no filter": an empty or absent snapshot means the source
has not been rebuilt (a restart empties it), never that every call went away,
so the caller keeps the previous snapshot and reports nothing.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import html as _html
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.ownership import aggregate_changes

KINDS: Tuple[str, ...] = ("call", "signal", "filing", "holders")
# Low-volume opt-in alert rules (default off until the user turns them on).
EXTRA_KINDS: Tuple[str, ...] = ("earnings", "congress", "fda", "maritime", "local")
ALL_KINDS: Tuple[str, ...] = KINDS + EXTRA_KINDS
FILING_TYPES: Tuple[str, ...] = ("filing",)

# Every source agrees past about ten or twenty a day people stop reading. The
# excess becomes one summary row, so nothing is silently lost.
DAILY_CAP = 20
BODY_MAX = 280

HORIZON_WORDS: Dict[str, str] = {"daily": "next day", "weekly": "next week", "monthly": "next month", "events": "after big events"}


@dataclass(frozen=True)
class Notice:
    """One thing that happened to one stock, place, or town, before it is addressed to anyone."""

    kind: str
    ticker: str
    title: str
    body: str
    url: str
    dedupe_key: str


def stock_url(ticker: str) -> str:
    """Opens the stock drawer on the Calls page."""
    return f"/calls?t={ticker}"


def call_snapshot(recommendations: Optional[Mapping[str, Any]]) -> Dict[str, int]:
    """{"horizon:TICKER": direction} for validated horizons only.

    An idea from a horizon that has not passed validation is research, not
    evidence, and is not worth interrupting anyone for.
    """
    out: Dict[str, int] = {}
    for name, horizon in ((recommendations or {}).get("horizons") or {}).items():
        if not isinstance(horizon, Mapping) or not horizon.get("validated"):
            continue
        for idea in horizon.get("ideas") or []:
            ticker = str(idea.get("ticker") or "").upper()
            direction = idea.get("direction")
            if ticker and direction in (1, -1):
                out[f"{name}:{ticker}"] = int(direction)
    return out


def call_notices(previous: Mapping[str, int], current: Mapping[str, int], day: str) -> List[Notice]:
    """New and reversed calls. A call simply ending is not news: ideas rotate."""
    out: List[Notice] = []
    for key, direction in current.items():
        before = previous.get(key)
        if before == direction:
            continue
        horizon, ticker = key.split(":", 1)
        words = HORIZON_WORDS.get(horizon, horizon)
        action = "buy" if direction > 0 else "short"
        if before is None:
            title = f"New call on {ticker}: {action}"
            body = f"The model now has a {action} call on {ticker} for the {words}."
        else:
            title = f"Call reversed on {ticker}: now {action}"
            body = f"The model reversed its {words} call on {ticker}, and it is now a {action}."
        out.append(Notice("call", ticker, title, body, stock_url(ticker), f"call:{key}:{direction}:{day}"))
    return out


def verdict_snapshot(board: Optional[Iterable[Mapping[str, Any]]]) -> Dict[str, int]:
    """{TICKER: lean} for stocks whose evidence leans one way at higher confidence."""
    out: Dict[str, int] = {}
    for row in board or []:
        if row.get("confidence") != "higher":
            continue
        ticker = str(row.get("ticker") or "").upper()
        net = row.get("net") or 0
        if ticker and net:
            out[ticker] = 1 if net > 0 else -1
    return out


def verdict_notices(previous: Mapping[str, int], current: Mapping[str, int], day: str) -> List[Notice]:
    out: List[Notice] = []
    for ticker, lean in current.items():
        before = previous.get(ticker)
        if before == lean:
            continue
        word = "bullish" if lean > 0 else "bearish"
        title = (f"Evidence on {ticker} now leans {word}" if before is None
                 else f"Evidence on {ticker} flipped to {word}")
        body = f"The signals on {ticker} lean {word} at higher confidence. A lean, not a forecast."
        out.append(Notice("signal", ticker, title, body, stock_url(ticker), f"signal:{ticker}:{lean}:{day}"))
    return out


def holder_flows(per_filer: Mapping[str, Mapping[str, Any]], period: str) -> Dict[str, Dict[str, Any]]:
    """{"period:TICKER": {flow, names}} where large institutions moved one way
    in a quarter's 13Fs, by the same rule the ownership collector uses."""
    out: Dict[str, Dict[str, Any]] = {}
    for ticker, row in aggregate_changes(per_filer).items():
        if row.get("flow"):
            names = row["buyers"] if row["flow"] > 0 else row["sellers"]
            out[f"{period}:{str(ticker).upper()}"] = {"flow": row["flow"], "names": sorted(names)}
    return out


def holder_notices(previous: Mapping[str, Any], current: Mapping[str, Mapping[str, Any]]) -> List[Notice]:
    out: List[Notice] = []
    for key, row in current.items():
        if key in previous:
            continue
        period, ticker = key.split(":", 1)
        buying = row["flow"] > 0
        names = list(row["names"])
        who = ", ".join(names[:3]) + (f" and {len(names) - 3} more" if len(names) > 3 else "")
        verb = "added to or opened positions in" if buying else "cut or exited"
        title = f"Institutions are {'buying' if buying else 'selling'} {ticker}"
        body = f"{who} {verb} {ticker} in filings for the quarter ending {period}. 13F data lags by up to 45 days."
        out.append(Notice("holders", ticker, title, body, stock_url(ticker), f"holders:{key}"))
    return out


def event_notice(row: Mapping[str, Any]) -> Optional[Notice]:
    """A filing, from a row of the events table."""
    ticker = str(row.get("primary_entity_id") or "").upper()
    event_id = row.get("event_id")
    if not ticker or not event_id or row.get("type") not in FILING_TYPES:
        return None
    summary = " ".join(str(row.get("summary") or "").split())
    if not summary:
        return None
    body = summary if len(summary) <= BODY_MAX else summary[: BODY_MAX - 1].rstrip() + "…"
    return Notice("filing", ticker, f"New filing on {ticker}", body, stock_url(ticker), f"event:{event_id}")


def _clip(text: str) -> str:
    clean = " ".join(str(text or "").split())
    return clean if len(clean) <= BODY_MAX else clean[: BODY_MAX - 1].rstrip() + "…"


def _as_date(val: Any) -> Optional[date]:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    try:
        return date.fromisoformat(str(val)[:10])
    except ValueError:
        return None


def earnings_48h_notices(rows: Sequence[Mapping[str, Any]], today: date) -> List[Notice]:
    """Opt-in reminder when a followed stock reports earnings within 48 hours."""
    out: List[Notice] = []
    for r in rows:
        ticker = str(r.get("ticker") or "").strip().upper()
        rep_date = _as_date(r.get("report_date"))
        if not ticker or rep_date is None:
            continue
        delta = (rep_date - today).days
        if not (0 <= delta <= 2):
            continue
        hour = str(r.get("hour") or "").strip().lower()
        when = "today" if delta == 0 else ("tomorrow" if delta == 1 else f"on {rep_date.isoformat()}")
        session = f" ({hour})" if hour in ("bmo", "amc", "dmh") else ""
        title = f"Earnings ahead for {ticker}: {when}"
        body = f"{ticker} is scheduled to report earnings on {rep_date.isoformat()}{session}."
        out.append(Notice("earnings", ticker, title, body, f"/stock/{ticker}", f"earnings:{ticker}:{rep_date.isoformat()}"))
    return out


def congress_trade_notices(rows: Sequence[Mapping[str, Any]]) -> List[Notice]:
    """Opt-in notice for newly disclosed Congressional stock trades."""
    out: List[Notice] = []
    for r in rows:
        ticker = str(r.get("ticker") or "").strip().upper()
        member = str(r.get("member") or r.get("representative") or "").strip()
        if not ticker or not member:
            continue
        tx = str(r.get("tx_type") or r.get("side") or r.get("transaction_type") or "trade").strip().lower()
        amt = str(r.get("amount_range") or r.get("amount") or "").strip()
        filed = str(r.get("filed_date") or r.get("disclosed_date") or "")[:10]
        title = f"Congress disclosure on {ticker}: {member}"
        detail = f"{member} disclosed a {tx}" + (f" ({amt})" if amt else "") + (f" filed {filed}." if filed else ".")
        key_id = str(r.get("trade_id") or r.get("doc_id") or r.get("id") or f"{member}:{filed}:{tx}")
        out.append(Notice("congress", ticker, title, _clip(detail), f"/stock/{ticker}", f"congress:{ticker}:{key_id}"))
    return out


def fda_catalyst_notices(rows: Sequence[Mapping[str, Any]], today: date) -> List[Notice]:
    """Opt-in notice for upcoming FDA / Phase 3 clinical trial milestones within 14 days."""
    out: List[Notice] = []
    for r in rows:
        ticker = str(r.get("ticker") or "").strip().upper()
        nct_id = str(r.get("nct_id") or "").strip()
        comp_date = _as_date(r.get("primary_completion_date"))
        if not ticker or not nct_id or comp_date is None:
            continue
        delta = (comp_date - today).days
        if not (0 <= delta <= 14):
            continue
        phase = str(r.get("phase") or "Phase 3").strip()
        headline = str(r.get("title") or nct_id).strip()
        title = f"Trial milestone ahead for {ticker} ({phase})"
        body = _clip(f"{nct_id} ({phase}) primary completion on {comp_date.isoformat()}: {headline}")
        out.append(Notice("fda", ticker, title, body, f"/stock/{ticker}", f"fda:{ticker}:{nct_id}:{comp_date.isoformat()}"))
    return out


def _place_key_for_incident(row: Mapping[str, Any]) -> Optional[str]:
    from shared.utils import sensitive_places as sp

    raw_area = str(row.get("area") or "").strip().lower()
    if raw_area and raw_area in sp.PLACES:
        return raw_area
    lat, lon = row.get("lat"), row.get("lon")
    if lat is not None and lon is not None:
        try:
            flat, flon = float(lat), float(lon)
            for p in sp.PLACES.values():
                if sp.inside(p.box, flat, flon):
                    return p.key
        except (TypeError, ValueError):
            pass
    return None


def dark_ship_notices(rows: Sequence[Mapping[str, Any]]) -> List[Notice]:
    """Opt-in notice for maritime dark-ship / chokepoint incidents (global, not ticker-scoped)."""
    out: List[Notice] = []
    for r in rows:
        row_id = r.get("id") or r.get("notice_id") or r.get("incident_id")
        place_key = _place_key_for_incident(r)
        place_label = str(r.get("place") or r.get("area") or "").strip()
        headline = str(r.get("title") or r.get("summary") or r.get("report") or "").strip()
        if not headline:
            parts = [str(r.get("kind") or "").strip(), str(r.get("vessel_type") or "").strip()]
            headline = " — ".join(p for p in parts if p)
        if not row_id or not headline:
            continue
        title = f"Maritime incident{f' near {place_label}' if place_label else ''}"
        url = f"/places/{place_key}" if place_key else "/places"
        out.append(Notice("maritime", "", _clip(title), _clip(headline), url, f"maritime:{row_id}"))
    return out


def local_town_notices(rows: Sequence[Mapping[str, Any]]) -> List[Notice]:
    """Opt-in notice for local physical hazards or civic events keyed by 2-letter US state in `ticker`."""
    out: List[Notice] = []
    for r in rows:
        state_code = str(r.get("state") or r.get("region") or "").strip().upper()
        hid = r.get("hazard_id") or r.get("id")
        headline = str(r.get("title") or "").strip()
        if len(state_code) != 2 or not hid or not headline:
            continue
        sev = str(r.get("severity") or "").strip()
        details = str(r.get("details") or r.get("detail") or "").strip()
        title = f"Local alert ({state_code}): {headline}"
        body = _clip(f"{sev.title() + ' — ' if sev else ''}{details or headline}")
        out.append(Notice("local", state_code, _clip(title), body, "/watch", f"local:{state_code}:{hid}"))
    return out


def wanted_kinds(notify: Optional[Mapping[str, Any]]) -> Set[str]:
    """The kinds a person wants: core KINDS default on; EXTRA_KINDS are opt-in (default off)."""
    prefs = notify or {}
    base = {k for k in KINDS if prefs.get(k, True)}
    extra = {k for k in EXTRA_KINDS if bool(prefs.get(k, False))}
    return base | extra


def address(
    notices: Sequence[Notice],
    tickers: Iterable[str],
    notify: Optional[Mapping[str, Any]],
    already_today: int,
    day: str,
    cap: int = DAILY_CAP,
    town: Optional[Mapping[str, Any]] = None,
) -> List[Notice]:
    """The notices for one person: stocks they follow, opt-in global/local rules they enabled,
    under their daily cap. Calls come first when there are too many; the excess becomes one summary row."""
    follows = {str(t).upper() for t in tickers}
    town_state = str((town or {}).get("state") or "").strip().upper()
    kinds = wanted_kinds(notify)
    mine: List[Notice] = []
    for n in notices:
        if n.kind not in kinds:
            continue
        if n.kind == "maritime":
            mine.append(n)
        elif n.kind == "local":
            if town_state and n.ticker == town_state:
                mine.append(n)
        elif n.ticker in follows:
            mine.append(n)
    mine.sort(key=lambda n: ALL_KINDS.index(n.kind) if n.kind in ALL_KINDS else len(ALL_KINDS))
    room = max(0, cap - already_today)
    if len(mine) <= room:
        return mine
    kept = mine[: max(0, room - 1)]
    extra = len(mine) - len(kept)
    return kept + [Notice(
        "summary", "", f"{extra} more updates on stocks you follow",
        "A busy day, so these were rolled up. Each stock's page has the detail.",
        "/calls", f"overflow:{day}",
    )]


def digest(rows: Sequence[Mapping[str, Any]], site_url: str = "") -> Tuple[str, str]:
    """The (subject, plain-text body) of a daily email from unsent inbox rows."""
    count = len(rows)
    subject = f"Sentinel: {count} update{'' if count == 1 else 's'} on stocks you follow"
    lines = [subject, ""]
    for r in rows:
        lines.append(f"- {r.get('title')}")
        if r.get("body"):
            lines.append(f"  {r.get('body')}")
    lines += ["", f"Open your inbox: {site_url or 'your Sentinel dashboard'}",
              "Turn this email off in the bell menu. Paper trading only; not financial advice."]
    return subject, "\n".join(lines)


def digest_html(rows: Sequence[Mapping[str, Any]], site_url: str = "") -> str:
    """Clean, escaped HTML counterpart of `digest()` for email clients and the in-app Digest Preview."""
    count = len(rows)
    subject = f"Sentinel: {count} update{'' if count == 1 else 's'} on stocks you follow"
    base = (site_url or "").rstrip("/")
    items_html: List[str] = []
    for r in rows:
        title = _html.escape(str(r.get("title") or ""))
        body = _html.escape(str(r.get("body") or ""))
        kind = _html.escape(str(r.get("kind") or "update"))
        raw_url = str(r.get("url") or "").strip()
        href = f"{base}{raw_url}" if (base and raw_url.startswith("/")) else (raw_url if raw_url.startswith(("http://", "https://")) else "")
        title_node = f'<a href="{_html.escape(href)}" style="color:#0b5fff;text-decoration:none;font-weight:600;">{title}</a>' if href else f"<strong>{title}</strong>"
        items_html.append(
            f'<li style="margin:0 0 12px 0;padding:10px 12px;border:1px solid #e2e8f0;border-radius:6px;list-style:none;">'
            f'<div style="font-size:11px;color:#64748b;margin-bottom:3px;">{kind}</div>'
            f'<div style="font-size:14px;color:#0f172a;">{title_node}</div>'
            + (f'<div style="font-size:13px;color:#334155;margin-top:4px;line-height:1.45;">{body}</div>' if body else "")
            + "</li>"
        )
    list_block = (
        f'<ul style="margin:16px 0;padding:0;">{"".join(items_html)}</ul>'
        if items_html
        else '<p style="font-size:13px;color:#475569;">No unread alerts queued for your next digest yet.</p>'
    )
    footer_link = (
        f'<a href="{_html.escape(base)}" style="color:#0b5fff;">Open your Sentinel inbox</a>'
        if base
        else "Open your Sentinel dashboard"
    )
    return (
        '<!doctype html><html><body style="font-family:-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;color:#0f172a;max-width:600px;margin:0 auto;padding:20px;">'
        f'<h2 style="font-size:18px;margin:0 0 6px 0;">{_html.escape(subject)}</h2>'
        '<p style="font-size:13px;color:#475569;margin:0 0 12px 0;">Summary of changes across your followed stocks and opt-in rules.</p>'
        f"{list_block}"
        f'<p style="font-size:12px;color:#64748b;border-top:1px solid #e2e8f0;padding-top:12px;margin-top:16px;">'
        f"{footer_link} · Turn this email off in Active Alerts or the bell menu. Paper trading only; not financial advice.</p>"
        "</body></html>"
    )

