"""Pure checks for the first trade day after the run record and shortfall shadow went live (22 Nov 2026). No I/O: scripts/verify_trade_day.py
reads Redis, the DB and the counters and passes plain values here. Returns (lines to print, flags)."""
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple


def veto_by_source(shadow: Mapping[str, Any]) -> Dict[str, Dict[str, int]]:
    out: Dict[str, Dict[str, int]] = {}
    for r in shadow.get("rows") or []:
        d = out.setdefault(str(r.get("spread_source")), {"rows": 0, "vetoed": 0})
        d["rows"] += 1
        d["vetoed"] += 0 if r.get("would_pass") else 1
    return out


def order_counts(rows: Sequence[Mapping[str, Any]]) -> Dict[str, int]:
    """Rows of (status, fill_status, n, distinct_ids) into separate counts. A row is counted once per client order id, so a resent order does
    not inflate 'submitted'; rejected, unknown and duplicate rows are never counted as submitted. fill_status 'filled' is a subset of submitted."""
    out = {"submitted": 0, "filled": 0, "rejected": 0, "unknown": 0, "duplicate": 0}
    for r in rows:
        n = int(r.get("distinct_ids") if r.get("distinct_ids") is not None else r.get("n") or 0)
        status = str(r.get("status") or "")
        if status == "submitted":
            out["submitted"] += n
            if r.get("fill_status") == "filled":
                out["filled"] += n
        elif status in out:
            out[status] += n
    return out


def evaluate(day: str, run: Optional[Mapping[str, Any]], shadow: Optional[Mapping[str, Any]], orders: Sequence[Mapping[str, Any]],
             rejected_424b2: Optional[int], nothing_lines: Optional[int]) -> Tuple[List[str], List[str]]:
    lines: List[str] = [f"== trade day {day}"]
    flags: List[str] = []
    if not run:
        flags.append("no run record written (sentinel:auto_trade:run:*): the trader did not attempt a run, or the recorder failed")
    else:
        lines.append(f"run record: orders {run.get('orders_submitted')}, skip_reason {run.get('skip_reason')!r}, "
                     f"scores_sessions_behind {run.get('scores_sessions_behind')}, halted {run.get('halted')}")
        if run.get("skip_reason"):
            flags.append(f"run skipped: skip_reason {run.get('skip_reason')!r}")
        if int(run.get("orders_submitted") or 0) == 0 and not run.get("skip_reason"):
            flags.append("no orders and no skip_reason: a silent day")
        behind = str(run.get("scores_sessions_behind") or "")
        if behind.isdigit() and int(behind) > 1:
            flags.append(f"scores are {behind} sessions behind")
    if not shadow:
        flags.append("no shortfall shadow record (sentinel:auto_trade:shortfall_shadow:*)")
    else:
        n, rows = int(shadow.get("orders") or 0), shadow.get("rows") or []
        lines.append(f"shadow: orders {n}, would_veto {shadow.get('would_veto')}, unknown {shadow.get('unknown')}, "
                     f"bars_scale {shadow.get('bars_scale')}, quoted_names {shadow.get('quoted_names')}")
        for src, d in sorted(veto_by_source(shadow).items()):
            lines.append(f"  by source {src}: {d['vetoed']} vetoed of {d['rows']} recorded rows")
        if n > len(rows):
            lines.append(f"  (partial: {len(rows)} of {n} rows kept, vetoed names first, so per-source denominators are partial)")
        if n and int(shadow.get("unknown") or 0) / n > 0.2:
            flags.append("more than 20% of shadow orders have an unknown cost")
    counts = order_counts(orders)
    lines.append(f"orders in DB: {counts['submitted']} submitted ({counts['filled']} of them recorded filled), {counts['rejected']} rejected, "
                 f"{counts['unknown']} unknown, {counts['duplicate']} duplicate rows (fills are recorded after 16:05 ET)")
    if run:
        sent = int(run.get("orders_submitted") or 0)
        # The trader counts a duplicate (already sent earlier today and on record) as sent, so it may equal submitted + duplicates.
        if sent not in (counts["submitted"], counts["submitted"] + counts["duplicate"]):
            flags.append(f"run record says {sent} orders sent but the DB has {counts['submitted']} submitted "
                         f"(rejected {counts['rejected']}, unknown {counts['unknown']} are not counted as sent)")
    lines.append(f"collector_rejected_reason 424b2_low_value: {rejected_424b2}")
    if not rejected_424b2:
        flags.append("424b2_low_value counter is 0: no 424B2 seen since the filings collector restarted, or the skip is not running")
    if nothing_lines is None:
        flags.append("radar 'produced nothing' lines not checked (pass --radar-nothing-lines N, the count from the host: "
                     "docker logs sentinel-radar 2>&1 | grep -c 'produced nothing')")
    else:
        lines.append(f"radar 'produced nothing' lines: {nothing_lines}")
        if nothing_lines:
            flags.append(f"radar logged 'produced nothing' {nothing_lines} times")
    return lines, flags
