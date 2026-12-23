"""Every gateway route, against every path the frontend actually fetches.

A route nobody calls is a route nobody has tested. Two of the surfaces this
comparison first turned up were not merely unreachable -- semantic search named
a collection that had never existed, and the analyst feedback loop had no first
step -- and in both cases the only way to find out was to try to call them.

The comparison has to understand template literals. A first pass at it scanned
for quoted paths only, and reported `/explain/signal/{id}` and
`/events/detail/{id}` as unreached when both are called as

    apiClient.get(`/events/detail/${encodeURIComponent(id)}`)

which is exactly how a parameterised route is called. A scanner that cannot
read the normal spelling of the thing it looks for produces a list of gaps that
are not gaps, and this audit has spent enough entries on checks that could not
see their own subject.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
ROUTES_DIR = ROOT / "services" / "api_gateway" / "routes"
FRONTEND = ROOT / "frontend" / "src"

# Reached by something other than a browser, each with the reason.
NOT_A_UI_SURFACE = {
    # The subject board and the investigator's findings (13 Dec 2026): recorded and graded in the background, read through the API until the
    # board passes its pre-registered test and earns a dashboard panel.
    "/api/v1/health/subjects",
    # Built 12 Nov 2026 at the frontend session's request; the screens switch to them as they ship.
    "/api/v1/quotes",
    "/api/v1/predictions/track-record/slice",
    "/api/v1/portfolio/summary",
    "/api/v1/stocks/{ticker}/snapshot",
    # The trader numbers view (16 Dec 2026): served from the nightly card; the frontend session builds the stock-page panel next.
    "/api/v1/stocks/{ticker}/numbers",
    "/api/v1/stocks/screener",
    "/api/v1/health/redis",
    # Coverage counts per public-data feed (23 Dec 2026): how many rows each of
    # the 29 expansion feeds has landed, which is an operator question like the
    # health routes above it rather than anything a reader of the dashboard asks.
    # Its sibling /public-data/risk-radar went to a panel the same day.
    "/api/v1/public-data/overview",
    # The daily source-health report, for an operator. It was at /health/sources until 30 Nov 2026, where it answered in place of the
    # list the status strip reads; no screen was written for its shape.
    "/api/v1/health/source-report",
    "/api/v1/health/latency",
    "/api/v1/health/correlation-funnel",
    "/api/v1/changes",
    "/api/v1/feed",
    "/api/v1/stocks/strip",
    "/api/v1/market/breadth",
    "/api/v1/market/heatmap",
    "/api/v1/calendar/earnings",
    "/api/v1/stocks/{ticker}/evidence",
    # Price alerts (13 Nov 2026): in-app and browser delivery; the frontend session wires the bell and the Notification API.
    "/api/v1/alerts",
    "/api/v1/alerts/triggered",
    "/api/v1/alerts/{alert_id}/ack",
    "/api/v1/alerts/{alert_id}",
    # Scenario requests (29 Oct 2026): API first; the dashboard form to request one
    # and poll its status is not built yet.
    "/api/v1/scenarios/request",
    "/api/v1/scenarios/request/{request_id}",
    # The book's exposure lens (31 Oct 2026): read by people and agents through
    # the API until a dashboard panel shows it.
    "/api/v1/portfolio/exposure",
    # B1 book exposure (19 Nov 2026, quant report T7): read by people and the daily review through the API until a dashboard panel shows it.
    "/api/v1/portfolio/b1-exposure",
    # Batch of recent closes for table trend lines (19 Nov 2026), built at the frontend session's request; the Scan table switches to it as it ships.
    "/api/v1/stocks/closes",
    # Oil-flow indices (31 Oct 2026): API first, for people and the agents,
    # until the chokepoint panel charts them.
    "/api/v1/chokepoints/flows",
    # Single-interaction write for API clients; the console batches through
    # /feedback/interaction/batch instead of one POST per row.
    "/api/v1/feedback/interaction",
    # Stripe posts here. A browser never does.
    "/api/v1/billing/webhook",
    # 29 Nov 2026: the mechanism list moved off the open /liveness probe, behind a role. An operator's diagnostic; no screen read it before either.
    "/api/v1/health/mechanisms",
    # Container probes. A credential-free liveness check is the point.
    "/api/v1/health/liveness",
    "/api/v1/health/readiness",
    # Prometheus scrape targets, behind a scrape token.
    "/api/v1/health/metrics",
    # Deployment introspection for an operator at a shell, not a screen.
    "/api/v1/health/secrets",
    # The BFF calls these server-side; the browser talks to /api/auth/* instead,
    # which is the whole point of the proxy.
    "/api/v1/auth/login",
    "/api/v1/auth/session",
    "/api/v1/auth/logout",
    "/api/v1/auth/account",
    "/api/v1/auth/oidc/start",
    "/api/v1/auth/oidc/callback",
    "/api/v1/auth/oidc/status",
    # Stripe-hosted redirects: the browser is sent to Stripe, not served here.
    "/api/v1/billing/checkout",
    "/api/v1/billing/portal",
}

# Deliberately absent from the product, each with the decision behind it.
WITHDRAWN = {
    # The knowledge-graph view was removed. Neo4j and these routes remain,
    # feeding the agent swarm; `test_frontend_reachability` asserts the nav
    # does not bring the view back.
    "/api/v1/graph/entities",
    "/api/v1/graph/entity/{entity_id}",
    "/api/v1/graph/network",
    "/api/v1/graph/shortest-path",
    # 9 Dec 2026, Desk Hub: not shown. The three rest on hand-typed playbooks and market-impact betas
    # (shared/utils/user_intel.py), which a screen would present as measured estimates.
    "/api/v1/intel/situation-room",
    "/api/v1/intel/portfolio-radar",
    "/api/v1/intel/shock-simulator",
    # 9 Dec 2026: not shown. These turn counts into 0-100 scores and letter grades with hand-set weights;
    # /civic/vendor/{vendor}, which is shown, gives the counts themselves.
    "/api/v1/civic/vendor-bridge/{ticker}",
    "/api/v1/civic/vendor-watchlist",
    "/api/v1/civic/agency-scorecard",
}


def _routes() -> list[tuple[str, str, str]]:
    out: list[tuple[str, str, str]] = []
    for path in sorted(ROUTES_DIR.glob("*.py")):
        src = path.read_text(encoding="utf-8")
        prefix_match = re.search(
            r'APIRouter\((?:[^)]*?)prefix\s*=\s*["\']([^"\']+)["\']', src, re.S
        )
        prefix = prefix_match.group(1) if prefix_match else ""
        for m in re.finditer(
            r'@router\.(get|post|put|delete|patch)\(\s*\n?\s*["\']([^"\']*)["\']', src
        ):
            out.append((m.group(1).upper(), (prefix + m.group(2)) or prefix, path.name))
    return sorted(set(out))


def _frontend_paths() -> set[str]:
    """Every API path the browser asks for, quoted or interpolated.

    Template literals are collapsed to their static prefix: `` `/cases/${id}` ``
    contributes `/cases/`, which is what makes a parameterised route reachable.
    """
    found: set[str] = set()
    for path in FRONTEND.rglob("*.ts*"):
        if "__tests__" in path.parts:
            continue
        src = path.read_text(encoding="utf-8")
        src = re.sub(r"/\*(?:.|\n)*?\*/", "", src)
        src = re.sub(r"^\s*//.*$", "", src, flags=re.M)

        for m in re.finditer(r"""['"]([/][a-zA-Z0-9_\-/.]*)['"?]""", src):
            found.add(m.group(1))
        # A template literal: keep everything up to the first interpolation.
        for m in re.finditer(r"`([/][a-zA-Z0-9_\-/.]*)", src):
            found.add(m.group(1))
    return found


def _reaches(route: str, calls: set[str]) -> bool:
    tail = route.replace("/api/v1", "")
    base = tail.split("{")[0].rstrip("/") if "{" in tail else None
    for call in calls:
        c = call.replace("/api/proxy/api/v1", "").replace("/api/v1", "").rstrip("/")
        if c == tail.rstrip("/"):
            return True
        if base and c.startswith(base) and len(base) > 1:
            return True
    return False


ROUTES = _routes()


def test_the_route_table_was_actually_parsed() -> None:
    """An empty parse would make every assertion below vacuous."""
    assert len(ROUTES) > 80, f"only {len(ROUTES)} routes parsed out of the gateway"


@pytest.mark.parametrize(
    "verb, route, module",
    [pytest.param(v, r, m, id=f"{v} {r}") for v, r, m in ROUTES],
)
def test_every_route_is_reachable_or_accounted_for(verb: str, route: str, module: str) -> None:
    """Built, served, and callable from the product -- or listed with a reason.

    The two lists above are the whole allowance. Adding a route to one of them
    is a decision someone has to write down; leaving a route out of both means
    the platform grew a capability nobody can use.
    """
    if route in NOT_A_UI_SURFACE or route in WITHDRAWN:
        return
    calls = _frontend_paths()
    assert _reaches(route, calls), (
        f"{verb} {route} ({module}) is served and no component calls it. "
        f"Wire it, or record it in NOT_A_UI_SURFACE / WITHDRAWN with the reason."
    )


def test_the_exemptions_still_name_real_routes() -> None:
    """An allowlist that outlives its entries becomes the contract."""
    served = {r for _, r, _ in ROUTES}
    for entry in sorted(NOT_A_UI_SURFACE | WITHDRAWN):
        assert entry in served, f"{entry} is exempted and no longer exists; drop the entry"
