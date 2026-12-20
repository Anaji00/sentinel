"""The five issues the dashboard session found on 18 Dec 2026 (reports/Five backend issues pre-registration - 18 Dec.md)."""
import ast
import importlib.util
import random
from datetime import datetime, timezone
from pathlib import Path

import pytest

from shared.utils import civic_intel as ci
from shared.utils import entity_resolution as er
from shared.utils import federal_register as fr
from shared.utils import osint_evidence as oe
from shared.utils import surveillance as sv
from shared.utils import text_peers as tp
from shared.utils.osint_features import build_high_grade_osint_packets
from shared.utils.signal_store import SIGNAL_BOARD_UNITS
from shared.utils.text import ELLIPSIS, clip_words

ROOT = Path(__file__).resolve().parents[1]


# ── 1. Federal Register tags ─────────────────────────────────────────────────
COMPANIES = {"MXF": "MEXICO FUND INC", "KF": "KOREA FUND INC", "TWN": "TAIWAN FUND, INC.", "PPLI": "People Inc",
             "FRHC": "Freedom Holding Corp.", "CHCO": "CITY HOLDING CO", "COHR": "COHERENT, INC.", "TWIN": "TWIN DISC INC",
             "CALM": "CAL-MAINE FOODS INC", "WNC": "WABASH NATIONAL Corp", "UNP": "UNION PACIFIC CORP"}


class Resolver:
    """Exact match on the shortened name, as CorporateGraphIndex does for text."""

    def __init__(self):
        self.by_name = {er.normalize_name(v): k for k, v in COMPANIES.items()}

    def resolve_to_parent(self, raw, *, allow_ticker=True):
        ticker = self.by_name.get(er.normalize_name(raw))
        return type("Match", (), {"parent_ticker": ticker})() if ticker else None


@pytest.mark.parametrize("title, want", [
    ("Certain Steel Racks and Parts Thereof from the People's Republic of China", []),
    ("Oil Country Tubular Goods from the Republic of Korea", []),
    ("Mattresses from Mexico", []),
    ("Oil Country Tubular Goods from Austria, Taiwan, and United Arab Emirates", []),
    ("Procedures for Implementing the Freedom of Information Act", []),
    ("City of Albany, OR; Surrender", []),
    ("Coherent, Inc., Foreign-Trade Zone 71, Bloomfield, CT", ["COHR"]),
    ("Application: The Mexico Fund, Inc.", ["MXF"]),
    ("Twin Disc, Inc., Foreign-Trade Zone 297, Lufkin, TX", ["TWIN"]),
    ("United States et al. v. Cal-Maine Foods, Inc. et al.", ["CALM"]),
    ("Petition for Decision of Inconsequential Noncompliance: Wabash National Corp.", ["WNC"]),
    ("Control; Union Pacific Corp. and Union Pacific Railroad Co.", ["UNP"]),
])
def test_an_ordinary_word_in_a_title_is_not_a_company(title, want):
    assert fr._extract_named_tickers(title, Resolver()) == want


def test_a_long_title_is_cut_between_words():
    title = ("Antidumping or Countervailing Duty Investigations, Orders, or Reviews: Mobile Access Equipment and "
             "Subassemblies Thereof from the People's Republic of China")
    for limit in range(40, len(title)):
        cut = clip_words(title, limit)
        assert len(cut) <= limit and cut.endswith(ELLIPSIS)
        kept = cut[:-1]
        assert title.startswith(kept) and not title[len(kept)].isalnum(), cut
    assert clip_words(title, 500) == title
    assert clip_words(None, 10) == "" and clip_words("Pneumonoultramicroscopic", 8) == "Pneumon" + ELLIPSIS


def test_an_evidence_headline_is_cut_between_words():
    title = ("Antidumping or Countervailing Duty Investigations, Orders, or Reviews: Crystalline Silicon Photovoltaic Cells, Whether or "
             "Not Assembled into Modules, from the People's Republic of China")
    events = oe.rule_events([{"document_number": "2026-25374", "title": title, "filed_at": datetime.now(timezone.utc),
                              "affected_tickers": ["FSLR"], "materiality_score": 0.9}])
    packets = [p for ps in build_high_grade_osint_packets(events).values() for p in ps]
    assert packets and all(p["headline"].endswith("Republic of" + ELLIPSIS) for p in packets)


# ── 2. Contracts of broad suppliers ──────────────────────────────────────────
def test_broad_suppliers_are_searched_at_two_departments_and_stored_apart():
    q = sv.usaspending_query(sv.SUPPLIER_KIND, "Leidos", 1)["filters"]
    assert [a["name"] for a in q["agencies"]] == list(sv.SUPPLIER_AGENCIES)
    assert "agencies" not in sv.usaspending_query("contract", "Flock Group", 1)["filters"]
    body = {"results": [{"generated_internal_id": str(i), "Recipient Name": n, "Award Amount": 5} for i, n in enumerate(
        ["CACI, LLC - COMMERCIAL", "CACI-ISS, LLC", "ACACIA II", "PUERTO RICO TELEPHONE CO, INC", None])]}
    assert [(r[1], r[2], r[3]) for r in sv.supplier_awards(body, "CACI")] == [
        (sv.SUPPLIER_KIND, "CACI", "CACI, LLC - COMMERCIAL"), (sv.SUPPLIER_KIND, "CACI", "CACI-ISS, LLC")]
    leidos = {"results": [{"generated_internal_id": "1", "Recipient Name": "LEIDOS, INC."}]}
    assert sv.supplier_awards(leidos, "SAIC") == []


def test_every_broad_supplier_is_a_vendor_the_bridge_tracks():
    from services.api_gateway.routes import civic
    assert set(sv.BROAD_SUPPLIERS) <= set(civic._PUBLIC_SURVEILLANCE_VENDORS.values())


def test_supplier_contracts_stay_out_of_the_surveillance_money_views():
    from services.api_gateway.routes import civic
    for sql in (civic._MONEY_TOTALS_SQL, civic._MONEY_TOP_SQL):
        assert "kind IN ('contract', 'grant')" in sql
    assert "kind = 'contract'" in civic._MONEY_AGENCIES_SQL
    src = (ROOT / "services/api_gateway/routes/civic.py").read_text(encoding="utf-8")
    feed = src[src.index("FROM federal_awards a WHERE"):][:400]
    assert "a.kind IN ('contract', 'grant')" in feed
    assert "kind = 'contract'" in (ROOT / "services/collector-civic/corporate_osint.py").read_text(encoding="utf-8")


def test_contract_money_without_a_deployment_is_not_called_growth():
    row = ci.compute_surveillance_vendor_alpha_bridge("LDOS", "Leidos", federal_contracts_usd=11.5e9,
                                                      federal_contracts_scope=sv.SUPPLIER_SCOPE)
    assert row["posture"] == "federal_supplier" and row["federal_contracts_usd"] == 11.5e9
    out = ci.build_surveillance_vendor_watchlist([row])["vendors"][0]
    assert (out["posture"], out["federal_contracts_scope"]) == ("federal_supplier", sv.SUPPLIER_SCOPE)
    deployed = ci.compute_surveillance_vendor_alpha_bridge("PLTR", "Palantir", agency_count=12, federal_contracts_usd=4e9)
    assert deployed["posture"] == "rapid_public_expansion"


# ── 3. The business section of a 10-K ────────────────────────────────────────
BUSINESS = "We design graphics processors and adaptive chips for data centers. " * 80
LEGAL = "The statements in this report include forward looking statements. " * 50
RESULTS = "Revenue increased primarily due to higher selling prices. " * 100


def test_a_heading_cited_in_a_sentence_does_not_end_the_section():
    # AMD's 10-K: the first page of Item 1 says where the risk factors are.
    text = (f"ITEM 1. | Business | 4. ITEM 1A. | Risk Factors | 20. PART I ITEM 1. BUSINESS {LEGAL} see “Part I, Item 1A—Risk "
            f"Factors” and the notes. {BUSINESS} ITEM 1A. RISK FACTORS Our shares may fall.")
    assert "adaptive chips" in tp.business_section(text)


def test_a_heading_cited_in_the_results_does_not_start_the_section():
    # Qualcomm's and Micron's 10-Ks: the results discussion points back to Item 1, after the real section.
    text = (f"PART I Item 1. Business {BUSINESS} Item 1A. Risk Factors Our shares may fall. Item 7. Read with “Part I, Item 1. "
            f"Business” and our notes. {RESULTS} “Part I, Item 1A. Risk Factors” lists more.")
    section = tp.business_section(text)
    assert "adaptive chips" in section and "selling prices" not in section


def test_a_contents_line_alone_is_not_a_business_section():
    assert tp.business_section("Item 1. Business 4 Item 1A. Risk Factors 20") == ""
    assert tp.business_section("") == "" and tp.business_section("no headings here") == ""


# ── 4. Units on the signal board ─────────────────────────────────────────────
NOT_NUMBERS = {"ticker", "name", "industry", "triggers", "lean", "verdict", "confidence", "why", "proven", "supported", "published"}


def test_every_number_on_the_signal_board_has_a_unit():
    tree = ast.parse((ROOT / "services/agents/dossier_engine.py").read_text(encoding="utf-8"))
    rows = [c.args[0] for c in ast.walk(tree) if isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)
            and c.func.attr == "append" and getattr(c.func.value, "id", "") == "board"]
    assert len(rows) == 1
    fields = {k.value for k in rows[0].keys}
    assert fields - NOT_NUMBERS == set(SIGNAL_BOARD_UNITS), "give a new board number its unit in SIGNAL_BOARD_UNITS"
    assert SIGNAL_BOARD_UNITS["ret_1d"] == SIGNAL_BOARD_UNITS["ret_5d"] == "ratio"


# ── 5. The drift reading can say both yes and no ─────────────────────────────
def test_the_drift_check_is_quiet_without_a_shift_and_loud_with_one():
    spec = importlib.util.spec_from_file_location("drift_scheduler", ROOT / "services/telemetry-worker/drift_scheduler.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    psi = mod.ModelDriftScheduler().calculate_psi
    rng = random.Random(18)
    alarms = shifts = 0
    for _ in range(200):
        pool = [rng.betavariate(1.1, 1.4) for _ in range(1500)]
        alarms += psi(pool[:500], pool[500:]) >= 0.25
        shifts += psi(pool[:500], [min(1.0, x + 0.3) for x in pool[500:]]) >= 0.25
    assert alarms == 0 and shifts == 200


def test_the_always_on_drift_flag_is_gone():
    for path in ("services/enrichment/main.py", "services/enrichment/anomaly_scorer.py", "shared/utils/user_intel.py"):
        assert "cusum_drift_detected" not in (ROOT / path).read_text(encoding="utf-8"), path
