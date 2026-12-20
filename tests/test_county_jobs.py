"""shared/utils/county_jobs.py: BLS LAUS county unemployment from the flat files (reports/Everyday reader features - 16 Dec.md, F5)."""
from datetime import date

from shared.utils import county_jobs as cj

# Shaped like la.area and la.data.0.CurrentU25-29 as served on 17 Dec 2026 (tab-separated, ids padded with spaces).
AREA = """area_type_code\tarea_code\tarea_text\tdisplay_level\tselectable\tsort_sequence
A\tST4800000000000\tTexas\t0\tT\t1
F\tCN4845300000000\tTravis County, TX\t0\tT\t2
F\tCN4804300000000\tBrewster County, TX\t0\tT\t3
F\tCN0603700000000\tLos Angeles County, CA\t0\tT\t4
F\tCNXX00000000000\tbroken\t0\tT\t5
"""


def _line(sid: str, year: int, period: str, value: str, foot: str = "") -> str:
    return f"{sid:<30}\t{year}\t{period}\t{value:>12}\t{foot}"


def _data() -> str:
    lines = ["series_id                     \tyear\tperiod\t       value\tfootnote_codes",
             _line("LAUBS480000000000003", 2026, "M10", "4.1")]                # a state series: skipped
    for y, m in [(2025, mm) for mm in range(1, 13)] + [(2026, mm) for mm in range(1, 11)]:
        p = f"M{m:02d}"
        travis = "-" if (y, m) == (2025, 10) else f"{3.0 + m / 10:.1f}"
        lines += [_line("LAUCN484530000000003", y, p, travis, "X" if travis == "-" else ("P" if (y, m) == (2026, 10) else "")),
                  _line("LAUCN484530000000006", y, p, "800000"), _line("LAUCN484530000000004", y, p, "30000")]
        if (y, m) != (2026, 10):                                                # Brewster has no figure for the latest month
            lines.append(_line("LAUCN480430000000003", y, p, "2.5"))
    lines += [_line("LAUCN484530000000003", 2025, "M13", "3.5"),                # annual average: skipped
              _line("LAUCN060370000000003", 2026, "M10", "5.9"), "garbage", ""]
    return "\n".join(lines)


def test_current_files_cover_the_window_across_a_five_year_block():
    assert cj.current_files(date(2026, 12, 17)) == ["la.data.0.CurrentU25-29"]
    assert cj.current_files(date(2030, 2, 1)) == ["la.data.0.CurrentU25-29", "la.data.0.CurrentU30-34"]
    assert cj.keep_from(date(2026, 12, 17)) == (2025, 8)


def test_parse_area_reads_county_names_only():
    assert cj.parse_area(AREA) == {"48453": "Travis County, TX", "48043": "Brewster County, TX", "06037": "Los Angeles County, CA"}


def test_parse_data_keeps_county_months_and_marks_missing_and_preliminary():
    data = cj.parse_data(_data().splitlines(), (2025, 8))
    assert set(data) == {"48453", "48043", "06037"}
    travis = data["48453"]
    assert "2025-07" not in travis and travis["2025-10"]["rate"] is None                  # before keep_from; "-" stays missing
    assert travis["2026-10"] == {"prelim": True, "rate": 4.0, "labor_force": 800000.0, "unemployed": 30000.0}
    assert all(not k.endswith("13") for k in travis)


def test_county_tables_latest_month_year_on_year_and_missing_latest():
    tables = cj.county_tables(cj.parse_data(_data().splitlines(), (2025, 8)), cj.parse_area(AREA))
    assert set(tables) == {"TX", "CA"}
    tx = tables["TX"]
    assert tx["latest_month"] == "2026-10" and tx["months"][0] == "2025-10" and tx["months"][-1] == "2026-10" and len(tx["months"]) == 13
    # Per state: Brewster has October 2025, so Texas has a year-earlier figure; Los Angeles has only October 2026, so California doesn't.
    assert tx["year_ago_month"] == "2025-10" and tx["year_ago_reported"] is True and tables["CA"]["year_ago_reported"] is False
    brewster, travis = tx["counties"]                                                     # ordered by name
    assert travis["name"] == "Travis County, TX" and travis["rate"] == 4.0 and travis["prelim"] is True
    assert travis["rate_year_ago"] is None and travis["change"] is None                  # October 2025 is missing at BLS
    assert travis["labor_force"] == 800000 and travis["unemployed"] == 30000
    assert brewster["rate"] is None and brewster["series"][-2] == {"month": "2026-09", "rate": 2.5}   # missing, not zero
    assert cj.county_tables({}, {}) == {}
