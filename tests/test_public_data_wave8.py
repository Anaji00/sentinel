"""
tests/test_public_data_wave8.py

Unit tests for the six Wave 8 free public feeds in shared/utils/public_wave8.py:
  - OpenSanctions bulk JSONL (streamed, capped, link-only)
  - UK Companies House persons with significant control
  - Baker Hughes rig count & EIA SPR / refinery runs
  - USDA Export Sales & USACE barge lock queues
  - NRCS SNOTEL snowpack
  - OpenAQ v3 air sensors

Plus the migration that stores the first two (0141_public_data_wave8).
"""
from __future__ import annotations

import json
from datetime import date

from shared.utils import public_wave8 as w8


# ---------------------------------------------------------------------------
# 1. OpenSanctions
# ---------------------------------------------------------------------------

_OWNERSHIP = {
    "id": "ownership-abc",
    "schema": "Ownership",
    "properties": {
        "ownerName": ["Rosneft Oil Company"],
        "assetName": ["Nord Stream 2 AG"],
        "asset": ["NE-ns2ag"],
        "percentage": ["51"],
        "role": ["majority shareholder"],
        "jurisdiction": ["CH"],
        "topics": ["sanction", "export.control", "decoration"],
        "modifiedAt": ["2026-11-02"],
        "sourceUrl": ["https://opensanctions.org/entities/ownership-abc/"],
    },
}


def test_opensanctions_ownership_becomes_one_linked_row() -> None:
    row = w8.parse_opensanctions_entity(_OWNERSHIP)
    assert row is not None
    assert row["source"] == "opensanctions"
    assert row["owner_name"] == "Rosneft Oil Company"
    assert row["subject_name"] == "Nord Stream 2 AG"
    assert row["subject_id"] == "NE-ns2ag"
    assert row["ownership_pct"] == 51.0
    assert row["control_type"] == "majority shareholder"
    assert row["observed_date"] == date(2026, 11, 2)
    # Only the risk-bearing topics survive, in the module's fixed order.
    assert row["topics"] == ["sanction", "export.control"]


def test_opensanctions_skips_entities_that_are_not_links() -> None:
    """A bare Person or Company is the thing being linked, not the link."""
    for schema in ("Person", "Company", "Address"):
        assert w8.parse_opensanctions_entity({"id": "x", "schema": schema, "properties": {"name": ["Acme"]}}) is None


def test_opensanctions_percentage_outside_0_100_is_not_stored() -> None:
    """The export sometimes carries a share count in the percentage field."""
    payload = json.loads(json.dumps(_OWNERSHIP))
    payload["properties"]["percentage"] = ["4500000"]
    assert w8.parse_opensanctions_entity(payload)["ownership_pct"] is None


def test_opensanctions_stream_skips_bad_lines_and_honours_the_cap() -> None:
    good = json.dumps(_OWNERSHIP)
    lines = ["[", "", "{not json", good + ",", json.dumps({"schema": "Person"}), good, "]"]
    assert len(w8.parse_opensanctions_bulk(lines)) == 2
    # The cap bounds a multi-gigabyte export against a 160 MiB container.
    assert len(w8.parse_opensanctions_bulk(lines, max_records=1)) == 1


def test_opensanctions_is_streamed_not_buffered() -> None:
    """The entry point must consume lazily: a caller may hand it an endless file."""
    seen = []

    def endless():
        while True:
            seen.append(1)
            yield json.dumps(_OWNERSHIP)

    first = next(w8.iter_opensanctions_owners(endless()))
    assert first["owner_name"] == "Rosneft Oil Company"
    # One record pulled, not the whole (infinite) stream.
    assert len(seen) == 1


def test_opensanctions_record_id_is_stable_and_order_independent() -> None:
    a = w8.parse_opensanctions_entity(_OWNERSHIP)["record_id"]
    b = w8.parse_opensanctions_entity(json.loads(json.dumps(_OWNERSHIP)))["record_id"]
    assert a == b, "re-running a pass must upsert, not duplicate"


# ---------------------------------------------------------------------------
# 2. UK Companies House PSC
# ---------------------------------------------------------------------------

_PSC = {
    "company_number": "02627406",
    "company_name": "VODAFONE GROUP PUBLIC LIMITED COMPANY",
    "data": {
        "name": "Mr John Smith",
        "kind": "individual-person-with-significant-control",
        "natures_of_control": ["ownership-of-shares-25-to-50-percent", "voting-rights-25-to-50-percent"],
        "country_of_residence": "England",
        "notified_on": "2026-04-06",
    },
}


def test_uk_psc_record_reads_control_and_company() -> None:
    row = w8.parse_uk_psc_record(_PSC)
    assert row is not None
    assert row["source"] == "uk_psc"
    assert row["subject_id"] == "02627406"
    assert row["owner_name"] == "Mr John Smith"
    assert row["owner_kind"] == "person"
    assert "ownership of shares 25 to 50 percent" in row["control_type"]
    assert row["jurisdiction"] == "England"
    assert row["observed_date"] == date(2026, 4, 6)


def test_uk_psc_banded_control_is_not_turned_into_a_percentage() -> None:
    """The register publishes a band and never a figure; a midpoint would be invented precision."""
    assert w8.parse_uk_psc_record(_PSC)["ownership_pct"] is None


def test_uk_psc_ceased_statements_are_history_not_control() -> None:
    ceased = json.loads(json.dumps(_PSC))
    ceased["data"]["ceased_on"] = "2026-09-01"
    assert w8.parse_uk_psc_record(ceased) is None


def test_uk_psc_snapshot_dedupes_repeated_lines() -> None:
    line = json.dumps(_PSC)
    assert len(w8.parse_uk_psc_snapshot([line, line, "garbage", ""])) == 1


# ---------------------------------------------------------------------------
# 3. Baker Hughes rigs & EIA petroleum
# ---------------------------------------------------------------------------

def test_baker_hughes_rig_count_csv() -> None:
    csv_text = "Date,Total,Oil,Gas,Offshore\n2026-12-19,589,482,103,18\n2026-12-12,585,479,102,17\n"
    pts = {(p.series, p.obs_date): p.value for p in w8.parse_baker_hughes_rigs(csv_text)}
    assert pts[("rigs:us:total", date(2026, 12, 19))] == 589
    assert pts[("rigs:us:oil", date(2026, 12, 19))] == 482
    assert pts[("rigs:us:gas", date(2026, 12, 12))] == 102
    assert pts[("rigs:us:offshore", date(2026, 12, 19))] == 18


def test_baker_hughes_tolerates_alternate_column_spellings() -> None:
    pts = w8.parse_baker_hughes_rigs("Week Ending,Oil Rigs,Gas Rigs\n12/19/2026,482,103\n")
    assert {p.series for p in pts} == {"rigs:us:oil", "rigs:us:gas"}
    assert pts[0].obs_date == date(2026, 12, 19)


def test_eia_petroleum_series_reads_the_v2_envelope() -> None:
    payload = {
        "response": {
            "data": [
                {"period": "2026-12-12", "value": "394200"},
                {"period": "2026-12-05", "value": "393100"},
                {"period": "2026-12-05", "value": "999"},
            ]
        }
    }
    pts = w8.parse_eia_petroleum_series(payload, series="spr:crude_kb")
    assert [p.value for p in pts] == [393100.0, 394200.0]
    assert all(p.series == "spr:crude_kb" for p in pts)
    assert w8.parse_eia_petroleum_series({}, series="spr:crude_kb") == []


# ---------------------------------------------------------------------------
# 4. USDA export sales & USACE locks
# ---------------------------------------------------------------------------

def test_usda_export_sales_by_commodity() -> None:
    payload = {
        "data": [
            {"commodity": "Soybeans", "weekEndingDate": "2026-12-11", "weeklyExports": "1250000", "accumulatedExports": "18400000"},
            {"commodity": "Corn", "weekEndingDate": "2026-12-11", "weeklyExports": "980000"},
            {"commodity": "Unobtainium", "weekEndingDate": "2026-12-11", "weeklyExports": "5"},
        ]
    }
    series = {p.series: p.value for p in w8.parse_usda_export_sales(payload)}
    assert series["usda_export:soybeans:net_sales"] == 1250000.0
    assert series["usda_export:soybeans:accum_exports"] == 18400000.0
    assert series["usda_export:corn:net_sales"] == 980000.0
    assert not any(s.startswith("usda_export:unobtainium") for s in series)


def test_usace_lock_queues() -> None:
    csv_text = (
        "Lock,Date,Queued_Vessels,Average_Delay_Hours\n"
        "Mel Price Lock and Dam,2026-12-19,14,6.5\n"
        "Lock 27,2026-12-19,3,1.25\n"
    )
    series = {p.series: p.value for p in w8.parse_usace_lock_queues(csv_text)}
    assert series["usace:mel_price_lock_and_dam:queue"] == 14.0
    assert series["usace:mel_price_lock_and_dam:avg_delay_hr"] == 6.5
    assert series["usace:lock_27:queue"] == 3.0


# ---------------------------------------------------------------------------
# 5. SNOTEL
# ---------------------------------------------------------------------------

def test_snotel_csv_skips_the_comment_block() -> None:
    csv_text = (
        "# This report is produced by the NRCS\n"
        "# Units: inches\n"
        "Station Name,Date,Snow Water Equivalent (in),Snow Depth (in),Percent of Median\n"
        "Blue Lakes,2026-12-19,11.4,38,112\n"
    )
    series = {p.series: p.value for p in w8.parse_snotel_csv(csv_text)}
    assert series["snotel:blue_lakes:swe_in"] == 11.4
    assert series["snotel:blue_lakes:depth_in"] == 38.0
    assert series["snotel:blue_lakes:pct_median"] == 112.0


# ---------------------------------------------------------------------------
# 6. OpenAQ v3
# ---------------------------------------------------------------------------

def test_openaq_v3_measurements() -> None:
    payload = {
        "results": [
            {"parameter": {"name": "pm25", "units": "µg/m³"}, "location": "Gary IN", "value": 18.4, "datetime": {"utc": "2026-12-19T12:00:00Z"}},
            {"parameter": {"name": "no2", "units": "µg/m³"}, "location": "Gary IN", "value": 31.0, "datetime": {"utc": "2026-12-19T12:00:00Z"}},
        ]
    }
    series = {p.series: p.value for p in w8.parse_openaq_measurements(payload)}
    assert series["openaq:pm25:gary_in"] == 18.4
    assert series["openaq:no2:gary_in"] == 31.0


def test_openaq_drops_readings_in_another_unit_rather_than_mixing_them() -> None:
    """µg/m³ and ppm differ by orders of magnitude; averaging them is nonsense."""
    payload = {
        "results": [
            {"parameter": {"name": "co", "units": "ppm"}, "location": "Gary IN", "value": 0.4, "datetime": "2026-12-19"},
            {"parameter": {"name": "pm25", "units": "µg/m³"}, "location": "Gary IN", "value": 18.4, "datetime": "2026-12-19"},
        ]
    }
    assert [p.series for p in w8.parse_openaq_measurements(payload)] == ["openaq:pm25:gary_in"]


def test_openaq_ignores_unlisted_parameters_and_negative_values() -> None:
    payload = {
        "results": [
            {"parameter": {"name": "bc"}, "location": "Gary IN", "value": 1.0, "datetime": "2026-12-19"},
            {"parameter": {"name": "pm10"}, "location": "Gary IN", "value": -3.0, "datetime": "2026-12-19"},
        ]
    }
    assert w8.parse_openaq_measurements(payload) == []


# ---------------------------------------------------------------------------
# Migration
# ---------------------------------------------------------------------------

def test_wave8_migration_creates_the_beneficial_owner_table() -> None:
    from shared.db import migrate

    step = next(m for m in migrate.MIGRATIONS if m["version"] == "0141_public_data_wave8")
    sql = step["sql"]
    assert "CREATE TABLE IF NOT EXISTS sanctions_beneficial_owners" in sql
    assert "record_id           TEXT PRIMARY KEY" in sql
    # The two readers of this table filter by ticker and by subject.
    assert "idx_beneficial_owners_ticker" in sql
    assert "idx_beneficial_owners_subject" in sql
    assert step.get("transactional") is True


def test_every_wave8_parser_handles_an_empty_answer() -> None:
    """A feed that returns nothing is a quiet day, not a crash."""
    assert w8.parse_baker_hughes_rigs("") == []
    assert w8.parse_snotel_csv("") == []
    assert w8.parse_usace_lock_queues("") == []
    assert w8.parse_usda_export_sales({}) == []
    assert w8.parse_openaq_measurements({}) == []
    assert w8.parse_opensanctions_bulk([]) == []
    assert w8.parse_uk_psc_snapshot([]) == []
