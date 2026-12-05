"""Alternative data: parsing, point-in-time storage, feed health and the rule that none of it reaches alerts or the model."""
import asyncio
import importlib.util
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from shared.utils import altdata_census as census
from shared.utils import altdata_gscpi as gscpi
from shared.utils import altdata_health as health
from shared.utils import altdata_portwatch as pw
from shared.utils.altdata_map import TOTAL, naics_for

ROOT = Path(__file__).resolve().parents[1]


def _load_job():
    spec = importlib.util.spec_from_file_location("alt_data_job", ROOT / "services" / "collector-macro" / "alt_data.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _row(code, label, *adj):
    """A Table 1 row: adjusted values sit in columns 9, 10, 12 and 13."""
    cur, prev, cur_ly, prev_ly = adj if adj else ("", "", "", "")
    return [code, label, "", "", "", "", "", "", "", cur, prev, "", cur_ly, prev_ly]


# Trimmed from rs2609.xlsx / marts_current.xlsx as read on 2 Dec 2026.
RELEASE = [
    ["", "", "Not Adjusted", "", "", "", "", "", "", "Adjusted2"],
    ["NAICS1", "Kind of Business", "9 Month Total", "", "2026", "", "", "2025", "", "2026", "", "", "2025", ""],
    ["code", "", "", "% Chg.", "Sep.3", "Aug.", "Jul.", "Sep.", "Aug.", "Sep.3", "Aug.", "Jul.", "Sep.", "Aug."],
    _row("", "Retail & food services,"),
    _row("", "total ...", "745021", "739322", "700948", "700407"),
    _row("", "Total (excl. motor vehicle & parts) ...", "605188", "599797", "564592", "564016"),
    _row("441", "Motor vehicle & parts dealers ...", "134053", "132924", "132371", "130983"),
    _row("4411, 4412", "Auto & other motor veh. dealers .", "121456", "122067", "121320", "120004"),
    _row("444", "Building material & garden eq. &"),
    _row("", "supplies dealers.....", "40028", "40345", "41818", "41077"),
    _row("4541", "Elect. shopping & m/o houses ...", "(*)", "109173", "(*)", "101279"),
    _row("4422", "Home furnishings stores ....", "(S)", "(NA)", "(S)", "(NA)"),
    _row("(*) Advance estimates are not available for this kind of business.", ""),
    _row("999", "never read", "1", "1", "1", "1"),
]


def test_retail_release_parses_wrapped_rows_preliminary_fallback_and_footnotes():
    got = {e.naics: e for e in census.parse_release(RELEASE)}
    assert got[TOTAL].sales == 745021 and got[TOTAL].estimate == "advance" and got[TOTAL].period == date(2026, 9, 1)
    assert got["444"].sales == 40028                                  # code on the first line, figures on the second
    assert got["4411,4412"].sales == 121456
    assert (got["4541"].estimate, got["4541"].period, got["4541"].sales) == ("preliminary", date(2026, 8, 1), 109173)
    assert "4422" not in got and "999" not in got
    assert got[TOTAL].yoy == pytest.approx(745021 / 700948 - 1)


def test_retail_release_without_headings_or_total_is_an_error():
    with pytest.raises(ValueError):
        census.parse_release([["a"]])
    with pytest.raises(ValueError):
        census.parse_release(RELEASE[:3])


def test_archive_listing_drops_reuploads():
    html = "".join(f'<a href="{n}">{n}</a></td><td align="right">{d} 08:00  </td>' for n, d in
                   (("rs2201.xlsx", "2022-07-15"), ("rs2609.xlsx", "2026-11-16"), ("rs1601.xls", "2016-02-12"), ("rs2608.xlsx", "2026-09-28")))
    assert [(f.name, f.file_date) for f in census.archive_files(html)] == [("rs2608.xlsx", date(2026, 9, 28)),
                                                                          ("rs2609.xlsx", date(2026, 11, 16))]


def test_sic_mapping_takes_the_most_specific_printed_category():
    assert naics_for(5912, {"446": 1, "44611": 1}) == "44611"
    assert naics_for(5912, {"456": 1}) == "456"
    assert naics_for(2834, {"446": 1}) is None and naics_for(None, {}) is None


GSCPI = "Date,46296,46327\n31-Jul-2026,0.9,1.0\n31-Aug-2026,1.1,1.2\n30-Sep-2026,1.3,1.4\n31-Oct-2026,#N/A,1.1\n"


def test_gscpi_vintages_and_changes_use_only_what_each_vintage_printed():
    points = gscpi.parse_vintages(GSCPI)
    assert {p.vintage for p in points} == {date(2026, 10, 1), date(2026, 11, 1)}
    assert not [p for p in points if p.month >= p.vintage]
    change = gscpi.changes(points)
    assert change[date(2026, 10, 1)] == pytest.approx(0.2) and change[date(2026, 11, 1)] == pytest.approx(-0.3)
    with pytest.raises(ValueError):
        gscpi.parse_vintages("<html>")


def test_gscpi_known_date_is_the_sixth_weekday():
    assert gscpi.known_date(date(2026, 11, 1)) == date(2026, 11, 9)   # 1 Nov is a Sunday
    assert gscpi.known_date(date(2026, 12, 1)) == date(2026, 12, 8)


def _payload(**over):
    a = {"portid": "chokepoint6", "portname": "Strait of Hormuz", "date": "2026-11-29", "n_total": 3, "n_tanker": 0, "capacity": 1124}
    a.update(over)
    return {"features": [{"attributes": a}]}


def test_portwatch_rows_revisions_and_error_bodies():
    rows = pw.parse_features(_payload(), "chokepoint")
    assert rows[0].obs_date == date(2026, 11, 29) and rows[0].n_total == 3 and rows[0].import_tons is None
    key = (rows[0].entity_id, rows[0].obs_date)
    assert pw.new_or_revised(rows, {}) == rows
    assert pw.new_or_revised(rows, {key: rows[0].values()}) == []
    assert pw.new_or_revised(pw.parse_features(_payload(n_total=4), "chokepoint"), {key: rows[0].values()})
    for bad in ({"error": {"code": 400}}, {}):
        with pytest.raises(ValueError):
            pw.parse_features(bad, "chokepoint")


def test_year_on_year_needs_both_windows_and_complete_days():
    end = date(2026, 11, 29)
    daily = {end - timedelta(days=i): 20.0 for i in range(28)}
    assert pw.year_on_year(daily, end) is None
    daily.update({end - timedelta(days=364 + i): 10.0 for i in range(28)})
    assert pw.year_on_year(daily, end) == pytest.approx(0.693147, rel=1e-5)
    rows = [{"obs_date": end, "n_tanker": 1}, {"obs_date": end, "n_tanker": 2}, {"obs_date": end - timedelta(days=1), "n_tanker": 5}]
    assert pw.total_by_day(rows, "n_tanker", 2) == {end: 3.0}
    assert pw.last_sunday(date(2026, 12, 2)) == date(2026, 11, 29) and pw.last_sunday(date(2026, 11, 29)) == date(2026, 11, 22)


def test_health_states():
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    assert health.assess("portwatch", now, now - timedelta(hours=1), date(2026, 11, 29)).status == "ok"
    assert health.assess("portwatch", now, now - timedelta(hours=1), date(2026, 11, 1)).status == "stale"
    assert health.assess("portwatch", now, now - timedelta(hours=50), date(2026, 11, 29)).status == "failing"
    assert health.assess("gscpi", now, None, None, "HTTP 500").status == "failing"
    assert health.assess("gscpi", now, None, None).status == "never"
    assert health.assess("portwatch", now, None, None, enabled=False).status == "off"


class FakeDB:
    def __init__(self, answers=()):
        self.answers = list(answers)
        self.executed, self.many = [], []

    async def query(self, sql, *params):
        for needle, rows in self.answers:
            if needle in sql:
                return rows
        return []

    async def execute(self, sql, *params):
        self.executed.append((sql, params))

    async def execute_many(self, sql, rows):
        self.many.append((sql, rows))


def test_a_failed_feed_is_logged_as_failed_and_a_good_one_as_ok():
    job = _load_job()

    async def boom(session, db, today):
        raise RuntimeError("HTTP 503")

    async def fine(session, db, today):
        return 3, date(2026, 11, 29), "stamp"

    db = FakeDB()
    assert asyncio.run(job.run_feed("gscpi", boom, None, db)) is False
    assert asyncio.run(job.run_feed("gscpi", fine, None, db)) is True
    assert [p[1] for _, p in db.executed] == [False, True]
    assert db.executed[0][1][2] == 0 and "503" in db.executed[0][1][4]


def test_retail_features_are_dated_when_the_release_became_known():
    job = _load_job()
    db = FakeDB([("company_profile", [{"ticker": "HD", "sic": 5211}, {"ticker": "XYZ", "sic": 5912}])])
    asyncio.run(job._retail_features(db, census.parse_release(RELEASE), date(2026, 10, 15)))
    (_, rows), = db.many
    assert [(r[0], r[1], r[2]) for r in rows] == [("HD", date(2026, 10, 15), "alt_retail_rel_yoy")]
    assert rows[0][3] == pytest.approx((40028 / 41818 - 1) - (745021 / 700948 - 1))


class _Response:
    def __init__(self, body):
        self.status, self.headers, self._body = 200, {}, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, content_type=None):
        return self._body


class _Session:
    def __init__(self, bodies):
        self.bodies, self.calls = list(bodies), []

    def get(self, url, params=None):
        self.calls.append((url, params))
        return _Response(self.bodies.pop(0))


def test_portwatch_unchanged_source_is_not_downloaded_again():
    job = _load_job()
    job.REQUEST_PAUSE_SEC = 0
    meta = {"editingInfo": {"dataLastEditDate": 7}}
    db = FakeDB([("altdata_fetch_log", [{"detail": "edited 7/7"}]), ("max(obs_date)", [{"d": date(2026, 11, 29)}])])
    session = _Session([meta, meta])
    added, newest, _ = asyncio.run(job.sync_portwatch(session, db, date(2026, 12, 3)))
    assert (added, newest, len(session.calls)) == (0, date(2026, 11, 29), 2) and not db.many


def test_portwatch_empty_first_load_is_a_failure_and_us_ports_only():
    job = _load_job()
    with pytest.raises(RuntimeError):
        asyncio.run(job._pull(_Session([{"features": []}]), FakeDB(), "chokepoint", date(2019, 1, 1), True))
    where = job._where("port", date(2026, 1, 1))
    assert "port664" in where and where.count("'port") == 15


@pytest.mark.parametrize("path", ["services/collector-macro/alt_data.py", "services/collector-macro/alt_wiki.py",
                                  "services/collector-macro/alt_keyed.py", "services/collector-macro/alt_series.py",
                                  "services/collector-macro/alt_publishers.py", "shared/utils/altdata_portwatch.py",
                                  "shared/utils/altdata_census.py", "shared/utils/altdata_gscpi.py"])
def test_alternative_data_publishes_nothing_and_is_not_in_the_live_model(path):
    text = (ROOT / path).read_text(encoding="utf-8")
    # Since 3 Dec 2026 notable readings are published, by alt_events.py alone, as context-only events (tested below); the feeds themselves
    # still publish nothing.
    for forbidden in ("SentinelProducer", "Topics.", "RawEvent", "correlation"):
        assert forbidden not in text
    from shared.utils.factor_model import FEATURES
    from shared.utils.stock_features import REGISTRY
    names = json.dumps([str(f) for f in list(FEATURES) + list(REGISTRY)])
    assert "alt_retail" not in names and "alt_transit" not in names and "alt_wiki" not in names


def test_registered_statistics():
    import numpy as np

    from shared.utils import altdata_study as st
    assert list(st.ranks(np.array([3.0, 1.0, 3.0]))) == [1.5, 0.0, 1.5]
    x = np.arange(60.0)
    assert st.rank_corr(x, x ** 3) == pytest.approx(1.0) and st.rank_corr(x, np.ones(60)) is None
    assert np.abs(st.residual(2 * x, [x])).max() < 1e-9
    noise = np.random.default_rng(0).normal(0, 1, 200)
    assert st.slope_nw(0.5 * noise + np.random.default_rng(1).normal(0, 1, 200), noise)["t"] > 4
    assert st.slope_clustered(noise, noise, np.zeros(200), list(range(200)))["slope"] == pytest.approx(1.0)
    assert st.expanding_z([1.0, 2.0, 100.0], 2) == [None, None, pytest.approx((100 - 1.5) / np.std([1, 2], ddof=1))]
    assert st.verdict(0.03, 2.7, [0.01, 0.02], 1, 40, 30, 0.02)["passed"]
    assert not st.verdict(-0.05, -4.0, [-0.1, -0.1], 1, 40)["passed"]      # significant, wrong sign: reported, not passed
    assert not st.verdict(0.03, 2.7, [-0.01, 0.07], 1, 40)["passed"]


def test_dashboard_traffic_summary_and_route_is_registered():
    from services.api_gateway.routes.alt_data import NOTES, traffic
    end = date(2026, 11, 29)
    rows = [{"entity_id": "c6", "name": "Hormuz", "obs_date": end - timedelta(days=i), "n_total": 3} for i in range(28)]
    rows += [{"entity_id": "c6", "name": "Hormuz", "obs_date": end - timedelta(days=364 + i), "n_total": 30} for i in range(28)]
    rows += [{"entity_id": "c1", "name": "Suez", "obs_date": end, "n_total": 40}]       # too few days: left out, not averaged
    (got,) = traffic(rows, "n_total")
    assert got.name == "Hormuz" and got.per_day == 3 and got.yoy_pct == pytest.approx(-90.0)
    assert "not credit or debit card data" in NOTES["census_retail"]
    assert "alt_data.router" in (ROOT / "services" / "api_gateway" / "routes" / "main.py").read_text(encoding="utf-8")


@pytest.mark.parametrize("namespace", ["http://schemas.openxmlformats.org/spreadsheetml/2006/main", "http://purl.oclc.org/ooxml/spreadsheetml/main"])
def test_both_spreadsheet_dialects_are_read(namespace):
    import io
    import zipfile

    from shared.utils.xlsx_lite import read_rows
    blob = io.BytesIO()
    with zipfile.ZipFile(blob, "w") as z:
        z.writestr("xl/sharedStrings.xml", f'<sst xmlns="{namespace}"><si><t>NAICS</t></si></sst>')
        z.writestr("xl/worksheets/sheet1.xml",
                   f'<worksheet xmlns="{namespace}"><sheetData><row><c r="A1" t="s"><v>0</v></c><c r="B1"><v>7</v></c></row></sheetData></worksheet>')
    assert read_rows(blob.getvalue()) == [["NAICS", "7"]]


def _load_macro(name):
    spec = importlib.util.spec_from_file_location(f"alt_{name}", ROOT / "services" / "collector-macro" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_wikidata_mapping_drops_ended_and_ambiguous_listings():
    from shared.utils import altdata_wiki as wiki

    def b(t, a, end=None):
        row = {"ticker": {"value": t}, "article": {"value": f"https://en.wikipedia.org/wiki/{a}"}}
        return {**row, "end": {"value": end}} if end else row

    payload = {"results": {"bindings": [b("DG", "Dollar_General"), b("OLD", "Gone", "2020"), b("TI", "A"), b("TI", "B"),
                                        b("BRK-B", "Berkshire%27s"), b("123", "Nope")]}}
    assert wiki.parse_mapping(payload) == {"DG": "Dollar_General", "BRK.B": "Berkshire's"}


def test_attention_signal_uses_only_the_days_up_to_its_end():
    from shared.utils import altdata_wiki as wiki
    end = date(2026, 11, 25)
    views = {end - timedelta(days=i): (200 if i < 7 else 100) for i in range(63)}
    base = wiki.attention(views, end)
    assert base == pytest.approx(0.688184, rel=1e-4)
    views[end + timedelta(days=1)] = 10_000_000
    assert wiki.attention(views, end) == base
    assert wiki.attention({d: 3 for d in views}, end) is None and wiki.attention({end: 100}, end) is None
    assert wiki.last_wednesday(date(2026, 11, 27)) == end and wiki.last_wednesday(end) == end


def test_keyed_feeds_make_no_request_without_a_key(monkeypatch):
    from shared.utils import altdata_keyed as keyed
    job = _load_macro("alt_keyed")
    for env in keyed.KEY_ENV.values():
        monkeypatch.setenv(env, "your_key_here")
    assert job.active_feeds() == {}
    monkeypatch.setenv(keyed.FIRMS_KEY_ENV, "abc123")
    assert list(job.active_feeds()) == ["nasa_fires"]
    from services.api_gateway.routes.alt_data import off_reason
    assert "CENSUS_API_KEY" in off_reason("census_ports") and off_reason("nasa_fires") == "" and off_reason("gscpi") == ""
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    assert health.assess("census_ports", now, None, None, None, False, off_reason("census_ports")).status == "off"


def test_keyed_parsers_refuse_anything_that_is_not_their_table():
    from shared.utils import altdata_keyed as keyed
    payload = [["PORT", "PORT_NAME", "I_COMMODITY", "GEN_VAL_MO", "VES_WGT_MO"], ["2704", "LOS ANGELES, CA", "85", "100", "7"],
               ["-", "TOTAL", "85", "1", "1"], ["2704", "LOS ANGELES, CA", "-", "1", "1"]]
    (row,) = keyed.parse_port_imports(payload, date(2026, 9, 1))
    assert (row.port, row.hs2, row.value_usd, row.vessel_kg) == ("2704", "85", 100, 7)
    fires = keyed.parse_fires("latitude,longitude,acq_date,frp\n1,2,2026-12-01,3.5\n1,2,2026-12-01,1.5\n")
    assert fires == {date(2026, 12, 1): (2, 5.0)}
    assert keyed.parse_fires("latitude,longitude,acq_date,frp\n") == {}
    for bad in ("Invalid MAP_KEY.", ""):
        with pytest.raises(ValueError):
            keyed.parse_fires(bad)
    with pytest.raises(ValueError):
        keyed.parse_port_imports([["PORT"]], date(2026, 9, 1))


def test_a_failure_message_never_carries_the_key():
    from shared.utils.altdata_feed import run_feed

    async def boom(session, db, today):
        raise RuntimeError("GET https://host/api/area/csv/SECRETKEY/x failed")

    db = FakeDB()
    assert asyncio.run(run_feed("nasa_fires", boom, None, db, secrets=["SECRETKEY"])) is False
    assert "SECRETKEY" not in str(db.executed) and "***" in db.executed[0][1][4]


def test_a_throttled_wikipedia_pass_stops_and_is_not_called_a_success(monkeypatch):
    job = _load_macro("alt_wiki")
    monkeypatch.setattr(job, "pause_seconds", lambda: 0)
    monkeypatch.setattr(job, "MAX_RETRY_AFTER_SEC", 0)
    db = FakeDB([("SELECT 1 FROM wiki_articles", [{"x": 1}]),
                 ("missing <", [{"ticker": f"T{i}", "article": "A", "last_day": None} for i in range(9)])])

    async def throttled(session, article, start, end):
        return 429, [], 1.0

    monkeypatch.setattr(job, "fetch_views", throttled)
    with pytest.raises(RuntimeError, match="throttled"):
        asyncio.run(job.sync_wiki(None, db, date(2026, 12, 3)))
    monkeypatch.delenv("WIKIMEDIA_CONTACT", raising=False)
    assert "(" not in job.user_agent()


def test_one_lost_wikipedia_request_costs_one_article_not_the_pass(monkeypatch):
    job = _load_macro("alt_wiki")
    monkeypatch.setattr(job, "pause_seconds", lambda: 0)
    monkeypatch.setattr(job, "LOST_PAUSE_SEC", 0)
    db = FakeDB([("SELECT 1 FROM wiki_articles", [{"x": 1}]),
                 ("missing <", [{"ticker": f"T{i}", "article": f"A{i}", "last_day": None} for i in range(4)])])
    seen = []

    async def flaky(session, article, start, end):
        seen.append(article)
        if article == "A1":
            raise OSError("name resolution")
        return 200, [(date(2026, 12, 1), 5)], 0.0

    monkeypatch.setattr(job, "fetch_views", flaky)
    with pytest.raises(RuntimeError, match="1 article requests failed"):
        asyncio.run(job.sync_wiki(None, db, date(2026, 12, 3)))
    assert seen == ["A0", "A1", "A2", "A3"] and len(db.many) == 3

    async def dead(session, article, start, end):
        seen.append(article)
        raise OSError("down")

    monkeypatch.setattr(job, "MAX_LOST_IN_A_ROW", 2)
    monkeypatch.setattr(job, "fetch_views", dead)
    seen.clear()
    with pytest.raises(RuntimeError, match="in a row"):
        asyncio.run(job.sync_wiki(None, db, date(2026, 12, 3)))
    assert len(seen) == 2


def test_series_parsers_refuse_other_pages():
    from shared.utils import altdata_series as s
    assert s.parse_npm({"downloads": [{"day": "2026-12-01", "downloads": 5}]}, "MDB")[0].value == 5
    indeed = s.parse_indeed("date,jobcountry,indeed_job_postings_index_SA,indeed_job_postings_index_NSA,variable\n2026-11-13,US,93.29,97.27,new postings\n")
    assert (indeed[0].series, indeed[0].value) == ("new_postings", 93.29)
    assert s.parse_bts([{"date": "2026-10-01T00:00:00.000", "measure": "Trucks", "total": "10"}])[0].series == "trucks"
    drought = s.parse_drought("MapDate,AreaOfInterest,None,D0,D1,D2,D3,D4\r\n20261201,CONUS,41.85,58.15,37.83,17.76,8.16,2.88\r\n")
    assert {p.series: p.value for p in drought}["D2"] == 17.76 and drought[0].obs_date == date(2026, 12, 1)
    for bad in (lambda: s.parse_npm({"error": "x"}, "MDB"), lambda: s.parse_indeed("<html>"), lambda: s.parse_bts([]),
                lambda: s.parse_drought("<html>")):
        with pytest.raises(ValueError):
            bad()


def test_series_storage_keeps_revisions_and_skips_unchanged_values():
    from shared.utils.altdata_series import Point
    job = _load_macro("alt_series")
    db = FakeDB([("FROM alt_series", [{"series": "D2", "obs_date": date(2026, 12, 1), "value": 17.0}])])
    points = [Point(series="D2", obs_date=date(2026, 12, 1), value=17.0), Point(series="D2", obs_date=date(2026, 11, 24), value=18.0)]
    assert asyncio.run(job.store(db, "drought", points, False)) == 1
    points[0].value = 16.0
    assert asyncio.run(job.store(db, "drought", points, False)) == 2


def test_publisher_values_and_comparison():
    from shared.utils import altdata_publishers as pub
    payload = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [{"seriesID": "LNS14000000", "data": [
        {"year": "2026", "period": "M10", "value": "4.2"}, {"year": "2026", "period": "M13", "value": "4.1"},
        {"year": "2025", "period": "M10", "value": "-"}]}]}}
    values = pub.parse_bls(payload)
    assert [(v.series, v.period, v.value) for v in values] == [("UNRATE", date(2026, 10, 1), 4.2)]
    (c,) = pub.compare(values, {("UNRATE", date(2026, 10, 1)): 4.2})
    assert (c.compared, c.agreeing) == (1, 1)
    assert pub.parse_effr({"refRates": [{"effectiveDate": "2026-12-02", "targetRateTo": 4.0}]})[0].value == 4.0
    for bad in ({"status": "REQUEST_NOT_PROCESSED"}, {"status": "REQUEST_SUCCEEDED", "Results": {"series": []}}):
        with pytest.raises(ValueError):
            pub.parse_bls(bad)


def _traffic_rows(now, ago, end=date(2026, 11, 29)):
    rows = [{"entity_id": "chokepoint6", "name": "Strait of Hormuz", "obs_date": end - timedelta(days=i), "n_total": now} for i in range(28)]
    return rows + [{"entity_id": "chokepoint6", "name": "Strait of Hormuz", "obs_date": end - timedelta(days=364 + i), "n_total": ago} for i in range(28)]


def test_context_events_carry_no_score_and_are_stable():
    from shared.utils import altdata_events as ae
    today = date(2026, 12, 3)
    (e,) = ae.chokepoint_events(_traffic_rows(3, 30), today)
    assert e.anomaly_score == 0.0 and "context_only" in e.tags and "-90%" in e.headline
    assert ae.chokepoint_events(_traffic_rows(3, 30), today)[0].event_id == e.event_id
    assert ae.chokepoint_events(_traffic_rows(29, 30), today) == [] and ae.chokepoint_events(_traffic_rows(3, 30), date(2027, 3, 1)) == []
    hot = [{"ticker": f"T{i}", "value": 2.0 + i, "day": today} for i in range(5)] + [{"ticker": "Q", "value": 0.1, "day": today}]
    assert [x.primary_entity.id for x in ae.attention_events(hot, today)] == ["T4", "T3", "T2"]
    pressure = [{"vintage": date(2026, 11, 1), "month": date(2026, m, 1), "value": v} for m, v in ((9, 1.0), (10, 1.26))]
    assert "+1.26" in ae.pressure_events(pressure, today)[0].headline


def test_context_events_reach_no_alert_path_and_no_model():
    from shared.models.events import CONTEXT_ONLY_TYPES, Domain, EventType, EVENT_TYPE_TO_DOMAIN
    from shared.utils.evidence_fusion import EVIDENCE_EVENT_TYPES
    assert EventType.ALT_DATA_READING.value in CONTEXT_ONLY_TYPES
    assert EVENT_TYPE_TO_DOMAIN[EventType.ALT_DATA_READING] == Domain.OTHER
    assert "alt_data_reading" not in EVIDENCE_EVENT_TYPES
    correlation = (ROOT / "services/correlation/main.py").read_text(encoding="utf-8")
    parsed = correlation.index("event = NormalizedEvent(**raw_data)")
    assert 0 < correlation.index("if event.type.value in CONTEXT_ONLY_TYPES", parsed) < correlation.index("all_events.append(event)", parsed)
    assert "alt_data_reading" not in correlation
    agents = (ROOT / "services/agents/base.py").read_text(encoding="utf-8")
    assert "str(etype_raw) in CONTEXT_ONLY_TYPES" in agents
    from services.enrichment.enrichers.tradfi import PASSTHROUGH_SOURCES
    assert "altdata" in PASSTHROUGH_SOURCES


def test_each_reading_is_published_once_and_only_marked_after_the_send(monkeypatch):
    job = _load_macro("alt_events")
    from shared.utils import altdata_events as ae
    event = ae.chokepoint_events(_traffic_rows(3, 30), date(2026, 12, 3))[0]

    async def one(db, today):
        return [event]

    monkeypatch.setattr(job, "candidates", one)

    class Raw:
        def __init__(self):
            self.sent = set()

        async def sismember(self, key, v):
            return v in self.sent

        async def sadd(self, key, v):
            self.sent.add(v)

        async def expire(self, key, ttl):
            return True

    class Producer:
        def __init__(self, fail):
            self.fail, self.messages = fail, []

        async def send(self, topic, message, key=None):
            if self.fail:
                raise RuntimeError("broker down")
            self.messages.append(message)

    raw = Raw()
    with pytest.raises(RuntimeError):
        asyncio.run(job.publish_new(None, raw, Producer(True), date(2026, 12, 3)))
    assert not raw.sent
    good = Producer(False)
    assert asyncio.run(job.publish_new(None, raw, good, date(2026, 12, 3))) == 1
    assert asyncio.run(job.publish_new(None, raw, good, date(2026, 12, 3))) == 0
    assert good.messages[0]["type"] == "alt_data_reading"                 # what the agents drop it by
    assert good.messages[0]["source"] == "altdata" and good.messages[0]["raw_payload"]["normalized_event"]["type"] == "alt_data_reading"


def test_case_file_marks_alternative_figures_as_not_predictive():
    from shared.utils import altdata_context as ac
    from shared.utils import case_file as cf
    case = cf.build("WMT", context=[(ac.describe("alt_wiki_attention", 0.7), 0.7, "2026-12-03")])
    (fact,) = case["facts"]
    assert fact["kind"] == "context" and "did not predict returns" in fact["text"] and "2.0x" in fact["text"]


def test_drought_keeps_the_contiguous_states_only():
    from shared.utils.altdata_series import parse_drought
    text = "MapDate,AreaOfInterest,None,D0,D1,D2,D3,D4\n20261201,CONUS,41,58,37,17.76,8,2\n20261201,Total,51,48,31,14.85,6,2\n"
    points = parse_drought(text)
    assert len(points) == 5 and {p.series: p.value for p in points}["D2"] == 17.76


def test_npm_stops_at_the_first_slow_down_request(monkeypatch):
    job = _load_macro("alt_series")
    monkeypatch.setattr(job, "NPM_PAUSE_SEC", 0)
    calls = []

    async def limited(session, url, params=None):
        calls.append(url)
        raise RuntimeError("HTTP 429 from x")

    monkeypatch.setattr(job, "_json", limited)
    with pytest.raises(RuntimeError, match="13 package"):
        asyncio.run(job.sync_npm(None, FakeDB(), date(2026, 12, 3)))
    assert len(calls) == 1


def test_the_gscpi_heading_may_be_a_day_number_or_a_date():
    """4 Dec 2026: the posted file changed its vintage headings from Excel day numbers to dates and the feed failed."""
    from shared.utils import altdata_gscpi as g

    points = g.parse_vintages("Date,11/1/2026,12/1/2026\n31-Oct-26,1.26,1.24\n30-Nov-26,#N/A,1.08\n")
    assert {(p.vintage.isoformat(), p.month.isoformat()) for p in points} == {
        ("2026-11-01", "2026-10-01"), ("2026-12-01", "2026-10-01"), ("2026-12-01", "2026-11-01")}


def test_a_port_without_a_name_keeps_its_figures():
    from shared.utils import altdata_keyed as k

    rows = k.parse_port_imports([["PORT", "PORT_NAME", "I_COMMODITY", "GEN_VAL_MO", "VES_WGT_MO"], ["1791", None, "09", "5491", "0"]],
                                date(2026, 9, 1))
    assert rows[0].port_name == "unnamed port 1791" and rows[0].value_usd == 5491


def test_a_stopped_satellite_feed_is_an_error_not_a_quiet_sky(monkeypatch):
    """4 Dec 2026: Suomi NPP's feed had ended on 2 November and answered with empty tables, stored as zero fires."""
    job = _load_macro("alt_keyed")
    monkeypatch.setenv(job.keyed.FIRMS_KEY_ENV, "abc123")
    asked = []

    class _Resp:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def text(self):
            return "data_id,min_date,max_date\nVIIRS_NOAA20_NRT,2026-09-01,2026-11-02\n"

    class _Session:
        def get(self, url, **kw):
            asked.append(url)
            return _Resp()

    with pytest.raises(RuntimeError, match="not read as zero fires"):
        asyncio.run(job.sync_fires(_Session(), None, date(2026, 12, 4)))
    assert len(asked) == 1
    with pytest.raises(ValueError):
        job.keyed.newest_available("Invalid MAP_KEY.", job.FIRMS_PRODUCT)
