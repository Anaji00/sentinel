"""The registered tests of the alternative-data features (reports/Alternative data pre-registration - 2 Dec.md). Reads the database, writes
nothing to it. Prices are loaded a few tickers at a time. `--test e` runs the Wikipedia attention test (Amendment 2) alone,
`--test series` the four of Amendment 3.

    docker run --rm --memory 1g --network sentinel-network --env-file .env -v <repo>/shared:/app/shared:ro -v <repo>/scripts:/app/scripts:ro \
        -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/study_altdata.py
"""
import asyncio
import bisect
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils import altdata_gscpi as gscpi  # noqa: E402
from shared.utils.altdata_series import FARM, NPM_PACKAGES, TRUCK_RAIL  # noqa: E402
from shared.utils import altdata_portwatch as pw  # noqa: E402
from shared.utils import altdata_study as st  # noqa: E402
from shared.utils import altdata_wiki as wiki  # noqa: E402
from shared.utils.altdata_map import SHIPPING_GROUPS, SIC_TO_NAICS, TOTAL, US_PORTS, naics_for  # noqa: E402

HOLD, MIN_PRICE, MIN_DOLLAR_VOLUME = 21, 3.0, 2e6
FIRST_BAR = date(2018, 12, 1)
CHUNK = 20


async def load_bars(db, tickers):
    out = {}
    for i in range(0, len(tickers), CHUNK):
        rows = await db.query("SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2 "
                              "ORDER BY ticker, day", tickers[i:i + CHUNK], FIRST_BAR)
        for r in rows:
            out.setdefault(r["ticker"], ([], [], []))
            days, close, volume = out[r["ticker"]]
            days.append(r["day"])
            close.append(float(r["close"]))
            volume.append(float(r["volume"] or 0.0))
    return out


class Calendar:
    def __init__(self, days):
        self.days = days

    def on_or_after(self, d):
        i = bisect.bisect_left(self.days, d)
        return i if i < len(self.days) else None


def at(series, day):
    days = series[0]
    i = bisect.bisect_left(days, day)
    return i if i < len(days) and days[i] == day else None


def liquid(series, i):
    if i < 63 or series[1][i] < MIN_PRICE:
        return False
    return float(np.median([c * v for c, v in zip(series[1][i - 63:i], series[2][i - 63:i])])) >= MIN_DOLLAR_VOLUME


def ret(series, a, b):
    i, j = at(series, a), at(series, b)
    return series[1][j] / series[1][i] - 1.0 if i is not None and j is not None else None


def universe_return(bars, tickers, a, b, min_names=20):
    """Equal-weight return of the liquid names from session a to session b."""
    out = []
    for t in tickers:
        s = bars.get(t)
        if s is None:
            continue
        i = at(s, a)
        r = ret(s, a, b)
        if i is not None and r is not None and liquid(s, i):
            out.append(r)
    return float(np.mean(out)) if len(out) >= min_names else None


def halves(values):
    mid = len(values) // 2
    return values[:mid], values[mid:]


async def test_a(db, bars, cal, firms):
    releases = {}
    for r in await db.query("SELECT release_period, naics, sales, sales_year_ago, published_at FROM census_retail_releases"):
        releases.setdefault((r["release_period"], r["published_at"]), {})[r["naics"]] = r["sales"] / r["sales_year_ago"] - 1.0
    ics, raw_ics, spreads, names = [], [], [], []
    for (_, published), yoy in sorted(releases.items()):
        e = cal.on_or_after(published + timedelta(days=1))
        if e is None or e + HOLD >= len(cal.days) or TOTAL not in yoy:
            continue
        entry, exit_ = cal.days[e], cal.days[e + HOLD]
        signal, outcome, r21, mom = [], [], [], []
        for ticker, sic in firms.items():
            code, s = naics_for(sic, yoy), bars.get(ticker)
            if code is None or s is None:
                continue
            i, r = at(s, entry), ret(s, entry, exit_)
            if i is None or r is None or i < 252 or not liquid(s, i):
                continue
            signal.append(yoy[code] - yoy[TOTAL])
            outcome.append(r)
            r21.append(s[1][i] / s[1][i - 21] - 1.0)
            mom.append(s[1][i - 21] / s[1][i - 252] - 1.0)
        if len(signal) < 50 or len(set(signal)) < 5:
            continue
        signal, outcome = np.array(signal), np.array(outcome)
        outcome = outcome - outcome.mean()
        ic = st.rank_corr(signal, st.residual(outcome, [np.array(r21), np.array(mom)]))
        order = np.argsort(signal, kind="stable")
        third = len(order) // 3
        ics.append(ic)
        raw_ics.append(st.rank_corr(signal, outcome))
        spreads.append(float(outcome[order[-third:]].mean() - outcome[order[:third]].mean()) * 100)
        names.append(len(signal))
    main = st.mean_nw(ics)
    h = [float(np.mean(x)) for x in halves(ics)]
    return {"test": "T-A census retail -> retail stocks", "mean_ic": main["mean"], "t": main["t"], "releases": main["n"], "halves": h,
            "detectable_ic": st.T_BAR * main["se"], "raw_ic": float(np.mean(raw_ics)), "raw_t": st.mean_nw(raw_ics)["t"],
            "spread_pct": float(np.mean(spreads)), "spread_t": st.mean_nw(spreads)["t"], "median_names": float(np.median(names)),
            **st.verdict(main["mean"], main["t"], h, 1, main["n"], 30, 0.02)}


async def chokepoint_rows(db):
    return await db.query("SELECT DISTINCT ON (entity_id, obs_date) obs_date, n_tanker, n_dry_bulk, n_container FROM portwatch_daily "
                          "WHERE kind = 'chokepoint' ORDER BY entity_id, obs_date, first_seen_at DESC")


async def test_b(db, bars, cal):
    rows = await chokepoint_rows(db)
    fields = {"tanker": "n_tanker", "dry_bulk": "n_dry_bulk", "container": "n_container"}
    newest = max(r["obs_date"] for r in rows)
    spy = bars["SPY"]
    sample = []
    for group, tickers in SHIPPING_GROUPS.items():
        daily = pw.total_by_day(rows, fields[group], 28)
        weeks, raw = [], []
        wednesday = date(2020, 1, 1)
        while pw.last_sunday(wednesday - timedelta(days=1)) <= newest:
            value = pw.year_on_year(daily, pw.last_sunday(wednesday - timedelta(days=1)))
            if value is not None:
                weeks.append(wednesday)
                raw.append(value)
            wednesday += timedelta(days=7)
        for week, z in zip(weeks, st.expanding_z(raw, 52)):
            e, x = cal.on_or_after(week), cal.on_or_after(week + timedelta(days=7))
            if z is None or e is None or x is None or e < HOLD:
                continue
            entry, exit_, prior = cal.days[e], cal.days[x], cal.days[e - HOLD]

            def excess(a, b):
                rs = [r for r in (ret(bars[t], a, b) for t in tickers if t in bars) if r is not None]
                return float(np.mean(rs)) - ret(spy, a, b) if rs else None

            y, control = excess(entry, exit_), excess(prior, entry)
            if y is not None and control is not None:
                sample.append((week, z, y, control))
    sample.sort(key=lambda s: s[0])
    weeks = sorted({s[0] for s in sample})
    middle = weeks[len(weeks) // 2]

    def fit(part):
        return st.slope_clustered([s[2] for s in part], [s[1] for s in part], [s[3] for s in part], [s[0] for s in part])

    main = fit(sample)
    h = [fit([s for s in sample if s[0] < middle])["slope"], fit([s for s in sample if s[0] >= middle])["slope"]]
    return {"test": "T-B chokepoint transits -> shipping stocks (revised data)", "slope_pct_per_sd": main["slope"] * 100, "t": main["t"],
            "rows": main["n"], "weeks": main["clusters"], "halves": [v * 100 for v in h], "detectable_pct": st.T_BAR * main["se"] * 100,
            "first": str(weeks[0]), "last": str(weeks[-1]), **st.verdict(main["slope"], main["t"], h, 1, main["clusters"])}


def time_series(name, pairs, sign, bars, cal, retailers, min_n=0, t_bar=st.T_BAR, min_names=20):
    """pairs: (known date, signal). Outcome: the retail universe against SPY over the next HOLD sessions."""
    spy = bars["SPY"]
    x, y = [], []
    for known, signal in pairs:
        e = cal.on_or_after(known)
        if e is None or e + HOLD >= len(cal.days):
            continue
        entry, exit_ = cal.days[e], cal.days[e + HOLD]
        u = universe_return(bars, retailers, entry, exit_, min_names)
        if u is not None:
            x.append(signal)
            y.append(u - ret(spy, entry, exit_))
    main = st.slope_nw(y, x)
    (x1, x2), (y1, y2) = halves(x), halves(y)
    h = [st.slope_nw(y1, x1)["slope"], st.slope_nw(y2, x2)["slope"]]
    sd = float(np.std(x, ddof=1))
    return {"test": name, "pct_per_sd": main["slope"] * sd * 100, "t": main["t"], "n": main["n"], "halves_pct": [v * sd * 100 for v in h],
            "detectable_pct": t_bar * main["se"] * sd * 100, **st.verdict(main["slope"], main["t"], h, sign, main["n"], min_n, t_bar=t_bar)}


async def test_e(db):
    tickers = [r["ticker"] for r in await db.query("SELECT ticker FROM wiki_articles ORDER BY rank")]
    bars = await load_bars(db, sorted(set(tickers) | {"SPY"}))
    views = {}
    for i in range(0, len(tickers), CHUNK):
        for r in await db.query("SELECT ticker, day, views FROM wiki_pageviews_daily WHERE ticker = ANY($1::text[])", tickers[i:i + CHUNK]):
            views.setdefault(r["ticker"], {})[r["day"]] = r["views"]
    sessions = bars["SPY"][0]
    ics, raw_ics, spreads, names = [], [], [], []
    friday = date(2020, 1, 3)
    while friday + timedelta(days=7) <= sessions[-1]:
        entry = sessions[bisect.bisect_right(sessions, friday) - 1]
        exit_ = sessions[bisect.bisect_right(sessions, friday + timedelta(days=7)) - 1]
        end = friday - timedelta(days=2)
        friday += timedelta(days=7)
        signal, outcome, r5, mom, volume = [], [], [], [], []
        for t in tickers:
            s, v = bars.get(t), views.get(t)
            if s is None or v is None:
                continue
            i, r = at(s, entry), ret(s, entry, exit_)
            if i is None or r is None or i < 252 or s[1][i] < 5.0:
                continue
            dollars = [c * q for c, q in zip(s[1][i - 62:i + 1], s[2][i - 62:i + 1])]
            median = float(np.median(dollars))
            if median < 5e6:
                continue
            a = wiki.attention(v, end)
            if a is None:
                continue
            signal.append(a)
            outcome.append(r)
            r5.append(s[1][i] / s[1][i - 5] - 1.0)
            mom.append(s[1][i - 21] / s[1][i - 252] - 1.0)
            volume.append(float(np.mean(dollars[-5:])) / median)
        if len(signal) < 100:
            continue
        signal, outcome = np.array(signal), np.array(outcome)
        outcome = outcome - outcome.mean()
        left = st.residual(outcome, [np.array(r5), np.array(mom), np.array(volume)])
        order = np.argsort(signal, kind="stable")
        tenth = len(order) // 10
        ics.append(st.rank_corr(signal, left))
        raw_ics.append(st.rank_corr(signal, outcome))
        spreads.append(float(left[order[-tenth:]].mean() - left[order[:tenth]].mean()) * 100)
        names.append(len(signal))
    main_ = st.mean_nw(ics)
    h = [float(np.mean(x)) for x in halves(ics)]
    spread = float(np.mean(spreads))
    out = st.verdict(main_["mean"], main_["t"], h, 1, main_["n"], 0, 0.01, t_bar=2.8)
    out["checks"]["spread_after_cost"] = spread >= 0.20
    out["passed"] = all(out["checks"].values())
    return {"test": "T-E Wikipedia attention -> next week", "mean_ic": main_["mean"], "t": main_["t"], "weeks": main_["n"], "halves": h,
            "detectable_ic": 2.8 * main_["se"], "raw_ic": float(np.mean(raw_ics)), "raw_t": st.mean_nw(raw_ics)["t"],
            "spread_pct_week": spread, "spread_t": st.mean_nw(spreads)["t"], "median_names": float(np.median(names)),
            "companies_with_views": len(views), **out}


SERIES_BAR = 2.9


async def series_values(db, feed, series):
    return {r["obs_date"]: float(r["value"]) for r in await db.query(
        "SELECT DISTINCT ON (obs_date) obs_date, value FROM alt_series WHERE feed = $1 AND series = $2 ORDER BY obs_date, first_seen_at DESC",
        feed, series)}


def fridays(first, sessions):
    """(decision Friday, entry session, exit session) for every week that has finished."""
    d = first
    while d + timedelta(days=7) <= sessions[-1]:
        yield d, sessions[bisect.bisect_right(sessions, d) - 1], sessions[bisect.bisect_right(sessions, d + timedelta(days=7)) - 1]
        d += timedelta(days=7)


async def test_f(db, bars, cal):
    daily = {t: await series_values(db, "npm", t) for t in NPM_PACKAGES}
    ics, names = [], []
    for friday, entry, exit_ in fridays(date(2021, 1, 1), cal.days):
        signal, outcome, r5, mom = [], [], [], []
        for t, values in daily.items():
            s = bars.get(t)
            value = pw.year_on_year(values, friday - timedelta(days=2))
            if s is None or value is None:
                continue
            i, r = at(s, entry), ret(s, entry, exit_)
            if i is None or r is None or i < 252:
                continue
            signal.append(value)
            outcome.append(r)
            r5.append(s[1][i] / s[1][i - 5] - 1.0)
            mom.append(s[1][i - 21] / s[1][i - 252] - 1.0)
        if len(signal) < 8:
            continue
        signal, outcome = np.array(signal) - np.median(signal), np.array(outcome)
        ic = st.rank_corr(signal, st.residual(outcome - outcome.mean(), [np.array(r5), np.array(mom)]))
        if ic is not None:
            ics.append(ic)
            names.append(len(signal))
    main_ = st.mean_nw(ics)
    h = [float(np.mean(x)) for x in halves(ics)]
    return {"test": "T-F npm downloads -> software stocks", "mean_ic": main_["mean"], "t": main_["t"], "weeks": main_["n"], "halves": h,
            "detectable_ic": SERIES_BAR * main_["se"], "median_names": float(np.median(names)),
            **st.verdict(main_["mean"], main_["t"], h, 1, main_["n"], 0, 0.03, t_bar=SERIES_BAR)}


async def test_g(db, bars, cal, retailers):
    daily = await series_values(db, "indeed", "total_postings")
    pairs = []
    for year in range(2021, max(daily).year + 1):
        for month in range(1, 13):
            e = cal.on_or_after(date(year, month, 15))
            if e is None or date(year, month, 15) > max(daily) + timedelta(days=10):
                continue
            value = pw.year_on_year(daily, cal.days[e] - timedelta(days=10))
            if value is not None:
                pairs.append((date(year, month, 15), value))
    return time_series("T-G Indeed postings -> retailers vs SPY (revised data)", pairs, 1, bars, cal, retailers, t_bar=SERIES_BAR)


async def test_h(db, bars, cal):
    monthly = await series_values(db, "bts", "trucks")
    pairs = []
    for month in sorted(monthly):
        before = date(month.year - 1, month.month, 1)
        if before in monthly and month + timedelta(days=75) >= FIRST_BAR + timedelta(days=400):
            pairs.append((month + timedelta(days=75), float(np.log(monthly[month] / monthly[before]))))
    return time_series("T-H truck crossings -> trucking and rail vs SPY (revised data)", pairs, 1, bars, cal, list(TRUCK_RAIL),
                       t_bar=SERIES_BAR, min_names=6)


async def test_i(db, bars, cal):
    maps = await series_values(db, "drought", "D2")
    days = sorted(maps)
    x, y = [], []
    for friday, entry, exit_ in fridays(date(2020, 1, 3), cal.days):
        i = bisect.bisect_right(days, friday - timedelta(days=3)) - 1
        j = bisect.bisect_right(days, friday - timedelta(days=3 + 364)) - 1
        if i < 0 or j < 0:
            continue
        farm = universe_return(bars, list(FARM), entry, exit_, 6)
        if farm is not None:
            x.append(maps[days[i]] - maps[days[j]])
            y.append(farm - ret(bars["SPY"], entry, exit_))
    main_ = st.slope_nw(y, x)
    (x1, x2), (y1, y2) = halves(x), halves(y)
    h = [st.slope_nw(y1, x1)["slope"], st.slope_nw(y2, x2)["slope"]]
    sd = float(np.std(x, ddof=1))
    return {"test": "T-I drought change -> farm-linked stocks vs SPY", "pct_per_sd": main_["slope"] * sd * 100, "t": main_["t"],
            "weeks": main_["n"], "halves_pct": [v * sd * 100 for v in h], "detectable_pct": SERIES_BAR * main_["se"] * sd * 100,
            **st.verdict(main_["slope"], main_["t"], h, -1, main_["n"], t_bar=SERIES_BAR)}


async def main():
    from shared.db import get_timescale

    db = await get_timescale()
    if sys.argv[1:] == ["--test", "e"]:
        print(json.dumps(await test_e(db), indent=1, default=float))
        return
    if sys.argv[1:] == ["--test", "series"]:
        retail = [r["ticker"] for r in await db.query("SELECT ticker FROM company_profile WHERE sic = ANY($1::int[])", sorted(SIC_TO_NAICS))]
        bars = await load_bars(db, sorted(set(retail) | set(NPM_PACKAGES) | set(TRUCK_RAIL) | set(FARM) | {"SPY"}))
        cal = Calendar(bars["SPY"][0])
        results = [await test_f(db, bars, cal), await test_g(db, bars, cal, retail), await test_h(db, bars, cal), await test_i(db, bars, cal)]
        print(json.dumps({"as_of": str(cal.days[-1]), "results": results}, indent=1, default=float))
        return
    firms = {r["ticker"]: r["sic"] for r in await db.query("SELECT ticker, sic FROM company_profile WHERE sic = ANY($1::int[])",
                                                             sorted(SIC_TO_NAICS))}
    shipping = [t for group in SHIPPING_GROUPS.values() for t in group]
    bars = await load_bars(db, sorted(set(firms) | set(shipping) | {"SPY"}))
    cal = Calendar(bars["SPY"][0])
    results = [await test_a(db, bars, cal, firms), await test_b(db, bars, cal)]

    points = [gscpi.GscpiPoint(vintage=r["vintage"], month=r["month"], value=r["value"])
              for r in await db.query("SELECT vintage, month, value FROM gscpi_vintages")]
    pairs = [(gscpi.known_date(v), c) for v, c in sorted(gscpi.changes(points).items())]
    results.append(time_series("T-C supply pressure change -> retailers vs SPY", pairs, -1, bars, cal, list(firms), 30))

    ports = await db.query("SELECT DISTINCT ON (entity_id, obs_date) obs_date, import_container FROM portwatch_daily "
                           "WHERE kind = 'port' ORDER BY entity_id, obs_date, first_seen_at DESC")
    daily = pw.total_by_day(ports, "import_container", len(US_PORTS))
    pairs = []
    for year in range(2020, max(daily).year + 1):
        for month in range(1, 13):
            e = cal.on_or_after(date(year, month, 15))
            if e is None or date(year, month, 15) > max(daily) + timedelta(days=10):
                continue
            value = pw.year_on_year(daily, cal.days[e] - timedelta(days=10))
            if value is not None:
                pairs.append((date(year, month, 15), value))
    results.append(time_series("T-D US port container imports -> retailers vs SPY (revised data)", pairs, 1, bars, cal, list(firms)))
    print(json.dumps({"as_of": str(cal.days[-1]), "retail_firms": len(firms), "results": results}, indent=1, default=float))


if __name__ == "__main__":
    asyncio.run(main())
