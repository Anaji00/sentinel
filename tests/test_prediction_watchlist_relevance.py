"""The relevance filter ran on every sweep and had no effect on what was polled.

`collector-prediction` filters Polymarket's volume-ranked top 100 by subject --
"kept 11 of 100 markets; 89 were off-domain (sports, entertainment, novelty)" --
and then polls sixty slugs read from a Redis *set* that nothing filtered. The
verdict was computed, logged, and discarded.

Measured against the live set with the collector's own filter: **501 of 609
stored slugs, 82%, were rejected by it** and were being polled anyway.

Two mechanisms produced that. The enricher `sadd`ed every slug it saw with no
filter at all, so the collector's decision was undone from a different service.
And the cap took `watched_slugs[-60:]` of a set, which has no order, while
logging that it was "syncing the most recent".

**Then the repair introduced a third.** The enricher was given a
reject-known-bad rule -- a regex of league prefixes -- while the collector kept
pruning under a require-positive-match rule. A slug that passes one and fails
the other is added on every enriched event and removed on every sweep, forever.
Measured on both filters as they stood: `will-wti-dip-to-90-in-september-2026`
and a French leadership market were kept by the enricher and pruned by the
collector, so a crude-oil market this platform exists to read oscillated in and
out of the set and was never reliably polled.

One predicate now owns the set. These tests drive it directly rather than
slicing it out of two source files, and assert that neither service has grown a
second one.
"""
import ast
import pathlib

import pytest

from shared.utils.prediction_markets import is_relevant_market, slug_is_relevant

ROOT = pathlib.Path(__file__).resolve().parents[1]
COLLECTOR = (ROOT / "services" / "collector-prediction" / "main.py").read_text(encoding="utf-8")
ENRICHER = (ROOT / "services" / "enrichment" / "enrichers" / "prediction.py").read_text(encoding="utf-8")


SPORT_SLUGS = [
    "lol-hmble-cg-2026-09-03",
    "mlb-phi-ari-2026-09-02-nrfi",
    "cs2-mgc-k271-2026-09-02",
    "epl-new-bou-2026-09-05-halftime-result-draw",
    "christian-mccaffrey-1374pt5-rushing-yards-2026-27",
    "highest-temperature-in-manila-on-september-4-2026-26c",
    "where-will-it-rain-on-september-3-2026-seattle-wa",
    "lol-gal-tlnpir-2026-09-02-game4",
    "highest-temperature-in-paris-on-september-4-2026-34corhigher",
]

INTEL_SLUGS = [
    "iran-charges-hormuz-fees-by-september-30",
    "will-wti-dip-to-90-in-september-2026-from-september-3",
    "will-emmanuel-macron-be-the-next-leader-out-before-2027-20260630194627364",
]


@pytest.mark.parametrize("slug", SPORT_SLUGS)
def test_sports_and_weather_stay_out(slug):
    assert not slug_is_relevant(slug)


@pytest.mark.parametrize("slug", INTEL_SLUGS)
def test_the_platform_keeps_what_it_exists_to_read(slug):
    assert slug_is_relevant(slug), (
        f"{slug} is the kind of market this platform exists to read; dropping it "
        "would trade one failure for its opposite"
    )


@pytest.mark.parametrize("slug", INTEL_SLUGS + SPORT_SLUGS)
def test_the_two_services_cannot_disagree(slug):
    """The whole defect, as a property.

    The enricher adds with `slug_is_relevant(slug)`; the collector prunes with
    `is_relevant_market({"slug": x})`. They must be the same verdict for the
    same slug, or the set oscillates.
    """
    assert slug_is_relevant(slug) is is_relevant_market({"slug": slug})


def test_neither_service_carries_its_own_vocabulary():
    """A second filter over this set is the defect, not an implementation detail."""
    for name, src in (("collector", COLLECTOR), ("enricher", ENRICHER)):
        assert "RELEVANT_MARKET_TERMS = frozenset" not in src, name
        assert "_OFF_DOMAIN_SLUG = re.compile" not in src, name


def test_the_enricher_gates_its_sadd_on_the_shared_filter():
    i = ENRICHER.index('sadd("sentinel:polymarket:watched_slugs"')
    assert "slug_is_relevant(slug)" in ENRICHER[max(0, i - 1200):i], (
        "the enricher writes the set the collector prunes; it has to write it "
        "under the collector's rule"
    )


def test_the_collector_filters_what_it_reads_not_only_what_it_sweeps():
    assert "_is_relevant_market({\"slug\"" in COLLECTOR, (
        "the stored watch list is polled unfiltered, so the sweep's verdict is "
        "computed and discarded"
    )


def test_off_domain_slugs_are_pruned_rather_than_re_filtered_forever():
    """`sadd` never removes, so skipping them means re-filtering 501 every cycle."""
    assert "srem(redis_key" in COLLECTOR


def test_the_cap_no_longer_claims_a_recency_a_set_cannot_have():
    assert "syncing the most recent" not in COLLECTOR, (
        "watched_slugs comes from smembers, and a Redis set has no order -- "
        "[-60:] took an arbitrary tail and the log called it recency"
    )
    assert "watched_slugs[-MAX_WATCHED_SLUGS:]" not in COLLECTOR


def test_dynamic_slugs_is_bound_before_the_cap_reads_it():
    """The ordering now reads the sweep's output; an exception must not unbind it."""
    tree = ast.parse(COLLECTOR)
    fn = next(
        n for n in ast.walk(tree)
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        and n.name == "update_subscriptions"
    )
    src = ast.unparse(fn)
    assert src.index("dynamic_slugs = []") < src.index("for x in dynamic_slugs")


NARROWED_OUT = [
    "democratic-presidential-nominee-2028",
    "will-avax-reach-16-by-december-31-2026",
    "xi-jinping-out-before-2027",
]


@pytest.mark.parametrize("slug", NARROWED_OUT)
def test_election_cycle_and_altcoin_markets_are_out(slug):
    """Narrowed on 3 October to what an equities platform prices: the live feed
    was 2028 nominee markets, and the crypto scope is BTC and ETH."""
    assert not slug_is_relevant(slug)


@pytest.mark.parametrize("slug", ["will-bitcoin-reach-150k-in-2026", "fed-decision-in-october"])
def test_the_collected_crypto_and_rates_stay_in(slug):
    assert slug_is_relevant(slug)


def test_a_football_total_titled_china_is_still_off_domain():
    """Chinese Super League totals passed the sweep on "China" in their title
    and led the tracked list on 31 Oct 2026."""
    from shared.utils.prediction_markets import is_relevant_market
    assert not is_relevant_market({"slug": "chi2-fos-nip-2026-10-31-team-total-away-2pt5", "title": "China Super League"})
    assert not is_relevant_market({"slug": "kor1-uls-pha-2026-11-01-total-2pt5", "question": "Korea: total goals"})
    assert is_relevant_market({"slug": "will-china-invade-taiwan-in-2026", "question": "Will China invade Taiwan?"})


def test_the_cap_keeps_liquid_markets_before_quiet_ones():
    """The sweep's volume order was thrown away by sorted(), so 15 active markets and 45 arbitrary quiet ones were polled (13 Nov 2026)."""
    from shared.utils.prediction_markets import order_watch_list
    stored = ["quiet-a", "quiet-b", "hot-3", "hot-1", "hot-2", "gone"]
    assert order_watch_list(["hot-1", "hot-2", "hot-3", "not-stored"], stored, 4) == ["hot-1", "hot-2", "hot-3", "gone"]
    assert order_watch_list([], ["b", "a"], 5) == ["a", "b"] and order_watch_list(["x", "x"], ["x"], 5) == ["x"]


def test_a_market_returned_for_another_slug_is_not_labelled_with_the_queried_one():
    """Gamma's /markets ignores event_slug and returns its default markets: a bitcoin slug was logged beside a Harris-nomination question."""
    from shared.utils.prediction_markets import belongs_to_slug
    market = {"slug": "will-harris-win-the-2028-nomination", "question": "Harris?"}
    assert belongs_to_slug(market, {}, "bitcoin-above-74600") is False
    assert belongs_to_slug(market, {"slug": "bitcoin-above-74600"}, "bitcoin-above-74600") is True      # a market inside the queried event
    assert belongs_to_slug({"slug": "bitcoin-above-74600"}, None, "bitcoin-above-74600") is True
    assert belongs_to_slug("not a dict", None, "x") is False


def test_the_collector_queries_by_slug_not_event_slug():
    assert "?slug={slug}" in COLLECTOR and "?event_slug={slug}" not in COLLECTOR


def test_a_failed_events_lookup_never_marks_a_slug_dead():
    """An outage on /events returned an empty list too and srem'd every slug it touched (found in review, 13 Nov 2026)."""
    assert "events_answered = ev.status == 200" in COLLECTOR
    assert "if events_answered and isinstance(data, list) and not data:" in COLLECTOR


def test_the_sweep_leaves_out_matches_let_in_by_their_description_once_switched_on(monkeypatch):
    from shared.utils.prediction_markets import sweep_keeps
    words = "If the match is abandoned, this market will default to 50-50 and trades stand."
    match = {"slug": "cricbbl-psc-mst-2026-12-26", "question": "Big Bash League: Perth Scorchers vs Melbourne Stars", "description": words}
    kept = [{"slug": "houthis-capture-taiz-city-by-january-31-2027", "question": "Houthis capture Taiz city?", "description": "A military takeover."},
            {"slug": "fed-rate-cut-2027-01-28", "question": "Fed rate cut?", "description": ""}]
    monkeypatch.delenv("SWEEP_SKIPS_MATCHES", raising=False)
    assert sweep_keeps(match) and all(map(sweep_keeps, kept)), "off: as today"
    monkeypatch.setenv("SWEEP_SKIPS_MATCHES", "1")
    assert not sweep_keeps(match) and all(map(sweep_keeps, kept))
    assert not sweep_keeps({"slug": "will-it-rain-in-paris", "description": words}) and not sweep_keeps(None)
