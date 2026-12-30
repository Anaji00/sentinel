"""Two sources measured as reaching nothing, and the guards that keep them cut.

SEMANTIC_001 published "Semantic Resemblance: BTCUSDT across 1 subject(s) in 1
domain(s)" 15,946 times in the thirty days to 4 October -- one subject's events
resembling each other -- and its crypto scenarios resolved 1 confirmed to 9
denied. The Ethereum whale stream produced ~7,000 events a day whose subject is
always a wallet address, which no remaining rule or agent can join.

The stream is back on from 13 December, at the owner's ask, and what is guarded is now the filter: only a flow with a
known side is published, and its subject is the coin.
"""

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_a_semantic_cluster_needs_two_of_something():
    src = (ROOT / "services/correlation/main.py").read_text(encoding="utf-8")
    guard = src[src.index("skip_semantic = ("):]
    guard = guard[:guard.index("if skip_semantic:")]
    assert "distinct_subjects < 2 and semantic_domain_count < 2" in guard
    # And the inputs exist before the guard reads them.
    assert src.index("distinct_subjects = len(_named_subjects)") < src.index("skip_semantic = (")
    assert src.index("semantic_domain_count = len(semantic_domains)") < src.index("skip_semantic = (")


def test_the_onchain_stream_publishes_only_labelled_flows():
    path = ROOT / "services/collector-crypto/main.py"
    src = path.read_text(encoding="utf-8")
    assert 'ONCHAIN_WHALES_ENABLED = os.getenv("ONCHAIN_WHALES", "1") != "0"' in src          # can still be switched off
    # Only what the classifier returns is published.
    reader = src[src.index("def _flows_in_block("):src.index("async def watch_bitcoin_blocks(")]
    assert reader.index("wallet_flows.classify(") < reader.index("if found:")
    assert src.count("await _publish_flow(") == 1 and "for found, usd, tx in flows:" in src
    assert src.count('"trade_type": "WHALE_TRANSFER"') == 1
    gather = src[src.index("await asyncio.gather(\n            stream_coinbase_market_data"):]
    gather = gather[:gather.index(")\n    except")]
    assert "if ONCHAIN_WHALES_ENABLED" in gather
    assert "\n            watch_bitcoin_blocks(producer, redis_client)," not in gather


def test_earnings_events_are_published_only_for_priced_instruments():
    """5 of 173 tickers with earnings events in thirty days had a quote. The
    context cache that the block-trade enricher reads stays unconditional."""
    src = (ROOT / "services/collector-tradfi/main.py").read_text(encoding="utf-8")
    body = src[src.index("async def poll_finnhub_earnings"):]
    body = body[:body.index("\nasync def ", 10)]
    cache = body.index('entity_cache_key("sentinel:earnings", symbol)')
    gate = body.index("collector_tradfi.earnings_unpriced")
    publish = body.index('source="finnhub_earnings"')
    assert cache < gate < publish
    assert "quote_key(symbol)" in body[cache:gate]


def test_the_news_feeds_are_the_ones_that_answered():
    """Probed 4 October: ten feeds returned 403/404/500 or nothing for days, three
    had moved. The additions were chosen by their measured reach to an instrument."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("news_feeds", ROOT / "services/collector-news/main.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["news_feeds"] = mod
    spec.loader.exec_module(mod)
    feeds = {name: url for name, url, *_ in mod.FEEDS}
    for dead in ("ap_world", "tanker_trackers", "seatrade", "lloyds_list", "rferl", "unusual_whales",
                 "us_state_dept", "cisa_alerts", "chatham_house", "cyber_defense_mag",
                 "ofac_news"):       # OFAC ended its feed on 31 January 2025
        assert dead not in feeds
    assert feeds["maritime_exec"] == "https://maritime-executive.com/articles.rss"
    assert feeds["nikkei_asia"] == "https://asia.nikkei.com/rss/feed/nar"
    for added in ("seekingalpha_currents", "cnbc_tech", "cnbc_earnings", "cnbc_energy",
                  "eia_today", "oilprice", "splash247", "hellenic_shipping", "fed_press"):
        assert added in feeds
    assert len(feeds) == len(mod.FEEDS)


def test_aviation_publishes_emergency_squawks_only():
    """Watch-zone positions fed a dark-flight detector that measured airline
    schedules: positions were kept only inside small boxes, so an airliner that
    flew out of one read as silent until its next pass -- 459 of 482
    flight_dark events in 24 hours were airline callsigns."""
    src = (ROOT / "services/collector-adsb/main.py").read_text(encoding="utf-8")
    assert "if not is_emergency:\n                        continue" in src
    assert "if not (is_emergency or precise_zone):" not in src
    assert not (ROOT / "services/enrichment/aviation_gap_detector.py").exists()
    enrichment = (ROOT / "services/enrichment/main.py").read_text(encoding="utf-8")
    assert "AviationGapDetector" not in enrichment
