"""What a headline says happened (shared/utils/headline_facts.py)."""
import pytest

from shared.utils import headline_facts as hf
from shared.utils.headline_facts import AGREES, DIFFERS, OPPOSITE, OTHER


@pytest.mark.parametrize("title, what, who, direction, status, tone", [
    ("Fed raises interest rates by quarter point", "policy_rate", "Fed", "up", "happened", None),
    ("ECB kept rates steady today", "policy_rate", "ECB", None, "happened", None),
    ("Morgan Stanley downgrades Tesla to sell", "rating", "Tesla", "down", "happened", -1),
    ("Krispy Kreme Profit Dives, Stock Hammered", "earnings", "Krispy Kreme", "down", "happened", -1),
    ("Dillard's Posts Narrower Loss in 2Q", "earnings", "Dillard", "up", "happened", 1),
    ("Progress Energy Cuts Earnings Outlook Because Of Hurricanes", "guidance", "Progress Energy", "down", "happened", -1),
    ("Cisco to acquire IT management firm", "deal", "Cisco", "up", "planned", None),
    ("Lehman in Talks to Buy UK Hedge Fund -WSJ", "deal", "Lehman", "up", "possible", None),
    ("Continental Airlines to cut 425 jobs", "layoffs", "Continental Airlines", None, "planned", -1),
    ("EU launches another probe into Microsoft monopoly", "legal", "Microsoft", "up", "happened", -1),
    ("Britain's inflation rate falls in August", "economic_data", "Britain inflation", "down", "happened", 1),
    ("LNR Property Shares May Rise on Cerberus Purchase Agreement", "price_move", "LNR Property", "up", "possible", 1),
    ("New York Times Co. Cuts 2004 Profit Targets", "guidance", "New York Times Co", "down", "happened", -1),
])
def test_the_event_its_subject_and_direction(title, what, who, direction, status, tone):
    facts, read_tone = hf.read(title)
    assert (facts[0].what, facts[0].who, facts[0].direction, facts[0].status, read_tone) == (what, who, direction, status, tone)


@pytest.mark.parametrize("title", [
    "Steady as they go", "Stocks to Watch Thursday", "", "US oil stockpiles drop", "Buy largecap IT stocks on dips: Neeraj Deewan",
    "Shanghai Composite Index reverses gains after weak manufacturing data",
])
def test_silent_when_nothing_it_knows_is_stated(title):
    assert hf.read(title) == ([], None)


def test_the_cause_comes_before_the_move_and_the_market_sets_the_tone():
    facts, tone = hf.read("Unilever cuts profit forecast and shares tumble")
    assert [(f.what, f.who) for f in facts] == [("guidance", "Unilever"), ("price_move", "Unilever")]
    assert hf.read("Bed Bath & Beyond Profit Up, Shares Fall")[1] == -1


def test_the_ticker_reader_is_asked_about_the_subject_only():
    facts, _ = hf.read("Morgan Stanley downgrades Tesla to sell", {"Tesla": "TSLA", "Morgan Stanley": "MS"}.get)
    assert facts[0].ticker == "TSLA"


@pytest.mark.parametrize("title, expected", [
    ("AstraZeneca Pharma plunges 9% as board defers offer", [(9.0, "pct")]),
    ("BlackRock Paying $375 Million for State Street Research", [(375e6, "USD")]),
    ("RBI hikes repo rate by 25bps", [(25.0, "bp")]),
    ("Fed raises rates by a quarter point", [(25.0, "bp")]),
    ("EIH Q4 profit at Rs 36.44 crore", [(364.4e6, "INR")]),
    ("Kodak to shed 900 jobs", [(900.0, "count")]),
    ("Nifty at 7500", []),
])
def test_numbers_with_their_units(title, expected):
    assert [(pytest.approx(n.value), n.unit) for n in hf.numbers_in(title)] == expected


@pytest.mark.parametrize("a, b, relation", [
    ("Fed raises interest rates by quarter point", "Fed cuts interest rates by quarter point", OPPOSITE),
    ("Fed raises rates by a quarter point", "Federal Reserve hikes interest rates 25 basis points", AGREES),
    ("Pfizer to acquire Seagen", "Pfizer denies plans to acquire Seagen", OPPOSITE),
    ("Tesla shares fall 5% after quarterly report", "Ford shares fall 5% after quarterly report", OTHER),
    ("Oil prices rise on supply fears", "Oil prices fall as supply fears ease", OTHER),
    ("Lowe's Net Trails Views", "Lowe's profit rises", DIFFERS),
    ("Tesla to cut 10% of staff", "Tesla to cut 20% of staff", DIFFERS),
    ("Tesla to cut 10% of staff", "Tesla cutting 14,000 jobs", AGREES),
    ("Two Koreas meet at the border", "Fed cuts interest rates", AGREES),
])
def test_how_two_headlines_relate(a, b, relation):
    said = hf.compare(hf.read(a)[0], hf.read(b)[0], hf.numbers_in(a), hf.numbers_in(b))
    assert said == relation
    assert hf.compare(hf.read(b)[0], hf.read(a)[0], hf.numbers_in(b), hf.numbers_in(a)) == relation
