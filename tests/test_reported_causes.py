"""shared/utils/reported_causes.py: each kind needs the event's own words (reports/No-catalyst label fix pre-registration - 17 Dec.md)."""
import pytest

from shared.utils.reported_causes import KINDS, kinds, kinds_in


@pytest.mark.parametrize("title,kind", [
    ("Acme lifts full-year outlook on strong demand", "guidance"),
    ("Acme cuts 2027 guidance as orders slow", "guidance"),
    ("Acme withdraws its forecast amid tariff uncertainty", "guidance"),
    ("Acme to join S&P 500, replacing Beta Corp", "index"),
    ("Acme removed from Nasdaq-100", "index"),
    ("Acme CEO steps down effective immediately", "executive"),
    ("Acme ousts chief executive after board review", "executive"),
    ("Acme under federal investigation over billing", "investigation"),
    ("Acme receives subpoena from Justice Department", "investigation"),
    ("SEC charges Acme with misleading investors", "investigation"),
    ("Acme warns of substantial doubt about going concern", "distress"),
    ("Acme files for Chapter 11 bankruptcy protection", "distress"),
    ("Acme misses interest payment on 2029 notes", "distress"),
    ("Elliott builds $4 billion stake in Acme", "stake"),
    ("Acme workers vote to strike at three plants", "strike"),
    ("FAA grounds Acme jets after engine failure", "incident"),
    ("Acme cloud outage knocks customers offline", "incident"),
    ("Acme delays annual report, cites accounting review", "late_filing"),
    ("Acme's auditor resigns", "late_filing"),
    ("Morgan Stanley downgrades Acme to underweight", "rating"),
    ("Beta Corp agrees to buy Acme for $12 billion", "takeover"),
    ("Acme in takeover talks with Beta Corp", "takeover"),
    ("Saudi backer rules out more Acme funding", "funding"),
    ("Depositors stage run on Acme Bank", "funding"),
    ("Acme prices $300 million public offering of common stock", "offering"),
    ("Acme announces $500 million convertible senior notes", "offering"),
    ("FDA approves Acme's migraine drug", "drug"),
    ("Acme's phase 3 trial of AX-1 met its primary endpoint", "drug"),
])
def test_each_kind_reads_its_own_words(title, kind):
    assert kind in kinds(title), (title, kinds(title))


@pytest.mark.parametrize("title", [
    "Scotiabank Adjusts Acme Price Target to $367 From $355",   # a price target alone
    "Acme Reports Fiscal Q2 2027 Financial Results",            # results are read by the earnings-reaction input
    "Acme and Beta Corp Announce Strategic Partnership",
    "Acme Launches New Product Line",
    "Acme Appoints Three New Members to Board of Directors",
    "Acme Hikes Dividend, Unveils $1 Billion Stock Buyback",
    "Acme Donates $50,000 to Local Food Bank",
    "Acme reaffirms full-year guidance",
    "Acme prices $5 billion senior notes offering",            # plain debt, not a share sale
    "Vanguard Group Inc. Acquires 12,345 Shares of Acme Inc.",  # a fund's position note
    "XYZ Capital Management LLC Boosts Stake in Acme",
    "ROSEN, A LEADING LAW FIRM, Encourages Acme Investors with Losses to Secure Counsel",
    "Acme stock falls 4% in heavy trading",
    "Acme Holdings Insider Executes Share Sale",                 # an insider's trade, read by the insider input (dry run, 17 Dec)
    "",
])
def test_not_a_cause(title):
    assert kinds(title) == [], (title, kinds(title))


def test_kinds_in_is_unique_and_ordered():
    got = kinds_in(["Acme CEO resigns", "Acme cuts outlook", "Acme CEO resigns again"])
    assert got == [k for k in KINDS if k in {"executive", "guidance"}]
    assert kinds_in([]) == []
