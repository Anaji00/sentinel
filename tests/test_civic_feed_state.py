"""Frontend F11 (22 Nov 2026): court-case items in the civic feed carry the court's state (from its CourtListener id) so Watchlight can place them; lobbying has no
state in its table and news stays null; nothing is guessed from text."""
import pathlib

from shared.utils.courts import court_state

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_district_and_bankruptcy_courts_map_to_their_state():
    for cid, st in [("cand", "CA"), ("nysd", "NY"), ("txwd", "TX"), ("dcd", "DC"), ("deb", "DE"), ("txnb", "TX"), ("mdd", "MD"), ("med", "ME"),
                    ("ned", "NE"), ("ndd", "ND"), ("wawd", "WA"), ("ilcd", "IL"), ("canb", "CA"), ("MIED", "MI")]:
        assert court_state(cid) == st, cid


def test_circuits_special_courts_and_garbage_have_no_state():
    for cid in ("ca9", "ca11", "cadc", "cafc", "jpml", "uscfc", "", None, "xx", "zzd", "d"):
        assert court_state(cid) is None, cid


def test_every_live_court_id_is_either_a_state_or_a_known_non_district():
    live = ("cand ilnd dcd mied nysd cacd wied gand flsd mnd ilsd mad flmd txsd caed nyed vaed txwd oknd kywd txed utd kyed ohsd njd cod ohnd alnd okwd ctd ksd txnd "
            "paed med ned miwd txnb gasd moed wiwd ilcd tnwd ncwb mdd canb ded ndd azd wawd deb").split()
    assert all(court_state(c) for c in live)
    assert not any(court_state(c) for c in ("ca8", "ca7", "ca9", "cafc", "ca6", "uscfc", "cadc", "ca2", "ca5", "ca4", "jpml"))


def test_the_feed_fills_court_case_state_and_leaves_news_and_lobbying_alone():
    src = (ROOT / "services/api_gateway/routes/civic.py").read_text(encoding="utf-8")
    i = src.index("async def _feed(")
    body = src[i:i + 3200]
    assert "court_state(court_of.get(" in body and 'i.get("kind") == "court_case"' in body
    assert '"kind": "news", "at": str(r["occurred_at"]), "state": None' in body
