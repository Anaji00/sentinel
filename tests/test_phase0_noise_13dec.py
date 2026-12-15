"""Phase 0 of reports/Smarter downstream - research and design - 13 Dec.md: bets on a price set off no rule, and a clause the
name finder picked up is not a headline's subject."""
from shared.utils.entity_primary import pick_primary
from shared.utils.market_entities import is_price_bet


def test_a_bet_on_a_price_is_told_apart_from_a_bet_on_the_world() -> None:
    for bet in ("btc-updown-15m-1797083100", "spx-up-or-down-1d", "KXBTCD-26DEC1317", "bitcoin-above-100000-on-friday"):
        assert is_price_bet(bet), bet
    for other in ("fed-decision-in-january", "KXFEDDECISION-27JAN", "will-china-invade-taiwan", ""):
        assert not is_price_bet(other), other


def test_a_sentence_is_never_a_headlines_subject() -> None:
    sentence = "AI companies will fail if they do not find revenue soon"
    assert pick_primary([], [], [], [(sentence, "ORG")], "zerohedge") == ("zerohedge", "media_source")
    assert pick_primary([], [], [], [("Federal Reserve Bank of New York", "ORG")], "x")[0] == "FEDERAL RESERVE BANK OF NEW YORK"
