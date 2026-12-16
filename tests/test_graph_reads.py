from shared.utils.graph_reads import flag_two_way, mirrored_once, undirect_lead_lag


def _row(a, b, p="COMPETES_WITH"):
    return {"source": a, "target": b, "predicate": p}


def test_mirrored_pair_kept_once_first_wins():
    rows = [_row("A", "B"), _row("B", "A"), _row("A", "C")]
    assert mirrored_once(rows) == [rows[0], rows[2]]


def test_other_predicates_and_open_ends_pass_through():
    rows = [_row("A", "B", "PEER_OF"), _row("B", "A", "PEER_OF"), {"source": "A", "target": None, "predicate": "COMPETES_WITH"}]
    assert mirrored_once(rows) == rows


def test_two_way_lead_lag_flagged_one_way_not():
    rows = [_row("A", "B", "GRANGER_CAUSES"), _row("B", "A", "GRANGER_CAUSES"), _row("A", "C", "GRANGER_CAUSES"),
            _row("A", "D")]
    flags = [r["direction_ambiguous"] for r in flag_two_way(rows)]
    assert flags == [True, True, False, False]
    assert "direction_ambiguous" not in rows[0]


def test_undirect_collapses_both_directions_to_one_row():
    rows = [{"correlated_entity": "X", "predicate": "GRANGER_CAUSES", "toward_ticker": True},
            {"correlated_entity": "X", "predicate": "GRANGER_CAUSES", "toward_ticker": False},
            {"correlated_entity": "Y", "predicate": "GRANGER_CAUSES", "toward_ticker": True},
            {"correlated_entity": "X", "predicate": "SYMPATHY_MOVER", "toward_ticker": True}]
    out = undirect_lead_lag(rows)
    assert len(out) == 3
    assert out[0]["toward_ticker"] is None and out[0]["direction_ambiguous"] is True
    assert out[1]["toward_ticker"] is True and out[1]["direction_ambiguous"] is False
    assert out[2]["direction_ambiguous"] is False


def test_a_two_way_lead_lag_link_is_worded_without_a_direction():
    from shared.utils.graph_lines import relationship_lines

    rows = undirect_lead_lag([{"correlated_entity": "X", "predicate": "GRANGER_CAUSES", "toward_ticker": True, "confidence": 0.7},
                              {"correlated_entity": "X", "predicate": "GRANGER_CAUSES", "toward_ticker": False, "confidence": 0.7}])
    assert relationship_lines(rows, "AAPL") == ["AAPL -[GRANGER_CAUSES, both ways]- X (confidence: 0.70)"]
