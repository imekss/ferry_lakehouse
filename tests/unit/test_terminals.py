"""WSF terminal feed parsing — runs against a saved payload, never the network."""

import pytest

from ferry_lakehouse.transforms.terminals import parse_wsf_terminals


def test_parses_saved_feed_with_js_date_literals(fixture_text):
    terminals = parse_wsf_terminals(fixture_text("wsf_terminals.json"))

    assert [t["terminal_id"] for t in terminals] == [1, 3, 11, 7]
    assert terminals[0] == {
        "terminal_id": 1,
        "terminal_name": "Anacortes",
        "latitude": 48.507351,
        "longitude": -122.677,
    }


def test_strips_whitespace_from_names(fixture_text):
    """The live feed returns 'Coupeville ' with a trailing space."""
    names = {t["terminal_name"] for t in parse_wsf_terminals(fixture_text("wsf_terminals.json"))}
    assert "Coupeville" in names


def test_empty_feed_fails_loudly():
    """An empty dimension would silently produce zero trips downstream — fail instead."""
    with pytest.raises(ValueError, match="no FeedContentList"):
        parse_wsf_terminals('{"FeedContentList": []}')
