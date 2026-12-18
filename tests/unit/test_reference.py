"""The reference files in Git: what they hold, and that loading rejects broken ones."""

from importlib.resources import files

import pytest

from ferry_lakehouse import reference
from ferry_lakehouse.reference import load_wsf_routes, load_wsf_terminals, load_wsf_vessels


class TestVessels:
    def test_the_21_ferries_of_2025(self):
        vessels = load_wsf_vessels()
        assert len(vessels) == 21
        assert (366772990, "Kaleetan", "Super") in vessels

    def test_every_class_has_its_vessels(self):
        classes = {cls for _, _, cls in load_wsf_vessels()}
        assert classes == {"Jumbo", "Jumbo Mark II", "Super", "Olympic", "Issaquah", "Evergreen State", "Kwa-di Tabil"}

    @pytest.mark.parametrize(
        ("content", "message"),
        [
            pytest.param("mmsi,vessel_name,vessel_class\n12345,Tiny,Super\n", "9 digits", id="short-mmsi"),
            pytest.param(
                "mmsi,vessel_name,vessel_class\n366772990,A,Super\n366772990,B,Super\n", "twice", id="repeated-mmsi"
            ),
            pytest.param("mmsi,vessel_name,vessel_class\n366772990,,Super\n", "name and a class", id="no-name"),
        ],
    )
    def test_a_broken_file_raises(self, monkeypatch, content, message):
        monkeypatch.setattr(reference, "_rows", lambda name: _parse(content))
        with pytest.raises(ValueError, match=message):
            load_wsf_vessels()


class TestTerminals:
    def test_the_20_terminals(self):
        terminals = load_wsf_terminals()
        assert len(terminals) == 20
        assert (7, "Seattle", 47.602501, -122.340472) in terminals

    def test_no_two_terminals_closer_than_twice_the_terminal_radius(self):
        """Otherwise one position could be "at" two terminals. Shaw and Orcas are the closest pair."""
        from ferry_lakehouse.config.settings import GEO

        terminals = load_wsf_terminals()
        closest = min(_distance_m(a[2], a[3], b[2], b[3]) for i, a in enumerate(terminals) for b in terminals[i + 1 :])
        assert closest > 2 * GEO.terminal_radius_m

    def test_a_terminal_outside_the_area_raises(self, monkeypatch):
        """Silver drops positions outside the area, so such a terminal could never be reached."""
        content = "terminal_id,terminal_name,latitude,longitude\n99,Portland,45.52,-122.68\n"
        monkeypatch.setattr(reference, "_rows", lambda name: _parse(content))
        with pytest.raises(ValueError, match="Portland"):
            load_wsf_terminals()

    def test_a_repeated_id_raises(self, monkeypatch):
        content = "terminal_id,terminal_name,latitude,longitude\n7,Seattle,47.6,-122.34\n7,Seattle,47.6,-122.34\n"
        monkeypatch.setattr(reference, "_rows", lambda name: _parse(content))
        with pytest.raises(ValueError, match="twice"):
            load_wsf_terminals()


def _parse(content: str) -> list[dict[str, str]]:
    import csv
    import io

    return list(csv.DictReader(io.StringIO(content)))


def _distance_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    from math import asin, cos, radians, sin, sqrt

    a = (
        sin(radians(lat2 - lat1) / 2) ** 2
        + cos(radians(lat1)) * cos(radians(lat2)) * sin(radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6_371_008.8 * asin(sqrt(a))


def test_terminals_csv_round_trips_the_file_in_git():
    """What the refresh script writes for the current terminals is the file as it is."""
    terminals = [dict(zip(reference.TERMINAL_COLUMNS, t, strict=True)) for t in load_wsf_terminals()]
    shipped = files("ferry_lakehouse.reference").joinpath("wsf_terminals.csv").read_text()
    assert reference.terminals_csv(list(reversed(terminals))) == shipped


def test_terminals_csv_from_the_saved_feed(fixture_text):
    """The refresh script's path: feed -> parsed terminals -> CSV, sorted by id."""
    from ferry_lakehouse.transforms.terminals import parse_wsf_terminals

    lines = reference.terminals_csv(parse_wsf_terminals(fixture_text("wsf_terminals.json"))).splitlines()
    assert lines[0] == "terminal_id,terminal_name,latitude,longitude"
    assert lines[1] == "1,Anacortes,48.507351,-122.677"
    assert [line.split(",")[0] for line in lines[1:]] == ["1", "3", "7", "11"]


class TestRoutes:
    def test_the_routes_and_their_legs(self):
        legs = load_wsf_routes()
        assert len({route for route, _, _ in legs}) == 9
        assert ("Seattle / Bainbridge Island", 7, 3) in legs
        assert sum(route == "Anacortes / San Juan Islands" for route, _, _ in legs) == 10  # every pair of 5 terminals

    def test_every_terminal_is_on_a_route(self):
        on_a_route = {t for _, a, b in load_wsf_routes() for t in (a, b)}
        assert on_a_route == {terminal_id for terminal_id, _, _, _ in load_wsf_terminals()}

    def test_an_unknown_terminal_raises(self, monkeypatch):
        real = reference._rows
        content = "route,terminal_a,terminal_b\nNowhere,Seattle,Atlantis\n"
        monkeypatch.setattr(
            reference, "_rows", lambda name: _parse(content) if name == "wsf_routes.csv" else real(name)
        )
        with pytest.raises(ValueError, match="Atlantis"):
            load_wsf_routes()

    def test_a_leg_on_two_routes_raises(self, monkeypatch):
        """Listed both ways round, the same leg would count each trip twice."""
        real = reference._rows
        content = "route,terminal_a,terminal_b\nA,Seattle,Bremerton\nB,Bremerton,Seattle\n"
        monkeypatch.setattr(
            reference, "_rows", lambda name: _parse(content) if name == "wsf_routes.csv" else real(name)
        )
        with pytest.raises(ValueError, match="twice"):
            load_wsf_routes()
