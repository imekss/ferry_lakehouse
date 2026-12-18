"""
Reference data in Git: the Washington State Ferries fleet, terminals and routes.

The lists are small, change rarely and decide what the whole lakehouse is
about, so they are CSV files in this package, changed through pull requests,
rather than fetched at run time.

``wsf_vessels.csv``
    The 21 vessels WSF operated in 2025, by MMSI. Silver keeps positions of
    these vessels only. Every one of them is in the 2025 bronze; the only other
    "WSF" name there is the retired Klahowya, with a single position.

``wsf_terminals.csv``
    The 20 terminals with their coordinates, from WSDOT's VesselWatch feed.
    ``scripts/refresh_wsf_terminals.py`` writes the file again from the feed.

``wsf_routes.csv``
    WSF's routes and the terminal pairs (legs) each one sails, by terminal
    name. A trip between two terminals that are not a leg of any route is a
    vessel moving between routes or to maintenance, not a scheduled sailing.
    Anacortes / Sidney B.C. ran no sailings in 2025 and is listed anyway.

The files ship inside the package, so the pipeline and the tests read the same
files with no path to configure. Loading checks them: a broken reference file
must stop the pipeline, not quietly drop a ferry.
"""

from __future__ import annotations

import csv
import io
from importlib.resources import files

from ferry_lakehouse.config.settings import GEO

VESSEL_SCHEMA = "mmsi BIGINT, vessel_name STRING, vessel_class STRING"
TERMINAL_SCHEMA = "terminal_id BIGINT, terminal_name STRING, latitude DOUBLE, longitude DOUBLE"
ROUTE_SCHEMA = "route STRING, terminal_a_id BIGINT, terminal_b_id BIGINT"

TERMINAL_COLUMNS = ("terminal_id", "terminal_name", "latitude", "longitude")


def terminals_csv(terminals: list[dict]) -> str:
    """The content of ``wsf_terminals.csv`` for parsed feed terminals, sorted by id so diffs stay small."""
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=TERMINAL_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(sorted(terminals, key=lambda t: t["terminal_id"]))
    return out.getvalue()


def _rows(name: str) -> list[dict[str, str]]:
    with files(__package__).joinpath(name).open(newline="") as f:
        return list(csv.DictReader(f))


def load_wsf_vessels() -> list[tuple[int, str, str]]:
    """(mmsi, vessel_name, vessel_class) per vessel. Raises on a bad or repeated MMSI."""
    vessels = [(int(r["mmsi"]), r["vessel_name"].strip(), r["vessel_class"].strip()) for r in _rows("wsf_vessels.csv")]
    mmsis = [mmsi for mmsi, _, _ in vessels]
    bad = [m for m in mmsis if not 100_000_000 <= m <= 999_999_999]
    if bad:
        raise ValueError(f"wsf_vessels.csv: MMSIs must have 9 digits: {bad}")
    if len(set(mmsis)) != len(mmsis):
        raise ValueError("wsf_vessels.csv: an MMSI appears twice")
    if any(not name or not cls for _, name, cls in vessels):
        raise ValueError("wsf_vessels.csv: every vessel needs a name and a class")
    return vessels


def load_wsf_terminals() -> list[tuple[int, str, float, float]]:
    """(terminal_id, terminal_name, latitude, longitude) per terminal. Raises on a repeated id or a far terminal."""
    terminals = [
        (int(r["terminal_id"]), r["terminal_name"].strip(), float(r["latitude"]), float(r["longitude"]))
        for r in _rows("wsf_terminals.csv")
    ]
    ids = [t[0] for t in terminals]
    if len(set(ids)) != len(ids):
        raise ValueError("wsf_terminals.csv: a terminal_id appears twice")
    area = GEO.area
    outside = [name for _, name, lat, lon in terminals if not (area.min_lat <= lat <= area.max_lat)]
    outside += [name for _, name, lat, lon in terminals if not (area.min_lon <= lon <= area.max_lon)]
    if outside:
        # Silver drops positions outside the area, so trips to such a terminal could never be found.
        raise ValueError(f"wsf_terminals.csv: terminals outside the WSF area: {sorted(set(outside))}")
    return terminals


def load_wsf_routes() -> list[tuple[str, int, int]]:
    """(route, terminal_a_id, terminal_b_id) per leg. Raises on an unknown terminal or a leg listed twice."""
    ids = {name: terminal_id for terminal_id, name, _, _ in load_wsf_terminals()}
    legs = []
    for r in _rows("wsf_routes.csv"):
        a, b = r["terminal_a"].strip(), r["terminal_b"].strip()
        unknown = sorted({a, b} - ids.keys())
        if unknown:
            raise ValueError(f"wsf_routes.csv: not in wsf_terminals.csv: {unknown}")
        if a == b:
            raise ValueError(f"wsf_routes.csv: a leg needs two terminals: {a}")
        legs.append((r["route"].strip(), ids[a], ids[b]))
    pairs = [frozenset(leg[1:]) for leg in legs]
    if len(set(pairs)) != len(pairs):
        # Each leg must name one route, or a trip would be counted on two.
        raise ValueError("wsf_routes.csv: a terminal pair appears twice")
    return legs


def route_weather_points() -> list[tuple[str, float, float]]:
    """
    (route, latitude, longitude) per route: the middle of its terminals, where
    its weather is read. Puget Sound weather varies over a few kilometres, so
    each route gets its own point instead of one for the whole sound.
    """
    coords = {terminal_id: (lat, lon) for terminal_id, _, lat, lon in load_wsf_terminals()}
    terminals: dict[str, set[int]] = {}
    for route, a, b in load_wsf_routes():
        terminals.setdefault(route, set()).update((a, b))
    return [
        (
            route,
            round(sum(coords[t][0] for t in ids) / len(ids), 3),
            round(sum(coords[t][1] for t in ids) / len(ids), 3),
        )
        for route, ids in terminals.items()
    ]
