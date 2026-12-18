"""
Fetch hourly historical weather from Open-Meteo's archive API.

Open-Meteo serves reanalysis weather (ERA5 and others) for any point, free and
without a key, under CC BY 4.0: https://open-meteo.com/en/docs/historical-weather-api.
Times are asked for in UTC (``timezone=GMT``), wind in knots and
precipitation in millimetres, and the response's units are checked, so a
change on their side fails the load instead of mixing units.

Plain Python, no Spark: unit tested offline. ``ferry_lakehouse.jobs.load_weather``
writes the rows to bronze.
"""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from datetime import date

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

# Hourly variables, in the order of the row tuples below. The archive has no
# visibility; fog shows only in weather_code (45 fog, 48 rime fog).
HOURLY = ("wind_speed_10m", "wind_gusts_10m", "wind_direction_10m", "precipitation", "weather_code")
EXPECTED_UNITS = {
    "time": "iso8601",
    "wind_speed_10m": "kn",
    "wind_gusts_10m": "kn",
    "wind_direction_10m": "°",
    "precipitation": "mm",
    "weather_code": "wmo code",
}


def archive_url(latitude: float, longitude: float, start: date, end: date) -> str:
    """URL of the hourly archive for one point, ``start`` to ``end`` inclusive, in UTC."""
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    query = {
        "latitude": f"{latitude:.3f}",
        "longitude": f"{longitude:.3f}",
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(HOURLY),
        "wind_speed_unit": "kn",
        "precipitation_unit": "mm",
        "timezone": "GMT",
    }
    return f"{ARCHIVE_URL}?{urllib.parse.urlencode(query)}"


def fetch(url: str, timeout: int = 120) -> dict:
    """GET ``url`` and parse the JSON body."""
    request = urllib.request.Request(url, headers={"User-Agent": "ferry-lakehouse"})
    with urllib.request.urlopen(request, timeout=timeout) as resp:
        return json.load(resp)


def hourly_rows(payload: dict) -> list[tuple]:
    """
    One tuple per hour: (time, *HOURLY), values as returned (None where the
    archive has no value). Raises when the times are not UTC, or the units or
    the lengths are not what was asked for.
    """
    if payload.get("utc_offset_seconds") != 0:
        raise ValueError(f"Open-Meteo times are not UTC: offset {payload.get('utc_offset_seconds')} s")
    units = payload.get("hourly_units", {})
    wrong = {k: units.get(k) for k, v in EXPECTED_UNITS.items() if units.get(k) != v}
    if wrong:
        raise ValueError(f"unexpected units from Open-Meteo: {wrong}")
    hourly = payload["hourly"]
    columns = [hourly["time"], *(hourly[name] for name in HOURLY)]
    if len({len(c) for c in columns}) != 1:
        raise ValueError("Open-Meteo returned hourly columns of different lengths")
    return list(zip(*columns, strict=True))
