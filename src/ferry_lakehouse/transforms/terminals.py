"""
Parse the Washington State Ferries VesselWatch terminal feed.

The feed is JavaScript, not strict JSON: timestamps arrive as ``new Date(ms)``
literals. Parsing is pure Python so it is tested against a saved payload
(``tests/fixtures/wsf_terminals.json``) without touching the network.
"""

from __future__ import annotations

import json
import re

TERMINALS_URL = "https://wsdot.com/ferries/vesselwatch/Terminals.ashx"

# BIGINT keeps the schema identical to the earlier inferred one (Python int -> LongType).
TERMINAL_SCHEMA = "terminal_id BIGINT, terminal_name STRING, latitude DOUBLE, longitude DOUBLE"

_JS_DATE = re.compile(r"new Date\((-?\d+)\)")


def parse_wsf_terminals(raw_text: str) -> list[dict]:
    """Return one dict per terminal: terminal_id, terminal_name, latitude, longitude."""
    data = json.loads(_JS_DATE.sub(r"\1", raw_text))
    items = data.get("FeedContentList") or []
    if not items:
        raise ValueError("WSF terminal feed has no FeedContentList entries")

    return [
        {
            "terminal_id": int(t["TerminalID"]),
            "terminal_name": t["TerminalName"].strip(),
            "latitude": float(t["Latitude"]),
            "longitude": float(t["Longitude"]),
        }
        for t in (item["Terminal"] for item in items)
    ]
