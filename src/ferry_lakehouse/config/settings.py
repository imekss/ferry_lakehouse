"""
ferry_lakehouse project configuration: table names and fixed settings.

Schema names are never defaulted here. They come from the bundle: jobs get
them as command-line arguments, the pipeline through its ``configuration:``
block. A missing one raises instead of falling back to a guess, because in a
workspace where you own prod as well as dev, a fallback to the prod name
would not fail on permissions: it would quietly write to prod.

Usage:
    from ferry_lakehouse.config.settings import GEO, INGEST, Tables

    tables = Tables(catalog="ferrylakehouse", bronze_schema="bronze")
    tables.bronze(INGEST.bronze_table)  # "ferrylakehouse.bronze.bronze_ais_positions"

    # In a pipeline source file:
    tables = Tables.from_conf(spark.conf)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Protocol


class _Conf(Protocol):
    def get(self, key: str, default: str) -> str: ...


@dataclass(frozen=True)
class Tables:
    """
    Fully qualified table names in one catalog.

    ``catalog`` and ``bronze_schema`` are always needed. ``silver_schema`` and
    ``gold_schema`` only by the pipeline; asking for a silver or gold table
    without them raises.
    """

    catalog: str
    bronze_schema: str
    silver_schema: str | None = None
    gold_schema: str | None = None
    raw_volume: str = "raw_ais"

    def __post_init__(self) -> None:
        # An unset job or pipeline parameter arrives as "", which would build "catalog..table".
        for name in ("catalog", "bronze_schema", "silver_schema", "gold_schema"):
            value = getattr(self, name)
            if value == "" or (value is None and name in ("catalog", "bronze_schema")):
                raise ValueError(f"{name} is not set; it comes from the bundle (databricks.yml)")

    @classmethod
    def from_conf(cls, conf: _Conf) -> Tables:
        """From the pipeline's ``configuration:`` block, as ``spark.conf``."""
        return cls(
            catalog=conf.get("catalog", ""),
            bronze_schema=conf.get("bronze_schema", ""),
            silver_schema=conf.get("silver_schema", ""),
            gold_schema=conf.get("gold_schema", ""),
        )

    def bronze(self, table: str) -> str:
        return f"{self.catalog}.{self.bronze_schema}.{table}"

    def silver(self, table: str) -> str:
        return f"{self.catalog}.{self._required(self.silver_schema, 'silver_schema')}.{table}"

    def gold(self, table: str) -> str:
        return f"{self.catalog}.{self._required(self.gold_schema, 'gold_schema')}.{table}"

    @property
    def raw_volume_name(self) -> str:
        """Volume where the backfill stages NOAA archives, for CREATE VOLUME IF NOT EXISTS."""
        return f"{self.catalog}.{self.bronze_schema}.{self.raw_volume}"

    @property
    def raw_volume_path(self) -> str:
        """The same volume as a filesystem path."""
        return f"/Volumes/{self.catalog}/{self.bronze_schema}/{self.raw_volume}"

    @staticmethod
    def _required(value: str | None, name: str) -> str:
        if value is None:
            raise ValueError(f"{name} is not set; only the pipeline knows the silver and gold schemas")
        return value


@dataclass(frozen=True)
class AisIngestConfig:
    """
    Bronze AIS ingestion behaviour.

    NOAA (marinecadastre.gov) republishes a daily archive of US coastal AIS
    traffic, one file per day. The file format changed over time:

      - up to 2024: ``AIS_YYYY_MM_DD.zip`` containing one CSV with PascalCase
        headers (``MMSI, BaseDateTime, LAT, LON, ..., VesselType, ...``)
      - from 2025: ``ais-YYYY-MM-DD.csv.zst`` with snake_case headers

    ``url_for`` picks the right one by year, and
    ``ferry_lakehouse.transforms.bronze.normalize_noaa_columns`` maps both
    header styles onto one schema, so bronze is stable across formats.

    ``vessel_types`` filters the firehose down to passenger traffic — AIS type
    codes 60-69 are the passenger-vessel block.

    The backfill job skips days already in bronze, and replaces a day (Delta
    ``replaceWhere`` on ``ais_date``) only when asked to, never duplicating it.
    """

    base_url: str = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler"
    zst_from_year: int = 2025
    vessel_types: tuple[int, ...] = tuple(range(60, 70))
    bronze_table: str = "bronze_ais_positions"

    def url_for(self, day: date) -> str:
        """Build the NOAA download URL for a given date."""
        if day.year >= self.zst_from_year:
            return f"{self.base_url}/{day:%Y}/ais-{day:%Y-%m-%d}.csv.zst"
        return f"{self.base_url}/{day:%Y}/AIS_{day:%Y_%m_%d}.zip"


@dataclass(frozen=True)
class BoundingBox:
    """A lat/lon rectangle, inclusive on all edges."""

    min_lat: float
    max_lat: float
    min_lon: float
    max_lon: float


@dataclass(frozen=True)
class GeoConfig:
    """
    Spatial settings.

    ``area`` is Puget Sound + the San Juan Islands, which contains every
    Washington State Ferries terminal (Point Defiance in the south to Sidney
    B.C. in the north-west). Silver drops positions outside it, which shrinks
    the US-wide NOAA feed to what this lakehouse is about.

    ``terminal_radius_m``: a vessel within this distance of a terminal is
    "at" that terminal. 300 m covers the slip and approach without touching
    the nearest neighbouring terminal (Shaw/Orcas, ~1.2 km apart, are closest).

    ``max_trip_minutes``: a terminal-to-terminal gap longer than this is a
    coverage gap or the vessel being out of service, not a crossing.

    ``max_speed_knots``: a position reached from the one before, and left for
    the one after, faster than this is a bad report and silver drops it. The
    fastest WSF ferries do about 20 knots; in 2025, 99.9% of moves between
    consecutive positions were under 24 knots.

    ``max_trip_knots``: a trip whose straight-line speed between its two
    terminals is above this is not real (a ghost position several reports
    long) and gold drops it. In 2025, 99% of trips on every route were under
    17 knots. It is lower than ``max_speed_knots`` because a whole crossing
    averages out the noise of single reports.
    """

    area: BoundingBox = field(default_factory=lambda: BoundingBox(47.25, 48.75, -123.5, -122.2))
    terminal_radius_m: float = 300.0
    max_trip_minutes: int = 240
    max_speed_knots: float = 40.0
    max_trip_knots: float = 25.0


INGEST = AisIngestConfig()
GEO = GeoConfig()
