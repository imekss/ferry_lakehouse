"""
ferry_lakehouse project configuration.

Centralises catalog, schema, volume paths, and ingest settings. Notebooks and
modules import from here — no hardcoded catalog/schema strings scattered across
the codebase.

Usage:
    from ferry_lakehouse.config.settings import config

    # Get a fully-qualified table name
    bronze_table = config.catalog.bronze("bronze_ais_positions")
    # "ferrylakehouse.bronze.bronze_ais_positions" — bronze is shared by dev and prod

Environment awareness comes from the bundle, not from this file. Jobs pass
catalog/schema as notebook widgets; DLT pipelines pass them through the
pipeline's `configuration:` block. Either way the values reach `config.override(...)`.

The defaults below are the PROD names on purpose. A forgotten override then
fails loudly on permissions rather than silently writing into — or reading
from — someone's personal dev sandbox.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date


@dataclass(frozen=True)
class CatalogConfig:
    """
    Unity Catalog namespace configuration.

    One catalog (ferrylakehouse) holds ALL schemas. Dev and prod differ only in
    schema names:
        prod → bronze / silver / gold
        dev  → bronze / <user>_silver / <user>_gold

    Bronze is shared: the pipeline reads the same bronze in both targets. Only
    a test run of the NOAA backfill in dev writes to <user>_bronze.
    """

    catalog: str = "ferrylakehouse"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"

    def bronze(self, table: str) -> str:
        """Fully-qualified bronze table name: ferrylakehouse.<bronze_schema>.<table>"""
        return f"{self.catalog}.{self.bronze_schema}.{table}"

    def silver(self, table: str) -> str:
        """Fully-qualified silver table name."""
        return f"{self.catalog}.{self.silver_schema}.{table}"

    def gold(self, table: str) -> str:
        """Fully-qualified gold table name."""
        return f"{self.catalog}.{self.gold_schema}.{table}"


@dataclass(frozen=True)
class PathConfig:
    """
    Storage paths for raw data.

    Raw AIS archives land in a UC Volume under the bronze schema. Resolved
    per-environment at runtime, so dev users stage downloads in their own
    <user>_bronze volume and prod stages in the shared bronze volume.
    """

    raw_volume: str = "raw_ais"

    def volume_name(self, catalog: str, bronze_schema: str) -> str:
        """Three-part volume identifier, for CREATE VOLUME IF NOT EXISTS."""
        return f"{catalog}.{bronze_schema}.{self.raw_volume}"

    def volume_path(self, catalog: str, bronze_schema: str) -> str:
        """Filesystem path to the volume, for open()/urlretrieve()."""
        return f"/Volumes/{catalog}/{bronze_schema}/{self.raw_volume}"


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

    Writes are idempotent per day (Delta ``replaceWhere`` on ``ais_date``), so
    re-running a date range replaces those days instead of duplicating them.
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

    ``h3_resolution``: res 9 cells are ~175 m across, used to tag terminals
    for cheap cell-based lookups on Databricks.
    """

    area: BoundingBox = field(default_factory=lambda: BoundingBox(47.25, 48.75, -123.5, -122.2))
    terminal_radius_m: float = 300.0
    max_trip_minutes: int = 240
    h3_resolution: int = 9


@dataclass(frozen=True)
class FerryLakehouseConfig:
    """Top-level project configuration — composition of the sub-configs above."""

    catalog: CatalogConfig = field(default_factory=CatalogConfig)
    paths: PathConfig = field(default_factory=PathConfig)
    ingest: AisIngestConfig = field(default_factory=AisIngestConfig)
    geo: GeoConfig = field(default_factory=GeoConfig)

    @property
    def raw_volume_name(self) -> str:
        """Volume identifier for the current catalog + bronze_schema."""
        return self.paths.volume_name(self.catalog.catalog, self.catalog.bronze_schema)

    @property
    def raw_volume_path(self) -> str:
        """Volume filesystem path for the current catalog + bronze_schema."""
        return self.paths.volume_path(self.catalog.catalog, self.catalog.bronze_schema)

    def override(
        self,
        catalog: str | None = None,
        bronze_schema: str | None = None,
        silver_schema: str | None = None,
        gold_schema: str | None = None,
    ) -> FerryLakehouseConfig:
        """
        Return a new config with catalog/schemas overridden at runtime.

        Two callers, both ultimately fed by databricks.yml:

        In a JOB notebook, values arrive as widgets:

            config = config.override(
                catalog=dbutils.widgets.get("catalog"),
                bronze_schema=dbutils.widgets.get("bronze_schema"),
            )

        In a DLT pipeline, widgets do not exist — values arrive through the
        pipeline's `configuration:` block and are read from the Spark conf:

            config = config.override(
                catalog=spark.conf.get("catalog", ""),
                bronze_schema=spark.conf.get("bronze_schema", ""),
            )

        This is the ONLY thing that makes a notebook dev/prod aware. Empty
        strings count as "not supplied", so an unset widget falls back to the
        default rather than producing a table name with an empty schema segment.
        """
        new_catalog = CatalogConfig(
            catalog=catalog or self.catalog.catalog,
            bronze_schema=bronze_schema or self.catalog.bronze_schema,
            silver_schema=silver_schema or self.catalog.silver_schema,
            gold_schema=gold_schema or self.catalog.gold_schema,
        )
        return FerryLakehouseConfig(
            catalog=new_catalog,
            paths=self.paths,
            ingest=self.ingest,
            geo=self.geo,
        )


# Default config instance — importable from anywhere as:
#   from ferry_lakehouse.config.settings import config
config = FerryLakehouseConfig()
