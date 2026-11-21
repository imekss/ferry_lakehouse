"""
Bronze: NOAA AIS CSV -> one stable raw schema.

Bronze keeps values exactly as landed (strings) — typing and cleaning are
silver's job. What bronze *does* guarantee is a stable column set, because NOAA
changed its header style in 2025:

    up to 2024: MMSI, BaseDateTime, LAT, LON, ..., VesselType, ..., TranscieverClass
    from 2025:  mmsi, base_date_time, latitude, longitude, ..., vessel_type, ..., transceiver

Without this mapping, a backfill spanning both years would either fail or
silently produce two half-empty sets of columns.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Canonical bronze columns, in output order.
BRONZE_COLUMNS: tuple[str, ...] = (
    "mmsi",
    "base_date_time",
    "latitude",
    "longitude",
    "sog",
    "cog",
    "heading",
    "vessel_name",
    "imo",
    "call_sign",
    "vessel_type",
    "status",
    "length",
    "width",
    "draft",
    "cargo",
    "transceiver",
)

# Legacy (<=2024) header -> canonical name. Keys are lower-cased for matching.
# "transcieverclass" is NOAA's own misspelling, kept on purpose.
_LEGACY_TO_CANONICAL: dict[str, str] = {
    "mmsi": "mmsi",
    "basedatetime": "base_date_time",
    "lat": "latitude",
    "lon": "longitude",
    "sog": "sog",
    "cog": "cog",
    "heading": "heading",
    "vesselname": "vessel_name",
    "imo": "imo",
    "callsign": "call_sign",
    "vesseltype": "vessel_type",
    "status": "status",
    "length": "length",
    "width": "width",
    "draft": "draft",
    "cargo": "cargo",
    "transcieverclass": "transceiver",
    "transceiverclass": "transceiver",
}


def _canonical(name: str) -> str:
    key = name.strip().lower()
    return _LEGACY_TO_CANONICAL.get(key, key)


def normalize_noaa_columns(df: DataFrame) -> DataFrame:
    """
    Rename either NOAA header style to ``BRONZE_COLUMNS``.

    Columns NOAA did not supply come back as typed nulls, and unknown extra
    columns are dropped, so every day's output has exactly the same schema.
    """
    present = {_canonical(c): c for c in df.columns}
    return df.select(
        *[
            F.col(f"`{present[c]}`").cast("string").alias(c) if c in present else F.lit(None).cast("string").alias(c)
            for c in BRONZE_COLUMNS
        ]
    )


def filter_vessel_types(df: DataFrame, vessel_types: Iterable[int]) -> DataFrame:
    """Keep rows whose AIS vessel type is in ``vessel_types``. Unparseable types are dropped."""
    vessel_type = F.expr("try_cast(vessel_type AS INT)")
    return df.where(vessel_type.isin(list(vessel_types)))


def add_ingest_metadata(df: DataFrame, ais_date: date, source_url: str) -> DataFrame:
    """
    Add lineage columns.

    ``ais_date`` is also the idempotency key: the backfill overwrites exactly
    one ``ais_date`` per write (Delta ``replaceWhere``), so re-runs replace a
    day instead of appending a duplicate copy of it.
    """
    return (
        df.withColumn("ais_date", F.lit(ais_date).cast("date"))
        .withColumn("_source_url", F.lit(source_url))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def prepare_bronze(raw: DataFrame, ais_date: date, source_url: str, vessel_types: Iterable[int]) -> DataFrame:
    """Full bronze step for one NOAA day: normalize -> filter passenger vessels -> add lineage."""
    normalized = normalize_noaa_columns(raw)
    passengers = filter_vessel_types(normalized, vessel_types)
    return add_ingest_metadata(passengers, ais_date=ais_date, source_url=source_url)
