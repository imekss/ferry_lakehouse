"""Bronze transform: both NOAA header styles must land in one identical schema."""

from datetime import date

from pyspark.sql import functions as F

from ferry_lakehouse.transforms.bronze import (
    BRONZE_COLUMNS,
    filter_vessel_types,
    normalize_noaa_columns,
    prepare_bronze,
)

# Real header of AIS_2021_01_01.csv (note NOAA's "TranscieverClass" typo).
LEGACY_HEADER = [
    "MMSI",
    "BaseDateTime",
    "LAT",
    "LON",
    "SOG",
    "COG",
    "Heading",
    "VesselName",
    "IMO",
    "CallSign",
    "VesselType",
    "Status",
    "Length",
    "Width",
    "Draft",
    "Cargo",
    "TranscieverClass",
]
LEGACY_ROW = (
    "366772990",
    "2021-01-01T08:00:00",
    "47.6025",
    "-122.3404",
    "0.1",
    "201.3",
    "511",
    "WENATCHEE",
    "IMO9150262",
    "WCZ7344",
    "60",
    "0",
    "140",
    "27",
    "5.2",
    "60",
    "A",
)


def _legacy_df(spark, rows=(LEGACY_ROW,)):
    return spark.createDataFrame(list(rows), LEGACY_HEADER)


def test_legacy_header_maps_to_canonical_columns(spark):
    out = normalize_noaa_columns(_legacy_df(spark))

    assert tuple(out.columns) == BRONZE_COLUMNS
    row = out.first()
    assert row["mmsi"] == "366772990"
    assert row["latitude"] == "47.6025"
    assert row["vessel_type"] == "60"
    assert row["transceiver"] == "A"


def test_new_header_maps_to_the_same_schema(spark):
    new_style = spark.createDataFrame(
        [("366772990", "2025-01-01T08:00:00", "-122.3404", "47.6025", "60")],
        ["mmsi", "base_date_time", "longitude", "latitude", "vessel_type"],
    )

    out = normalize_noaa_columns(new_style)

    assert tuple(out.columns) == BRONZE_COLUMNS
    assert out.schema == normalize_noaa_columns(_legacy_df(spark)).schema
    row = out.first()
    assert (row["latitude"], row["longitude"]) == ("47.6025", "-122.3404")
    assert row["heading"] is None  # not supplied -> typed null, not a missing column


def test_filter_vessel_types_keeps_passenger_block_and_drops_garbage(spark):
    rows = [("60",), ("69",), ("70",), ("37",), ("",), ("abc",), (None,)]
    df = spark.createDataFrame(rows, "vessel_type string")

    kept = [r.vessel_type for r in filter_vessel_types(df, range(60, 70)).collect()]

    assert sorted(kept) == ["60", "69"]


def test_prepare_bronze_adds_lineage_columns(spark):
    url = "https://example.test/AIS_2021_01_01.zip"
    out = prepare_bronze(_legacy_df(spark), ais_date=date(2021, 1, 1), source_url=url, vessel_types=range(60, 70))

    row = out.first()
    assert row["ais_date"] == date(2021, 1, 1)
    assert row["_source_url"] == url
    assert out.where(F.col("_ingested_at").isNull()).count() == 0
