"""Unit tests for ferry_lakehouse.config.settings — the project config module.

Pure Python: no Spark, no Databricks connection. These run offline with
`uv run pytest tests/unit`.
"""

from dataclasses import FrozenInstanceError
from datetime import date

import pytest

from ferry_lakehouse.config.settings import AisIngestConfig, GeoConfig, Tables

DEV = Tables(
    catalog="ferrylakehouse",
    bronze_schema="bronze",
    silver_schema="dev_dgn_ousmane_silver",
    gold_schema="dev_dgn_ousmane_gold",
)


class TestTables:
    """Table names are built only from what the bundle passes in."""

    def test_fully_qualified_names(self):
        assert DEV.bronze("bronze_ais_positions") == "ferrylakehouse.bronze.bronze_ais_positions"
        assert DEV.silver("silver_ports_wsf") == "ferrylakehouse.dev_dgn_ousmane_silver.silver_ports_wsf"
        assert DEV.gold("gold_ferry_trips") == "ferrylakehouse.dev_dgn_ousmane_gold.gold_ferry_trips"

    @pytest.mark.parametrize("missing", ["catalog", "bronze_schema", "silver_schema", "gold_schema"])
    def test_an_unset_parameter_raises_instead_of_falling_back(self, missing):
        """An unset job or pipeline parameter arrives as ''; it must not become a default schema."""
        values = {"catalog": "c", "bronze_schema": "b", "silver_schema": "s", "gold_schema": "g", missing: ""}
        with pytest.raises(ValueError, match=missing):
            Tables(**values)

    def test_the_job_needs_no_silver_or_gold_schema(self):
        job = Tables(catalog="ferrylakehouse", bronze_schema="dev_dgn_ousmane_bronze")
        assert job.bronze("t") == "ferrylakehouse.dev_dgn_ousmane_bronze.t"
        with pytest.raises(ValueError, match="silver_schema"):
            job.silver("t")

    def test_from_conf_reads_the_pipeline_configuration(self):
        tables = Tables.from_conf(
            {"catalog": "ferrylakehouse", "bronze_schema": "bronze", "silver_schema": "silver", "gold_schema": "gold"}
        )
        assert tables.gold("t") == "ferrylakehouse.gold.t"

    def test_from_conf_raises_on_a_missing_key(self):
        with pytest.raises(ValueError, match="gold_schema"):
            Tables.from_conf({"catalog": "c", "bronze_schema": "b", "silver_schema": "s"})

    def test_raw_volume_follows_the_bronze_schema(self):
        """The backfill stages archives next to the table it writes, so dev never stages in prod's volume."""
        job = Tables(catalog="ferrylakehouse", bronze_schema="dev_dgn_ousmane_bronze")
        assert job.raw_volume_name == "ferrylakehouse.dev_dgn_ousmane_bronze.raw_ais"
        assert job.raw_volume_path == "/Volumes/ferrylakehouse/dev_dgn_ousmane_bronze/raw_ais"

    def test_is_immutable(self):
        with pytest.raises(FrozenInstanceError):
            DEV.catalog = "other"


class TestAisIngestConfig:
    """Tests for AisIngestConfig."""

    def test_vessel_types_cover_passenger_block(self):
        """AIS codes 60-69 are the passenger-vessel block — the whole point of this lakehouse."""
        cfg = AisIngestConfig()
        assert cfg.vessel_types == tuple(range(60, 70))
        assert 60 in cfg.vessel_types and 69 in cfg.vessel_types
        assert 59 not in cfg.vessel_types and 70 not in cfg.vessel_types

    def test_bronze_table_name(self):
        assert AisIngestConfig().bronze_table == "bronze_ais_positions"

    def test_url_for_legacy_years_uses_zip_archive(self):
        """Regression: the old .csv.zst pattern 404s for 2021; NOAA serves AIS_YYYY_MM_DD.zip."""
        url = AisIngestConfig().url_for(date(2021, 1, 1))
        assert url == "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2021/AIS_2021_01_01.zip"

    def test_url_for_2025_onwards_uses_zst_archive(self):
        url = AisIngestConfig().url_for(date(2025, 3, 9))
        assert url == "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2025/ais-2025-03-09.csv.zst"


class TestGeoConfig:
    """Tests for GeoConfig."""

    def test_h3_resolution_is_9(self):
        """Res 9 (~175 m) separates adjacent ferry berths; coarser would merge them."""
        assert GeoConfig().h3_resolution == 9

    @pytest.mark.parametrize(
        ("name", "lat", "lon"),
        [
            ("Point Defiance (southernmost)", 47.306519, -122.514053),
            ("Sidney B.C. (westernmost)", 48.643114, -123.396739),
            ("Anacortes", 48.507351, -122.677),
            ("Mukilteo (easternmost)", 47.9506, -122.297),
        ],
    )
    def test_area_contains_every_wsf_terminal(self, name, lat, lon):
        area = GeoConfig().area
        assert area.min_lat <= lat <= area.max_lat, name
        assert area.min_lon <= lon <= area.max_lon, name

    def test_terminal_radius_is_smaller_than_closest_terminal_pair(self):
        """Shaw and Orcas are ~1.2 km apart: a radius above half that would tag one ping to both."""
        assert GeoConfig().terminal_radius_m < 600
