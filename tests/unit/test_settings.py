"""Unit tests for ferry_lakehouse.config.settings — the project config module.

Pure Python: no Spark, no Databricks connection. These run offline with
`uv run pytest tests/unit`.
"""

from dataclasses import FrozenInstanceError
from datetime import date

import pytest

from ferry_lakehouse.config.settings import (
    AisIngestConfig,
    CatalogConfig,
    FerryLakehouseConfig,
    GeoConfig,
    PathConfig,
    config,
)


class TestCatalogConfig:
    """Tests for the CatalogConfig frozen dataclass."""

    def test_defaults_are_prod_names(self):
        """Defaults must be prod, so a missing override never lands in someone's sandbox."""
        cfg = CatalogConfig()
        assert cfg.catalog == "ferrylakehouse"
        assert cfg.bronze_schema == "bronze"
        assert cfg.silver_schema == "silver"
        assert cfg.gold_schema == "gold"

    def test_bronze_produces_fully_qualified_name(self):
        cfg = CatalogConfig(bronze_schema="bronze")
        assert cfg.bronze("bronze_ais_positions") == ("ferrylakehouse.bronze.bronze_ais_positions")

    def test_silver_produces_fully_qualified_name(self):
        cfg = CatalogConfig(silver_schema="dgn_ousmane_silver")
        assert cfg.silver("silver_ports_wsf") == ("ferrylakehouse.dgn_ousmane_silver.silver_ports_wsf")

    def test_gold_produces_fully_qualified_name(self):
        cfg = CatalogConfig(gold_schema="gold")
        assert cfg.gold("gold_ferry_trips") == "ferrylakehouse.gold.gold_ferry_trips"

    def test_catalog_config_is_immutable(self):
        """Frozen dataclass must refuse attribute mutation."""
        cfg = CatalogConfig()
        with pytest.raises(FrozenInstanceError):
            cfg.catalog = "evil"


class TestFerryLakehouseConfig:
    """Tests for the top-level config object."""

    def test_default_singleton_has_expected_values(self):
        assert config.catalog.catalog == "ferrylakehouse"
        assert config.raw_volume_path == "/Volumes/ferrylakehouse/bronze/raw_ais"
        assert config.raw_volume_name == "ferrylakehouse.bronze.raw_ais"

    def test_override_returns_new_object(self):
        """override_from_widgets should be pure — original config unchanged."""
        original = FerryLakehouseConfig()
        updated = original.override(bronze_schema="dgn_ousmane_bronze")

        # Original untouched
        assert original.catalog.bronze_schema == "bronze"
        # New object reflects the override
        assert updated.catalog.bronze_schema == "dgn_ousmane_bronze"
        # Other fields preserved
        assert updated.catalog.catalog == "ferrylakehouse"
        assert updated.catalog.silver_schema == "silver"

    def test_override_with_all_schemas(self):
        updated = FerryLakehouseConfig().override(
            bronze_schema="b",
            silver_schema="s",
            gold_schema="g",
        )
        assert updated.catalog.bronze_schema == "b"
        assert updated.catalog.silver_schema == "s"
        assert updated.catalog.gold_schema == "g"

    def test_empty_widget_value_falls_back_to_default(self):
        """An unset widget returns '' — that must not produce 'catalog..table'."""
        updated = FerryLakehouseConfig().override(bronze_schema="")
        assert updated.catalog.bronze_schema == "bronze"
        assert ".." not in updated.catalog.bronze("t")

    def test_volume_path_follows_overridden_schema(self):
        """The raw volume must move with the schema, or dev writes into prod storage."""
        updated = FerryLakehouseConfig().override(bronze_schema="dgn_ousmane_bronze")
        assert updated.raw_volume_path == ("/Volumes/ferrylakehouse/dgn_ousmane_bronze/raw_ais")


class TestPathConfig:
    """Tests for PathConfig."""

    def test_volume_path_points_to_uc_volume(self):
        result = PathConfig().volume_path("ferrylakehouse", "bronze")
        assert result == "/Volumes/ferrylakehouse/bronze/raw_ais"

    def test_volume_name_is_three_part(self):
        result = PathConfig().volume_name("ferrylakehouse", "bronze")
        assert result.count(".") == 2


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
