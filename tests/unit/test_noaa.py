"""NOAA archive download/extract helpers — pure Python, no Spark, no network."""

import zipfile
from datetime import date

import pytest
import zstandard

from ferry_lakehouse.ingest.noaa import daterange, download, extract_csv

CSV = b"MMSI,BaseDateTime,LAT,LON\n366000001,2021-01-01T00:00:00,47.6,-122.3\n"


class TestDaterange:
    def test_is_inclusive_on_both_ends(self):
        assert list(daterange(date(2021, 1, 30), date(2021, 2, 1))) == [
            date(2021, 1, 30),
            date(2021, 1, 31),
            date(2021, 2, 1),
        ]

    def test_single_day(self):
        assert list(daterange(date(2021, 1, 1), date(2021, 1, 1))) == [date(2021, 1, 1)]

    def test_rejects_reversed_range(self):
        with pytest.raises(ValueError, match="before start"):
            list(daterange(date(2021, 1, 2), date(2021, 1, 1)))


class TestExtractCsv:
    def test_zip(self, tmp_path):
        archive = tmp_path / "AIS_2021_01_01.zip"
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("AIS_2021_01_01.csv", CSV)

        out = extract_csv(archive, tmp_path / "out" / "day.csv")

        assert out.read_bytes() == CSV

    def test_zst(self, tmp_path):
        archive = tmp_path / "ais-2025-01-01.csv.zst"
        archive.write_bytes(zstandard.ZstdCompressor().compress(CSV))

        out = extract_csv(archive, tmp_path / "day.csv")

        assert out.read_bytes() == CSV

    def test_zip_with_several_csvs_is_rejected(self, tmp_path):
        archive = tmp_path / "bad.zip"
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("a.csv", CSV)
            zf.writestr("b.csv", CSV)

        with pytest.raises(ValueError, match="exactly one CSV"):
            extract_csv(archive, tmp_path / "day.csv")

    def test_unknown_archive_type_is_rejected(self, tmp_path):
        archive = tmp_path / "day.gz"
        archive.write_bytes(b"")
        with pytest.raises(ValueError, match="unsupported"):
            extract_csv(archive, tmp_path / "day.csv")


def test_download_creates_missing_parent_directories(tmp_path):
    """Regression: the old notebook wrote into <volume>/tmp/ without creating it."""
    source = tmp_path / "source.zip"
    source.write_bytes(b"payload")
    dest = tmp_path / "volume" / "tmp" / "source.zip"

    download(source.as_uri(), dest)

    assert dest.read_bytes() == b"payload"
