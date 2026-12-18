"""
Download and unpack NOAA daily AIS archives.

Plain Python — no Spark — so it runs anywhere and is unit tested offline.
``ferry_lakehouse.jobs.load_noaa`` wires these functions to a UC Volume path.
"""

from __future__ import annotations

import shutil
import urllib.request
import zipfile
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path


def daterange(start: date, end: date) -> Iterator[date]:
    """Yield every day from ``start`` to ``end``, both inclusive."""
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    for n in range((end - start).days + 1):
        yield start + timedelta(days=n)


def download(url: str, dest: Path, timeout: int = 300) -> Path:
    """Stream ``url`` to ``dest``, creating parent directories as needed."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(url, timeout=timeout) as resp, dest.open("wb") as out:
        shutil.copyfileobj(resp, out)
    return dest


def extract_csv(archive: Path, csv_path: Path) -> Path:
    """
    Decompress a NOAA archive (``.zip`` or ``.zst``) to a single CSV file.

    Streams in both cases, so a multi-GB day never has to fit in memory.
    """
    csv_path.parent.mkdir(parents=True, exist_ok=True)

    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as zf:
            members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
            if len(members) != 1:
                raise ValueError(f"expected exactly one CSV in {archive.name}, found {members}")
            with zf.open(members[0]) as src, csv_path.open("wb") as out:
                shutil.copyfileobj(src, out)
        return csv_path

    if archive.suffix == ".zst":
        import zstandard  # imported lazily: only needed for 2025+ archives

        with archive.open("rb") as src, csv_path.open("wb") as out:
            zstandard.ZstdDecompressor().copy_stream(src, out)
        return csv_path

    raise ValueError(f"unsupported archive type: {archive.name}")
