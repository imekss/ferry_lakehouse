"""
Write ``src/ferry_lakehouse/reference/wsf_terminals.csv`` again from the WSDOT
VesselWatch terminal feed. Run it when WSF opens, closes or moves a terminal,
then review the diff and commit it like any other change:

    uv run python scripts/refresh_wsf_terminals.py
    git diff src/ferry_lakehouse/reference/wsf_terminals.csv

``--from-file`` reads a saved copy of the feed instead of the network.

The vessel list has no such script: WSDOT's vessel feed does not give MMSIs,
so ``wsf_vessels.csv`` is edited by hand.
"""

from __future__ import annotations

import argparse
import urllib.request
from importlib.resources import files
from pathlib import Path

from ferry_lakehouse.reference import load_wsf_terminals, terminals_csv
from ferry_lakehouse.transforms.terminals import TERMINALS_URL, parse_wsf_terminals


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--from-file", type=Path, help="a saved copy of the feed")
    args = parser.parse_args()

    if args.from_file:
        feed = args.from_file.read_text()
    else:
        with urllib.request.urlopen(TERMINALS_URL, timeout=30) as response:
            feed = response.read().decode()

    target = Path(str(files("ferry_lakehouse.reference").joinpath("wsf_terminals.csv")))
    target.write_text(terminals_csv(parse_wsf_terminals(feed)))
    # The same checks the pipeline runs, so a bad feed is caught before the commit.
    print(f"{len(load_wsf_terminals())} terminals written to {target}")


if __name__ == "__main__":
    main()
