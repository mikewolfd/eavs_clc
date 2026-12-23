"""Build ``src/data/county_districts.csv``: which congressional districts each county is in.

It counts the adults in each county's part of each 120th Congress district, block by block, from
three Census files:

* the 120th Congress block file (``cd120.zip``), which gives each 2020 block its district
* each state's 2020 redistricting file (PL 94-171), for the number of adults in each block
* the list of Connecticut towns by planning region, which replaced its counties in 2022

Run it with a folder to keep the downloads in; ``match_districts.py`` uses the same files::

    uv run python scripts/zip_lookup/build_county_districts.py path/to/download/folder

Build it again when the site moves to the districts of a new Congress.
"""

from __future__ import annotations

import argparse
from io import StringIO
from pathlib import Path
from zipfile import ZipFile

import pandas as pd

from scripts.zip_lookup.match_districts import (
    BLOCK_LEVEL,
    CENSUS,
    GEO_GEOCODE,
    GEO_LOGRECNO,
    GEO_SUMLEV,
    PL_URL,
    SEG_LOGRECNO,
    STATE_FOLDERS,
    block_districts,
    fetch,
)

OUTPUT: Path = Path(__file__).resolve().parents[2] / "src" / "data" / "county_districts.csv"
CT_TOWNS_URL: str = f"{CENSUS}/geo/docs/reference/ct_change/ct_cou_to_cousub_crosswalk.txt"
# Positions in the PL 94-171 files: the block's town, and all adults (first cell of table P3).
GEO_COUSUB, SEG_ADULTS = 17, 5


def block_adults(path: Path, abbr: str) -> pd.DataFrame:
    """Town and number of adults for each block of one state."""
    read = {"sep": "|", "header": None, "dtype": str, "encoding": "latin-1"}
    with ZipFile(path) as z:
        with z.open(f"{abbr}geo2020.pl") as f:
            cols = [GEO_SUMLEV, GEO_LOGRECNO, GEO_GEOCODE, GEO_COUSUB]
            geo = pd.read_csv(f, usecols=cols, **read)
        with z.open(f"{abbr}000022020.pl") as f:
            seg = pd.read_csv(f, usecols=[SEG_LOGRECNO, SEG_ADULTS], **read)
    geo = geo.loc[geo[GEO_SUMLEV] == BLOCK_LEVEL]
    adults = seg.set_index(SEG_LOGRECNO)[SEG_ADULTS].astype("int64")
    return pd.DataFrame(
        {
            "block": geo[GEO_GEOCODE].to_numpy(),
            "town": geo[GEO_COUSUB].to_numpy(),
            "adults": adults.loc[geo[GEO_LOGRECNO]].to_numpy(),
        }
    )


def planning_regions(text: str) -> dict[str, str]:
    """Connecticut town code to planning region code. The file's headings hold line breaks."""
    towns = pd.read_csv(StringIO(text), sep="|", dtype=str)
    towns.columns = [" ".join(c.split()) for c in towns.columns]
    region = next(c for c in towns.columns if c.startswith("NEW_COUNTYFP"))
    town = next(c for c in towns.columns if c.startswith("COUSUBFP"))
    return dict(zip(towns[town], "09" + towns[region], strict=True))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="Where to keep the downloaded Census files")
    args = parser.parse_args()
    args.folder.mkdir(parents=True, exist_ok=True)

    cds = block_districts(args.folder)
    regions = planning_regions(fetch(CT_TOWNS_URL, args.folder).read_text(encoding="utf-8-sig"))

    parts = []
    for state, name in STATE_FOLDERS.items():
        abbr = state.lower()
        blocks = block_adults(fetch(PL_URL.format(name=name, abbr=abbr), args.folder), abbr)
        blocks = blocks.loc[blocks["adults"] > 0]
        county = blocks["town"].map(regions) if state == "CT" else blocks["block"].str[:5]
        if county.isna().any():
            raise ValueError(f"{state}: some blocks have no county")
        district = blocks["block"].str[:2] + cds.loc[blocks["block"]].to_numpy()
        parts.append(
            blocks.groupby([county.rename("county"), district.rename("district")])["adults"].sum()
        )
    out = pd.concat(parts).reset_index().sort_values(["county", "district"])
    out.to_csv(OUTPUT, index=False, lineterminator="\n")
    print(f"Saved {len(out):,} rows to {OUTPUT}")


if __name__ == "__main__":
    main()
