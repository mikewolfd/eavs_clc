"""Fill the ``districts`` column of ``src/data/zip_places.csv`` with 120th Congress districts.

HUD publishes its own ZIP code to district list, but it uses the 119th Congress, and nine states
have drawn new lines since. Some of its rows are older still: it puts 78704 in Austin in Texas
District 21, which left the area in 2023. So this matches ZIP codes to districts
block by block, from three Census files:

* the 120th Congress block file (``cd120.zip``), which gives each 2020 block its district
* the 2020 ZIP Code Tabulation Area (ZCTA) to block file, 1 GB
* each state's 2020 redistricting file (PL 94-171), for the number of homes in each block

Run it after ``build_zip_lookup.py``::

    uv run python scripts/zip_lookup/match_districts.py path/to/download/folder

A ZIP code's share in a district is its share of 2020 homes, or of land where it has no homes, such
as an office tower with its own ZIP code. ZCTAs are the Census Bureau's version of ZIP codes and
leave out post office boxes. Those get a district only when their whole county is in one. The rest
get none, and the site says so.

For ZIP codes that cross both county and district lines, ``county_districts`` lists the districts in
each county's part (``48085:4804,4826``), so a reader who picks a county sees fewer wrong ones.
Running this twice changes nothing.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from zipfile import ZipFile

import httpx
import pandas as pd

from scripts.zip_lookup.build_zip_lookup import OUTPUT

CENSUS: str = "https://www2.census.gov"
CD120_URL: str = (
    f"{CENSUS}/programs-surveys/decennial/rdo/mapping-files/2027/"
    "120-congressional-district-befs/cd120.zip"
)
ZCTA_BLOCK_URL: str = (
    f"{CENSUS}/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_tabblock20_natl.txt"
)
PL_URL: str = (
    f"{CENSUS}/programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171/"
    "{name}/{abbr}2020.pl.zip"
)
# The Census Bureau's folder for each state.
STATE_FOLDERS: dict[str, str] = {
    "AL": "Alabama",
    "AK": "Alaska",
    "AZ": "Arizona",
    "AR": "Arkansas",
    "CA": "California",
    "CO": "Colorado",
    "CT": "Connecticut",
    "DE": "Delaware",
    "DC": "District_of_Columbia",
    "FL": "Florida",
    "GA": "Georgia",
    "HI": "Hawaii",
    "ID": "Idaho",
    "IL": "Illinois",
    "IN": "Indiana",
    "IA": "Iowa",
    "KS": "Kansas",
    "KY": "Kentucky",
    "LA": "Louisiana",
    "ME": "Maine",
    "MD": "Maryland",
    "MA": "Massachusetts",
    "MI": "Michigan",
    "MN": "Minnesota",
    "MS": "Mississippi",
    "MO": "Missouri",
    "MT": "Montana",
    "NE": "Nebraska",
    "NV": "Nevada",
    "NH": "New_Hampshire",
    "NJ": "New_Jersey",
    "NM": "New_Mexico",
    "NY": "New_York",
    "NC": "North_Carolina",
    "ND": "North_Dakota",
    "OH": "Ohio",
    "OK": "Oklahoma",
    "OR": "Oregon",
    "PA": "Pennsylvania",
    "RI": "Rhode_Island",
    "SC": "South_Carolina",
    "SD": "South_Dakota",
    "TN": "Tennessee",
    "TX": "Texas",
    "UT": "Utah",
    "VT": "Vermont",
    "VA": "Virginia",
    "WA": "Washington",
    "WV": "West_Virginia",
    "WI": "Wisconsin",
    "WY": "Wyoming",
}
# Positions in the PL 94-171 files: geography header, then segment 2 (tables P3, P4 and H1).
GEO_SUMLEV, GEO_LOGRECNO, GEO_GEOCODE = 2, 7, 9
SEG_LOGRECNO, SEG_HOMES = 4, 5 + 71 + 73
BLOCK_LEVEL: str = "750"


def fetch(url: str, folder: Path) -> Path:
    """Download a file once."""
    path = folder / url.rsplit("/", 1)[1]
    if not path.exists():
        partial = path.with_suffix(path.suffix + ".part")
        with httpx.stream("GET", url, timeout=120, follow_redirects=True) as res:
            res.raise_for_status()
            with partial.open("wb") as out:
                for chunk in res.iter_bytes():
                    out.write(chunk)
        partial.rename(path)
    return path


def block_homes(path: Path, abbr: str) -> pd.Series:
    """Number of homes in each block of one state."""
    read = {"sep": "|", "header": None, "dtype": str, "encoding": "latin-1"}
    with ZipFile(path) as z:
        with z.open(f"{abbr}geo2020.pl") as f:
            geo = pd.read_csv(f, usecols=[GEO_SUMLEV, GEO_LOGRECNO, GEO_GEOCODE], **read)
        with z.open(f"{abbr}000022020.pl") as f:
            seg = pd.read_csv(f, usecols=[SEG_LOGRECNO, SEG_HOMES], **read)
    geo = geo.loc[geo[GEO_SUMLEV] == BLOCK_LEVEL]
    homes = seg.set_index(SEG_LOGRECNO)[SEG_HOMES].astype("int64")
    return pd.Series(homes.loc[geo[GEO_LOGRECNO]].to_numpy(), index=geo[GEO_GEOCODE].to_numpy())


def block_districts(folder: Path) -> pd.Series:
    """The 120th Congress district of each block."""
    with ZipFile(fetch(CD120_URL, folder)) as z, z.open("NationalCD120.txt") as f:
        # ``index_col`` would drop the leading zeros: pandas 2 ignores ``dtype`` for it.
        return pd.read_csv(f, dtype=str, usecols=["GEOID", "CDFP"]).set_index("GEOID")["CDFP"]


def block_zctas(folder: Path) -> pd.DataFrame:
    """The ZCTA of each block, empty where it has none, and the block's land area."""
    table = pd.read_csv(
        fetch(ZCTA_BLOCK_URL, folder),
        sep="|",
        dtype=str,
        encoding="utf-8-sig",
        usecols=["GEOID_ZCTA5_20", "GEOID_TABBLOCK_20", "AREALAND_PART"],
    ).set_index("GEOID_TABBLOCK_20")
    table.columns = ["zcta", "land"]
    return table.fillna({"zcta": ""})


def load_homes(folder: Path, cds: pd.Series, zctas: pd.Series) -> pd.DataFrame:
    """Number of homes for each ZCTA, county and district, in the 50 states and D.C."""
    parts = []
    for state, name in STATE_FOLDERS.items():
        abbr = state.lower()
        homes = block_homes(fetch(PL_URL.format(name=name, abbr=abbr), folder), abbr)
        homes = homes.loc[homes > 0]
        blocks = pd.DataFrame(
            {
                "homes": homes.to_numpy(),
                "zcta": zctas.reindex(homes.index).fillna("").to_numpy(),
                "county": homes.index.str[:5],
                "district": homes.index.str[:2] + cds.loc[homes.index].to_numpy(),
            }
        )
        parts.append(blocks.groupby(["zcta", "county", "district"], as_index=False).sum())
    out = pd.concat(parts, ignore_index=True)
    out["state"] = out["county"].str[:2]
    return out


def load_land(cds: pd.Series, blocks: pd.DataFrame, homes: pd.DataFrame) -> pd.DataFrame:
    """Land area for each ZCTA, county and district, where the ZCTA has no homes in that state."""
    blocks = blocks.loc[blocks["zcta"] != ""]
    geoids = blocks.index
    out = pd.DataFrame(
        {
            "land": blocks["land"].astype("int64").to_numpy(),
            "zcta": blocks["zcta"].to_numpy(),
            "county": geoids.str[:5],
            "state": geoids.str[:2],
            "district": geoids.str[:2] + cds.reindex(geoids).to_numpy(),
        }
    )
    has_homes = pd.MultiIndex.from_frame(homes[["zcta", "state"]])
    out = out.loc[
        (out["land"] > 0)
        & out["district"].notna()
        & out["state"].isin(homes["state"].unique())
        & ~pd.MultiIndex.from_frame(out[["zcta", "state"]]).isin(has_homes)
    ]
    return out.groupby(["zcta", "county", "state", "district"], as_index=False)["land"].sum()


def parse(packed: str) -> list[tuple[str, float]]:
    return [(g, float(s)) for g, s in (pair.split(":") for pair in packed.split())]


def rematch(table: pd.DataFrame, homes: pd.DataFrame, land: pd.DataFrame) -> pd.DataFrame:
    """The new ``districts`` and ``county_districts`` columns, largest share first."""
    # No ZIP code is in both tables for the same state, so homes and land never add up together.
    sizes = pd.concat(
        [homes.rename(columns={"homes": "size"}), land.rename(columns={"land": "size"})]
    )
    by_zip = sizes.groupby(["zcta", "state", "district"])["size"].sum()
    shares = by_zip / by_zip.groupby(level=[0, 1]).transform("sum")
    zip_shares: dict[tuple[str, str], list[tuple[str, float]]] = {}
    for (zcta, state, district), share in shares.items():
        zip_shares.setdefault((zcta, state), []).append((district, float(share)))
    county_districts = homes.groupby("county")["district"].agg(set).to_dict()
    state_districts = homes.groupby("state")["district"].agg(set).to_dict()

    in_part: dict[tuple[str, str], list[str]] = {}
    for row in sizes.sort_values(["size", "district"], ascending=[False, True]).itertuples():
        in_part.setdefault((row.zcta, row.county), []).append(row.district)

    column, part_column = [], []
    for row in table.itertuples(index=False):
        counties = parse(row.counties)
        states = {g[:2] for g, _ in counties} & state_districts.keys()
        out: list[tuple[str, float]] = []
        for state in sorted(states):
            weight = sum(s for g, s in counties if g[:2] == state)
            found = zip_shares.get((row.zip5, state))
            if found is None:
                # Connecticut's county codes changed in 2022, so a county may be missing here.
                reached = set().union(
                    *(
                        county_districts.get(g, state_districts[state])
                        for g, _ in counties
                        if g[:2] == state
                    )
                )
                found = [(reached.pop(), 1.0)] if len(reached) == 1 else []
            out += [(g, s * weight) for g, s in found]
        out.sort(key=lambda pair: (-pair[1], pair[0]))
        column.append(" ".join(f"{g}:{s:.5g}" for g, s in out))
        parts = [
            f"{g}:{','.join(in_part[row.zip5, g])}" for g, _ in counties if (row.zip5, g) in in_part
        ]
        part_column.append(" ".join(parts) if len(out) > 1 and len(counties) > 1 else "")
    return pd.DataFrame({"districts": column, "county_districts": part_column}, index=table.index)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="Where to keep the downloaded Census files")
    args = parser.parse_args()
    args.folder.mkdir(parents=True, exist_ok=True)
    table = pd.read_csv(OUTPUT, dtype=str, keep_default_na=False)
    cds = block_districts(args.folder)
    blocks = block_zctas(args.folder)
    homes = load_homes(args.folder, cds, blocks["zcta"])
    land = load_land(cds, blocks, homes)
    table[["districts", "county_districts"]] = rematch(table, homes, land)
    table.to_csv(OUTPUT, index=False, lineterminator="\n")
    print(f"Updated {OUTPUT}")


if __name__ == "__main__":
    main()
