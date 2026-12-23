"""Build ``src/data/zip_places.csv``, the website's ZIP code lookup, from the HUD USPS crosswalks.

Run after ``companions.crosswalks.hud_zip`` has saved its Parquet files::

    uv run python scripts/zip_lookup/build_zip_lookup.py path/to/crosswalks/hud_zip

One row per ZIP code. ``counties`` and ``districts`` hold ``geoid:share`` pairs, largest first, where
the share is the part of the ZIP code's home addresses in that place. A ZIP code with no home
addresses (post office boxes, single businesses) uses its share of all addresses instead.
Districts are those of the 119th Congress, with Census codes (``1198`` for D.C.).
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from companions.crosswalks.hud_zip import NONVOTING_DELEGATE_HUD_TO_CENSUS

OUTPUT: Path = Path(__file__).resolve().parents[2] / "src" / "data" / "zip_places.csv"


def pack_shares(crosswalk: pd.DataFrame) -> pd.Series:
    """Join each ZIP code's places into ``geoid:share`` pairs, largest share first."""
    df = crosswalk.loc[:, ["zip5", "geoid", "res_ratio", "tot_ratio"]].copy()
    df[["res_ratio", "tot_ratio"]] = df[["res_ratio", "tot_ratio"]].astype("float64").fillna(0.0)
    has_homes = df.groupby("zip5")["res_ratio"].transform("sum") > 0
    df["share"] = df["res_ratio"].where(has_homes, df["tot_ratio"])
    df = df.loc[df["share"] > 0].sort_values(
        ["zip5", "share", "geoid"], ascending=[True, False, True]
    )
    df["pair"] = [f"{g}:{s:.5g}" for g, s in zip(df["geoid"], df["share"], strict=True)]
    return df.groupby("zip5")["pair"].agg(" ".join)


def build(hud_dir: Path, tag: str) -> pd.DataFrame:
    """Combine the county and district crosswalks into one row per ZIP code."""
    counties = pd.read_parquet(hud_dir / f"hud_zip_county_{tag}.parquet")
    districts = pd.read_parquet(hud_dir / f"hud_zip_cd119_{tag}.parquet")
    districts["geoid"] = districts["geoid"].replace(NONVOTING_DELEGATE_HUD_TO_CENSUS)
    names = counties.sort_values(["zip5", "tot_ratio"], ascending=[True, False]).drop_duplicates(
        "zip5"
    )
    out = names.set_index("zip5")[["city", "State_Abbr"]].rename(columns={"State_Abbr": "state"})
    out["city"] = out["city"].fillna("").str.title()
    out["counties"] = pack_shares(counties)
    out["districts"] = pack_shares(districts)
    out = out.dropna(subset=["counties"]).fillna("").sort_index()
    if out.empty or not out.index.str.fullmatch(r"\d{5}").all():
        raise ValueError("ZIP crosswalk is empty or has malformed ZIP codes")
    return out.reset_index()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("hud_dir", type=Path)
    parser.add_argument("--tag", default="2026q3")
    args = parser.parse_args()
    table = build(args.hud_dir, args.tag)
    table.to_csv(OUTPUT, index=False, lineterminator="\n")
    print(f"Wrote {len(table):,} ZIP codes to {OUTPUT}")


if __name__ == "__main__":
    main()
