#!/usr/bin/env python3
"""Track 2 Builder: Multi-State Ballot-Level Mail Rejection, Cure, and Return Archives.

Generates five zero-PII Tier C Parquets + sibling `.sha256.json` receipts:
1. ``ucs_7county_precinct_rejections.parquet`` (doi:10.7910/DVN/DZKGSJ, CC-BY-NC-4.0)
2. ``wa_signature_late_rejections.parquet`` (doi:10.7910/DVN/JHRTN6, CC0-1.0)
3. ``street_50state_sigrej_2010_2022.parquet`` (doi:10.7910/DVN/5YRY9T, CC0-1.0)
4. ``tx_sb1_mail_rejections_county.parquet`` (doi:10.7910/DVN/PYXNDA, CC0-1.0):
   Aggregated strictly from individual TX SB 1 files to PII-free county x election x stage x
   rejection-subcode summaries with primary + complementary k >= 11 suppression; raw `.xlsx`
   files are zero-overwritten and unlinked inside ``try/finally``.
5. ``wi_md_or_az_mail_returns_2024_2026.parquet``:
   Live WI WEC 2026 county + muni-day cumulative CSVs, MD SBE 2024 PG24 & 2026 GG26 county x
   party Sent/Received/Accepted workbooks, Maricopa AZ ArcGIS EV Return Statistics, and
   OR Socrata ``rxzj-n3di`` daily ballot returns.

Also audits core ``timeseries.parquet`` 2024 EAVS V2 ``mail_cure_*`` coverage in the receipt.
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import io
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from scripts.dreams.mail_eric_birdie.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    build_http_client,
    bytes_sha256,
    download_stream_to_file,
    load_dim_county_lookup,
    norm_county_name,
    secure_shred_dir,
    secure_shred_file,
    state_to_abbr,
    write_parquet_and_receipt,
)

DV_FILE_BASE: str = "https://dataverse.harvard.edu/api/access/datafile"

# Harvard Dataverse verified non-restricted file IDs
UCS_FILES: tuple[tuple[int, int, str], ...] = (
    (2016, 13464098, "full_2016.tab"),
    (2020, 14536812, "full_2020_version_2_updated_12.10.2026.tab"),
    (2024, 14536813, "full_2024_version2_updated_12.10.2026.tab"),
)
WA_ALL_ELECTIONS_FID: int = 12014552
STREET_SIGREJ_FID: int = 10282607

TX_SB1_FILES: dict[str, tuple[int, str]] = {
    "app_requested": (11547058, "1-Individual-Mail-Application-Requested.xlsx"),
    "app_rejected": (11547066, "2-Individual-Mail-Application-Rejected.xlsx"),
    "ballot_rejected": (11547061, "3-Individual-Mail-Ballot-Rejected.xlsx"),
    "ballot_accepted": (11547057, "4-Individual-Mail-Ballot-Accepted.xlsx"),
    "rej_bal_cat": (11547062, "rej_bal_cat.csv"),
    "rejs_cats": (11547064, "rejs_cats.csv"),
}

WI_COUNTY_2026_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "AbsenteeCounts_County_2026%20General%20Election_as-of_2026-11-04.csv"
)
WI_MUNI_CUM_2026_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "AbsenteeCounts_Muni_2026%20General%20Election_cumulative_long_through_2026-11-04.csv"
)
MD_2024_PG24_URL: str = (
    "https://elections.maryland.gov/press_room/2024_stats/PG24/"
    "Absentees%20Sent%20and%20Returned%20by%20County.xlsx"
)
MD_2026_GG26_URL: str = (
    "https://elections.maryland.gov/press_room/2026_stats/GG26/"
    "Absentees_Sent_and_Returned_by_County.xlsx"
)
MARICOPA_EV_LAYER_URL: str = (
    "https://services.arcgis.com/ykpntM6e3tHvzKRJ/arcgis/rest/services/"
    "Maricopa_County_EV_Return_Statistics/FeatureServer/0/query"
)
OR_SOCRATA_URL: str = "https://data.oregon.gov/resource/rxzj-n3di.json"

K_SUPPRESSION_MIN: int = 11

SCHEMA_UCS: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("canonical_precinct_key", pa.string()),
        ("geoid", pa.string()),
        ("precinct_id", pa.string()),
        ("precinct_name", pa.string()),
        ("maj_race", pa.string()),
        ("votes_cast", pa.float64()),
        ("voter_reg", pa.float64()),
        ("ballots_cast", pa.float64()),
        ("pv_rej_count", pa.float64()),
        ("rej_pct", pa.float64()),
        ("rej_binned", pa.string()),
        ("tot_cvap", pa.float64()),
        ("voter_tnt_pct", pa.float64()),
        ("voter_tnt_cvap_pct", pa.float64()),
        ("white_pct", pa.float64()),
        ("black_pct", pa.float64()),
        ("hisp_pct", pa.float64()),
        ("api_pct", pa.float64()),
        ("native_pct", pa.float64()),
        ("data_license", pa.string()),
        ("source_file", pa.string()),
    ]
)

SCHEMA_WA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_label", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("name_race_category", pa.string()),
        ("total_votes", pa.int64()),
        ("rejected_total", pa.int64()),
        ("sig_mismatch_rej", pa.int64()),
        ("too_late_rej", pa.int64()),
        ("primary_no_party", pa.int64()),
        ("rejected_rate", pa.float64()),
        ("sig_mismatch_rate", pa.float64()),
        ("too_late_rate", pa.float64()),
        ("spanish_surname_flag", pa.int64()),
        ("white_surname_flag", pa.int64()),
        ("asian_surname_flag", pa.int64()),
        ("black_surname_flag", pa.int64()),
        ("data_license", pa.string()),
    ]
)

SCHEMA_STREET: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("turnout_total", pa.float64()),
        ("absmail_total", pa.float64()),
        ("pct_absmail", pa.float64()),
        ("sigrej_count", pa.float64()),
        ("sigrej_pct", pa.float64()),
        ("nosig_count", pa.float64()),
        ("primchange_2020_flag", pa.float64()),
        ("all_cures_count", pa.float64()),
        ("data_license", pa.string()),
    ]
)

SCHEMA_TX_SB1: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("election_label", pa.string()),
        ("record_stage", pa.string()),
        ("reject_category", pa.string()),
        ("reject_reason", pa.string()),
        ("record_count", pa.int64()),
        ("county_stage_total", pa.int64()),
        ("share_of_stage_total", pa.float64()),
        ("is_k11_suppressed", pa.bool_()),
        ("suppression_reason", pa.string()),
        ("data_license", pa.string()),
    ]
)

SCHEMA_LIVE_RETURNS: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("election_label", pa.string()),
        ("geo_level", pa.string()),
        ("county_fips_2022", pa.string()),
        ("geo_id", pa.string()),
        ("geo_name", pa.string()),
        ("report_date", pa.string()),
        ("party_group", pa.string()),
        ("ballots_requested", pa.int64()),
        ("ballots_sent", pa.int64()),
        ("ballots_returned", pa.int64()),
        ("ballots_accepted", pa.int64()),
        ("in_person_absentee", pa.int64()),
        ("return_rate", pa.float64()),
        ("acceptance_rate", pa.float64()),
        ("source_feed", pa.string()),
    ]
)

# Official 72 WI counties in WEC HINDI order (01..72, 40=Menominee -> 55078)
_WI_HINDI_TO_FIPS: dict[int, str] = {
    1: "55001",
    2: "55003",
    3: "55005",
    4: "55007",
    5: "55009",
    6: "55011",
    7: "55013",
    8: "55015",
    9: "55017",
    10: "55019",
    11: "55021",
    12: "55023",
    13: "55025",
    14: "55027",
    15: "55029",
    16: "55031",
    17: "55033",
    18: "55035",
    19: "55037",
    20: "55039",
    21: "55041",
    22: "55043",
    23: "55045",
    24: "55047",
    25: "55049",
    26: "55051",
    27: "55053",
    28: "55055",
    29: "55057",
    30: "55059",
    31: "55061",
    32: "55063",
    33: "55065",
    34: "55067",
    35: "55069",
    36: "55071",
    37: "55073",
    38: "55075",
    39: "55077",
    40: "55078",
    41: "55079",
    42: "55081",
    43: "55083",
    44: "55085",
    45: "55087",
    46: "55089",
    47: "55091",
    48: "55093",
    49: "55095",
    50: "55097",
    51: "55099",
    52: "55101",
    53: "55103",
    54: "55105",
    55: "55107",
    56: "55109",
    57: "55111",
    58: "55113",
    59: "55115",
    60: "55117",
    61: "55119",
    62: "55121",
    63: "55123",
    64: "55125",
    65: "55127",
    66: "55129",
    67: "55131",
    68: "55133",
    69: "55135",
    70: "55137",
    71: "55139",
    72: "55141",
}


def _resolve_county_fips(
    state_abbr: str | None,
    county_name: str | None,
    geoid_hint: str | None,
    lookup: dict[tuple[str, str], str],
) -> str | None:
    if geoid_hint:
        digits = re.sub(r"\D", "", str(geoid_hint).strip())
        if len(digits) >= 5 and not digits.startswith("00"):
            return digits[:5]
    if not state_abbr or not county_name:
        return None
    st = state_abbr.strip().upper()
    # Strip trailing ", ST" if embedded (e.g. "Maricopa, AZ")
    cname = re.sub(r",\s*[A-Z]{2}\s*$", "", str(county_name).strip(), flags=re.IGNORECASE)
    raw_up = re.sub(r"\s+", " ", re.sub(r"[.'`’]", "", cname.upper())).strip()
    if (st, raw_up) in lookup:
        return lookup[(st, raw_up)]
    normed = norm_county_name(cname)
    if (st, normed) in lookup:
        return lookup[(st, normed)]
    # Common aliases (e.g. MD Baltimore City vs Baltimore County, TX DeWitt/McLennan/La Salle)
    alias_map = {
        ("MD", "BALTIMORE CITY"): "24510",
        ("MD", "BALTIMORE COUNTY"): "24005",
        ("MD", "BALTIMORE"): "24005",
        ("MD", "PRINCE GEORGES"): "24033",
        ("MD", "QUEEN ANNES"): "24035",
        ("MD", "ST MARYS"): "24037",
        ("MD", "SAINT MARYS"): "24037",
        ("TX", "DEWITT"): "48123",
        ("TX", "DE WITT"): "48123",
        ("TX", "LA SALLE"): "48283",
        ("TX", "LASALLE"): "48283",
        ("TX", "MCLENNAN"): "48309",
        ("TX", "MCMULLEN"): "48311",
        ("TX", "MCCULLOCH"): "48307",
        ("GA", "DEKALB"): "13089",
        ("PA", "PHILADELPHIA"): "42101",
        ("PA", "ALLEGHENY"): "42003",
        ("AZ", "MARICOPA"): "04013",
        ("FL", "MIAMI DADE"): "12086",
        ("FL", "MIAMI-DADE"): "12086",
        ("FL", "DESOTO"): "12027",
        ("FL", "ST JOHNS"): "12109",
        ("FL", "ST LUCIE"): "12111",
        ("MI", "WAYNE"): "26163",
        ("WI", "MILWAUKEE"): "55079",
        ("WI", "ST CROIX"): "55109",
        ("WI", "FOND DU LAC"): "55039",
        ("WI", "GREEN LAKE"): "55047",
        ("WI", "LA CROSSE"): "55063",
        ("WI", "EAU CLAIRE"): "55035",
    }
    return alias_map.get((st, normed)) or alias_map.get((st, raw_up))


def _apply_tx_k11_suppression(df: pd.DataFrame, min_k: int = K_SUPPRESSION_MIN) -> pd.DataFrame:
    """Apply primary + complementary k >= 11 suppression within each (county, election, stage).

    Leaves zero distinct from NULL and emits strictly opaque ``k11_suppressed`` tokens.
    """
    out = df.copy()
    out["is_k11_suppressed"] = False
    out["suppression_reason"] = "none"

    for (_fips, _elec, _stage), idx in out.groupby(
        ["county_fips_2022", "election_label", "record_stage"], sort=False
    ).groups.items():
        grp = out.loc[idx]
        cnts = grp["record_count"].to_numpy(dtype=np.int64)
        tot = int(grp["county_stage_total"].iloc[0])

        # Primary: any positive cell < min_k
        supp = (cnts > 0) & (cnts < min_k)

        # If county stage total itself is 1..k-1, suppress all positive cells and mask total
        mask_total = 0 < tot < min_k
        if mask_total:
            supp = cnts > 0

        # Complementary: within this county x election x stage, if any cell is suppressed,
        # require >= 2 suppressed positive cells AND residual - (|S| - 1) >= min_k
        def _needs_comp(mask_arr: np.ndarray) -> bool:
            s_vals = cnts[mask_arr]
            n_s = int(len(s_vals))
            if n_s == 0:
                return False
            if n_s < 2:
                return True
            return int(s_vals.sum()) - (n_s - 1) < min_k

        if not mask_total and _needs_comp(supp):
            unsupp_pos = np.where((~supp) & (cnts > 0))[0]
            order = unsupp_pos[np.argsort(cnts[unsupp_pos], kind="mergesort")]
            for pos in order:
                if not _needs_comp(supp):
                    break
                supp[pos] = True
            if _needs_comp(supp):
                mask_total = True

        out.loc[idx, "is_k11_suppressed"] = supp
        out.loc[idx, "suppression_reason"] = np.where(supp, "k11_suppressed", "none")
        if mask_total:
            out.loc[idx, "county_stage_total"] = pd.NA
            out.loc[idx, "share_of_stage_total"] = np.nan

    sup_mask = out["is_k11_suppressed"].astype(bool)
    out.loc[sup_mask, "record_count"] = pd.NA
    out.loc[sup_mask, "share_of_stage_total"] = np.nan
    return out


def _clean_nullable_str(series: pd.Series) -> pd.Series:
    """Trim string series while mapping genuine nulls and literal NA/nan/None to None."""
    out: list[str | None] = []
    for val in series.tolist():
        if val is None or pd.isna(val):
            out.append(None)
            continue
        s = str(val).strip()
        if not s or s.lower() in {"nan", "none", "na", "n/a", "<na>"}:
            out.append(None)
        else:
            out.append(s)
    return pd.Series(out, index=series.index, dtype="object")


def _build_ucs_7county(
    client: Any, county_lookup: dict[tuple[str, str], str]
) -> tuple[pd.DataFrame, dict[str, str], list[str]]:
    frames: list[pd.DataFrame] = []
    hashes: dict[str, str] = {}
    urls: list[str] = []
    for yr, fid, fname in UCS_FILES:
        url = f"{DV_FILE_BASE}/{fid}"
        urls.append(url)
        r = client.get(url)
        r.raise_for_status()
        hashes[fname] = bytes_sha256(r.content)
        raw = pd.read_csv(io.BytesIO(r.content), sep="\t", low_memory=False)
        votes_col = f"G{str(yr)[-2:]}votes"
        df = pd.DataFrame(
            {
                "Year": yr,
                "State_Abbr": raw["state"].map(state_to_abbr),
                "county_name": _clean_nullable_str(raw["county"]),
                "geoid": _clean_nullable_str(raw["GEOID"]),
                "precinct_id": _clean_nullable_str(raw["PREC_ID1"]),
                "precinct_name": _clean_nullable_str(raw["NAME"]),
                "maj_race": _clean_nullable_str(raw["maj_race"]),
                "votes_cast": pd.to_numeric(raw.get(votes_col), errors="coerce"),
                "voter_reg": pd.to_numeric(raw.get("voter_reg"), errors="coerce"),
                "ballots_cast": pd.to_numeric(raw.get("ballots_cast"), errors="coerce"),
                "pv_rej_count": pd.to_numeric(raw.get("pv_rej"), errors="coerce"),
                "rej_pct": pd.to_numeric(raw.get("rej_pct"), errors="coerce"),
                "rej_binned": _clean_nullable_str(
                    raw["rej_binned"]
                    if "rej_binned" in raw.columns
                    else pd.Series([None] * len(raw))
                ),
                "tot_cvap": pd.to_numeric(raw.get("tot_cvap"), errors="coerce"),
                "voter_tnt_pct": pd.to_numeric(raw.get("voter_tnt"), errors="coerce"),
                "voter_tnt_cvap_pct": pd.to_numeric(raw.get("voter_tnt_cvap"), errors="coerce"),
                "white_pct": pd.to_numeric(raw.get("white_pct"), errors="coerce")
                if "white_pct" in raw.columns
                else np.nan,
                "black_pct": pd.to_numeric(raw.get("black_pct"), errors="coerce")
                if "black_pct" in raw.columns
                else np.nan,
                "hisp_pct": pd.to_numeric(raw.get("hisp_pct"), errors="coerce")
                if "hisp_pct" in raw.columns
                else np.nan,
                "api_pct": pd.to_numeric(raw.get("api_pct"), errors="coerce")
                if "api_pct" in raw.columns
                else np.nan,
                "native_pct": pd.to_numeric(raw.get("native_pct"), errors="coerce")
                if "native_pct" in raw.columns
                else np.nan,
                "data_license": "CC-BY-NC-4.0",
                "source_file": fname,
            }
        )
        df["county_fips_2022"] = [
            _resolve_county_fips(st, cn, gid, county_lookup)
            for st, cn, gid in zip(df["State_Abbr"], df["county_name"], df["geoid"], strict=True)
        ]

        # Deduplicate upstream 2016 WI Milwaukee many-to-many shapefile join rows (570 wards
        # inflated to 2,746 rows), keeping the richest non-null record per (geoid, precinct_id).
        df["_orig_idx"] = np.arange(len(df), dtype=np.int64)
        df["_has_rej"] = df["pv_rej_count"].notna().astype(int)
        df["_has_tnt"] = df["voter_tnt_cvap_pct"].notna().astype(int)
        if yr == 2016:
            is_wi16 = (df["State_Abbr"] == "WI") & df["geoid"].notna() & df["precinct_id"].notna()
            wi_dedup = (
                df[is_wi16]
                .sort_values(["_has_rej", "_has_tnt", "_orig_idx"], ascending=[False, False, True])
                .drop_duplicates(subset=["geoid", "precinct_id"], keep="first")
            )
            df = pd.concat([df[~is_wi16], wi_dedup], ignore_index=True).sort_values("_orig_idx")

        # Deduplicate exact split-polygon duplicate rows with identical vote & reg counts
        # (e.g., OH Lorain GRAFTON VILL #3/#4), preferring the row with non-null CVAP turnout.
        df = (
            df.sort_values(["_has_rej", "_has_tnt", "_orig_idx"], ascending=[False, False, True])
            .drop_duplicates(
                subset=[
                    "Year",
                    "State_Abbr",
                    "county_fips_2022",
                    "geoid",
                    "precinct_id",
                    "precinct_name",
                    "votes_cast",
                    "voter_reg",
                ],
                keep="first",
            )
            .sort_values("_orig_idx")
            .drop(columns=["_orig_idx", "_has_rej", "_has_tnt"])
            .reset_index(drop=True)
        )

        # Construct guaranteed non-null, unique canonical_precinct_key within (Year, State_Abbr)
        seen_counts: dict[tuple[str, str], int] = {}
        canon_keys: list[str] = []
        for idx_r, row in df.iterrows():
            st_k = str(row["State_Abbr"] or "UNK")
            cnty_k = str(row["county_fips_2022"] or row["county_name"] or "UNK_COUNTY")
            gid = row["geoid"]
            pid = row["precinct_id"]
            pnm = row["precinct_name"]
            if gid and pid and gid != pid:
                prec_part = f"{gid}|{pid}"
            elif gid:
                prec_part = str(gid)
            elif pid:
                prec_part = str(pid)
            elif pnm:
                prec_part = str(pnm)
            else:
                prec_part = f"ROW_{idx_r}"
            base = f"{cnty_k}::{prec_part}"
            occ = seen_counts.get((st_k, base), 0) + 1
            seen_counts[(st_k, base)] = occ
            canon_keys.append(base if occ == 1 else f"{base}#{occ}")
        df["canonical_precinct_key"] = canon_keys
        frames.append(df)
    out = pd.concat(frames, ignore_index=True)
    assert out["Year"].notna().all() and out["State_Abbr"].notna().all()
    assert out["canonical_precinct_key"].notna().all()
    assert not out.duplicated(subset=["Year", "State_Abbr", "canonical_precinct_key"]).any()
    return out, hashes, urls


def _build_wa_rejections(
    client: Any, county_lookup: dict[tuple[str, str], str]
) -> tuple[pd.DataFrame, str, str]:
    url = f"{DV_FILE_BASE}/{WA_ALL_ELECTIONS_FID}"
    r = client.get(url)
    r.raise_for_status()
    sha = bytes_sha256(r.content)
    raw = pd.read_csv(io.BytesIO(r.content), sep="\t", low_memory=False)

    def _extract_year(label: Any) -> int | None:
        m = re.search(r"(20\d{2})", str(label or ""))
        return int(m.group(1)) if m else None

    work = pd.DataFrame(
        {
            "Year": pd.Series([_extract_year(v) for v in raw["Election"]], dtype="Int64"),
            "election_label": _clean_nullable_str(raw["Election"]),
            "State_Abbr": "WA",
            "county_name": _clean_nullable_str(raw["County"]),
            "name_race_category": _clean_nullable_str(raw["Category"]).fillna("Unclassified"),
            "total_votes": pd.to_numeric(raw["total_votes"], errors="coerce")
            .fillna(0)
            .astype("Int64"),
            "rejected_total": pd.to_numeric(raw["Rejected"], errors="coerce")
            .fillna(0)
            .astype("Int64"),
            "sig_mismatch_rej": pd.to_numeric(raw["sig_mismatch_rej"], errors="coerce")
            .fillna(0)
            .astype("Int64"),
            "too_late_rej": pd.to_numeric(raw["too_late_rej"], errors="coerce")
            .fillna(0)
            .astype("Int64"),
            "primary_no_party": pd.to_numeric(raw["primary_no_party"], errors="coerce")
            .fillna(0)
            .astype("Int64"),
        }
    )
    work["county_fips_2022"] = [
        _resolve_county_fips("WA", cn, None, county_lookup) for cn in work["county_name"]
    ]
    # Drop malformed non-county/non-election rows (e.g. County='WA', Election='Mail')
    work = work[
        work["Year"].notna()
        & work["election_label"].notna()
        & work["county_name"].notna()
        & work["county_fips_2022"].notna()
    ].copy()

    # Upstream file disaggregates by 12 cross-classified first/surname binary flags that map to
    # overlapping Category labels; aggregate cleanly to canonical county x election x category.
    grp_cols = [
        "Year",
        "election_label",
        "State_Abbr",
        "county_fips_2022",
        "county_name",
        "name_race_category",
    ]
    agg = work.groupby(grp_cols, as_index=False, sort=True)[
        ["total_votes", "rejected_total", "sig_mismatch_rej", "too_late_rej", "primary_no_party"]
    ].sum()
    for c_int in (
        "total_votes",
        "rejected_total",
        "sig_mismatch_rej",
        "too_late_rej",
        "primary_no_party",
    ):
        agg[c_int] = agg[c_int].astype("Int64")

    tot_f = agg["total_votes"].astype(float).replace(0.0, np.nan)
    agg["rejected_rate"] = (agg["rejected_total"].astype(float) / tot_f).round(6)
    agg["sig_mismatch_rate"] = (agg["sig_mismatch_rej"].astype(float) / tot_f).round(6)
    agg["too_late_rate"] = (agg["too_late_rej"].astype(float) / tot_f).round(6)

    cat_low = agg["name_race_category"].astype(str).str.lower()
    is_sur_or_both = cat_low.str.contains("surname") | cat_low.str.contains("both")
    agg["spanish_surname_flag"] = (cat_low.str.contains("spanish") & is_sur_or_both).astype("Int64")
    agg["white_surname_flag"] = (cat_low.str.contains("white") & is_sur_or_both).astype("Int64")
    agg["asian_surname_flag"] = (cat_low.str.contains("asian") & is_sur_or_both).astype("Int64")
    agg["black_surname_flag"] = (cat_low.str.contains("black") & is_sur_or_both).astype("Int64")
    agg["data_license"] = "CC0-1.0"

    assert not agg.duplicated(subset=["election_label", "county_name", "name_race_category"]).any()
    return agg, sha, url


def _build_street_50state(client: Any) -> tuple[pd.DataFrame, str, str]:
    url = f"{DV_FILE_BASE}/{STREET_SIGREJ_FID}"
    r = client.get(url)
    r.raise_for_status()
    sha = bytes_sha256(r.content)
    raw = pd.read_csv(io.BytesIO(r.content))
    rows: list[dict[str, Any]] = []
    for _, rec in raw.iterrows():
        st = state_to_abbr(rec.get("state"))
        if not st:
            continue
        allcures = pd.to_numeric(rec.get("allcures"), errors="coerce")
        primchange = pd.to_numeric(rec.get("primchange20"), errors="coerce")
        for yr_short in (10, 12, 14, 16, 18, 20, 22):
            yr = 2000 + yr_short
            rows.append(
                {
                    "Year": yr,
                    "State_Abbr": st,
                    "turnout_total": pd.to_numeric(rec.get(f"turnout{yr_short}"), errors="coerce"),
                    "absmail_total": pd.to_numeric(rec.get(f"absmail{yr_short}"), errors="coerce"),
                    "pct_absmail": pd.to_numeric(rec.get(f"pctabsmail{yr_short}"), errors="coerce"),
                    "sigrej_count": pd.to_numeric(rec.get(f"sigrej{yr_short}"), errors="coerce"),
                    "sigrej_pct": pd.to_numeric(rec.get(f"rejpct{yr_short}"), errors="coerce"),
                    "nosig_count": pd.to_numeric(rec.get(f"nosig{yr_short}"), errors="coerce")
                    if f"nosig{yr_short}" in raw.columns
                    else np.nan,
                    "primchange_2020_flag": primchange if yr == 2020 else np.nan,
                    "all_cures_count": allcures,
                    "data_license": "CC0-1.0",
                }
            )
    return pd.DataFrame(rows), sha, url


def _build_tx_sb1_county(
    client: Any,
    county_lookup: dict[tuple[str, str], str],
) -> tuple[pd.DataFrame, dict[str, str], list[str], list[str]]:
    """Stream TX SB 1 files into chmod 700 temp dir, aggregate to k>=11 county totals, shred."""
    stage = Path(tempfile.mkdtemp(prefix="w7e_tx_sb1_ephemeral_", dir="/private/tmp"))
    os.chmod(stage, 0o700)
    hashes: dict[str, str] = {}
    urls: list[str] = []
    shredded: list[str] = []

    try:
        # 1. Fetch category lookup CSVs
        cat_map: dict[str, str] = {}
        for key in ("rej_bal_cat", "rejs_cats"):
            fid, fname = TX_SB1_FILES[key]
            url = f"{DV_FILE_BASE}/{fid}"
            urls.append(url)
            r = client.get(url)
            r.raise_for_status()
            hashes[fname] = bytes_sha256(r.content)
            cdf = pd.read_csv(io.BytesIO(r.content))
            # 3rd column holds standardized category
            if len(cdf.columns) >= 3:
                reason_col = cdf.columns[0]
                cat_col = cdf.columns[2]
                for r_raw, c_raw in zip(cdf[reason_col], cdf[cat_col], strict=True):
                    if pd.notna(r_raw) and pd.notna(c_raw):
                        cat_map[str(r_raw).strip().upper()] = str(c_raw).strip()

        def _classify_reason(reason: str, stage_name: str) -> str:
            if stage_name == "application_requested":
                return "Requested"
            if stage_name == "ballot_accepted":
                return "Accepted"
            up = reason.strip().upper()
            if up in cat_map:
                return cat_map[up]
            if "DEADLINE" in up or "LATE" in up or "AFTER" in up:
                return "Received Late"
            if "SSN" in up or "TDL" in up or "IDENTIFICATION" in up or "ID" in up:
                return "Incorrect or Missing Number"
            if "SIGN" in up:
                return "No Signature"
            if "PARTY" in up:
                return "Party Missing"
            return "Other"

        agg_frames: list[pd.DataFrame] = []
        stage_specs = (
            ("app_requested", "application_requested", False),
            ("app_rejected", "application_rejected", True),
            ("ballot_rejected", "ballot_rejected", True),
            ("ballot_accepted", "ballot_accepted", False),
        )
        for key, stage_label, has_reason in stage_specs:
            fid, fname = TX_SB1_FILES[key]
            url = f"{DV_FILE_BASE}/{fid}"
            urls.append(url)
            tmp_xlsx = stage / fname
            _, sha, _ = download_stream_to_file(client, url, tmp_xlsx, mode=0o600)
            hashes[fname] = sha
            try:
                with pd.ExcelFile(tmp_xlsx, engine="calamine") as xf:
                    raw = pd.read_excel(xf, sheet_name=0)
                # Immediately project ONLY non-PII grouping columns
                keep_cols = [
                    c
                    for c in raw.columns
                    if str(c).strip().upper() in {"COUNTY_NAME", "ELECTION", "REJECT_REASON"}
                ]
                proj = raw[keep_cols].copy()
                del raw
                proj.columns = [str(c).strip().upper() for c in proj.columns]
                proj["COUNTY_NAME"] = (
                    proj["COUNTY_NAME"].fillna("UNKNOWN").astype(str).str.strip().str.upper()
                )
                proj["ELECTION"] = (
                    proj["ELECTION"].fillna("2022 PRIMARY").astype(str).str.strip().str.upper()
                )
                if has_reason and "REJECT_REASON" in proj.columns:
                    proj["REJECT_REASON"] = (
                        proj["REJECT_REASON"]
                        .fillna("UNSPECIFIED")
                        .astype(str)
                        .str.strip()
                        .replace({"": "UNSPECIFIED"})
                    )
                else:
                    proj["REJECT_REASON"] = stage_label.upper()

                grp = (
                    proj.groupby(["COUNTY_NAME", "ELECTION", "REJECT_REASON"], dropna=False)
                    .size()
                    .reset_index(name="record_count")
                )
                grp["record_stage"] = stage_label
                agg_frames.append(grp)
            finally:
                secure_shred_file(tmp_xlsx)
                shredded.append(fname)
                assert not tmp_xlsx.exists()
    finally:
        secure_shred_dir(stage)

    comb = pd.concat(agg_frames, ignore_index=True)
    comb["county_fips_2022"] = [
        _resolve_county_fips("TX", cn, None, county_lookup) for cn in comb["COUNTY_NAME"]
    ]
    comb = comb[comb["county_fips_2022"].notna()].copy()

    def _yr(elec: str) -> int:
        m = re.search(r"(20\d{2})", elec)
        return int(m.group(1)) if m else 2022

    comb["Year"] = comb["ELECTION"].map(_yr).astype("Int64")
    comb["State_Abbr"] = "TX"
    comb["county_name"] = comb["COUNTY_NAME"].astype(str)
    comb["election_label"] = comb["ELECTION"].astype(str)
    comb["reject_reason"] = comb["REJECT_REASON"].astype(str)
    comb["reject_category"] = [
        _classify_reason(r, stg)
        for r, stg in zip(comb["reject_reason"], comb["record_stage"], strict=True)
    ]

    # Compute exact stage totals BEFORE suppression
    stage_totals = (
        comb.groupby(["county_fips_2022", "election_label", "record_stage"])["record_count"]
        .transform("sum")
        .astype("Int64")
    )
    comb["county_stage_total"] = stage_totals
    comb["record_count"] = comb["record_count"].astype("Int64")
    comb["share_of_stage_total"] = (
        comb["record_count"].astype(float)
        / comb["county_stage_total"].astype(float).replace(0.0, np.nan)
    ).round(6)
    comb["data_license"] = "CC0-1.0"

    suppressed = _apply_tx_k11_suppression(comb, min_k=K_SUPPRESSION_MIN)
    return suppressed, hashes, urls, shredded


def _parse_md_absentee_xlsx(
    xlsx_bytes: bytes,
    *,
    year: int,
    election_label: str,
    county_lookup: dict[tuple[str, str], str],
    source_feed: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with pd.ExcelFile(io.BytesIO(xlsx_bytes), engine="calamine") as xf:
        raw = pd.read_excel(xf, sheet_name=0, header=None)

    header_row_idx = None
    as_of_date: str | None = None
    for idx in range(min(15, len(raw))):
        vals = [str(v).strip() for v in raw.iloc[idx].tolist() if pd.notna(v)]
        joined = " ".join(vals)
        if "as of:" in joined.lower():
            m = re.search(r"As of:\s*([A-Za-z]+\s+\d{1,2},\s*20\d{2})", joined, re.IGNORECASE)
            if m:
                try:
                    as_of_date = pd.to_datetime(m.group(1)).strftime("%Y-%m-%d")
                except Exception:
                    as_of_date = None
        if any("COUNTY NAME" in v.upper() for v in vals) and any("SENT" in v.upper() for v in vals):
            header_row_idx = idx
            break
    if header_row_idx is None:
        raise ValueError(f"Could not locate header row in MD absentee workbook {source_feed}.")

    headers = [
        str(v).strip().upper() if pd.notna(v) else "" for v in raw.iloc[header_row_idx].tolist()
    ]
    col_idx = {h: i for i, h in enumerate(headers) if h}

    cat_i = col_idx.get("CATEGORY", 0)
    cnty_i = col_idx["COUNTY NAME"]
    party_triplets = [
        ("DEM", "DEM SENT", "DEM RECEIVED", "DEM ACCEPTED"),
        ("REP", "REP SENT", "REP RECEIVED", "REP ACCEPTED"),
        ("OTH", "OTH SENT", "OTH RECEIVED", "OTH ACCEPTED"),
        ("ALL", "TOTAL SENT", "TOTAL RECEIVED", "TOTAL ACCEPTED"),
    ]

    for r_idx in range(header_row_idx + 1, len(raw)):
        row = raw.iloc[r_idx].tolist()
        cat_val = str(row[cat_i] if pd.notna(row[cat_i]) else "").strip().upper()
        cnty_val = str(row[cnty_i] if pd.notna(row[cnty_i]) else "").strip()
        if not cnty_val or cnty_val.upper() in {"TOTAL", "GRAND TOTAL", "STATEWIDE", "NAN"}:
            continue
        if cat_val and cat_val not in {"ALL", "MAIL", ""}:
            # Keep statewide ALL summary block per county (avoid double-counting by channel)
            continue
        fips = _resolve_county_fips("MD", cnty_val, None, county_lookup)
        if not fips:
            continue
        for p_grp, c_sent, c_rec, c_acc in party_triplets:
            sent = (
                pd.to_numeric(row[col_idx[c_sent]], errors="coerce")
                if c_sent in col_idx
                else np.nan
            )
            rec = (
                pd.to_numeric(row[col_idx[c_rec]], errors="coerce") if c_rec in col_idx else np.nan
            )
            acc = (
                pd.to_numeric(row[col_idx[c_acc]], errors="coerce") if c_acc in col_idx else np.nan
            )
            if pd.isna(sent) and pd.isna(rec) and pd.isna(acc):
                continue
            s_int = int(sent) if pd.notna(sent) else None
            r_int = int(rec) if pd.notna(rec) else None
            a_int = int(acc) if pd.notna(acc) else None
            ret_rate = round(r_int / s_int, 6) if (s_int and r_int is not None) else np.nan
            acc_rate = round(a_int / r_int, 6) if (r_int and a_int is not None) else np.nan
            rows.append(
                {
                    "State_Abbr": "MD",
                    "Year": year,
                    "election_label": election_label,
                    "geo_level": "county",
                    "county_fips_2022": fips,
                    "geo_id": fips,
                    "geo_name": cnty_val.upper(),
                    "report_date": as_of_date,
                    "party_group": p_grp,
                    "ballots_requested": None,
                    "ballots_sent": s_int,
                    "ballots_returned": r_int,
                    "ballots_accepted": a_int,
                    "in_person_absentee": None,
                    "return_rate": ret_rate,
                    "acceptance_rate": acc_rate,
                    "source_feed": source_feed,
                }
            )
    return rows


def _build_live_mail_returns(
    client: Any,
    county_lookup: dict[tuple[str, str], str],
) -> tuple[pd.DataFrame, dict[str, str], list[str], dict[str, int]]:
    rows: list[dict[str, Any]] = []
    hashes: dict[str, str] = {}
    urls: list[str] = []
    feed_counts: dict[str, int] = {}

    # 1a. WI WEC 2026 County snapshot
    r_wi_c = client.get(WI_COUNTY_2026_URL)
    r_wi_c.raise_for_status()
    urls.append(WI_COUNTY_2026_URL)
    hashes["wi_wec_2026_county.csv"] = bytes_sha256(r_wi_c.content)
    wi_c = pd.read_csv(io.BytesIO(r_wi_c.content))
    n_wi_c = 0
    for rec in wi_c.to_dict("records"):
        hindi = int(pd.to_numeric(rec.get("HINDI"), errors="coerce") or 0)
        fips = _WI_HINDI_TO_FIPS.get(hindi)
        if not fips:
            continue
        req = int(pd.to_numeric(rec.get("AbsenteeApplications"), errors="coerce") or 0)
        sent = int(pd.to_numeric(rec.get("BallotsSent"), errors="coerce") or 0)
        ret = int(pd.to_numeric(rec.get("BallotsReturned"), errors="coerce") or 0)
        inper = int(pd.to_numeric(rec.get("InPersonAbsentee"), errors="coerce") or 0)
        rows.append(
            {
                "State_Abbr": "WI",
                "Year": 2026,
                "election_label": str(rec.get("Election") or "2026 General Election").strip(),
                "geo_level": "county",
                "county_fips_2022": fips,
                "geo_id": fips,
                "geo_name": str(rec.get("Jurisdiction") or "").strip(),
                "report_date": "2026-11-04",
                "party_group": "ALL",
                "ballots_requested": req,
                "ballots_sent": sent,
                "ballots_returned": ret,
                "ballots_accepted": None,
                "in_person_absentee": inper,
                "return_rate": round(ret / sent, 6) if sent > 0 else np.nan,
                "acceptance_rate": np.nan,
                "source_feed": "wi_wec_2026_county",
            }
        )
        n_wi_c += 1
    feed_counts["wi_wec_2026_county"] = n_wi_c

    # 1b. WI WEC 2026 Muni cumulative daily -> aggregate to county x date daily arrival curve
    r_wi_m = client.get(WI_MUNI_CUM_2026_URL)
    r_wi_m.raise_for_status()
    urls.append(WI_MUNI_CUM_2026_URL)
    hashes["wi_wec_2026_muni_cumulative.csv"] = bytes_sha256(r_wi_m.content)
    wi_m = pd.read_csv(io.BytesIO(r_wi_m.content))
    # Extract county name after " - " in Jurisdiction (e.g. "TOWN OF ADAMS - ADAMS COUNTY")
    wi_m["county_part"] = wi_m["Jurisdiction"].astype(str).str.split(" - ").str[-1].str.strip()
    wi_m["county_fips_2022"] = [
        _resolve_county_fips("WI", cn, None, county_lookup) for cn in wi_m["county_part"]
    ]
    wi_m["report_date"] = pd.to_datetime(wi_m["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    wi_m_valid = wi_m[wi_m["county_fips_2022"].notna() & wi_m["report_date"].notna()].copy()
    for col in ("AbsenteeApplications", "BallotsSent", "BallotsReturned", "InPersonAbsentee"):
        wi_m_valid[col] = pd.to_numeric(wi_m_valid[col], errors="coerce").fillna(0).astype(int)
    wi_daily = wi_m_valid.groupby(
        ["county_fips_2022", "county_part", "report_date"], as_index=False
    )[["AbsenteeApplications", "BallotsSent", "BallotsReturned", "InPersonAbsentee"]].sum()
    for rec in wi_daily.to_dict("records"):
        sent = int(rec["BallotsSent"])
        ret = int(rec["BallotsReturned"])
        rows.append(
            {
                "State_Abbr": "WI",
                "Year": 2026,
                "election_label": "2026 General Election",
                "geo_level": "county_daily_cumulative",
                "county_fips_2022": rec["county_fips_2022"],
                "geo_id": rec["county_fips_2022"],
                "geo_name": rec["county_part"],
                "report_date": rec["report_date"],
                "party_group": "ALL",
                "ballots_requested": int(rec["AbsenteeApplications"]),
                "ballots_sent": sent,
                "ballots_returned": ret,
                "ballots_accepted": None,
                "in_person_absentee": int(rec["InPersonAbsentee"]),
                "return_rate": round(ret / sent, 6) if sent > 0 else np.nan,
                "acceptance_rate": np.nan,
                "source_feed": "wi_wec_2026_muni_daily_agg",
            }
        )
    feed_counts["wi_wec_2026_muni_daily_agg"] = len(wi_daily)

    # 2. MD SBE 2024 PG24 & 2026 GG26 county x party Sent/Received/Accepted
    for yr, elab, url, ftag in (
        (2024, "2024 Presidential General Election", MD_2024_PG24_URL, "md_sbe_2024_pg24"),
        (2026, "2026 Gubernatorial General Election", MD_2026_GG26_URL, "md_sbe_2026_gg26"),
    ):
        r_md = client.get(url)
        r_md.raise_for_status()
        urls.append(url)
        hashes[f"{ftag}.xlsx"] = bytes_sha256(r_md.content)
        md_rows = _parse_md_absentee_xlsx(
            r_md.content,
            year=yr,
            election_label=elab,
            county_lookup=county_lookup,
            source_feed=ftag,
        )
        rows.extend(md_rows)
        feed_counts[ftag] = len(md_rows)

    # 3. Maricopa AZ ArcGIS EV Return Statistics (paginated, returnGeometry=false)
    urls.append(MARICOPA_EV_LAYER_URL)
    mc_report_date = datetime.now(UTC).strftime("%Y-%m-%d")
    try:
        meta_resp = client.get(MARICOPA_EV_LAYER_URL.rsplit("/query", 1)[0], params={"f": "json"})
        if meta_resp.status_code == 200:
            edit_info = meta_resp.json().get("editingInfo") or {}
            edit_ms = edit_info.get("dataLastEditDate") or edit_info.get("lastEditDate")
            if isinstance(edit_ms, (int, float)) and edit_ms > 0:
                mc_report_date = datetime.fromtimestamp(edit_ms / 1000.0, tz=UTC).strftime(
                    "%Y-%m-%d"
                )
    except Exception:
        pass
    mc_feats: list[dict[str, Any]] = []
    offset = 0
    while True:
        q = client.get(
            MARICOPA_EV_LAYER_URL,
            params={
                "where": "1=1",
                "outFields": (
                    "OBJECTID,BdVal,BdName,Requests,Returns,PercentReturned,"
                    "ElectionTitle,ElectionDescription"
                ),
                "returnGeometry": "false",
                "resultOffset": str(offset),
                "resultRecordCount": "1000",
                "f": "json",
            },
        )
        q.raise_for_status()
        payload = q.json()
        batch = payload.get("features", [])
        mc_feats.extend(batch)
        if not batch or not payload.get("exceededTransferLimit", False):
            break
        offset += len(batch)
    hashes["az_maricopa_ev_returns.json"] = bytes_sha256(
        json.dumps([f["attributes"] for f in mc_feats], sort_keys=True).encode("utf-8")
    )
    tot_req = 0
    tot_ret = 0
    mc_elec_desc = "2026 Maricopa Election"
    for feat in mc_feats:
        att = feat.get("attributes", {})
        req = int(att.get("Requests") or 0)
        ret = int(att.get("Returns") or 0)
        tot_req += req
        tot_ret += ret
        ed = str(att.get("ElectionDescription") or "").strip()
        if ed:
            mc_elec_desc = ed
        m_yr = re.search(r"(20\d{2})", mc_elec_desc)
        yr_mc = int(m_yr.group(1)) if m_yr else 2026
        rows.append(
            {
                "State_Abbr": "AZ",
                "Year": yr_mc,
                "election_label": mc_elec_desc,
                "geo_level": "precinct",
                "county_fips_2022": "04013",
                "geo_id": f"04013-{str(att.get('BdVal') or '').strip()}",
                "geo_name": str(att.get("BdName") or "").strip(),
                "report_date": mc_report_date,
                "party_group": "ALL",
                "ballots_requested": req,
                "ballots_sent": req,
                "ballots_returned": ret,
                "ballots_accepted": None,
                "in_person_absentee": None,
                "return_rate": round(ret / req, 6) if req > 0 else np.nan,
                "acceptance_rate": np.nan,
                "source_feed": "az_maricopa_arcgis_ev_returns",
            }
        )
    if mc_feats:
        m_yr = re.search(r"(20\d{2})", mc_elec_desc)
        rows.append(
            {
                "State_Abbr": "AZ",
                "Year": int(m_yr.group(1)) if m_yr else 2026,
                "election_label": mc_elec_desc,
                "geo_level": "county",
                "county_fips_2022": "04013",
                "geo_id": "04013",
                "geo_name": "MARICOPA",
                "report_date": mc_report_date,
                "party_group": "ALL",
                "ballots_requested": tot_req,
                "ballots_sent": tot_req,
                "ballots_returned": tot_ret,
                "ballots_accepted": None,
                "in_person_absentee": None,
                "return_rate": round(tot_ret / tot_req, 6) if tot_req > 0 else np.nan,
                "acceptance_rate": np.nan,
                "source_feed": "az_maricopa_arcgis_ev_returns",
            }
        )
    feed_counts["az_maricopa_arcgis_ev_returns"] = len(mc_feats) + (1 if mc_feats else 0)

    # 4. OR Socrata rxzj-n3di daily statewide ballot returns
    urls.append(OR_SOCRATA_URL)
    or_all: list[dict[str, Any]] = []
    or_offset = 0
    while True:
        r_or = client.get(OR_SOCRATA_URL, params={"$limit": 50000, "$offset": or_offset})
        r_or.raise_for_status()
        batch = r_or.json()
        or_all.extend(batch)
        if len(batch) < 50000:
            break
        or_offset += len(batch)
    hashes["or_socrata_rxzj_n3di.json"] = bytes_sha256(
        json.dumps(or_all, sort_keys=True).encode("utf-8")
    )
    n_or = 0
    for rec in or_all:
        dt_raw = str(rec.get("date") or "").strip()
        iso_dt = dt_raw[:10] if len(dt_raw) >= 10 else None
        yr_or = int(iso_dt[:4]) if iso_dt and iso_dt[:4].isdigit() else None
        if yr_or is None:
            m_yr = re.search(r"(20\d{2})", str(rec.get("election") or ""))
            yr_or = int(m_yr.group(1)) if m_yr else 2024
        cum_ret = pd.to_numeric(rec.get("cumulative_number_of_ballots"), errors="coerce")
        cum_rate = pd.to_numeric(rec.get("cumulative_return_as_of_total"), errors="coerce")
        rows.append(
            {
                "State_Abbr": "OR",
                "Year": yr_or,
                "election_label": str(rec.get("election") or f"{yr_or} Oregon Election").strip(),
                "geo_level": "state_daily_cumulative",
                "county_fips_2022": None,
                "geo_id": "OR",
                "geo_name": "OREGON STATEWIDE",
                "report_date": iso_dt,
                "party_group": "ALL",
                "ballots_requested": None,
                "ballots_sent": None,
                "ballots_returned": int(cum_ret) if pd.notna(cum_ret) else None,
                "ballots_accepted": None,
                "in_person_absentee": None,
                "return_rate": round(float(cum_rate), 6) if pd.notna(cum_rate) else np.nan,
                "acceptance_rate": np.nan,
                "source_feed": "or_socrata_rxzj_n3di",
            }
        )
        n_or += 1
    feed_counts["or_socrata_rxzj_n3di"] = n_or

    out_df = pd.DataFrame(rows)
    for icol in (
        "Year",
        "ballots_requested",
        "ballots_sent",
        "ballots_returned",
        "ballots_accepted",
        "in_person_absentee",
    ):
        out_df[icol] = out_df[icol].astype("Int64")
    return out_df, hashes, urls, feed_counts


def _audit_core_eavs_2024_mail_cure(timeseries_parquet: Path) -> dict[str, Any]:
    """Verify 2024 EAVS V2 mail_cure_* coverage in core timeseries.parquet (no duplication)."""
    cols = ["Year", "State_Abbr", "mail_cure_tot", "mail_cure_count", "mail_cure_rej"]
    tbl = pq.read_table(timeseries_parquet, columns=cols)
    df = tbl.to_pandas()
    df24 = df[df["Year"] == 2024].copy()
    any_nonnull_states = sorted(
        df24[df24[["mail_cure_tot", "mail_cure_count", "mail_cure_rej"]].notna().any(axis=1)][
            "State_Abbr"
        ]
        .dropna()
        .unique()
        .tolist()
    )
    pos_cure_states = sorted(
        df24[
            (pd.to_numeric(df24["mail_cure_tot"], errors="coerce").fillna(0) > 0)
            | (pd.to_numeric(df24["mail_cure_count"], errors="coerce").fillna(0) > 0)
            | (pd.to_numeric(df24["mail_cure_rej"], errors="coerce").fillna(0) > 0)
        ]["State_Abbr"]
        .dropna()
        .unique()
        .tolist()
    )
    return {
        "core_artifact": timeseries_parquet.name,
        "year": 2024,
        "states_with_nonnull_mail_cure": len(any_nonnull_states),
        "states_with_positive_mail_cure": len(pos_cure_states),
        "positive_mail_cure_state_list": pos_cure_states,
        "total_mail_cure_tot_2024": int(
            pd.to_numeric(df24["mail_cure_tot"], errors="coerce").fillna(0).sum()
        ),
        "total_mail_cure_count_2024": int(
            pd.to_numeric(df24["mail_cure_count"], errors="coerce").fillna(0).sum()
        ),
        "total_mail_cure_rej_2024": int(
            pd.to_numeric(df24["mail_cure_rej"], errors="coerce").fillna(0).sum()
        ),
        "note": (
            "Verified in core timeseries.parquet for Wave 7-F Mart 2 wiring "
            "without duplicating EAVS."
        ),
    }


def run_track2_mail_rejections(
    out_dir: Path,
    *,
    dim_county_parquet: Path,
    timeseries_parquet: Path,
) -> dict[str, Any]:
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)
    _, county_lookup = load_dim_county_lookup(dim_county_parquet)

    with build_http_client(timeout=180.0) as client:
        # 1. UCS 7-County Precinct Rejections (2016/2020/2024, CC-BY-NC-4.0)
        df_ucs, ucs_hashes, ucs_urls = _build_ucs_7county(client, county_lookup)
        pq_ucs, _ = write_parquet_and_receipt(
            df_ucs,
            out_root / "ucs_7county_precinct_rejections.parquet",
            schema=SCHEMA_UCS,
            source_urls=ucs_urls,
            entity_grain="voter_aggregate",
            raw_sha256=ucs_hashes,
            extra_meta={
                "doi": "doi:10.7910/DVN/DZKGSJ",
                "data_license": "CC-BY-NC-4.0",
                "attribution": (
                    "Union of Concerned Scientists / Harvard Dataverse DVN/DZKGSJ (non-commercial)."
                ),
                "years": sorted(df_ucs["Year"].dropna().unique().tolist()),
                "counties": int(df_ucs["county_fips_2022"].dropna().nunique()),
            },
        )

        # 2. WA County x Election x Name-Race Signature & Late Rejections
        df_wa, wa_sha, wa_url = _build_wa_rejections(client, county_lookup)
        pq_wa, _ = write_parquet_and_receipt(
            df_wa,
            out_root / "wa_signature_late_rejections.parquet",
            schema=SCHEMA_WA,
            source_urls=[wa_url],
            entity_grain="voter_aggregate",
            raw_sha256={"all_elections.tab": wa_sha},
            extra_meta={
                "doi": "doi:10.7910/DVN/JHRTN6",
                "data_license": "CC0-1.0",
                "counties": int(df_wa["county_fips_2022"].dropna().nunique()),
                "elections": int(df_wa["election_label"].nunique()),
            },
        )

        # 3. Street 50-State 2010-2022 Signature Rejection & Cure Calibration
        df_street, st_sha, st_url = _build_street_50state(client)
        pq_street, _ = write_parquet_and_receipt(
            df_street,
            out_root / "street_50state_sigrej_2010_2022.parquet",
            schema=SCHEMA_STREET,
            source_urls=[st_url],
            entity_grain="voter_aggregate",
            raw_sha256={"sigrej_eavsdata_jan2024.csv": st_sha},
            extra_meta={
                "doi": "doi:10.7910/DVN/5YRY9T",
                "data_license": "CC0-1.0",
                "states": int(df_street["State_Abbr"].nunique()),
                "years": sorted(df_street["Year"].unique().tolist()),
            },
        )

        # 4. TX SB 1 County x Rejection-Subcode (PII-free k>=11, shredded raw xlsx)
        df_tx, tx_hashes, tx_urls, tx_shredded = _build_tx_sb1_county(client, county_lookup)
        pq_tx, _ = write_parquet_and_receipt(
            df_tx,
            out_root / "tx_sb1_mail_rejections_county.parquet",
            schema=SCHEMA_TX_SB1,
            source_urls=tx_urls,
            entity_grain="voter_aggregate",
            raw_sha256=tx_hashes,
            extra_meta={
                "doi": "doi:10.7910/DVN/PYXNDA",
                "data_license": "CC0-1.0",
                "k_suppression_threshold": K_SUPPRESSION_MIN,
                "suppressed_rows": int(df_tx["is_k11_suppressed"].sum()),
                "counties": int(df_tx["county_fips_2022"].nunique()),
                "raw_individual_files_shredded": tx_shredded,
                "raw_individual_files_retained": 0,
            },
        )

        # 5. Live 2024/2026 WI, MD, Maricopa AZ, OR Mail Returns
        df_live, live_hashes, live_urls, feed_counts = _build_live_mail_returns(
            client, county_lookup
        )
        pq_live, _ = write_parquet_and_receipt(
            df_live,
            out_root / "wi_md_or_az_mail_returns_2024_2026.parquet",
            schema=SCHEMA_LIVE_RETURNS,
            source_urls=live_urls,
            entity_grain="voter_aggregate",
            raw_sha256=live_hashes,
            extra_meta={
                "feed_row_counts": feed_counts,
                "states": sorted(df_live["State_Abbr"].unique().tolist()),
            },
        )

    eavs_audit = _audit_core_eavs_2024_mail_cure(timeseries_parquet)

    return {
        "ucs_7county_precinct_rejections": {
            "artifact": pq_ucs.name,
            "rows": int(len(df_ucs)),
            "years": sorted(int(y) for y in df_ucs["Year"].dropna().unique().tolist()),
            "counties": int(df_ucs["county_fips_2022"].dropna().nunique()),
        },
        "wa_signature_late_rejections": {
            "artifact": pq_wa.name,
            "rows": int(len(df_wa)),
            "counties": int(df_wa["county_fips_2022"].dropna().nunique()),
            "elections": int(df_wa["election_label"].nunique()),
        },
        "street_50state_sigrej_2010_2022": {
            "artifact": pq_street.name,
            "rows": int(len(df_street)),
            "states": int(df_street["State_Abbr"].nunique()),
        },
        "tx_sb1_mail_rejections_county": {
            "artifact": pq_tx.name,
            "rows": int(len(df_tx)),
            "suppressed_rows": int(df_tx["is_k11_suppressed"].sum()),
            "counties": int(df_tx["county_fips_2022"].nunique()),
            "shredded_raw_files": tx_shredded,
        },
        "wi_md_or_az_mail_returns_2024_2026": {
            "artifact": pq_live.name,
            "rows": int(len(df_live)),
            "feed_row_counts": feed_counts,
        },
        "eavs_2024_v2_mail_cure_verification": eavs_audit,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Build Track 2 multi-state mail rejection Parquets.")
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--dim-county-parquet", type=Path, required=True)
    ap.add_argument("--timeseries-parquet", type=Path, required=True)
    args = ap.parse_args()
    summary = run_track2_mail_rejections(
        args.out_dir,
        dim_county_parquet=args.dim_county_parquet,
        timeseries_parquet=args.timeseries_parquet,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
