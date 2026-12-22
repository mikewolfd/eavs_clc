"""Texas Legislative Council CKAN v3 + TED SSVR VTD protocol engine (Tier A).

Couples two zero-key Texas Capitol Data Portal / Texas Election Data (TED) endpoints:

1. **TX TLC CKAN v3 Catalog API** (``https://data.capitol.texas.gov/api/3/action/``):
   Lists and resolves VTD election, population, and precinct archive resources across
   packages such as ``2024_general``, ``2022_general``, ``vtds``, and ``precincts``.
2. **TX Election Data Portal (TED) SSVR API**
   (``https://ted.capitol.texas.gov/api/Offices/510/1428/vtd``):
   Publishes VTD-level voter registration, turnout, Spanish Surname Voter Registration
   (SSVR), and Spanish Surname Turnout across all **254 Texas counties**
   (``48001`` through ``48507``, odd-numbered county FIPS codes).

Critical upstream traps handled fail-closed:
- **CKAN search miss:** ``package_search?q=SSVR`` and ``q=spanish`` return 0 packages;
  SSVR lives inside package ``2024_general`` as the ``Voter Data`` resource pointing to
  ``ted.capitol.texas.gov/api/Offices/510/1428/vtd``.
- **Unit trap:** ``Spanish_Surname_Voter_Registration`` is an **integer voter count**,
  whereas ``Spanish_Surname_Turnout`` is a **`[0.0, 1.0]` float proportion** (share of
  turnout, NOT an integer count). This module enforces ``0.0 <= ss_turnout_share <= 1.0``
  and derives both exact VTD-level metrics and turnout-weighted 254-county rollups.
- **CNTYVTD join normalization:** Pads stripped numeric codes (e.g. ``'10001'`` from
  ``VTDs_24PG_Pop`` -> ``'0010001'``) to at least 7 characters while preserving 8-character
  alphanumeric VTD suffixes (e.g. ``'0050010A'``), and derives ``county_fips_2022`` as
  ``"48" + cntyvtd[:3]`` validating odd Texas county FIPS codes ``48001..48507``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import re
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import build_state_admin_spec, detect_text_encoding
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "protocols_tx_tlc_ckan"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "protocols/tx_tlc_ckan"

TX_CKAN_API_BASE: str = "https://data.capitol.texas.gov/api/3/action"
TX_TED_SSVR_2024_URL: str = "https://ted.capitol.texas.gov/api/Offices/510/1428/vtd"
TX_DEFAULT_CKAN_PACKAGES: tuple[str, ...] = ("2024_general", "vtds", "precincts")
DEFAULT_YEAR: int = 2024
DEFAULT_TIMEOUT: float = 60.0

# Exact set of all 254 Texas 5-digit county FIPS codes (48001, 48003, ..., 48507).
TX_ALL_254_COUNTY_FIPS: frozenset[str] = frozenset(f"48{code:03d}" for code in range(1, 508, 2))

_YEAR_RE = re.compile(r"\b(20\d{2})\b")

TX_SSVR_VTD_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("county_fips_2022", pa.string()),
        ("cntyvtd", pa.string()),
        ("vtdkey", pa.int64()),
        ("voter_registration", pa.int64()),
        ("turnout", pa.int64()),
        ("turnout_rate", pa.float64()),
        ("ssvr_count", pa.int64()),
        ("ssvr_share", pa.float64()),
        ("ss_turnout_share", pa.float64()),
        ("ss_turnout_est_voters", pa.float64()),
    ]
)

TX_SSVR_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("county_fips_2022", pa.string()),
        ("vtd_count", pa.int64()),
        ("voter_registration", pa.int64()),
        ("turnout", pa.int64()),
        ("turnout_rate", pa.float64()),
        ("ssvr_count", pa.int64()),
        ("ssvr_share", pa.float64()),
        ("ss_turnout_est_voters", pa.float64()),
        ("ss_turnout_share_weighted", pa.float64()),
    ]
)

TX_CKAN_RESOURCES_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("package_id", pa.string()),
        ("package_title", pa.string()),
        ("resource_id", pa.string()),
        ("resource_name", pa.string()),
        ("resource_format", pa.string()),
        ("resource_url", pa.string()),
        ("last_modified", pa.string()),
        ("is_ted_vtd_endpoint", pa.bool_()),
    ]
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description=(
            "Exact 254-county Texas FIPS foreign key to single-PK dim_county_2022 (48001..48507)."
        ),
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "tx_ssvr_vtd": build_state_admin_spec(
        dataset_id="protocols_tx_ssvr_vtd",
        table_name="tx_ssvr_vtd",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "election_id", "cntyvtd"),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Upstream Spanish_Surname_Voter_Registration is an integer voter count (ssvr_count), "
            "whereas Spanish_Surname_Turnout is a [0,1] float proportion (ss_turnout_share).",
            "ss_turnout_est_voters is derived as ss_turnout_share * turnout.",
        ),
        description=(
            "Texas Voting Tabulation District (VTD) Voter Registration, Turnout, and Spanish "
            "Surname Voter Registration / Turnout across all 254 counties (48001..48507)."
        ),
    ),
    "tx_ssvr_county": build_state_admin_spec(
        dataset_id="protocols_tx_ssvr_county",
        table_name="tx_ssvr_county",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "election_id", "county_fips_2022"),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "County-level Spanish surname turnout share is turnout-weighted across constituent "
            "VTDs (sum(ss_turnout_share * turnout) / sum(turnout)).",
        ),
        description="254-county Texas SSVR and turnout summary rolled up from TED VTD records.",
    ),
    "tx_ckan_resources": build_state_admin_spec(
        dataset_id="protocols_tx_ckan_resources",
        table_name="tx_ckan_resources",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("package_id", "resource_id"),
        concept_tags={
            "State_Abbr": "state-abbr",
            "Year": "election-year",
        },
        description="Texas Legislative Council CKAN v3 VTD election/demographic resource catalog.",
    ),
}


def build_ckan_action_url(action: str, params: Mapping[str, Any] | None = None) -> str:
    """Build a Texas Legislative Council CKAN v3 action URL."""
    base = f"{TX_CKAN_API_BASE}/{action.strip().lstrip('/')}"
    if not params:
        return base
    return f"{base}?{parse.urlencode({str(k): str(v) for k, v in params.items()})}"


def normalize_tx_cntyvtd(raw_val: Any) -> str:
    """Normalize Texas ``CNTYVTD`` to >=7 chars (restoring stripped leading zeros) uppercase."""
    text = clean_opt_str_scalar(raw_val)
    if not text:
        raise ValueError(f"Blank/null TX CNTYVTD value: {raw_val!r}")
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    text = text.strip().upper()
    if len(text) < 7:
        text = text.zfill(7)
    return text


def derive_tx_county_fips(cntyvtd: str) -> str:
    """Derive and validate 5-digit Texas county FIPS (`48001..48507`) from normalized `CNTYVTD`."""
    norm = normalize_tx_cntyvtd(cntyvtd)
    prefix3 = norm[:3]
    if not prefix3.isdigit():
        raise ValueError(f"TX CNTYVTD {cntyvtd!r} does not start with 3-digit county FIPS.")
    fips = f"48{prefix3}"
    if fips not in TX_ALL_254_COUNTY_FIPS:
        raise ValueError(
            f"Derived TX county FIPS {fips!r} from CNTYVTD {cntyvtd!r} is not in the "
            "official 254 Texas county FIPS range (48001..48507 odd)."
        )
    return fips


def parse_ckan_packages_payload(packages: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize CKAN v3 ``package_show`` / ``package_search`` results into resource rows."""
    rows: list[dict[str, Any]] = []
    for pkg in packages:
        if not isinstance(pkg, Mapping):
            continue
        pid = clean_opt_str_scalar(pkg.get("name") or pkg.get("id")) or ""
        ptitle = clean_opt_str_scalar(pkg.get("title")) or pid
        m_yr = _YEAR_RE.search(pid) or _YEAR_RE.search(ptitle)
        pkg_year = int(m_yr.group(1)) if m_yr else None

        for idx, res in enumerate(pkg.get("resources") or []):
            if not isinstance(res, Mapping):
                continue
            rid = clean_opt_str_scalar(res.get("id")) or f"{pid}_{idx}"
            rname = clean_opt_str_scalar(res.get("name")) or rid
            rurl = clean_opt_str_scalar(res.get("url")) or ""
            rfmt = (clean_opt_str_scalar(res.get("format")) or "").upper() or None
            lastmod = clean_opt_str_scalar(res.get("last_modified") or res.get("created"))
            m_res_yr = _YEAR_RE.search(rname) or _YEAR_RE.search(rurl)
            yr = pkg_year or (int(m_res_yr.group(1)) if m_res_yr else None)
            rows.append(
                {
                    "State_Abbr": "TX",
                    "Year": yr,
                    "package_id": pid,
                    "package_title": ptitle,
                    "resource_id": rid,
                    "resource_name": rname,
                    "resource_format": rfmt,
                    "resource_url": rurl,
                    "last_modified": lastmod,
                    "is_ted_vtd_endpoint": "ted.capitol.texas.gov/api/offices/" in rurl.lower(),
                }
            )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), TX_CKAN_RESOURCES_SCHEMA)
    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df = (
        df.drop_duplicates(subset=["package_id", "resource_id"], keep="last")
        .sort_values(["package_id", "resource_name", "resource_id"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, TX_CKAN_RESOURCES_SCHEMA)


def _coerce_opt_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    text = str(val).strip().replace(",", "")
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        fval = float(text)
        if not np.isfinite(fval) or fval != np.trunc(fval):
            raise ValueError(f"Non-integer count value in TX SSVR CSV: {val!r}") from None
        return int(fval)


def _coerce_proportion(val: Any, *, field_name: str) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    text = str(val).strip().replace(",", "")
    if not text:
        return None
    fval = float(text)
    if not np.isfinite(fval):
        return None
    if fval < 0.0 or fval > 1.000001:
        raise ValueError(
            f"TX TED unit-trap violation: {field_name} expected [0, 1] proportion, got {fval!r}."
        )
    return min(max(fval, 0.0), 1.0)


def parse_tx_ssvr_csv(
    csv_path: Path,
    *,
    year: int = DEFAULT_YEAR,
    election_id: str = "510",
) -> pd.DataFrame:
    """Parse TX TED SSVR VTD CSV (`Offices/510/1428/vtd`) enforcing unit & FIPS invariants."""
    enc = detect_text_encoding(csv_path)
    raw = pd.read_csv(csv_path, dtype=str, encoding=enc, keep_default_na=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), TX_SSVR_VTD_SCHEMA)

    col_map = {str(c).strip().lower(): str(c) for c in raw.columns}
    required = (
        "cntyvtd",
        "vtdkey",
        "voter_registration",
        "turnout",
        "spanish_surname_voter_registration",
        "spanish_surname_turnout",
    )
    missing = [c for c in required if c not in col_map]
    if missing:
        raise ValueError(f"TX SSVR CSV {csv_path} missing required columns: {missing}")

    rows: list[dict[str, Any]] = []
    for rec in raw.to_dict(orient="records"):
        cntyvtd = normalize_tx_cntyvtd(rec[col_map["cntyvtd"]])
        cfips = derive_tx_county_fips(cntyvtd)
        vtdkey = _coerce_opt_int(rec[col_map["vtdkey"]])
        vr = _coerce_opt_int(rec[col_map["voter_registration"]])
        turnout = _coerce_opt_int(rec[col_map["turnout"]])
        ssvr_cnt = _coerce_opt_int(rec[col_map["spanish_surname_voter_registration"]])
        ss_to_share = _coerce_proportion(
            rec[col_map["spanish_surname_turnout"]],
            field_name="Spanish_Surname_Turnout",
        )

        to_rate = (
            float(turnout) / float(vr)
            if (turnout is not None and vr is not None and vr > 0)
            else np.nan
        )
        ssvr_share = (
            float(ssvr_cnt) / float(vr)
            if (ssvr_cnt is not None and vr is not None and vr > 0)
            else np.nan
        )
        ss_to_est = (
            float(ss_to_share) * float(turnout)
            if (ss_to_share is not None and turnout is not None)
            else np.nan
        )

        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "TX",
                "election_id": str(election_id),
                "county_fips_2022": cfips,
                "cntyvtd": cntyvtd,
                "vtdkey": vtdkey,
                "voter_registration": vr,
                "turnout": turnout,
                "turnout_rate": to_rate,
                "ssvr_count": ssvr_cnt,
                "ssvr_share": ssvr_share,
                "ss_turnout_share": ss_to_share if ss_to_share is not None else np.nan,
                "ss_turnout_est_voters": ss_to_est,
            }
        )

    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df["county_fips_2022"] = normalize_county_fips(df["county_fips_2022"])
    pk = ["Year", "State_Abbr", "election_id", "cntyvtd"]
    df = (
        df.drop_duplicates(subset=pk, keep="last")
        .sort_values(["Year", "county_fips_2022", "cntyvtd"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, TX_SSVR_VTD_SCHEMA)


def aggregate_tx_ssvr_to_county(vtd_df: pd.DataFrame) -> pd.DataFrame:
    """Roll up VTD-level TX SSVR records to county-level (`48001..48507`) with weighted rates."""
    if vtd_df.empty:
        return apply_arrow_schema(pd.DataFrame(), TX_SSVR_COUNTY_SCHEMA)

    grouped = (
        vtd_df.groupby(["Year", "State_Abbr", "election_id", "county_fips_2022"], as_index=False)
        .agg(
            vtd_count=("cntyvtd", "count"),
            voter_registration=("voter_registration", "sum"),
            turnout=("turnout", "sum"),
            ssvr_count=("ssvr_count", "sum"),
            ss_turnout_est_voters=("ss_turnout_est_voters", "sum"),
        )
        .sort_values(["Year", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    vr = pd.to_numeric(grouped["voter_registration"], errors="coerce").astype("float64")
    to = pd.to_numeric(grouped["turnout"], errors="coerce").astype("float64")
    ssvr = pd.to_numeric(grouped["ssvr_count"], errors="coerce").astype("float64")
    ssto = pd.to_numeric(grouped["ss_turnout_est_voters"], errors="coerce").astype("float64")

    grouped["turnout_rate"] = np.where(vr > 0, to / vr, np.nan)
    grouped["ssvr_share"] = np.where(vr > 0, ssvr / vr, np.nan)
    grouped["ss_turnout_share_weighted"] = np.where(to > 0, ssto / to, np.nan)
    return apply_arrow_schema(grouped, TX_SSVR_COUNTY_SCHEMA)


def run_tx_tlc_ckan(
    data_dir: Path | None = None,
    *,
    year: int = DEFAULT_YEAR,
    election_id: str = "510",
    ssvr_url: str = TX_TED_SSVR_2024_URL,
    ckan_packages: Sequence[str] = TX_DEFAULT_CKAN_PACKAGES,
    out_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Path]:
    """Fetch TX TLC CKAN v3 package metadata + TED SSVR VTD CSV and write Parquet + receipts."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    raw_root = cpaths.raw_dir

    eff_transport = blocked_network_transport() if offline else transport
    own_client = client is None
    active_client = build_http_client(transport=eff_transport) if own_client else client
    assert active_client is not None

    ckan_pkgs_data: list[dict[str, Any]] = []
    ckan_urls: list[str] = []
    ckan_shas: dict[str, str] = {}

    try:
        for pkg_id in ckan_packages:
            pkg_url = build_ckan_action_url("package_show", {"id": pkg_id})
            assert_tier_a_url_safe(pkg_url)
            pkg_path, pkg_sha = fetch_with_content_guard(
                pkg_url,
                raw_root / "ckan" / f"package_{pkg_id}.json",
                tier=CONNECTOR_TIER,
                expected_kind="json",
                client=active_client,
                transport=eff_transport,
                timeout=timeout,
                offline=offline,
                label=f"TX CKAN package {pkg_id}",
            )
            payload = json.loads(pkg_path.read_text(encoding="utf-8"))
            if not isinstance(payload, Mapping) or not payload.get("success", False):
                raise ValueError(f"TX CKAN package_show failed for {pkg_id!r}.")
            result = payload.get("result")
            if isinstance(result, Mapping):
                ckan_pkgs_data.append(dict(result))
            ckan_urls.append(pkg_url)
            ckan_shas[pkg_path.name] = pkg_sha

        assert_tier_a_url_safe(ssvr_url)
        ssvr_path, ssvr_sha = fetch_with_content_guard(
            ssvr_url,
            raw_root / "ted" / f"tx_ssvr_{year}_{election_id}_vtd.csv",
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            client=active_client,
            transport=eff_transport,
            timeout=timeout,
            offline=offline,
            label=f"TX TED SSVR {year}",
        )
    finally:
        if own_client:
            active_client.close()

    ckan_df = parse_ckan_packages_payload(ckan_pkgs_data)
    vtd_df = parse_tx_ssvr_csv(ssvr_path, year=year, election_id=election_id)
    county_df = aggregate_tx_ssvr_to_county(vtd_df)

    vtd_pq, vtd_rec = write_parquet_with_receipt(
        vtd_df,
        target_dir / f"tx_ssvr_vtd_{int(year)}.parquet",
        source_urls=[ssvr_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=ssvr_sha,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "year": int(year),
            "election_id": str(election_id),
            "county_count": int(county_df["county_fips_2022"].nunique()),
            "vtd_count": int(len(vtd_df)),
        },
    )
    cnty_pq, cnty_rec = write_parquet_with_receipt(
        county_df,
        target_dir / f"tx_ssvr_county_{int(year)}.parquet",
        source_urls=[ssvr_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=ssvr_sha,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "year": int(year),
            "election_id": str(election_id),
            "county_count": int(len(county_df)),
        },
    )
    ckan_pq, ckan_rec = write_parquet_with_receipt(
        ckan_df,
        target_dir / "tx_ckan_resources.parquet",
        source_urls=ckan_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=ckan_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "packages": list(ckan_packages),
            "resource_count": int(len(ckan_df)),
        },
    )

    logger.success(
        f"TX TLC CKAN + SSVR written: {len(vtd_df):,} VTDs across {len(county_df)} counties "
        f"and {len(ckan_df):,} CKAN resources."
    )
    return {
        "ssvr_vtd_parquet": vtd_pq,
        "ssvr_vtd_receipt": vtd_rec,
        "ssvr_county_parquet": cnty_pq,
        "ssvr_county_receipt": cnty_rec,
        "ckan_parquet": ckan_pq,
        "ckan_receipt": ckan_rec,
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch TX Legislative Council CKAN v3 catalog and TED SSVR VTD data."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Direct output directory.")
    parser.add_argument("--year", type=int, default=DEFAULT_YEAR, help="Election cycle year.")
    parser.add_argument("--election-id", type=str, default="510", help="TX TED election ID.")
    parser.add_argument(
        "--packages",
        nargs="+",
        default=list(TX_DEFAULT_CKAN_PACKAGES),
        help="TX CKAN package IDs to catalog.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Fail-closed offline mode using cached files only.",
    )
    args = parser.parse_args(argv)
    out = run_tx_tlc_ckan(
        args.data_dir,
        year=args.year,
        election_id=args.election_id,
        ckan_packages=args.packages,
        out_dir=args.out_dir,
        offline=args.skip_downloads,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_YEAR",
    "ENTITY_GRAIN",
    "TX_ALL_254_COUNTY_FIPS",
    "TX_CKAN_API_BASE",
    "TX_CKAN_RESOURCES_SCHEMA",
    "TX_DEFAULT_CKAN_PACKAGES",
    "TX_SSVR_COUNTY_SCHEMA",
    "TX_SSVR_VTD_SCHEMA",
    "TX_TED_SSVR_2024_URL",
    "aggregate_tx_ssvr_to_county",
    "build_ckan_action_url",
    "derive_tx_county_fips",
    "normalize_tx_cntyvtd",
    "parse_ckan_packages_payload",
    "parse_tx_ssvr_csv",
    "run_tx_tlc_ckan",
]


if __name__ == "__main__":
    main()
