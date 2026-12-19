"""Tier A + Tier C connector for GA 0.5% discrepancy report, 2026G absentee summary, & RLA audits.

Strict Tier isolation:
- **Tier A** (``companions/state_admin/ga/``):
  - ``ga_05_discrepancy_report.parquet`` from the GA 0.5% discrepancy report ZIP
    via ``fetch_with_content_guard`` (or optional pre-staged ``local_discrepancy_zip``).
- **Tier C** (``companions_local/state_admin/ga/``):
  - ``ga_absentee_2026g_county_summary.parquet`` from local harvested
    ``ga_absentee_2026g_county_summary.csv`` (2.88M voter rows aggregated across all 159 GA counties
    ``13001..13321`` plus 1 blank-county statewide record, with zero voter PII).
  - ``ga_rla_audit_comparisons.parquet`` from local harvested ``ga_audits/*.zip`` (all comparison &
    RLA audit ZIPs normalized via ``python-calamine``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import io
import json
from pathlib import Path
import re
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    load_eavs_county_lookup,
    normalize_county_name,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256

TIER_A: ConnectorTier = "A"
TIER_C: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/ga"

GA_DISCREPANCY_REPORT_URL: str = (
    "https://sos.ga.gov/sites/default/files/2026-12/"
    "georgia_2026_general_election_0.5_discrepancy_report.zip"
)
GA_ABSENTEE_SOURCE_URL: str = "https://mvp.sos.ga.gov/s/voter-absentee-files"
GA_AUDITS_SOURCE_URL: str = "https://sos.ga.gov/page/elections-audit-information"

GA_COUNTY_TO_FIPS: dict[str, str] = {
    "APPLING": "13001",
    "ATKINSON": "13003",
    "BACON": "13005",
    "BAKER": "13007",
    "BALDWIN": "13009",
    "BANKS": "13011",
    "BARROW": "13013",
    "BARTOW": "13015",
    "BEN HILL": "13017",
    "BENHILL": "13017",
    "BERRIEN": "13019",
    "BIBB": "13021",
    "BLECKLEY": "13023",
    "BRANTLEY": "13025",
    "BROOKS": "13027",
    "BRYAN": "13029",
    "BULLOCH": "13031",
    "BURKE": "13033",
    "BUTTS": "13035",
    "CALHOUN": "13037",
    "CAMDEN": "13039",
    "CANDLER": "13043",
    "CARROLL": "13045",
    "CATOOSA": "13047",
    "CHARLTON": "13049",
    "CHATHAM": "13051",
    "CHATTAHOOCHEE": "13053",
    "CHATTOOGA": "13055",
    "CHEROKEE": "13057",
    "CLARKE": "13059",
    "CLAY": "13061",
    "CLAYTON": "13063",
    "CLINCH": "13065",
    "COBB": "13067",
    "COFFEE": "13069",
    "COLQUITT": "13071",
    "COLUMBIA": "13073",
    "COOK": "13075",
    "COWETA": "13077",
    "CRAWFORD": "13079",
    "CRISP": "13081",
    "DADE": "13083",
    "DAWSON": "13085",
    "DECATUR": "13087",
    "DEKALB": "13089",
    "DE KALB": "13089",
    "DODGE": "13091",
    "DOOLY": "13093",
    "DOUGHERTY": "13095",
    "DOUGLAS": "13097",
    "EARLY": "13099",
    "ECHOLS": "13101",
    "EFFINGHAM": "13103",
    "ELBERT": "13105",
    "EMANUEL": "13107",
    "EVANS": "13109",
    "FANNIN": "13111",
    "FAYETTE": "13113",
    "FLOYD": "13115",
    "FORSYTH": "13117",
    "FRANKLIN": "13119",
    "FULTON": "13121",
    "GILMER": "13123",
    "GLASCOCK": "13125",
    "GLYNN": "13127",
    "GORDON": "13129",
    "GRADY": "13131",
    "GREENE": "13133",
    "GWINNETT": "13135",
    "HABERSHAM": "13137",
    "HALL": "13139",
    "HANCOCK": "13141",
    "HARALSON": "13143",
    "HARRIS": "13145",
    "HART": "13147",
    "HEARD": "13149",
    "HENRY": "13151",
    "HOUSTON": "13153",
    "IRWIN": "13155",
    "JACKSON": "13157",
    "JASPER": "13159",
    "JEFF DAVIS": "13161",
    "JEFFDAVIS": "13161",
    "JEFFERSON": "13163",
    "JENKINS": "13165",
    "JOHNSON": "13167",
    "JONES": "13169",
    "LAMAR": "13171",
    "LANIER": "13173",
    "LAURENS": "13175",
    "LEE": "13177",
    "LIBERTY": "13179",
    "LINCOLN": "13181",
    "LONG": "13183",
    "LOWNDES": "13185",
    "LUMPKIN": "13187",
    "MCDUFFIE": "13189",
    "MC DUFFIE": "13189",
    "MCINTOSH": "13191",
    "MC INTOSH": "13191",
    "MACON": "13193",
    "MADISON": "13195",
    "MARION": "13197",
    "MERIWETHER": "13199",
    "MILLER": "13201",
    "MITCHELL": "13205",
    "MONROE": "13207",
    "MONTGOMERY": "13209",
    "MORGAN": "13211",
    "MURRAY": "13213",
    "MUSCOGEE": "13215",
    "NEWTON": "13217",
    "OCONEE": "13219",
    "OGLETHORPE": "13221",
    "PAULDING": "13223",
    "PEACH": "13225",
    "PICKENS": "13227",
    "PIERCE": "13229",
    "PIKE": "13231",
    "POLK": "13233",
    "PULASKI": "13235",
    "PUTNAM": "13237",
    "QUITMAN": "13239",
    "RABUN": "13241",
    "RANDOLPH": "13243",
    "RICHMOND": "13245",
    "ROCKDALE": "13247",
    "SCHLEY": "13249",
    "SCREVEN": "13251",
    "SEMINOLE": "13253",
    "SPALDING": "13255",
    "STEPHENS": "13257",
    "STEWART": "13259",
    "SUMTER": "13261",
    "TALBOT": "13263",
    "TALIAFERRO": "13265",
    "TATTNALL": "13267",
    "TAYLOR": "13269",
    "TELFAIR": "13271",
    "TERRELL": "13273",
    "THOMAS": "13275",
    "TIFT": "13277",
    "TOOMBS": "13279",
    "TOWNS": "13281",
    "TREUTLEN": "13283",
    "TROUP": "13285",
    "TURNER": "13287",
    "TWIGGS": "13289",
    "UNION": "13291",
    "UPSON": "13293",
    "WALKER": "13295",
    "WALTON": "13297",
    "WARE": "13299",
    "WARREN": "13301",
    "WASHINGTON": "13303",
    "WAYNE": "13305",
    "WEBSTER": "13307",
    "WHEELER": "13309",
    "WHITE": "13311",
    "WHITFIELD": "13313",
    "WILCOX": "13315",
    "WILKES": "13317",
    "WILKINSON": "13319",
    "WORTH": "13321",
}

_YEAR_RE = re.compile(r"\b(20\d{2})\b")

GA_DISCREPANCY_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("contest_id", pa.string()),
        ("contest_name", pa.string()),
        ("party", pa.string()),
        ("enr_ballots", pa.int64()),
        ("original_cvr_ballots", pa.int64()),
        ("audit_cvr_ballots", pa.int64()),
        ("mismatches", pa.int64()),
        ("missing_audit_cvr", pa.int64()),
        ("missing_original_cvr", pa.int64()),
        ("total_discrepancies", pa.int64()),
        ("discrepancy_pct", pa.float64()),
        ("over_0_5_pct", pa.bool_()),
        ("source_zip", pa.string()),
    ]
)

GA_ABSENTEE_SUMMARY_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("application_status", pa.string()),
        ("ballot_status", pa.string()),
        ("status_reason", pa.string()),
        ("ballot_style", pa.string()),
        ("ballot_assisted", pa.string()),
        ("challenged_provisional", pa.string()),
        ("id_required", pa.string()),
        ("party", pa.string()),
        ("voter_count", pa.int64()),
    ]
)

GA_AUDIT_COMPARISONS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("report_scope", pa.string()),
        ("contest_id", pa.string()),
        ("contest_name", pa.string()),
        ("detail_id", pa.string()),
        ("detail_name", pa.string()),
        ("original_count", pa.int64()),
        ("audit_count", pa.int64()),
        ("difference", pa.int64()),
        ("source_zip", pa.string()),
    ]
)

_GA_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Georgia 159-county foreign key to dim_county_2022 (13001-13321).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ga_05_discrepancy_report": build_state_admin_spec(
        dataset_id="state_admin_ga_05_discrepancy_report",
        table_name="ga_05_discrepancy_report",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "contest_id", "source_zip"),
        caveats=(
            "Tier A graduated GA 0.5% CVR/ENR audit discrepancy report (companions/).",
            "Falls back to explicitly passed local_discrepancy_zip if upstream WAF blocks.",
        ),
        description=(
            "Georgia Secretary of State 2026 General Election 0.5% audit discrepancy report "
            "comparing ENR ballots, original CVR ballots, and audit CVR ballots."
        ),
    ),
    "ga_absentee_2026g_county_summary": build_state_admin_spec(
        dataset_id="state_admin_ga_absentee_2026g_county_summary",
        table_name="ga_absentee_2026g_county_summary",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "county_name",
            "application_status",
            "ballot_status",
            "status_reason",
            "ballot_style",
        ),
        relationships=_GA_COUNTY_REL,
        caveats=(
            "Tier C local-harvested summary of 2,879,895 voter rows across 159 GA counties.",
            "Raw voter-level CSV shredded after aggregation; 1 row has blank county_name.",
        ),
        description=(
            "Georgia 2026G county x status x rejection-reason absentee and early voting summary."
        ),
    ),
    "ga_rla_audit_comparisons": build_state_admin_spec(
        dataset_id="state_admin_ga_rla_audit_comparisons",
        table_name="ga_rla_audit_comparisons",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "source_zip", "county_name", "contest_id", "detail_id"),
        relationships=_GA_COUNTY_REL,
        caveats=(
            "Tier C local-harvested GA RLA/comparison audit ZIPs (companions_local/).",
            "Statewide summary reports carry null county_name/county_fips_2022.",
        ),
        description=(
            "Georgia SOS contest results comparison and county-breakout RLA audit tables."
        ),
    ),
}


@dataclass(frozen=True)
class GaDiscrepancyBuildResult:
    """Tier A output produced by `build_ga_discrepancy_report`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    row_count: int


@dataclass(frozen=True)
class GaLocalHarvestBuildResult:
    """Tier C outputs produced by `build_ga_local_harvests`."""

    paths: CompanionPaths
    absentee_parquet: Path | None
    absentee_receipt: Path | None
    absentee_odcs: Path | None
    audits_parquet: Path | None
    audits_receipt: Path | None
    audits_odcs: Path | None
    row_counts: dict[str, int]


def map_ga_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map a Georgia county name (e.g. 'Appling County', 'DeKalb') to 5-digit FIPS."""
    norm = normalize_county_name(name, state_abbr="GA")
    if not norm:
        return None
    if eavs_lookup and ("GA", norm) in eavs_lookup:
        return eavs_lookup[("GA", norm)]
    return GA_COUNTY_TO_FIPS.get(norm)


def _clean_nbsp_str(series: pd.Series) -> pd.Series:
    cleaned = [
        (
            " ".join(str(v).replace("\xa0", " ").split())
            if v is not None and not pd.isna(v) and str(v).replace("\xa0", " ").strip()
            else None
        )
        for v in series.tolist()
    ]
    return pd.Series(cleaned, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def _parse_bool_yes_no(series: pd.Series) -> pd.Series:
    vals: list[bool | None] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            vals.append(None)
            continue
        low = str(raw).strip().lower()
        if low in {"yes", "true", "1", "y"}:
            vals.append(True)
        elif low in {"no", "false", "0", "n"}:
            vals.append(False)
        else:
            vals.append(None)
    return pd.Series(vals, index=series.index, dtype=pd.ArrowDtype(pa.bool_()))


def _read_first_xlsx_from_zip(zip_path: Path) -> tuple[str, pd.DataFrame]:
    with zipfile.ZipFile(zip_path, "r") as zf:
        xlsx_members = sorted(
            n for n in zf.namelist() if not n.endswith("/") and n.lower().endswith(".xlsx")
        )
        if not xlsx_members:
            raise ValueError(f"No .xlsx member found inside GA audit ZIP {zip_path}.")
        member = xlsx_members[0]
        data = zf.read(member)
    with pd.ExcelFile(io.BytesIO(data), engine="calamine") as xl:
        df = pd.read_excel(xl, sheet_name=0, dtype=str)
    return member, df


def parse_ga_discrepancy_zip(zip_path: Path, *, year: int | None = None) -> pd.DataFrame:
    """Parse a Georgia 0.5% Discrepancy Report ZIP (`Report` sheet via `calamine`)."""
    path = Path(zip_path)
    _, raw = _read_first_xlsx_from_zip(path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), GA_DISCREPANCY_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}
    if "contest id" not in lut or "total discrepancies" not in lut:
        raise ValueError(
            f"Unexpected GA 0.5% discrepancy report columns in {path}: {raw.columns.tolist()}"
        )

    inferred_yr = year
    if inferred_yr is None:
        m = _YEAR_RE.search(path.name)
        inferred_yr = int(m.group(1)) if m else 2026

    def _s(key: str) -> pd.Series:
        col = lut.get(key)
        if col is None:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        return _clean_nbsp_str(raw[col])

    out = pd.DataFrame(
        {
            "Year": [int(inferred_yr)] * len(raw),
            "State_Abbr": ["GA"] * len(raw),
            "contest_id": _s("contest id"),
            "contest_name": _s("contest name"),
            "party": _s("party"),
            "enr_ballots": _s("enr ballots"),
            "original_cvr_ballots": _s("original cvr ballots"),
            "audit_cvr_ballots": _s("audit cvr ballots"),
            "mismatches": _s("mismatches"),
            "missing_audit_cvr": _s("missing audit cvr"),
            "missing_original_cvr": _s("missing original cvr"),
            "total_discrepancies": _s("total discrepancies"),
            "discrepancy_pct": _s("discrepancy %"),
            "over_0_5_pct": _parse_bool_yes_no(_s("over 0.5%")),
            "source_zip": [path.name] * len(raw),
        }
    )
    return apply_arrow_schema(out, GA_DISCREPANCY_SCHEMA).reset_index(drop=True)


def parse_ga_absentee_summary_csv(
    csv_path: Path,
    *,
    year: int = 2026,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse local harvested `ga_absentee_2026g_county_summary.csv` across all 159 GA counties."""
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc, keep_default_na=True, na_values=["", "NA"])
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), GA_ABSENTEE_SUMMARY_SCHEMA)
    raw.columns = [str(c).strip().lower() for c in raw.columns]
    for req in ("county", "voter_count"):
        if req not in raw.columns:
            raise ValueError(f"GA absentee summary CSV {path} missing required column {req!r}.")

    counties = clean_opt_str(raw["county"])
    fips_vals = [
        map_ga_county_to_fips(v if pd.notna(v) else None, eavs_lookup=eavs_lookup)
        for v in counties.tolist()
    ]

    def _opt(col: str) -> pd.Series:
        if col in raw.columns:
            return clean_opt_str(raw[col])
        return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))

    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(raw),
            "State_Abbr": ["GA"] * len(raw),
            "county_fips_2022": fips_vals,
            "county_name": counties,
            "application_status": _opt("application_status"),
            "ballot_status": _opt("ballot_status"),
            "status_reason": _opt("status_reason"),
            "ballot_style": _opt("ballot_style"),
            "ballot_assisted": _opt("ballot_assisted"),
            "challenged_provisional": _opt("challenged_provisional"),
            "id_required": _opt("id_required"),
            "party": _opt("party"),
            "voter_count": _opt("voter_count"),
        }
    )
    return apply_arrow_schema(out, GA_ABSENTEE_SUMMARY_SCHEMA).reset_index(drop=True)


def parse_ga_audit_comparison_zip(
    zip_path: Path,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame | None:
    """Parse one GA Contest Results Comparison ZIP; return None if it is a 0.5% discrepancy ZIP."""
    path = Path(zip_path)
    _, raw = _read_first_xlsx_from_zip(path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), GA_AUDIT_COMPARISONS_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}
    if "enr ballots" in lut and "total discrepancies" in lut:
        return None
    if "contestid" not in lut or "originalcount" not in lut:
        raise ValueError(
            f"Unrecognized GA audit comparison schema in {path}: {raw.columns.tolist()}"
        )

    m_yr = _YEAR_RE.search(path.name)
    yr = int(m_yr.group(1)) if m_yr else 2026

    county_col = lut.get("county") or lut.get("jurisdictionname")
    if county_col:
        counties = _clean_nbsp_str(raw[county_col])
        scope = "jurisdiction" if "jurisdiction" in county_col.lower() else "county"
    else:
        counties = pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        scope = "statewide"

    fips_vals = [
        map_ga_county_to_fips(v if pd.notna(v) else None, eavs_lookup=eavs_lookup)
        for v in counties.tolist()
    ]

    out = pd.DataFrame(
        {
            "Year": [yr] * len(raw),
            "State_Abbr": ["GA"] * len(raw),
            "county_fips_2022": fips_vals,
            "county_name": counties,
            "report_scope": [scope] * len(raw),
            "contest_id": _clean_nbsp_str(raw[lut["contestid"]]),
            "contest_name": _clean_nbsp_str(raw[lut["contestname"]]),
            "detail_id": _clean_nbsp_str(raw[lut["detailid"]]),
            "detail_name": _clean_nbsp_str(raw[lut["detailname"]]),
            "original_count": _clean_nbsp_str(raw[lut["originalcount"]]),
            "audit_count": _clean_nbsp_str(raw[lut["auditcount"]]),
            "difference": _clean_nbsp_str(raw[lut["difference"]]),
            "source_zip": [path.name] * len(raw),
        }
    )
    return apply_arrow_schema(out, GA_AUDIT_COMPARISONS_SCHEMA).reset_index(drop=True)


def build_ga_discrepancy_report(
    data_dir: Path | None = None,
    *,
    url: str = GA_DISCREPANCY_REPORT_URL,
    local_zip: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> GaDiscrepancyBuildResult:
    """Build Tier A `ga_05_discrepancy_report.parquet` under `companions/state_admin/ga/`."""
    paths = paths_for(data_dir, tier=TIER_A, subdir=SUBDIR)
    if local_zip is not None:
        zip_path = Path(local_zip)
        if not zip_path.is_file():
            raise FileNotFoundError(f"Missing local GA 0.5% discrepancy ZIP: {zip_path}")
        raw_sha = file_sha256(zip_path)
    else:
        eff_transport = blocked_network_transport() if offline else transport
        zip_path, raw_sha = fetch_with_content_guard(
            url,
            paths.raw_dir / "georgia_2026_general_election_0.5_discrepancy_report.zip",
            tier=TIER_A,
            expected_kind="zip",
            transport=eff_transport,
            offline=offline,
            label="GA 2026G 0.5% discrepancy report ZIP",
        )

    df = parse_ga_discrepancy_zip(zip_path)
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        paths.external_dir / "ga_05_discrepancy_report.parquet",
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=TIER_A,
        raw_sha256={zip_path.name: raw_sha},
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["ga_05_discrepancy_report"]),
        pq_path.with_suffix(".odcs.json"),
    )
    logger.success(f"Built GA Tier A 0.5% discrepancy report: {len(df)} contests")
    return GaDiscrepancyBuildResult(
        paths=paths,
        parquet_path=pq_path,
        receipt_path=rec_path,
        odcs_path=odcs_path,
        row_count=len(df),
    )


def build_ga_local_harvests(
    data_dir: Path | None = None,
    *,
    absentee_csv: Path | None = None,
    audits_dir: Path | None = None,
    include_absentee: bool = True,
    include_audits: bool = True,
    offline: bool = False,
) -> GaLocalHarvestBuildResult:
    """Build Tier C GA absentee summary & RLA audit comparisons under `companions_local/`.

    When ``offline=True`` and the raw local harvest file/directory is absent or empty, verifies
    and reuses existing receipt-backed Parquets in ``companions_local/`` (failing closed on
    missing or tampered receipts).
    """
    paths = paths_for(data_dir, tier=TIER_C, subdir=SUBDIR)
    eavs_lookup = load_eavs_county_lookup(data_dir)

    abs_pq = abs_rec = abs_odcs = None
    aud_pq = aud_rec = aud_odcs = None
    row_counts: dict[str, int] = {}

    if include_absentee:
        csv_path = (
            Path(absentee_csv)
            if absentee_csv is not None
            else paths.raw_dir / "ga_absentee_2026g_county_summary.csv"
        )
        if not csv_path.is_file():
            if offline:
                abs_pq = paths.external_dir / "ga_absentee_2026g_county_summary.parquet"
                abs_meta = verify_parquet_receipt(abs_pq)
                abs_rec = receipt_path_for(abs_pq)
                abs_odcs = abs_pq.with_suffix(".odcs.json")
                if not abs_odcs.is_file():
                    write_odcs_contract(
                        build_odcs_contract_from_parquet(
                            abs_pq, DATASET_SPECS["ga_absentee_2026g_county_summary"]
                        ),
                        abs_odcs,
                    )
                row_counts["ga_absentee_2026g_county_summary"] = int(abs_meta["row_count"])
            else:
                raise FileNotFoundError(
                    f"Missing Tier C GA absentee summary CSV: {csv_path}. "
                    "Stage harvested file first."
                )
        else:
            abs_df = parse_ga_absentee_summary_csv(csv_path, eavs_lookup=eavs_lookup)
            extra: dict[str, Any] = {
                "unique_counties": int(abs_df["county_fips_2022"].nunique()),
                "total_voters": int(abs_df["voter_count"].sum()) if not abs_df.empty else 0,
            }
            sib_meta = csv_path.with_suffix(".sha256.json")
            if sib_meta.is_file():
                extra["upstream_harvest_receipt"] = json.loads(sib_meta.read_text(encoding="utf-8"))
            abs_pq, abs_rec = write_parquet_with_receipt(
                abs_df,
                paths.external_dir / "ga_absentee_2026g_county_summary.parquet",
                source_urls=[GA_ABSENTEE_SOURCE_URL],
                entity_grain=ENTITY_GRAIN,
                tier=TIER_C,
                raw_sha256={csv_path.name: file_sha256(csv_path)},
                extra_meta=extra,
            )
            abs_odcs = write_odcs_contract(
                build_odcs_contract_from_parquet(
                    abs_pq, DATASET_SPECS["ga_absentee_2026g_county_summary"]
                ),
                abs_pq.with_suffix(".odcs.json"),
            )
            row_counts["ga_absentee_2026g_county_summary"] = len(abs_df)

    if include_audits:
        src_audits = Path(audits_dir) if audits_dir is not None else paths.raw_dir / "ga_audits"
        zips = (
            sorted(p for p in src_audits.glob("*.zip") if p.is_file() and p.stat().st_size > 0)
            if src_audits.is_dir()
            else []
        )
        if not zips:
            if offline:
                aud_pq = paths.external_dir / "ga_rla_audit_comparisons.parquet"
                aud_meta = verify_parquet_receipt(aud_pq)
                aud_rec = receipt_path_for(aud_pq)
                aud_odcs = aud_pq.with_suffix(".odcs.json")
                if not aud_odcs.is_file():
                    write_odcs_contract(
                        build_odcs_contract_from_parquet(
                            aud_pq, DATASET_SPECS["ga_rla_audit_comparisons"]
                        ),
                        aud_odcs,
                    )
                row_counts["ga_rla_audit_comparisons"] = int(aud_meta["row_count"])
            elif not src_audits.is_dir():
                raise FileNotFoundError(
                    f"Missing Tier C GA audits directory: {src_audits}. Stage harvested ZIPs first."
                )
            else:
                raise FileNotFoundError(f"No GA audit ZIP files found in {src_audits}.")
        else:
            frames: list[pd.DataFrame] = []
            raw_shas: dict[str, str] = {}
            discrepancy_zips_skipped: list[str] = []
            for zp in zips:
                raw_shas[zp.name] = file_sha256(zp)
                parsed = parse_ga_audit_comparison_zip(zp, eavs_lookup=eavs_lookup)
                if parsed is None:
                    discrepancy_zips_skipped.append(zp.name)
                else:
                    frames.append(parsed)

            aud_df = (
                apply_arrow_schema(
                    pd.concat(frames, ignore_index=True), GA_AUDIT_COMPARISONS_SCHEMA
                )
                if frames
                else apply_arrow_schema(pd.DataFrame(), GA_AUDIT_COMPARISONS_SCHEMA)
            )
            aud_pq, aud_rec = write_parquet_with_receipt(
                aud_df,
                paths.external_dir / "ga_rla_audit_comparisons.parquet",
                source_urls=[GA_AUDITS_SOURCE_URL],
                entity_grain=ENTITY_GRAIN,
                tier=TIER_C,
                raw_sha256=raw_shas,
                extra_meta={
                    "comparison_zips_parsed": len(frames),
                    "discrepancy_zips_routed_to_tier_a": discrepancy_zips_skipped,
                },
            )
            aud_odcs = write_odcs_contract(
                build_odcs_contract_from_parquet(aud_pq, DATASET_SPECS["ga_rla_audit_comparisons"]),
                aud_pq.with_suffix(".odcs.json"),
            )
            row_counts["ga_rla_audit_comparisons"] = len(aud_df)

    logger.success(f"Built GA Tier C local harvest artifacts: {row_counts}")
    return GaLocalHarvestBuildResult(
        paths=paths,
        absentee_parquet=abs_pq,
        absentee_receipt=abs_rec,
        absentee_odcs=abs_odcs,
        audits_parquet=aud_pq,
        audits_receipt=aud_rec,
        audits_odcs=aud_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build GA Tier A discrepancy & Tier C harvests.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--local-discrepancy-zip", type=Path, default=None)
    parser.add_argument("--absentee-csv", type=Path, default=None)
    parser.add_argument("--audits-dir", type=Path, default=None)
    args = parser.parse_args(argv)
    build_ga_discrepancy_report(
        args.data_dir, local_zip=args.local_discrepancy_zip, offline=args.skip_downloads
    )
    if args.absentee_csv is not None or args.audits_dir is not None or args.skip_downloads:
        build_ga_local_harvests(
            args.data_dir,
            absentee_csv=args.absentee_csv,
            audits_dir=args.audits_dir,
            include_absentee=args.absentee_csv is not None or args.skip_downloads,
            include_audits=args.audits_dir is not None or args.skip_downloads,
            offline=args.skip_downloads,
        )


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "GA_ABSENTEE_SOURCE_URL",
    "GA_ABSENTEE_SUMMARY_SCHEMA",
    "GA_AUDITS_SOURCE_URL",
    "GA_AUDIT_COMPARISONS_SCHEMA",
    "GA_COUNTY_TO_FIPS",
    "GA_DISCREPANCY_REPORT_URL",
    "GA_DISCREPANCY_SCHEMA",
    "SUBDIR",
    "TIER_A",
    "TIER_C",
    "GaDiscrepancyBuildResult",
    "GaLocalHarvestBuildResult",
    "build_ga_discrepancy_report",
    "build_ga_local_harvests",
    "main",
    "map_ga_county_to_fips",
    "parse_ga_absentee_summary_csv",
    "parse_ga_audit_comparison_zip",
    "parse_ga_discrepancy_zip",
]
