"""Tier A connector for Idaho monthly county voter registration totals (`YYYYMM_CountyTotals.csv`).

Source:
- ``https://archive.voteidaho.gov/data/voter-registrations/202612_CountyTotals.csv``

Format nuances handled:
- Strips quoted comma- and space-padded integers (e.g. ``" 57,616 "``, `` 854 ``).
- Normalizes all 44 Idaho counties (``16001..16087``).
- Caveat: Idaho is a HAVA-exempt Election Day Registration (EDR) state (no provisional ballots).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
import re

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
from eavs.io import apply_arrow_schema, clean_opt_str

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/id"

ID_DEFAULT_YM: str = "202612"
ID_COUNTY_VR_URL_TEMPLATE: str = (
    "https://archive.voteidaho.gov/data/voter-registrations/{ym}_CountyTotals.csv"
)
ID_COUNTY_VR_URL: str = ID_COUNTY_VR_URL_TEMPLATE.format(ym=ID_DEFAULT_YM)

ID_COUNTY_TO_FIPS: dict[str, str] = {
    "ADA": "16001",
    "ADAMS": "16003",
    "BANNOCK": "16005",
    "BEAR LAKE": "16007",
    "BENEWAH": "16009",
    "BINGHAM": "16011",
    "BLAINE": "16013",
    "BOISE": "16015",
    "BONNER": "16017",
    "BONNEVILLE": "16019",
    "BOUNDARY": "16021",
    "BUTTE": "16023",
    "CAMAS": "16025",
    "CANYON": "16027",
    "CARIBOU": "16029",
    "CASSIA": "16031",
    "CLARK": "16033",
    "CLEARWATER": "16035",
    "CUSTER": "16037",
    "ELMORE": "16039",
    "FRANKLIN": "16041",
    "FREMONT": "16043",
    "GEM": "16045",
    "GOODING": "16047",
    "IDAHO": "16049",
    "JEFFERSON": "16051",
    "JEROME": "16053",
    "KOOTENAI": "16055",
    "LATAH": "16057",
    "LEMHI": "16059",
    "LEWIS": "16061",
    "LINCOLN": "16063",
    "MADISON": "16065",
    "MINIDOKA": "16067",
    "NEZ PERCE": "16069",
    "ONEIDA": "16071",
    "OWYHEE": "16073",
    "PAYETTE": "16075",
    "POWER": "16077",
    "SHOSHONE": "16079",
    "TETON": "16081",
    "TWIN FALLS": "16083",
    "VALLEY": "16085",
    "WASHINGTON": "16087",
}

_YM_RE = re.compile(r"(20\d{2})(0[1-9]|1[0-2])")

ID_COUNTY_VR_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("report_month", pa.int64()),
        ("report_ym", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("con_voters", pa.int64()),
        ("dem_voters", pa.int64()),
        ("lib_voters", pa.int64()),
        ("rep_voters", pa.int64()),
        ("una_voters", pa.int64()),
        ("total_voters", pa.int64()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "id_county_vr_totals": build_state_admin_spec(
        dataset_id="state_admin_id_county_vr_totals",
        table_name="id_county_vr_totals",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("report_ym", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Idaho 44-county foreign key to dim_county_2022 (16001-16087).",
            ),
        ),
        caveats=(
            "Idaho is a HAVA-exempt Election Day Registration (EDR) state (no provisionals).",
            "Strips quoted comma- and whitespace-padded integers from VoteIdaho CSV exports.",
        ),
        description=(
            "Idaho Secretary of State monthly county voter registration totals by party "
            "(Constitution, Democratic, Libertarian, Republican, Unaffiliated)."
        ),
    ),
}


@dataclass(frozen=True)
class IdDirectBuildResult:
    """Output and provenance receipt produced by `build_id_direct`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    row_count: int
    unique_counties: int


def map_id_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map an Idaho county name to 5-digit FIPS (all 44 counties 16001..16087)."""
    norm = normalize_county_name(name, state_abbr="ID")
    if not norm:
        return None
    if eavs_lookup and ("ID", norm) in eavs_lookup:
        return eavs_lookup[("ID", norm)]
    return ID_COUNTY_TO_FIPS.get(norm)


def _clean_padded_int(series: pd.Series) -> pd.Series:
    vals: list[int | None] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            vals.append(None)
            continue
        cleaned = str(raw).replace(",", "").strip()
        if not cleaned:
            vals.append(None)
            continue
        vals.append(int(cleaned))
    return pd.Series(vals, index=series.index, dtype=pd.ArrowDtype(pa.int64()))


def parse_id_county_vr_csv(
    csv_path: Path,
    *,
    report_ym: str | None = None,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse Idaho `YYYYMM_CountyTotals.csv`, stripping padded commas and resolving 44 FIPS."""
    path = Path(csv_path)
    ym = report_ym
    if ym is None:
        m = _YM_RE.search(path.name)
        ym = m.group(0) if m else ID_DEFAULT_YM
    m_ym = _YM_RE.fullmatch(ym)
    if not m_ym:
        raise ValueError(f"Invalid Idaho report_ym {ym!r}; expected YYYYMM.")
    yr, mon = int(m_ym.group(1)), int(m_ym.group(2))

    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), ID_COUNTY_VR_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}
    if "county" not in lut or "total" not in lut:
        raise ValueError(f"ID CountyTotals CSV {path} missing required columns: {raw.columns}")

    counties = clean_opt_str(raw[lut["county"]])
    keep_mask = counties.notna() & ~counties.str.lower().str.startswith(("total", "state total"))
    work = raw.loc[keep_mask].copy().reset_index(drop=True)
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), ID_COUNTY_VR_SCHEMA)

    clean_counties = clean_opt_str(work[lut["county"]])
    fips_vals = [
        map_id_county_to_fips(v if pd.notna(v) else None, eavs_lookup=eavs_lookup)
        for v in clean_counties.tolist()
    ]

    def _int_col(key: str) -> pd.Series:
        col = lut.get(key)
        if col is None:
            return pd.Series([pd.NA] * len(work), index=work.index, dtype=pd.ArrowDtype(pa.int64()))
        return _clean_padded_int(work[col])

    out = pd.DataFrame(
        {
            "Year": [yr] * len(work),
            "report_month": [mon] * len(work),
            "report_ym": [ym] * len(work),
            "State_Abbr": ["ID"] * len(work),
            "county_fips_2022": fips_vals,
            "county_name": clean_counties,
            "con_voters": _int_col("con"),
            "dem_voters": _int_col("dem"),
            "lib_voters": _int_col("lib"),
            "rep_voters": _int_col("rep"),
            "una_voters": _int_col("una"),
            "total_voters": _int_col("total"),
        }
    )
    return apply_arrow_schema(out, ID_COUNTY_VR_SCHEMA).reset_index(drop=True)


def build_id_direct(
    data_dir: Path | None = None,
    *,
    report_yms: Sequence[str] = (ID_DEFAULT_YM,),
    urls_by_ym: Mapping[str, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> IdDirectBuildResult:
    """Fetch, parse, and write receipt-backed Idaho monthly county VR Parquet output."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    eavs_lookup = load_eavs_county_lookup(data_dir)

    frames: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    used_urls: list[str] = []

    for ym in sorted({str(y).strip() for y in report_yms}):
        url = (
            urls_by_ym[ym]
            if urls_by_ym and ym in urls_by_ym
            else ID_COUNTY_VR_URL_TEMPLATE.format(ym=ym)
        )
        dest = paths.raw_dir / f"{ym}_CountyTotals.csv"
        csv_path, sha = fetch_with_content_guard(
            url,
            dest,
            tier=TIER,
            expected_kind="csv",
            transport=eff_transport,
            offline=offline,
            label=f"ID {ym} CountyTotals.csv",
        )
        raw_shas[dest.name] = sha
        used_urls.append(url)
        frames.append(parse_id_county_vr_csv(csv_path, report_ym=ym, eavs_lookup=eavs_lookup))

    combined = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), ID_COUNTY_VR_SCHEMA)
        if frames
        else apply_arrow_schema(pd.DataFrame(), ID_COUNTY_VR_SCHEMA)
    )
    n_counties = int(combined["county_fips_2022"].nunique()) if not combined.empty else 0

    pq_path, rec_path = write_parquet_with_receipt(
        combined,
        paths.external_dir / "id_county_vr_totals.parquet",
        source_urls=used_urls,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_shas,
        extra_meta={"unique_counties": n_counties, "report_yms": sorted(set(report_yms))},
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["id_county_vr_totals"]),
        pq_path.with_suffix(".odcs.json"),
    )
    logger.success(f"Built ID direct county VR: {len(combined)} rows ({n_counties} counties)")
    return IdDirectBuildResult(
        paths=paths,
        parquet_path=pq_path,
        receipt_path=rec_path,
        odcs_path=odcs_path,
        row_count=len(combined),
        unique_counties=n_counties,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest Idaho monthly CountyTotals.csv VR data.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--ym", default=ID_DEFAULT_YM, help="Report YYYYMM (default 202612).")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    args = parser.parse_args(argv)
    build_id_direct(args.data_dir, report_yms=(args.ym,), offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "ID_COUNTY_TO_FIPS",
    "ID_COUNTY_VR_SCHEMA",
    "ID_COUNTY_VR_URL",
    "ID_COUNTY_VR_URL_TEMPLATE",
    "ID_DEFAULT_YM",
    "SUBDIR",
    "TIER",
    "IdDirectBuildResult",
    "build_id_direct",
    "main",
    "map_id_county_to_fips",
    "parse_id_county_vr_csv",
]
