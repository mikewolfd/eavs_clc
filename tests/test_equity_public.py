"""Offline unit tests and ODCS Arrow parity checks for all 6 equity_public companion modules."""

from __future__ import annotations

import io
import os
from pathlib import Path
import zipfile

import httpx
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean, verify_parquet_receipt
from companions.equity_public import (
    acs_b18101,
    bls_laus,
    cdc_svi,
    expected_churn,
    pdb_county,
    tribal_aiannh,
)
from companions.odcs import (
    DatasetSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)

ALL_MODULES = (
    cdc_svi,
    acs_b18101,
    tribal_aiannh,
    pdb_county,
    bls_laus,
    expected_churn,
)


def _assert_parquet_odcs_and_pii(parquet_path: Path, spec: DatasetSpec) -> pd.DataFrame:
    """Verify sibling receipt, voter_aggregate PII cleanliness, and exact ODCS Arrow parity."""
    verify_parquet_receipt(parquet_path)
    df = pd.read_parquet(parquet_path)
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=str(parquet_path))
    contract = build_odcs_contract_from_parquet(parquet_path, spec)
    assert_odcs_arrow_parity(parquet_path, contract)
    return df


def test_all_equity_public_modules_declare_required_metadata_and_specs() -> None:
    seen_names: set[str] = set()
    for mod in ALL_MODULES:
        assert isinstance(mod.CONNECTOR_NAME, str) and mod.CONNECTOR_NAME
        assert mod.CONNECTOR_NAME not in seen_names
        seen_names.add(mod.CONNECTOR_NAME)
        assert mod.CONNECTOR_TIER in {"A", "C"}
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert isinstance(mod.DATASET_SPECS, dict) and mod.DATASET_SPECS
        for key, spec in mod.DATASET_SPECS.items():
            assert isinstance(spec, DatasetSpec), f"{mod.CONNECTOR_NAME}:{key}"
            assert spec.entity_grain == "voter_aggregate"
            assert spec.tier in {"A", "C"}
            assert spec.primary_key


# ---------------------------------------------------------------------------
# 1. CDC SVI 2022
# ---------------------------------------------------------------------------


def test_cdc_svi_masks_sentinels_normalizes_keys_and_odcs(tmp_path: Path) -> None:
    csv_body = (
        "\ufeffST,STATE,ST_ABBR,STCNTY,COUNTY,FIPS,LOCATION,AREA_SQMI,E_TOTPOP,E_HU,E_HH,"
        "E_POV150,EP_POV150,EPL_POV150,E_DISABL,EP_DISABL,EPL_DISABL,"
        "E_MOBILE,EP_MOBILE,EPL_MOBILE,SPL_THEME1,RPL_THEME1,SPL_THEME2,RPL_THEME2,"
        "SPL_THEME3,RPL_THEME3,SPL_THEME4,RPL_THEME4,SPL_THEMES,RPL_THEMES,"
        "F_THEME1,F_THEME2,F_THEME3,F_THEME4,F_TOTAL,E_NOINT,EP_NOINT\n"
        '1,Alabama,al,1001,Autauga County,1001,"Autauga County, Alabama",594.45,58761,24457,22308,'
        "11780,20.2,0.45,9425,16.1,0.62,3805,15.6,0.71,2.10,0.42,1.80,0.38,0.50,0.50,2.20,0.44,"
        "6.60,0.48,0,1,0,0,1,2100,9.4\n"
        '35,New Mexico,NM,35013,Doña Ana County,35013,"Doña Ana County, New Mexico",3807.5,-999,'
        "-999.0,-555555555,-999,-999.0,-999,-555555555,-999.0,-999,1200,10.5,0.55,-999.0,-999,"
        "2.1,0.75,0.90,0.90,-999,-999.0,-999,-999.0,-999,2,1,-999,-999,4500,18.2\n"
    ).encode("utf-8")

    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=csv_body, request=req))
    res = cdc_svi.run_cdc_svi(data_dir=tmp_path, transport=transport)
    assert res.row_count == 2
    assert res.masked_sentinel_cells == 18

    df = _assert_parquet_odcs_and_pii(
        res.parquet_path, cdc_svi.DATASET_SPECS["cdc_svi_2022_county"]
    )
    assert df["county_fips_2022"].tolist() == ["01001", "35013"]
    assert df["State_Abbr"].tolist() == ["AL", "NM"]
    assert df["state_fips"].tolist() == ["01", "35"]

    row_nm = df.loc[df["county_fips_2022"] == "35013"].iloc[0]
    for col in ("e_totpop", "e_hu", "e_hh", "e_disabl", "rpl_theme1", "rpl_themes", "f_total"):
        assert pd.isna(row_nm[col]), f"Expected {col} sentinel to be masked to NA"
    assert row_nm["rpl_theme2"] == pytest.approx(0.75)
    assert row_nm["e_mobilehome"] == pytest.approx(1200.0)

    # Delete raw CSV and confirm offline receipt reuse succeeds with zero network
    (res.paths.raw_dir / cdc_svi.SVI_RAW_FILENAME).unlink()
    res_off = cdc_svi.run_cdc_svi(data_dir=tmp_path, offline=True)
    assert res_off.row_count == 2


def test_cdc_svi_rejects_soft_200_waf_html(tmp_path: Path) -> None:
    waf = b"<!DOCTYPE html><html><head><title>Access Denied</title></head></html>"
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=waf, request=req))
    with pytest.raises(ValueError, match="soft-200 HTML/WAF"):
        cdc_svi.run_cdc_svi(data_dir=tmp_path, transport=transport)


# ---------------------------------------------------------------------------
# 2. ACS B18101 (Adult Disability Status, Tier C stream-and-shred)
# ---------------------------------------------------------------------------


def _build_mock_b18101_dat() -> bytes:
    cols = ["GEO_ID"]
    for i in range(1, 40):
        cols.extend([f"B18101_E{i:03d}", f"B18101_M{i:03d}"])

    def _make_row(
        geo_id: str,
        tot: int,
        adult_tot_each: int,
        adult_dis_each: int,
        moe_each: int,
        *,
        controlled_moe: bool = False,
    ) -> list[str]:
        vals: dict[str, int] = {f"B18101_E{i:03d}": 0 for i in range(1, 40)}
        vals.update({f"B18101_M{i:03d}": 0 for i in range(1, 40)})
        vals["B18101_E001"] = tot
        vals["B18101_M001"] = -555555555 if controlled_moe else 50
        for c in acs_b18101.ADULT_TOTAL_CELLS:
            vals[f"B18101_E{c}"] = adult_tot_each
            vals[f"B18101_M{c}"] = -555555555 if controlled_moe else moe_each
        for c in acs_b18101.ADULT_DISABILITY_CELLS:
            vals[f"B18101_E{c}"] = adult_dis_each
            vals[f"B18101_M{c}"] = moe_each
        for c in acs_b18101.ADULT_NO_DISABILITY_CELLS:
            vals[f"B18101_E{c}"] = adult_tot_each - adult_dis_each
            vals[f"B18101_M{c}"] = moe_each
        return [geo_id, *(str(vals[k]) for k in cols[1:])]

    lines = [
        "|".join(cols),
        # Nation & subcomponent (ignored)
        "|".join(_make_row("0100000US", 330000000, 10000, 1000, 10)),
        "|".join(_make_row("0100089US", 1000000, 500, 50, 10)),
        # State (SUMLEVEL 040)
        "|".join(_make_row("0400000US01", 5000000, 400000, 80000, 100)),
        # Counties (SUMLEVEL 050)
        "|".join(_make_row("0500000US01001", 58000, 5000, 1000, 30)),
        "|".join(_make_row("0500000US35013", 220000, 20000, 3000, 40, controlled_moe=True)),
        # AIANNH tribal areas (SUMLEVEL 250)
        "|".join(_make_row("2500000US2430", 160000, 12000, 2400, 25)),
        # Tract (SUMLEVEL 140 - must be skipped!)
        "|".join(_make_row("1400000US01001020100", 2000, 150, 25, 10)),
    ]
    return ("\n".join(lines) + "\n").encode("utf-8")


def test_acs_b18101_stream_shred_offline_and_odcs(tmp_path: Path) -> None:
    payload = _build_mock_b18101_dat()
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=payload, request=req))

    # Disk headroom guard fails closed on impossible floor
    with pytest.raises(RuntimeError, match="Disk headroom floor breached"):
        acs_b18101.run_acs_b18101(
            data_dir=tmp_path,
            transport=transport,
            min_free_gib=999_999.0,
        )

    res = acs_b18101.run_acs_b18101(
        data_dir=tmp_path,
        include_state=True,
        shred_raw=True,
        min_free_gib=0.0,
        transport=transport,
    )
    assert res.county_rows == 2
    assert res.aiannh_rows == 1
    assert res.state_rows == 1
    assert res.raw_shredded is True
    assert not (res.paths.raw_dir / acs_b18101.ACS_B18101_RAW_FILENAME).exists()

    c_df = _assert_parquet_odcs_and_pii(
        res.county_parquet, acs_b18101.DATASET_SPECS["acs_b18101_county_2024"]
    )
    a_df = _assert_parquet_odcs_and_pii(
        res.aiannh_parquet, acs_b18101.DATASET_SPECS["acs_b18101_aiannh_2024"]
    )
    assert res.state_parquet is not None
    s_df = _assert_parquet_odcs_and_pii(
        res.state_parquet, acs_b18101.DATASET_SPECS["acs_b18101_state_2024"]
    )

    al = c_df.loc[c_df["county_fips_2022"] == "01001"].iloc[0]
    assert al["State_Abbr"] == "AL"
    assert al["adult_pop_est"] == 8 * 5000
    assert al["adult_disability_est"] == 8 * 1000
    assert al["adult_no_disability_est"] == 8 * 4000
    assert al["adult_disability_rate"] == pytest.approx(0.20)
    assert al["adult_pop_moe"] == pytest.approx((8 * (30**2)) ** 0.5)

    # Controlled -555555555 MOE contributes 0 variance in quadrature
    nm = c_df.loc[c_df["county_fips_2022"] == "35013"].iloc[0]
    assert nm["total_noninst_pop_moe"] == 0
    assert nm["adult_pop_moe"] == pytest.approx(0.0)
    assert nm["adult_disability_rate"] == pytest.approx(0.15)

    assert a_df.iloc[0]["aiannh_code"] == "2430"
    assert a_df.iloc[0]["adult_disability_rate"] == pytest.approx(0.20)
    assert s_df.iloc[0]["State_Abbr"] == "AL"

    # Offline mode succeeds after raw blob was shredded via verify_parquet_receipt
    res_off = acs_b18101.run_acs_b18101(
        data_dir=tmp_path,
        include_state=True,
        offline=True,
    )
    assert res_off.county_rows == 2
    assert res_off.aiannh_rows == 1
    assert res_off.state_rows == 1


# ---------------------------------------------------------------------------
# 3. Tribal AIANNH + CVAP Special Tabulation ZIP (stream-extract & shred)
# ---------------------------------------------------------------------------


def _build_mock_aiannh_and_cvap_bytes() -> tuple[bytes, bytes]:
    rel_text = (
        "\ufeffOID_AIANNH_20|GEOID_AIANNH_20|NAMELSAD_AIANNH_20|AREALAND_AIANNH_20|"
        "AREAWATER_AIANNH_20|MTFCC_AIANNH_20|CLASSFP_AIANNH_20|FUNCSTAT_AIANNH_20|"
        "OID_TRACT_20|GEOID_TRACT_20|NAMELSAD_TRACT_20|AREALAND_TRACT_20|AREAWATER_TRACT_20|"
        "MTFCC_TRACT_20|FUNCSTAT_TRACT_20|AREALAND_PART|AREAWATER_PART\n"
        # County 04001 (Apache AZ): Tract 1 fully in Navajo (2430); Tract 2 50% in 2430 & 50% non
        "1|2430|Navajo Nation Reservation|100000|0|G2101|D2|A|10|04001942600|"
        "Tract 9426|1000|0|G5020|S|1000|0\n"
        "1|2430|Navajo Nation Reservation|100000|0|G2101|D2|A|11|04001970100|"
        "Tract 9701|2000|0|G5020|S|1000|0\n"
        "||||||||11|04001970100|Tract 9701|2000|0|G5020|S|1000|0\n"
        # County 35013 (Doña Ana NM): zero AIANNH overlap
        "||||||||20|35013000100|Tract 1|5000|0|G5020|S|5000|0\n"
        # CT legacy 2020 county 09011 (New London): overlaps Mashantucket Pequot & Mohegan
        "2|2155|Mashantucket Pequot Reservation|5000|0|G2101|D2|A|30|09011705101|"
        "Tract 7051.01|4000|0|G5020|S|1000|0\n"
        "3|2315|Mohegan Reservation|2000|0|G2101|D2|A|30|09011705101|"
        "Tract 7051.01|4000|0|G5020|S|500|0\n"
    ).encode("utf-8")

    # Latin-1 encoded County.csv (Doña Ana!) and Tract.csv inside ZIP alongside huge BlockGr.csv
    county_csv = (
        "geoname,lntitle,geoid,lnnumber,tot_est,tot_moe,adu_est,adu_moe,"
        "cit_est,cit_moe,cvap_est,cvap_moe\n"
        '"Apache County, Arizona",Total,0500000US04001,1,'
        "66000,0,48000,50,65000,100,45000,200\n"
        '"Apache County, Arizona",American Indian or Alaska Native Alone,0500000US04001,3,'
        "48000,150,35000,120,47900,150,34000,180\n"
        '"Apache County, Arizona",American Indian or Alaska Native and White,0500000US04001,8,'
        "1000,50,800,40,1000,50,750,40\n"
        '"Doña Ana County, New Mexico",Total,0500000US35013,1,'
        "220000,0,165000,100,190000,400,140000,500\n"
        '"Doña Ana County, New Mexico",American Indian or Alaska Native Alone,0500000US35013,3,'
        "2500,100,2000,80,2400,100,1800,90\n"
        # CT 2022+ Planning Region 09180 (Southeastern CT): absent from rel2020!
        '"Southeastern Connecticut Planning Region, Connecticut",Total,0500000US09180,1,'
        "280000,0,220000,50,270000,200,210000,300\n"
    ).encode("latin-1")

    tract_csv = (
        "geoname,lntitle,geoid,lnnumber,cit_est,cit_moe,cvap_est,cvap_moe\n"
        '"Tract 9426, Apache County, Arizona",Total,1400000US04001942600,1,32000,200,25000,150\n'
        '"Tract 9426, Apache County, Arizona",AIAN Alone,1400000US04001942600,3,'
        "30000,200,24000,150\n"
        '"Tract 9701, Apache County, Arizona",Total,1400000US04001970100,1,24000,200,20000,150\n'
        '"Tract 1, Doña Ana County, New Mexico",Total,1400000US35013000100,1,'
        "190000,400,140000,500\n"
    ).encode("latin-1")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("County.csv", county_csv)
        zf.writestr("Tract.csv", tract_csv)
        zf.writestr("BlockGr.csv", b"must_never_be_unpacked_to_disk\n")
    return rel_text, buf.getvalue()


def test_tribal_aiannh_cvap_zip_stream_shred_and_odcs(tmp_path: Path) -> None:
    rel_bytes, zip_bytes = _build_mock_aiannh_and_cvap_bytes()

    def _handler(req: httpx.Request) -> httpx.Response:
        if "tab20_aiannh20" in str(req.url):
            return httpx.Response(200, content=rel_bytes, request=req)
        if "CVAP_2020-2024" in str(req.url):
            return httpx.Response(200, content=zip_bytes, request=req)
        return httpx.Response(404, request=req)

    res = tribal_aiannh.run_tribal_aiannh(
        data_dir=tmp_path,
        shred_raw=True,
        min_free_gib=0.0,
        transport=httpx.MockTransport(_handler),
    )
    # CT legacy 09011 is excluded from county_fips_2022 PK spine -> 3 rows (04001, 09180, 35013)
    assert res.tribal_county_rows == 3
    assert res.cvap_county_rows == 6
    assert res.cvap_zip_shredded is True
    assert not (res.paths.raw_dir / tribal_aiannh.CVAP_ZIP_RAW_FILENAME).exists()
    # Confirm BlockGr.csv was NEVER unpacked anywhere under tmp_path
    assert not list(tmp_path.rglob("BlockGr.csv"))

    tribal_df = _assert_parquet_odcs_and_pii(
        res.tribal_parquet, tribal_aiannh.DATASET_SPECS["tribal_aiannh_county_2024"]
    )
    cvap_df = _assert_parquet_odcs_and_pii(
        res.cvap_county_parquet, tribal_aiannh.DATASET_SPECS["cvap_2020_2024_county"]
    )
    assert (tribal_df["race_schema_vintage"] == "spd15_1997").all()
    assert (cvap_df["race_schema_vintage"] == "spd15_1997").all()
    # Concept disambiguation: total_cvap_est vs AIAN subgroup CVAP concepts must differ!
    tribal_tags = tribal_aiannh.DATASET_SPECS["tribal_aiannh_county_2024"].concept_tags
    assert tribal_tags["total_cvap_est"] == "cvap-adult-citizen"
    assert tribal_tags["aian_cvap_est"] == "cvap-aian-subgroup"
    assert tribal_tags["aian_alone_or_combo_cvap_est"] == "cvap-aian-subgroup"

    az = tribal_df.loc[tribal_df["county_fips_2022"] == "04001"].iloc[0]
    assert az["State_Abbr"] == "AZ"
    assert az["county_fips_vintage"] == "2022"
    assert bool(az["has_rel2020_coverage"]) is True
    assert az["aiannh_count"] == 1
    assert az["aiannh_codes"] == "2430"
    assert az["aiannh_land_area_share"] == pytest.approx(2000.0 / 3000.0)
    # Tract 9426 (1.0 * 25000) + Tract 9701 (0.5 * 20000) = 35000 / 45000
    assert az["aiannh_tract_cvap_est"] == pytest.approx(35000.0)
    assert az["aiannh_tract_cvap_share"] == pytest.approx(35000.0 / 45000.0)
    assert az["aian_cvap_est"] == 34000
    assert az["aian_alone_or_combo_cvap_est"] == 34750
    assert az["total_cvap_est"] == 45000
    assert bool(az["has_aiannh_overlap"]) is True

    nm = tribal_df.loc[tribal_df["county_fips_2022"] == "35013"].iloc[0]
    assert nm["county_fips_vintage"] == "2022"
    assert bool(nm["has_rel2020_coverage"]) is True
    assert nm["aiannh_count"] == 0
    assert nm["aiannh_land_area_share"] == pytest.approx(0.0)
    assert nm["aiannh_tract_cvap_share"] == pytest.approx(0.0)
    assert bool(nm["has_aiannh_overlap"]) is False

    # CT 2022+ Planning Region 09180 (missing in rel2020) MUST NOT emit false-negative 0/False!
    ct_pr = tribal_df.loc[tribal_df["county_fips_2022"] == "09180"].iloc[0]
    assert ct_pr["county_fips_vintage"] == "2022"
    assert bool(ct_pr["has_rel2020_coverage"]) is False
    assert pd.isna(ct_pr["aiannh_count"])
    assert pd.isna(ct_pr["has_aiannh_overlap"])
    # CT legacy 2020 county 09011 must NEVER pollute county_fips_2022 PK spine
    assert "09011" not in tribal_df["county_fips_2022"].tolist()

    assert "Doña Ana County, New Mexico" in cvap_df["geoname"].tolist()
    assert (cvap_df["cvap_rounding_grid"] == 5).all()

    # Offline verification after CVAP ZIP shredding
    res_off = tribal_aiannh.run_tribal_aiannh(data_dir=tmp_path, offline=True)
    assert res_off.tribal_county_rows == 3
    assert res_off.cvap_county_rows == 6


# ---------------------------------------------------------------------------
# 4. Census PDB 2026 (Tract -> County weighted rollup, Tier C)
# ---------------------------------------------------------------------------


def test_pdb_detect_csv_encoding_handles_utf8_chunk_boundary(tmp_path: Path) -> None:
    """Multi-byte UTF-8 sequences straddling the 1 MiB chunk boundary decode as utf-8-sig."""
    utf8_boundary = tmp_path / "utf8_boundary.csv"
    # Byte 1_048_575 = 0xc3, byte 1_048_576 = 0xb1 ('ñ' straddling exact 1 MiB chunk boundary!)
    utf8_boundary.write_bytes(b"a" * 1_048_575 + "ñ".encode("utf-8") + b",ok\n")
    assert pdb_county._detect_csv_encoding(utf8_boundary) == "utf-8-sig"

    # Also test 4-byte UTF-8 sequence split across small chunk_size
    utf8_small = tmp_path / "utf8_small.csv"
    utf8_small.write_bytes(b"abc" + "🗺".encode("utf-8") + b"z\n")
    assert pdb_county._detect_csv_encoding(utf8_small, chunk_size=4) == "utf-8-sig"

    latin1_file = tmp_path / "latin1.csv"
    latin1_file.write_bytes("Doña Ana County\n".encode("latin-1"))
    assert pdb_county._detect_csv_encoding(latin1_file, chunk_size=4) == "latin-1"


def test_pdb_county_chunked_weighted_rollup_shred_and_odcs(tmp_path: Path) -> None:
    pdb_csv = (
        "GEO_ID,GIDTR,State,State_name,County,County_name,AIAN_LAND,LAND_AREA,"
        "Tot_Population_CEN_2020,Tot_Population_ACS_20_24,Tot_Housing_Units_ACS_20_24,"
        "Tot_Occp_Units_ACS_20_24,Low_Response_Score,self_response_rate_cen_2020,"
        "return_rate_cen_2020,pct_No_Health_Ins_ACS_20_24,No_Health_Ins_ACS_20_24,"
        "pct_HHD_No_Internet_ACS_20_24,HHD_No_Internet_ACS_20_24,"
        "pct_HHD_w_Broadband_ACS_20_24,HHD_w_Broadband_ACS_20_24,"
        "pct_Renter_Occp_HU_ACS_20_24,Renter_Occp_HU_ACS_20_24,"
        "pct_Mobile_Homes_ACS_20_24,Mobile_Homes_ACS_20_24,Med_HHD_Inc_ACS_20_24,"
        "UNUSED_EXTRA_COL_531\n"
        "1400000US01001020100,01001020100,01,Alabama,001,Autauga County,0,10.0,"
        "1000,1000,400,300,10.0,70.0,72.0,8.0,80,10.0,30,85.0,255,25.0,75,"
        '10.0,40,"$60,000",ignore\n'
        "1400000US01001020200,01001020200,01,Alabama,001,Autauga County,1,20.0,"
        "3000,3000,1200,900,30.0,50.0,52.0,16.0,480,20.0,180,75.0,675,45.0,405,"
        '20.0,240,"$80,000",ignore\n'
        "1400000US01001990000,01001990000,01,Alabama,001,Autauga County,0,0.0,"
        "0,-666666666,-666666666,-666666666,-999,-999,-999,-666666666,-666666666,"
        "-666666666,-666666666,-666666666,-666666666,-666666666,-666666666,"
        "-666666666,-666666666,-666666666,ignore\n"
        "1400000US35013000100,35013000100,35,New Mexico,013,Doña Ana County,0,50.0,"
        "2000,2000,800,700,22.5,60.0,61.0,12.0,240,15.0,105,80.0,560,35.0,245,"
        '15.0,120,"$55,000",ignore\n'
    ).encode("latin-1")

    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=pdb_csv, request=req))

    with pytest.raises(RuntimeError, match="Disk headroom floor breached"):
        pdb_county.run_pdb_county(data_dir=tmp_path, transport=transport, min_free_gib=999_999.0)

    res = pdb_county.run_pdb_county(
        data_dir=tmp_path,
        chunksize=2,
        shred_raw=True,
        min_free_gib=0.0,
        transport=transport,
    )
    assert res.county_rows == 2
    assert res.tracts_streamed == 4
    assert res.raw_shredded is True
    assert not (res.paths.raw_dir / pdb_county.PDB_RAW_FILENAME).exists()

    df = _assert_parquet_odcs_and_pii(res.parquet_path, pdb_county.DATASET_SPECS["pdb_2026_county"])
    al = df.loc[df["county_fips_2022"] == "01001"].iloc[0]
    assert al["State_Abbr"] == "AL"
    assert al["tract_count"] == 3
    assert al["lrs_valid_tract_count"] == 2
    assert al["aian_land_tract_count"] == 1
    assert al["tot_population_acs_20_24"] == pytest.approx(4000.0)
    # Pop-weighted LRS = (1000*10 + 3000*30) / 4000 = 25.0; unweighted mean = 20.0; max = 30.0
    assert al["low_response_score_pop_wtd"] == pytest.approx(25.0)
    assert al["low_response_score_mean"] == pytest.approx(20.0)
    assert al["low_response_score_max"] == pytest.approx(30.0)
    assert al["med_hhd_inc_acs_20_24"] == pytest.approx((300 * 60000 + 900 * 80000) / 1200)
    assert al["mobilehome_units_acs_20_24"] == pytest.approx(280.0)

    nm = df.loc[df["county_fips_2022"] == "35013"].iloc[0]
    assert nm["county_name"] == "Doña Ana County"

    res_off = pdb_county.run_pdb_county(data_dir=tmp_path, offline=True)
    assert res_off.county_rows == 2


# ---------------------------------------------------------------------------
# 5. BLS LAUS County (padded TSV, series_id parsing, explicit contact UA)
# ---------------------------------------------------------------------------


def test_bls_laus_padded_tsv_contact_ua_shred_and_odcs(tmp_path: Path) -> None:
    padded_tsv = (
        "series_id                     \tyear\tperiod\t       value\tfootnote_codes\r\n"
        # Pre-2004 row -> filtered out
        "LAUCN010010000000003          \t2003\tM10\t         5.5\t\r\n"
        # Non-target period M01 -> filtered out
        "LAUCN010010000000003          \t2024\tM01\t         3.1\t\r\n"
        # Target 2024 M10 (all 4 measures: 03, 04, 05, 06)
        "LAUCN010010000000003          \t2024\tM10\t         2.8\t\r\n"
        "LAUCN010010000000004          \t2024\tM10\t         750\t\r\n"
        "LAUCN010010000000005          \t2024\tM10\t       26000\t\r\n"
        "LAUCN010010000000006          \t2024\tM10\t       26750\t\r\n"
        # Target 2024 M13 annual with missing '-' unemployment count
        "LAUCN010010000000003          \t2024\tM13\t         3.0\t\r\n"
        "LAUCN010010000000004          \t2024\tM13\t           -\t\r\n"
        # Preliminary 2026 M10 with footnote 'P'
        "LAUCN010010000000003          \t2026\tM10\t         3.4\tP\r\n"
        "LAUCN010010000000006          \t2026\tM10\t       27100\tP\r\n"
        # Unrelated series format -> ignored
        "LAUST010000000000003          \t2024\tM10\t         2.9\t\r\n"
    ).encode("utf-8")

    captured_ua: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        captured_ua.append(req.headers.get("user-agent", ""))
        return httpx.Response(200, content=padded_tsv, request=req)

    res = bls_laus.run_bls_laus(
        data_dir=tmp_path,
        shred_raw=True,
        min_free_gib=0.0,
        transport=httpx.MockTransport(_handler),
    )
    assert captured_ua and "@" in captured_ua[0]
    assert res.row_count == 3
    assert res.max_year == 2026
    assert res.raw_shredded is True
    assert not (res.paths.raw_dir / bls_laus.BLS_RAW_FILENAME).exists()

    df = _assert_parquet_odcs_and_pii(
        res.parquet_path, bls_laus.DATASET_SPECS["bls_laus_county_2004_present"]
    )
    r24 = df.loc[(df["Year"] == 2024) & (df["period"] == "M10")].iloc[0]
    assert r24["county_fips_2022"] == "01001"
    assert r24["State_Abbr"] == "AL"
    assert r24["period_label"] == "october"
    assert r24["unemployment_rate"] == pytest.approx(2.8)
    assert r24["unemployed_count"] == 750
    assert r24["employed_count"] == 26000
    assert r24["labor_force_count"] == 26750
    assert bool(r24["is_preliminary"]) is False

    r24_ann = df.loc[(df["Year"] == 2024) & (df["period"] == "M13")].iloc[0]
    assert pd.isna(r24_ann["unemployed_count"])

    r26 = df.loc[(df["Year"] == 2026) & (df["period"] == "M10")].iloc[0]
    assert bool(r26["is_preliminary"]) is True
    assert r26["footnote_codes"] == "P"

    res_off = bls_laus.run_bls_laus(data_dir=tmp_path, offline=True)
    assert res_off.row_count == 3


# ---------------------------------------------------------------------------
# 6. Expected Churn: IRS SOI (utf-8-sig + latin-1) + CDC WONDER + Combiner
# ---------------------------------------------------------------------------


def test_expected_churn_irs_encodings_cdc_footer_suppressed_and_odcs(tmp_path: Path) -> None:
    # Cycle 2223 in strict latin-1 containing Doña Ana (0xf1) & statewide 000 row & -1 suppressed!
    out_2223 = (
        "y1_statefips,y1_countyfips,y2_statefips,y2_countyfips,y2_state,y2_countyname,n1,n2,agi\n"
        "35,000,96,000,NM,Total Migration-US and Foreign,50000,90000,1000000\n"
        "35,013,96,000,NM,Doña Ana County Total Migration-US and Foreign,4000,8000,200000\n"
        "35,013,97,000,NM,Doña Ana County Total Migration-US,3900,7800,195000\n"
        "35,013,97,001,NM,Doña Ana County Total Migration-Same State,1500,3000,70000\n"
        "35,013,97,003,NM,Doña Ana County Total Migration-Different State,2400,4800,125000\n"
        "35,013,98,000,NM,Doña Ana County Total Migration-Foreign,-1,-1,-1\n"
        "35,013,35,013,NM,Doña Ana County Non-migrants,76000,152000,4500000\n"
    ).encode("latin-1")

    in_2223 = (
        "y2_statefips,y2_countyfips,y1_statefips,y1_countyfips,y1_state,y1_countyname,n1,n2,agi\n"
        "35,013,96,000,NM,Doña Ana County Total Migration-US and Foreign,4500,9000,220000\n"
        "35,013,35,013,NM,Doña Ana County Non-migrants,76000,152000,4500000\n"
    ).encode("latin-1")

    # Cycle 2324 in UTF-8 BOM (utf-8-sig)
    out_2324 = (
        "\ufeffy1_statefips,y1_countyfips,y2_statefips,y2_countyfips,y2_state,y2_countyname,n1,n2,agi\n"
        "35,013,96,000,NM,Doña Ana County Total Migration-US and Foreign,5000,10000,250000\n"
        "35,013,35,013,NM,Doña Ana County Non-migrants,95000,190000,5000000\n"
    ).encode("utf-8")

    in_2324 = (
        "\ufeffy2_statefips,y2_countyfips,y1_statefips,y1_countyfips,y1_state,y1_countyname,n1,n2,agi\n"
        "35,013,96,000,NM,Doña Ana County Total Migration-US and Foreign,4800,9600,240000\n"
        "35,013,35,013,NM,Doña Ana County Non-migrants,95000,190000,5000000\n"
    ).encode("utf-8")

    url_payloads = {
        "countyoutflow2223.csv": out_2223,
        "countyinflow2223.csv": in_2223,
        "countyoutflow2324.csv": out_2324,
        "countyinflow2324.csv": in_2324,
    }

    def _handler(req: httpx.Request) -> httpx.Response:
        fname = str(req.url).rsplit("/", 1)[-1]
        if fname in url_payloads:
            return httpx.Response(200, content=url_payloads[fname], request=req)
        return httpx.Response(404, request=req)

    # Local CDC WONDER TSV with Suppressed, Unreliable, provisional, partial, Total, and --- footer
    wonder_tsv = tmp_path / "mock_cdc_wonder.tsv"
    wonder_tsv.write_text(
        '"Notes"\t"Residence County (without Puerto Rico)"\t'
        '"Residence County (without Puerto Rico) Code"\t"Year"\t"Year Code"\tDeaths\n'
        '\t"Doña Ana County, NM"\t"35013"\t"2023"\t"2023"\t1800\n'
        '\t"Doña Ana County, NM"\t"35013"\t"2024"\t"2024"\t1900\n'
        '\t"Doña Ana County, NM"\t"35013"\t"2025 (provisional)"\t"2025"\t1850\n'
        '\t"Doña Ana County, NM"\t"35013"\t"2026 (provisional and partial)"\t"2026"\t1600\n'
        '\t"Loving County, TX"\t"48301"\t"2023"\t"2023"\tSuppressed\n'
        '\t"Kalawao County, HI"\t"15005"\t"2024"\t"2024"\tUnreliable\n'
        '"Total"\t""\t""\t""\t""\t7150\n'
        '"---"\n'
        '"Dataset: Provisional Mortality Statistics, 2018 through Last Week"\n'
        '"Caveats:"\n'
        '"1. Suppressed under confidentiality rules."\n',
        encoding="utf-8",
    )

    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": ["35013", "48301"],
            "total_cvap_est": [140000, 80],
        }
    )

    res = expected_churn.run_expected_churn(
        data_dir=tmp_path,
        cycles=("2223", "2324"),
        cdc_wonder_tsv=wonder_tsv,
        cvap_denominator=cvap_df,
        transport=httpx.MockTransport(_handler),
    )
    assert res.irs_rows == 2
    assert res.cdc_rows == 6
    assert res.expected_churn_rows == 6

    # Strict Tier isolation: IRS SOI under Tier A (companions/), CDC & combined under Tier C
    assert "/external/companions/equity_public/expected_churn/" in res.irs_parquet.as_posix()
    assert res.cdc_parquet is not None
    assert "/external/companions_local/equity_public/expected_churn/" in res.cdc_parquet.as_posix()
    assert (
        "/external/companions_local/equity_public/expected_churn/"
        in res.expected_churn_parquet.as_posix()
    )

    irs_df = _assert_parquet_odcs_and_pii(
        res.irs_parquet, expected_churn.DATASET_SPECS["irs_soi_county_migration"]
    )
    cdc_df = _assert_parquet_odcs_and_pii(
        res.cdc_parquet, expected_churn.DATASET_SPECS["cdc_wonder_adult_mortality"]
    )
    # Confirm CDC WONDER ODCS contract tags county_fips_2020 with canonical county-fips-2020 URN
    cdc_contract = build_odcs_contract_from_parquet(
        res.cdc_parquet, expected_churn.DATASET_SPECS["cdc_wonder_adult_mortality"]
    )
    cdc_props = {p["name"]: p for p in cdc_contract["schema"][0]["properties"]}
    assert "county_fips_2020" in cdc_props
    assert any(
        cp["property"] == "concept" and cp["value"] == "urn:ddk:geography:concept:county-fips-2020"
        for cp in cdc_props["county_fips_2020"]["customProperties"]
    )

    churn_df = _assert_parquet_odcs_and_pii(
        res.expected_churn_parquet, expected_churn.DATASET_SPECS["expected_churn_county_year"]
    )
    assert pd.api.types.is_integer_dtype(churn_df["cvap_denominator"].dtype)
    # Fail closed on fractional float, boolean, or float >= 2**53; skip invalid FIPS rows cleanly.
    for bad_val in (140.5, True, float(1 << 53)):
        with pytest.raises(ValueError, match="Non-integer|exact integer"):
            expected_churn.build_expected_churn_ceilings(
                irs_df,
                cdc_df,
                cvap_denominator=pd.DataFrame(
                    {"county_fips_2022": ["35013"], "total_cvap_est": [bad_val]}
                ),
            )
    skipped_bad_fips = expected_churn.build_expected_churn_ceilings(
        irs_df,
        cdc_df,
        cvap_denominator=pd.DataFrame(
            {"county_fips_2022": ["BADFIPS", "35013"], "total_cvap_est": [140.5, 140_000]}
        ),
    )
    assert (
        int(
            skipped_bad_fips.loc[
                (skipped_bad_fips["county_fips_2022"] == "35013")
                & (skipped_bad_fips["Year"] == 2023),
                "cvap_denominator",
            ].iloc[0]
        )
        == 140_000
    )

    # IRS checks: statewide 35000 skipped; -1 foreign masked to NA; rates exact
    assert "35000" not in irs_df["county_fips_2022"].tolist()
    irs23 = irs_df.loc[irs_df["Year"] == 2023].iloc[0]
    assert irs23["outflow_returns"] == 4000
    assert irs23["nonmigrant_returns"] == 76000
    assert pd.isna(irs23["outflow_foreign_returns"])
    assert irs23["implied_out_migration_rate"] == pytest.approx(4000 / 80000)

    irs24 = irs_df.loc[irs_df["Year"] == 2024].iloc[0]
    assert irs24["implied_out_migration_rate"] == pytest.approx(5000 / 100000)

    # CDC WONDER checks: footer stripped, Total skipped, Suppressed/Unreliable/provisional flagged
    tx = cdc_df.loc[cdc_df["county_fips_2020"] == "48301"].iloc[0]
    assert pd.isna(tx["deaths_18plus"])
    assert bool(tx["is_suppressed"]) is True
    assert bool(tx["is_unreliable"]) is False

    hi = cdc_df.loc[cdc_df["county_fips_2020"] == "15005"].iloc[0]
    assert pd.isna(hi["deaths_18plus"])
    assert bool(hi["is_unreliable"]) is True

    nm25 = cdc_df.loc[(cdc_df["county_fips_2020"] == "35013") & (cdc_df["Year"] == 2025)].iloc[0]
    assert bool(nm25["is_provisional"]) is True
    assert bool(nm25["is_partial_year"]) is False

    nm26 = cdc_df.loc[(cdc_df["county_fips_2020"] == "35013") & (cdc_df["Year"] == 2026)].iloc[0]
    assert bool(nm26["is_provisional"]) is True
    assert bool(nm26["is_partial_year"]) is True

    # Expected churn checks with CVAP denominator:
    # 2023: out_rate = 0.05 * 140000 = 7000; deaths = 1800 -> churn = 8800; rate = 8800/140000
    ch23 = churn_df.loc[
        (churn_df["county_fips_2022"] == "35013") & (churn_df["Year"] == 2023)
    ].iloc[0]
    assert ch23["denominator_source"] == "cvap_scaled"
    assert ch23["migration_outflow_count"] == pytest.approx(7000.0)
    assert ch23["adult_deaths_count"] == pytest.approx(1800.0)
    assert ch23["expected_natural_churn_count"] == pytest.approx(8800.0)
    assert ch23["expected_natural_churn_rate"] == pytest.approx(8800.0 / 140000.0)
    assert bool(ch23["churn_components_complete"]) is True

    # 2025 (mortality only, no IRS 2425 yet): churn_components_complete=False
    ch25 = churn_df.loc[
        (churn_df["county_fips_2022"] == "35013") & (churn_df["Year"] == 2025)
    ].iloc[0]
    assert bool(ch25["churn_components_complete"]) is False
    assert pd.isna(ch25["expected_natural_churn_count"])

    # Fallback without CVAP denominator uses irs_exemptions_base
    churn_no_cvap = expected_churn.build_expected_churn_ceilings(irs_df, cdc_df)
    nc23 = churn_no_cvap.loc[
        (churn_no_cvap["county_fips_2022"] == "35013") & (churn_no_cvap["Year"] == 2023)
    ].iloc[0]
    assert nc23["denominator_source"] == "irs_exemptions_base"
    assert nc23["migration_outflow_count"] == pytest.approx(8000.0)
    assert nc23["expected_natural_churn_count"] == pytest.approx(9800.0)
    assert nc23["expected_natural_churn_rate"] == pytest.approx(9800.0 / 160000.0)

    # Offline mode reuses receipt-verified combined expected_churn when cycles match
    res_off = expected_churn.run_expected_churn(
        data_dir=tmp_path,
        cycles=("2223", "2324"),
        offline=True,
    )
    assert res_off.irs_rows == 2
    assert res_off.cdc_rows == 6
    assert res_off.expected_churn_rows == 6

    # Offline mode MUST fail closed if requested cycles diverge from cached receipt cycles
    with pytest.raises(ValueError, match="do not match requested cycles"):
        expected_churn.run_expected_churn(
            data_dir=tmp_path,
            cycles=("2122", "2223", "2324"),
            offline=True,
        )


def test_expected_churn_bridges_sd_46113_and_ct_bitemporal_without_owl_sameas() -> None:
    """CDC WONDER 46113->46102 bridges 1:1; CT 09001->09120/09190 never aliases 2020 into 2022."""
    irs_df = pd.DataFrame(
        [
            {
                "county_fips_2022": "46102",
                "Year": 2024,
                "irs_cycle": "2324",
                "outflow_returns": 100,
                "outflow_exemptions": 250,
                "nonmigrant_returns": 1900,
                "base_exemptions": 5000,
                "implied_out_migration_rate": 0.05,
            },
            {
                "county_fips_2022": "09120",
                "Year": 2024,
                "irs_cycle": "2324",
                "outflow_returns": 500,
                "outflow_exemptions": 1000,
                "nonmigrant_returns": 9500,
                "base_exemptions": 20000,
                "implied_out_migration_rate": 0.05,
            },
            {
                "county_fips_2022": "09190",
                "Year": 2024,
                "irs_cycle": "2324",
                "outflow_returns": 600,
                "outflow_exemptions": 1200,
                "nonmigrant_returns": 11400,
                "base_exemptions": 24000,
                "implied_out_migration_rate": 0.05,
            },
        ]
    )
    cdc_df = pd.DataFrame(
        [
            # Legacy Shannon County SD 46113 -> Oglala Lakota 46102
            {
                "county_fips_2020": "46113",
                "Year": 2024,
                "deaths_18plus": 150,
                "is_suppressed": False,
                "is_provisional": False,
                "is_partial_year": False,
            },
            # Legacy Fairfield County CT 09001 (must NOT pollute county_fips_2022!)
            {
                "county_fips_2020": "09001",
                "Year": 2024,
                "deaths_18plus": 1000,
                "is_suppressed": False,
                "is_provisional": False,
                "is_partial_year": False,
            },
        ]
    )

    # Without explicit ct_bridge_df: SD 46113->46102 resolves; CT PRs flagged unbridged; 09001 out
    unbridged = expected_churn.build_expected_churn_ceilings(irs_df, cdc_df)
    assert "09001" not in unbridged["county_fips_2022"].tolist()
    assert "46113" not in unbridged["county_fips_2022"].tolist()
    sd = unbridged.loc[unbridged["county_fips_2022"] == "46102"].iloc[0]
    assert float(sd["adult_deaths_count"]) == pytest.approx(150.0)
    assert bool(sd["churn_components_complete"]) is True
    assert sd["mortality_geo_bridge_method"] == "renamed_1to1"

    ct_120_u = unbridged.loc[unbridged["county_fips_2022"] == "09120"].iloc[0]
    assert pd.isna(ct_120_u["adult_deaths_count"])
    assert bool(ct_120_u["ct_bitemporal_unbridged"]) is True
    assert ct_120_u["mortality_geo_bridge_method"] == "ct_unbridged"

    # With explicit ct_bridge_df voter shares: CT Planning Regions receive allocated mortality!
    ct_bridge = pd.DataFrame(
        [
            {
                "county_fips_2020": "09001",
                "county_fips_2022": "09120",
                "voter_share_of_2020_county": 0.35,
            },
            {
                "county_fips_2020": "09001",
                "county_fips_2022": "09190",
                "voter_share_of_2020_county": 0.65,
            },
        ]
    )
    bridged = expected_churn.build_expected_churn_ceilings(irs_df, cdc_df, ct_bridge_df=ct_bridge)
    ct_120_b = bridged.loc[bridged["county_fips_2022"] == "09120"].iloc[0]
    assert float(ct_120_b["adult_deaths_count"]) == pytest.approx(350.0)
    assert bool(ct_120_b["churn_components_complete"]) is True
    assert bool(ct_120_b["ct_bitemporal_unbridged"]) is False
    assert ct_120_b["mortality_geo_bridge_method"] == "ct_bridge_allocated"
    ct_190_b = bridged.loc[bridged["county_fips_2022"] == "09190"].iloc[0]
    assert float(ct_190_b["adult_deaths_count"]) == pytest.approx(650.0)


@pytest.mark.real_data
def test_cdc_wonder_real_harvest_if_env_provided() -> None:
    """Optional real-data smoke test resolving CDC WONDER TSV strictly via EAVS_HARVEST_DIR."""
    harvest_root = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_root:
        pytest.skip("EAVS_HARVEST_DIR not set; skipping optional real CDC WONDER TSV check.")
    candidate = (
        Path(harvest_root)
        / "cdc_wonder"
        / "cdc_wonder_provisional_county_year_18plus_2018_2026.tsv"
    )
    if not candidate.is_file():
        pytest.skip(f"CDC WONDER TSV not found at {candidate}.")

    df = expected_churn.parse_cdc_wonder_tsv(candidate)
    assert len(df) > 25_000
    assert set(df["Year"].unique().tolist()) >= {2018, 2024, 2025, 2026}
    assert df["county_fips_2020"].str.match(r"^\d{5}$").all()
    assert bool(df.loc[df["Year"] == 2025, "is_provisional"].all())
    assert bool(df.loc[df["Year"] == 2026, "is_partial_year"].all())
    assert not df.duplicated(subset=["county_fips_2020", "Year"]).any()
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context="real_cdc_wonder")
