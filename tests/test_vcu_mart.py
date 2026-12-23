"""Unit and invariant tests for Mart 9 (`companions/vcu_mart.py` -> `mart_9_vcu_jurisdictions`)."""

from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
import pytest

from companions.odcs import (
    CONCEPT_REGISTRY,
    _infer_property_description,
    _infer_unit_scale,
    assert_odcs_arrow_parity,
)
from companions.vcu_mart import (
    CONNECTOR_NAME,
    DATASET_SPECS,
    MART_9_KEY,
    MART_9_QUALITY_RULES,
    MART_9_SCHEMA,
    build_mart_9_vcu_jurisdictions,
    build_parser,
    main,
)


def _write_core_vcu_fixture(
    data_dir: Path,
    rows: list[dict[str, Any]],
) -> tuple[Path, Path]:
    """Write minimal Core cleaned/eavs_geo_bridge.parquet + cleaned/timeseries.parquet."""
    cleaned = data_dir / "cleaned"
    cleaned.mkdir(parents=True, exist_ok=True)

    bridge_rows: list[dict[str, Any]] = []
    ts_rows: list[dict[str, Any]] = []
    for idx, r in enumerate(rows):
        row_id = r.get("eavs_row_id") or f"row_{idx:05d}"
        bridge_rows.append(
            {
                "eavs_row_id": row_id,
                "Year": r["Year"],
                "State_Abbr": r["State_Abbr"],
                "FIPSCode": r.get("FIPSCode", r["canonical_geo_id"]),
                "Jurisdiction_Name": r["Jurisdiction_Name"],
                "canonical_geo_id": r["canonical_geo_id"],
                "county_fips_2022": r.get("county_fips_2022"),
                "county_fips_2020": r.get("county_fips_2020"),
                "geo_resolution": r.get("geo_resolution", "municipality_single_county"),
            }
        )
        ts_rows.append(
            {
                "eavs_row_id": row_id,
                "Year": r["Year"],
                "State_Abbr": r["State_Abbr"],
                "FIPSCode": r.get("FIPSCode", r["canonical_geo_id"]),
                "Jurisdiction_Name": r["Jurisdiction_Name"],
                "regist_tot": r.get("regist_tot"),
                "regist_actv": r.get("regist_actv"),
                "turnout_tot": r.get("turnout_tot"),
                "turnout_ed": r.get("turnout_ed"),
                "turnout_ev": r.get("turnout_ev"),
                "turnout_mail": r.get("turnout_mail"),
                "mail_trans_tot": r.get("mail_trans_tot"),
                "mail_ret": r.get("mail_ret"),
                "mail_count": r.get("mail_count"),
                "mail_rej_tot": r.get("mail_rej_tot"),
                "remov_tot": r.get("remov_tot"),
                "remov_novote": r.get("remov_novote"),
                "pworker_tot": r.get("pworker_tot"),
                "precinct_tot": r.get("precinct_tot"),
                "prov_tot": r.get("prov_tot"),
                "prov_rej": r.get("prov_rej"),
            }
        )

    b_path = cleaned / "eavs_geo_bridge.parquet"
    t_path = cleaned / "timeseries.parquet"
    pd.DataFrame(bridge_rows).to_parquet(b_path, index=False)
    pd.DataFrame(ts_rows).to_parquet(t_path, index=False)
    return b_path, t_path


def _run_duckdb_rules(parquet_path: Path) -> dict[str, int]:
    """Execute all 8 MART_9_QUALITY_RULES via DuckDB CLI when installed."""
    duckdb_bin = shutil.which("duckdb")
    if not duckdb_bin:
        pytest.skip("duckdb CLI not available in PATH")
    pq_escaped = str(parquet_path).replace("'", "''")
    results: dict[str, int] = {}
    for rule in MART_9_QUALITY_RULES:
        query = rule["query"].replace("${object}", f"read_parquet('{pq_escaped}')")
        out = subprocess.check_output(
            [duckdb_bin, "-csv", "-noheader", "-c", query],
            text=True,
        ).strip()
        results[rule["id"]] = int(out)
    return results


def test_tier_a_offline_build_schema_odcs_and_processed_guard(tmp_path: Path) -> None:
    """Offline Tier-A build succeeds with 0 companions, exact 62-col schema, and ODCS parity."""
    assert CONNECTOR_NAME == "vcu_mart"
    assert MART_9_KEY in DATASET_SPECS
    assert len(MART_9_SCHEMA) == 62

    _write_core_vcu_fixture(
        tmp_path,
        [
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "canonical_geo_id": "0900302060",
                "Jurisdiction_Name": "AVON TOWN",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "regist_tot": 14000,
                "regist_actv": 13500,
                "turnout_tot": 11200,
                "turnout_ed": 7000,
                "turnout_ev": 3000,
                "turnout_mail": 1200,
                "mail_trans_tot": 1400,
                "mail_ret": 1250,
                "mail_count": 1200,
                "mail_rej_tot": 50,
                "remov_tot": 420,
                "remov_novote": 100,
                "pworker_tot": 80,
                "precinct_tot": 3,
                "prov_tot": 40,
                "prov_rej": 4,
            },
            # County-resolution row must be excluded from VCU spine
            {
                "Year": 2024,
                "State_Abbr": "OH",
                "canonical_geo_id": "39049",
                "FIPSCode": "3904900000",
                "Jurisdiction_Name": "FRANKLIN COUNTY",
                "county_fips_2022": "39049",
                "county_fips_2020": "39049",
                "geo_resolution": "county",
                "regist_tot": 900000,
            },
        ],
    )

    res = build_mart_9_vcu_jurisdictions(tmp_path, tier="A", verify_odcs=True)
    assert res["mart_key"] == MART_9_KEY
    assert res["tier"] == "A"
    assert res["row_count"] == 1
    assert res["col_count"] == 62
    assert res["skipped_empty"] is False
    assert (
        res["parquet_path"]
        == (
            tmp_path / "enriched" / "companions" / "marts" / "mart_9_vcu_jurisdictions.parquet"
        ).resolve()
    )
    assert res["receipt_path"].is_file()
    assert res["odcs_path"].is_file()
    assert res["source_datasets"] == []

    tbl = pq.read_table(res["parquet_path"])
    assert tbl.schema.equals(MART_9_SCHEMA)
    contract = json.loads(res["odcs_path"].read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(res["parquet_path"], contract)

    df = tbl.to_pandas()
    row = df.iloc[0]
    assert row["fips_10_digit"] == "0900302060"
    assert row["vcu_admin_grain"] == "town"
    assert row["is_multi_county_vcu"] is False or bool(row["is_multi_county_vcu"]) is False
    assert row["eavs_turnout_rate_registered"] == pytest.approx(11200 / 14000)
    assert row["eavs_mail_return_rate"] == pytest.approx(1250 / 1400)
    assert row["eavs_mail_rejection_rate"] == pytest.approx(50 / 1250)
    assert row["eavs_purge_rate_tot"] == pytest.approx(420 / 14000)
    assert row["eavs_provisional_rejection_rate"] == pytest.approx(4 / 40)
    assert row["eavs_voters_per_pollworker"] == pytest.approx(10000 / 80)
    assert pd.isna(row["ma_sec_registered_voters"])
    assert pd.isna(row["precinct_pres_source"])

    # Never allow writes into data/processed/
    with pytest.raises(ValueError, match="data/processed/"):
        build_mart_9_vcu_jurisdictions(tmp_path, out_dir=tmp_path / "processed", verify_odcs=False)


def test_2012_nh_duplicate_collapse_preserves_data_and_zero_dup_pks(tmp_path: Path) -> None:
    """2012|NH duplicate PK rows (one populated, one all-NULL) collapse cleanly to 1 row."""
    _write_core_vcu_fixture(
        tmp_path,
        [
            # Deliberately place all-NULL duplicate FIRST to prove sorting prefers non-null row
            {
                "eavs_row_id": "nh_null_row",
                "Year": 2012,
                "State_Abbr": "NH",
                "canonical_geo_id": "3300776580",
                "Jurisdiction_Name": "THOMPSON & MESERVE'S PURCHASE 00",
                "county_fips_2022": "33007",
                "county_fips_2020": "33007",
                "regist_tot": None,
                "turnout_tot": None,
            },
            {
                "eavs_row_id": "nh_data_row",
                "Year": 2012,
                "State_Abbr": "NH",
                "canonical_geo_id": "3300776580",
                "Jurisdiction_Name": "THOMPSON & MESERVE'S PURCHASE 00",
                "county_fips_2022": "33007",
                "county_fips_2020": "33007",
                "regist_tot": 1460,
                "turnout_tot": 1100,
            },
            {
                "eavs_row_id": "nh_low_data",
                "Year": 2012,
                "State_Abbr": "NH",
                "canonical_geo_id": "3300743620",
                "Jurisdiction_Name": "LOW & BURBANKS GRANT 00",
                "county_fips_2022": "33007",
                "county_fips_2020": "33007",
                "regist_tot": 1272,
                "turnout_tot": 900,
            },
            {
                "eavs_row_id": "nh_low_null",
                "Year": 2012,
                "State_Abbr": "NH",
                "canonical_geo_id": "3300743620",
                "Jurisdiction_Name": "LOW & BURBANKS GRANT 00",
                "county_fips_2022": "33007",
                "county_fips_2020": "33007",
                "regist_tot": None,
                "turnout_tot": None,
            },
        ],
    )

    res = build_mart_9_vcu_jurisdictions(tmp_path, tier="A", verify_odcs=True)
    df = pd.read_parquet(res["parquet_path"])
    assert len(df) == 2
    assert df.duplicated(["Year", "State_Abbr", "canonical_geo_id"]).sum() == 0
    by_cid = df.set_index("canonical_geo_id")
    assert by_cid.loc["3300776580", "eavs_regist_tot"] == 1460.0
    assert by_cid.loc["3300743620", "eavs_regist_tot"] == 1272.0


def test_safety_guards_vt_quarantine_small_n_das_ri2020_ct2024_and_ma_floor(
    tmp_path: Path,
) -> None:
    """Verify VT quarantine, small-N < 30, DAS < 100, RI 2020 split, CT 2024, and MA 4x floor."""
    rows: list[dict[str, Any]] = [
        # VT 2024 -> VT_S_TOWN_FIPS_SHIFT quarantined (all 15 counts + 6 rates NULL)
        {
            "Year": 2024,
            "State_Abbr": "VT",
            "canonical_geo_id": "5000362875",
            "Jurisdiction_Name": "SANDGATE",
            "county_fips_2022": "50003",
            "county_fips_2020": "50003",
            "regist_tot": 4630,
            "turnout_tot": 3803,
            "turnout_ed": 2000,
            "turnout_ev": 1000,
            "pworker_tot": 20,
            "remov_tot": 100,
        },
        # VT 2022 -> clean year (NOT quarantined)
        {
            "Year": 2022,
            "State_Abbr": "VT",
            "canonical_geo_id": "5000362875",
            "Jurisdiction_Name": "SANDGATE",
            "county_fips_2022": "50003",
            "county_fips_2020": "50003",
            "regist_tot": 352,
            "turnout_tot": 176,
        },
        # Small-N town (regist_tot = 25 < 30 AND < 100): rates suppressed, raw counts kept
        {
            "Year": 2024,
            "State_Abbr": "ME",
            "canonical_geo_id": "2300300001",
            "Jurisdiction_Name": "TINY TOWN",
            "county_fips_2022": "23003",
            "county_fips_2020": "23003",
            "regist_tot": 25,
            "turnout_tot": 20,
            "mail_trans_tot": 10,
            "mail_ret": 8,
            "mail_count": 7,
            "mail_rej_tot": 1,
            "remov_tot": 2,
            "prov_tot": 5,
            "prov_rej": 1,
        },
        # DAS small-area risk only (regist_tot = 80 >= 30 and < 100)
        {
            "Year": 2024,
            "State_Abbr": "ME",
            "canonical_geo_id": "2300300002",
            "Jurisdiction_Name": "SMALLISH TOWN",
            "county_fips_2022": "23003",
            "county_fips_2020": "23003",
            "regist_tot": 80,
            "turnout_tot": 60,
        },
        # RI 2020 with rej > 0: mail_trans == mail_count, mail_ret == mail_count + mail_rej_tot
        {
            "Year": 2020,
            "State_Abbr": "RI",
            "canonical_geo_id": "4400759000",
            "Jurisdiction_Name": "PROVIDENCE CITY",
            "county_fips_2022": "44007",
            "county_fips_2020": "44007",
            "regist_tot": 100000,
            "mail_trans_tot": 10000,
            "mail_count": 10000,
            "mail_rej_tot": 50,
            "mail_ret": 10050,
        },
        # RI 2020 with rej == 0: mail_trans == mail_count == mail_ret -> ret_rate STILL NULL!
        {
            "Year": 2020,
            "State_Abbr": "RI",
            "canonical_geo_id": "4400173760",
            "Jurisdiction_Name": "WARREN TOWN",
            "county_fips_2022": "44001",
            "county_fips_2020": "44001",
            "regist_tot": 8000,
            "mail_trans_tot": 4000,
            "mail_count": 4000,
            "mail_rej_tot": 0,
            "mail_ret": 4000,
        },
        # CT 2024 Windsor (0900387000) & Stratford (0900174190) purge errata
        {
            "Year": 2024,
            "State_Abbr": "CT",
            "canonical_geo_id": "0900387000",
            "Jurisdiction_Name": "WINDSOR TOWN",
            "county_fips_2022": "09110",
            "county_fips_2020": "09003",
            "regist_tot": 10509,
            "remov_tot": 4134,
        },
        {
            "Year": 2024,
            "State_Abbr": "CT",
            "canonical_geo_id": "0900174190",
            "Jurisdiction_Name": "STRATFORD TOWN",
            "county_fips_2022": "09120",
            "county_fips_2020": "09001",
            "regist_tot": 17986,
            "remov_tot": 5418,
        },
    ]

    # Add 10 MA 2024 towns with exact 4 * precinct_tot statutory floor
    for i in range(10):
        rows.append(
            {
                "Year": 2024,
                "State_Abbr": "MA",
                "canonical_geo_id": f"25019000{i:02d}",
                "Jurisdiction_Name": f"MA TOWN {i} TOWN",
                "county_fips_2022": "25019",
                "county_fips_2020": "25019",
                "regist_tot": 5000,
                "turnout_ed": 2000,
                "turnout_ev": 1000,
                "precinct_tot": i + 1,
                "pworker_tot": 4 * (i + 1),
            }
        )

    _write_core_vcu_fixture(tmp_path, rows)
    res = build_mart_9_vcu_jurisdictions(tmp_path, tier="A", verify_odcs=True)
    df = pd.read_parquet(res["parquet_path"])
    idx = df.set_index(["Year", "State_Abbr", "canonical_geo_id"])

    # VT 2024 quarantined
    vt24 = idx.loc[(2024, "VT", "5000362875")]
    assert bool(vt24["vt_shift_quarantine_flag"]) is True
    assert bool(vt24["has_upstream_errata_flag"]) is True
    assert pd.isna(vt24["eavs_regist_tot"])
    assert pd.isna(vt24["eavs_turnout_tot"])
    assert pd.isna(vt24["eavs_turnout_rate_registered"])
    assert pd.isna(vt24["eavs_voters_per_pollworker"])

    # VT 2022 clean
    vt22 = idx.loc[(2022, "VT", "5000362875")]
    assert bool(vt22["vt_shift_quarantine_flag"]) is False
    assert vt22["eavs_regist_tot"] == 352.0
    assert vt22["eavs_turnout_rate_registered"] == pytest.approx(0.5)

    # Small-N town (< 30)
    tiny = idx.loc[(2024, "ME", "2300300001")]
    assert bool(tiny["small_n_suppressed_flag"]) is True
    assert bool(tiny["das_small_area_risk_flag"]) is True
    assert tiny["eavs_regist_tot"] == 25.0  # Raw count preserved!
    assert pd.isna(tiny["eavs_turnout_rate_registered"])
    assert pd.isna(tiny["eavs_mail_return_rate"])
    assert pd.isna(tiny["eavs_mail_rejection_rate"])
    assert pd.isna(tiny["eavs_purge_rate_tot"])
    assert pd.isna(tiny["eavs_provisional_rejection_rate"])

    # DAS risk only (< 100, >= 30)
    smallish = idx.loc[(2024, "ME", "2300300002")]
    assert bool(smallish["small_n_suppressed_flag"]) is False
    assert bool(smallish["das_small_area_risk_flag"]) is True
    assert smallish["eavs_turnout_rate_registered"] == pytest.approx(0.75)

    # RI 2020 split
    prov = idx.loc[(2020, "RI", "4400759000")]
    assert pd.isna(prov["eavs_mail_return_rate"])
    assert prov["eavs_mail_rejection_rate"] == pytest.approx(50 / 10050)
    warren = idx.loc[(2020, "RI", "4400173760")]
    assert pd.isna(warren["eavs_mail_return_rate"])
    assert warren["eavs_mail_rejection_rate"] == pytest.approx(0.0)

    # CT 2024 Windsor & Stratford
    for cid in ("0900387000", "0900174190"):
        ct_r = idx.loc[(2024, "CT", cid)]
        assert bool(ct_r["has_upstream_errata_flag"]) is True
        assert pd.isna(ct_r["eavs_purge_rate_tot"])

    # MA 2024 4x floor
    ma_rows = df.loc[(df["State_Abbr"] == "MA") & (df["Year"] == 2024)]
    assert ma_rows["eavs_pworker_statutory_floor_flag"].all()
    assert ma_rows["has_upstream_errata_flag"].all()
    assert ma_rows["eavs_voters_per_pollworker"].isna().all()

    # All 8 DuckDB SQL rules pass with 0 violations
    rule_counts = _run_duckdb_rules(res["parquet_path"])
    assert len(rule_counts) == 8
    assert all(v == 0 for v in rule_counts.values()), rule_counts


def test_companion_joins_ma_me_wi_ri_vv_publici_finance_vra_and_pres2024(tmp_path: Path) -> None:
    """Exercise all 12 optional native VCU companion pillars & data_dir priority."""
    data_dir = tmp_path / "data"
    extra_root = tmp_path / "extra"
    ext_c = data_dir / "external" / "companions_local"
    ext_c.mkdir(parents=True, exist_ok=True)
    extra_root.mkdir(parents=True, exist_ok=True)

    _write_core_vcu_fixture(
        data_dir,
        [
            # MA Manchester-by-the-Sea (" T" suffix) & Boston
            {
                "eavs_row_id": "ma_manch_2024",
                "Year": 2024,
                "State_Abbr": "MA",
                "canonical_geo_id": "2500937995",
                "Jurisdiction_Name": "MANCHESTER-BY-THE-SEA T",
                "county_fips_2022": "25009",
                "county_fips_2020": "25009",
                "regist_tot": 4200,
            },
            {
                "eavs_row_id": "ma_boston_2020",
                "Year": 2020,
                "State_Abbr": "MA",
                "canonical_geo_id": "2502507000",
                "Jurisdiction_Name": "BOSTON CITY",
                "county_fips_2022": "25025",
                "county_fips_2020": "25025",
                "regist_tot": 450000,
            },
            # WI multi-county town + WI Kenosha
            {
                "eavs_row_id": "wi_dells_2020",
                "Year": 2020,
                "State_Abbr": "WI",
                "FIPSCode": "88150",
                "canonical_geo_id": "WI_88150",
                "Jurisdiction_Name": "CITY OF WISCONSIN DELLS - MULTIPLE COUNTIES",
                "county_fips_2022": None,
                "county_fips_2020": None,
                "geo_resolution": "multi_county",
                "regist_tot": 2100,
            },
            {
                "eavs_row_id": "wi_kenosha_2020",
                "Year": 2020,
                "State_Abbr": "WI",
                "FIPSCode": "39225",
                "canonical_geo_id": "WI_39225",
                "Jurisdiction_Name": "CITY OF KENOSHA - KENOSHA COUNTY",
                "county_fips_2022": "55059",
                "county_fips_2020": "55059",
                "regist_tot": 60000,
            },
            {
                "eavs_row_id": "wi_adams_2024",
                "Year": 2024,
                "State_Abbr": "WI",
                "FIPSCode": "00300",
                "canonical_geo_id": "WI_00300",
                "Jurisdiction_Name": "TOWN OF ST. LAWRENCE - WAUPACA COUNTY",
                "county_fips_2022": "55135",
                "county_fips_2020": "55135",
                "regist_tot": 550,
            },
            # CT Andover (PR 09110 vs legacy 09013)
            {
                "eavs_row_id": "ct_andover_2022",
                "Year": 2022,
                "State_Abbr": "CT",
                "canonical_geo_id": "0901301080",
                "Jurisdiction_Name": "ANDOVER TOWN",
                "county_fips_2022": "09110",
                "county_fips_2020": "09013",
                "regist_tot": 2400,
            },
            # ME Auburn 2024 (for ME absentee footer guard + NYT 2024 ME county backfill)
            {
                "eavs_row_id": "me_auburn_2024",
                "Year": 2024,
                "State_Abbr": "ME",
                "canonical_geo_id": "2300102060",
                "Jurisdiction_Name": "AUBURN",
                "county_fips_2022": "23001",
                "county_fips_2020": "23001",
                "regist_tot": 18000,
            },
            # RI Cranston 2024 (for RI RLA + MEDSL)
            {
                "eavs_row_id": "ri_cranston_2024",
                "Year": 2024,
                "State_Abbr": "RI",
                "canonical_geo_id": "4400719180",
                "Jurisdiction_Name": "CRANSTON CITY",
                "county_fips_2022": "44007",
                "county_fips_2020": "44007",
                "regist_tot": 56000,
            },
            # IL Chicago municipal board 2020 (for PublicI IL "CITY OF X" + Mohr)
            {
                "eavs_row_id": "il_chi_2020",
                "Year": 2020,
                "State_Abbr": "IL",
                "canonical_geo_id": "1714000000",
                "Jurisdiction_Name": "CHICAGO CITY",
                "county_fips_2022": "17031",
                "county_fips_2020": "17031",
                "geo_resolution": "municipal_board",
                "regist_tot": 1500000,
            },
        ],
    )

    # 1. MA SEC registration (also test data_dir priority over extra_root!)
    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "MA",
                "geo_level": "municipality",
                "jurisdiction_name": "MANCHESTER-BY-THE-SEA",
                "registered_voters": 4321,
            },
            {
                "Year": 2024,
                "State_Abbr": "MA",
                "geo_level": "county",
                "jurisdiction_name": "ESSEX",
                "registered_voters": 999999,
            },
        ]
    ).to_parquet(ext_c / "ma_sec_registration.parquet", index=False)
    # Stale copy in extra_root with different count -> must be ignored in favor of data_dir!
    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "MA",
                "geo_level": "municipality",
                "jurisdiction_name": "MANCHESTER-BY-THE-SEA",
                "registered_voters": 1111,
            }
        ]
    ).to_parquet(extra_root / "ma_sec_registration.parquet", index=False)

    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "MA",
                "town_name": "MANCHESTER-BY-THE-SEA",
                "ballots_cast": 3500,
                "mail_ballots_mailed": 1200,
                "mail_ballots_returned": 1100,
                "mail_ballots_accepted": 1090,
                "mail_ballots_rejected": 10,
            }
        ]
    ).to_parquet(ext_c / "ma_sec_turnout_mail.parquet", index=False)

    # 2. Verified Voting DRE 2024 (eavs_row_id + fips_10_digit fallback)
    pd.DataFrame(
        [
            {
                "eavs_row_id": "ma_manch_2024",
                "Year": 2024,
                "State_Abbr": "MA",
                "fips_10_digit": "2500937995",
                "verifier_has_paperless_dre": False,
                "dre_agreement_status": "agree_no_paperless_dre",
            },
            {
                "eavs_row_id": "different_id_uses_fips_fallback",
                "Year": 2024,
                "State_Abbr": "RI",
                "fips_10_digit": "4400719180",
                "verifier_has_paperless_dre": False,
                "dre_agreement_status": "agree_no_paperless_dre",
            },
        ]
    ).to_parquet(ext_c / "verified_voting_dre_audit_2024_jurisdiction.parquet", index=False)

    # 3. PublicI polling (WI multi-county parts sum onto single WI_88150 + IL CITY OF CHICAGO)
    pd.DataFrame(
        [
            {
                "Year": 2020,
                "State_Abbr": "WI",
                "jurisdiction_name": "ADAMS | CITY OF WISCONSIN DELLS",
                "distinct_site_count": 1,
                "distinct_precinct_count": 2,
            },
            {
                "Year": 2020,
                "State_Abbr": "WI",
                "jurisdiction_name": "COLUMBIA | CITY OF WISCONSIN DELLS",
                "distinct_site_count": 2,
                "distinct_precinct_count": 3,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "jurisdiction_name": "CITY OF CHICAGO",
                "distinct_site_count": 500,
                "distinct_precinct_count": 2069,
            },
        ]
    ).to_parquet(ext_c / "publici_polling_jurisdiction_panel.parquet", index=False)

    # 4. Mohr general finance (CT town + IL board)
    pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "CT",
                "jurisdiction_name": "ANDOVER",
                "jurisdiction_type": "Town",
                "jurisdiction_fips_10": "0911001080",
                "ct_town_fips": "0911001080",
                "county_fips_2022": "09110",
                "total_expenditure": 45000.0,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "jurisdiction_name": "Chicago",
                "jurisdiction_type": "City",
                "jurisdiction_fips_10": None,
                "ct_town_fips": None,
                "county_fips_2022": "17031",
                "total_expenditure": 14871145.0,
            },
        ]
    ).to_parquet(ext_c / "mohr_general_finance.parquet", index=False)

    # 5. State comptroller (CT PR/legacy last-5 bridge + WI SAINT->ST. & exclude county)
    pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "CT",
                "source_portal": "ct_opm_ucoa",
                "ct_town_fips": "0911001080",
                "jurisdiction_name": "ANDOVER",
                "jurisdiction_type": "town",
                "reported_amount_usd": 1027347.0,
                "coa_scope_grade": "general_admin_proxy",
            },
            {
                "Year": 2024,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55135",
                "jurisdiction_name": "SAINT LAWRENCE",
                "jurisdiction_type": "town",
                "reported_amount_usd": 99000.0,
                "coa_scope_grade": "general_admin_proxy",
            },
            {
                "Year": 2024,
                "State_Abbr": "WI",
                "source_portal": "wi_dor_cmreb",
                "county_fips_2022": "55135",
                "jurisdiction_name": "WAUPACA",
                "jurisdiction_type": "county",
                "reported_amount_usd": 5000000.0,
                "coa_scope_grade": "general_admin_proxy",
            },
        ]
    ).to_parquet(ext_c / "state_comptroller_elections.parquet", index=False)

    # 6. IRS 990 grants (Boston $691k, Kenosha $863k, exclude Sec of State + NGO)
    pd.DataFrame(
        [
            {
                "tax_year": 2020,
                "recipient_state": "MA",
                "recipient_name": "CITY OF BOSTON",
                "recipient_irc_section": "LOCAL GOVERNMENT",
                "total_grant_usd": 691110.0,
            },
            {
                "tax_year": 2020,
                "recipient_state": "WI",
                "recipient_name": "CITY OF KENOSHA",
                "recipient_irc_section": "LOCAL GOVERNMENT",
                "total_grant_usd": 862779.0,
            },
            {
                "tax_year": 2020,
                "recipient_state": "MA",
                "recipient_name": "SECRETARY OF THE STATE",
                "recipient_irc_section": "STATE GOVERNMENT",
                "total_grant_usd": 5000000.0,
            },
            {
                "tax_year": 2020,
                "recipient_state": "MA",
                "recipient_name": "BOSTON CIVIC NONPROFIT",
                "recipient_irc_section": "501(C)(3)",
                "total_grant_usd": 250000.0,
            },
        ]
    ).to_parquet(ext_c / "irs_990_election_grants_2021_2025.parquet", index=False)

    # 7. WI list maintenance (2023 -> 2024 exact uppercase name match)
    pd.DataFrame(
        [
            {
                "report_year": 2023,
                "State_Abbr": "WI",
                "wi_mcd_key": "WRONG_KEY_IGNORED",
                "municipality_name": "town of st. lawrence - waupaca county",
                "total_deactivated": 42,
                "no_response": 38,
            }
        ]
    ).to_parquet(ext_c / "wi_list_maintenance_muni.parquet", index=False)

    # 8. RI RLA sampled batches
    pd.DataFrame(
        [
            {"election_year": 2024, "municipality_name": "CRANSTON", "ballots_in_batch": 500},
            {"election_year": 2024, "municipality_name": "CRANSTON", "ballots_in_batch": 428},
        ]
    ).to_parquet(ext_c / "ri_rla_sampled_batches.parquet", index=False)

    # 9. ME absentee summary WITH footer rows that must be stripped
    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "ME",
                "municipality": "AUBURN",
                "county_code": "1",
                "county_fips_2022": None,
                "ballot_status": "ACT",
                "ballot_count": 3000,
            },
            {
                "Year": 2024,
                "State_Abbr": "ME",
                "municipality": "AUBURN",
                "county_code": "1",
                "county_fips_2022": None,
                "ballot_status": "ACU",
                "ballot_count": 50,
            },
            {
                "Year": 2024,
                "State_Abbr": "ME",
                "municipality": "AUBURN",
                "county_code": "1",
                "county_fips_2022": None,
                "ballot_status": "REJ",
                "ballot_count": 12,
            },
            {
                "Year": 2024,
                "State_Abbr": "ME",
                "municipality": "Total Issued: 325586",
                "county_code": "",
                "county_fips_2022": None,
                "ballot_status": "ACT",
                "ballot_count": 325586,
            },
        ]
    ).to_parquet(ext_c / "me_absentee_summary.parquet", index=False)

    # 10. VRA Sec 203 (2021 determination covering Cranston RI MCD 19180)
    pd.DataFrame(
        [
            {
                "SUMLVL": "060",
                "LEVEL": "MCD",
                "S203_GEOID": "4400019180",
                "ST": "44",
                "CNTY": "000",
                "MCD": "19180",
                "NAMELSAD": "Cranston city",
                "LANGUAGE": "Hispanic",
                "VACIT": 5000,
                "VACLEP": 800,
                "LEPPCT": 16.0,
                "FLAG_COV": "1",
                "determination_year": 2021,
            }
        ]
    ).to_parquet(ext_c / "vra_sec203.parquet", index=False)

    # 11. MEDSL 2024 (covers MA Manchester-by-the-Sea + RI Cranston, NOT ME Auburn)
    pd.DataFrame(
        [
            {
                "State_Abbr": "MA",
                "jurisdiction_fips": "25009",
                "precinct": "MANCHESTER-BY-THE-SEA_ward0_precinct1",
                "office": "US PRESIDENT",
                "stage": "GEN",
                "special": False,
                "party_simplified": "DEMOCRAT",
                "votes": 2200,
                "is_mode_total_duplicate": False,
                "is_residual_or_non_candidate": False,
            },
            {
                "State_Abbr": "MA",
                "jurisdiction_fips": "25009",
                "precinct": "MANCHESTER-BY-THE-SEA_ward0_precinct1",
                "office": "US PRESIDENT",
                "stage": "GEN",
                "special": False,
                "party_simplified": "REPUBLICAN",
                "votes": 1100,
                "is_mode_total_duplicate": False,
                "is_residual_or_non_candidate": False,
            },
            {
                "State_Abbr": "RI",
                "jurisdiction_fips": "4400719180",
                "precinct": "CRANSTON 01",
                "office": "US PRESIDENT",
                "stage": "GEN",
                "special": False,
                "party_simplified": "DEMOCRAT",
                "votes": 20000,
                "is_mode_total_duplicate": False,
                "is_residual_or_non_candidate": False,
            },
        ]
    ).to_parquet(ext_c / "medsl_2024_official_precinct.parquet", index=False)

    # 12. NYT 2024 fallback (ME Auburn county_fips=None; RI Cranston ignored since MEDSL present)
    nyt_path = ext_c / "nyt_2024_pres_precincts.parquet"
    pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "ME",
                "county_fips_2022": None,
                "GEOID": "2300102060",
                "votes_dem": 6500,
                "votes_rep": 5500,
                "votes_total": 12200,
            },
            {
                "Year": 2024,
                "State_Abbr": "RI",
                "county_fips_2022": "44007",
                "GEOID": "44007-007-Cranston",
                "votes_dem": 19999,
                "votes_rep": 15000,
                "votes_total": 35000,
            },
        ]
    ).to_parquet(nyt_path, index=False)

    res = build_mart_9_vcu_jurisdictions(
        data_dir, extra_roots=[extra_root], tier="C", verify_odcs=True
    )
    assert res["tier"] == "C"
    assert res["row_count"] == 9
    df = pd.read_parquet(res["parquet_path"])
    idx = df.set_index(["Year", "State_Abbr", "canonical_geo_id"])

    # MA Manchester-by-the-Sea (data_dir priority -> 4321, NOT 1111)
    ma = idx.loc[(2024, "MA", "2500937995")]
    assert ma["ma_sec_registered_voters"] == 4321
    assert ma["ma_sec_ballots_cast"] == 3500
    assert ma["ma_sec_mail_ballots_accepted"] == 1090
    assert ma["ma_sec_mail_ballots_rejected"] == 10
    assert bool(ma["vv_has_paperless_dre"]) is False
    assert ma["vv_dre_agreement_status"] == "agree_no_paperless_dre"
    assert ma["precinct_pres_source"] == "medsl_2024_official"
    assert ma["precinct_pres_votes_total"] == pytest.approx(3300.0)
    assert ma["precinct_pres_votes_dem"] == pytest.approx(2200.0)
    assert ma["precinct_pres_votes_rep"] == pytest.approx(1100.0)

    # Boston & Kenosha IRS 990
    assert idx.loc[(2020, "MA", "2502507000"), "irs990_vcu_grants_usd"] == pytest.approx(691110.0)
    assert idx.loc[(2020, "WI", "WI_39225"), "irs990_vcu_grants_usd"] == pytest.approx(862779.0)

    # WI multi-county Wisconsin Dells PublicI sum (1+2=3 sites, 2+3=5 precincts) & NULL fips_10
    dells = idx.loc[(2020, "WI", "WI_88150")]
    assert bool(dells["is_multi_county_vcu"]) is True
    assert pd.isna(dells["fips_10_digit"])
    assert pd.isna(dells["county_fips_2022"])
    assert dells["publici_distinct_site_count"] == 3
    assert dells["publici_distinct_precinct_count"] == 5

    # IL Chicago PublicI + Mohr
    chi = idx.loc[(2020, "IL", "1714000000")]
    assert chi["publici_distinct_site_count"] == 500
    assert chi["mohr_vcu_total_expenditure_usd"] == pytest.approx(14871145.0)

    # CT Andover Mohr + Comptroller (PR 09110 vs legacy 09013 bridged on last-5 MCD)
    andover = idx.loc[(2022, "CT", "0901301080")]
    assert andover["mohr_vcu_total_expenditure_usd"] == pytest.approx(45000.0)
    assert andover["comptroller_vcu_spend_total_usd"] == pytest.approx(1027347.0)
    assert andover["comptroller_vcu_coa_scope_grade"] == "general_admin_proxy"

    # WI St. Lawrence Comptroller (SAINT->ST.) + WI list maintenance (2023->2024)
    st_law = idx.loc[(2024, "WI", "WI_00300")]
    assert st_law["comptroller_vcu_spend_total_usd"] == pytest.approx(99000.0)
    assert st_law["wi_list_maint_total_deactivated"] == 42
    assert st_law["wi_list_maint_no_response"] == 38

    # RI Cranston RLA + Verified Voting FIPS fallback + VRA Sec 203 MCD + MEDSL precedence over NYT
    cranston = idx.loc[(2024, "RI", "4400719180")]
    assert cranston["ri_rla_batches_audited"] == 2
    assert cranston["ri_rla_ballots_audited"] == 928
    assert bool(cranston["vv_has_paperless_dre"]) is False
    assert bool(cranston["vra_sec203_mcd_covered"]) is True
    assert cranston["vra_sec203_mcd_language_count"] == 1
    assert cranston["precinct_pres_source"] == "medsl_2024_official"
    assert cranston["precinct_pres_votes_total"] == pytest.approx(20000.0)

    # ME Auburn absentee (footer stripped!) + NYT 2024 fallback (input file not mutated!)
    auburn = idx.loc[(2024, "ME", "2300102060")]
    assert auburn["me_absentee_ballots_accepted"] == 3050
    assert auburn["me_absentee_ballots_rejected"] == 12
    assert auburn["precinct_pres_source"] == "nyt_2024_pres"
    assert auburn["precinct_pres_votes_total"] == pytest.approx(12200.0)
    assert pd.read_parquet(nyt_path).loc[0, "county_fips_2022"] is None

    # All 8 DuckDB SQL rules pass with 0 violations
    rule_counts = _run_duckdb_rules(res["parquet_path"])
    assert all(v == 0 for v in rule_counts.values()), rule_counts


def test_odcs_descriptions_lint_and_cli_entrypoint(tmp_path: Path) -> None:
    """ODCS descriptions cite no nonexistent backticked columns and CLI runs cleanly."""
    spec = DATASET_SPECS[MART_9_KEY]
    col_set = set(MART_9_SCHEMA.names)
    backtick_re = re.compile(r"`([A-Za-z_][A-Za-z0-9_]*)`")
    for field in MART_9_SCHEMA:
        c_key = spec.concept_tags.get(field.name)
        cdef = CONCEPT_REGISTRY.get(c_key) if c_key else None
        prop = {"logicalType": "number"}
        unit = _infer_unit_scale(field.name, prop, cdef, table_name=spec.table_name)
        desc = _infer_property_description(field.name, prop, spec, cdef, unit)
        assert desc.strip()
        for token in backtick_re.findall(desc):
            assert token in col_set, f"mart_9.{field.name} cites unknown `{token}`: {desc}"

    # Verify CLI parser and main()
    _write_core_vcu_fixture(
        tmp_path,
        [
            {
                "Year": 2024,
                "State_Abbr": "RI",
                "canonical_geo_id": "4400105140",
                "Jurisdiction_Name": "BARRINGTON TOWN",
                "county_fips_2022": "44001",
                "county_fips_2020": "44001",
                "regist_tot": 12000,
                "turnout_tot": 9600,
            }
        ],
    )
    out_dir = tmp_path / "cli_out"
    parser = build_parser()
    parsed = parser.parse_args(
        ["--data-dir", str(tmp_path), "--tier", "A", "--out-dir", str(out_dir)]
    )
    assert parsed.tier == "A"
    main(["--data-dir", str(tmp_path), "--tier", "A", "--out-dir", str(out_dir)])
    assert (out_dir / "mart_9_vcu_jurisdictions.parquet").is_file()
    assert (out_dir / "mart_9_vcu_jurisdictions.odcs.json").is_file()


def test_duckdb_quality_rules_catch_targeted_mutations(tmp_path: Path) -> None:
    """Confirm every one of the 8 DuckDB SQL rules rejects a targeted invariant violation."""
    _write_core_vcu_fixture(
        tmp_path,
        [
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "canonical_geo_id": "0900302060",
                "Jurisdiction_Name": "AVON TOWN",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "regist_tot": 1000,
                "turnout_tot": 800,
                "turnout_ed": 500,
                "turnout_ev": 200,
                "pworker_tot": 20,
            }
        ],
    )
    res = build_mart_9_vcu_jurisdictions(tmp_path, tier="A", verify_odcs=False)
    base_df = pd.read_parquet(res["parquet_path"])

    mutations: dict[str, dict[str, Any]] = {
        "mart9-year-even": {"Year": 2023},
        "mart9-multi-county-flag-consistency": {
            "geo_resolution": "multi_county",
            "is_multi_county_vcu": False,
        },
        "mart9-vt-shift-quarantined": {
            "State_Abbr": "VT",
            "Year": 2024,
            "vt_shift_quarantine_flag": True,
            "eavs_regist_tot": 1000.0,
        },
        "mart9-small-n-rates-suppressed": {
            "eavs_regist_tot": 20.0,
            "eavs_turnout_rate_registered": 0.5,
            "small_n_suppressed_flag": False,
        },
        "mart9-pworker-floor-masked": {
            "eavs_pworker_statutory_floor_flag": True,
            "eavs_voters_per_pollworker": 50.0,
        },
        "mart9-voters-per-pollworker-positive": {
            "eavs_voters_per_pollworker": -5.0,
        },
        "mart9-precinct-pres-source-consistency": {
            "precinct_pres_source": "invalid_source",
        },
        "mart9-vra-sec203-mcd-consistency": {
            "vra_sec203_mcd_covered": True,
            "vra_sec203_mcd_language_count": 0,
        },
    }

    for rule_id, patch in mutations.items():
        bad = base_df.copy()
        for col, val in patch.items():
            bad[col] = val
        bad_path = tmp_path / f"bad_{rule_id}.parquet"
        bad.to_parquet(bad_path, index=False)
        counts = _run_duckdb_rules(bad_path)
        assert counts[rule_id] == 1, f"Expected {rule_id} to catch mutation, got {counts}"
