"""Offline unit tests for Wave 2 finance connectors (Mohr, CTCL, USAspending HAVA, CA SCO)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from urllib import parse

import httpx
import pandas as pd
import pytest

from companions.common import verify_parquet_receipt
from companions.finance import ca_sco, ctcl, hava_usaspending, mohr
from companions.odcs import (
    DatasetSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)


def _assert_parquet_receipt_and_odcs(
    pq_path: Path,
    odcs_path: Path,
    spec: DatasetSpec,
) -> dict[str, Any]:
    """Verify sibling SHA-256 receipt AND exact ODCS Arrow schema parity."""
    receipt = verify_parquet_receipt(pq_path)
    assert receipt["tier"] == "A"
    assert receipt["entity_grain"] == "voter_aggregate"
    assert odcs_path.is_file()
    saved_contract = json.loads(odcs_path.read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(pq_path, saved_contract)
    rebuilt_contract = build_odcs_contract_from_parquet(pq_path, spec)
    assert_odcs_arrow_parity(pq_path, rebuilt_contract)
    return receipt


# ---------------------------------------------------------------------------
# 0. Shared Connector Metadata & ODCS Spec Declarations
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("mod", "expected_name", "expected_specs"),
    [
        (mohr, "finance_mohr", {"mohr_general_finance", "mohr_mit_opcap_finance"}),
        (ctcl, "finance_ctcl", {"ctcl_grants_panel", "ctcl_grants_with_small_counties"}),
        (
            hava_usaspending,
            "finance_hava_usaspending",
            {"hava_usaspending_awards", "hava_usaspending_state_year"},
        ),
        (
            ca_sco,
            "finance_ca_sco",
            {"ca_sco_county_elections", "ca_sco_county_elections_annual"},
        ),
    ],
)
def test_finance_connector_declarations(
    mod: Any,
    expected_name: str,
    expected_specs: set[str],
) -> None:
    assert mod.CONNECTOR_NAME == expected_name
    assert mod.CONNECTOR_TIER == "A"
    assert mod.ENTITY_GRAIN == "voter_aggregate"
    assert isinstance(mod.DATASET_SPECS, dict)
    assert set(mod.DATASET_SPECS) == expected_specs
    for key, spec in mod.DATASET_SPECS.items():
        assert isinstance(spec, DatasetSpec)
        assert spec.table_name == key
        assert spec.tier == "A"
        assert spec.entity_grain == "voter_aggregate"


# ---------------------------------------------------------------------------
# 1. Mohr et al. (2024 Election Finance + MIT 2017 Grant Operating/Capital)
# ---------------------------------------------------------------------------


def _sample_mohr_2024_metadata() -> dict[str, Any]:
    return {
        "status": "OK",
        "data": {
            "latestVersion": {
                "versionNumber": 1,
                "versionMinorNumber": 0,
                "files": [
                    {
                        "label": "General Dataset.tab",
                        "dataFile": {"id": 10482649, "filesize": 6357263},
                    },
                    {
                        "label": "Rural-Urban Codes-2013.tab",
                        "dataFile": {"id": 10482648, "filesize": 772609},
                    },
                    {
                        # 282 MB Stata archive that MUST be skipped!
                        "label": "SPAE 2008-2012-2014-2016-2020.dta",
                        "dataFile": {"id": 10482645, "filesize": 281954736},
                    },
                ],
            }
        },
    }


def _sample_mohr_mit_metadata() -> dict[str, Any]:
    return {
        "status": "OK",
        "data": {
            "latestVersion": {
                "versionNumber": 1,
                "versionMinorNumber": 0,
                "files": [
                    {
                        "label": "dataset_mit2017grant_final.tab",
                        "dataFile": {"id": 3344764, "filesize": 3646978},
                    },
                    {
                        "label": "Codebook_MIT2017grant_FINAL.pdf",
                        "dataFile": {"id": 3344765, "filesize": 656572},
                    },
                ],
            }
        },
    }


def _sample_mohr_tabs() -> dict[int, str]:
    general = (
        "CountyFIPS\tCountyFIPS_str\tStateFIPS\tState\tState1\tJurisdiction\tJurisdiction_Type\t"
        "PlaceFIPS\tYear\tTotal_num\tTotal_num_real\tFY_End\tGAAP\tnewballotscast\tnewregvoters\t"
        "newcostperreg\tnewcostperbal\trealcostperreg\trealcostperbal\tsumrealcostperreg\t"
        "sumrealcostperbal\n"
        "37001.0\t37001\t37\tNC\t26\tAlamance\tCounty\t\t1994\t363285.0\t635285.2\t6.0\t1.0\t"
        "50000\t80000\t4.54\t7.26\t7.94\t12.70\t15.88\t25.40\n"
        # CT 10-digit town stored in scientific notation in CountyFIPS & 9-digit CountyFIPS_str
        "9.0010472E8\t900104720\t9\tCT\t7\tBethel\tcity\t4720\t1995\t42000.0\t70000.0\t6.0\t1.0\t"
        "\t\t\t\t\t\t\t\n"
        # Legacy standalone CT 5-digit county (no town FIPS -> 2020 only, 2022 must be null)
        "9003.0\t\t9\tCT\t7\tHartford\tCounty\t\t1996\t120000.0\t190000.0\t6.0\t1.0\t"
        "\t\t\t\t\t\t\t\n"
        # VA Bedford City historical rename 51515 -> 51019
        "51515.0\t51515\t51\tVA\t45\tBedford City\tCity\t\t2010\t25000.0\t30000.0\t6.0\t1.0\t"
        "\t\t\t\t\t\t\t\n"
        # IL Danville municipal board PLACE 1718563000 -> Vermilion County 17183 (not Wabash 17185)
        "1.718563E9\t1718563000\t17\tIL\t13\tDanville\tCity\t\t2008\t90000.0\t110000.0\t12.0\t1.0\t"
        "\t\t\t\t\t\t\t\n"
        # IL Aurora multi-county municipal board -> null county FIPS
        "1.703012E9\t1703012000\t17\tIL\t13\tAurora\tCity\t\t2010\t150000.0\t175000.0\t12.0\t1.0\t"
        "\t\t\t\t\t\t\t\n"
        # AK statewide -> null county FIPS
        "2000.0\t2000\t2\tAK\t2\t\tState\t\t2008\t3000000.0\t3600000.0\t6.0\t1.0\t"
        "\t\t\t\t\t\t\t\n"
    )
    rucc = (
        "CountyFIPS\tState\tCounty_Name\tPopulation_2010\tRUCC_2013\tDescription\n"
        "37001\tNC\tAlamance County\t151131\t3\tMetro - Fewer than 250,000\n"
        "9001\tCT\tFairfield County\t916829\t2\tMetro - 250,000 to 1 million\n"
        "35001\tNM\tBernalillo County\t662564\t2\tMetro - 250,000 to 1 million\n"
        "2000\tAK\tAnchorage Municipality\t291826\t2\tMetro\n"
        # Trailing all-blank row (present in upstream file)
        "\t\t\t\t\t\n"
    )
    mit = (
        "state\tcounty\tyear\tFYend\telect_tot_expnd\tgaap\tOperatingExpenditure\tCapitalOutlay\t"
        "salaries\toperating\telect_equip_and_cap_outlay\n"
        "NC\tAlamance\t2012\t6\t450000.0\t1\t410000\t40000\t\t\t\n"
        "NM\tBernalillo\xa0\t2014\t6\t1200000.0\t1\t\t\t150000\t1050000\t\n"
        "WI\tADAMS COUNTY\t2016\t12\t95000.0\t1\t90000\t5000\t\t\t\n"
        # Trailing blank row (314 exist upstream)
        "\t\t\t\t\t\t\t\t\t\t\n"
    )
    return {10482649: general, 10482648: rucc, 3344764: mit}


def test_mohr_build_skips_spae_normalizes_bitemporal_fips_and_verifies_odcs(
    tmp_path: Path,
) -> None:
    tabs = _sample_mohr_tabs()
    meta_2024 = _sample_mohr_2024_metadata()
    meta_mit = _sample_mohr_mit_metadata()
    requested_urls: list[str] = []
    sleeps: list[float] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if mohr.MOHR_2024_DOI in url:
            return httpx.Response(200, json=meta_2024, headers={"content-type": "application/json"})
        if mohr.MOHR_MIT2017_DOI in url:
            return httpx.Response(200, json=meta_mit, headers={"content-type": "application/json"})
        for fid, body in tabs.items():
            if url.endswith(f"/datafile/{fid}"):
                return httpx.Response(
                    200,
                    text=body,
                    headers={"content-type": "text/tab-separated-values"},
                )
        return httpx.Response(404)

    result = mohr.build_mohr(
        tmp_path,
        sleep_seconds=mohr.DEFAULT_SLEEP_SECONDS,
        sleep_fn=sleeps.append,
        transport=httpx.MockTransport(_handler),
    )

    # 2 metadata calls + 3 .tab calls = 5 HTTP requests -> 4 polite sleeps >= 1.5s
    assert len(requested_urls) == 5
    assert len(sleeps) == 4
    assert all(s >= 1.5 for s in sleeps)
    # 282 MB SPAE .dta (id 10482645) MUST never be requested!
    assert all("10482645" not in u for u in requested_urls)
    assert result.paths.external_dir == (
        tmp_path.resolve() / "external" / "companions" / "finance" / "mohr"
    )
    assert result.row_counts == {"mohr_general_finance": 7, "mohr_mit_opcap_finance": 3}

    gen_df = pd.read_parquet(result.general_parquet)
    by_jname = {
        (row.State_Abbr, "" if pd.isna(row.jurisdiction_name) else row.jurisdiction_name): row
        for row in gen_df.itertuples(index=False)
    }

    # NC Alamance: 37001 + RUCC 2013 joined
    nc_row = by_jname[("NC", "Alamance")]
    assert nc_row.county_fips_2020 == "37001"
    assert nc_row.county_fips_2022 == "37001"
    assert int(nc_row.rucc_2013) == 3
    assert int(nc_row.population_2010) == 151131
    assert nc_row.total_expenditure == pytest.approx(363285.0)

    # CT Bethel 10-digit town: legacy Fairfield 09001 + 2022 Western CT Planning Region 09190
    ct_town = by_jname[("CT", "Bethel")]
    assert ct_town.county_fips_2020 == "09001"
    assert ct_town.county_fips_2022 == "09190"
    assert ct_town.ct_town_fips == "0900104720"
    assert int(ct_town.rucc_2013) == 2  # Joined via legacy county_fips_2020 = 09001!

    # CT standalone legacy county 09003: 2020 populated, 2022 intentionally null
    ct_legacy = by_jname[("CT", "Hartford")]
    assert ct_legacy.county_fips_2020 == "09003"
    assert pd.isna(ct_legacy.county_fips_2022)

    # VA Bedford City 51515 -> 51019
    va_row = by_jname[("VA", "Bedford City")]
    assert va_row.county_fips_2020 == "51515"
    assert va_row.county_fips_2022 == "51019"

    # IL Danville PLACE 1718563000 -> Vermilion 17183; Aurora multi-county -> null
    il_dan = by_jname[("IL", "Danville")]
    assert il_dan.county_fips_2022 == "17183"
    assert pd.isna(by_jname[("IL", "Aurora")].county_fips_2022)
    assert pd.isna(by_jname[("AK", "")].county_fips_2022)

    # MIT 2017 op/cap table: blank row dropped, NBSP cleaned, FIPS backfilled via crosswalk + WI
    mit_df = pd.read_parquet(result.mit_opcap_parquet)
    assert len(mit_df) == 3
    mit_by_state = {row.State_Abbr: row for row in mit_df.itertuples(index=False)}
    assert mit_by_state["NC"].county_fips_2022 == "37001"
    assert mit_by_state["NC"].operating_total == pytest.approx(410000.0)
    assert mit_by_state["NC"].capital_total == pytest.approx(40000.0)
    assert mit_by_state["NM"].county == "Bernalillo"
    assert mit_by_state["NM"].county_fips_2022 == "35001"
    assert mit_by_state["NM"].operating_total == pytest.approx(1200000.0)
    assert pd.isna(mit_by_state["NM"].capital_total)
    assert mit_by_state["WI"].county_fips_2022 == "55001"

    _assert_parquet_receipt_and_odcs(
        result.general_parquet, result.general_odcs, mohr.DATASET_SPECS["mohr_general_finance"]
    )
    _assert_parquet_receipt_and_odcs(
        result.mit_opcap_parquet,
        result.mit_opcap_odcs,
        mohr.DATASET_SPECS["mohr_mit_opcap_finance"],
    )

    # Offline rebuild uses cached raw files with zero HTTP requests
    offline_res = mohr.build_mohr(tmp_path, offline=True)
    assert offline_res.row_counts == result.row_counts


def test_mohr_rejects_http_206_and_xhtml_throttle_pages(tmp_path: Path) -> None:
    meta_2024 = _sample_mohr_2024_metadata()
    meta_mit = _sample_mohr_mit_metadata()
    xhtml_body = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<html xmlns="http://www.w3.org/1999/xhtml"><body>Too Many Requests</body></html>'
    )

    # Case 1: HTTP 206 Partial Content on full Dataverse datafile download
    def _http_206_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if mohr.MOHR_2024_DOI in url:
            return httpx.Response(200, json=meta_2024, headers={"content-type": "application/json"})
        if mohr.MOHR_MIT2017_DOI in url:
            return httpx.Response(200, json=meta_mit, headers={"content-type": "application/json"})
        return httpx.Response(
            206,
            text="CountyFIPS\tState\tYear\n37001\tNC\t1994\n",
            headers={"content-type": "text/tab-separated-values"},
        )

    with pytest.raises(ValueError, match="Expected HTTP 200.*got HTTP 206"):
        mohr.download_mohr_tabs(
            tmp_path / "case_206",
            sleep_seconds=0.0,
            transport=httpx.MockTransport(_http_206_handler),
        )
    assert not (tmp_path / "case_206" / mohr.MOHR_GENERAL_TAB).exists()

    # Case 2: XHTML Content-Type throttle page on metadata endpoint
    def _xhtml_meta(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=xhtml_body,
            headers={"content-type": "application/xhtml+xml; charset=utf-8"},
        )

    with pytest.raises(ValueError, match="throttle/HTML"):
        mohr.download_mohr_tabs(
            tmp_path / "case_xhtml_meta",
            sleep_seconds=0.0,
            transport=httpx.MockTransport(_xhtml_meta),
        )

    # Case 3: Disguised HTML throttle body returned with text/plain Content-Type on datafile
    def _disguised_html_datafile(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if mohr.MOHR_2024_DOI in url:
            return httpx.Response(200, json=meta_2024, headers={"content-type": "application/json"})
        return httpx.Response(
            200,
            text="<!DOCTYPE html><html><body>Just a moment...</body></html>",
            headers={"content-type": "text/plain"},
        )

    with pytest.raises(ValueError, match="XHTML/HTML throttle"):
        mohr.download_mohr_tabs(
            tmp_path / "case_html_body",
            sleep_seconds=0.0,
            transport=httpx.MockTransport(_disguised_html_datafile),
        )
    assert not (tmp_path / "case_html_body" / mohr.MOHR_GENERAL_TAB).exists()


def test_mohr_mit_opcap_state_specific_sums_and_ny_null_guard(tmp_path: Path) -> None:
    """State-specific op/cap sums include companion lines; NY stays NULL; rev label preserved."""
    tab = tmp_path / "mit_states.tab"
    tab.write_text(
        "state\tcounty\tyear\tFYend\telect_tot_expnd\tgaap\t"
        "OperatingExpenditure\tCapitalOutlay\tpersonalservices\tdebtservice\t"
        "personalserv\topexpnd\tsupplesmaterials\tequiprental\tcapitaloutlay_A\t"
        "SalariesandWages\tEmployeeBenefits\tServicesandSupplies\tCapitalOutlay_B\t"
        "salaries\toperating\t"
        "election_serv_charges_revenue\telect_contr_expnd\telections_empl_bnfts\t"
        "elect_equip_and_cap_outlay\t"
        "electop\telectconst\telectfixed\n"
        # FL complete: personalservices + OperatingExpenditure
        "FL\tAlachua\t2012\t9\t1629634\t1\t614569\t48775\t966290\t\t"
        "\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n"
        # FL missing personalservices -> operating_total must be NULL (never drop it silently)
        "FL\tBaker\t2012\t9\t500000\t1\t100000\t10000\t\t\t"
        "\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n"
        # NE with supplies & rental included alongside personalserv + opexpnd
        "NE\tButler\t2008\t6\t47058\t1\t\t\t\t\t"
        "30240\t3658\t11332\t1400\t428\t\t\t\t\t\t\t\t\t\t\t\t\t\n"
        # NE missing personalserv -> operating_total must be NULL
        "NE\tClay\t2008\t6\t20000\t1\t\t\t\t\t"
        "\t17737\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\n"
        # NV complete
        "NV\tWashoe\t2008\t6\t1000\t1\t\t\t\t\t"
        "\t\t\t\t\t400\t100\t300\t200\t\t\t\t\t\t\t\t\t\n"
        # NV missing EmployeeBenefits -> operating_total must be NULL
        "NV\tChurchill\t2008\t6\t6121\t1\t\t\t\t\t"
        "\t\t\t\t\t33\t\t6088\t\t\t\t\t\t\t\t\t\t\n"
        # NC complete electop + (electconst + electfixed)
        "NC\tWake\t2012\t6\t2500\t1\t\t\t\t\t"
        "\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t2000\t300\t200\n"
        # NC missing electfixed -> capital_total must be NULL
        "NC\tDurham\t2012\t6\t2500\t1\t\t\t\t\t"
        "\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t2000\t300\t\n"
        # NY shifted subcolumns -> op/cap MUST be NULL, rev column preserved verbatim
        "NY\tBroome\t2012\t12\t1571278\t1\t\t\t\t\t"
        "\t\t\t\t\t\t\t\t\t\t100000\t885721\t199328\t902\t486229\t\t\t\n",
        encoding="utf-8",
    )
    df = mohr.parse_mohr_mit_opcap_tab(tab)
    by_c = {r.county: r for r in df.itertuples(index=False)}

    assert by_c["Alachua"].operating_total == pytest.approx(1_580_859.0)
    assert by_c["Alachua"].capital_total == pytest.approx(48_775.0)
    assert pd.isna(by_c["Baker"].operating_total)

    assert by_c["Butler"].operating_total == pytest.approx(30240 + 3658 + 11332 + 1400)
    assert by_c["Butler"].capital_total == pytest.approx(428.0)
    assert pd.isna(by_c["Clay"].operating_total)

    assert by_c["Washoe"].operating_total == pytest.approx(800.0)
    assert by_c["Washoe"].capital_total == pytest.approx(200.0)
    assert pd.isna(by_c["Churchill"].operating_total)

    assert by_c["Wake"].operating_total == pytest.approx(2000.0)
    assert by_c["Wake"].capital_total == pytest.approx(500.0)
    assert pd.isna(by_c["Durham"].capital_total)

    # NY op/cap stay NULL and election_serv_charges_revenue is preserved without subtraction.
    assert pd.isna(by_c["Broome"].operating_total)
    assert pd.isna(by_c["Broome"].capital_total)
    assert by_c["Broome"].elect_tot_expnd == pytest.approx(1_571_278.0)
    assert by_c["Broome"].election_serv_charges_revenue == pytest.approx(885_721.0)

    # Neither spec declares a fake non-null PK (upstream contains nulls/duplicates).
    assert mohr.DATASET_SPECS["mohr_general_finance"].primary_key == ()
    assert mohr.DATASET_SPECS["mohr_mit_opcap_finance"].primary_key == ()


# ---------------------------------------------------------------------------
# 2. CTCL 2020 Grants Panel (Harvard Dataverse)
# ---------------------------------------------------------------------------


def _sample_ctcl_metadata() -> dict[str, Any]:
    return {
        "status": "OK",
        "data": {
            "latestVersion": {
                "versionNumber": 1,
                "versionMinorNumber": 0,
                "files": [
                    {
                        "label": "ctcl.tab",
                        "directoryLabel": "ElecAdminFundingReplication/modified_data",
                        "dataFile": {"id": 10056870, "filesize": 7254639},
                    },
                    {
                        "label": "ctcl_w_small_counties.tab",
                        "directoryLabel": "ElecAdminFundingReplication/modified_data",
                        "dataFile": {"id": 10056871, "filesize": 6855164},
                    },
                ],
            }
        },
    }


def _sample_ctcl_tabs() -> dict[int, str]:
    main_tab = (
        "county\tstate\tfips\tpolicy_year\tvap\tturnout_pres\tamount\tamt_pc\tamt_pc_post\t"
        "treat\tstate_id\tcomms\tobs\tamt_tercile\tvap2020\tvap_tercile\tcovid_death_rate\t"
        "expend_pc\texpend_pc2016\n"
        "AUTAUGA\tAL\t1001.0\t2020.0\t42438.0\t65.2\t50000.0\t1.178\t1.178\t1.0\t1.0\t"
        "Facebook, No Twitter\t8.0\t2.0\t42438.0\t3.0\t0.43\t6.5\t5.9\n"
        # SD Shannon County legacy 46113 -> 46102 in 2022 vintage
        "SHANNON\tSD\t46113.0\t2020.0\t8500.0\t44.0\t0.0\t0.0\t0.0\t0.0\t31.0\t"
        "No Facebook, No Twitter\t8.0\t0.0\t8500.0\t1.0\t1.10\t\t\n"
    )
    small_tab = (
        "county\tstate\tfips\tpolicy_year\tvap\tturnout_pres\tamount\tamt_pc\tamt_pc_post\t"
        "treat\tstate_id\tcomms\n"
        "AUTAUGA\tAL\t1001.0\t2020.0\t42438.0\t65.2\t50000.0\t1.178\t1.178\t1.0\t1.0\t"
        "Facebook, No Twitter\n"
        "SHANNON\tSD\t46113.0\t2020.0\t8500.0\t44.0\t0.0\t0.0\t0.0\t0.0\t31.0\t"
        "No Facebook, No Twitter\n"
        # Legacy CT county 09001 -> 2020 retained, 2022 null
        "FAIRFIELD\tCT\t9001.0\t2020.0\t710000.0\t71.5\t1200000.0\t1.69\t1.69\t1.0\t7.0\t"
        "Facebook, Twitter\n"
    )
    return {10056870: main_tab, 10056871: small_tab}


def test_ctcl_build_pacing_bitemporal_fips_and_odcs_parity(tmp_path: Path) -> None:
    meta = _sample_ctcl_metadata()
    tabs = _sample_ctcl_tabs()
    sleeps: list[float] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "datasets/:persistentId" in url:
            return httpx.Response(200, json=meta, headers={"content-type": "application/json"})
        for fid, body in tabs.items():
            if url.endswith(f"/datafile/{fid}"):
                return httpx.Response(
                    200,
                    text=body,
                    headers={"content-type": "text/tab-separated-values"},
                )
        return httpx.Response(404)

    result = ctcl.build_ctcl(
        tmp_path,
        sleep_seconds=ctcl.DEFAULT_SLEEP_SECONDS,
        sleep_fn=sleeps.append,
        transport=httpx.MockTransport(_handler),
    )

    # 3 HTTP requests (metadata + 2 .tab files) -> 2 sleeps >= 1.5s
    assert len(sleeps) == 2
    assert all(s >= 1.5 for s in sleeps)
    assert result.paths.external_dir == (
        tmp_path.resolve() / "external" / "companions" / "finance" / "ctcl"
    )
    assert result.row_counts == {
        "ctcl_grants_panel": 2,
        "ctcl_grants_with_small_counties": 3,
    }

    main_df = pd.read_parquet(result.main_parquet)
    assert main_df["county_fips_2020"].tolist() == ["01001", "46113"]
    assert main_df["county_fips_2022"].tolist() == ["01001", "46102"]
    assert main_df["Year"].tolist() == [2020, 2020]
    assert main_df["State_Abbr"].tolist() == ["AL", "SD"]
    assert main_df["grant_amount_usd"].tolist() == [50000.0, 0.0]
    assert main_df["received_ctcl_grant"].tolist() == [True, False]
    assert "expend_pc2016" in main_df.columns

    small_df = pd.read_parquet(result.small_counties_parquet)
    assert "expend_pc2016" not in small_df.columns
    ct_row = small_df.loc[small_df["State_Abbr"] == "CT"].iloc[0]
    assert ct_row["county_fips_2020"] == "09001"
    assert pd.isna(ct_row["county_fips_2022"])
    assert bool(ct_row["received_ctcl_grant"]) is True

    _assert_parquet_receipt_and_odcs(
        result.main_parquet, result.main_odcs, ctcl.DATASET_SPECS["ctcl_grants_panel"]
    )
    _assert_parquet_receipt_and_odcs(
        result.small_counties_parquet,
        result.small_counties_odcs,
        ctcl.DATASET_SPECS["ctcl_grants_with_small_counties"],
    )

    # Offline rebuild succeeds with zero network requests
    offline_res = ctcl.build_ctcl(tmp_path, offline=True)
    assert offline_res.row_counts == result.row_counts


def test_ctcl_rejects_http_206_and_xhtml_throttle_pages(tmp_path: Path) -> None:
    meta = _sample_ctcl_metadata()

    def _http_206(request: httpx.Request) -> httpx.Response:
        if "datasets/:persistentId" in str(request.url):
            return httpx.Response(200, json=meta, headers={"content-type": "application/json"})
        return httpx.Response(206, text="county\tstate\tfips\tpolicy_year\n")

    with pytest.raises(ValueError, match="Expected HTTP 200.*got HTTP 206"):
        ctcl.download_ctcl_tabs(
            tmp_path / "case_206",
            sleep_seconds=0.0,
            transport=httpx.MockTransport(_http_206),
        )

    def _xhtml_throttle(request: httpx.Request) -> httpx.Response:
        if "datasets/:persistentId" in str(request.url):
            return httpx.Response(200, json=meta, headers={"content-type": "application/json"})
        return httpx.Response(
            200,
            text='<html xmlns="http://www.w3.org/1999/xhtml"><body>Rate limited</body></html>',
            headers={"content-type": "application/xhtml+xml"},
        )

    with pytest.raises(ValueError, match="throttle/HTML"):
        ctcl.download_ctcl_tabs(
            tmp_path / "case_xhtml",
            sleep_seconds=0.0,
            transport=httpx.MockTransport(_xhtml_throttle),
        )


def test_ctcl_rejects_duplicate_year_fips(tmp_path: Path) -> None:
    dup_tab = tmp_path / "dup.tab"
    dup_tab.write_text(
        "county\tstate\tfips\tpolicy_year\tamount\n"
        "AUTAUGA\tAL\t1001.0\t2020.0\t1000\n"
        "AUTAUGA\tAL\t1001.0\t2020.0\t2000\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="duplicate"):
        ctcl.parse_ctcl_tab(dup_tab)


# ---------------------------------------------------------------------------
# 3. USAspending HAVA & CARES Act Grants
# ---------------------------------------------------------------------------


def test_hava_usaspending_pagination_pop_state_fallback_and_odcs_parity(tmp_path: Path) -> None:
    seen_bodies: list[dict[str, Any]] = []

    page_1_results = [
        {
            "Award ID": "EAC-ELSEC18CA",
            "generated_internal_id": "ASST_NON_EAC-ELSEC18CA_525",
            "Recipient Name": "CALIFORNIA SECRETARY OF STATE",
            "Award Amount": 90104337.0,
            "Start Date": "2018-03-23",
            "End Date": "2099-03-23",
            "Awarding Agency": "Election Assistance Commission",
            # CRITICAL LIVE-PROBED BUG: Recipient State Code is NULL, POP State Code is populated!
            "Place of Performance State Code": "CA",
            "Place of Performance Country Code": "USA",
            "Recipient State Code": None,
            "Assistance Listing": None,
            "CFDA Number": "90.404",
            "Description": "HAVA Election Security Grant",
        },
        {
            "Award ID": "EAC-REQ07CA",
            "generated_internal_id": "ASST_NON_EAC-REQ07CA_525",
            "Recipient Name": "CALIFORNIA SECRETARY OF STATE",
            "Award Amount": 15000000.0,
            "Start Date": "2007-12-26",
            "End Date": "2012-09-30",
            "Awarding Agency": "Election Assistance Commission",
            "Place of Performance State Code": "CA",
            "Place of Performance Country Code": "USA",
            "Recipient State Code": None,
            "Assistance Listing": "90.401",
            "CFDA Number": None,
            "Description": "HAVA Requirements Payment",
        },
    ]
    page_2_results = [
        {
            # Fallback to Recipient State Code ONLY when Place of Performance State Code is null
            "Award ID": "EAC-ELSEC20TX",
            "generated_internal_id": "ASST_NON_EAC-ELSEC20TX_525",
            "Recipient Name": "TEXAS SECRETARY OF STATE",
            "Award Amount": 24546840.0,
            "Start Date": "2020-04-06",
            "End Date": "2022-03-31",
            "Awarding Agency": "Election Assistance Commission",
            "Place of Performance State Code": None,
            "Place of Performance Country Code": "USA",
            "Recipient State Code": "tx",
            "Assistance Listing": None,
            "CFDA Number": "90.404",
            "Description": "CARES Act COVID-19 Election Security Grant",
        },
        {
            # Live quirk: MN COVID grant with null Start Date preserved in awards, excluded in sy
            "Award ID": "EAC201908MNCOVID",
            "generated_internal_id": "ASST_NON_EAC201908MNCOVID_525",
            "Recipient Name": "MINNESOTA SECRETARY OF STATE",
            "Award Amount": 5789509.97,
            "Start Date": None,
            "End Date": None,
            "Awarding Agency": "Election Assistance Commission",
            "Place of Performance State Code": "MN",
            "Place of Performance Country Code": "USA",
            "Recipient State Code": None,
            "Assistance Listing": None,
            "CFDA Number": "90.404",
            "Description": "CARES Act HAVA Award",
        },
    ]

    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        body = json.loads(request.content.decode("utf-8"))
        seen_bodies.append(body)
        page = body["page"]
        if page == 1:
            return httpx.Response(
                200,
                json={"results": page_1_results, "page_metadata": {"page": 1, "hasNext": True}},
            )
        if page == 2:
            return httpx.Response(
                200,
                json={"results": page_2_results, "page_metadata": {"page": 2, "hasNext": False}},
            )
        return httpx.Response(500)

    result = hava_usaspending.build_hava_usaspending(
        tmp_path,
        page_size=2,
        transport=httpx.MockTransport(_handler),
    )

    assert len(seen_bodies) == 2
    for req_body in seen_bodies:
        assert req_body["filters"]["program_numbers"] == ["90.401", "90.404"]
        assert req_body["filters"]["award_type_codes"] == ["02", "03", "04", "05"]
        for required_field in (
            "Award ID",
            "Recipient Name",
            "Award Amount",
            "Start Date",
            "End Date",
            "Awarding Agency",
            "Place of Performance State Code",
            "Place of Performance Country Code",
            "Assistance Listing",
            "Description",
        ):
            assert required_field in req_body["fields"]

    assert result.row_counts == {
        "hava_usaspending_awards": 4,
        "hava_usaspending_state_year": 3,
    }

    awards_df = pd.read_parquet(result.awards_parquet)
    by_id = {row.award_id: row for row in awards_df.itertuples(index=False)}

    # Place of Performance State Code primary resolution
    assert by_id["EAC-ELSEC18CA"].State_Abbr == "CA"
    assert by_id["EAC-ELSEC18CA"].state_source == "place_of_performance"
    assert by_id["EAC-ELSEC18CA"].assistance_listing == "90.404"
    assert int(by_id["EAC-ELSEC18CA"].Year) == 2018
    assert int(by_id["EAC-ELSEC18CA"].federal_fiscal_year) == 2018

    # Dec 26 2007 -> Calendar Year 2007, Federal FY 2008
    assert int(by_id["EAC-REQ07CA"].Year) == 2007
    assert int(by_id["EAC-REQ07CA"].federal_fiscal_year) == 2008
    assert by_id["EAC-REQ07CA"].assistance_listing == "90.401"

    # Recipient State Code fallback when POP State Code is null
    assert by_id["EAC-ELSEC20TX"].State_Abbr == "TX"
    assert by_id["EAC-ELSEC20TX"].state_source == "recipient_fallback"
    assert bool(by_id["EAC-ELSEC20TX"].is_covid_cares_award) is True

    # Null Start Date preserved in awards with Year=NA
    assert by_id["EAC201908MNCOVID"].State_Abbr == "MN"
    assert pd.isna(by_id["EAC201908MNCOVID"].Year)
    assert bool(by_id["EAC201908MNCOVID"].is_covid_cares_award) is True

    sy_df = pd.read_parquet(result.state_year_parquet)
    assert len(sy_df) == 3
    tx_2020 = sy_df.loc[(sy_df["State_Abbr"] == "TX") & (sy_df["Year"] == 2020)].iloc[0]
    assert tx_2020["hava_90_404_amount"] == pytest.approx(24546840.0)
    assert int(tx_2020["covid_cares_award_count"]) == 1

    _assert_parquet_receipt_and_odcs(
        result.awards_parquet,
        result.awards_odcs,
        hava_usaspending.DATASET_SPECS["hava_usaspending_awards"],
    )
    sy_receipt = _assert_parquet_receipt_and_odcs(
        result.state_year_parquet,
        result.state_year_odcs,
        hava_usaspending.DATASET_SPECS["hava_usaspending_state_year"],
    )
    assert sy_receipt["extra_meta"]["excluded_null_year_awards"] == 1
    assert sy_receipt["extra_meta"]["pop_state_resolved_count"] == 3
    assert sy_receipt["extra_meta"]["recipient_state_fallback_count"] == 1

    # Search API date floor validation
    with pytest.raises(ValueError, match="2007-10-01"):
        hava_usaspending.build_usaspending_request_body(start_date="2005-01-01")

    # Offline rebuild succeeds cleanly
    offline_res = hava_usaspending.build_hava_usaspending(tmp_path, offline=True)
    assert offline_res.row_counts == result.row_counts


def test_hava_usaspending_rejects_http_206_and_html_waf(tmp_path: Path) -> None:
    def _http_206(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(206, json={"results": [], "page_metadata": {"hasNext": False}})

    with pytest.raises(ValueError, match="Expected HTTP 200.*got HTTP 206"):
        hava_usaspending.fetch_hava_awards(transport=httpx.MockTransport(_http_206))

    def _html_waf(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text="<!DOCTYPE html><html><body>Access Denied</body></html>",
            headers={"content-type": "text/html"},
        )

    with pytest.raises(ValueError, match="HTML/WAF"):
        hava_usaspending.fetch_hava_awards(transport=httpx.MockTransport(_html_waf))


def test_finance_connectors_fail_closed_offline_when_cache_missing(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        mohr.build_mohr(tmp_path / "m", offline=True)
    with pytest.raises(FileNotFoundError):
        ctcl.build_ctcl(tmp_path / "c", offline=True)
    with pytest.raises(FileNotFoundError):
        hava_usaspending.build_hava_usaspending(tmp_path / "h", offline=True)
    with pytest.raises(FileNotFoundError):
        ca_sco.build_ca_sco(tmp_path / "s", offline=True)


# ---------------------------------------------------------------------------
# 4. California State Controller (SCO) County Election Budgets
# ---------------------------------------------------------------------------


def test_ca_sco_58_county_fips_map_complete_and_strict() -> None:
    assert len(ca_sco.CA_COUNTY_NAME_TO_FIPS) == 58
    expected_fips = {f"06{i:03d}" for i in range(1, 116, 2)}
    assert set(ca_sco.CA_COUNTY_NAME_TO_FIPS.values()) == expected_fips
    assert ca_sco.map_ca_county_name_to_fips("Alameda") == "06001"
    assert ca_sco.map_ca_county_name_to_fips("Los Angeles County") == "06037"
    assert ca_sco.map_ca_county_name_to_fips("City and County of San Francisco") == "06075"
    assert ca_sco.map_ca_county_name_to_fips("Yuba") == "06115"
    with pytest.raises(ValueError, match="Unmatched California county"):
        ca_sco.map_ca_county_name_to_fips("Atlantis")


def test_ca_sco_mandatory_where_filter_pagination_and_odcs_parity(tmp_path: Path) -> None:
    seen_queries: list[dict[str, list[str]]] = []

    all_mock_rows = [
        {
            "entity_name": "Alameda",
            "fiscal_year": "2024",
            "type": "Expenditures",
            "form_table": "GEN_ELECTIONS",
            "category": "General Government",
            "subcategory_1": "Elections",
            "subcategory_2": "General",
            "line_description": "Elections_General",
            "values": "25000000",
            "zip_code": "94612",
            "estimated_population": "1650000",
            "area_in_sq_miles": "825",
            "index": "202410571400",
        },
        {
            "entity_name": "Alameda",
            "fiscal_year": "2024",
            "type": "Expenditures",
            "form_table": "CAPPROJ_ELECTIONS",
            "category": "General Government",
            "subcategory_1": "Elections",
            "subcategory_2": "Capital Projects",
            "line_description": "Elections_Capital Projects",
            "values": "5000000",
            "zip_code": "94612",
            "estimated_population": "1650000",
            "area_in_sq_miles": "825",
            "index": "202410571401",
        },
        {
            "entity_name": "San Diego",
            "fiscal_year": "2024",
            "type": "Expenditures",
            "form_table": "SR_ELECTIONS",
            "category": "General Government",
            "subcategory_1": "Elections",
            "subcategory_2": "Special Revenue",
            "line_description": "Elections_Special Revenue",
            "values": "18000000",
            "zip_code": "92123",
            "estimated_population": "3300000",
            "area_in_sq_miles": "4526",
            "index": "202410571402",
        },
    ]

    def _handler(request: httpx.Request) -> httpx.Response:
        qs = parse.parse_qs(request.url.query.decode("utf-8"))
        seen_queries.append(qs)
        # Mandatory P1 filter trap assertions!
        assert qs.get("$where") == [ca_sco.CA_SCO_ELECTIONS_WHERE]
        assert qs.get("$order") == [":id"]
        limit = int(qs["$limit"][0])
        offset = int(qs["$offset"][0])
        return httpx.Response(200, json=all_mock_rows[offset : offset + limit])

    result = ca_sco.build_ca_sco(
        tmp_path,
        page_size=2,
        transport=httpx.MockTransport(_handler),
    )

    # 3 rows with page_size=2 -> 2 paginated Socrata calls ($offset=0, $offset=2)
    assert len(seen_queries) == 2
    assert seen_queries[0]["$offset"] == ["0"]
    assert seen_queries[1]["$offset"] == ["2"]

    assert result.row_counts == {
        "ca_sco_county_elections": 3,
        "ca_sco_county_elections_annual": 2,
    }

    elec_df = pd.read_parquet(result.elections_parquet)
    assert set(elec_df["State_Abbr"].unique()) == {"CA"}
    assert elec_df["county_fips_2022"].tolist() == ["06001", "06001", "06073"]
    assert elec_df["county_fips_2020"].tolist() == ["06001", "06001", "06073"]

    ann_df = pd.read_parquet(result.annual_parquet)
    alameda = ann_df.loc[ann_df["county_fips_2022"] == "06001"].iloc[0]
    assert alameda["total_election_expenditure"] == pytest.approx(30_000_000.0)
    assert alameda["general_fund_expenditure"] == pytest.approx(25_000_000.0)
    assert alameda["capital_projects_expenditure"] == pytest.approx(5_000_000.0)
    assert alameda["special_revenue_expenditure"] == pytest.approx(0.0)
    assert alameda["expenditure_per_capita"] == pytest.approx(30_000_000.0 / 1_650_000.0)

    _assert_parquet_receipt_and_odcs(
        result.elections_parquet,
        result.elections_odcs,
        ca_sco.DATASET_SPECS["ca_sco_county_elections"],
    )
    _assert_parquet_receipt_and_odcs(
        result.annual_parquet,
        result.annual_odcs,
        ca_sco.DATASET_SPECS["ca_sco_county_elections_annual"],
    )

    # Guardrail: empty $where or leaked non-election form_table must fail closed
    with pytest.raises(ValueError, match="form_table"):
        ca_sco.fetch_ca_sco_elections(where="", transport=httpx.MockTransport(_handler))

    with pytest.raises(ValueError, match="unfiltered non-election"):
        ca_sco.parse_ca_sco_elections(
            [
                {
                    "entity_name": "Alameda",
                    "fiscal_year": "2024",
                    "form_table": "GEN_SHERIFF",
                    "values": "100",
                }
            ]
        )

    # Offline rebuild succeeds with zero HTTP calls
    offline_res = ca_sco.build_ca_sco(tmp_path, offline=True)
    assert offline_res.row_counts == result.row_counts


# ---------------------------------------------------------------------------
# 5. Optional Real-Harvest Smoke Check (strictly env-var gated, zero hardcoded paths)
# ---------------------------------------------------------------------------


@pytest.mark.real_data
def test_optional_local_finance_harvest_odcs_parity() -> None:
    """Verify ODCS Arrow parity on any pre-built finance Parquets under `EAVS_HARVEST_DIR`."""
    raw_dir = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not raw_dir:
        pytest.skip("EAVS_HARVEST_DIR is not set.")
    base = Path(raw_dir)
    if not base.is_dir():
        pytest.skip("EAVS_HARVEST_DIR does not exist.")

    spec_by_filename: dict[str, DatasetSpec] = {}
    for mod in (mohr, ctcl, hava_usaspending, ca_sco):
        for spec in mod.DATASET_SPECS.values():
            if spec.physical_name:
                spec_by_filename[spec.physical_name] = spec

    found = [p for p in sorted(base.rglob("*.parquet")) if p.name in spec_by_filename]
    if not found:
        pytest.skip("No built finance companion Parquet outputs found under EAVS_HARVEST_DIR.")

    for pq_path in found:
        spec = spec_by_filename[pq_path.name]
        verify_parquet_receipt(pq_path)
        assert_odcs_arrow_parity(pq_path, build_odcs_contract_from_parquet(pq_path, spec))


def test_irs990_government_grantee_filter_and_county_name_first_resolution() -> None:
    """Exclude 501(c)/watchdog NGOs and resolve county names before mailing/fiscal-agent ZIPs."""
    from companions.finance.irs_990_grants import (
        build_county_name_lookup,
        classify_irs990_government_grantee,
        resolve_irs990_county_fips,
    )

    assert classify_irs990_government_grantee("The Project on Government Oversight Inc", "N/A") is (
        False
    )
    assert classify_irs990_government_grantee("Government Accountability Project Inc", "No") is (
        False
    )
    assert classify_irs990_government_grantee("Citizens Oversight Inc", "501(c)(3)") is False
    assert classify_irs990_government_grantee("WEBB COUNTY", "Gov") is True
    assert classify_irs990_government_grantee("DALLAS COUNTY ELECTIONS", "N/A") is True

    dim22 = pd.DataFrame(
        [
            {"State_Abbr": "TX", "county_fips_2022": "48297", "county_name": "Live Oak County"},
            {"State_Abbr": "TX", "county_fips_2022": "48479", "county_name": "Webb County"},
            {"State_Abbr": "TX", "county_fips_2022": "48113", "county_name": "Dallas County"},
            {"State_Abbr": "MD", "county_fips_2022": "24005", "county_name": "Baltimore County"},
            {"State_Abbr": "MD", "county_fips_2022": "24510", "county_name": "Baltimore city"},
        ]
    )
    lk = build_county_name_lookup(dim22)
    # Webb County misassigned to Live Oak 48297 by ZIP must override to 48479
    assert resolve_irs990_county_fips(
        "WEBB COUNTY",
        "TX",
        "78022",
        county_lookup=lk,
        existing_county_fips="48297",
    ) == ("48479", "exact_county_gov_name")
    # NULL-ZIP Dallas County Elections recovers 48113
    assert resolve_irs990_county_fips(
        "DALLAS COUNTY ELECTIONS",
        "TX",
        None,
        county_lookup=lk,
    ) == ("48113", "exact_county_gov_name")
    # Independent Baltimore city excluded from lookup so Baltimore County stays unambiguous (24005)
    assert resolve_irs990_county_fips(
        "Baltimore County Government",
        "MD",
        "21204",
        county_lookup=lk,
    ) == ("24005", "exact_county_gov_name")


def test_harmonize_mohr_general_vcu_preserves_subcounty_towns_without_altering_county_filter() -> (
    None
):
    """Verify harmonize_mohr_general_vcu preserves NE/WI/IL sub-county rows cleanly."""
    from companions.finance import budget_harmonizer

    assert budget_harmonizer.export_vcu_mohr_general is budget_harmonizer.harmonize_mohr_general_vcu

    raw = pd.DataFrame(
        [
            # County row: kept by harmonize_mohr_general, excluded from VCU helper
            {
                "Year": 2016,
                "State_Abbr": "CA",
                "county_fips_2022": "06001",
                "county_fips_2020": "06001",
                "jurisdiction_fips_10": None,
                "jurisdiction_name": "Alameda County",
                "jurisdiction_type": "County",
                "total_expenditure": 12_000_000.0,
            },
            # Statewide row: excluded from both
            {
                "Year": 2016,
                "State_Abbr": "AK",
                "county_fips_2022": None,
                "county_fips_2020": None,
                "jurisdiction_fips_10": None,
                "jurisdiction_name": "Alaska",
                "jurisdiction_type": "State",
                "total_expenditure": 5_000_000.0,
            },
            # Independent VA city: kept by harmonize_mohr_general, excluded from VCU helper
            {
                "Year": 2016,
                "State_Abbr": "VA",
                "county_fips_2022": "51510",
                "county_fips_2020": "51510",
                "jurisdiction_fips_10": "5151000000",
                "jurisdiction_name": "Alexandria",
                "jurisdiction_type": "city",
                "total_expenditure": 900_000.0,
            },
            # NE town with <NA> jurisdiction_type (common in MA/ME/NH Mohr General Finance)
            {
                "Year": 2016,
                "State_Abbr": "MA",
                "county_fips_2022": "25025",
                "county_fips_2020": "25025",
                "jurisdiction_fips_10": "2502507000",
                "jurisdiction_name": "City of Boston",
                "jurisdiction_type": None,
                "total_expenditure": 2_500_000.0,
            },
            # CT town (Planning Region 09110 -> county_fips_2020 must be masked to NA)
            {
                "Year": 2016,
                "State_Abbr": "CT",
                "county_fips_2022": "09110",
                "county_fips_2020": "09003",
                "jurisdiction_fips_10": "0900337000",
                "ct_town_fips": "0900337000",
                "jurisdiction_name": "Hartford",
                "jurisdiction_type": "city",
                "total_expenditure": 850_000.0,
            },
            # VT City vs Town distinction preserved in normalized_muni_name
            {
                "Year": 2016,
                "State_Abbr": "VT",
                "county_fips_2022": "50011",
                "county_fips_2020": "50011",
                "jurisdiction_fips_10": "5001161675",
                "jurisdiction_name": "St. Albans City",
                "jurisdiction_type": "city",
                "total_expenditure": 15_000.0,
            },
            {
                "Year": 2016,
                "State_Abbr": "VT",
                "county_fips_2022": "50011",
                "county_fips_2020": "50011",
                "jurisdiction_fips_10": "5001161750",
                "jurisdiction_name": "St. Albans Town",
                "jurisdiction_type": "city",
                "total_expenditure": None,
            },
            # WI town & IL municipal board preserved
            {
                "Year": 2016,
                "State_Abbr": "WI",
                "county_fips_2022": "55079",
                "county_fips_2020": "55079",
                "jurisdiction_fips_10": "5507953000",
                "jurisdiction_name": "City of Milwaukee",
                "jurisdiction_type": "city",
                "total_expenditure": 1_800_000.0,
            },
            {
                "Year": 2016,
                "State_Abbr": "IL",
                "county_fips_2022": "17140",
                "county_fips_2020": "17031",
                "jurisdiction_fips_10": None,
                "jurisdiction_name": "Chicago",
                "jurisdiction_type": "City",
                "total_expenditure": 4_200_000.0,
            },
        ]
    )

    county_out = budget_harmonizer.harmonize_mohr_general(raw)
    assert set(county_out["county_fips_2022"]) == {"06001", "51510"}

    vcu_out = budget_harmonizer.harmonize_mohr_general_vcu(raw)
    assert len(vcu_out) == 6
    assert set(vcu_out["State_Abbr"]) == {"MA", "CT", "VT", "WI", "IL"}
    assert set(vcu_out["coa_scope_grade"]) == {"election_only"}

    ma_row = vcu_out[vcu_out["State_Abbr"] == "MA"].iloc[0]
    assert ma_row["normalized_muni_name"] == "BOSTON"
    assert ma_row["fips_10_digit"] == "2502507000"
    assert ma_row["total_expenditure"] == pytest.approx(2_500_000.0)

    ct_row = vcu_out[vcu_out["State_Abbr"] == "CT"].iloc[0]
    assert pd.isna(ct_row["county_fips_2020"])
    assert ct_row["fips_10_digit"] == "0900337000"

    vt_names = set(vcu_out[vcu_out["State_Abbr"] == "VT"]["normalized_muni_name"])
    assert vt_names == {"SAINT ALBANS CITY", "SAINT ALBANS TOWN"}


def test_alfin_unit_scope_ma_split_and_select_mart6_budget_rows_smoke() -> None:
    """Verify MA ALFIN unit-scope split and mart6 CT/WI fallback + MI rescue."""
    from companions.finance import budget_harmonizer

    alfin = pd.DataFrame(
        [
            {
                "Year": 2022,
                "State_Abbr": "MA",
                "county_fips_2022": "25001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 264_971_000.0,
                "total_general_expenditure_usd": 1_287_496_000.0,
                "county_gov_code_89_total_usd": 5_217_000.0,
                "county_gov_general_expenditure_usd": 21_875_000.0,
            },
            {
                "Year": 2022,
                "State_Abbr": "MA",
                "county_fips_2022": "25003",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": False,
                "code_89_total_usd": 96_171_000.0,
                "total_general_expenditure_usd": 576_775_000.0,
                "county_gov_code_89_total_usd": float("nan"),
                "county_gov_general_expenditure_usd": float("nan"),
            },
        ]
    )
    denom = budget_harmonizer.prepare_alfin_county_denominator(alfin)
    barn = denom[denom["county_fips_2022"] == "25001"].iloc[0]
    berk = denom[denom["county_fips_2022"] == "25003"].iloc[0]
    assert bool(barn["alfin_has_county_gov"]) is True
    assert barn["alfin_unit_scope"] == "county_gov_only"
    assert barn["alfin_total_direct_exp_usd"] == pytest.approx(21_875_000.0)
    assert bool(berk["alfin_has_county_gov"]) is False
    assert berk["alfin_unit_scope"] == "all_local_units_combined"
    assert berk["alfin_total_direct_exp_usd"] == pytest.approx(576_775_000.0)


def test_alfin_unsampled_county_gov_masks_flag_and_proxy_inadmissible() -> None:
    """Unsampled/null-dollar ALFIN rows mask alfin_has_county_gov to NA; proxies mark False."""
    from companions.finance import budget_harmonizer

    alfin = pd.DataFrame(
        [
            # 2017 census_5yr proves county 51059 has an active county government
            {
                "Year": 2017,
                "State_Abbr": "VA",
                "county_fips_2022": "51059",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 100_000_000.0,
                "total_general_expenditure_usd": 1_000_000_000.0,
                "county_gov_code_89_total_usd": 95_000_000.0,
                "county_gov_general_expenditure_usd": 900_000_000.0,
            },
            # 2016 annual_sample where 51059 county gov was unsampled -> has_county_gov=False
            {
                "Year": 2016,
                "State_Abbr": "VA",
                "county_fips_2022": "51059",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "annual_sample",
                "has_county_gov": False,
                "code_89_total_usd": 5_000_000.0,
                "total_general_expenditure_usd": 50_000_000.0,
                "county_gov_code_89_total_usd": float("nan"),
                "county_gov_general_expenditure_usd": float("nan"),
            },
            # 2022 census_5yr with has_county_gov=True but missing/zero dollar columns
            {
                "Year": 2022,
                "State_Abbr": "TX",
                "county_fips_2022": "48001",
                "coa_scope_grade": "general_admin_proxy",
                "alfin_survey_kind": "census_5yr",
                "has_county_gov": True,
                "code_89_total_usd": 0.0,
                "total_general_expenditure_usd": 0.0,
                "county_gov_code_89_total_usd": 0.0,
                "county_gov_general_expenditure_usd": 0.0,
            },
        ]
    )
    denom = budget_harmonizer.prepare_alfin_county_denominator(alfin).set_index(
        ["Year", "county_fips_2022"]
    )
    assert bool(denom.loc[(2017, "51059"), "alfin_has_county_gov"]) is True
    assert pd.isna(denom.loc[(2016, "51059"), "alfin_has_county_gov"])
    assert pd.isna(denom.loc[(2016, "51059"), "alfin_unit_scope"])
    assert pd.isna(denom.loc[(2016, "51059"), "alfin_total_direct_exp_usd"])
    assert pd.isna(denom.loc[(2022, "48001"), "alfin_has_county_gov"])
    assert pd.isna(denom.loc[(2022, "48001"), "alfin_unit_scope"])

    # general_admin_proxy fallback rows stay attached with is_admissible_county_budget=False
    harm = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "WI",
                "county_fips_2022": "55079",
                "source_system": "wi_dor_cmreb",
                "coa_scope_grade": "general_admin_proxy",
                "authority_coverage_tier": "county_gov_only",
                "spend_basis": "actual_expenditure",
                "election_spend_total_usd": 262_428_949.0,
                "is_preferred_source": False,
                "is_headline_comparable": False,
            },
            {
                "Year": 2024,
                "State_Abbr": "NY",
                "county_fips_2022": "36001",
                "source_system": "ny_osc_st3",
                "coa_scope_grade": "election_only",
                "authority_coverage_tier": "county_gov_full_authority",
                "spend_basis": "actual_expenditure",
                "election_spend_total_usd": 3_500_000.0,
                "is_preferred_source": True,
                "is_headline_comparable": True,
            },
        ]
    )
    sel = budget_harmonizer.select_mart6_budget_rows(harm).set_index("county_fips_2022")
    assert bool(sel.loc["55079", "is_admissible_county_budget"]) is False
    assert bool(sel.loc["55079", "is_headline_comparable"]) is False
    assert pd.isna(sel.loc["55079", "election_spend_operating_usd"])
    assert bool(sel.loc["36001", "is_admissible_county_budget"]) is True
