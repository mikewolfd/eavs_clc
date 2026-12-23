"""Offline MockTransport unit tests & ODCS Arrow parity checks for Wave 3 mail connectors.

Covers:
- California (`mail_ca.py`): VoteCal §15377, historical VBM, NVRA #1/#3-a, 15-Day RoR/pre-reg,
  2026G SOV, ENR JSON + BOM-less UTF-16-LE CSV, promoted Tier A zero-WAF CEDA Esploro GET API.
- Nevada (`mail_nv.py`): Tier C VIVID ballot/turnout JSON (skipping defunct 404 legend PDF) +
  Tier C 2026 monthly VR Excels (calamine) + Tier A Washoe PII-free provisional CSV.
- Oregon (`mail_or.py`): Paginated Socrata `8h6y-5uec` + `rxzj-n3di` (P1 `"2004"` typo -> Year
  parsed strictly from `date` column!) + Multnomah Crystal Reports `.xls`/RCV/reg_totals.
- Pennsylvania (`mail_pa.py`): P0 PII-guarded SODA `$group` (verifying `dateofbirth` is NEVER
  requested or emitted!), Tier C local CSVs, DOS provisional ('Elligibility' typo + mixed 0-1 /
  0-100 % scales), weekly `currentvotestats`, headerless `vrstat2026`, and mail summary.
- Utah (`mail_ut.py`): Tier A Master Aggregated 2023-2026 + Tier C PII-streamed NVRA CSVs with
  immediate secure shredding, `.sha256.json` receipt verification, and offline receipt reuse.
"""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
from typing import Any
from urllib import parse

import httpx
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean, verify_parquet_receipt
from companions.odcs import assert_odcs_arrow_parity
from companions.state_admin import mail_ca, mail_nv, mail_or, mail_pa, mail_ut


def _xlsx_bytes(sheets: dict[str, list[list[Any]]]) -> bytes:
    """Build an in-memory OOXML `.xlsx` workbook from raw sheet matrices (test fixture helper)."""
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        for name, rows in sheets.items():
            pd.DataFrame(rows).to_excel(writer, sheet_name=name, header=False, index=False)
    return buf.getvalue()


def _assert_all_odcs_parity(
    artifacts: dict[str, Path],
    odcs_contracts: dict[str, Path],
    specs: dict[str, Any],
) -> None:
    assert artifacts, "Expected at least one Parquet artifact"
    for key, pq_path in artifacts.items():
        assert pq_path.is_file(), f"Missing Parquet for {key}: {pq_path}"
        assert key in specs, f"Missing DatasetSpec for {key}"
        odcs_path = odcs_contracts[key]
        assert odcs_path.is_file(), f"Missing ODCS contract for {key}: {odcs_path}"
        contract = json.loads(odcs_path.read_text(encoding="utf-8"))
        assert_odcs_arrow_parity(pq_path, contract)
        df = pd.read_parquet(pq_path)
        assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=key)
        verify_parquet_receipt(pq_path)


# ---------------------------------------------------------------------------
# 1. California (`mail_ca.py`)
# ---------------------------------------------------------------------------


def test_ca_58_county_fips_and_enr_utf16le_csv() -> None:
    assert len(mail_ca.CA_COUNTY_NAME_TO_FIPS) == 58
    assert mail_ca.map_ca_county_to_fips("Alameda County") == "06001"
    assert mail_ca.map_ca_county_to_fips("City and County of San Francisco") == "06075"
    assert mail_ca.map_ca_county_to_fips("Yuba*") == "06115"
    assert mail_ca.map_ca_county_to_fips(58) == "06115"
    with pytest.raises(ValueError, match="Unmatched California county"):
        mail_ca.map_ca_county_to_fips("Atlantis")

    # BOM-less UTF-16-LE CSV with 3 banner lines + trailing comma
    csv_text = (
        "California Secretary of State\r\n"
        "November 3, 2026 General Election\r\n"
        "As of December 3, 2026\r\n"
        "County,Party,Votes,\r\n"
        "Alameda,Dem,458735,\r\n"
    )
    raw_u16 = csv_text.encode("utf-16-le")
    assert not raw_u16.startswith((b"\xff\xfe", b"\xfe\xff"))
    enr_csv_df = mail_ca.parse_ca_enr_csv_bytes(raw_u16)
    assert list(enr_csv_df.columns) == ["County", "Party", "Votes"]
    assert enr_csv_df.iloc[0]["County"] == "Alameda"

    # County list JSON with comma-formatted vote strings
    enr_county = mail_ca.parse_ca_enr_json(
        [
            {
                "raceTitle": "Governor - Alameda County Results",
                "Reporting": "100%",
                "ReportingTime": "Nov 25, 2026",
                "candidates": [
                    {"Name": "Candidate A", "Party": "Dem", "Votes": "458,735", "Percent": "81.0"},
                    {"Name": "Candidate B", "Party": "Rep", "Votes": "107,582", "Percent": "19.0"},
                ],
            }
        ],
        year=2026,
    )
    assert len(enr_county) == 2
    assert set(enr_county["county_fips_2022"].tolist()) == {"06001"}
    assert int(enr_county.loc[enr_county["party"] == "Dem", "votes"].iloc[0]) == 458_735


def test_ca_build_mock_transport_votecal_nvra_ror_sov_enr_ceda_and_offline(tmp_path: Path) -> None:
    votecal_xlsx = _xlsx_bytes(
        {
            "Final RRR": [
                [None, "November 5, 2024, General Election"],
                [None, None],
                [None, "As of:", "2025-02-03"],
                [
                    None,
                    "Jurisdiction",
                    "Total VBM Ballots Issued",
                    "Total VBM Ballots Returned",
                    "Total VBM Ballots Accepted",
                    "Percentage of VBM Ballots Accepted",
                    "Vote By Mail (VBM) Ballots Rejected Reasons",
                    None,
                    None,
                    "Total VBM Ballots Rejected",
                    "Percentage of VBM Ballots Rejected",
                ],
                [
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    "Ballot was not received on time",
                    "No voter signature",
                    "Non-matching signature",
                    None,
                    None,
                ],
                [None, "Alameda", 1000, 600, 580, 0.9667, 5, 4, 11, 20, 0.0333],
                [None, "Alpine", 100, 50, 48, 0.96, 1, 0, 1, 2, 0.04],
                [None, "Total", 1100, 650, 628, 0.966, 6, 4, 12, 22, 0.034],
                [None, "*Rejection reason data is provided via VoteCal."],
            ]
        }
    )
    hist_xlsx = _xlsx_bytes(
        {
            "2024": [
                ["County", "Ballots", "Ballots", "Returned ", "Ballots", "Ballots", "Returned "],
                [
                    None,
                    "Issued",
                    "Voted & Counted",
                    "Not Counted",
                    "Issued",
                    "Voted & Counted",
                    "Not Counted",
                ],
                [
                    None,
                    "2024-03-05",
                    "2024-03-05",
                    "2024-03-05",
                    "2024-11-05",
                    "2024-11-05",
                    "2024-11-05",
                ],
                ["Alameda", 900, 300, 10, 950, 600, 12],
                ["Total*", 900, 300, 10, 950, 600, 12],
            ],
            "Sheet1": [[1, "Rejected", 99]],
        }
    )
    nvra1_xlsx = _xlsx_bytes(
        {
            "April 08": [
                ["2008-04-01", "Non-DMV Voter Registration by Category"],
                [
                    "County",
                    "Public Assistance Agencies",
                    "State-Funded Agencies Serving Persons With Disabilites",
                    "Armed Forces Recruitment Offices",
                    "Other Agencies Designated by the State Under NVRA",
                    "Unable to Distinguish Categories",
                    "Totals",
                ],
                ["Alameda", 5, 1, 0, 2, 0, 8],
                ["Alpine", "no report", "inc. report", 0, 0, 0, 0],
                ["Totals", 5, 1, 0, 2, 0, 8],
                ["*Footnote after totals should be dropped"],
            ],
            "October 2026 ": [
                ["2026-10-31", "Non-DMV Voter Registration by Category"],
                [
                    "County",
                    "Public Assistance Agencies",
                    "State-Funded Agencies Serving Persons With Disabilities",
                    "Armed Forces Recruitment Offices",
                    "Native American Sovereign Entities (Voluntary)",
                    "Other Agencies Designated by the State Under NVRA",
                    "Unable to Distinguish Categories",
                    "Totals",
                ],
                ["Alameda", 12, 3, 1, 4, 2, 0, 22],
                ["Totals", 12, 3, 1, 4, 2, 0, 22],
            ],
        }
    )
    nvra3a_xlsx = _xlsx_bytes(
        {
            "November 2026 Languages": [
                ["Language Preference"],
                [None],
                ["County", "English", None, "Spanish", None],
                [
                    None,
                    "DMV Application",
                    "Voting Materials",
                    "DMV Application",
                    "Voting Materials",
                ],
                ["Alameda", 200, 150, 30, 25],
                ["Totals", 200, 150, 30, 25],
            ]
        }
    )
    ror_county_xlsx = _xlsx_bytes(
        {
            "By County": [
                ["County", "Eligible", "Total Registered", "Democratic", "Republican", "Unknown"],
                [None],
                ["Alameda", 1000, 850, 500, 120, 5],
                ["Percent", None, 0.85, 0.588, 0.141, 0.005],
                [None],
                ["Alpine", 100, 90, 40, 25, 1],
                ["Percent", None, 0.90, 0.444, 0.277, 0.011],
                ["State Total", 1100, 940, 540, 145, 6],
            ]
        }
    )
    ror_prereg_xlsx = _xlsx_bytes(
        {
            "Pre-Registration by County": [
                ["County", "Total \r\nPre-Registered1", "Democratic", "Republican"],
                ["Alameda", 75, 45, 10],
                ["State Total", 75, 45, 10],
            ]
        }
    )
    sov_gov_xlsx = _xlsx_bytes(
        {
            "SOV Statewide Contest Details": [
                [None, "Candidate One", "Candidate Two"],
                [None, "DEM", "REP"],
                ["Alameda", 450, 150],
                ["  Percent", 75.0, 25.0],
                ["State Total", 450, 150],
            ]
        }
    )
    ceda_2025_xlsx = _xlsx_bytes(
        {
            "Candidates 2025": [
                [
                    "RecordID",
                    "RaceID",
                    "CO",
                    "JUR",
                    "CNTYNAME",
                    "YEAR",
                    "VOTE#",
                    "VOTES",
                    "LAST",
                    "FIRST",
                    "INCUMB",
                ],
                [1, 101, 9, 1, "EL DORADO", 2025, 1, 500, "DOE", "JANE", "Y"],
                [2, 101, 9, 1, "EL DORADO", 2025, 2, 300, "SMITH", "JOHN", "N"],
            ],
            "Measures 2025": [
                ["MeasID", "Year", "CO", "JUR", "CNTYNAME", "YES", "NO"],
                [1, 2025, 9, 1, "EL DORADO", 420, 380],
            ],
        }
    )

    staged_votecal = tmp_path / "staged_votecal"
    staged_votecal.mkdir()
    (staged_votecal / "2024_november-general-2024.xlsm").write_bytes(votecal_xlsx)
    (staged_votecal / "ca_vbm_statistics_2003_2026.xlsx").write_bytes(hist_xlsx)

    seen_methods: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        seen_methods.append((request.method, url))
        # CRITICAL: CEDA S3 presigned redirects return 403 on HEAD -> ensure GET only!
        assert request.method == "GET", f"Unexpected HTTP method {request.method} on {url}"

        if url == mail_ca.CA_NVRA_INDEX_URL:
            html = (
                '<a href="https://elections.cdn.sos.ca.gov/nvra/reports/xls/'
                '1-non-dmv-monthly-categories-2008-to-present.xlsx">1</a>'
                '<a href="https://elections.cdn.sos.ca.gov/nvra/reports/xls/'
                '3-a-dmv-new-motor-voter-by-county.xlsx">3a</a>'
                '<a href="https://elections.cdn.sos.ca.gov/nvra/reports/biennial/eavs-2024.xlsm">e</a>'
            )
            return httpx.Response(200, text=html)
        if "1-non-dmv-monthly-categories" in url:
            return httpx.Response(200, content=nvra1_xlsx)
        if "3-a-dmv-new-motor-voter" in url:
            return httpx.Response(200, content=nvra3a_xlsx)
        if url == mail_ca.CA_ROR_2026G_COUNTY_URL:
            return httpx.Response(200, content=ror_county_xlsx)
        if url == mail_ca.CA_ROR_2026G_PREREG_URL:
            return httpx.Response(200, content=ror_prereg_xlsx)
        if url == mail_ca.CA_SOV_2026G_GOV_URL:
            return httpx.Response(200, content=sov_gov_xlsx)
        if url == f"{mail_ca.CA_ENR_API_BASE_URL}/governor":
            return httpx.Response(
                200,
                json={
                    "raceTitle": "Governor - Statewide Results",
                    "Reporting": "100%",
                    "ReportingTime": "Dec 3, 2026",
                    "candidates": [
                        {"Name": "A", "Party": "Dem", "Votes": "8,746,865", "Percent": "65.7"},
                        {"Name": "B", "Party": "Rep", "Votes": "4,574,419", "Percent": "34.3"},
                    ],
                },
            )
        if url == mail_ca.CA_CEDA_ESPLORO_API_URL:
            return httpx.Response(
                200,
                json={
                    "files": [
                        {
                            "label": "Codebook",
                            "contentType": "application/pdf",
                            "downloadUrl": "https://scholars.csus.edu/view/pdfCoverPage?filePid=1",
                        },
                        {
                            "label": "2025 Dataset",
                            "contentType": (
                                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                            ),
                            "downloadUrl": (
                                "https://scholars.csus.edu/view/fileRedirect"
                                "?instCode=01CALS_USL&filePid=13306594370001671&download=true"
                            ),
                        },
                    ]
                },
            )
        if "fileRedirect" in url and "13306594370001671" in url:
            return httpx.Response(200, content=ceda_2025_xlsx)
        return httpx.Response(404, text=f"Unhandled mock URL: {url}")

    data_dir = tmp_path / "data"
    res = mail_ca.build_ca_mail(
        data_dir,
        votecal_dir=staged_votecal,
        ceda_years=(2025,),
        transport=httpx.MockTransport(handler),
    )

    # Verify Tier A path isolation (`companions/`, never `companions_local/`)
    assert "companions" in res.paths.external_dir.parts
    assert "companions_local" not in res.paths.external_dir.parts
    assert len(res.nvra_manifest_urls) == 3
    assert len(res.ceda_file_catalog) == 1
    assert any("fileRedirect" in u for _, u in seen_methods)

    _assert_all_odcs_parity(res.artifacts, res.odcs_contracts, mail_ca.DATASET_SPECS)

    # Check NVRA #1 7->8 col drift + 'no report' flag
    nvra1_df = pd.read_parquet(res.artifacts["ca_nvra_non_dmv_monthly"])
    assert len(nvra1_df) == 3
    alp_row = nvra1_df[nvra1_df["county_fips_2022"] == "06003"].iloc[0]
    assert bool(alp_row["no_report_flag"]) is True
    oct_row = nvra1_df[nvra1_df["Year"] == 2026].iloc[0]
    assert int(oct_row["native_american_sovereign_entities"]) == 4

    # Check CEDA PII-free local election aggregation (El Dorado = 06017)
    ceda_df = pd.read_parquet(res.artifacts["ca_ceda_local_elections"])
    assert len(ceda_df) == 1
    assert ceda_df.iloc[0]["county_fips_2022"] == "06017"
    assert int(ceda_df.iloc[0]["candidates_count"]) == 2
    assert int(ceda_df.iloc[0]["measures_count"]) == 1

    # Offline rebuild from cache must make ZERO HTTP requests
    res_offline = mail_ca.build_ca_mail(
        data_dir,
        votecal_dir=staged_votecal,
        ceda_years=(2025,),
        offline=True,
    )
    assert res_offline.row_counts == res.row_counts

    # Fail-closed offline on empty data_dir
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        mail_ca.build_ca_mail(tmp_path / "empty_data", offline=True)


# ---------------------------------------------------------------------------
# 2. Nevada (`mail_nv.py`)
# ---------------------------------------------------------------------------


def test_nv_17_counties_vivid_washoe_vr_tier_isolation_and_offline(tmp_path: Path) -> None:
    assert len(mail_nv.NV_COUNTY_NAME_TO_FIPS) == 17
    assert mail_nv.map_nv_county_to_fips("Carson City") == "32510"
    assert mail_nv.map_nv_county_to_fips("Washoe County") == "32031"
    with pytest.raises(ValueError, match="Unmatched Nevada county"):
        mail_nv.map_nv_county_to_fips("Ormsby Fake")

    vivid_dir = tmp_path / "staged_vivid"
    vivid_dir.mkdir()
    (vivid_dir / "ballot-seed.json").write_text(
        json.dumps(
            {
                "version": 1,
                "generatedAt": "2026-12-04T00:04:39.251Z",
                "rows": [
                    {
                        "lastUpdated": "12/3/2026 4:02:28 PM -08:00",
                        "county": "Carson City",
                        "countyFips": "32510",
                        "rawByPartyCode": {
                            "sent": {"DEM": 100, "REP": 150, "OTH": 50},
                            "received": {"DEM": 80, "REP": 120, "OTH": 40},
                            "accepted": {"DEM": 78, "REP": 118, "OTH": 39},
                            "rejected": {"DEM": 2, "REP": 2, "OTH": 1},
                            "signatureCure": {"DEM": 5, "REP": 3, "OTH": 2},
                            "successfullyCured": {"DEM": 4, "REP": 2, "OTH": 1},
                        },
                    },
                    {
                        "lastUpdated": "12/3/2026 4:02:28 PM -08:00",
                        "county": "Washoe",
                        "countyFips": "32031",
                        "rawByPartyCode": {
                            "sent": {"DEM": 500, "REP": 400, "OTH": 300},
                            "received": {"DEM": 300, "REP": 250, "OTH": 150},
                            "accepted": {"DEM": 295, "REP": 248, "OTH": 147},
                            "rejected": {"DEM": 5, "REP": 2, "OTH": 3},
                        },
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    (vivid_dir / "turnout-seed.json").write_text(
        json.dumps(
            {
                "version": 1,
                "generatedAt": "2026-12-04T00:04:56.946Z",
                "days": [
                    {
                        "date": "2026-10-17",
                        "rows": [
                            {
                                "county": "Carson City",
                                "countyFips": "32510",
                                "dem": 10,
                                "rep": 20,
                                "other": 5,
                                "total": 35,
                            }
                        ],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    vr_dir = tmp_path / "staged_vr"
    vr_dir.mkdir()
    (vr_dir / "nv_2026_sep.xlsx").write_bytes(
        _xlsx_bytes(
            {
                "Sheet1": [
                    [None],
                    [None],
                    [None, None, "Office of Nevada Secretary of State\r\n09/01/2026\r\nAll Voters"],
                    [
                        None,
                        "Assembly District",
                        "Democratic",
                        "Republican",
                        "Independent American Party",
                        "Libertarian",
                        "Non-Partisan",
                        "Other",
                        "Total",
                    ],
                    [None, "01", 200, 150, 20, 5, 250, 10, 635],
                    [None, "Total", 200, 150, 20, 5, 250, 10, 635],
                ],
                "Sheet2": [
                    [None],
                    [
                        None,
                        "Assembly District",
                        "County",
                        "Democratic",
                        "Republican",
                        "Independent American Party",
                        "Libertarian",
                        "Non-Partisan",
                        "Other",
                        "Total",
                    ],
                    [None, 40, "Carson City", 110, 170, 22, 5, 171, 5, 483],
                    [None, None, "Storey", 6, 19, 2, 1, 14, 1, 43],
                    [None, None, "Total", 116, 189, 24, 6, 185, 6, 526],
                ],
            }
        )
    )

    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        assert "legend" not in str(request.url).lower(), (
            "Defunct 404 legend PDF must never be fetched!"
        )
        if request.url == httpx.URL(mail_nv.NV_WASHOE_PROVISIONAL_URL):
            csv_body = (
                "Provisional Tracking Number,Status,Rejected Reason\r\n"
                "TRK001,Counted,\r\n"
                "TRK002,Counted,\r\n"
                "TRK003,Rejected,Not Registered\r\n"
            )
            return httpx.Response(200, text=csv_body)
        return httpx.Response(404)

    data_dir = tmp_path / "data"
    res = mail_nv.build_nv_mail(
        data_dir,
        vivid_dir=vivid_dir,
        vr_2026_dir=vr_dir,
        transport=httpx.MockTransport(handler),
    )

    assert len(seen_urls) == 1
    # Strict Tier isolation checks
    assert "companions" in res.artifacts["nv_washoe_provisional_summary"].parts
    assert "companions_local" not in res.artifacts["nv_washoe_provisional_summary"].parts
    assert "companions_local" in res.artifacts["nv_vivid_mail_cure"].parts
    assert "companions_local" in res.artifacts["nv_vr_2026_county_split"].parts

    _assert_all_odcs_parity(res.artifacts, res.odcs_contracts, mail_nv.DATASET_SPECS)

    # Verify Sheet2 forward_fill_ssrs_headers filled AD 40 onto Storey (32029)
    split_df = pd.read_parquet(res.artifacts["nv_vr_2026_county_split"])
    assert set(split_df["county_fips_2022"].tolist()) == {"32510", "32029"}
    assert set(split_df["assembly_district"].tolist()) == {"40"}

    # Verify Washoe tracking IDs were dropped
    washoe_df = pd.read_parquet(res.artifacts["nv_washoe_provisional_summary"])
    assert "Provisional Tracking Number" not in washoe_df.columns
    assert int(washoe_df["ballot_count"].sum()) == 3

    # Tier C offline receipt reuse when raw harvest dirs are absent
    res_offline_reuse = mail_nv.build_nv_mail(
        data_dir,
        vivid_dir=tmp_path / "absent_vivid",
        vr_2026_dir=tmp_path / "absent_vr",
        offline=True,
    )
    assert res_offline_reuse.row_counts == res.row_counts
    _assert_all_odcs_parity(
        res_offline_reuse.artifacts, res_offline_reuse.odcs_contracts, mail_nv.DATASET_SPECS
    )

    # Tamper detection on Tier C receipt-backed Parquet must fail closed
    tamper_rec = res.receipts["nv_vivid_mail_cure"]
    bad_rec = json.loads(tamper_rec.read_text(encoding="utf-8"))
    bad_rec["parquet_sha256"] = "0" * 64
    tamper_rec.write_text(json.dumps(bad_rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        mail_nv.build_nv_mail(
            data_dir,
            vivid_dir=tmp_path / "absent_vivid",
            vr_2026_dir=tmp_path / "absent_vr",
            offline=True,
        )

    # Fail-closed offline when both raw dirs and Tier C receipts are missing
    with pytest.raises(FileNotFoundError):
        mail_nv.build_nv_mail(
            tmp_path / "empty_nv",
            vivid_dir=tmp_path / "absent_vivid",
            vr_2026_dir=tmp_path / "absent_vr",
            include_washoe=False,
            offline=True,
        )

    # Fail-closed offline when Washoe cache missing
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        mail_nv.build_nv_mail(
            tmp_path / "empty_nv", vivid_dir=vivid_dir, vr_2026_dir=vr_dir, offline=True
        )


# ---------------------------------------------------------------------------
# 3. Oregon (`mail_or.py`)
# ---------------------------------------------------------------------------


def test_or_36_counties_2004_typo_date_fix_socrata_pagination_and_multnomah(tmp_path: Path) -> None:
    assert len(mail_or.OR_COUNTY_NAME_TO_FIPS) == 36
    assert mail_or.map_or_county_to_fips("Multnomah County") == "41051"
    with pytest.raises(ValueError, match="Unmatched Oregon county"):
        mail_or.map_or_county_to_fips("Cascadia")

    # Legacy 6a4f-ecbi schema harmonization check
    legacy_df = mail_or.parse_or_socrata_vr(
        [
            {
                "county": "BAKER",
                "sysdate": "2018-11-01T00:00:00.000",
                "party": "DEM",
                "count_v_id": "123",
            }
        ],
        source_dataset="6a4f-ecbi",
    )
    assert int(legacy_df.iloc[0]["Year"]) == 2018
    assert legacy_df.iloc[0]["county_fips_2022"] == "41001"
    assert int(legacy_df.iloc[0]["registered_voters"]) == 123

    # Crystal Reports multi-sheet fixture (Sheet2 carries Ballot Source via ffill)
    crystal_xlsx = _xlsx_bytes(
        {
            "Sheet1": [
                ["County: MULTNOMAH", "Returned Ballots by Receive Date"],
                ["Report No. : BP-032"],
                ["Ballot Source", "Mail"],
                ["Receive Date", "TOTAL"],
                ["2026-10-06", "12"],
                ["2026-10-09", "268"],
            ],
            "Sheet2": [
                ["County: MULTNOMAH", "Returned Ballots by Receive Date"],
                ["2026-10-10", "50"],
            ],
            "Sheet3": [
                ["Ballot Source", "Drop Box/Site"],
                ["2026-10-09", "259", "6", "2"],
            ],
        }
    )
    reg_totals_xlsx = _xlsx_bytes(
        {
            "Table 1": [
                ["Precinct", "Ballots", "Reg.         Turnout", None],
                ["\xa0\xa0\xa0   Cast\xa0\xa0   Voters   Pct.", None, None, None],
                ["Precinct 2801", 6219, 8406, 0.7398],
                ["Total", 6219, 8406, 0.7398],
            ]
        }
    )

    vr_pages = [
        [
            {
                "county": "BAKER",
                "party": "Democrat",
                "sum_partycount": "100",
                "date": "2026-11-01T00:00:00.000",
            },
            {
                "county": "BAKER",
                "party": "Democrat",
                "sum_partycount": "50",
                "date": "2026-11-01T00:00:00.000",
            },
        ],
        [
            {
                "county": "MULTNOMAH",
                "party": "Nonaffiliated",
                "sum_partycount": "5000",
                "date": "2026-11-01T00:00:00.000",
            },
            {
                "county": "BAKER",
                "party": "Constitution",
                "sum_partycount": "26",
                "date": None,
            },
        ],
    ]
    # CRITICAL P1 YEAR TYPO FIXTURE: "May 21, 2004 Primary Election" on 2024-05 dates!
    rxzj_rows = [
        {
            "election": "May 21, 2004 Primary Election",
            "date": "2024-05-15T00:00:00.000",
            "number_of_ballots_returned": "12000",
            "daily_return_as_of_total": "0.05",
            "daily_return_as_of_total_1": "0.10",
            "cumulative_number_of_ballots": "120000",
            "cumulative_return_as_of_total": "0.40",
            "cumulative_return_as_of_total_1": "1.0",
        },
        {
            "election": "November 5, 2024 General Election",
            "date": "2024-11-05T00:00:00.000",
            "number_of_ballots_returned": "398793",
            "cumulative_number_of_ballots": "2137613",
        },
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        base_url = f"{request.url.scheme}://{request.url.host}{request.url.path}"
        qs = parse.parse_qs(
            str(request.url.query, "utf-8")
            if isinstance(request.url.query, bytes)
            else str(request.url.query)
        )
        if base_url == mail_or.OR_SOCRATA_VR_URL:
            offset = int((qs.get("$offset") or ["0"])[0])
            page_idx = offset // 2
            return httpx.Response(200, json=vr_pages[page_idx] if page_idx < len(vr_pages) else [])
        if base_url == mail_or.OR_SOCRATA_BALLOT_RETURNS_URL:
            offset = int((qs.get("$offset") or ["0"])[0])
            return httpx.Response(200, json=rxzj_rows if offset == 0 else [])
        if base_url == mail_or.OR_MULTNOMAH_RETURN_SOURCES_URL:
            return httpx.Response(200, content=crystal_xlsx)
        if base_url == mail_or.OR_MULTNOMAH_REG_TOTALS_URL:
            return httpx.Response(200, content=reg_totals_xlsx)
        return httpx.Response(404)

    data_dir = tmp_path / "data"
    res = mail_or.build_or_mail(
        data_dir,
        page_size=2,
        transport=httpx.MockTransport(handler),
    )

    _assert_all_odcs_parity(res.artifacts, res.odcs_contracts, mail_or.DATASET_SPECS)

    # Verify paginated VR rolled up Baker (100+50=150) + Multnomah (5000) across 2 SODA pages
    vr_df = pd.read_parquet(res.artifacts["or_socrata_vr_county"])
    assert len(vr_df) == 2
    assert int(vr_df.loc[vr_df["county_fips_2022"] == "41001", "registered_voters"].iloc[0]) == 150

    # Verify CRITICAL P1 YEAR TYPO FIX: 2004 label -> Year 2024 from date column!
    ret_df = pd.read_parquet(res.artifacts["or_socrata_ballot_returns"])
    typo_row = ret_df[ret_df["return_date"] == "2024-05-15"].iloc[0]
    assert int(typo_row["Year"]) == 2024
    assert bool(typo_row["election_label_year_mismatch"]) is True
    assert typo_row["election_label_corrected"] == "May 21, 2024 Primary Election"

    # Verify Multnomah Crystal Reports + reg_totals + RCV helper
    cryst_df = pd.read_parquet(res.artifacts["or_multnomah_return_sources"])
    assert set(cryst_df["ballot_source"].tolist()) == {"Mail", "Drop Box/Site"}
    assert (
        int(cryst_df.loc[cryst_df["receive_date"] == "2026-10-10", "ballots_returned"].iloc[0])
        == 50
    )
    rcv_df = mail_or.parse_or_multnomah_rcv_summary(
        {
            "contests": [
                {
                    "contestId": "mayor",
                    "contestName": "Portland Mayor",
                    "rounds": [{"round": 1, "continuingBallots": 1000, "exhaustedBallots": 25}],
                }
            ]
        },
        year=2024,
    )
    assert len(rcv_df) == 1 and int(rcv_df.iloc[0]["continuing_ballots"]) == 1000

    # Fail-closed offline
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        mail_or.build_or_mail(tmp_path / "empty_or", offline=True)


# ---------------------------------------------------------------------------
# 4. Pennsylvania (`mail_pa.py`)
# ---------------------------------------------------------------------------


def test_pa_67_counties_p0_pii_soda_guard_and_dos_bulk(tmp_path: Path) -> None:
    assert len(mail_pa.PA_COUNTY_NAME_TO_FIPS) == 67
    assert mail_pa.map_pa_county_to_fips("Adams") == "42001"
    assert mail_pa.map_pa_county_to_fips(51) == "42101"  # Philadelphia
    assert mail_pa.map_pa_county_to_fips("York County") == "42133"
    with pytest.raises(ValueError, match="Unmatched Pennsylvania county"):
        mail_pa.map_pa_county_to_fips("Gotham")

    # P0 PII Guard unit checks: MUST block missing $group AND any mention of dateofbirth
    with pytest.raises(ValueError, match="\\$group"):
        mail_pa.assert_pa_soda_query_pii_safe({"$select": "countyname, party"})
    with pytest.raises(ValueError, match="PII guard blocked"):
        mail_pa.assert_pa_soda_query_pii_safe(
            {"$select": "countyname, dateofbirth, count(*)", "$group": "countyname, dateofbirth"}
        )
    with pytest.raises(ValueError, match="P0 PII guard blocked"):
        mail_pa.parse_pa_sure_mail_summary(
            [{"countyname": "ADAMS", "dateofbirth": "1980-01-01", "ballot_count": "1"}],
            year=2020,
        )

    prov_xlsx = _xlsx_bytes(
        {
            "Certified provisional totals": [
                [
                    "County",
                    "Counted",
                    "Partially Counted",
                    "Rejected",
                    "Total",
                    "% Counted",
                    "% Partially Counted",
                    "% Rejected",
                ],
                ["ADAMS", 13, 0, 3, 16, 0.8125, 0.0, 0.1875],
                ["ALLEGHENY", 600, 200, 200, 1000, 0.6, 0.2, 0.2],
                ["Total", 613, 200, 203, 1016, 0.603, 0.197, 0.2],
            ],
            "Certified provisional reason": [
                [
                    "County",
                    "Court order or extension",
                    "Mail-in or absentee not returned",
                    "Name not on list",
                    "ID not supplied",
                    "Elligibility Challenged",
                    "Not D/R in Primary",
                    "Sum of Provisional Reasons",
                    "% Mail-in or absentee not returned",
                ],
                ["ADAMS", 0, 12, 2, 0, 0, 2, 16, 75.0],
                ["ALLEGHENY", 1, 500, 300, 20, 12, 167, 1000, 50.0],
            ],
        }
    )
    weekly_vr_xlsx = _xlsx_bytes(
        {
            "Reg Voter": [
                ["Information as of 12/14/2026"],
                ["CountyName", "CountyID", "Dem", None, "Rep", None, "No Aff", None, "Other"],
                ["ADAMS", 2290, 18524, None, 42873, None, 10364, None, 2527],
                ["Total", None, 18524, None, 42873, None, 10364, None, 2527],
            ]
        }
    )
    mail_sum_xlsx = _xlsx_bytes(
        {
            "Mail ballot by county": [
                [
                    "County",
                    "Total cancelled ballots",
                    "Total recorded ballots",
                    "Total returned ballots",
                    "Total ballots",
                    "% Cancelled of total ballots",
                    "% Returned of total ballots",
                    "% Recorded of total returned",
                ],
                ["ADAMS", 19, 6039, 6058, 7352, 0.26, 82.4, 99.69],
            ]
        }
    )
    vrstat_txt = (
        '"2026","G",1,10,1,"DEM",157,2,"REP",375,3,"LIB",7,4,"OTH",111,5,"",0,6,"",0\n'
        '"2026","G",1,20,1,"DEM",100,2,"REP",200,3,"LIB",3,4,"OTH",50,5,"",0,6,"",0\n'
    )

    inspected_soda_queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        base_url = f"{request.url.scheme}://{request.url.host}{request.url.path}"
        if "data.pa.gov/resource/" in base_url:
            inspected_soda_queries.append(url)
            # CRITICAL ASSERTION: dateofbirth MUST NEVER be queried over the wire!
            assert "dateofbirth" not in url.lower()
            assert "%24group=" in url.lower() or "$group=" in url.lower()
            qs = parse.parse_qs(
                request.url.query.decode("utf-8")
                if isinstance(request.url.query, bytes)
                else str(request.url.query)
            )
            sel = (qs.get("$select") or [""])[0]
            if "ballot_application_disposition" in sel:
                id_val: Any = 0 if "nbwd-pfn4" in base_url else True
                return httpx.Response(
                    200,
                    json=[
                        {
                            "countyname": "ADAMS",
                            "party": "DEM",
                            "ballot_application_disposition": "Approved",
                            "disposition_reason": "APPR - VALID",
                            "id_verification_status": id_val,
                            "ballot_status": "Cancelled",
                            "ballot_status_reason": "CANC - LABEL",
                            "ballot_count": "5",
                        }
                    ],
                )
            return httpx.Response(
                200,
                json=[
                    {
                        "countyname": "ADAMS",
                        "mailapplicationtype": "MAILIN",
                        "party": "DEM",
                        "ballot_returned": True,
                        "ballot_count": "80",
                    },
                    {
                        "countyname": "ADAMS",
                        "mailapplicationtype": "MAILIN",
                        "party": "DEM",
                        "ballot_returned": False,
                        "ballot_count": "20",
                    },
                ],
            )
        if base_url == mail_pa.PA_DOS_PROVISIONAL_2026P_URL:
            return httpx.Response(200, content=prov_xlsx)
        if base_url == mail_pa.PA_DOS_WEEKLY_VR_URL:
            return httpx.Response(200, content=weekly_vr_xlsx)
        if base_url == mail_pa.PA_DOS_VRSTAT_2026G_URL:
            return httpx.Response(200, text=vrstat_txt)
        if base_url == mail_pa.PA_DOS_MAIL_SUMMARY_2026P_URL:
            return httpx.Response(200, content=mail_sum_xlsx)
        return httpx.Response(404)

    data_dir = tmp_path / "data"
    res = mail_pa.build_pa_mail(
        data_dir,
        soda_years=(2024, 2026),
        transport=httpx.MockTransport(handler),
    )

    assert len(inspected_soda_queries) == 4  # 2 summary + 2 status_reasons queries
    _assert_all_odcs_parity(res.artifacts, res.odcs_contracts, mail_pa.DATASET_SPECS)

    # Verify SODA summary rolled up 80 returned / 100 requested and zero dateofbirth column
    sum_df = pd.read_parquet(res.artifacts["pa_sure_mail_summary"])
    assert "dateofbirth" not in [c.lower() for c in sum_df.columns]
    assert int(sum_df.iloc[0]["total_requests"]) == 100
    assert int(sum_df.iloc[0]["total_returned"]) == 80
    assert pytest.approx(float(sum_df.iloc[0]["return_rate"]), rel=1e-6) == 0.8

    # Verify id_verification_status harmonized across 2024 (True) and 2026 (0 -> False)
    rsn_df = pd.read_parquet(res.artifacts["pa_sure_mail_status_reasons"])
    by_yr = dict(zip(rsn_df["Year"].tolist(), rsn_df["id_verified"].tolist(), strict=True))
    assert by_yr[2024] is True and by_yr[2026] is False

    # Verify provisional 'Elligibility Challenged' fix + mixed 0-1 / 0-100 scale normalization
    prov_df = pd.read_parquet(res.artifacts["pa_dos_provisional_county"])
    alleg = prov_df[prov_df["county_fips_2022"] == "42003"].iloc[0]
    assert int(alleg["reason_eligibility_challenged"]) == 12
    assert pytest.approx(float(alleg["provisional_counted_rate"]), rel=1e-6) == 0.6
    assert pytest.approx(float(alleg["reason_mail_not_returned_rate"]), rel=1e-6) == 0.5

    # Verify mail summary < 1% percentage points (Adams 0.26 -> 0.0026, never 100x inflated!)
    msum_df = pd.read_parquet(res.artifacts["pa_dos_mail_summary_county"])
    adams_mail = msum_df[msum_df["county_fips_2022"] == "42001"].iloc[0]
    assert pytest.approx(float(adams_mail["cancelled_rate_of_total"]), rel=1e-6) == 0.0026
    assert pytest.approx(float(adams_mail["returned_rate_of_total"]), rel=1e-6) == 0.824
    assert pytest.approx(float(adams_mail["recorded_rate_of_returned"]), rel=1e-6) == 0.9969
    assert pytest.approx(mail_pa._normalize_rate_to_unit_interval("0.26%"), rel=1e-6) == 0.0026
    assert pytest.approx(mail_pa._normalize_rate_to_unit_interval("1.0%"), rel=1e-6) == 0.01
    assert (
        pytest.approx(
            mail_pa._normalize_rate_to_unit_interval(0.5, is_percent_points=True), rel=1e-6
        )
        == 0.005
    )

    # P2 regression: SODA PII guard checks ALL rows, not just raw_rows[:5]
    late_pii_rows = [
        {
            "countyname": "ADAMS",
            "mailapplicationtype": "MAILIN",
            "party": "DEM",
            "ballot_count": "1",
        }
        for _ in range(7)
    ] + [{"countyname": "ADAMS", "dateofbirth": "1980-01-01", "ballot_count": "1"}]
    with pytest.raises(ValueError, match="P0 PII guard blocked"):
        mail_pa.parse_pa_sure_mail_summary(late_pii_rows, year=2020)
    with pytest.raises(ValueError, match="P0 PII guard blocked"):
        mail_pa.parse_pa_sure_status_reasons(late_pii_rows, year=2024)

    # Verify vrstat precinct rollup for Adams (42001)
    vrs_df = pd.read_parquet(res.artifacts["pa_dos_vrstat_county"])
    assert int(vrs_df.iloc[0]["precinct_count"]) == 2
    assert int(vrs_df.iloc[0]["democratic"]) == 257

    # Verify Tier C local CSV ingestion isolates into companions_local/ AND emits tier:C ODCS!
    local_csvs = tmp_path / "pa_local_csvs"
    local_csvs.mkdir()
    (local_csvs / "pa_2026_general_county_summary.csv").write_text(
        "countyname,mailapplicationtype,party,total_requests,total_returned\n"
        "ADAMS,MAILIN,DEM,10,9\n",
        encoding="utf-8",
    )
    res_c = mail_pa.build_pa_mail(
        tmp_path / "data_c",
        local_csv_dir=local_csvs,
        include_dos_bulk=False,
        offline=True,
    )
    assert "companions_local" in res_c.artifacts["pa_sure_mail_summary"].parts
    odcs_c = json.loads(res_c.odcs_contracts["pa_sure_mail_summary"].read_text(encoding="utf-8"))
    assert not any(t.startswith("tier:") for t in odcs_c["tags"])
    cprops = {(cp["vendor"], cp["property"]): cp["value"] for cp in odcs_c["customProperties"]}
    assert cprops[("eavs", "tier")] == "C"
    assert any(
        cp["vendor"] == "eavs" and cp["property"] == "tier" and cp["value"] == "C"
        for cp in odcs_c["customProperties"]
    )
    assert_odcs_arrow_parity(res_c.artifacts["pa_sure_mail_summary"], odcs_c)

    # Fail-closed offline on empty data_dir
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        mail_pa.build_pa_mail(tmp_path / "empty_pa", offline=True)


# ---------------------------------------------------------------------------
# 5. Utah (`mail_ut.py`)
# ---------------------------------------------------------------------------


def test_ut_master_keeps_grand_county_and_drops_totals(tmp_path: Path) -> None:
    path = tmp_path / "G24.csv"
    path.write_text(
        "COUNTY,Active voters,Counted (Mail / Drop Box)\n"
        "Garfield,3000,2500\nGrand,6000,4000\nGrand Total,9000,6500\nStatewide,9000,6500\n",
        encoding="utf-8",
    )
    rows = mail_ut.parse_ut_master_aggregated(path)
    assert rows["county_fips_2022"].tolist() == ["49017", "49019"]
    assert rows["counted_mail_dropbox"].tolist() == [2500, 4000]


def test_ut_29_counties_master_and_pii_stream_immediate_shredding(tmp_path: Path) -> None:
    assert len(mail_ut.UT_COUNTY_NAME_TO_FIPS) == 29
    assert mail_ut.map_ut_county_to_fips("Salt Lake County") == "49035"
    assert mail_ut.map_ut_county_to_fips("Box Elder") == "49003"
    with pytest.raises(ValueError, match="Unmatched Utah county"):
        mail_ut.map_ut_county_to_fips("Deseret")

    master_xlsx = _xlsx_bytes(
        {
            "Disclaimer": [["1. Data from standardized canvass."]],
            "P26": [
                [
                    "COUNTY",
                    "Voter\nTurnout",
                    "Active\nvoters",
                    "Counted\n(Mail / Drop Box) ",
                    "Counted In-person Early Voting",
                    "Counted\nIn-person",
                    "Disability ballots returned electronically",
                    "Returned electronically\n(UOCAVA)",
                    "Counted\n(Provisional)",
                    "Total ballots\ncounted",
                    "Total signature\ndoes not match",
                    "Total not cured",
                    "Total returned after the received-by deadline",
                    "Total provisional same-day registration",
                ],
                [
                    "Salt Lake",
                    0.55,
                    600000,
                    300000,
                    12000,
                    15000,
                    45,
                    500,
                    2455,
                    330000,
                    1200,
                    350,
                    400,
                    900,
                ],
                [
                    "Statewide",
                    0.55,
                    600000,
                    300000,
                    12000,
                    15000,
                    45,
                    500,
                    2455,
                    330000,
                    1200,
                    350,
                    400,
                    900,
                ],
            ],
            "G24": [
                [
                    "COUNTY",
                    "Voter Turnout",
                    "Active voters",
                    "Counted (Mail / Drop Box) ",
                    "Counted In-person",
                    "Number returned electronically (UOCAVA)",
                    "Counted (Provisional)",
                    "Total ballots counted",
                    "Total signature does not match",
                    "Total not cured",
                    "Total returned after the postmark deadline",
                    "Already Voted 4D",
                    "Total provisional same-day registration",
                ],
                ["Beaver", 0.857, 3793, 3028, 123, 5, 96, 3252, 35, 12, 8, 1, 40],
                ["Statewide", 0.857, 3793, 3028, 123, 5, 96, 3252, 35, 12, 8, 1, 40],
            ],
        }
    )

    nvra_removed_csv = (
        "Privacy Status,Last Name,First Name,Middle Name,Suffix,Address,County\r\n"
        "Public,DOE,JANE,A,,123 MAIN ST,Salt Lake\r\n"
        "Public,SMITH,JOHN,,,456 OAK AVE,Salt Lake\r\n"
        "Withheld,REDACTED,REDACTED,,,REDACTED,Beaver\r\n"
        "Public,STATE,OFFICE,,,CAPITOL,State Elections\r\n"
    )
    nvra_sent_csv = (
        "lastname,firstname,middlename,suffix,county,address,city,state,zip,sent_date\r\n"
        "ROE,ALICE,,,Utah,789 ELM ST,Provo,UT,84601,2026-10-15\r\n"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == mail_ut.UT_MASTER_AGG_URL:
            return httpx.Response(200, content=master_xlsx)
        if url == mail_ut.UT_NVRA_INDEX_URL:
            html = (
                '<a href="https://vote.utah.gov/wp-content/uploads/2026/12/'
                'voters_removed_public_Nov2026.csv">removed</a>'
                '<a href="https://vote.utah.gov/wp-content/uploads/2026/11/'
                'confirmations_sent_public_Oct2026.csv">sent</a>'
            )
            return httpx.Response(200, text=html)
        if "voters_removed_public_Nov2026.csv" in url:
            return httpx.Response(200, text=nvra_removed_csv)
        if "confirmations_sent_public_Oct2026.csv" in url:
            return httpx.Response(200, text=nvra_sent_csv)
        return httpx.Response(404)

    data_dir = tmp_path / "data"
    hook_calls: list[dict[str, Any]] = []
    res = mail_ut.build_ut_mail(
        data_dir,
        shred_downloaded_raw=True,
        row_hook=lambda _raw, meta: hook_calls.append(meta),
        transport=httpx.MockTransport(handler),
    )

    assert len(hook_calls) == 5
    assert len(res.shredded_raw_files) == 2

    # CRITICAL PII SHREDDING CHECK: ZERO transient PII CSVs remain on disk!
    transient_dir = res.paths_tier_c.raw_dir / "nvra_transient"
    remaining_pii = list(transient_dir.glob("*")) if transient_dir.is_dir() else []
    assert remaining_pii == [], f"Raw UT PII files were NOT shredded: {remaining_pii}"

    # Strict Tier isolation
    assert "companions" in res.artifacts["ut_master_aggregated"].parts
    assert "companions_local" not in res.artifacts["ut_master_aggregated"].parts
    assert "companions_local" in res.artifacts["ut_nvra_monthly_county"].parts

    _assert_all_odcs_parity(res.artifacts, res.odcs_contracts, mail_ut.DATASET_SPECS)

    # Verify PII-free NVRA county aggregation & receipt metadata
    nvra_df = pd.read_parquet(res.artifacts["ut_nvra_monthly_county"])
    forbidden_cols = {"last name", "first name", "address", "lastname", "firstname", "zip"}
    assert forbidden_cols.isdisjoint({c.lower() for c in nvra_df.columns})
    sl_row = nvra_df[nvra_df["county_fips_2022"] == "49035"].iloc[0]
    assert int(sl_row["record_count"]) == 2
    assert int(sl_row["Year"]) == 2026 and int(sl_row["report_month"]) == 11

    rec = json.loads(res.receipts["ut_nvra_monthly_county"].read_text(encoding="utf-8"))
    assert rec["extra_meta"]["shredded_raw_files"] is True
    assert len(rec["raw_sha256"]) == 2

    # Verify local CSV shredding directly with explicit allowed_root containment
    raw_allowed = tmp_path / "raw_allowed"
    raw_allowed.mkdir()
    local_pii = raw_allowed / "voters_removed_public_Oct2026.csv"
    local_pii.write_text(nvra_removed_csv, encoding="utf-8")
    _, local_sha = mail_ut.stream_aggregate_ut_nvra_csv(
        local_pii, shred_after_read=True, allowed_root=raw_allowed
    )
    assert len(local_sha) == 64
    assert not local_pii.exists(), "Local raw PII CSV inside allowed_root must be shredded!"

    # Adversarial: caller-supplied CSV outside raw_dir is preserved by default and refused on shred
    caller_csv = tmp_path / "voters_removed_public_Sep2026.csv"
    caller_csv.write_text(nvra_removed_csv, encoding="utf-8")
    _, keep_sha = mail_ut.stream_aggregate_ut_nvra_csv(caller_csv)
    assert len(keep_sha) == 64 and caller_csv.exists()
    with pytest.raises(ValueError, match="allowed_root is required"):
        mail_ut.stream_aggregate_ut_nvra_csv(caller_csv, shred_after_read=True)
    assert caller_csv.exists()
    with pytest.raises(ValueError, match="outside allowed_root"):
        mail_ut.stream_aggregate_ut_nvra_csv(
            caller_csv, shred_after_read=True, allowed_root=raw_allowed
        )
    assert caller_csv.exists()
    res_local_keep = mail_ut.build_ut_mail(
        data_dir / "local_keep", include_master=False, nvra_local_csvs=[caller_csv]
    )
    assert res_local_keep.shredded_raw_files == ()
    assert caller_csv.exists(), "Caller-supplied CSV outside raw_dir must NOT be deleted!"
    with pytest.raises(ValueError, match="outside allowed_root"):
        mail_ut.build_ut_mail(
            data_dir / "local_refuse",
            include_master=False,
            nvra_local_csvs=[caller_csv],
            shred_local_raw=True,
        )
    assert caller_csv.exists(), "Out-of-root caller CSV must survive refused shred_local_raw=True!"

    # Offline reload MUST verify & reuse receipt-backed Tier C Parquet even after raw PII shred!
    res_offline = mail_ut.build_ut_mail(data_dir, offline=True)
    assert res_offline.row_counts == res.row_counts

    # Verify UT rate parser never inflates < 1% or 1.0% strings by 100x
    assert pytest.approx(mail_ut._to_unit_rate("0.26%"), rel=1e-6) == 0.0026
    assert pytest.approx(mail_ut._to_unit_rate("1.0%"), rel=1e-6) == 0.01
    assert pytest.approx(mail_ut._to_unit_rate(0.26, is_percent_points=True), rel=1e-6) == 0.0026

    # Fail-closed offline when neither Master cache nor Tier C receipt exists
    with pytest.raises(FileNotFoundError):
        mail_ut.build_ut_mail(tmp_path / "empty_ut", offline=True)


def test_ca_live_votecal_loop_routes_historical_vbm_statistics(tmp_path: Path) -> None:
    """P2 regression: live VoteCal crawl routes vbm_statistics workbooks to historical parser."""
    hist_xlsx = _xlsx_bytes(
        {
            "2024": [
                ["County", "Ballots", "Ballots", "Returned "],
                [None, "Issued", "Voted & Counted", "Not Counted"],
                [None, "2024-11-05", "2024-11-05", "2024-11-05"],
                ["Alameda", 950, 600, 12],
                ["Total*", 950, 600, 12],
            ]
        }
    )
    rej_xlsx = _xlsx_bytes(
        {
            "Final RRR": [
                [
                    "Jurisdiction",
                    "Total VBM Ballots Issued",
                    "Total VBM Ballots Returned",
                    "Total VBM Ballots Accepted",
                    "Total VBM Ballots Rejected",
                ],
                ["Alameda", 1000, 600, 580, 20],
                ["Total", 1000, 600, 580, 20],
            ]
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == mail_ca.CA_VOTECAL_INDEX_URL:
            html = (
                '<a href="https://elections.cdn.sos.ca.gov/vbm/ca_vbm_statistics_2003_2026.xlsx">h</a>'
                '<a href="https://elections.cdn.sos.ca.gov/vbm/2024_general.xlsx">r</a>'
            )
            return httpx.Response(200, text=html)
        if "ca_vbm_statistics_2003_2026.xlsx" in url:
            return httpx.Response(200, content=hist_xlsx)
        if "2024_general.xlsx" in url:
            return httpx.Response(200, content=rej_xlsx)
        return httpx.Response(404)

    res = mail_ca.build_ca_mail(
        tmp_path / "data_live_votecal",
        include_nvra=False,
        include_ror=False,
        include_sov=False,
        include_enr=False,
        include_ceda=False,
        transport=httpx.MockTransport(handler),
    )
    assert res.row_counts["ca_votecal_vbm_rejections"] == 1
    assert res.row_counts["ca_vbm_historical_stats"] == 1
    _assert_all_odcs_parity(res.artifacts, res.odcs_contracts, mail_ca.DATASET_SPECS)


# ---------------------------------------------------------------------------
# Optional real-harvest smoke check (gated strictly via EAVS_HARVEST_DIR env)
# ---------------------------------------------------------------------------


@pytest.mark.real_data
def test_optional_real_harvest_parsers_if_env_configured() -> None:
    """Validate parsers against staged browser harvest files when `EAVS_HARVEST_DIR` is set."""
    root_env = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not root_env:
        pytest.skip("Set EAVS_HARVEST_DIR to run optional real-harvest smoke checks.")
    root = Path(root_env)
    if not root.is_dir():
        pytest.skip(f"EAVS_HARVEST_DIR does not exist: {root}")

    ca_dir = root / "ca_votecal"
    if ca_dir.is_dir():
        for wb in sorted(ca_dir.glob("*.xl*")):
            if "vbm_statistics" in wb.name:
                df = mail_ca.parse_ca_vbm_historical_workbook(wb)
            else:
                df = mail_ca.parse_ca_votecal_workbook(wb)
            assert not df.empty
            assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=wb.name)

    nv_vivid = root / "nv_vivid"
    if (nv_vivid / "ballot-seed.json").is_file():
        df = mail_nv.parse_nv_vivid_ballot_seed(
            json.loads((nv_vivid / "ballot-seed.json").read_text(encoding="utf-8"))
        )
        assert len(df) == 17
        assert "32510" in set(df["county_fips_2022"].tolist())

    nv_vr = root / "nv_vr_2026"
    if nv_vr.is_dir():
        for wb in sorted(nv_vr.glob("*.xlsx")):
            ad_df, split_df = mail_nv.parse_nv_vr_2026_workbook(wb)
            assert not ad_df.empty and not split_df.empty
