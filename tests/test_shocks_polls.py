"""Offline MockTransport tests for Wave 2B (OpenFEMA bulk, NOAA, PublicI, Registry, USPS SPM)."""

from __future__ import annotations

from datetime import date
import gzip
import io
import json
from pathlib import Path
from urllib import parse
import uuid
import zipfile

import httpx
import openpyxl
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from census_context.openfema import (
    _OPENFEMA_BULK_SCHEMA,
    fetch_openfema_bulk_parquet,
    join_openfema_to_eavs,
)
from companions.common import (
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    receipt_path_for,
)
from companions.odcs import (
    DatasetSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from companions.shocks_polls import noaa_storms, polling_registry_30, publici_polling
from companions.shocks_polls.noaa_storms import (
    NOAA_SHOCKS_PARQUET_NAME,
    NWS_CROSSWALK_PARQUET_NAME,
    fetch_noaa_storm_shocks,
    parse_noaa_damage_usd,
    select_latest_noaa_storm_files,
)
from companions.shocks_polls.polling_registry_30 import (
    POLLING_FEED_BY_ID,
    POLLING_FEED_REGISTRY,
    POLLING_REGISTRY_PARQUET_NAME,
    USPS_SPM_ENDPOINT,
    USPS_SPM_PARQUET_NAME,
    PollingFeedSpec,
    UspsSpmGeoTarget,
    fetch_polling_registry,
    fetch_single_polling_feed,
    fetch_usps_spm_election_mail,
    lookup_usps_area_district_by_zip5,
    pre_election_usps_weeks,
)
from companions.shocks_polls.publici_polling import (
    PUBLICI_EXPECTED_COLUMNS,
    PUBLICI_PANEL_PARQUET_NAME,
    PUBLICI_SITES_PARQUET_NAME,
    fetch_publici_polling_places,
    is_publici_output_csv_path,
    parse_us_address_parts,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_xlsx_bytes(rows: list[list[object]], sheet_title: str = "Sheet1") -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = sheet_title
    for row in rows:
        ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. R1 Metadata, Registry Integrity & Hygiene Tests
# ---------------------------------------------------------------------------


def test_r1_module_declarations_and_registry_integrity() -> None:
    for mod in (noaa_storms, publici_polling, polling_registry_30):
        assert isinstance(mod.CONNECTOR_NAME, str) and mod.CONNECTOR_NAME
        assert mod.CONNECTOR_TIER in {"A", "B", "C"}
        assert mod.ENTITY_GRAIN in {
            "voter_aggregate",
            "public_facility",
            "election_office",
            "public_official",
        }
        assert isinstance(mod.DATASET_SPECS, dict) and mod.DATASET_SPECS
        for spec_key, spec in mod.DATASET_SPECS.items():
            assert isinstance(spec, DatasetSpec), f"{mod.__name__}.{spec_key} not a DatasetSpec"

    # Registry covers 35+ live zero-WAF feeds across all 5 protocol drivers.
    assert len(POLLING_FEED_REGISTRY) >= 35
    ids = [f.feed_id for f in POLLING_FEED_REGISTRY]
    assert len(ids) == len(set(ids)), "Duplicate feed_id in POLLING_FEED_REGISTRY"

    drivers_present = {f.driver for f in POLLING_FEED_REGISTRY}
    assert drivers_present == {
        "arcgis",
        "socrata",
        "carto_csv",
        "kml_xml",
        "csv_or_excel_calamine",
    }

    statewide_states = {f.state_abbr for f in POLLING_FEED_REGISTRY if f.scope == "statewide"}
    assert {"AK", "DC", "DE", "IA", "MD", "NC", "SC", "TN", "VA"}.issubset(statewide_states)

    for feed in POLLING_FEED_REGISTRY:
        assert_tier_a_url_safe(feed.url)
        assert feed.site_type in {"election_day", "early_voting", "drop_box", "vote_center"}
        if feed.county_fips_2022 is not None:
            assert len(feed.county_fips_2022) == 5 and feed.county_fips_2022.isdigit()


def test_r1_no_hardcoded_home_paths_in_owned_files() -> None:
    owned = (
        REPO_ROOT / "census_context" / "openfema.py",
        REPO_ROOT / "companions" / "shocks_polls" / "noaa_storms.py",
        REPO_ROOT / "companions" / "shocks_polls" / "publici_polling.py",
        REPO_ROOT / "companions" / "shocks_polls" / "polling_registry_30.py",
        REPO_ROOT / "tests" / "test_shocks_polls.py",
    )
    bad_tokens = ("/" + "Users/", "/" + "home/", ".gem" + "ini/")
    for path in owned:
        text = path.read_text(encoding="utf-8")
        for line_no, line in enumerate(text.splitlines(), start=1):
            for tok in bad_tokens:
                assert tok not in line, (
                    f"Hardcoded local path token {tok!r} at {path.name}:{line_no}"
                )


# ---------------------------------------------------------------------------
# 2. OpenFEMA Bulk Parquet 2004-2026 Extension
# ---------------------------------------------------------------------------


def _build_synthetic_openfema_bulk_parquet_bytes() -> bytes:
    uid_dup = uuid.uuid4().bytes
    records = [
        # 2004 hurricane in FL inside pre-election window (2004-11-02 - 95d = 2004-07-30)
        {
            "id": uuid.uuid4().bytes,
            "disasterNumber": 1539,
            "femaDeclarationString": "DR-1539-FL",
            "state": "FL",
            "fipsStateCode": "12",
            "fipsCountyCode": "086",
            "declarationType": "DR",
            "incidentType": "Hurricane",
            "incidentBeginDate": date(2004, 8, 13),
            "incidentEndDate": date(2004, 8, 30),
            "declarationDate": date(2004, 8, 13),
            "designatedArea": "Miami-Dade (County)",
        },
        # 2024 CT legacy county FIPS 09009 (New Haven) — must preserve county_fips_2020
        {
            "id": uid_dup,
            "disasterNumber": 4820,
            "femaDeclarationString": "DR-4820-CT",
            "state": "CT",
            "fipsStateCode": "09",
            "fipsCountyCode": "009",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": date(2024, 8, 18),
            "incidentEndDate": date(2024, 8, 19),
            "declarationDate": date(2024, 9, 20),
            "designatedArea": "New Haven (County)",
        },
        # Duplicate binary UUID id in 2024 — must deduplicate
        {
            "id": uid_dup,
            "disasterNumber": 4820,
            "femaDeclarationString": "DR-4820-CT",
            "state": "CT",
            "fipsStateCode": "09",
            "fipsCountyCode": "009",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": date(2024, 8, 18),
            "incidentEndDate": date(2024, 8, 19),
            "declarationDate": date(2024, 9, 20),
            "designatedArea": "New Haven (County)",
        },
        # 2024 genuine Statewide 000 declaration
        {
            "id": uuid.uuid4().bytes,
            "disasterNumber": 4830,
            "femaDeclarationString": "DR-4830-FL",
            "state": "FL",
            "fipsStateCode": "12",
            "fipsCountyCode": "000",
            "declarationType": "DR",
            "incidentType": "Hurricane",
            "incidentBeginDate": date(2024, 10, 5),
            "incidentEndDate": date(2024, 10, 12),
            "declarationDate": date(2024, 10, 11),
            "designatedArea": "Statewide",
        },
        # 2024 tribal/non-county 000 declaration (NOT Statewide!)
        {
            "id": uuid.uuid4().bytes,
            "disasterNumber": 4847,
            "femaDeclarationString": "DR-4847-MT",
            "state": "MT",
            "fipsStateCode": "30",
            "fipsCountyCode": "000",
            "declarationType": "DR",
            "incidentType": "Flood",
            "incidentBeginDate": date(2024, 9, 10),
            "incidentEndDate": date(2024, 9, 12),
            "declarationDate": date(2024, 10, 1),
            "designatedArea": "Crow Indian Reservation",
        },
        # 2024 Fire Management (FM) — excluded when declaration_types=("DR",)
        {
            "id": uuid.uuid4().bytes,
            "disasterNumber": 5542,
            "femaDeclarationString": "FM-5542-CT",
            "state": "CT",
            "fipsStateCode": "09",
            "fipsCountyCode": "009",
            "declarationType": "FM",
            "incidentType": "Fire",
            "incidentBeginDate": date(2024, 10, 21),
            "incidentEndDate": None,
            "declarationDate": date(2024, 10, 24),
            "designatedArea": "New Haven County",
        },
        # Post-election 2024-11-10 — excluded from 2024 pre-election window
        {
            "id": uuid.uuid4().bytes,
            "disasterNumber": 4899,
            "femaDeclarationString": "DR-4899-CA",
            "state": "CA",
            "fipsStateCode": "06",
            "fipsCountyCode": "037",
            "declarationType": "DR",
            "incidentType": "Fire",
            "incidentBeginDate": date(2024, 11, 10),
            "incidentEndDate": date(2024, 11, 15),
            "declarationDate": date(2024, 11, 16),
            "designatedArea": "Los Angeles (County)",
        },
        # 2026 cycle disaster inside 95d pre-election window (2026-11-03)
        {
            "id": uuid.uuid4().bytes,
            "disasterNumber": 4910,
            "femaDeclarationString": "DR-4910-NC",
            "state": "NC",
            "fipsStateCode": "37",
            "fipsCountyCode": "021",
            "declarationType": "DR",
            "incidentType": "Flood",
            "incidentBeginDate": date(2026, 9, 25),
            "incidentEndDate": date(2026, 9, 28),
            "declarationDate": date(2026, 10, 2),
            "designatedArea": "Buncombe (County)",
        },
    ]

    schema = pa.schema(
        [
            ("id", pa.binary(16)),
            ("disasterNumber", pa.int32()),
            ("femaDeclarationString", pa.string()),
            ("state", pa.string()),
            ("fipsStateCode", pa.string()),
            ("fipsCountyCode", pa.string()),
            ("declarationType", pa.string()),
            ("incidentType", pa.string()),
            ("incidentBeginDate", pa.date32()),
            ("incidentEndDate", pa.date32()),
            ("declarationDate", pa.date32()),
            ("designatedArea", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(records, schema=schema)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def test_openfema_bulk_parquet_2004_2026_ct_statewide_tribal_and_offline(tmp_path: Path) -> None:
    pq_bytes = _build_synthetic_openfema_bulk_parquet_bytes()
    hits = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        hits["count"] += 1
        return httpx.Response(200, content=pq_bytes)

    raw_pq = tmp_path / "raw" / "DisasterDeclarationsSummaries.parquet"
    out_pq = tmp_path / "ext" / "openfema_bulk_2004_2026.parquet"
    df = fetch_openfema_bulk_parquet(
        years=(2004, 2024, 2026),
        days_before=95,
        declaration_types=("DR",),
        url="https://fema.mock.test/api/open/v2/DisasterDeclarationsSummaries.parquet",
        raw_parquet_path=raw_pq,
        out_path=out_pq,
        transport=httpx.MockTransport(handler),
    )

    assert hits["count"] == 1
    assert out_pq.is_file()
    assert list(df.columns) == [c for c, _ in _OPENFEMA_BULK_SCHEMA]
    assert (
        len(df) == 5
    )  # 2004 FL + 2024 CT (deduped) + 2024 FL statewide + 2024 MT tribal + 2026 NC
    assert sorted(df["Year"].unique().tolist()) == [2004, 2024, 2026]

    ct_row = df[df["state_abbr"] == "CT"].iloc[0]
    assert ct_row["county_fips_2020"] == "09009"
    assert bool(ct_row["is_statewide_declaration"]) is False
    assert bool(ct_row["is_tribal_noncounty_declaration"]) is False
    assert int(ct_row["days_before_election"]) == (date(2024, 11, 5) - date(2024, 8, 18)).days

    sw_row = df[(df["Year"] == 2024) & (df["state_abbr"] == "FL")].iloc[0]
    assert pd.isna(sw_row["county_fips_2020"])
    assert bool(sw_row["is_statewide_declaration"]) is True
    assert bool(sw_row["is_tribal_noncounty_declaration"]) is False

    tribal_row = df[df["state_abbr"] == "MT"].iloc[0]
    assert pd.isna(tribal_row["county_fips_2020"])
    assert bool(tribal_row["is_statewide_declaration"]) is False
    assert bool(tribal_row["is_tribal_noncounty_declaration"]) is True

    # Seamless join onto eavs_geo_bridge for 2024 (CT legacy + FL statewide + MT tribal)
    bridge = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "Jurisdiction_Name": "NEW HAVEN",
                "county_fips_2020": "09009",
                "geo_resolution": "municipality_single_county",
            },
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "Jurisdiction_Name": "LEON",
                "county_fips_2020": "12073",
                "geo_resolution": "county",
            },
            {
                "Year": 2024,
                "State_Abbr": "FL",
                "Jurisdiction_Name": "MIAMI-DADE",
                "county_fips_2020": "12086",
                "geo_resolution": "county",
            },
            {
                "Year": 2024,
                "State_Abbr": "MT",
                "Jurisdiction_Name": "BIG HORN",
                "county_fips_2020": "30003",
                "geo_resolution": "county",
            },
        ]
    )
    joined = join_openfema_to_eavs(df, bridge, year=2024, days_before=95).set_index(
        "Jurisdiction_Name"
    )
    assert bool(joined.loc["NEW HAVEN", "has_pre_election_dr"]) is True
    assert bool(joined.loc["LEON", "has_statewide_declaration"]) is True
    assert bool(joined.loc["LEON", "has_pre_election_dr"]) is True
    assert bool(joined.loc["BIG HORN", "has_pre_election_dr"]) is False
    assert bool(joined.loc["BIG HORN", "state_has_tribal_noncounty_declaration"]) is True

    # Regression (R2 P2): with days_before=None on multi-cycle bulk df, 2004 FL Miami-Dade
    # DR-1539-FL must NOT leak into 2024 Miami-Dade (only 2024 FL Statewide DR-4830-FL applies).
    joined_no_win = join_openfema_to_eavs(df, bridge, year=2024, days_before=None).set_index(
        "Jurisdiction_Name"
    )
    assert int(joined_no_win.loc["MIAMI-DADE", "dr_count"]) == 1
    assert joined_no_win.loc["MIAMI-DADE", "disaster_numbers"] == "DR-4830-FL"
    assert "DR-1539-FL" not in str(joined_no_win.loc["MIAMI-DADE", "disaster_numbers"])

    # Offline reuse makes zero HTTP requests
    def fail_handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Network must not be called in offline mode")

    df_off = fetch_openfema_bulk_parquet(
        years=(2004, 2024, 2026),
        raw_parquet_path=raw_pq,
        offline=True,
        transport=httpx.MockTransport(fail_handler),
    )
    assert len(df_off) == len(df)

    # Conflicting offline + refresh raises ValueError
    with pytest.raises(ValueError, match="Conflicting flags"):
        fetch_openfema_bulk_parquet(
            years=(2024,), raw_parquet_path=raw_pq, offline=True, refresh=True
        )

    # Non-Parquet HTML response fails closed
    bad_transport = httpx.MockTransport(lambda req: httpx.Response(200, text="<html>Error</html>"))
    with pytest.raises(ValueError, match="Expected Parquet PAR1"):
        fetch_openfema_bulk_parquet(
            years=(2024,),
            url="https://fema.mock.test/bad.parquet",
            transport=bad_transport,
        )

    # ODCS Arrow parity on bulk output Parquet
    bulk_spec = DatasetSpec(
        dataset_id="census_context_openfema_bulk",
        table_name="openfema_bulk_2004_2026",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        physical_name=out_pq.name,
    )
    contract = build_odcs_contract_from_parquet(out_pq, bulk_spec)
    assert_odcs_arrow_parity(out_pq, contract)


# ---------------------------------------------------------------------------
# 3. NOAA Storm Events + NWS ZoneCounty Crosswalk (Tier C stream-and-shred)
# ---------------------------------------------------------------------------


def test_noaa_select_latest_and_damage_parser() -> None:
    html = """
    <a href="StormEvents_details-ftp_v1.0_d2024_c20260101.csv.gz">old</a>
    <a href="StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz">new</a>
    <a href="StormEvents_details-ftp_v1.0_d2020_c20250501.csv.gz">2020</a>
    """
    picked = select_latest_noaa_storm_files(html, years=(2020, 2024))
    assert picked == {
        2020: "StormEvents_details-ftp_v1.0_d2020_c20250501.csv.gz",
        2024: "StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz",
    }
    with pytest.raises(ValueError, match="missing details"):
        select_latest_noaa_storm_files(html, years=(2024, 2026))

    assert parse_noaa_damage_usd("5.00K") == pytest.approx(5_000.0)
    assert parse_noaa_damage_usd("1.25M") == pytest.approx(1_250_000.0)
    assert parse_noaa_damage_usd("0.5B") == pytest.approx(500_000_000.0)
    assert parse_noaa_damage_usd("0.00K") == 0.0
    assert parse_noaa_damage_usd("") == 0.0


def test_noaa_storm_events_zone_resolution_shredding_offline_and_odcs(tmp_path: Path) -> None:
    dbx_text = "\n".join(
        [
            "NM|201|ABQ|Northwest Plateau|NM201|McKinley|35031|M|nw|36.4270|-108.4064",
            "NM|201|ABQ|Northwest Plateau|NM201|San Juan|35045|M|nw|36.4270|-108.4064",
            "CT|001|ALY|Northern Litchfield|CT001|Litchfield|09005|E|nn|41.8851|-73.2502",
        ]
    )
    index_html = (
        '<a href="StormEvents_details-ftp_v1.0_d2024_c20260110.csv.gz">old</a>'
        '<a href="StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz">latest</a>'
    )
    csv_header = (
        "BEGIN_YEARMONTH,BEGIN_DAY,END_YEARMONTH,END_DAY,STATE,STATE_FIPS,YEAR,"
        "EVENT_TYPE,CZ_TYPE,CZ_FIPS,INJURIES_DIRECT,INJURIES_INDIRECT,"
        "DEATHS_DIRECT,DEATHS_INDIRECT,DAMAGE_PROPERTY,DAMAGE_CROPS\n"
    )
    csv_body = "\n".join(
        [
            # 1. Direct county CZ_TYPE='C' inside window (2024-10-10)
            "202410,10,202410,10,FLORIDA,12,2024,Hurricane,C,86,2,1,1,0,2.50M,10.00K",
            # 2. Forecast zone CZ_TYPE='Z' (NM201 -> 35031 + 35045) ON Election Day 2024-11-05
            "202411,5,202411,5,NEW MEXICO,35,2024,Winter Storm,Z,201,1,0,0,0,50.00K,0.00K",
            # 3. Forecast zone CZ_TYPE='Z' legacy CT (CT001 -> 09005) inside window
            "202410,20,202410,20,CONNECTICUT,9,2024,High Wind,Z,1,0,0,0,0,5.00K,0.00K",
            # 4. Unresolved marine/offshore zone (not in dbx)
            "202410,15,202410,15,FLORIDA,12,2024,Waterspout,Z,999,0,0,0,0,0.00K,0.00K",
            # 5. Outside window (January 2024) — must be filtered out
            "202401,15,202401,15,FLORIDA,12,2024,Tornado,C,86,5,0,0,0,1.00M,0.00K",
        ]
    )
    gz_bytes = gzip.compress((csv_header + csv_body + "\n").encode("utf-8"))
    requested_urls: list[str] = []
    gz_attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if url.endswith("bp16ap26.dbx"):
            return httpx.Response(200, text=dbx_text)
        if url.endswith("/csvfiles/"):
            return httpx.Response(200, text=index_html)
        if url.endswith("StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz"):
            gz_attempts["count"] += 1
            if gz_attempts["count"] == 1:
                raise httpx.RemoteProtocolError("Simulated keep-alive disconnect")
            return httpx.Response(200, content=gz_bytes)
        raise AssertionError(f"Unexpected URL requested: {url}")

    df, pq_path, rec_path = fetch_noaa_storm_shocks(
        years=(2024,),
        data_dir=tmp_path,
        days_before=35,
        days_after=10,
        index_url="https://ncei.mock.test/csvfiles/",
        crosswalk_url="https://nws.mock.test/bp16ap26.dbx",
        shred_raw=True,
        min_free_gib=0.0,
        transport=httpx.MockTransport(handler),
    )

    # Confirm retry succeeded after transient RemoteProtocolError, latest selected & shredded!
    assert gz_attempts["count"] == 2
    assert any(u.endswith("c20261119.csv.gz") for u in requested_urls)
    assert not any(u.endswith("c20260110.csv.gz") for u in requested_urls)
    raw_c_dir = tmp_path / "raw" / "companions_local" / "shocks_polls" / "noaa_storms"
    assert list(raw_c_dir.glob("*.csv.gz")) == []

    assert pq_path.name == NOAA_SHOCKS_PARQUET_NAME
    assert rec_path == receipt_path_for(pq_path)
    receipt = json.loads(rec_path.read_text(encoding="utf-8"))
    assert "StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz" in receipt["raw_sha256"]
    assert receipt["extra_meta"]["zone_resolved_rows"] == 2
    assert receipt["extra_meta"]["zone_unresolved_rows"] == 1

    # Verify 4 counties: FL 12086 (direct C), NM 35031/35045 (1:N zone Z on E-Day), CT 09005
    by_fips = df.set_index("county_fips_2020")
    assert set(by_fips.index) == {"09005", "12086", "35031", "35045"}
    assert int(by_fips.loc["12086", "county_direct_event_count"]) == 1
    assert float(by_fips.loc["12086", "damage_property_usd"]) == pytest.approx(2_500_000.0)
    assert int(by_fips.loc["35031", "zone_resolved_event_count"]) == 1
    assert int(by_fips.loc["35031", "election_day_event_count"]) == 1
    assert int(by_fips.loc["35045", "zone_resolved_event_count"]) == 1
    assert int(by_fips.loc["09005", "zone_resolved_event_count"]) == 1

    # Offline receipt reuse succeeds with ZERO HTTP requests even after .csv.gz shredded!
    def fail_net(request: httpx.Request) -> httpx.Response:
        raise AssertionError("Offline NOAA mode attempted network call")

    df_off, _, _ = fetch_noaa_storm_shocks(
        years=(2024,),
        data_dir=tmp_path,
        offline=True,
        transport=httpx.MockTransport(fail_net),
    )
    assert len(df_off) == 4

    # ODCS Arrow parity on BOTH NWS crosswalk and NOAA county shocks Parquet
    xwalk_pq = (
        tmp_path
        / "external"
        / "companions"
        / "shocks_polls"
        / "noaa_storms"
        / NWS_CROSSWALK_PARQUET_NAME
    )
    assert_odcs_arrow_parity(
        xwalk_pq,
        build_odcs_contract_from_parquet(
            xwalk_pq, noaa_storms.DATASET_SPECS["nws_zone_county_crosswalk"]
        ),
    )
    assert_odcs_arrow_parity(
        pq_path,
        build_odcs_contract_from_parquet(
            pq_path, noaa_storms.DATASET_SPECS["noaa_storm_shocks_county"]
        ),
    )


# ---------------------------------------------------------------------------
# 4. PublicI Polling Places (2012-2020 output/-only filter + panel)
# ---------------------------------------------------------------------------


def test_publici_path_filter_and_address_parser() -> None:
    assert is_publici_output_csv_path(
        "us-polling-places-update-2020/data/alabama/output/Alabama_2020-11-03.csv"
    )
    assert not is_publici_output_csv_path(
        "us-polling-places-update-2020/data/alabama/input/raw_2020.tsv"
    )
    assert not is_publici_output_csv_path(
        "us-polling-places-update-2020/data/alabama/input/sneaky.csv"
    )
    assert not is_publici_output_csv_path("__MACOSX/data/alabama/output/._Alabama.csv")

    street, city, zip5 = parse_us_address_parts("2610 HIGHWAY 14 W, AUTAUGA, AL 36003-1234")
    assert (street, city, zip5) == ("2610 HIGHWAY 14 W", "AUTAUGA", "36003")
    assert parse_us_address_parts("400 ELM AVE, NEWARK NJ 07102") == (
        "400 ELM AVE",
        "NEWARK",
        "07102",
    )
    assert parse_us_address_parts("500 OAK RD") == ("500 OAK RD", None, None)
    assert parse_us_address_parts(", ,") == (None, None, None)


def test_publici_zip_ingestion_excludes_input_and_deduplicates_panel(tmp_path: Path) -> None:
    header = ",".join(PUBLICI_EXPECTED_COLUMNS) + "\n"
    al_csv = header + "\n".join(
        [
            (
                "2020-11-03,AL,AUTAUGA,AUTAUGA,county,P1,Precinct 1,10,election_day,"
                'CITY HALL,"100 MAIN ST, PRATTVILLE, AL 36067",,ORR,2020-10-21,'
            ),
            # Second precinct at the exact same physical building -> distinct_site_count stays 1!
            (
                "2020-11-03,AL,AUTAUGA,AUTAUGA,county,P2,Precinct 2,10,election_day,"
                'CITY HALL,"100 MAIN ST, PRATTVILLE, AL 36067",,ORR,2020-10-21,'
            ),
            (
                "2020-11-03,AL,AUTAUGA,AUTAUGA,county,P3,Precinct 3,11,election_day,"
                'FIRE STATION,"200 OAK RD, AUTAUGAVILLE, AL 36003",,ORR,2020-10-21,'
            ),
        ]
    )
    wi_csv = header + (
        "2016-11-08,WI,DANE,MADISON,municipality,W1,Ward 1,22,election_day,"
        'PUBLIC LIBRARY,"201 W MIFFLIN ST, MADISON, WI 53703",,SOS,2016-11-01,\n'
    )
    # Real-world MN/NJ pattern: blank jurisdiction & county_name must still be retained!
    mn_csv = header + (
        "2020-11-03,MN,,,precinct,P1,Minnehaha,30,election_day,"
        'MINNEHAHA REC,"400 LAKE ST, MINNEAPOLIS, MN 55406",,SOS,2020-10-15,\n'
    )
    # Poison files inside data/*/input/ — must NEVER be read or fail header checks!
    input_tsv = "totally\tbroken\traw\ttsv\twithout\tschema\n1\t2\t3\n"
    input_csv = "election_date,state,jurisdiction,name,address\n2020-11-03,ZZ,POISON,BAD,BAD\n"

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "us-polling-places-update-2020/data/alabama/output/Alabama_2020-11-03.csv", al_csv
        )
        zf.writestr(
            "us-polling-places-update-2020/data/wisconsin/output/Wisconsin_2016-11-08.csv", wi_csv
        )
        zf.writestr(
            "us-polling-places-update-2020/data/minnesota/output/Minnesota_2020-11-03.csv", mn_csv
        )
        zf.writestr("us-polling-places-update-2020/data/alabama/input/raw.tsv", input_tsv)
        zf.writestr("us-polling-places-update-2020/data/alabama/input/poison.csv", input_csv)
    zip_bytes = buf.getvalue()

    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=zip_bytes))
    sites_df, panel_df, paths = fetch_publici_polling_places(
        data_dir=tmp_path,
        url="https://github.mock.test/PublicI/us-polling-places/archive/update-2020.zip",
        transport=transport,
    )

    assert len(sites_df) == 5
    assert "ZZ" not in set(sites_df["State_Abbr"].tolist())
    assert "MN" in set(sites_df["State_Abbr"].tolist())
    mn_panel = panel_df[panel_df["State_Abbr"] == "MN"].iloc[0]
    assert mn_panel["jurisdiction_name"] == "(UNSPECIFIED_JURISDICTION)"
    assert int(mn_panel["distinct_site_count"]) == 1
    assert paths["sites_parquet"].name == PUBLICI_SITES_PARQUET_NAME
    assert paths["panel_parquet"].name == PUBLICI_PANEL_PARQUET_NAME

    assert_entity_grain_pii_clean(sites_df, entity_grain="public_facility")
    assert_entity_grain_pii_clean(panel_df, entity_grain="voter_aggregate")

    al_panel = panel_df[panel_df["State_Abbr"] == "AL"].iloc[0]
    assert int(al_panel["Year"]) == 2020
    assert int(al_panel["precinct_assignment_rows"]) == 3
    assert int(al_panel["distinct_site_count"]) == 2
    assert int(al_panel["distinct_precinct_count"]) == 3

    assert_odcs_arrow_parity(
        paths["sites_parquet"],
        build_odcs_contract_from_parquet(
            paths["sites_parquet"], publici_polling.DATASET_SPECS["publici_polling_sites"]
        ),
    )
    assert_odcs_arrow_parity(
        paths["panel_parquet"],
        build_odcs_contract_from_parquet(
            paths["panel_parquet"],
            publici_polling.DATASET_SPECS["publici_polling_jurisdiction_panel"],
        ),
    )


# ---------------------------------------------------------------------------
# 5. National Polling Registry (All 5 Drivers + Upstream Quirks) & USPS SPM
# ---------------------------------------------------------------------------


def test_polling_registry_all_five_drivers_quirks_pii_and_odcs(tmp_path: Path) -> None:
    # Build mock binary Excel workbooks strictly via openpyxl in tests (parsed via python_calamine!)
    md_xlsx_bytes = _make_xlsx_bytes(
        [
            ["POLL_PLACE_ID", "COUNTY_NAME", "POLL_NAME", "POLL_ADDRESS1", "CITY", "STATE", "ZIP"],
            [
                1001,
                "Allegany County",
                "ORLEANS VFD",
                "12210 ORLEANS RD",
                "LITTLE ORLEANS",
                "MD",
                21766,
            ],
        ],
        sheet_title="PREEX-007",
    )
    nc_ev_xlsx_bytes = _make_xlsx_bytes(
        [
            ["", "", "Early Voting Sites for the November 3, 2026 Election", "", ""],
            [
                "County",
                "Board of Elections Office",
                "",
                "Sites in Addition to County Board Office",
                "Dates",
            ],
            [
                "ALAMANCE",
                (
                    "*Instead of voting at the County Elections Office*\n"
                    "GRAHAM REC CENTER\n311 COLLEGE ST\nGRAHAM, NC 27253"
                ),
                "",
                "",
                "Oct 15-31",
            ],
            [
                "",
                "",
                "",
                "ELMIRA COMMUNITY CENTER\n810 WICKER ST\nBURLINGTON, NC 27217",
                "Oct 15-31",
            ],
        ],
        sheet_title="Early Voting Site List",
    )

    nc_utf16_tsv = (
        "election_dt\tcounty_name\tpolling_place_id\tpolling_place_name\t"
        "street_address\tcity\tstate\tzip\r\n"
        "11/03/2026\tALAMANCE\t1\tCIVITAN CLUB HOUSE\t"
        "3328 DOCTOR PICKETT RD\tBURLINGTON\tNC\t27215\r\n"
    ).encode("utf-16")

    # SC CSV has literal leading spaces after commas in header!
    sc_csv = (
        "County Code, County Name, Precinct Code, Precinct Name, "
        "Polling Location, Polling Location Address\r\n"
        "01,ABBEVILLE,001,Abbeville No. 1,Abbeville Civic Center,"
        '"100 COURT SQ, ABBEVILLE, SC 29620"\r\n'
    )

    philly_carto_csv = (
        "ward,division,placename,street_address,zip_code,accessibility_code,lon,lat\n"
        "01,01,SOUTH PHILLY REC,1200 MOORE ST,19148,F,-75.1652,39.9278\n"
    )

    ut_vc_kml = """<?xml version="1.0" encoding="UTF-8"?>
    <kml xmlns="http://www.opengis.net/kml/2.2">
      <Document>
        <name>Election Day Vote Centers</name>
        <Placemark>
          <name>Bluffdale City Hall</name>
          <ExtendedData>
            <Data name="address"><value>2222 W 14400 S</value></Data>
            <Data name="city"><value>Bluffdale</value></Data>
            <Data name="zip"><value>84065</value></Data>
          </ExtendedData>
          <Point><coordinates>-111.9489,40.4894,0</coordinates></Point>
        </Placemark>
      </Document>
    </kml>
    """
    ut_db_kml = """<?xml version="1.0" encoding="UTF-8"?>
    <kml xmlns="http://www.opengis.net/kml/2.2">
      <Document>
        <Placemark>
          <name>Alta Post Office</name>
          <ExtendedData>
            <Data name="Street"><value>10351 E Highway 210</value></Data>
            <Data name="City/State"><value>Alta, UT</value></Data>
          </ExtendedData>
        </Placemark>
      </Document>
    </kml>
    """

    selected_specs = [
        POLLING_FEED_BY_ID["ca_la_db"],  # arcgis + PC_BuldingAddress typo
        POLLING_FEED_BY_ID["oh_cuyahoga_ed"],  # arcgis + Creator/Editor PII stripped
        POLLING_FEED_BY_ID["tn_nashville_ed"],  # arcgis + \r\n trimmed + Email stripped
        POLLING_FEED_BY_ID["wa_king_db"],  # arcgis + \n in DRIVEUP
        POLLING_FEED_BY_ID["wi_milwaukee_ed"],  # arcgis + ADA fields
        POLLING_FEED_BY_ID["va_fairfax_ed"],  # arcgis + STREET_NUMBER + STREET_NAME concat
        POLLING_FEED_BY_ID["mi_detroit_ed"],  # arcgis + polygon centroid
        POLLING_FEED_BY_ID["la_ebr_ed"],  # socrata + GeoJSON point
        POLLING_FEED_BY_ID["pa_philly_ed"],  # carto_csv + ST_X/ST_Y
        POLLING_FEED_BY_ID["ut_saltlake_vc"],  # kml_xml + ExtendedData + Point coords
        POLLING_FEED_BY_ID["ut_saltlake_db"],  # kml_xml + City/State cleanup
        POLLING_FEED_BY_ID["nc_state_ed"],  # csv_or_excel_calamine: UTF-16 LE BOM + TAB
        POLLING_FEED_BY_ID["sc_state_ed"],  # csv_or_excel_calamine: leading-space headers
        POLLING_FEED_BY_ID["md_state_ed"],  # csv_or_excel_calamine: .xlsx via calamine
        # Test NC EV multi-line calamine parser using an .xlsx file_kind fixture
        PollingFeedSpec(
            feed_id="nc_state_ev",
            state_abbr="NC",
            county_fips_2022=None,
            jurisdiction_name="North Carolina Statewide",
            scope="statewide",
            site_type="early_voting",
            driver="csv_or_excel_calamine",
            url="https://s3.amazonaws.com/dl.ncsbe.gov/One-Stop_Early_Voting/2026/Early_Voting_Site_List_November_2026.xls",
            name_fields=("facility_name",),
            address_fields=("facility_street_address",),
            city_fields=("facility_city",),
            zip_fields=("facility_zip",),
            jurisdiction_fields=("county_name",),
            driver_options={"file_kind": "xlsx", "nc_ev_multiline": True},
        ),
    ]

    carto_sql_seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "Election_VBMLocations_Current_Public_View" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "PC_BuildingName": "Pasadena Library Drop Box",
                                "PC_BuldingAddress": "285 E Walnut St",
                                "PC_BuildingCity": "Pasadena",
                                "PC_BuildingZip": "91101",
                            },
                            "geometry": {"x": -118.1445, "y": 34.1511},
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "Polling_Locations_(ALL)_point" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "location_l": "INDEPENDENCE CIVIC CENTER",
                                "location00": "6363 SELIG DRIVE",
                                "city": "INDEPENDENCE",
                                "Creator": "jdoe@cuyahogacounty.us",
                                "Editor": "asmith@cuyahogacounty.us",
                            },
                            "geometry": {"x": -81.647, "y": 41.377},
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "Davidson_County_Voting_Locations_View" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "FacilityName": "Luton's United Methodist Church\r\n",
                                "Address": "8363 Old Springfield Pike",
                                "City": "Goodlettsville",
                                "ZipCode": 37072,
                                "Email": "staff.person@nashville.gov",
                            },
                            "geometry": {"x": -86.747, "y": 36.373},
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "BALLOT_DROPBOX_POINT_2759" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "NAME": "Redmond City Hall Ballot Drop Box",
                                "ADDRESS": "15670 NE 85th St",
                                "CITYZIP": "Redmond",
                                "ZIPCODE": "98052",
                                "DRIVEUP": "YES\n",
                            },
                            "geometry": {"x": -122.1302, "y": 47.6791},
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "election_wards/MapServer/0" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "POLLING_PL": "North Division High School",
                                "ADDRESS": "1011 W Center St",
                                "ACSBL_ENTR": (
                                    "The accessible entrance is the main building entrance"
                                ),
                            },
                            "geometry": {"x": -87.925, "y": 43.067},
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "ioennV6PpG5Xodq0" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "DESCRIPTION": "CUNNINGHAM PARK ES",
                                "STREET_NUMBER": "1001",
                                "STREET_NAME": "PARK ST., SE",
                                "CITY": "VIENNA",
                                "CREATED_USER": "gis_admin",
                            },
                            "geometry": {"x": -77.25, "y": 38.892},
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "Election_Precincts/FeatureServer/0" in u:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "polling_place_name": "New Canaan MBC",
                                "polling_place_address": "8946 Charlevoix St",
                                "polling_place_zip_code": "48214",
                            },
                            "geometry": {
                                "rings": [
                                    [
                                        [-82.98, 42.37],
                                        [-82.99, 42.37],
                                        [-82.99, 42.38],
                                        [-82.98, 42.38],
                                    ]
                                ]
                            },
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "9g8x-h7ij.json" in u:
            return httpx.Response(
                200,
                json=[
                    {
                        "location": "ALASKA STREET RECREATION CENTER",
                        "full_address": "3014 ALASKA ST",
                        "city": "BATON ROUGE",
                        "zip": "70802",
                        "the_geom": {"type": "Point", "coordinates": [-91.181, 30.422]},
                    }
                ],
            )
        if "phl.carto.com/api/v2/sql" in u:
            qs = parse.parse_qs(parse.urlparse(u).query)
            carto_sql_seen.extend(qs.get("q", []))
            return httpx.Response(200, text=philly_carto_csv)
        if "mid=1-ptFv1EJhPMwWyNDwWkxQC69OzK531o" in u:
            return httpx.Response(200, text=ut_vc_kml)
        if "mid=1HxvAsP99UDOX2yx5-JTI0XIC6MGorvGi" in u:
            return httpx.Response(200, text=ut_db_kml)
        if "polling_place_20261103.csv" in u:
            return httpx.Response(200, content=nc_utf16_tsv)
        if "ExportSearchResults" in u:
            return httpx.Response(200, text=sc_csv)
        if "PREEX-007" in u:
            return httpx.Response(200, content=md_xlsx_bytes)
        if "Early_Voting_Site_List_November_2026" in u:
            return httpx.Response(200, content=nc_ev_xlsx_bytes)
        raise AssertionError(f"Unhandled mock URL: {u}")

    df, pq_path, rec_path = fetch_polling_registry(
        feeds=selected_specs,
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
    )

    assert pq_path.name == POLLING_REGISTRY_PARQUET_NAME
    assert rec_path.is_file()
    assert len(df) == 16  # 14 single-row feeds + 2 rows from NC EV multi-line workbook

    # Verify PII hygiene: zero staff emails / Creator / Editor columns anywhere!
    assert_entity_grain_pii_clean(df, entity_grain="public_facility")
    low_cols = {c.lower() for c in df.columns}
    assert not (low_cols & {"creator", "editor", "email", "created_user", "last_edited_user"})

    by_feed = df.set_index("feed_id")
    # LA typo fixed
    assert by_feed.loc["ca_la_db", "facility_street_address"] == "285 E Walnut St"
    assert by_feed.loc["ca_la_db", "site_type"] == "drop_box"
    # Nashville \r\n stripped
    assert by_feed.loc["tn_nashville_ed", "facility_name"] == "Luton's United Methodist Church"
    # Milwaukee ADA parsed
    assert bool(by_feed.loc["wi_milwaukee_ed", "ada_accessible"]) is True
    # Fairfax street number + name concatenated
    assert by_feed.loc["va_fairfax_ed", "facility_street_address"] == "1001 PARK ST., SE"
    # Detroit polygon centroid extracted
    assert float(by_feed.loc["mi_detroit_ed", "lat"]) == pytest.approx(42.375)
    assert float(by_feed.loc["mi_detroit_ed", "lon"]) == pytest.approx(-82.985)
    # Philly Carto ST_X/ST_Y verified
    assert any(
        "ST_X(the_geom) AS lon" in q and "ST_Y(the_geom) AS lat" in q for q in carto_sql_seen
    )
    assert float(by_feed.loc["pa_philly_ed", "lon"]) == pytest.approx(-75.1652)
    assert bool(by_feed.loc["pa_philly_ed", "ada_accessible"]) is True
    # Salt Lake KML VC & DB parsed cleanly
    assert by_feed.loc["ut_saltlake_vc", "facility_street_address"] == "2222 W 14400 S"
    assert float(by_feed.loc["ut_saltlake_vc", "lat"]) == pytest.approx(40.4894)
    assert by_feed.loc["ut_saltlake_db", "facility_city"] == "Alta"
    # NC UTF-16 LE BOM + TAB parsed cleanly
    assert by_feed.loc["nc_state_ed", "facility_name"] == "CIVITAN CLUB HOUSE"
    assert by_feed.loc["nc_state_ed", "facility_zip"] == "27215"
    # SC leading-space header stripped & combined address split
    assert by_feed.loc["sc_state_ed", "jurisdiction_name"] == "ABBEVILLE"
    assert by_feed.loc["sc_state_ed", "facility_zip"] == "29620"
    # MD PREEX-007 xlsx via calamine
    assert by_feed.loc["md_state_ed", "facility_name"] == "ORLEANS VFD"
    # NC EV multi-line forward-filled County
    nc_ev = df[df["feed_id"] == "nc_state_ev"].sort_values("facility_name")
    assert len(nc_ev) == 2
    assert set(nc_ev["jurisdiction_name"].tolist()) == {"ALAMANCE"}
    assert set(nc_ev["facility_zip"].tolist()) == {"27217", "27253"}

    # ODCS Arrow parity check
    assert_odcs_arrow_parity(
        pq_path,
        build_odcs_contract_from_parquet(
            pq_path, polling_registry_30.DATASET_SPECS["polling_places_national_registry"]
        ),
    )


def test_usps_spm_election_mail_post_api_offline_and_odcs(tmp_path: Path) -> None:
    weeks = pre_election_usps_weeks(2026, num_weeks=2)
    assert len(weeks) == 2
    seen_payloads: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if "getAreaDistrictByZip5/20001" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "area": "4B",
                    "areaName": "ATLANTIC (B)",
                    "dist": "200",
                    "distName": "MARYLAND",
                    "zip5": "20001",
                },
            )
        assert request.method == "POST"
        assert str(request.url) == USPS_SPM_ENDPOINT
        body = json.loads(request.content.decode("utf-8"))
        seen_payloads.append(body)
        is_elec = "Election Mail" in body["prodt"]
        z3 = body["destnZip3"]
        base_score = 0.9751 if is_elec else 0.8334
        return httpx.Response(
            200,
            json=[
                # Include a forceMajeure=True record first to verify we prefer official False!
                {
                    "officialScoresToDateKey": body,
                    "destnDistName": "MARYLAND" if z3 != "-1" else "-1",
                    "score": base_score - 0.05,
                    "scorePlus1": 0.95,
                    "avgDaysToDelr": 1.8,
                    "overallMoe": 0.01,
                    "lowVolInd": False,
                    "forceMajeure": True,
                },
                {
                    "officialScoresToDateKey": body,
                    "destnDistName": "MARYLAND" if z3 != "-1" else "-1",
                    "score": base_score,
                    "scorePlus1": 0.9912,
                    "avgDaysToDelr": 0.93 if is_elec else 2.41,
                    "overallMoe": 0.008,
                    "lowVolInd": False,
                    "forceMajeure": False,
                },
            ],
        )

    transport = httpx.MockTransport(handler)
    zip_info = lookup_usps_area_district_by_zip5("20001", transport=transport)
    assert zip_info["dist"] == "200"

    targets = [
        UspsSpmGeoTarget(geo_level="nation"),
        UspsSpmGeoTarget(
            geo_level="zip3",
            destn_area=zip_info["area"],
            destn_dist=zip_info["dist"],
            destn_zip3="200",
        ),
    ]
    df, pq_path, rec_path = fetch_usps_spm_election_mail(
        windows=weeks[:1],
        mail_classes=("election_mail", "single_piece_first_class"),
        geo_targets=targets,
        data_dir=tmp_path,
        transport=transport,
    )

    assert pq_path.name == USPS_SPM_PARQUET_NAME
    assert rec_path.is_file()
    assert len(seen_payloads) == 4  # 1 week x 2 mail classes x 2 geo targets
    assert len(df) == 4
    assert set(df["mail_class"].tolist()) == {"election_mail", "single_piece_first_class"}
    assert df["force_majeure"].tolist() == [False, False, False, False]

    z3_elec = df[(df["geo_level"] == "zip3") & (df["mail_class"] == "election_mail")].iloc[0]
    assert z3_elec["zcta3"] == "200"
    assert float(z3_elec["on_time_pct"]) == pytest.approx(97.51)

    nat_fc = df[
        (df["geo_level"] == "nation") & (df["mail_class"] == "single_piece_first_class")
    ].iloc[0]
    assert pd.isna(nat_fc["zcta3"])
    assert float(nat_fc["on_time_pct"]) == pytest.approx(83.34)

    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")
    assert_odcs_arrow_parity(
        pq_path,
        build_odcs_contract_from_parquet(
            pq_path, polling_registry_30.DATASET_SPECS["usps_spm_election_mail"]
        ),
    )

    # Offline receipt-verified reuse
    df_off, _, _ = fetch_usps_spm_election_mail(
        data_dir=tmp_path,
        offline=True,
        transport=httpx.MockTransport(lambda req: (_ for _ in ()).throw(AssertionError("no net"))),
    )
    assert len(df_off) == 4


def test_polling_registry_offline_fail_closed_across_all_api_drivers(tmp_path: Path) -> None:
    """R2 P1 regression: offline=True fails closed with zero HTTP calls on missing cache & APIs."""
    called = {"count": 0}

    def fail_transport_handler(request: httpx.Request) -> httpx.Response:
        called["count"] += 1
        raise AssertionError(f"Offline mode leaked HTTP call to {request.url}")

    fail_transport = httpx.MockTransport(fail_transport_handler)

    # 1. fetch_polling_registry(..., offline=True) fails closed when cached Parquet is absent
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        fetch_polling_registry(
            feed_ids=("ca_la_db",),
            data_dir=tmp_path,
            offline=True,
            transport=fail_transport,
        )

    # 2. fetch_single_polling_feed(..., offline=True) fails closed across ALL 4 API drivers
    api_driver_feeds = (
        "ca_la_db",  # arcgis
        "la_ebr_ed",  # socrata
        "pa_philly_ed",  # carto_csv
        "ut_saltlake_vc",  # kml_xml
    )
    for fid in api_driver_feeds:
        spec = POLLING_FEED_BY_ID[fid]
        with pytest.raises(FileNotFoundError, match="Offline mode"):
            fetch_single_polling_feed(
                spec,
                raw_dir=tmp_path / "raw",
                offline=True,
                transport=fail_transport,
            )

    assert called["count"] == 0


def test_usps_spm_consistent_percentage_scale_for_overall_moe(tmp_path: Path) -> None:
    """R2 P2 regression: overallMoe uses same [0, 1] vs [0, 100] scale as score/scorePlus1."""

    def pct100_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json=[
                {
                    "officialScoresToDateKey": body,
                    "destnDistName": "-1",
                    "score": 97.5,
                    "scorePlus1": 99.1,
                    "avgDaysToDelr": 1.1,
                    "overallMoe": 0.8,  # Already in [0, 100] percentage points, NOT 80.0%!
                    "lowVolInd": False,
                    "forceMajeure": False,
                }
            ],
        )

    df_100, _, _ = fetch_usps_spm_election_mail(
        windows=[("2026-10-24", "2026-10-30")],
        mail_classes=("election_mail",),
        data_dir=tmp_path / "pct100",
        transport=httpx.MockTransport(pct100_handler),
    )
    row = df_100.iloc[0]
    assert float(row["on_time_pct"]) == pytest.approx(97.5)
    assert float(row["on_time_plus1_pct"]) == pytest.approx(99.1)
    assert float(row["overall_moe_pct"]) == pytest.approx(0.8)

    def frac_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json=[
                {
                    "officialScoresToDateKey": body,
                    "destnDistName": "-1",
                    "score": 0.975,
                    "scorePlus1": 0.991,
                    "avgDaysToDelr": 1.1,
                    "overallMoe": 0.008,  # Fractional [0, 1] -> scales x100 to 0.8%
                    "lowVolInd": False,
                    "forceMajeure": False,
                }
            ],
        )

    df_frac, _, _ = fetch_usps_spm_election_mail(
        windows=[("2026-10-24", "2026-10-30")],
        mail_classes=("election_mail",),
        data_dir=tmp_path / "frac",
        transport=httpx.MockTransport(frac_handler),
    )
    row_f = df_frac.iloc[0]
    assert float(row_f["on_time_pct"]) == pytest.approx(97.5)
    assert float(row_f["overall_moe_pct"]) == pytest.approx(0.8)
