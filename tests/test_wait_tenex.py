"""Pure 8-dependency offline tests for W7-D Tenex ElectionLink & wait calibration archives."""

from __future__ import annotations

import json
from pathlib import Path
import time

import pandas as pd
import pyarrow as pa
import pytest

from companions.common import (
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract,
)
from companions.shocks_polls import tenex_electionlink as tx
from companions.shocks_polls import wait_calibration_archives as wca

PROJ_ROOT = Path(__file__).resolve().parents[1]


def test_tenex_hourly_csv_and_graph_html_parsers() -> None:
    """Parse Tenex hourly CSV (EV + ED windows) and Graph HTML fallback with CSV precedence."""
    sample_csv = (
        "\ufeffTRAVIS COUNTY ELECTIONS - UNOFFICIAL TURNOUT AS OF THU NOV 21 09:14 AM\r\n"
        "10/21/2024\r\n"
        "Time, Number of Check-ins\r\n"
        "7:00 AM - 8:00 AM,3116\r\n"
        "12:00 PM - 1:00 PM,4010\r\n"
        "Total,7126\r\n"
        "\r\n"
        "11/05/2024\r\n"
        "Time, Number of Check-ins\r\n"
        "7 AM - 8 AM,7308\r\n"
        "7 PM - CLOSE,32\r\n"
        "Total,7340\r\n"
    )
    csv_rows = tx.parse_tenex_hourly_csv(
        sample_csv,
        tenex_slug="travistx",
        jurisdiction_name="Travis County",
        county_fips_2022="48453",
        state_abbr="TX",
        election_date="2024-11-05",
    )
    assert len(csv_rows) == 4
    assert csv_rows[0]["voting_date"] == "2024-10-21"
    assert csv_rows[0]["voting_phase"] == "early_voting"
    assert csv_rows[0]["hour_start_local"] == 7
    assert csv_rows[0]["checkins_count"] == 3116
    assert csv_rows[1]["hour_start_local"] == 12
    assert csv_rows[2]["voting_phase"] == "election_day"
    assert csv_rows[3]["hour_start_local"] == 19
    assert csv_rows[3]["checkins_count"] == 32

    sample_graph = """
    <script>
      rows = [];
      rows.push(['7:00 AM - 8:00 AM', 9999]);
      rows.push(['8:00 AM - 9:00 AM', 450]);
      data.push({ date: '10/21/2024', rows: rows });
    </script>
    """
    graph_rows = tx.parse_tenex_hourly_graph_html(
        sample_graph,
        tenex_slug="travistx",
        jurisdiction_name="Travis County",
        county_fips_2022="48453",
        state_abbr="TX",
        election_date="2024-11-05",
    )
    assert len(graph_rows) == 2

    # Combine CSV + Graph HTML + hostile PII column: CSV wins on duplicate hour 7, PII dropped.
    combined = pd.DataFrame(csv_rows + graph_rows)
    combined["Editor"] = "staff_admin"
    combined["pocemail"] = "clerk@county.gov"
    combined["voter_id"] = "V99999"
    norm = tx.normalize_tenex_hourly_checkins(combined)
    assert list(norm.columns) == list(tx.TENEX_HOURLY_ALLOWLIST)
    assert len(norm) == 5
    h7 = norm[(norm["voting_date"] == "2024-10-21") & (norm["hour_start_local"] == 7)].iloc[0]
    assert int(h7["checkins_count"]) == 3116
    assert str(h7["source_format"]) == "csv_table"
    h8 = norm[(norm["voting_date"] == "2024-10-21") & (norm["hour_start_local"] == 8)].iloc[0]
    assert int(h8["checkins_count"]) == 450
    assert str(h8["source_format"]) == "graph_html"


def test_tenex_dashboard_html_mapbox_and_gmaps_and_pii_scrub() -> None:
    """Parse Mapbox & legacy Google Maps markers, scrub injected PII, and handle blank shells."""
    mapbox_html = """
    <html><body>
      <table><tr>
        <td><img src="../../../images/MarkerGreen.png"></td><td>0-20 minutes</td>
        <td><img src="../../../images/MarkerYellow.png"></td><td>21-50 minutes</td>
        <td><img src="../../../images/MarkerRed.png"></td><td> &gt;51 minutes</td>
        <td><img src="../../../images/MarkerBlue.png"></td><td> No data available today</td>
      </tr></table>
      <script>
        var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table><tr><td>St. John\\'s Center clerk@county.gov 512-555-0199<br>123 Main St</td>'
          + '<td style="font-size: 24px">0-20</td></tr></table>'
        );
        var popup1 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table><tr><td>UT Flawn Center <script>alert("x")</script><br>2304 Whitis</td>'
          + '<td style="font-size: 24px">&gt;51</td></tr></table>'
        );
        var popup2 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table><tr><td>Manor Annex<br>10335 US-290</td>'
          + '<td style="font-size: 24px">NA</td></tr></table>'
        );
        el0.classList.add('green-marker');
        el1.classList.add('red-marker');
        el2.classList.add('blue-marker');
        new mapboxgl.Marker(el0).setLngLat([-97.7011, 30.3322]).setPopup(popup0).addTo(map);
        new mapboxgl.Marker(el1).setLngLat([-97.7405, 30.2862]).setPopup(popup1).addTo(map);
        new mapboxgl.Marker(el2).setLngLat([-97.5567, 30.3408]).setPopup(popup2).addTo(map);
      </script>
    </body></html>
    """
    # Note: remove JS string concat for literal HTML popup
    mapbox_html = mapbox_html.replace("'\n          + '", "")
    rows = tx.parse_tenex_dashboard_html(
        mapbox_html,
        tenex_slug="travistx",
        jurisdiction_name="Travis County",
        county_fips_2022="48453",
        state_abbr="TX",
        election_date="2024-11-05",
        dashboard_kind="election_day",
        snapshot_utc="2024-11-05T18:59:42Z",
        wayback_timestamp="20241105185942",
    )
    assert len(rows) == 3
    df = tx.normalize_tenex_wayback_snapshots(pd.DataFrame(rows))
    assert list(df.columns) == list(tx.TENEX_WAYBACK_ALLOWLIST)
    by_color = {str(r["marker_color"]): r for _, r in df.iterrows()}
    assert by_color["green"]["site_name"] == "St. John's Center"
    assert by_color["green"]["wait_bucket"] == "green 0-20m"
    assert by_color["red"]["site_name"] == "UT Flawn Center"
    assert by_color["red"]["wait_bucket"] == "red >51m"
    assert by_color["blue"]["wait_bucket"] == "blue no_data"
    assert (df["wait_measurement_type"] == "coded_interval_right_censored").all()
    assert (df["map_engine"] == "mapbox_gl").all()
    for text_val in df["site_name"].dropna().tolist():
        assert "clerk@county.gov" not in text_val
        assert "512-555-0199" not in text_val
        assert "<script>" not in text_val

    # Legacy 2022 Google Maps marker format
    gmaps_html = """
    <table><tr>
      <td><img src="../../../images/MarkerYellow.png"></td><td>21-50 minutes</td>
    </tr></table>
    <script>
      var marker0 = new google.maps.Marker({
        position: new google.maps.LatLng(32.707467, -97.252728),
        map: map,
        icon: '../../../images/MarkerYellow.png',
        Title: 'A. M. Pate Elementary School'
      });
      infowindow.setContent(
        '<table><tr><td>A. M. Pate Elementary School<br>3800 Anglin</td>'
        + '<td style="font-size: 24px">21-50</td></tr></table>'
      );
    </script>
    """.replace("'\n        + '", "")
    g_rows = tx.parse_tenex_dashboard_html(
        gmaps_html,
        tenex_slug="tarrant",
        jurisdiction_name="Tarrant County",
        county_fips_2022="48439",
        state_abbr="TX",
        election_date="2022-11-08",
        dashboard_kind="election_day",
        snapshot_utc="2022-11-08T19:00:00Z",
        wayback_timestamp="20221108190000",
    )
    assert len(g_rows) == 1
    assert g_rows[0]["map_engine"] == "google_maps"
    assert g_rows[0]["wait_bucket"] == "yellow 21-50m"

    # Blank post-election shell yields empty list cleanly
    blank = "<html><body><div id='map'></div></body></html>"
    assert (
        tx.parse_tenex_dashboard_html(
            blank,
            tenex_slug="travistx",
            jurisdiction_name="Travis County",
            county_fips_2022="48453",
            state_abbr="TX",
            election_date="2024-11-05",
            dashboard_kind="election_day",
            snapshot_utc="2024-11-21T09:14:00Z",
            wayback_timestamp="20241121091400",
        )
        == []
    )


def test_tenex_loader_receipt_fail_closed_and_run_staging(tmp_path: Path) -> None:
    """Verify fail-closed receipt verification and Tier C staging for Tenex tables."""
    hr_df = tx.normalize_tenex_hourly_checkins(
        pd.DataFrame(
            [
                {
                    "tenex_slug": "travistx",
                    "jurisdiction_name": "Travis County",
                    "county_fips_2022": "48453",
                    "state_abbr": "TX",
                    "election_date": "2024-11-05",
                    "voting_date": "2024-11-05",
                    "voting_phase": "election_day",
                    "hour_start_local": 7,
                    "time_window_label": "7 AM - 8 AM",
                    "checkins_count": 1200,
                    "source_format": "csv_table",
                }
            ]
        )
    )
    wb_df = tx.normalize_tenex_wayback_snapshots(
        pd.DataFrame(
            [
                {
                    "tenex_slug": "travistx",
                    "jurisdiction_name": "Travis County",
                    "county_fips_2022": "48453",
                    "state_abbr": "TX",
                    "election_date": "2024-11-05",
                    "dashboard_kind": "election_day",
                    "snapshot_utc": "2024-11-05T18:59:42Z",
                    "wayback_timestamp": "20241105185942",
                    "site_id": "travistx:affinity",
                    "site_name": "Affinity at Wells Branch",
                    "lat": 30.436092,
                    "lon": -97.671612,
                    "marker_color": "green",
                    "wait_bucket": "green 0-20m",
                    "wait_category": "0-20 minutes",
                    "wait_measurement_type": "coded_interval_right_censored",
                    "popup_wait_raw": "0-20",
                    "map_engine": "mapbox_gl",
                }
            ]
        )
    )

    src_dir = tmp_path / "src"
    p_hr = src_dir / tx.TENEX_HOURLY_PARQUET_NAME
    p_wb = src_dir / tx.TENEX_WAYBACK_PARQUET_NAME
    write_parquet_with_receipt(
        hr_df,
        p_hr,
        source_urls=[
            "https://updates.electionlink.net/widgets/travistx/2024-11-05/CheckinsPerHourTable.csv"
        ],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_parquet_with_receipt(
        wb_df,
        p_wb,
        source_urls=["https://web.archive.org/cdx/search/cdx"],
        entity_grain="public_facility",
        tier="C",
    )

    staged = tx.run(data_dir=tmp_path / "data", hourly_path=p_hr, wayback_path=p_wb)
    assert set(staged) == {"tenex_hourly_checkins_2024_2026", "tenex_wayback_wait_snapshots"}
    for out_p in staged.values():
        verify_parquet_receipt(out_p)

    # Tamper receipt SHA-256 -> must fail closed!
    rec_path = receipt_path_for(p_hr)
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        tx.load_tenex_hourly_checkins(p_hr, verify_receipt=True)


def test_fl_evid_k11_complementary_suppression_guard() -> None:
    """Verify k>=11 complementary suppression blocks direct and difference-attack small cells."""
    # All cells >= 11 or exact 0 -> unsuppressed
    assert wca.apply_k11_demographic_suppression(45, 25, 20, 0, 0) == (25, 20, 0, 0, False)
    # Single small cell (black=4) -> ALL four cells suppressed (prevents 34 - 30 = 4 inference!)
    assert wca.apply_k11_demographic_suppression(34, 30, 4, 0, 0) == (None, None, None, None, True)
    # Total < 11 -> ALL four cells suppressed
    assert wca.apply_k11_demographic_suppression(10, 10, 0, 0, 0) == (None, None, None, None, True)

    # Normalizer must fail closed if a small cell slips into demographic columns
    bad_df = pd.DataFrame(
        [
            {
                "county_fips_2022": "12011",
                "state_abbr": "FL",
                "county_code": "BRO",
                "county_name": "Broward County",
                "election_year": 2012,
                "voting_date": "2012-11-03",
                "polling_location": "African-American Research Library",
                "bucket_5min_local": "19:05",
                "bucket_hour_local": 19,
                "after_7pm_flag": True,
                "total_checkins": 25,
                "after_7pm_checkins": 25,
                "white_checkins_k11": 20,
                "black_checkins_k11": 5,
                "hispanic_checkins_k11": 0,
                "asian_other_unknown_checkins_k11": 0,
                "demographic_suppressed_flag": False,
            }
        ]
    )
    with pytest.raises(ValueError, match="k>=11 suppression violation"):
        wca.normalize_fl_evid_5min_checkins(bad_df)


def _build_all_sample_calibration_frames() -> dict[str, pd.DataFrame]:
    return {
        "chen_2016_county_wait_times": wca.normalize_chen_county_wait_times(
            pd.DataFrame(
                [
                    {
                        "county_fips_2020": "09001",
                        "state_fips": "09",
                        "state_abbr": "CT",
                        "state_name": "Connecticut",
                        "county_name": "Fairfield",
                        "election_year": 2016,
                        "county_waittime_avg": 18.4,
                        "county_waittime_sd": 11.2,
                        "county_waittime_n": 310,
                        "county_waittime_avg_ebayes": 18.1,
                        "county_coef": 1.2,
                        "county_se": 0.4,
                        "county_coef_ebayes": 1.1,
                        "state_waittime_avg": 17.5,
                        "state_waittime_sd": 10.9,
                        "state_waittime_n": 1400,
                        "county_republican_share_2016": 0.41,
                        "county_pop_thousands": 944.0,
                        "early_voting_law": 0.0,
                        "strict_id_law": 0.0,
                        "pocemail": "drop@county.gov",
                    }
                ]
            )
        ),
        "chen_2016_polling_buildings": wca.normalize_chen_polling_buildings(
            pd.DataFrame(
                [
                    {
                        "polling_place_id": 4330,
                        "county_fips_2020": "48325",
                        "state_name": "Texas",
                        "county_name": "Medina",
                        "facility_name": "St. Paul Lutheran Church Hall",
                        "street_address": "1303 Ave M, Hondo, TX",
                        "city": "Hondo",
                        "zip_code": "78861",
                        "lat": 29.351974,
                        "lon": -99.141572,
                        "prec_to_poll_type": "Many-to-many",
                        "precincts_in_poll": 1,
                        "coord_source": "Google Maps API",
                        "building_match": 1,
                        "dist_nearest_building_m": -4.0,
                        "building_area_m2": 463.0,
                        "max_building_radius_m": 23.0,
                        "building_cent_lat": 29.352058,
                        "building_cent_lng": -99.141500,
                        "pseudo_building": 0,
                        "utc_offset_ndst": -6.0,
                        "utc_offset_dst": -5.0,
                        "facility_category": "Church",
                        "facility_subcategory": "Religious",
                        "Editor": "drop_editor",
                    }
                ]
            )
        ),
        "chen_2016_site_bg_wait_summary": wca.normalize_chen_site_bg_wait_summary(
            pd.DataFrame(
                [
                    {
                        "polling_place_id": 65777,
                        "county_fips_2020": "48453",
                        "state_abbr": "TX",
                        "block_group_fips": "484530001001",
                        "election_year": 2016,
                        "voter_obs_n": 18,
                        "wait_mean_minutes": 24.5,
                        "wait_median_minutes": 21.0,
                        "wait_p90_minutes": 48.0,
                        "wait_over_30min_count": 5,
                        "wait_over_30min_share": 5.0 / 18.0,
                        "building_area_m2": 1200.0,
                        "facility_category": "School",
                        "bg_race_black_share": 0.22,
                        "bg_race_hispanic_share": 0.46,
                        "bg_race_white_share": 0.25,
                        "bg_poverty_share": 0.16,
                        "bg_pop_per_sqmi_thousands": 2.034,
                        "ID_11_16": "4453888_must_be_dropped",
                    }
                ]
            )
        ),
        "ri_2018_ds200_scanner_calibration": wca.normalize_ri_ds200_calibration(
            pd.DataFrame(
                [
                    {
                        "state_abbr": "RI",
                        "county_fips_2022": "44001",
                        "municipality_name": "Barrington",
                        "election_year": 2018,
                        "district": 1,
                        "precinct": 1,
                        "machine": 1,
                        "in_2018_precinct_dataset": True,
                        "total_scans": 842,
                        "successful_scans": 820,
                        "jam_scans": 9,
                        "non_jam_error_scans": 13,
                        "no_error_scan_type_count": 820,
                        "jam_rate": 9.0 / 842.0,
                        "any_error_rate": 22.0 / 842.0,
                        "duration_mean_sec": 6.4,
                        "duration_median_sec": 4.0,
                        "duration_p90_sec": 11.0,
                        "duration_p99_sec": 45.0,
                        "duration_max_sec": 150.0,
                        "ballot_pages": 2,
                        "ballot_sheets": 1,
                        "ballot_total_questions": 17,
                        "ballot_total_words": 640,
                        "bilingual_ballot_flag": False,
                        "top_error_scan_type": "Ballot Jam. Please check the paper path.",
                    }
                ]
            )
        ),
        "fl_2012_2016_evid_5min_checkins": wca.normalize_fl_evid_5min_checkins(
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "12086",
                        "state_abbr": "FL",
                        "county_code": "DAD",
                        "county_name": "Miami-Dade County",
                        "election_year": 2012,
                        "voting_date": "2012-11-03",
                        "polling_location": "West Kendall Regional Library",
                        "bucket_5min_local": "19:15",
                        "bucket_hour_local": 19,
                        "after_7pm_flag": True,
                        "total_checkins": 42,
                        "after_7pm_checkins": 42,
                        "white_checkins_k11": 15,
                        "black_checkins_k11": 12,
                        "hispanic_checkins_k11": 15,
                        "asian_other_unknown_checkins_k11": 0,
                        "demographic_suppressed_flag": False,
                        "voter_id": "drop_voter_id",
                        "first_name": "drop_first_name",
                    }
                ]
            )
        ),
        "nc_2020_2026_polling_places": wca.normalize_nc_polling_places(
            pd.DataFrame(
                [
                    {
                        "election_dt": "2024-11-05",
                        "election_year": 2024,
                        "state_abbr": "NC",
                        "county_fips_2022": "37001",
                        "county_name": "ALAMANCE",
                        "polling_place_id": "1",
                        "polling_place_name": "ALAMANCE CIVITAN CLUB HOUSE",
                        "precinct_name": "COBLE",
                        "street_address": "3328 DOCTOR PICKETT RD",
                        "city": "BURLINGTON",
                        "zip_code": "27215",
                        "site_key_norm": "37001:ALAMANCE CIVITAN CLUB HOUSE:3328 DOCTOR PICKETT RD",
                        "cycles_observed_for_site": 4,
                        "first_cycle_year": 2020,
                        "last_cycle_year": 2026,
                        "site_present_prev_cycle": True,
                        "site_present_next_cycle": True,
                    }
                ]
            )
        ),
        "nc_2020_2026_early_vote_site_daily": wca.normalize_nc_early_vote_site_daily(
            pd.DataFrame(
                [
                    {
                        "county_fips_2022": "37183",
                        "state_abbr": "NC",
                        "county_name": "WAKE",
                        "election_dt": "2024-11-05",
                        "election_year": 2024,
                        "site_name": "WAKE COUNTY BOARD OF ELECTIONS",
                        "ballot_rtn_dt": "2024-10-17",
                        "voting_mode": "in_person_early_voting",
                        "raw_ballot_req_type": "EARLY VOTING",
                        "total_checkins": 1420,
                        "sdr_checkins": 84,
                        "accepted_checkins": 1418,
                        "ncid": "AA12345_must_be_dropped",
                        "voter_last_name": "must_be_dropped",
                    }
                ]
            )
        ),
        "socrata_county_polls_dropboxes_w7d": wca.normalize_socrata_county_polls_dropboxes(
            pd.DataFrame(
                [
                    {
                        "source_dataset_id": "9p5t-6fik",
                        "source_portal_host": "open.piercecountywa.gov",
                        "county_fips_2022": "53053",
                        "state_abbr": "WA",
                        "jurisdiction_name": "Pierce County",
                        "record_kind": "ballot_dropbox",
                        "record_id": "25",
                        "facility_name": "Hilltop",
                        "street_address": "902 South L Street",
                        "city": "Tacoma",
                        "zip_code": "98405",
                        "precinct_code": None,
                        "lat": 47.253611,
                        "lon": -122.453626,
                        "site_status": "Active",
                        "schedule_text": "Open 24/7 18 days prior to Election Day",
                        "election_date": None,
                        "observation_date": None,
                        "ballot_count": pd.NA,
                        "application_count": pd.NA,
                    }
                ]
            )
        ),
    }


def test_wait_calibration_run_staging_and_receipt_fail_closed(tmp_path: Path) -> None:
    """Verify all 8 calibration tables drop PII, stage cleanly, and fail closed on tamper."""
    frames = _build_all_sample_calibration_frames()
    src_dir = tmp_path / "artifacts"
    meta_map = {
        "chen_2016_county_wait_times": (wca.CHEN_COUNTY_PARQUET_NAME, "voter_aggregate"),
        "chen_2016_polling_buildings": (wca.CHEN_BUILDINGS_PARQUET_NAME, "public_facility"),
        "chen_2016_site_bg_wait_summary": (wca.CHEN_SITE_BG_PARQUET_NAME, "voter_aggregate"),
        "ri_2018_ds200_scanner_calibration": (wca.RI_DS200_PARQUET_NAME, "public_facility"),
        "fl_2012_2016_evid_5min_checkins": (wca.FL_EVID_PARQUET_NAME, "voter_aggregate"),
        "nc_2020_2026_polling_places": (wca.NC_POLLS_PARQUET_NAME, "public_facility"),
        "nc_2020_2026_early_vote_site_daily": (wca.NC_EV_DAILY_PARQUET_NAME, "voter_aggregate"),
        "socrata_county_polls_dropboxes_w7d": (wca.SOCRATA_POLLS_PARQUET_NAME, "public_facility"),
    }
    for key, df in frames.items():
        fname, grain = meta_map[key]
        assert "ID_11_16" not in df.columns
        assert "ncid" not in df.columns
        assert "voter_id" not in df.columns
        assert "pocemail" not in df.columns
        write_parquet_with_receipt(
            df,
            src_dir / fname,
            source_urls=[f"https://example.invalid/{fname}"],
            entity_grain=grain,  # type: ignore[arg-type]
            tier="C",
        )

    staged = wca.run(data_dir=tmp_path / "data", artifact_dir=src_dir)
    assert set(staged) == set(frames)
    for out_p in staged.values():
        verify_parquet_receipt(out_p)

    # Tamper row count in receipt -> must fail closed!
    p_nc = src_dir / wca.NC_EV_DAILY_PARQUET_NAME
    rec_p = receipt_path_for(p_nc)
    rec = json.loads(rec_p.read_text(encoding="utf-8"))
    rec["row_count"] = 999
    rec_p.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="row count mismatch"):
        wca.load_nc_early_vote_site_daily(p_nc, verify_receipt=True)


def test_all_ten_w7d_odcs_contracts_and_arrow_parity() -> None:
    """Every W7-D DatasetSpec builds a valid ODCS v3.2.0 contract with exact Arrow schema parity."""
    schema_pairs: list[tuple[str, object, pa.Schema]] = [
        (
            "tenex_hourly_checkins_2024_2026",
            tx.DATASET_SPECS["tenex_hourly_checkins_2024_2026"],
            tx.TENEX_HOURLY_SCHEMA,
        ),
        (
            "tenex_wayback_wait_snapshots",
            tx.DATASET_SPECS["tenex_wayback_wait_snapshots"],
            tx.TENEX_WAYBACK_SCHEMA,
        ),
        (
            "chen_2016_county_wait_times",
            wca.DATASET_SPECS["chen_2016_county_wait_times"],
            wca.CHEN_COUNTY_SCHEMA,
        ),
        (
            "chen_2016_polling_buildings",
            wca.DATASET_SPECS["chen_2016_polling_buildings"],
            wca.CHEN_BUILDINGS_SCHEMA,
        ),
        (
            "chen_2016_site_bg_wait_summary",
            wca.DATASET_SPECS["chen_2016_site_bg_wait_summary"],
            wca.CHEN_SITE_BG_SCHEMA,
        ),
        (
            "ri_2018_ds200_scanner_calibration",
            wca.DATASET_SPECS["ri_2018_ds200_scanner_calibration"],
            wca.RI_DS200_SCHEMA,
        ),
        (
            "fl_2012_2016_evid_5min_checkins",
            wca.DATASET_SPECS["fl_2012_2016_evid_5min_checkins"],
            wca.FL_EVID_SCHEMA,
        ),
        (
            "nc_2020_2026_polling_places",
            wca.DATASET_SPECS["nc_2020_2026_polling_places"],
            wca.NC_POLLS_SCHEMA,
        ),
        (
            "nc_2020_2026_early_vote_site_daily",
            wca.DATASET_SPECS["nc_2020_2026_early_vote_site_daily"],
            wca.NC_EV_DAILY_SCHEMA,
        ),
        (
            "socrata_county_polls_dropboxes_w7d",
            wca.DATASET_SPECS["socrata_county_polls_dropboxes_w7d"],
            wca.SOCRATA_POLLS_SCHEMA,
        ),
    ]
    contracts: list[dict[str, object]] = []
    for _name, spec, arrow_schema in schema_pairs:
        contract = build_odcs_contract(arrow_schema, spec)  # type: ignore[arg-type]
        assert_odcs_arrow_parity(arrow_schema, contract)
        contracts.append(contract)
    assert_concept_type_consistency(contracts)


def test_worker_feeds_json_registry_has_24_tenex_and_10_arcgis_no_pii() -> None:
    """Cross-check workers/wait_time_poller/feeds.json schema, FIPS, and Tenex metadata."""
    feeds_path = PROJ_ROOT / "workers" / "wait_time_poller" / "feeds.json"
    reg = json.loads(feeds_path.read_text(encoding="utf-8"))
    feeds = reg["feeds"]
    assert len(feeds) == 34
    assert reg["max_free_tier_feeds"] == 10
    tenex_feeds = [f for f in feeds if f.get("adapter") == "tenex_mapbox_html"]
    arcgis_feeds = [f for f in feeds if f.get("adapter") != "tenex_mapbox_html"]
    assert len(arcgis_feeds) == 10
    assert len(tenex_feeds) == 24
    for f in tenex_feeds:
        assert f["wait_measurement_type"] == "coded_interval_right_censored"
        assert f["poll_schedule"] == "disabled_off_cycle"
        assert f["layer_url"].startswith("https://updates.electionlink.net/widgets/")
        assert "{election_date}/{dashboard_file}" in f["layer_url"]
        assert len(f["default_election_date"]) == 10
        assert len(f["county_fips_2022"]) == 5 and f["county_fips_2022"].isdigit()
        assert len(f["state_abbr"]) == 2 and f["state_abbr"].isupper()


def test_nc_polling_place_site_key_directional_and_truncation_continuity() -> None:
    """NC site_key_norm stays identical across 2020/2022 directional/30-char schema shifts."""
    # Directional prefix omitted in 2020/2022 vs present in 2024/2026
    k22 = wca.canonicalize_nc_site_key(
        "37001", "1714 DAVIS ST", "27215", "BURLINGTON", "HILLCREST ELEMENTARY SCHOOL"
    )
    k24 = wca.canonicalize_nc_site_key(
        "37001", "1714 W DAVIS ST", "27215", "BURLINGTON", "HILLCREST ELEMENTARY SCHOOL"
    )
    assert k22 == k24

    # 30-char name truncation + USPS suffix standardization + directional prefix
    k22_trunc = wca.canonicalize_nc_site_key(
        "37001", "1535 MEBANE STREET", "27215", "BURLINGTON", "KERNODLE SENIOR ACTIVITIES CEN"
    )
    k24_full = wca.canonicalize_nc_site_key(
        "37001", "1535 S MEBANE ST", "27215", "BURLINGTON", "KERNODLE SENIOR ACTIVITIES CENTER"
    )
    assert k22_trunc == k24_full

    # Blank-address fallback matches 30-char truncated name prefix
    k22_blank = wca.canonicalize_nc_site_key(
        "37001", "", "27217", "BURLINGTON", "R HOMER ANDREWS ELEMENTARY SCH"
    )
    k24_blank = wca.canonicalize_nc_site_key(
        "37001", "", "27217", "BURLINGTON", "R HOMER ANDREWS ELEMENTARY SCHOOL"
    )
    assert k22_blank == k24_blank


def test_nc_early_vote_voting_mode_harmonization_and_mail_exclusion() -> None:
    """Harmonize ONE-STOP / EARLY VOTING and fail closed on mail or unreturned rows."""
    assert wca.harmonize_nc_voting_mode("ONE-STOP") == "in_person_early_voting"
    assert wca.harmonize_nc_voting_mode("EARLY VOTING") == "in_person_early_voting"
    assert wca.harmonize_nc_voting_mode("MAIL") == "mail_absentee"

    base_row = {
        "county_fips_2022": "37183",
        "state_abbr": "NC",
        "county_name": "WAKE",
        "election_dt": "2024-11-05",
        "election_year": 2024,
        "site_name": "WAKE COUNTY BOARD OF ELECTIONS",
        "ballot_rtn_dt": "2024-10-17",
        "voting_mode": "in_person_early_voting",
        "raw_ballot_req_type": "EARLY VOTING",
        "total_checkins": 100,
        "sdr_checkins": 5,
        "accepted_checkins": 100,
    }
    # Mail mode must fail closed
    with pytest.raises(ValueError, match="in_person_early_voting"):
        wca.normalize_nc_early_vote_site_daily(
            pd.DataFrame([{**base_row, "voting_mode": "mail_absentee"}])
        )
    # Unreturned UNKNOWN return date must fail closed
    with pytest.raises(ValueError, match="unreturned or non-ISO"):
        wca.normalize_nc_early_vote_site_daily(
            pd.DataFrame([{**base_row, "ballot_rtn_dt": "UNKNOWN"}])
        )
    # Placeholder mail site_name must fail closed
    with pytest.raises(ValueError, match="MAIL_OR_UNSPECIFIED"):
        wca.normalize_nc_early_vote_site_daily(
            pd.DataFrame([{**base_row, "site_name": "MAIL_OR_UNSPECIFIED"}])
        )


def test_ri_district_to_county_map_and_validation() -> None:
    """Verify official RI 01-39 municipality-to-county FIPS mapping and fail-closed validation."""
    assert len(wca.RI_DISTRICT_TO_COUNTY) == 39
    assert set(wca.RI_DISTRICT_TO_COUNTY.keys()) == set(range(1, 40))
    assert wca.RI_DISTRICT_TO_COUNTY[1] == ("Barrington", "44001")
    assert wca.RI_DISTRICT_TO_COUNTY[21] == ("Newport", "44005")
    assert wca.RI_DISTRICT_TO_COUNTY[22] == ("New Shoreham", "44009")
    assert wca.RI_DISTRICT_TO_COUNTY[28] == ("Providence", "44007")
    assert wca.RI_DISTRICT_TO_COUNTY[36] == ("Westerly", "44009")
    assert wca.RI_DISTRICT_TO_COUNTY[37] == ("West Greenwich", "44003")
    assert wca.RI_DISTRICT_TO_COUNTY[38] == ("West Warwick", "44003")
    assert wca.RI_DISTRICT_TO_COUNTY[39] == ("Woonsocket", "44007")
    assert {fips for _, fips in wca.RI_DISTRICT_TO_COUNTY.values()} == wca.VALID_RI_COUNTY_FIPS


def test_python_tenex_parser_linear_redos_500kb_and_unknown_color() -> None:
    """500 KB isolated adversarial unclosed Marker/Popup/Graph payloads parse in linear < 100ms.

    Uses a 100ms ceiling (vs multi-second quadratic ReDoS) to tolerate shared CI jitter.
    """
    cases = [
        ("gmaps_no_open_brace", "var marker1 = new google.maps.Marker(x);\n"),
        ("gmaps_unclosed_brace", "var marker1 = new google.maps.Marker({position: 1;\n"),
        (
            "mapbox_popup_script_td",
            "var popup1 = new mapboxgl.Popup({offset:25}); <script>alert(1); <td>unclosed\n",
        ),
    ]
    for label, unit in cases:
        hostile = unit * (520_000 // len(unit) + 1)
        assert len(hostile) > 500_000
        t0 = time.perf_counter()
        rows = tx.parse_tenex_dashboard_html(
            hostile,
            tenex_slug="travistx",
            jurisdiction_name="Travis County",
            county_fips_2022="48453",
            state_abbr="TX",
            election_date="2028-11-07",
            dashboard_kind="election_day",
            snapshot_utc="2028-11-07T18:00:00Z",
            wayback_timestamp="20281107180000",
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert rows == [], label
        assert elapsed_ms < 100.0, f"{label} took {elapsed_ms:.2f}ms"

    # Compact "rows=[]" graph HTML (no spaces) must also parse linearly without rescanning to EOF
    compact_unit = "rows=[];rows.push(['7:00 AM - 8:00 AM',10]);"
    compact_hostile = compact_unit * (520_000 // len(compact_unit) + 1)
    t0 = time.perf_counter()
    graph_rows = tx.parse_tenex_hourly_graph_html(
        compact_hostile,
        tenex_slug="travistx",
        jurisdiction_name="Travis County",
        county_fips_2022="48453",
        state_abbr="TX",
        election_date="2028-11-07",
    )
    graph_ms = (time.perf_counter() - t0) * 1000.0
    assert graph_rows == []
    assert graph_ms < 100.0, f"compact graph HTML took {graph_ms:.2f}ms"

    # Unknown marker color with unvalidated popup text defaults cleanly to ("unknown", None)
    unknown_html = (
        "<script>var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML("
        "'<table><tr><td>City Hall Annex<br>100 Main</td>"
        '<td style="font-size: 24px">GARBAGE_STR</td></tr></table>\');'
        "new mapboxgl.Marker(el0).setLngLat([-97.74, 30.27]).setPopup(popup0).addTo(map);"
        "</script>"
    )
    unk_rows = tx.parse_tenex_dashboard_html(
        unknown_html,
        tenex_slug="travistx",
        jurisdiction_name="Travis County",
        county_fips_2022="48453",
        state_abbr="TX",
        election_date="2028-11-07",
        dashboard_kind="election_day",
        snapshot_utc="2028-11-07T18:00:00Z",
        wayback_timestamp="20281107180000",
    )
    assert len(unk_rows) == 1
    assert unk_rows[0]["wait_bucket"] == "unknown"
    assert unk_rows[0]["wait_category"] is None
