"""Pure 8-dependency Tier C reader and ODCS contracts for wait-time calibration archives.

Consumes immutable, receipt-backed Parquet artifacts produced externally by
``scripts/dreams/wait_tenex/build_w7d_wait_tenex.py`` from open empirical wait-time, ballot-scanner,
check-in arrival, and longitudinal polling-place archives:

1. Chen, Haggag, Pope & Rohla (2022) ``doi:10.7910/DVN/RRHANS``:
   - ``chen_2016_county_wait_times.parquet`` (county-level 2016 smartphone wait averages & EBayes)
   - ``chen_2016_polling_buildings.parquet`` (93,658 2016 polling places with building area/radius)
   - ``chen_2016_site_bg_wait_summary.parquet`` (PII-free site x block-group dwell summaries)
2. Bernardo, Pearson-Merkowitz & Macht (2021) ``doi:10.15139/S3/SIAZLY``:
   - ``ri_2018_ds200_scanner_calibration.parquet`` (RI 2018 DS200 jam/error & scan-duration curves
     joined with precinct ballot pages, sheets, and word-count complexity)
3. Cottrell, Herron & Smith (2020) ``doi:10.15139/S3/IOMJDG``:
   - ``fl_2012_2016_evid_5min_checkins.parquet`` (100% PII-free 5-minute FL early-voting arrival
     counts, after-7pm queue clearance, and k>=11 complementary-suppressed demographic rollups)
4. NC SBE 2020-2026 Polling Places & Early-Voting Site Daily Panel + Socrata County Layers:
   - ``nc_2020_2026_polling_places.parquet`` (4-cycle site continuity and closure panel)
   - ``nc_2020_2026_early_vote_site_daily.parquet`` (PII-free daily site check-ins & SDR counts)
   - ``socrata_county_polls_dropboxes_w7d.parquet`` (Fulton GA, Montgomery MD, EBR LA, Pierce WA)

Methodological and privacy guardrails:
- Strict positive allowlist projection (``project_allowlist_columns``) + entity-grain PII guard
  (``assert_entity_grain_pii_clean``) before every write. Zero voter IDs, names, addresses, DOBs,
  or smartphone device IDs (``ID_11_16``) can enter normalized tables.
- Preserves Census 2016/2020 vintage ``county_fips_2020`` for 2016 Chen tables (retaining legacy CT
  counties 09001-09015 without asserting ``owl:sameAs`` onto 2022 Planning Regions).
- Enforces strict ``k >= 11`` complementary suppression on FL EViD 5-minute demographic counts so
  no single-cell or difference-attack re-identification is possible.
- Zero network calls and zero non-allowlisted runtime imports (pure stdlib + 8 pinned deps).
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
import re
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "wait_calibration_archives"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "shocks_polls/wait_calibration_archives"

CHEN_COUNTY_PARQUET_NAME: str = "chen_2016_county_wait_times.parquet"
CHEN_BUILDINGS_PARQUET_NAME: str = "chen_2016_polling_buildings.parquet"
CHEN_SITE_BG_PARQUET_NAME: str = "chen_2016_site_bg_wait_summary.parquet"
RI_DS200_PARQUET_NAME: str = "ri_2018_ds200_scanner_calibration.parquet"
FL_EVID_PARQUET_NAME: str = "fl_2012_2016_evid_5min_checkins.parquet"
NC_POLLS_PARQUET_NAME: str = "nc_2020_2026_polling_places.parquet"
NC_EV_DAILY_PARQUET_NAME: str = "nc_2020_2026_early_vote_site_daily.parquet"
SOCRATA_POLLS_PARQUET_NAME: str = "socrata_county_polls_dropboxes_w7d.parquet"

EVID_K_ANONYMITY_THRESHOLD: int = 11
VALID_NC_VOTING_MODES: frozenset[str] = frozenset({"in_person_early_voting"})
VALID_RI_COUNTY_FIPS: frozenset[str] = frozenset({"44001", "44003", "44005", "44007", "44009"})

# Official Rhode Island Secretary of State / Board of Elections 01-39 municipality numbering
# (alphabetical letter-by-letter ignoring spaces: 21=Newport, 22=New Shoreham, 36=Westerly,
# 37=West Greenwich, 38=West Warwick, 39=Woonsocket).
RI_DISTRICT_TO_COUNTY: dict[int, tuple[str, str]] = {
    1: ("Barrington", "44001"),
    2: ("Bristol", "44001"),
    3: ("Burrillville", "44007"),
    4: ("Central Falls", "44007"),
    5: ("Charlestown", "44009"),
    6: ("Coventry", "44003"),
    7: ("Cranston", "44007"),
    8: ("Cumberland", "44007"),
    9: ("East Greenwich", "44003"),
    10: ("East Providence", "44007"),
    11: ("Exeter", "44009"),
    12: ("Foster", "44007"),
    13: ("Glocester", "44007"),
    14: ("Hopkinton", "44009"),
    15: ("Jamestown", "44005"),
    16: ("Johnston", "44007"),
    17: ("Lincoln", "44007"),
    18: ("Little Compton", "44005"),
    19: ("Middletown", "44005"),
    20: ("Narragansett", "44009"),
    21: ("Newport", "44005"),
    22: ("New Shoreham", "44009"),
    23: ("North Kingstown", "44009"),
    24: ("North Providence", "44007"),
    25: ("North Smithfield", "44007"),
    26: ("Pawtucket", "44007"),
    27: ("Portsmouth", "44005"),
    28: ("Providence", "44007"),
    29: ("Richmond", "44009"),
    30: ("Scituate", "44007"),
    31: ("Smithfield", "44007"),
    32: ("South Kingstown", "44009"),
    33: ("Tiverton", "44005"),
    34: ("Warren", "44001"),
    35: ("Warwick", "44003"),
    36: ("Westerly", "44009"),
    37: ("West Greenwich", "44003"),
    38: ("West Warwick", "44003"),
    39: ("Woonsocket", "44007"),
}

_DIRECTIONAL_TOKENS: frozenset[str] = frozenset(
    {"N", "S", "E", "W", "NE", "NW", "SE", "SW", "NORTH", "SOUTH", "EAST", "WEST"}
)
_USPS_SUFFIX_MAP: dict[str, str] = {
    "AVENUE": "AVE",
    "BOULEVARD": "BLVD",
    "BUILDING": "BLDG",
    "CENTER": "CTR",
    "CHURCH": "CH",
    "CIRCLE": "CIR",
    "COURT": "CT",
    "DRIVE": "DR",
    "HIGHWAY": "HWY",
    "LANE": "LN",
    "PARKWAY": "PKWY",
    "PLACE": "PL",
    "ROAD": "RD",
    "SQUARE": "SQ",
    "STREET": "ST",
    "SUITE": "STE",
    "TERRACE": "TER",
    "TRAIL": "TRL",
}
_ALNUM_SEP_RE = re.compile(r"[^A-Z0-9]+")
_ISO_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

FL_EVID_COUNTY_MAP: dict[str, tuple[str, str]] = {
    "ALA": ("Alachua County", "12001"),
    "BRO": ("Broward County", "12011"),
    "CAL": ("Calhoun County", "12013"),
    "DAD": ("Miami-Dade County", "12086"),
    "HER": ("Hernando County", "12053"),
    "HIL": ("Hillsborough County", "12057"),
    "LEV": ("Levy County", "12075"),
    "MAN": ("Manatee County", "12081"),
    "ORA": ("Orange County", "12095"),
    "OSC": ("Osceola County", "12097"),
    "PAL": ("Palm Beach County", "12099"),
    "PUT": ("Putnam County", "12107"),
}

CHEN_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2020", pa.string()),
        ("state_fips", pa.string()),
        ("state_abbr", pa.string()),
        ("state_name", pa.string()),
        ("county_name", pa.string()),
        ("election_year", pa.int64()),
        ("county_waittime_avg", pa.float64()),
        ("county_waittime_sd", pa.float64()),
        ("county_waittime_n", pa.int64()),
        ("county_waittime_avg_ebayes", pa.float64()),
        ("county_coef", pa.float64()),
        ("county_se", pa.float64()),
        ("county_coef_ebayes", pa.float64()),
        ("state_waittime_avg", pa.float64()),
        ("state_waittime_sd", pa.float64()),
        ("state_waittime_n", pa.int64()),
        ("county_republican_share_2016", pa.float64()),
        ("county_pop_thousands", pa.float64()),
        ("early_voting_law", pa.float64()),
        ("strict_id_law", pa.float64()),
    ]
)

CHEN_BUILDINGS_SCHEMA: pa.Schema = pa.schema(
    [
        ("polling_place_id", pa.int64()),
        ("county_fips_2020", pa.string()),
        ("state_name", pa.string()),
        ("county_name", pa.string()),
        ("facility_name", pa.string()),
        ("street_address", pa.string()),
        ("city", pa.string()),
        ("zip_code", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("prec_to_poll_type", pa.string()),
        ("precincts_in_poll", pa.int64()),
        ("coord_source", pa.string()),
        ("building_match", pa.int64()),
        ("dist_nearest_building_m", pa.float64()),
        ("building_area_m2", pa.float64()),
        ("max_building_radius_m", pa.float64()),
        ("building_cent_lat", pa.float64()),
        ("building_cent_lng", pa.float64()),
        ("pseudo_building", pa.int64()),
        ("utc_offset_ndst", pa.float64()),
        ("utc_offset_dst", pa.float64()),
        ("facility_category", pa.string()),
        ("facility_subcategory", pa.string()),
    ]
)

CHEN_SITE_BG_SCHEMA: pa.Schema = pa.schema(
    [
        ("polling_place_id", pa.int64()),
        ("county_fips_2020", pa.string()),
        ("state_abbr", pa.string()),
        ("block_group_fips", pa.string()),
        ("election_year", pa.int64()),
        ("voter_obs_n", pa.int64()),
        ("wait_mean_minutes", pa.float64()),
        ("wait_median_minutes", pa.float64()),
        ("wait_p90_minutes", pa.float64()),
        ("wait_over_30min_count", pa.int64()),
        ("wait_over_30min_share", pa.float64()),
        ("building_area_m2", pa.float64()),
        ("facility_category", pa.string()),
        ("bg_race_black_share", pa.float64()),
        ("bg_race_hispanic_share", pa.float64()),
        ("bg_race_white_share", pa.float64()),
        ("bg_poverty_share", pa.float64()),
        ("bg_pop_per_sqmi_thousands", pa.float64()),
    ]
)

RI_DS200_SCHEMA: pa.Schema = pa.schema(
    [
        ("state_abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("municipality_name", pa.string()),
        ("election_year", pa.int64()),
        ("district", pa.int64()),
        ("precinct", pa.int64()),
        ("machine", pa.int64()),
        ("in_2018_precinct_dataset", pa.bool_()),
        ("total_scans", pa.int64()),
        ("successful_scans", pa.int64()),
        ("jam_scans", pa.int64()),
        ("non_jam_error_scans", pa.int64()),
        ("no_error_scan_type_count", pa.int64()),
        ("jam_rate", pa.float64()),
        ("any_error_rate", pa.float64()),
        ("duration_mean_sec", pa.float64()),
        ("duration_median_sec", pa.float64()),
        ("duration_p90_sec", pa.float64()),
        ("duration_p99_sec", pa.float64()),
        ("duration_max_sec", pa.float64()),
        ("ballot_pages", pa.int64()),
        ("ballot_sheets", pa.int64()),
        ("ballot_total_questions", pa.int64()),
        ("ballot_total_words", pa.int64()),
        ("bilingual_ballot_flag", pa.bool_()),
        ("top_error_scan_type", pa.string()),
    ]
)

FL_EVID_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("county_code", pa.string()),
        ("county_name", pa.string()),
        ("election_year", pa.int64()),
        ("voting_date", pa.string()),
        ("polling_location", pa.string()),
        ("bucket_5min_local", pa.string()),
        ("bucket_hour_local", pa.int64()),
        ("after_7pm_flag", pa.bool_()),
        ("total_checkins", pa.int64()),
        ("after_7pm_checkins", pa.int64()),
        ("white_checkins_k11", pa.int64()),
        ("black_checkins_k11", pa.int64()),
        ("hispanic_checkins_k11", pa.int64()),
        ("asian_other_unknown_checkins_k11", pa.int64()),
        ("demographic_suppressed_flag", pa.bool_()),
    ]
)

NC_POLLS_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_dt", pa.string()),
        ("election_year", pa.int64()),
        ("state_abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("polling_place_id", pa.string()),
        ("polling_place_name", pa.string()),
        ("precinct_name", pa.string()),
        ("street_address", pa.string()),
        ("city", pa.string()),
        ("zip_code", pa.string()),
        ("site_key_norm", pa.string()),
        ("cycles_observed_for_site", pa.int64()),
        ("first_cycle_year", pa.int64()),
        ("last_cycle_year", pa.int64()),
        ("site_present_prev_cycle", pa.bool_()),
        ("site_present_next_cycle", pa.bool_()),
    ]
)

NC_EV_DAILY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("county_name", pa.string()),
        ("election_dt", pa.string()),
        ("election_year", pa.int64()),
        ("site_name", pa.string()),
        ("ballot_rtn_dt", pa.string()),
        ("voting_mode", pa.string()),
        ("raw_ballot_req_type", pa.string()),
        ("total_checkins", pa.int64()),
        ("sdr_checkins", pa.int64()),
        ("accepted_checkins", pa.int64()),
    ]
)

SOCRATA_POLLS_SCHEMA: pa.Schema = pa.schema(
    [
        ("source_dataset_id", pa.string()),
        ("source_portal_host", pa.string()),
        ("county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("record_kind", pa.string()),
        ("record_id", pa.string()),
        ("facility_name", pa.string()),
        ("street_address", pa.string()),
        ("city", pa.string()),
        ("zip_code", pa.string()),
        ("precinct_code", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("site_status", pa.string()),
        ("schedule_text", pa.string()),
        ("election_date", pa.string()),
        ("observation_date", pa.string()),
        ("ballot_count", pa.int64()),
        ("application_count", pa.int64()),
    ]
)

VALID_SOCRATA_RECORD_KINDS: frozenset[str] = frozenset(
    {"polling_place", "ballot_dropbox", "early_vote_daily_site_load"}
)

CHEN_COUNTY_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in CHEN_COUNTY_SCHEMA)
CHEN_BUILDINGS_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in CHEN_BUILDINGS_SCHEMA)
CHEN_SITE_BG_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in CHEN_SITE_BG_SCHEMA)
RI_DS200_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in RI_DS200_SCHEMA)
FL_EVID_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in FL_EVID_SCHEMA)
NC_POLLS_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in NC_POLLS_SCHEMA)
NC_EV_DAILY_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in NC_EV_DAILY_SCHEMA)
SOCRATA_POLLS_ALLOWLIST: tuple[str, ...] = tuple(f.name for f in SOCRATA_POLLS_SCHEMA)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "chen_2016_county_wait_times": DatasetSpec(
        dataset_id="shocks_polls_chen_2016_county_wait_times",
        table_name="chen_2016_county_wait_times",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("county_fips_2020",),
        concept_tags={
            "county_waittime_avg": "polling-wait-minutes",
            "county_waittime_avg_ebayes": "polling-wait-minutes",
        },
        caveats=(
            "Replication data from Chen, Haggag, Pope & Rohla (2022), doi:10.7910/DVN/RRHANS.",
            "Uses 2016/2020 Census county FIPS (county_fips_2020, retaining legacy CT counties "
            "09001-09015); bridge to 2022 Planning Regions via eavs_geo_bridge, not owl:sameAs.",
            "Smartphone dwell times measure time inside/around polling-place buildings on 2016 "
            "Election Day and are distinct from SPAE survey wait bins.",
            "county_pop_thousands preserves Chen et al. (2022) upstream scaling in thousands of "
            "residents (e.g., Los Angeles County ~10,105.7 = 10.1M).",
        ),
        description=(
            "County-level 2016 Election Day smartphone polling-place wait times and EBayes "
            "shrinkage estimates (Chen et al. 2022, 2,313 counties)."
        ),
        physical_name=CHEN_COUNTY_PARQUET_NAME,
        tags=("polling_places", "wait_times", "chen_2022", "calibration", "dream_5"),
    ),
    "chen_2016_polling_buildings": DatasetSpec(
        dataset_id="shocks_polls_chen_2016_polling_buildings",
        table_name="chen_2016_polling_buildings",
        tier="C",
        origin="third_party",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("polling_place_id",),
        concept_tags={
            "facility_name": "polling-place-site",
        },
        caveats=(
            "Replication data from Chen et al. (2022), "
            "PollingPlaces2016_w_TimeZones_and_Buildings.tab.",
            "Uses 2016/2020 Census county FIPS (county_fips_2020); building_area_m2 and "
            "max_building_radius_m come from Microsoft/OSM building footprint matching.",
        ),
        description=(
            "Geocoded 2016 U.S. polling-place directory with building footprint area, radius, "
            "timezone offset, and facility category (93,658 sites)."
        ),
        physical_name=CHEN_BUILDINGS_PARQUET_NAME,
        tags=("polling_places", "buildings", "chen_2022", "calibration", "dream_5"),
    ),
    "chen_2016_site_bg_wait_summary": DatasetSpec(
        dataset_id="shocks_polls_chen_2016_site_bg_wait_summary",
        table_name="chen_2016_site_bg_wait_summary",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("polling_place_id", "county_fips_2020", "block_group_fips"),
        relationships=(
            RelationshipSpec(
                from_columns=("polling_place_id",),
                to_dataset="chen_2016_polling_buildings",
                to_columns=("polling_place_id",),
                description="The polling place where these 2016 waits were observed.",
            ),
        ),
        concept_tags={
            "wait_mean_minutes": "polling-wait-minutes",
            "wait_median_minutes": "polling-wait-minutes",
            "wait_p90_minutes": "polling-wait-minutes",
        },
        caveats=(
            "Aggregated strictly from voterwaittimes_filtered.tab (154,489 dwell observations) "
            "to PollingPlace_ID x county_fips_2020 x block_group_fips; smartphone IDs (ID_11_16) "
            "and raw ping timestamps are discarded before persistence.",
            "Uses 2016/2020 Census county FIPS (county_fips_2020) and 12-digit block-group GEOID.",
            "bg_pop_per_sqmi_thousands preserves Chen et al. (2022) upstream density scaling in "
            "thousands of residents per square mile.",
        ),
        description=(
            "PII-free site-by-block-group 2016 Election Day dwell-time quantiles (mean, median, "
            "p90, wait_over_30min_share) aggregated from Chen et al. (2022)."
        ),
        physical_name=CHEN_SITE_BG_PARQUET_NAME,
        tags=("polling_places", "wait_times", "chen_2022", "block_group", "calibration", "dream_5"),
    ),
    "ri_2018_ds200_scanner_calibration": DatasetSpec(
        dataset_id="shocks_polls_ri_2018_ds200_scanner_calibration",
        table_name="ri_2018_ds200_scanner_calibration",
        tier="C",
        origin="third_party",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("district", "precinct", "machine"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Rhode Island county_fips_2022 mapped from official RI SoS 01-39 municipal "
                    "district codes to single-PK dim_county_2022 (44001-44009)."
                ),
            ),
        ),
        caveats=(
            "Aggregated from 416,657 real Rhode Island 2018 ES&S DS200 optical-scanner log events "
            "(Bernardo, Pearson-Merkowitz & Macht 2021, doi:10.15139/S3/SIAZLY).",
            "in_2018_precinct_dataset mirrors PrecinctData.tab's 2018Precinct Yes/No flag "
            "indicating whether ACS demographic and ballot-complexity records exist for the site.",
            "Ballot complexity attributes (ballot_pages, ballot_sheets, ballot_total_questions, "
            "ballot_total_words, bilingual_ballot_flag) are joined by (district, precinct) from "
            "PrecinctData.tab.",
            "Service-time durations measure ballot scanning/re-insertion intervals in seconds, not "
            "full voter queue wait times.",
        ),
        description=(
            "Rhode Island 2018 ES&S DS200 ballot-scanner service-time quantiles, jam/error rates, "
            "and ballot complexity calibration table by precinct and machine."
        ),
        physical_name=RI_DS200_PARQUET_NAME,
        tags=("polling_places", "ds200", "scanner_calibration", "queue_service_time", "dream_5"),
    ),
    "fl_2012_2016_evid_5min_checkins": DatasetSpec(
        dataset_id="shocks_polls_fl_2012_2016_evid_5min_checkins",
        table_name="fl_2012_2016_evid_5min_checkins",
        tier="C",
        origin="third_party",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=(
            "county_fips_2022",
            "election_year",
            "voting_date",
            "polling_location",
            "bucket_5min_local",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Florida county FIPS foreign key to single-PK dim_county_2022 for 12 EViD "
                    "early-voting counties (2012 & 2016)."
                ),
            ),
        ),
        caveats=(
            "Aggregated directly in SQLite from Cottrell, Herron & Smith (2020), "
            "doi:10.15139/S3/IOMJDG (evid-db.sqlite3), with zero voter IDs, names, addresses, "
            "registration dates, or party fields retained.",
            "Excludes suspicious 00:00 timestamp spikes and the 2012-11-04 Winter Park Library "
            "bomb-scare outlier per author replication script; after_7pm_flag marks arrivals "
            "at or after 19:00 local time (including post-midnight clearance 00:01-02:59).",
            "Demographic counts enforce strict k>=11 complementary suppression: whenever "
            "total_checkins < 11 or any non-zero race/ethnicity subgroup lies in 1..10, all four "
            "demographic counts on that row are suppressed to <NA>.",
            "Selection bias warning: ~99.88% of unsuppressed 5-minute buckets are mono-racial "
            "(l=1 homogeneous cells) because complementary k>=11 suppression masks small minority "
            "counts in mixed buckets; NEVER sum unsuppressed rows to estimate county shares.",
        ),
        description=(
            "PII-free 5-minute Florida EViD early-voting arrival and post-7pm queue clearance "
            "counts across 12 counties (2012 and 2016 general elections)."
        ),
        physical_name=FL_EVID_PARQUET_NAME,
        tags=(
            "polling_places",
            "wait_times",
            "fl_evid",
            "queue_clearance",
            "calibration",
            "dream_5",
        ),
    ),
    "nc_2020_2026_polling_places": DatasetSpec(
        dataset_id="shocks_polls_nc_2020_2026_polling_places",
        table_name="nc_2020_2026_polling_places",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("election_dt", "county_fips_2022", "precinct_name", "polling_place_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "North Carolina county_fips_2022 foreign key to single-PK dim_county_2022."
                ),
            ),
        ),
        concept_tags={
            "polling_place_name": "polling-place-site",
        },
        caveats=(
            "Harmonized from NC State Board of Elections UTF-16 TSV snapshots across four federal "
            "general elections (2020-11-03, 2022-11-08, 2024-11-05, 2026-11-03).",
            "2020 and 2022 files omit directional street prefixes (N/S/E/W) and truncate "
            "polling_place_name at 30 chars, whereas 2024 and 2026 include full street_address "
            "and 60-character names; site_key_norm standardizes USPS suffixes, strips directional "
            "tokens, and keys on county_fips_2022 + canonical street address + ZIP (with 30-char "
            "name fallback only when street_address is blank) to prevent synthetic closure cliffs.",
        ),
        description=(
            "North Carolina 2020-2026 longitudinal polling-place directory with cross-cycle "
            "facility continuity and closure indicators."
        ),
        physical_name=NC_POLLS_PARQUET_NAME,
        tags=("polling_places", "nc_sbe", "longitudinal", "closures", "dream_5"),
    ),
    "nc_2020_2026_early_vote_site_daily": DatasetSpec(
        dataset_id="shocks_polls_nc_2020_2026_early_vote_site_daily",
        table_name="nc_2020_2026_early_vote_site_daily",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=(
            "county_fips_2022",
            "election_dt",
            "site_name",
            "ballot_rtn_dt",
            "voting_mode",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "North Carolina county_fips_2022 foreign key to single-PK dim_county_2022."
                ),
            ),
        ),
        caveats=(
            "Stream-aggregated one cycle zip at a time from NC SBE absentee_YYYYMMDD.zip files "
            "(2020-2026) and immediately shredded; zero voter names, NCIDs, registration numbers, "
            "or residential addresses are retained.",
            "Strictly restricted to returned physical in-person early-voting check-ins "
            "(voting_mode='in_person_early_voting', harmonizing 2020/2022 'ONE-STOP' and "
            "2024/2026 'EARLY VOTING' while excluding mail absentee rows and unreturned requests).",
            "Captures daily physical early-voting site load and Same-Day Registration "
            "(sdr_checkins) volume across 2020-2026.",
        ),
        description=(
            "PII-free North Carolina 2020-2026 daily physical early-voting site check-in load and "
            "Same-Day Registration counts harmonized across ONE-STOP and EARLY VOTING cycles."
        ),
        physical_name=NC_EV_DAILY_PARQUET_NAME,
        tags=("polling_places", "nc_sbe", "early_voting", "site_load", "dream_5"),
    ),
    "socrata_county_polls_dropboxes_w7d": DatasetSpec(
        dataset_id="shocks_polls_socrata_county_polls_dropboxes_w7d",
        table_name="socrata_county_polls_dropboxes_w7d",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("source_dataset_id", "county_fips_2022", "record_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County 2022-vintage FIPS foreign key to single-PK dim_county_2022 for live "
                    "Socrata county polling-place and drop-box layers."
                ),
            ),
        ),
        concept_tags={
            "facility_name": "polling-place-site",
        },
        caveats=(
            "Harmonizes five live zero-auth Socrata open-data endpoints: Fulton County GA "
            "(escn-jkgw daily early-vote site load and dawz-t7x4 polling places), Montgomery "
            "County MD (yvec-vdnm), East Baton Rouge Parish LA (9g8x-h7ij), and Pierce County WA "
            "(9p5t-6fik ballot drop boxes).",
            "Filter on record_kind ('polling_place', 'ballot_dropbox', "
            "'early_vote_daily_site_load') before counting unique physical locations.",
        ),
        description=(
            "Harmonized live Socrata county polling places, ballot drop boxes, and Fulton GA "
            "daily early-voting site-load observations."
        ),
        physical_name=SOCRATA_POLLS_PARQUET_NAME,
        tags=("polling_places", "dropboxes", "socrata", "dream_5"),
    ),
}


def canonicalize_nc_site_key(
    county_fips_2022: str,
    street_address: str | None,
    zip_code: str | None,
    city: str | None = None,
    polling_place_name: str | None = None,
) -> str:
    """Build cross-cycle NC physical polling-site key invariant to 2020-2026 schema shifts.

    NC SBE 2020/2022 exports omitted street directional prefixes (N/S/E/W/NE/NW/SE/SW) and
    truncated polling_place_name at 30 chars, whereas 2024/2026 include full street_address and
    60-char names. Standardizes USPS street suffixes, strips directional tokens after house number,
    and keys on ``county_fips_2022:canon_addr:zip`` (falling back to city or 30-char name prefix
    only when street_address is blank).
    """
    raw_addr = _ALNUM_SEP_RE.sub(" ", str(street_address or "").upper()).split()
    canon_tokens: list[str] = []
    for idx, tok in enumerate(raw_addr):
        if idx > 0 and tok in _DIRECTIONAL_TOKENS:
            continue
        canon_tokens.append(_USPS_SUFFIX_MAP.get(tok, tok))
    canon_addr = " ".join(canon_tokens)
    z5 = re.sub(r"\D", "", str(zip_code or ""))[:5]
    city_norm = _ALNUM_SEP_RE.sub(" ", str(city or "").upper()).strip()
    if canon_addr:
        tail = z5 or city_norm
        return (
            f"{county_fips_2022}:{canon_addr}:{tail}"
            if tail
            else f"{county_fips_2022}:{canon_addr}"
        )
    name30 = re.sub(r"\s+", " ", str(polling_place_name or "").upper().strip())[:30].strip()
    name_norm = _ALNUM_SEP_RE.sub(" ", name30).strip()
    return f"{county_fips_2022}:NAME30:{name_norm}:{z5 or city_norm}"


def harmonize_nc_voting_mode(raw_ballot_req_type: str | None) -> str:
    """Map NC SBE ballot_req_type values across 2020-2026 statutory renames to canonical mode."""
    cleaned = re.sub(r"\s+", " ", str(raw_ballot_req_type or "").upper().strip())
    if cleaned in {"ONE-STOP", "ONESTOP", "EARLY VOTING", "IN-PERSON EARLY VOTING"}:
        return "in_person_early_voting"
    if cleaned in {"MAIL", "MAIL-IN", "ABSENTEE BY MAIL"}:
        return "mail_absentee"
    return "other"


def apply_k11_demographic_suppression(
    total_checkins: int,
    white_n: int,
    black_n: int,
    hispanic_n: int,
    other_n: int,
    *,
    threshold: int = EVID_K_ANONYMITY_THRESHOLD,
) -> tuple[int | None, int | None, int | None, int | None, bool]:
    """Apply strict k>=11 complementary suppression to a 4-cell demographic row.

    If ``total_checkins < threshold`` or ANY non-zero subgroup lies in ``1..(threshold - 1)``,
    suppresses all four subgroup counts to ``None`` so neither direct small cells nor difference
    attacks against ``total_checkins`` can recover a small-cell count.
    """
    counts = (white_n, black_n, hispanic_n, other_n)
    if total_checkins < threshold or any(0 < c < threshold for c in counts):
        return (None, None, None, None, True)
    return (white_n, black_n, hispanic_n, other_n, False)


def _clean_coords(df: pd.DataFrame, lat_col: str, lon_col: str) -> None:
    for col, lo, hi in ((lat_col, -90.0, 90.0), (lon_col, -180.0, 180.0)):
        vals = pd.to_numeric(df[col], errors="coerce").astype("float64")
        bad = (~np.isfinite(vals)) | (vals < lo) | (vals > hi)
        df[col] = vals.mask(bad, np.nan)


def normalize_chen_county_wait_times(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize Chen et al. (2022) county wait times."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), CHEN_COUNTY_SCHEMA)
    out = project_allowlist_columns(df, CHEN_COUNTY_ALLOWLIST, strict=True)
    out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
    out["state_fips"] = clean_opt_str(out["state_fips"]).str.pad(2, side="left", fillchar="0")
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["state_name"] = clean_opt_str(out["state_name"])
    out["county_name"] = clean_opt_str(out["county_name"])
    if out["county_fips_2020"].isna().any():
        raise ValueError("chen_2016_county_wait_times contains null county_fips_2020.")
    out = out.drop_duplicates(subset=["county_fips_2020"], keep="first")
    out = out.sort_values(["county_fips_2020"], kind="mergesort").reset_index(drop=True)
    typed = apply_arrow_schema(out, CHEN_COUNTY_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="chen_2016_county_wait_times",
    )
    return typed


def normalize_chen_polling_buildings(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize Chen et al. (2022) polling-place buildings."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), CHEN_BUILDINGS_SCHEMA)
    out = project_allowlist_columns(df, CHEN_BUILDINGS_ALLOWLIST, strict=True)
    out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
    for col in (
        "state_name",
        "county_name",
        "facility_name",
        "street_address",
        "city",
        "zip_code",
        "prec_to_poll_type",
        "coord_source",
        "facility_category",
        "facility_subcategory",
    ):
        out[col] = clean_opt_str(out[col])
    _clean_coords(out, "lat", "lon")
    _clean_coords(out, "building_cent_lat", "building_cent_lng")
    if out["polling_place_id"].isna().any():
        raise ValueError("chen_2016_polling_buildings contains null polling_place_id.")
    out = out.drop_duplicates(subset=["polling_place_id"], keep="first")
    out = out.sort_values(["polling_place_id"], kind="mergesort").reset_index(drop=True)
    typed = apply_arrow_schema(out, CHEN_BUILDINGS_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="chen_2016_polling_buildings",
    )
    return typed


def normalize_chen_site_bg_wait_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize Chen et al. (2022) site x block-group summary."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), CHEN_SITE_BG_SCHEMA)
    out = project_allowlist_columns(df, CHEN_SITE_BG_ALLOWLIST, strict=True)
    out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["block_group_fips"] = clean_opt_str(out["block_group_fips"])
    out["facility_category"] = clean_opt_str(out["facility_category"])
    for col in ("polling_place_id", "county_fips_2020", "block_group_fips", "voter_obs_n"):
        if out[col].isna().any():
            raise ValueError(f"chen_2016_site_bg_wait_summary contains null required {col!r}.")
    out = out.drop_duplicates(
        subset=["polling_place_id", "county_fips_2020", "block_group_fips"],
        keep="first",
    )
    out = out.sort_values(
        ["county_fips_2020", "polling_place_id", "block_group_fips"],
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, CHEN_SITE_BG_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="chen_2016_site_bg_wait_summary",
    )
    return typed


def normalize_ri_ds200_calibration(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize RI 2018 DS200 scanner calibration summary."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), RI_DS200_SCHEMA)
    out = project_allowlist_columns(df, RI_DS200_ALLOWLIST, strict=True)
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["municipality_name"] = clean_opt_str(out["municipality_name"])
    out["top_error_scan_type"] = clean_opt_str(out["top_error_scan_type"])
    for col in ("county_fips_2022", "district", "precinct", "machine", "total_scans"):
        if out[col].isna().any():
            raise ValueError(f"ri_2018_ds200_scanner_calibration contains null required {col!r}.")
    bad_fips = sorted(set(out["county_fips_2022"].dropna().tolist()) - VALID_RI_COUNTY_FIPS)
    if bad_fips:
        raise ValueError(f"Invalid Rhode Island county_fips_2022 value(s): {bad_fips!r}")
    out = out.drop_duplicates(subset=["district", "precinct", "machine"], keep="first")
    out = out.sort_values(["district", "precinct", "machine"], kind="mergesort").reset_index(
        drop=True
    )
    typed = apply_arrow_schema(out, RI_DS200_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="ri_2018_ds200_scanner_calibration",
    )
    return typed


def normalize_fl_evid_5min_checkins(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, enforce k>=11 suppression, and type-normalize FL EViD 5-min rollups."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), FL_EVID_SCHEMA)
    out = project_allowlist_columns(df, FL_EVID_ALLOWLIST, strict=True)
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["county_code"] = clean_opt_str(out["county_code"]).str.upper()
    out["county_name"] = clean_opt_str(out["county_name"])
    out["voting_date"] = clean_opt_str(out["voting_date"])
    out["polling_location"] = clean_opt_str(out["polling_location"])
    out["bucket_5min_local"] = clean_opt_str(out["bucket_5min_local"])
    for col in (
        "county_fips_2022",
        "election_year",
        "voting_date",
        "polling_location",
        "bucket_5min_local",
        "total_checkins",
    ):
        if out[col].isna().any():
            raise ValueError(f"fl_2012_2016_evid_5min_checkins contains null required {col!r}.")

    # Fail-closed verification that no demographic cell violates k>=11 suppression.
    demo_cols = (
        "white_checkins_k11",
        "black_checkins_k11",
        "hispanic_checkins_k11",
        "asian_other_unknown_checkins_k11",
    )
    for col in demo_cols:
        vals = pd.to_numeric(out[col], errors="coerce")
        small_cell = (vals > 0) & (vals < EVID_K_ANONYMITY_THRESHOLD)
        if small_cell.any():
            raise ValueError(
                f"k>={EVID_K_ANONYMITY_THRESHOLD} suppression violation in {col!r}: "
                f"{int(small_cell.sum())} small cell(s) detected."
            )
    small_total_with_demo = (pd.to_numeric(out["total_checkins"]) < EVID_K_ANONYMITY_THRESHOLD) & (
        out[list(demo_cols)].notna().any(axis=1)
    )
    if small_total_with_demo.any():
        raise ValueError(
            "k>=11 suppression violation: non-null demographic count where total_checkins < 11."
        )

    out = out.drop_duplicates(
        subset=[
            "county_fips_2022",
            "election_year",
            "voting_date",
            "polling_location",
            "bucket_5min_local",
        ],
        keep="first",
    )
    out = out.sort_values(
        [
            "election_year",
            "county_fips_2022",
            "voting_date",
            "polling_location",
            "bucket_5min_local",
        ],
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, FL_EVID_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="fl_2012_2016_evid_5min_checkins",
    )
    return typed


def normalize_nc_polling_places(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize NC 2020-2026 polling-place panel."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), NC_POLLS_SCHEMA)
    out = project_allowlist_columns(df, NC_POLLS_ALLOWLIST, strict=True)
    out["election_dt"] = clean_opt_str(out["election_dt"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    for col in (
        "county_name",
        "polling_place_id",
        "polling_place_name",
        "precinct_name",
        "street_address",
        "city",
        "zip_code",
        "site_key_norm",
    ):
        out[col] = clean_opt_str(out[col])
    for col in ("election_dt", "county_fips_2022", "precinct_name", "polling_place_id"):
        if out[col].isna().any():
            raise ValueError(f"nc_2020_2026_polling_places contains null required {col!r}.")
    out = out.drop_duplicates(
        subset=["election_dt", "county_fips_2022", "precinct_name", "polling_place_id"],
        keep="first",
    )
    out = out.sort_values(
        ["election_dt", "county_fips_2022", "precinct_name", "polling_place_id"],
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, NC_POLLS_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="nc_2020_2026_polling_places",
    )
    return typed


def normalize_nc_early_vote_site_daily(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize NC 2020-2026 physical early-voting site load."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), NC_EV_DAILY_SCHEMA)
    out = project_allowlist_columns(df, NC_EV_DAILY_ALLOWLIST, strict=True)
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    for col in (
        "county_name",
        "election_dt",
        "site_name",
        "ballot_rtn_dt",
        "voting_mode",
        "raw_ballot_req_type",
    ):
        out[col] = clean_opt_str(out[col])
    for col in (
        "county_fips_2022",
        "election_dt",
        "site_name",
        "ballot_rtn_dt",
        "voting_mode",
        "total_checkins",
    ):
        if out[col].isna().any():
            raise ValueError(f"nc_2020_2026_early_vote_site_daily contains null required {col!r}.")
    bad_modes = sorted(set(out["voting_mode"].dropna().tolist()) - VALID_NC_VOTING_MODES)
    if bad_modes:
        raise ValueError(
            f"nc_2020_2026_early_vote_site_daily accepts only physical early voting "
            f"{sorted(VALID_NC_VOTING_MODES)!r}, got {bad_modes!r}."
        )
    bad_dates = [
        str(v)
        for v in out["ballot_rtn_dt"].dropna().unique().tolist()
        if not _ISO_DAY_RE.match(str(v))
    ]
    if bad_dates:
        raise ValueError(
            f"nc_2020_2026_early_vote_site_daily contains unreturned or non-ISO ballot_rtn_dt: "
            f"{bad_dates[:5]!r}"
        )
    if (out["site_name"] == "MAIL_OR_UNSPECIFIED").any():
        raise ValueError(
            "nc_2020_2026_early_vote_site_daily cannot contain MAIL_OR_UNSPECIFIED rows."
        )
    out = out.drop_duplicates(
        subset=["county_fips_2022", "election_dt", "site_name", "ballot_rtn_dt", "voting_mode"],
        keep="first",
    )
    out = out.sort_values(
        ["election_dt", "county_fips_2022", "ballot_rtn_dt", "site_name", "voting_mode"],
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, NC_EV_DAILY_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="nc_2020_2026_early_vote_site_daily",
    )
    return typed


def normalize_socrata_county_polls_dropboxes(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize live Socrata county polls/drop-boxes."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), SOCRATA_POLLS_SCHEMA)
    out = project_allowlist_columns(df, SOCRATA_POLLS_ALLOWLIST, strict=True)
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    for col in (
        "source_dataset_id",
        "source_portal_host",
        "jurisdiction_name",
        "record_kind",
        "record_id",
        "facility_name",
        "street_address",
        "city",
        "zip_code",
        "precinct_code",
        "site_status",
        "schedule_text",
        "election_date",
        "observation_date",
    ):
        out[col] = clean_opt_str(out[col])
    for col in ("source_dataset_id", "county_fips_2022", "state_abbr", "record_kind", "record_id"):
        if out[col].isna().any():
            raise ValueError(f"socrata_county_polls_dropboxes_w7d contains null required {col!r}.")
    bad_kinds = sorted(set(out["record_kind"].dropna().tolist()) - VALID_SOCRATA_RECORD_KINDS)
    if bad_kinds:
        raise ValueError(f"Unsupported Socrata record_kind value(s): {bad_kinds!r}")
    _clean_coords(out, "lat", "lon")
    out = out.drop_duplicates(
        subset=["source_dataset_id", "county_fips_2022", "record_id"],
        keep="first",
    )
    out = out.sort_values(
        ["source_dataset_id", "county_fips_2022", "record_id"],
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, SOCRATA_POLLS_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="socrata_county_polls_dropboxes_w7d",
    )
    return typed


def _assert_parquet_schema_matches(
    parquet_path: Path,
    expected_schema: pa.Schema,
    *,
    label: str,
) -> None:
    actual = pq.read_schema(parquet_path)
    expected_pairs = [(f.name, f.type) for f in expected_schema]
    actual_pairs = [(f.name, f.type) for f in actual]
    if actual_pairs != expected_pairs:
        raise ValueError(
            f"Arrow schema mismatch for {label} ({parquet_path.name}): "
            f"expected {len(expected_pairs)} cols, got {len(actual_pairs)} cols."
        )


def _load_verified_table(
    parquet_path: Path,
    schema: pa.Schema,
    normalizer: Any,
    *,
    label: str,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(target, schema, label=label)
    return normalizer(pd.read_parquet(target))


def load_chen_county_wait_times(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``chen_2016_county_wait_times.parquet``."""
    return _load_verified_table(
        path,
        CHEN_COUNTY_SCHEMA,
        normalize_chen_county_wait_times,
        label="chen_2016_county_wait_times",
        verify_receipt=verify_receipt,
    )


def load_chen_polling_buildings(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``chen_2016_polling_buildings.parquet``."""
    return _load_verified_table(
        path,
        CHEN_BUILDINGS_SCHEMA,
        normalize_chen_polling_buildings,
        label="chen_2016_polling_buildings",
        verify_receipt=verify_receipt,
    )


def load_chen_site_bg_wait_summary(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``chen_2016_site_bg_wait_summary.parquet``."""
    return _load_verified_table(
        path,
        CHEN_SITE_BG_SCHEMA,
        normalize_chen_site_bg_wait_summary,
        label="chen_2016_site_bg_wait_summary",
        verify_receipt=verify_receipt,
    )


def load_ri_ds200_calibration(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``ri_2018_ds200_scanner_calibration.parquet``."""
    return _load_verified_table(
        path,
        RI_DS200_SCHEMA,
        normalize_ri_ds200_calibration,
        label="ri_2018_ds200_scanner_calibration",
        verify_receipt=verify_receipt,
    )


def load_fl_evid_5min_checkins(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``fl_2012_2016_evid_5min_checkins.parquet``."""
    return _load_verified_table(
        path,
        FL_EVID_SCHEMA,
        normalize_fl_evid_5min_checkins,
        label="fl_2012_2016_evid_5min_checkins",
        verify_receipt=verify_receipt,
    )


def load_nc_polling_places(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``nc_2020_2026_polling_places.parquet``."""
    return _load_verified_table(
        path,
        NC_POLLS_SCHEMA,
        normalize_nc_polling_places,
        label="nc_2020_2026_polling_places",
        verify_receipt=verify_receipt,
    )


def load_nc_early_vote_site_daily(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``nc_2020_2026_early_vote_site_daily.parquet``."""
    return _load_verified_table(
        path,
        NC_EV_DAILY_SCHEMA,
        normalize_nc_early_vote_site_daily,
        label="nc_2020_2026_early_vote_site_daily",
        verify_receipt=verify_receipt,
    )


def load_socrata_county_polls_dropboxes(path: Path, *, verify_receipt: bool = True) -> pd.DataFrame:
    """Load and verify ``socrata_county_polls_dropboxes_w7d.parquet``."""
    return _load_verified_table(
        path,
        SOCRATA_POLLS_SCHEMA,
        normalize_socrata_county_polls_dropboxes,
        label="socrata_county_polls_dropboxes_w7d",
        verify_receipt=verify_receipt,
    )


def run(
    data_dir: Path | None = None,
    *,
    artifact_dir: Path | None = None,
    verify_receipt: bool = True,
) -> dict[str, Path]:
    """Ingest available receipt-backed W7-D calibration Parquets into ``companions_local``."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    written: dict[str, Path] = {}
    if artifact_dir is None:
        return written

    root = Path(artifact_dir)
    dispatch: tuple[tuple[str, str, Any, EntityGrain], ...] = (
        (
            "chen_2016_county_wait_times",
            CHEN_COUNTY_PARQUET_NAME,
            load_chen_county_wait_times,
            "voter_aggregate",
        ),
        (
            "chen_2016_polling_buildings",
            CHEN_BUILDINGS_PARQUET_NAME,
            load_chen_polling_buildings,
            "public_facility",
        ),
        (
            "chen_2016_site_bg_wait_summary",
            CHEN_SITE_BG_PARQUET_NAME,
            load_chen_site_bg_wait_summary,
            "voter_aggregate",
        ),
        (
            "ri_2018_ds200_scanner_calibration",
            RI_DS200_PARQUET_NAME,
            load_ri_ds200_calibration,
            "public_facility",
        ),
        (
            "fl_2012_2016_evid_5min_checkins",
            FL_EVID_PARQUET_NAME,
            load_fl_evid_5min_checkins,
            "voter_aggregate",
        ),
        (
            "nc_2020_2026_polling_places",
            NC_POLLS_PARQUET_NAME,
            load_nc_polling_places,
            "public_facility",
        ),
        (
            "nc_2020_2026_early_vote_site_daily",
            NC_EV_DAILY_PARQUET_NAME,
            load_nc_early_vote_site_daily,
            "voter_aggregate",
        ),
        (
            "socrata_county_polls_dropboxes_w7d",
            SOCRATA_POLLS_PARQUET_NAME,
            load_socrata_county_polls_dropboxes,
            "public_facility",
        ),
    )

    for key, filename, loader, grain in dispatch:
        src = root / filename
        if not src.is_file():
            continue
        df = loader(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / filename
        write_parquet_with_receipt(
            df,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain=grain,
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written[key] = out_path
        logger.info(f"Staged {len(df)} rows for {key} -> {out_path}")

    return written


__all__: Sequence[str] = (
    "CHEN_BUILDINGS_ALLOWLIST",
    "CHEN_BUILDINGS_PARQUET_NAME",
    "CHEN_BUILDINGS_SCHEMA",
    "CHEN_COUNTY_ALLOWLIST",
    "CHEN_COUNTY_PARQUET_NAME",
    "CHEN_COUNTY_SCHEMA",
    "CHEN_SITE_BG_ALLOWLIST",
    "CHEN_SITE_BG_PARQUET_NAME",
    "CHEN_SITE_BG_SCHEMA",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "EVID_K_ANONYMITY_THRESHOLD",
    "FL_EVID_ALLOWLIST",
    "FL_EVID_COUNTY_MAP",
    "FL_EVID_PARQUET_NAME",
    "FL_EVID_SCHEMA",
    "NC_EV_DAILY_ALLOWLIST",
    "NC_EV_DAILY_PARQUET_NAME",
    "NC_EV_DAILY_SCHEMA",
    "NC_POLLS_ALLOWLIST",
    "NC_POLLS_PARQUET_NAME",
    "NC_POLLS_SCHEMA",
    "RI_DISTRICT_TO_COUNTY",
    "RI_DS200_ALLOWLIST",
    "RI_DS200_PARQUET_NAME",
    "RI_DS200_SCHEMA",
    "SOCRATA_POLLS_ALLOWLIST",
    "SOCRATA_POLLS_PARQUET_NAME",
    "SOCRATA_POLLS_SCHEMA",
    "VALID_NC_VOTING_MODES",
    "VALID_RI_COUNTY_FIPS",
    "apply_k11_demographic_suppression",
    "canonicalize_nc_site_key",
    "harmonize_nc_voting_mode",
    "load_chen_county_wait_times",
    "load_chen_polling_buildings",
    "load_chen_site_bg_wait_summary",
    "load_fl_evid_5min_checkins",
    "load_nc_early_vote_site_daily",
    "load_nc_polling_places",
    "load_ri_ds200_calibration",
    "load_socrata_county_polls_dropboxes",
    "normalize_chen_county_wait_times",
    "normalize_chen_polling_buildings",
    "normalize_chen_site_bg_wait_summary",
    "normalize_fl_evid_5min_checkins",
    "normalize_nc_early_vote_site_daily",
    "normalize_nc_polling_places",
    "normalize_ri_ds200_calibration",
    "normalize_socrata_county_polls_dropboxes",
    "run",
)
