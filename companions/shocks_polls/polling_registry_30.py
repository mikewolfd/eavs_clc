"""Tier A declarative National Polling Place / Drop-Box Registry & USPS SPM API.

Provides two zero-key, zero-WAF Tier A data pipelines:
1. **National Live Polling Place & Drop-Box Registry (`POLLING_FEED_REGISTRY`):**
   Config-driven multi-protocol harvester covering 9 statewide feeds (AK, DC, DE, IA, MD, NC, SC,
   TN, VA) and major metro/county feeds (see ``POLLING_FEED_REGISTRY``) across 5 clean
   protocol drivers:
   - ``arcgis`` (ArcGIS FeatureServer/MapServer pagination with WGS84 ``outSR=4326``)
   - ``socrata`` (SODA JSON pagination with GeoJSON point extraction)
   - ``carto_csv`` (Carto SQL CSV with PostGIS ``ST_X``/``ST_Y`` projection — Philadelphia)
   - ``kml_xml`` (Google My Maps KML parsed strictly via stdlib ``xml.etree.ElementTree`` —
     Salt Lake)
   - ``csv_or_excel_calamine`` (UTF-16 LE BOM + TAB CSV for NC, leading-space header CSV for SC,
     and ``.xlsx``/``.xls`` strictly via ``python_calamine`` for MD, NC EV, VA ELECT)

   Every feed normalizes into one unified canonical ``public_facility`` schema passing
   :func:`companions.common.assert_entity_grain_pii_clean`, stripping staff creator/editor/email
   attributes (e.g., Cuyahoga ``Creator``/``Editor``, Nashville ``Email``, Fairfax
   ``CREATED_USER``, Somerset ``CONTACT``/``PHONE``) and fixing upstream quirks (e.g., LA County
   ``PC_BuldingAddress`` typo, Nashville ``\\r\\n`` suffixes, King County ``\\n`` in ``DRIVEUP``).

2. **USPS Service Performance Measurement (SPM) Zero-WAF API (`fetch_usps_spm_election_mail`):**
   Queries ``POST https://spm.usps.com/api/officialScore/toDate/get`` for ``Weekly``/``Monthly``/
   ``Quarterly`` national, District, ZIP3, or ZIP5 on-time scores across both Election Mail
   (``First-Class Mail Election Mail``) and Single-Piece First-Class Mail
   (``First-Class Mail Single-Piece Letters/Postcards``), outputting a ``voter_aggregate``
   Parquet table (``usps_spm_election_mail.parquet``) + ``.sha256.json`` receipt.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass, field
from datetime import date, timedelta
from hashlib import sha256
import io
import json
from pathlib import Path
import re
from typing import Any, Literal
import xml.etree.ElementTree as ET

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
from python_calamine import CalamineWorkbook

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    fetch_arcgis_paginated,
    fetch_socrata_paginated,
    fetch_with_content_guard,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.shocks_polls.publici_polling import parse_us_address_parts
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "polling_registry_30"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "public_facility"
CONNECTOR_SUBDIR: str = "shocks_polls/polling_registry"

POLLING_REGISTRY_PARQUET_NAME: str = "polling_places_national_registry.parquet"
USPS_SPM_PARQUET_NAME: str = "usps_spm_election_mail.parquet"

USPS_SPM_ENDPOINT: str = "https://spm.usps.com/api/officialScore/toDate/get"
USPS_SPM_ZIP_LOOKUP_URL: str = "https://spm.usps.com/api/zip/getAreaDistrictByZip5"

FeedDriver = Literal["arcgis", "socrata", "carto_csv", "kml_xml", "csv_or_excel_calamine"]
FeedScope = Literal["statewide", "metro_county"]
SiteType = Literal["election_day", "early_voting", "drop_box", "vote_center"]
UspsTimePeriod = Literal["Weekly", "Monthly", "Quarterly"]

VALID_SITE_TYPES: frozenset[str] = frozenset(
    {"election_day", "early_voting", "drop_box", "vote_center"}
)

USPS_MAIL_CLASS_TO_PRODT: dict[str, str] = {
    "election_mail": "First-Class Mail Election Mail",
    "single_piece_first_class": "First-Class Mail Single-Piece Letters/Postcards",
    "first_class_all": "First-Class Mail All",
}
USPS_PRODT_TO_MAIL_CLASS: dict[str, str] = {
    v.lower(): k for k, v in USPS_MAIL_CLASS_TO_PRODT.items()
}
DEFAULT_USPS_MAIL_CLASSES: tuple[str, ...] = (
    "election_mail",
    "single_piece_first_class",
)

_WS_RE = re.compile(r"\s+")
_ZIP5_RE = re.compile(r"\b(\d{5})(?:-\d{4})?\b")
_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"just a moment...",
)
_BR_SPLIT_RE = re.compile(r"<\s*br\s*/?\s*>", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_KML_NS = {"kml": "http://www.opengis.net/kml/2.2"}

_ADA_TRUE_TOKENS: frozenset[str] = frozenset(
    {"y", "yes", "true", "1", "a", "f", "full", "accessible", "compliant", "ada", "handicap"}
)
_ADA_FALSE_TOKENS: frozenset[str] = frozenset(
    {
        "n",
        "no",
        "false",
        "0",
        "none",
        "ncr",
        "inaccessible",
        "not accessible",
        "non-compliant",
        "u",
        "unknown",
    }
)

POLLING_REGISTRY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("feed_id", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("site_type", pa.string()),
    ("facility_name", pa.string()),
    ("facility_street_address", pa.string()),
    ("facility_city", pa.string()),
    ("facility_state", pa.string()),
    ("facility_zip", pa.string()),
    ("lat", pa.float64()),
    ("lon", pa.float64()),
    ("ada_accessible", pa.bool_()),
    ("source_url", pa.string()),
)

USPS_SPM_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("week", pa.string()),
    ("rptg_start_date", pa.string()),
    ("rptg_end_date", pa.string()),
    ("time_period", pa.string()),
    ("geo_level", pa.string()),
    ("geo_id", pa.string()),
    ("zcta3", pa.string()),
    ("district_name", pa.string()),
    ("mail_class", pa.string()),
    ("prodt", pa.string()),
    ("on_time_pct", pa.float64()),
    ("on_time_plus1_pct", pa.float64()),
    ("avg_days_to_deliver", pa.float64()),
    ("overall_moe_pct", pa.float64()),
    ("low_volume_ind", pa.bool_()),
    ("force_majeure", pa.bool_()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "polling_places_national_registry": DatasetSpec(
        dataset_id="shocks_polls_polling_places_national_registry",
        table_name="polling_places_national_registry",
        tier="A",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Single-county metro polling feeds carry 5-digit county_fips_2022 linking to "
                    "single-PK dim_county_2022; statewide feeds resolve via State_Abbr + "
                    "jurisdiction_name."
                ),
            ),
        ),
        concept_tags={"facility_name": "polling-place-site"},
        caveats=(
            "Live operational registry combining zero-WAF public GIS/SODA/Carto/KML/CSV/Excel "
            "feeds (see POLLING_FEED_REGISTRY); coverage reflects participating states and major "
            "metros.",
            "Staff creator/editor/email/contact fields are stripped strictly before output.",
        ),
        description=(
            "Unified canonical public_facility registry of live Election Day polling places, "
            "early voting sites, vote centers, and mail ballot drop boxes."
        ),
        physical_name=POLLING_REGISTRY_PARQUET_NAME,
        tags=("polling_places", "drop_boxes", "gis", "national_registry"),
    ),
    "usps_spm_election_mail": DatasetSpec(
        dataset_id="shocks_polls_usps_spm_election_mail",
        table_name="usps_spm_election_mail",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "week", "geo_level", "geo_id", "mail_class"),
        caveats=(
            "USPS suppresses or widens geoLevel when volume is low (low_volume_ind=True) or "
            "margin of error exceeds 5%.",
            "zcta3 is populated strictly for ZIP3/ZIP5 queries and null for nation/area/district.",
        ),
        description=(
            "USPS Service Performance Measurement (SPM) on-time delivery scores for Election Mail "
            "and Single-Piece First-Class Mail."
        ),
        physical_name=USPS_SPM_PARQUET_NAME,
        tags=("usps", "mail_ballots", "service_performance"),
    ),
}


@dataclass(frozen=True)
class PollingFeedSpec:
    """Declarative specification for one live zero-WAF polling-place or drop-box feed."""

    feed_id: str
    state_abbr: str
    county_fips_2022: str | None
    jurisdiction_name: str
    scope: FeedScope
    site_type: SiteType
    driver: FeedDriver
    url: str
    name_fields: tuple[str, ...]
    address_fields: tuple[str, ...]
    address_concat_fields: tuple[str, ...] = ()
    city_fields: tuple[str, ...] = ()
    zip_fields: tuple[str, ...] = ()
    jurisdiction_fields: tuple[str, ...] = ()
    lat_fields: tuple[str, ...] = ()
    lon_fields: tuple[str, ...] = ()
    ada_fields: tuple[str, ...] = ()
    site_type_field: str | None = None
    driver_options: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class UspsSpmGeoTarget:
    """Geographic target for a USPS SPM ``officialScore/toDate/get`` query."""

    geo_level: Literal["nation", "area", "district", "zip3", "zip5"] = "nation"
    orgn_area: str = "-1"
    orgn_dist: str = "-1"
    orgn_zip3: str = "-1"
    orgn_zip5: str = "-1"
    destn_area: str = "-1"
    destn_dist: str = "-1"
    destn_zip3: str = "-1"
    destn_zip5: str = "-1"


# Live-verified zero-WAF feeds (9 statewide jurisdictions + major metro/county feeds).
POLLING_FEED_REGISTRY: tuple[PollingFeedSpec, ...] = (
    # --- Statewide Feeds (9 states/DC, 14 distinct feeds) ---
    PollingFeedSpec(
        feed_id="ak_state_ed",
        state_abbr="AK",
        county_fips_2022=None,
        jurisdiction_name="Alaska Statewide",
        scope="statewide",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services3.arcgis.com/AhVzMlCdMxpkPzPE/arcgis/rest/services/"
            "AK_Election_Geography/FeatureServer/2"
        ),
        name_fields=("Facility_Name", "NAME"),
        address_fields=("Address", "ADDRESS"),
        city_fields=("City", "CITY"),
        zip_fields=("Zip", "ZIP"),
        jurisdiction_fields=("City", "Precinct_Number"),
    ),
    PollingFeedSpec(
        feed_id="dc_state_db",
        state_abbr="DC",
        county_fips_2022="11001",
        jurisdiction_name="District of Columbia",
        scope="statewide",
        site_type="drop_box",
        driver="arcgis",
        url="https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/Government_Operations/MapServer/8",
        name_fields=("LOCATION", "MDB"),
        address_fields=("ADDRESS", "MAR_MATCHADDRESS"),
        zip_fields=("MAR_ZIPCODE",),
    ),
    PollingFeedSpec(
        feed_id="dc_state_ed",
        state_abbr="DC",
        county_fips_2022="11001",
        jurisdiction_name="District of Columbia",
        scope="statewide",
        site_type="election_day",
        driver="arcgis",
        url="https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/Government_Operations/MapServer/9",
        name_fields=("LOCATION", "EARLY_VOTE_CENTER"),
        address_fields=("ADDRESS",),
        zip_fields=("MAR_ZIPCODE",),
        ada_fields=("ACCESSIBILITY",),
    ),
    PollingFeedSpec(
        feed_id="dc_state_ev",
        state_abbr="DC",
        county_fips_2022="11001",
        jurisdiction_name="District of Columbia",
        scope="statewide",
        site_type="early_voting",
        driver="arcgis",
        url="https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/Government_Operations/MapServer/10",
        name_fields=("LOCATION", "EARLY_VOTE_CENTER"),
        address_fields=("ADDRESS",),
        zip_fields=("MAR_ZIPCODE",),
        ada_fields=("ACCESSIBILITY",),
    ),
    PollingFeedSpec(
        feed_id="de_state_ed",
        state_abbr="DE",
        county_fips_2022=None,
        jurisdiction_name="Delaware Statewide",
        scope="statewide",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/bFDgLqS5IyUBQLAd/arcgis/rest/services/"
            "PollingPlaces_EarlyVoting_2025_gdb/FeatureServer/3"
        ),
        name_fields=("POLLING_PLACE_NAME",),
        address_fields=("ADDRESS", "POLLING_PLACE_ADDRESS"),
        city_fields=("CITY",),
        zip_fields=("ZIP",),
        jurisdiction_fields=("COUNTY", "CITY"),
        lat_fields=("LATITUDE",),
        lon_fields=("LONGITUDE",),
    ),
    PollingFeedSpec(
        feed_id="de_state_ev",
        state_abbr="DE",
        county_fips_2022=None,
        jurisdiction_name="Delaware Statewide",
        scope="statewide",
        site_type="early_voting",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/bFDgLqS5IyUBQLAd/arcgis/rest/services/"
            "PollingPlaces_EarlyVoting_2025_gdb/FeatureServer/5"
        ),
        name_fields=("EARLY_VOTING_LOCATION",),
        address_fields=("ADDRESS",),
        city_fields=("CITY",),
        zip_fields=("ZIP",),
        jurisdiction_fields=("COUNTY",),
    ),
    PollingFeedSpec(
        feed_id="ia_state_ed",
        state_abbr="IA",
        county_fips_2022=None,
        jurisdiction_name="Iowa Statewide",
        scope="statewide",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services2.arcgis.com/KhKjlwEBlPJd6v51/arcgis/rest/services/"
            "IowaPollingPlaces/FeatureServer/0"
        ),
        name_fields=("PollingPlaceName",),
        address_fields=("PhysicalAddress",),
        city_fields=("City",),
        zip_fields=("Zipcode",),
        jurisdiction_fields=("County",),
    ),
    PollingFeedSpec(
        feed_id="md_state_ed",
        state_abbr="MD",
        county_fips_2022=None,
        jurisdiction_name="Maryland Statewide",
        scope="statewide",
        site_type="election_day",
        driver="csv_or_excel_calamine",
        url=(
            "https://elections.maryland.gov/elections/2026/"
            "PREEX-007_MDVOTERSPrecinctsandPollingPlaceReferenceFiles-2026-10-21-5-23-18_PM.xlsx"
        ),
        name_fields=("POLL_NAME",),
        address_fields=("POLL_ADDRESS1",),
        city_fields=("CITY",),
        zip_fields=("ZIP",),
        jurisdiction_fields=("COUNTY_NAME",),
        driver_options={"file_kind": "xlsx"},
    ),
    PollingFeedSpec(
        feed_id="nc_state_ed",
        state_abbr="NC",
        county_fips_2022=None,
        jurisdiction_name="North Carolina Statewide",
        scope="statewide",
        site_type="election_day",
        driver="csv_or_excel_calamine",
        url="https://s3.amazonaws.com/dl.ncsbe.gov/ENRS/2026_11_03/polling_place_20261103.csv",
        name_fields=("polling_place_name",),
        address_fields=("street_address",),
        city_fields=("city",),
        zip_fields=("zip",),
        jurisdiction_fields=("county_name",),
        driver_options={"file_kind": "csv", "encoding": "utf-16", "delimiter": "\t"},
    ),
    PollingFeedSpec(
        feed_id="nc_state_ev",
        state_abbr="NC",
        county_fips_2022=None,
        jurisdiction_name="North Carolina Statewide",
        scope="statewide",
        site_type="early_voting",
        driver="csv_or_excel_calamine",
        url=(
            "https://s3.amazonaws.com/dl.ncsbe.gov/One-Stop_Early_Voting/2026/"
            "Early_Voting_Site_List_November_2026.xls"
        ),
        name_fields=("facility_name",),
        address_fields=("facility_street_address",),
        city_fields=("facility_city",),
        zip_fields=("facility_zip",),
        jurisdiction_fields=("county_name",),
        driver_options={"file_kind": "xls", "nc_ev_multiline": True},
    ),
    PollingFeedSpec(
        feed_id="sc_state_ed",
        state_abbr="SC",
        county_fips_2022=None,
        jurisdiction_name="South Carolina Statewide",
        scope="statewide",
        site_type="election_day",
        driver="csv_or_excel_calamine",
        url="https://vrems.scvotes.sc.gov/Statistics/ExportSearchResults",
        name_fields=("Polling Location",),
        address_fields=("Polling Location Address",),
        jurisdiction_fields=("County Name",),
        driver_options={"file_kind": "csv", "strip_headers": True, "parse_combined_address": True},
    ),
    PollingFeedSpec(
        feed_id="tn_state_ed",
        state_abbr="TN",
        county_fips_2022=None,
        jurisdiction_name="Tennessee Statewide",
        scope="statewide",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://tnmap.tn.gov/arcgis/rest/services/COMMUNITY/"
            "ELECTIONS_POLLING_PLACES/MapServer/0"
        ),
        name_fields=("Polling_Location",),
        address_fields=("full_address",),
        city_fields=("City",),
        zip_fields=("Zip_5",),
        jurisdiction_fields=("CountyName",),
    ),
    PollingFeedSpec(
        feed_id="va_state_gis_ed",
        state_abbr="VA",
        county_fips_2022=None,
        jurisdiction_name="Virginia Statewide",
        scope="statewide",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services5.arcgis.com/M3dium4ePYpmdT4B/arcgis/rest/services/"
            "Current_Voter_Polling_Locations/FeatureServer/0"
        ),
        name_fields=("PollLoc_Name",),
        address_fields=("PollLoc_AddressLine_1",),
        city_fields=("PollLoc_City",),
        zip_fields=("PollLoc_Zip",),
        jurisdiction_fields=("PollLoc_LocalityName", "LocalityName"),
        ada_fields=("PollLoc_ADACompliant",),
    ),
    PollingFeedSpec(
        feed_id="va_state_elect_xlsx",
        state_abbr="VA",
        county_fips_2022=None,
        jurisdiction_name="Virginia Statewide",
        scope="statewide",
        site_type="election_day",
        driver="csv_or_excel_calamine",
        url=(
            "https://www.elections.virginia.gov/media/registration-statistics/"
            "2026-November-General.xlsx"
        ),
        name_fields=("Polling Location Name",),
        address_fields=("Polling Location Address Line 1",),
        city_fields=("Polling Location City",),
        zip_fields=("Polling Location Zip", "Polling Location Zip Code"),
        jurisdiction_fields=("Polling Location Locality Name",),
        driver_options={"file_kind": "xlsx"},
    ),
    # --- Major Metro / County Feeds (34 live-verified feeds) ---
    PollingFeedSpec(
        feed_id="az_maricopa_vc",
        state_abbr="AZ",
        county_fips_2022="04013",
        jurisdiction_name="Maricopa County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url=(
            "https://services.arcgis.com/ykpntM6e3tHvzKRJ/arcgis/rest/services/"
            "Maricopa_County_Vote_Centers/FeatureServer/0"
        ),
        name_fields=("FACNAME",),
        address_fields=("ADDRESS",),
        city_fields=("CITY",),
        zip_fields=("RZIP",),
        lat_fields=("Y",),
        lon_fields=("X",),
    ),
    PollingFeedSpec(
        feed_id="ca_la_vc",
        state_abbr="CA",
        county_fips_2022="06037",
        jurisdiction_name="Los Angeles County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url=(
            "https://services.arcgis.com/RmCCgQtiZLDCtblq/arcgis/rest/services/"
            "Election_Vote_Centers_(Current_Public)_view/FeatureServer/2"
        ),
        name_fields=("PC_BuildingName",),
        address_fields=("PC_BuildingAddress", "PC_BuldingAddress", "PC_BuildingFullAddress"),
        city_fields=("PC_BuildingCity",),
        zip_fields=("PC_BuildingZip",),
        lat_fields=("PC_Latitude",),
        lon_fields=("PC_Longitude",),
    ),
    PollingFeedSpec(
        feed_id="ca_la_db",
        state_abbr="CA",
        county_fips_2022="06037",
        jurisdiction_name="Los Angeles County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://services.arcgis.com/RmCCgQtiZLDCtblq/arcgis/rest/services/"
            "Election_VBMLocations_Current_Public_View/FeatureServer/1"
        ),
        name_fields=("PC_BuildingName",),
        # Upstream LA County RRCC schema contains the literal typo `PC_BuldingAddress`.
        address_fields=("PC_BuldingAddress", "PC_BuildingAddress", "PC_BuildingFullAddress"),
        city_fields=("PC_BuildingCity",),
        zip_fields=("PC_BuildingZip",),
        lat_fields=("PC_Latitude",),
        lon_fields=("PC_Longitude",),
    ),
    PollingFeedSpec(
        feed_id="co_denver_vc",
        state_abbr="CO",
        county_fips_2022="08031",
        jurisdiction_name="Denver County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/zdB7qR0BtYrg0Xpl/arcgis/rest/services/"
            "ElectionServices_11032026/FeatureServer/0"
        ),
        name_fields=("SERVICE_CENTER",),
        address_fields=("ADDRESS_LINE1",),
        city_fields=("CITY",),
        zip_fields=("ZIP",),
    ),
    PollingFeedSpec(
        feed_id="co_denver_db",
        state_abbr="CO",
        county_fips_2022="08031",
        jurisdiction_name="Denver County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/zdB7qR0BtYrg0Xpl/arcgis/rest/services/"
            "ElectionServices_11032026/FeatureServer/2"
        ),
        name_fields=("LOCATION_NAME",),
        address_fields=("LOCATION_ADDRESS",),
        driver_options={"parse_combined_address": True},
    ),
    PollingFeedSpec(
        feed_id="co_elpaso_db",
        state_abbr="CO",
        county_fips_2022="08041",
        jurisdiction_name="El Paso County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://gisservices.elpasoco.com/arcgis2/rest/services/HubPublic/"
            "BallotDropBoxes/FeatureServer/0"
        ),
        name_fields=("NAME",),
        address_fields=("ADDRESS",),
        driver_options={"parse_combined_address": True},
    ),
    PollingFeedSpec(
        feed_id="co_elpaso_vc",
        state_abbr="CO",
        county_fips_2022="08041",
        jurisdiction_name="El Paso County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url=(
            "https://gisservices.elpasoco.com/arcgis2/rest/services/HubPublic/"
            "VotingServicePollingCenterLocations/FeatureServer/0"
        ),
        name_fields=("NAME",),
        address_fields=("ADDRESS",),
        driver_options={"parse_combined_address": True},
    ),
    PollingFeedSpec(
        feed_id="ga_fulton_ed",
        state_abbr="GA",
        county_fips_2022="13121",
        jurisdiction_name="Fulton County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/AQDHTHDrZzfsFsB5/arcgis/rest/services/"
            "Voting_Polls/FeatureServer/0"
        ),
        name_fields=("Location", "LOCATION"),
        address_fields=("Address", "ADDRESS"),
    ),
    PollingFeedSpec(
        feed_id="ky_louisville_ed",
        state_abbr="KY",
        county_fips_2022="21111",
        jurisdiction_name="Jefferson County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://gis.lojic.org/maps/rest/services/LojicSolutions/OpenDataPolitical/MapServer/5",
        name_fields=("VOTE_LOC",),
        address_fields=("VOTE_ADD",),
    ),
    PollingFeedSpec(
        feed_id="la_ebr_ed",
        state_abbr="LA",
        county_fips_2022="22033",
        jurisdiction_name="East Baton Rouge Parish",
        scope="metro_county",
        site_type="election_day",
        driver="socrata",
        url="https://data.brla.gov/resource/9g8x-h7ij.json",
        name_fields=("location",),
        address_fields=("full_address", "address"),
        city_fields=("city",),
        zip_fields=("zip",),
    ),
    PollingFeedSpec(
        feed_id="ma_cambridge_ed",
        state_abbr="MA",
        county_fips_2022="25017",
        jurisdiction_name="Cambridge",
        scope="metro_county",
        site_type="election_day",
        driver="socrata",
        url="https://data.cambridgema.gov/resource/skya-cqyb.json",
        name_fields=("location",),
        address_fields=("address",),
    ),
    PollingFeedSpec(
        feed_id="ma_boston_ed",
        state_abbr="MA",
        county_fips_2022="25025",
        jurisdiction_name="Boston",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services.arcgis.com/sFnw0xNflSi8J0uh/arcgis/rest/services/"
            "Polling_Locations_2022/FeatureServer/4"
        ),
        name_fields=("USER_Location2", "USER_Location3"),
        address_fields=("Match_addr", "USER_Location3"),
        city_fields=("USER_City",),
        lat_fields=("Y",),
        lon_fields=("X",),
    ),
    PollingFeedSpec(
        feed_id="md_baltimore_county_ed",
        state_abbr="MD",
        county_fips_2022="24005",
        jurisdiction_name="Baltimore County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://bcgisdata.baltimorecountymd.gov/arcgis/rest/services/Political/Political/MapServer/0",
        name_fields=("FACILITY_NAME", "LABEL"),
        address_fields=("ADDRESS",),
        city_fields=("COMMUNITY",),
        zip_fields=("ZIP",),
    ),
    PollingFeedSpec(
        feed_id="md_pg_ev",
        state_abbr="MD",
        county_fips_2022="24033",
        jurisdiction_name="Prince George's County",
        scope="metro_county",
        site_type="early_voting",
        driver="arcgis",
        url="https://gis.princegeorgescountymd.gov/arcgis/rest/services/Elections/ELECTIONS/MapServer/0",
        name_fields=("NAME",),
        address_fields=("ADDRESS",),
        city_fields=("CITY",),
        zip_fields=("ZIP_CODE",),
    ),
    PollingFeedSpec(
        feed_id="md_pg_ed",
        state_abbr="MD",
        county_fips_2022="24033",
        jurisdiction_name="Prince George's County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://gis.princegeorgescountymd.gov/arcgis/rest/services/Elections/ELECTIONS/MapServer/2",
        name_fields=("NAME",),
        address_fields=("ADDRESS",),
        city_fields=("CITY",),
        zip_fields=("ZIP_CODE",),
    ),
    PollingFeedSpec(
        feed_id="mi_detroit_ed",
        state_abbr="MI",
        county_fips_2022="26163",
        jurisdiction_name="Detroit",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services2.arcgis.com/qvkbeam7Wirps6zC/arcgis/rest/services/"
            "Election_Precincts/FeatureServer/0"
        ),
        name_fields=("polling_place_name",),
        address_fields=("polling_place_address",),
        zip_fields=("polling_place_zip_code",),
    ),
    PollingFeedSpec(
        feed_id="nj_somerset_db",
        state_abbr="NJ",
        county_fips_2022="34035",
        jurisdiction_name="Somerset County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://services2.arcgis.com/2g2XvfUywwLJoF2c/arcgis/rest/services/"
            "2026_Somerset_County_Elections_Ballot_Drop_Boxes/FeatureServer/0"
        ),
        name_fields=("BUILDING",),
        address_fields=("ADDRESS",),
        city_fields=("MUNICIPALITY",),
        driver_options={"parse_combined_address": True},
    ),
    PollingFeedSpec(
        feed_id="nv_clark_ed",
        state_abbr="NV",
        county_fips_2022="32003",
        jurisdiction_name="Clark County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://maps.clarkcountynv.gov/arcgis/rest/services/Elections/PollingPlaces/MapServer/0",
        name_fields=("NAME",),
        address_fields=("FULLADD",),
        city_fields=("CITY",),
        ada_fields=("HANDICAP",),
    ),
    PollingFeedSpec(
        feed_id="nv_clark_sched",
        state_abbr="NV",
        county_fips_2022="32003",
        jurisdiction_name="Clark County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url=(
            "https://maps.clarkcountynv.gov/arcgis/rest/services/Elections/"
            "CC_POLLPLACES_SCHEDULE/FeatureServer/0"
        ),
        name_fields=("NAME",),
        address_fields=("FULLADD",),
        city_fields=("CITY",),
        ada_fields=("HANDICAP",),
    ),
    PollingFeedSpec(
        feed_id="oh_cuyahoga_ed",
        state_abbr="OH",
        county_fips_2022="39035",
        jurisdiction_name="Cuyahoga County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services7.arcgis.com/GXM8JipKyc0m6HBi/arcgis/rest/services/"
            "Polling_Locations_(ALL)_point/FeatureServer/0"
        ),
        # Strictly project facility columns only; drops Creator/Editor staff PII fields.
        name_fields=("location_l", "Line_1"),
        address_fields=("location00", "Line_2"),
        city_fields=("city", "City"),
        lat_fields=("Latitude",),
        lon_fields=("Longitude",),
    ),
    PollingFeedSpec(
        feed_id="pa_philly_ed",
        state_abbr="PA",
        county_fips_2022="42101",
        jurisdiction_name="Philadelphia",
        scope="metro_county",
        site_type="election_day",
        driver="carto_csv",
        url="https://phl.carto.com/api/v2/sql",
        name_fields=("placename",),
        address_fields=("street_address",),
        zip_fields=("zip_code",),
        lat_fields=("lat",),
        lon_fields=("lon",),
        ada_fields=("accessibility_code",),
        driver_options={
            "sql": "SELECT *, ST_X(the_geom) AS lon, ST_Y(the_geom) AS lat FROM polling_places"
        },
    ),
    PollingFeedSpec(
        feed_id="pa_allegheny_ed",
        state_abbr="PA",
        county_fips_2022="42003",
        jurisdiction_name="Allegheny County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/vdNDkVykv9vEWFX4/arcgis/rest/services/"
            "PUBLIC_Polling_Places_(November_2020)/FeatureServer/0"
        ),
        name_fields=("USER_LOCATION_NAME",),
        address_fields=("USER_ADDRESS",),
        city_fields=("USER_CITY",),
        zip_fields=("USER_ZIPCODE",),
    ),
    PollingFeedSpec(
        feed_id="tn_nashville_ed",
        state_abbr="TN",
        county_fips_2022="47037",
        jurisdiction_name="Davidson County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services2.arcgis.com/HdTo6HJqh92wn4D8/arcgis/rest/services/"
            "Davidson_County_Voting_Locations_View/FeatureServer/0"
        ),
        # Whitespace cleanup trims trailing `\r\n` on FacilityName; omits Email PII.
        name_fields=("FacilityName",),
        address_fields=("Address",),
        city_fields=("City",),
        zip_fields=("ZipCode",),
    ),
    PollingFeedSpec(
        feed_id="tx_harris_ed",
        state_abbr="TX",
        county_fips_2022="48201",
        jurisdiction_name="Harris County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url="https://www.gis.hctx.net/arcgis/rest/services/Voting/VotingPolls/MapServer/0",
        name_fields=("Location",),
        address_fields=("Address",),
        city_fields=("City",),
        zip_fields=("Zip",),
        lat_fields=("Y",),
        lon_fields=("X",),
        ada_fields=("ADA_Status",),
        site_type_field="Type",
    ),
    PollingFeedSpec(
        feed_id="tx_bexar_ev",
        state_abbr="TX",
        county_fips_2022="48029",
        jurisdiction_name="Bexar County",
        scope="metro_county",
        site_type="early_voting",
        driver="arcgis",
        url="https://maps.bexar.org/arcgis/rest/services/EL/PollingLocationsEarly/MapServer/0",
        name_fields=("NAME", "LABEL"),
        address_fields=("ADDRESS",),
        city_fields=("CITY",),
        zip_fields=("ZIP",),
    ),
    PollingFeedSpec(
        feed_id="tx_bexar_ed",
        state_abbr="TX",
        county_fips_2022="48029",
        jurisdiction_name="Bexar County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://maps.bexar.org/arcgis/rest/services/EL/PollingLocationsElectionDay/MapServer/0",
        name_fields=("NAME", "LABEL"),
        address_fields=("ADDRESS",),
        city_fields=("CITY",),
        zip_fields=("ZIP",),
    ),
    PollingFeedSpec(
        feed_id="ut_saltlake_vc",
        state_abbr="UT",
        county_fips_2022="49035",
        jurisdiction_name="Salt Lake County",
        scope="metro_county",
        site_type="vote_center",
        driver="kml_xml",
        url="https://www.google.com/maps/d/kml?mid=1-ptFv1EJhPMwWyNDwWkxQC69OzK531o&forcekml=1",
        name_fields=("name",),
        address_fields=("address", "Street"),
        city_fields=("city", "City/State"),
        zip_fields=("zip",),
    ),
    PollingFeedSpec(
        feed_id="ut_saltlake_db",
        state_abbr="UT",
        county_fips_2022="49035",
        jurisdiction_name="Salt Lake County",
        scope="metro_county",
        site_type="drop_box",
        driver="kml_xml",
        url="https://www.google.com/maps/d/kml?mid=1HxvAsP99UDOX2yx5-JTI0XIC6MGorvGi&forcekml=1",
        name_fields=("name",),
        address_fields=("Street", "address"),
        city_fields=("City/State", "city"),
        zip_fields=("zip",),
    ),
    PollingFeedSpec(
        feed_id="va_fairfax_ed",
        state_abbr="VA",
        county_fips_2022="51059",
        jurisdiction_name="Fairfax County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services1.arcgis.com/ioennV6PpG5Xodq0/arcgis/rest/services/"
            "Polling_Places/FeatureServer/0"
        ),
        name_fields=("DESCRIPTION",),
        address_fields=("ADDRESS",),
        address_concat_fields=("STREET_NUMBER", "STREET_NAME"),
        city_fields=("CITY",),
    ),
    PollingFeedSpec(
        feed_id="va_alexandria_ed",
        state_abbr="VA",
        county_fips_2022="51510",
        jurisdiction_name="Alexandria",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url=(
            "https://services2.arcgis.com/ChYV69FhfjwkvRmy/arcgis/rest/services/"
            "Polling_Places/FeatureServer/0"
        ),
        name_fields=("PRECINCT",),
        address_fields=("ADDRESS",),
    ),
    PollingFeedSpec(
        feed_id="va_loudoun_ed",
        state_abbr="VA",
        county_fips_2022="51107",
        jurisdiction_name="Loudoun County",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://logis.loudoun.gov/gis/rest/services/COL/ElectionDistricts/MapServer/0",
        name_fields=("PP_NAME",),
        address_fields=("PP_ADDRESS",),
    ),
    PollingFeedSpec(
        feed_id="wa_king_db",
        state_abbr="WA",
        county_fips_2022="53033",
        jurisdiction_name="King County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://services.arcgis.com/Ej0PsM5Aw677QF1W/arcgis/rest/services/"
            "BALLOT_DROPBOX_POINT_2759/FeatureServer/0"
        ),
        name_fields=("NAME", "ABB_NAME"),
        address_fields=("ADDRESS",),
        city_fields=("CITYZIP",),
        zip_fields=("ZIPCODE",),
        lat_fields=("LAT",),
        lon_fields=("LON",),
    ),
    PollingFeedSpec(
        feed_id="wa_pierce_db",
        state_abbr="WA",
        county_fips_2022="53053",
        jurisdiction_name="Pierce County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://services2.arcgis.com/1UvBaQ5y1ubjUPmd/arcgis/rest/services/"
            "Voting_Centers_and_Ballot_Sites/FeatureServer/0"
        ),
        name_fields=("Name",),
        address_fields=("Address",),
        city_fields=("City",),
        zip_fields=("Zip",),
        site_type_field="Type",
    ),
    PollingFeedSpec(
        feed_id="wi_milwaukee_ed",
        state_abbr="WI",
        county_fips_2022="55079",
        jurisdiction_name="Milwaukee",
        scope="metro_county",
        site_type="election_day",
        driver="arcgis",
        url="https://milwaukeemaps.milwaukee.gov/arcgis/rest/services/election/election_wards/MapServer/0",
        name_fields=("POLLING_PL",),
        address_fields=("ADDRESS",),
        ada_fields=("ACSBL_ENTR", "ACSBL_PKNG"),
    ),
    PollingFeedSpec(
        feed_id="wa_king_vc",
        state_abbr="WA",
        county_fips_2022="53033",
        jurisdiction_name="King County",
        scope="metro_county",
        site_type="vote_center",
        driver="arcgis",
        url=(
            "https://services.arcgis.com/Ej0PsM5Aw677QF1W/arcgis/rest/services/"
            "VoteCenters_Primary2025/FeatureServer/0"
        ),
        name_fields=("Name", "Location"),
        address_fields=("Address",),
        driver_options={"parse_combined_address": True},
    ),
    PollingFeedSpec(
        feed_id="oh_cuyahoga_db",
        state_abbr="OH",
        county_fips_2022="39035",
        jurisdiction_name="Cuyahoga County",
        scope="metro_county",
        site_type="drop_box",
        driver="arcgis",
        url=(
            "https://services7.arcgis.com/GXM8JipKyc0m6HBi/arcgis/rest/services/"
            "Drop_Offs_point/FeatureServer/0"
        ),
        name_fields=("Drop_Off_L", "Name", "Location"),
        address_fields=("Drop_Off_A", "Address"),
        city_fields=("Drop_Off_C", "City"),
        zip_fields=("Drop_Off_Z", "Zip"),
    ),
)

POLLING_FEED_BY_ID: dict[str, PollingFeedSpec] = {
    spec.feed_id: spec for spec in POLLING_FEED_REGISTRY
}


def _clean_text(value: object) -> str | None:
    text = clean_opt_str_scalar(value)
    if text is None:
        return None
    collapsed = _WS_RE.sub(" ", text).strip()
    return collapsed or None


def _clean_zip5(value: object) -> str | None:
    text = _clean_text(value)
    if text is None:
        return None
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]
    match = _ZIP5_RE.search(text)
    if match:
        return match.group(1)
    digits = re.sub(r"\D", "", text)
    if len(digits) in {4, 5}:
        return digits.zfill(5)
    return None


def _clean_coord(value: object, *, min_val: float, max_val: float) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(str(value).strip())
    except ValueError:
        return None
    if pd.isna(num) or not (min_val <= num <= max_val) or num == 0.0:
        return None
    return num


def _clean_nonneg_float(value: object, *, max_val: float = 365.0) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(str(value).strip())
    except ValueError:
        return None
    if pd.isna(num) or not (0.0 <= num <= max_val):
        return None
    return num


def _clean_city_value(raw_city: object) -> str | None:
    city = _clean_text(raw_city)
    if city is None:
        return None
    # Strip trailing ", UT" or ", NC 27215" when upstream bundles city+state (Salt Lake DB KML).
    city = re.sub(r",\s*[A-Za-z]{2}(?:\s+\d{5}(?:-\d{4})?)?\s*$", "", city).strip()
    return city or None


def parse_ada_accessible(value: object) -> bool | None:
    """Parse heterogeneous ADA accessibility indicators into nullable boolean."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    text = _clean_text(value)
    if text is None:
        return None
    low = text.lower()
    if low in _ADA_TRUE_TOKENS:
        return True
    if low in _ADA_FALSE_TOKENS:
        return False
    if low.startswith(("not ", "no ", "inaccessible", "non-compliant", "none")):
        return False
    if any(tok in low for tok in ("accessible", "compliant", "ada", "ramp", "wheelchair")):
        return True
    return None


def _classify_site_type(raw_val: object, default: SiteType) -> SiteType:
    text = _clean_text(raw_val)
    if text is None:
        return default
    low = text.lower()
    if any(k in low for k in ("drop", "deposit", "ballot box", "vbm")):
        return "drop_box"
    if any(k in low for k in ("early", "ev", "one-stop", "advance")):
        return "early_voting"
    if any(k in low for k in ("vote center", "voting center", "vspc", "service center")):
        return "vote_center"
    if any(k in low for k in ("election day", "ed", "polling", "precinct")):
        return "election_day"
    return default


def _ci_lookup(record: Mapping[str, Any], candidates: Sequence[str]) -> Any:
    if not candidates:
        return None
    for key in candidates:
        if key in record and record[key] is not None:
            val = record[key]
            if not (isinstance(val, str) and not val.strip()):
                return val
    lower_map = {str(k).strip().lower(): v for k, v in record.items()}
    for key in candidates:
        low_key = key.strip().lower()
        if low_key in lower_map and lower_map[low_key] is not None:
            val = lower_map[low_key]
            if not (isinstance(val, str) and not val.strip()):
                return val
    return None


def _extract_arcgis_xy(geometry: Mapping[str, Any] | None) -> tuple[float | None, float | None]:
    if not isinstance(geometry, Mapping):
        return (None, None)
    if "x" in geometry and "y" in geometry:
        lon = _clean_coord(geometry.get("x"), min_val=-180.0, max_val=180.0)
        lat = _clean_coord(geometry.get("y"), min_val=-90.0, max_val=90.0)
        return (lat, lon)
    points = geometry.get("points")
    if (
        isinstance(points, Sequence)
        and points
        and isinstance(points[0], Sequence)
        and len(points[0]) >= 2
    ):
        lon = _clean_coord(points[0][0], min_val=-180.0, max_val=180.0)
        lat = _clean_coord(points[0][1], min_val=-90.0, max_val=90.0)
        return (lat, lon)
    rings = geometry.get("rings")
    if isinstance(rings, Sequence) and rings and isinstance(rings[0], Sequence) and rings[0]:
        xs: list[float] = []
        ys: list[float] = []
        for pt in rings[0]:
            if isinstance(pt, Sequence) and len(pt) >= 2:
                x = _clean_coord(pt[0], min_val=-180.0, max_val=180.0)
                y = _clean_coord(pt[1], min_val=-90.0, max_val=90.0)
                if x is not None and y is not None:
                    xs.append(x)
                    ys.append(y)
        if xs and ys:
            return (sum(ys) / len(ys), sum(xs) / len(xs))
    return (None, None)


def _extract_socrata_xy(row: Mapping[str, Any]) -> tuple[float | None, float | None]:
    for geom_key in ("the_geom", "geocoded_column", "geom", "point", "location_1"):
        g = row.get(geom_key)
        if isinstance(g, Mapping):
            coords = g.get("coordinates")
            if isinstance(coords, Sequence) and len(coords) >= 2:
                lon = _clean_coord(coords[0], min_val=-180.0, max_val=180.0)
                lat = _clean_coord(coords[1], min_val=-90.0, max_val=90.0)
                if lat is not None and lon is not None:
                    return (lat, lon)
            if "latitude" in g and "longitude" in g:
                lat = _clean_coord(g.get("latitude"), min_val=-90.0, max_val=90.0)
                lon = _clean_coord(g.get("longitude"), min_val=-180.0, max_val=180.0)
                if lat is not None and lon is not None:
                    return (lat, lon)
    return (None, None)


def _assert_not_html_waf(raw_bytes: bytes, *, context: str) -> None:
    if not raw_bytes:
        raise ValueError(f"Empty response payload from {context}.")
    head_low = raw_bytes[:512].lstrip().lower()
    if any(marker in head_low for marker in _HTML_WAF_MARKERS):
        raise ValueError(f"Rejected HTML/WAF response from {context}.")


def _parse_kml_placemarks(kml_bytes: bytes) -> list[dict[str, Any]]:
    """Parse Google My Maps KML placemarks strictly with stdlib `xml.etree.ElementTree`."""
    _assert_not_html_waf(kml_bytes, context="KML feed")
    root = ET.fromstring(kml_bytes)

    placemarks = root.findall(".//kml:Placemark", _KML_NS)
    if not placemarks:
        placemarks = [el for el in root.iter() if el.tag.endswith("Placemark")]

    rows: list[dict[str, Any]] = []
    for pm in placemarks:
        rec: dict[str, Any] = {}
        name_el = pm.find("kml:name", _KML_NS)
        if name_el is None:
            name_el = next((c for c in pm if c.tag.endswith("name")), None)
        if name_el is not None and name_el.text:
            rec["name"] = _clean_text(name_el.text)

        # Extract <ExtendedData>/<Data name="..."><value> and <SimpleData name="...">
        for data_el in pm.iter():
            tag_local = data_el.tag.rsplit("}", 1)[-1]
            if tag_local == "Data":
                key = data_el.attrib.get("name")
                val_el = next((c for c in data_el if c.tag.endswith("value")), None)
                if key and val_el is not None and val_el.text is not None:
                    rec[key.strip()] = _clean_text(val_el.text)
            elif tag_local == "SimpleData":
                key = data_el.attrib.get("name")
                if key and data_el.text is not None:
                    rec[key.strip()] = _clean_text(data_el.text)

        # Fallback: parse `key: value<br>` pairs from <description> if ExtendedData omitted them
        desc_el = pm.find("kml:description", _KML_NS)
        if desc_el is None:
            desc_el = next((c for c in pm if c.tag.endswith("description")), None)
        if desc_el is not None and desc_el.text:
            for seg in _BR_SPLIT_RE.split(desc_el.text):
                plain = _HTML_TAG_RE.sub("", seg).strip()
                if ":" in plain:
                    k, v = plain.split(":", 1)
                    k_clean = k.strip()
                    v_clean = _clean_text(v)
                    if k_clean and v_clean and k_clean not in rec:
                        rec[k_clean] = v_clean

        # Parse <Point><coordinates>lon,lat[,alt]</coordinates></Point>
        coord_el = pm.find(".//kml:coordinates", _KML_NS)
        if coord_el is None:
            coord_el = next((c for c in pm.iter() if c.tag.endswith("coordinates")), None)
        if coord_el is not None and coord_el.text:
            first_tuple = coord_el.text.strip().split()[0] if coord_el.text.strip() else ""
            parts = first_tuple.split(",")
            if len(parts) >= 2:
                rec["_lon"] = _clean_coord(parts[0], min_val=-180.0, max_val=180.0)
                rec["_lat"] = _clean_coord(parts[1], min_val=-90.0, max_val=90.0)

        rows.append(rec)
    return rows


def _decode_csv_bytes(raw_bytes: bytes, *, encoding: str | None = None) -> str:
    if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")):
        return raw_bytes.decode("utf-16")
    if encoding:
        return raw_bytes.decode(encoding, errors="replace")
    return raw_bytes.decode("utf-8-sig", errors="replace")


def _parse_nc_early_voting_xls_rows(sheet_rows: Sequence[Sequence[Any]]) -> list[dict[str, Any]]:
    """Parse NC SBE Early Voting `.xls` (forward-filled County + multi-line site text blocks)."""
    header_idx: int | None = None
    for idx, row in enumerate(sheet_rows[:20]):
        cells = [str(c).strip().lower() for c in row if c is not None]
        if any(c == "county" for c in cells) and any("site" in c or "office" in c for c in cells):
            header_idx = idx
            break
    if header_idx is None:
        return []

    hdr = [str(c).strip().lower() if c is not None else "" for c in sheet_rows[header_idx]]
    county_col = next((i for i, h in enumerate(hdr) if h == "county"), 0)
    site_cols = [
        i
        for i, h in enumerate(hdr)
        if ("board of elections" in h or "sites in addition" in h or "site" in h)
        and "date" not in h
        and "time" not in h
    ]
    if not site_cols:
        site_cols = [1, 3]

    parsed: list[dict[str, Any]] = []
    current_county: str | None = None
    for raw_row in sheet_rows[header_idx + 1 :]:
        if county_col < len(raw_row):
            c_val = _clean_text(raw_row[county_col])
            if c_val:
                current_county = c_val
        if not current_county:
            continue

        for scol in site_cols:
            if scol >= len(raw_row):
                continue
            raw_cell = raw_row[scol]
            if raw_cell is None:
                continue
            lines = [ln.strip() for ln in str(raw_cell).splitlines() if ln.strip()]
            # Drop advisory note lines like "*Instead of voting at the County Elections Office*"
            lines = [ln for ln in lines if not (ln.startswith("*") and ln.endswith("*"))]
            if not lines:
                continue
            fac_name = _clean_text(lines[0])
            addr_combined = ", ".join(lines[1:]) if len(lines) > 1 else None
            street, city, zip5 = parse_us_address_parts(addr_combined)
            parsed.append(
                {
                    "county_name": current_county,
                    "facility_name": fac_name,
                    "facility_street_address": street,
                    "facility_city": city,
                    "facility_zip": zip5,
                }
            )
    return parsed


def _parse_calamine_table(
    excel_path: Path,
    *,
    spec: PollingFeedSpec,
) -> list[dict[str, Any]]:
    """Read `.xlsx` or `.xls` strictly via `python_calamine.CalamineWorkbook`."""
    wb = CalamineWorkbook.from_path(Path(excel_path))
    if not wb.sheet_names:
        return []
    sheet_name = str(spec.driver_options.get("sheet_name") or wb.sheet_names[0])
    sheet_rows = wb.get_sheet_by_name(sheet_name).to_python()
    if not sheet_rows:
        return []

    if spec.driver_options.get("nc_ev_multiline"):
        return _parse_nc_early_voting_xls_rows(sheet_rows)

    expected_low = {
        *(f.lower() for f in spec.name_fields),
        *(f.lower() for f in spec.address_fields),
    }
    header_idx = 0
    for idx, row in enumerate(sheet_rows[:15]):
        norm_cells = {str(c).strip().lower() for c in row if c is not None and str(c).strip()}
        if norm_cells & expected_low:
            header_idx = idx
            break

    headers = [str(c).strip() if c is not None else "" for c in sheet_rows[header_idx]]
    records: list[dict[str, Any]] = []
    for raw_row in sheet_rows[header_idx + 1 :]:
        if not any(c is not None and str(c).strip() for c in raw_row):
            continue
        rec = {headers[i]: raw_row[i] for i in range(min(len(headers), len(raw_row))) if headers[i]}
        records.append(rec)
    return records


def _normalize_feed_records(
    raw_records: Sequence[Mapping[str, Any]],
    spec: PollingFeedSpec,
) -> pd.DataFrame:
    """Project raw feed rows strictly into canonical `public_facility` schema (zero staff PII)."""
    rows: list[dict[str, Any]] = []
    parse_combined = bool(spec.driver_options.get("parse_combined_address", False))

    for rec in raw_records:
        fac_name = _clean_text(_ci_lookup(rec, spec.name_fields))
        raw_addr = _clean_text(_ci_lookup(rec, spec.address_fields))
        if raw_addr is None and spec.address_concat_fields:
            parts = [_clean_text(_ci_lookup(rec, (f,))) for f in spec.address_concat_fields]
            joined = " ".join(p for p in parts if p)
            raw_addr = joined or None

        city = _clean_city_value(_ci_lookup(rec, spec.city_fields))
        zip5 = _clean_zip5(_ci_lookup(rec, spec.zip_fields))
        street = raw_addr

        if parse_combined and raw_addr:
            p_street, p_city, p_zip = parse_us_address_parts(raw_addr)
            street = p_street or raw_addr
            city = city or _clean_city_value(p_city)
            zip5 = zip5 or p_zip

        if not fac_name and not street:
            continue

        juris = _clean_text(_ci_lookup(rec, spec.jurisdiction_fields)) or spec.jurisdiction_name

        lat = _clean_coord(rec.get("_lat"), min_val=-90.0, max_val=90.0)
        lon = _clean_coord(rec.get("_lon"), min_val=-180.0, max_val=180.0)
        if lat is None:
            lat = _clean_coord(_ci_lookup(rec, spec.lat_fields), min_val=-90.0, max_val=90.0)
        if lon is None:
            lon = _clean_coord(_ci_lookup(rec, spec.lon_fields), min_val=-180.0, max_val=180.0)

        ada_val = None
        if spec.ada_fields:
            ada_val = parse_ada_accessible(_ci_lookup(rec, spec.ada_fields))

        site_type: SiteType = spec.site_type
        if spec.site_type_field:
            site_type = _classify_site_type(
                _ci_lookup(rec, (spec.site_type_field,)),
                default=spec.site_type,
            )

        rows.append(
            {
                "feed_id": spec.feed_id,
                "State_Abbr": spec.state_abbr.upper(),
                "county_fips_2022": spec.county_fips_2022,
                "jurisdiction_name": juris,
                "site_type": site_type,
                "facility_name": fac_name,
                "facility_street_address": street,
                "facility_city": city,
                "facility_state": spec.state_abbr.upper(),
                "facility_zip": zip5,
                "lat": lat,
                "lon": lon,
                "ada_accessible": ada_val,
                "source_url": spec.url,
            }
        )

    df = apply_arrow_schema(pd.DataFrame(rows), POLLING_REGISTRY_SCHEMA)
    if not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
        if df["county_fips_2022"].notna().any():
            df["county_fips_2022"] = normalize_county_fips(df["county_fips_2022"])
    assert_entity_grain_pii_clean(df, entity_grain="public_facility", context=spec.feed_id)
    return df


def fetch_single_polling_feed(
    spec: PollingFeedSpec,
    *,
    raw_dir: Path,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, str | None]:
    """Fetch and normalize one polling-place/drop-box feed via its declarative protocol driver."""
    assert_tier_a_url_safe(spec.url)
    if offline and spec.driver in {"arcgis", "socrata", "carto_csv", "kml_xml"}:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): live {spec.driver} polling feed "
            f"{spec.feed_id!r} cannot perform HTTP requests without a cached Parquet artifact."
        )
    own_client = client is None
    eff_transport = blocked_network_transport() if offline else transport
    active_client = build_http_client(transport=eff_transport) if own_client else client
    assert active_client is not None

    raw_sha: str | None = None
    try:
        if spec.driver == "arcgis":
            where = str(spec.driver_options.get("where") or "1=1")
            page_size = int(spec.driver_options.get("page_size") or 1_000)
            feats = fetch_arcgis_paginated(
                spec.url,
                client=active_client,
                where=where,
                out_fields="*",
                out_sr=4326,
                page_size=page_size,
                timeout=timeout,
            )
            raw_records: list[dict[str, Any]] = []
            for feat in feats:
                attrs = dict(feat.get("attributes") or {})
                lat, lon = _extract_arcgis_xy(feat.get("geometry"))
                if lat is not None:
                    attrs["_lat"] = lat
                if lon is not None:
                    attrs["_lon"] = lon
                raw_records.append(attrs)
            raw_sha = sha256(
                json.dumps(feats, sort_keys=True, default=str).encode("utf-8")
            ).hexdigest()
            return _normalize_feed_records(raw_records, spec), raw_sha

        if spec.driver == "socrata":
            socrata_rows = fetch_socrata_paginated(
                spec.url,
                client=active_client,
                timeout=timeout,
            )
            raw_records = []
            for row in socrata_rows:
                rec = dict(row)
                lat, lon = _extract_socrata_xy(rec)
                if lat is not None:
                    rec["_lat"] = lat
                if lon is not None:
                    rec["_lon"] = lon
                raw_records.append(rec)
            raw_sha = sha256(
                json.dumps(socrata_rows, sort_keys=True, default=str).encode("utf-8")
            ).hexdigest()
            return _normalize_feed_records(raw_records, spec), raw_sha

        if spec.driver == "carto_csv":
            sql = str(
                spec.driver_options.get("sql")
                or "SELECT *, ST_X(the_geom) AS lon, ST_Y(the_geom) AS lat FROM polling_places"
            )
            resp = active_client.get(
                spec.url,
                params={"q": sql, "format": "csv"},
                timeout=timeout,
            )
            resp.raise_for_status()
            _assert_not_html_waf(resp.content, context=spec.feed_id)
            raw_sha = sha256(resp.content).hexdigest()
            text = _decode_csv_bytes(resp.content)
            reader = csv.DictReader(io.StringIO(text))
            if reader.fieldnames:
                reader.fieldnames = [f.lstrip("\ufeff").strip() for f in reader.fieldnames]
            return _normalize_feed_records(list(reader), spec), raw_sha

        if spec.driver == "kml_xml":
            resp = active_client.get(spec.url, timeout=timeout)
            resp.raise_for_status()
            raw_sha = sha256(resp.content).hexdigest()
            raw_records = _parse_kml_placemarks(resp.content)
            return _normalize_feed_records(raw_records, spec), raw_sha

        if spec.driver == "csv_or_excel_calamine":
            file_kind = str(spec.driver_options.get("file_kind") or "csv").lower()
            encoding = spec.driver_options.get("encoding")
            ext = file_kind if file_kind in {"csv", "xlsx", "xls"} else "csv"
            dest = Path(raw_dir) / f"{spec.feed_id}.{ext}"
            # UTF-16 BOM files begin with \xff\xfe (binary bytes), so validate via binary guard.
            expected_guard: Literal["csv", "xlsx", "xls", "binary"] = (
                "xlsx"
                if file_kind == "xlsx"
                else "xls"
                if file_kind == "xls"
                else "binary"
                if encoding and "utf-16" in str(encoding).lower()
                else "csv"
            )
            local_path, raw_sha = fetch_with_content_guard(
                spec.url,
                dest,
                tier="A",
                expected_kind=expected_guard,
                client=active_client,
                offline=offline,
                timeout=timeout,
                label=spec.feed_id,
            )
            if file_kind in {"xlsx", "xls"}:
                raw_records = _parse_calamine_table(local_path, spec=spec)
            else:
                raw_bytes = local_path.read_bytes()
                text = _decode_csv_bytes(raw_bytes, encoding=str(encoding) if encoding else None)
                if any(m in text[:512].lower() for m in ("<html", "<!doctype html")):
                    raise ValueError(f"Rejected HTML/WAF text payload for {spec.feed_id}.")
                delimiter = str(spec.driver_options.get("delimiter") or ",")
                reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
                if reader.fieldnames:
                    reader.fieldnames = [f.lstrip("\ufeff").strip() for f in reader.fieldnames]
                raw_records = list(reader)
            return _normalize_feed_records(raw_records, spec), raw_sha

        raise ValueError(f"Unsupported polling feed driver: {spec.driver!r}")
    finally:
        if own_client:
            active_client.close()


def fetch_polling_registry(
    feed_ids: Sequence[str] | None = None,
    *,
    data_dir: Path | None = None,
    feeds: Sequence[PollingFeedSpec] | None = None,
    continue_on_error: bool = False,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Fetch selected (or all POLLING_FEED_REGISTRY) feeds into canonical Parquet + receipt."""
    paths = paths_for(data_dir, tier="A", subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / POLLING_REGISTRY_PARQUET_NAME

    if offline:
        if out_pq.is_file() and receipt_path_for(out_pq).is_file():
            verify_parquet_receipt(out_pq)
            return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached receipt-backed polling registry "
            f"Parquet {out_pq}."
        )

    if feeds is not None:
        selected = list(feeds)
    elif feed_ids is not None:
        unknown = [fid for fid in feed_ids if fid not in POLLING_FEED_BY_ID]
        if unknown:
            raise ValueError(f"Unknown polling feed_id(s): {unknown}")
        selected = [POLLING_FEED_BY_ID[fid] for fid in feed_ids]
    else:
        selected = list(POLLING_FEED_REGISTRY)

    frames: list[pd.DataFrame] = []
    raw_sha_map: dict[str, str] = {}
    feed_counts: dict[str, int] = {}
    feed_errors: dict[str, str] = {}
    source_urls: list[str] = []

    with build_http_client(transport=transport) as client:
        for spec in selected:
            source_urls.append(spec.url)
            try:
                fdf, fsha = fetch_single_polling_feed(
                    spec,
                    raw_dir=paths.raw_dir,
                    client=client,
                    offline=offline,
                    timeout=timeout,
                )
                frames.append(fdf)
                feed_counts[spec.feed_id] = len(fdf)
                if fsha:
                    raw_sha_map[spec.feed_id] = fsha
                logger.info(f"Polling feed {spec.feed_id} ({spec.driver}): {len(fdf):,} rows.")
            except Exception as exc:
                if not continue_on_error:
                    raise
                feed_errors[spec.feed_id] = f"{type(exc).__name__}: {exc}"
                logger.warning(f"Polling feed {spec.feed_id} failed (skipped): {exc}")

    if frames:
        combined = pd.concat(frames, ignore_index=True)
        combined = apply_arrow_schema(combined, POLLING_REGISTRY_SCHEMA)
        if not combined.empty:
            combined = combined.sort_values(
                ["State_Abbr", "feed_id", "jurisdiction_name", "facility_name"],
                kind="mergesort",
                na_position="last",
            ).reset_index(drop=True)
    else:
        combined = apply_arrow_schema(pd.DataFrame(), POLLING_REGISTRY_SCHEMA)

    target, rec = write_parquet_with_receipt(
        combined,
        out_pq,
        source_urls=source_urls,
        entity_grain="public_facility",
        tier="A",
        raw_sha256=raw_sha_map,
        extra_meta={
            "feeds_requested": len(selected),
            "feeds_succeeded": len(feed_counts),
            "feeds_failed": len(feed_errors),
            "feed_counts": feed_counts,
            "feed_errors": feed_errors,
        },
    )
    logger.success(
        f"Saved {len(combined):,} polling/drop-box records from {len(feed_counts)}/{len(selected)} "
        f"feeds to {target}."
    )
    return combined, target, rec


# ---------------------------------------------------------------------------
# Promoted Tier A USPS Service Performance Measurement (SPM) Zero-WAF API
# ---------------------------------------------------------------------------


def pre_election_usps_weeks(year: int, *, num_weeks: int = 6) -> list[tuple[str, str]]:
    """Return `num_weeks` Saturday-to-Friday USPS reporting weeks ending around Election Day."""
    if isinstance(year, bool) or not isinstance(year, int):
        raise ValueError(f"year must be an integer, got {year!r}.")
    if isinstance(num_weeks, bool) or int(num_weeks) <= 0:
        raise ValueError(f"num_weeks must be a positive integer, got {num_weeks!r}.")
    eday = date(year, 11, 2 + (7 - date(year, 11, 1).weekday()) % 7)
    # USPS weekly reporting windows run Saturday -> Friday. Find Friday on or before Election Day.
    days_since_fri = (eday.weekday() - 4) % 7
    last_fri = eday - timedelta(days=days_since_fri)
    windows: list[tuple[str, str]] = []
    for offset in reversed(range(int(num_weeks))):
        end_dt = last_fri - timedelta(days=7 * offset)
        start_dt = end_dt - timedelta(days=6)
        windows.append((start_dt.isoformat(), end_dt.isoformat()))
    return windows


def _normalize_usps_prodt(mail_class_or_prodt: str) -> tuple[str, str]:
    cleaned = _clean_text(mail_class_or_prodt)
    if not cleaned:
        raise ValueError("mail_class cannot be blank.")
    low = cleaned.lower()
    if low in USPS_MAIL_CLASS_TO_PRODT:
        return (low, USPS_MAIL_CLASS_TO_PRODT[low])
    if low in USPS_PRODT_TO_MAIL_CLASS:
        return (USPS_PRODT_TO_MAIL_CLASS[low], cleaned)
    slug = re.sub(r"[^a-z0-9]+", "_", low).strip("_")
    return (slug, cleaned)


def _format_usps_period_label(start_iso: str, time_period: UspsTimePeriod) -> tuple[int, str]:
    dt = date.fromisoformat(start_iso)
    if time_period == "Weekly":
        iso_yr, iso_wk, _ = dt.isocalendar()
        return (dt.year, f"{iso_yr}-W{iso_wk:02d}")
    if time_period == "Monthly":
        return (dt.year, f"{dt.year}-M{dt.month:02d}")
    qtr = (dt.month - 1) // 3 + 1
    return (dt.year, f"{dt.year}-Q{qtr}")


def _parse_opt_float(raw: object) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(str(raw).strip())
    except ValueError:
        return None
    return None if pd.isna(val) else val


def _detect_usps_pct_multiplier(score: object, score_plus1: object) -> float:
    """Detect whether USPS SPM payload uses [0, 1] fractions (x100) or [0, 100] percentages (x1)."""
    parsed = [v for v in (_parse_opt_float(score), _parse_opt_float(score_plus1)) if v is not None]
    if any(v > 1.0 for v in parsed):
        return 1.0
    return 100.0


def _scale_usps_pct(raw: object, *, multiplier: float) -> float | None:
    val = _parse_opt_float(raw)
    if val is None:
        return None
    return round(val * multiplier, 6)


def _extract_usps_geo_identity(
    key_obj: Mapping[str, Any],
    target: UspsSpmGeoTarget,
) -> tuple[str, str, str | None]:
    def _valid_code(val: object) -> str | None:
        s = _clean_text(val)
        return None if (s is None or s == "-1") else s

    d_z5 = _valid_code(key_obj.get("destnZip5")) or _valid_code(target.destn_zip5)
    o_z5 = _valid_code(key_obj.get("orgnZip5")) or _valid_code(target.orgn_zip5)
    d_z3 = _valid_code(key_obj.get("destnZip3")) or _valid_code(target.destn_zip3)
    o_z3 = _valid_code(key_obj.get("orgnZip3")) or _valid_code(target.orgn_zip3)
    d_dist = _valid_code(key_obj.get("destnDist")) or _valid_code(target.destn_dist)
    o_dist = _valid_code(key_obj.get("orgnDist")) or _valid_code(target.orgn_dist)
    d_area = _valid_code(key_obj.get("destnArea")) or _valid_code(target.destn_area)
    o_area = _valid_code(key_obj.get("orgnArea")) or _valid_code(target.orgn_area)

    if d_z5 or o_z5:
        z5 = (d_z5 or o_z5 or "").zfill(5)
        return ("zip5", z5, z5[:3])
    if d_z3 or o_z3:
        z3 = (d_z3 or o_z3 or "").zfill(3)
        return ("zip3", z3, z3)
    if d_dist or o_dist:
        return ("district", str(d_dist or o_dist), None)
    if d_area or o_area:
        return ("area", str(d_area or o_area), None)
    return ("nation", "US", None)


def lookup_usps_area_district_by_zip5(
    zip5: str,
    *,
    base_url: str = USPS_SPM_ZIP_LOOKUP_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 30.0,
) -> dict[str, str]:
    """Resolve 5-digit ZIP to USPS Area and District codes via SPM's zero-WAF lookup endpoint."""
    clean_z5 = _clean_zip5(zip5)
    if not clean_z5:
        raise ValueError(f"Invalid 5-digit ZIP for USPS SPM lookup: {zip5!r}")
    url = f"{base_url.rstrip('/')}/{clean_z5}"
    assert_tier_a_url_safe(url)
    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None
    try:
        resp = active_client.get(url, headers={"Accept": "application/json"}, timeout=timeout)
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, Mapping) or not data.get("area"):
            raise ValueError(f"Unexpected USPS SPM ZIP lookup response for {clean_z5}: {data!r}")
        return {str(k): str(v) for k, v in data.items() if v is not None}
    finally:
        if own_client:
            active_client.close()


def fetch_usps_spm_election_mail(
    *,
    windows: Sequence[tuple[str, str]] | None = None,
    year: int = 2026,
    num_weeks: int = 4,
    time_period: UspsTimePeriod = "Weekly",
    mail_classes: Sequence[str] = DEFAULT_USPS_MAIL_CLASSES,
    geo_targets: Sequence[UspsSpmGeoTarget] | None = None,
    endpoint: str = USPS_SPM_ENDPOINT,
    data_dir: Path | None = None,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Fetch USPS Service Performance Measurement (SPM) Election & First-Class Mail scores.

    Calls ``POST https://spm.usps.com/api/officialScore/toDate/get`` (zero-WAF JSON API) across
    the requested reporting windows, mail classes, and geographic targets (Nation, Area, District,
    ZIP3, or ZIP5) and persists ``usps_spm_election_mail.parquet`` + ``.sha256.json`` receipt.
    """
    assert_tier_a_url_safe(endpoint)
    paths = paths_for(data_dir, tier="A", subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / USPS_SPM_PARQUET_NAME

    if offline and out_pq.is_file() and receipt_path_for(out_pq).is_file():
        verify_parquet_receipt(out_pq)
        return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)
    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached USPS SPM Parquet {out_pq}."
        )

    eff_windows = (
        list(windows) if windows is not None else pre_election_usps_weeks(year, num_weeks=num_weeks)
    )
    if not eff_windows:
        raise ValueError("windows must contain at least one (start_date, end_date) tuple.")
    eff_targets = list(geo_targets) if geo_targets is not None else [UspsSpmGeoTarget()]
    eff_classes = [_normalize_usps_prodt(mc) for mc in mail_classes]

    raw_rows: list[dict[str, Any]] = []
    hasher = sha256()

    with build_http_client(transport=transport) as client:
        for start_iso, end_iso in eff_windows:
            yr_val, week_label = _format_usps_period_label(start_iso, time_period)
            for mail_class, prodt in eff_classes:
                for target in eff_targets:
                    payload: dict[str, Any] = {
                        "timePer": time_period,
                        "orgnArea": target.orgn_area,
                        "orgnDist": target.orgn_dist,
                        "orgnZip3": target.orgn_zip3,
                        "orgnZip5": target.orgn_zip5,
                        "destnArea": target.destn_area,
                        "destnDist": target.destn_dist,
                        "destnZip3": target.destn_zip3,
                        "destnZip5": target.destn_zip5,
                        "prodt": prodt,
                        "rptgStartDate": start_iso,
                        "rptgEndDate": end_iso,
                    }
                    if time_period != "Weekly":
                        payload["current"] = False
                    resp = client.post(
                        endpoint,
                        json=payload,
                        headers={
                            "Content-Type": "application/json",
                            "Accept": "application/json",
                        },
                        timeout=timeout,
                    )
                    resp.raise_for_status()
                    hasher.update(resp.content)
                    body = resp.json()
                    items = (
                        body
                        if isinstance(body, list)
                        else ([body] if isinstance(body, dict) else [])
                    )
                    if not items:
                        continue
                    # Prefer official non-force-majeure entry when USPS returns both.
                    chosen = next(
                        (
                            it
                            for it in items
                            if isinstance(it, Mapping) and not bool(it.get("forceMajeure"))
                        ),
                        items[0],
                    )
                    if not isinstance(chosen, Mapping):
                        continue
                    key_obj = chosen.get("officialScoresToDateKey")
                    key_map = key_obj if isinstance(key_obj, Mapping) else {}
                    geo_level, geo_id, zcta3 = _extract_usps_geo_identity(key_map, target)
                    dist_name = _clean_text(chosen.get("destnDistName")) or _clean_text(
                        chosen.get("orgnDistName")
                    )
                    if dist_name == "-1":
                        dist_name = None

                    pct_mult = _detect_usps_pct_multiplier(
                        chosen.get("score"), chosen.get("scorePlus1")
                    )

                    raw_rows.append(
                        {
                            "Year": yr_val,
                            "week": week_label,
                            "rptg_start_date": _clean_text(key_map.get("rptgStartDate"))
                            or start_iso,
                            "rptg_end_date": _clean_text(key_map.get("rptgEndDate")) or end_iso,
                            "time_period": time_period,
                            "geo_level": geo_level,
                            "geo_id": geo_id,
                            "zcta3": zcta3,
                            "district_name": dist_name,
                            "mail_class": mail_class,
                            "prodt": prodt,
                            "on_time_pct": _scale_usps_pct(
                                chosen.get("score"), multiplier=pct_mult
                            ),
                            "on_time_plus1_pct": _scale_usps_pct(
                                chosen.get("scorePlus1"), multiplier=pct_mult
                            ),
                            "avg_days_to_deliver": _clean_nonneg_float(
                                chosen.get("avgDaysToDelr"), max_val=365.0
                            ),
                            "overall_moe_pct": _scale_usps_pct(
                                chosen.get("overallMoe"), multiplier=pct_mult
                            ),
                            "low_volume_ind": (
                                bool(chosen["lowVolInd"])
                                if chosen.get("lowVolInd") is not None
                                else None
                            ),
                            "force_majeure": bool(chosen.get("forceMajeure", False)),
                        }
                    )

    df = apply_arrow_schema(pd.DataFrame(raw_rows), USPS_SPM_SCHEMA)
    if not df.empty:
        df = (
            df.sort_values(
                ["Year", "week", "geo_level", "geo_id", "mail_class", "force_majeure"],
                kind="mergesort",
                na_position="last",
            )
            .drop_duplicates(
                subset=["Year", "week", "geo_level", "geo_id", "mail_class"],
                keep="first",
            )
            .reset_index(drop=True)
        )

    target_pq, rec = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=[endpoint],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256=hasher.hexdigest(),
        extra_meta={
            "time_period": time_period,
            "windows_count": len(eff_windows),
            "mail_classes": [mc for mc, _ in eff_classes],
            "geo_targets_count": len(eff_targets),
        },
    )
    logger.success(f"Saved {len(df):,} USPS SPM score rows to {target_pq}.")
    return df, target_pq, rec


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch National Polling Place / Drop-Box Registry and/or USPS SPM scores."
    )
    parser.add_argument(
        "--feeds",
        nargs="+",
        default=None,
        help=(
            f"Optional subset of polling feed_ids to fetch "
            f"(default: all {len(POLLING_FEED_REGISTRY)})."
        ),
    )
    parser.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Continue harvesting remaining feeds if an individual feed fails.",
    )
    parser.add_argument(
        "--include-usps-spm",
        action="store_true",
        help="Also fetch USPS SPM Election Mail & Single-Piece First-Class Mail weekly scores.",
    )
    parser.add_argument("--usps-year", type=int, default=2026, help="Election year for USPS SPM.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory override.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline mode.")
    args = parser.parse_args(argv)

    fetch_polling_registry(
        feed_ids=args.feeds,
        data_dir=args.data_dir,
        continue_on_error=args.continue_on_error,
        offline=args.skip_downloads,
    )
    if args.include_usps_spm:
        fetch_usps_spm_election_mail(
            year=args.usps_year,
            data_dir=args.data_dir,
            offline=args.skip_downloads,
        )


if __name__ == "__main__":
    main()
