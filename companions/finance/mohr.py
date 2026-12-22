"""Tier A connector for Mohr et al. election administration finance datasets.

Ingests two zero-Guestbook Harvard Dataverse replication archives:

1. **Mohr et al. (2024) Election Finance** (``doi:10.7910/DVN/CSA1IL``, v1.0):
   - Fetches ``General Dataset.tab`` (~6.4 MB; 1994-2017 local election spending) and
     ``Rural-Urban Codes-2013.tab`` (~772 KB; county RUCC 2013 and 2010 population).
   - **Explicitly skips** ``SPAE 2008-2012-2014-2016-2020.dta`` (~282 MB) so Tier A stays lean.
2. **Mohr et al. MIT 2017 Grant Operating/Capital Finance** (``doi:10.7910/DVN/YTIS9L``, v1.0):
   - Fetches ``dataset_mit2017grant_final.tab`` (~3.6 MB; 1994-2017 county/municipal total
     election expenditure plus operating vs. capital expenditure splits).

Hardened Dataverse & bitemporal geography rules:
- Polite request pacing (default ``sleep_seconds >= 1.5`` between HTTP calls), strict rejection
  of HTTP ``206`` partial responses (``resp.status_code != 200``), and strict rejection of
  HTML/XHTML throttle/WAF responses on both metadata and datafile downloads.
- Bitemporal county FIPS normalization emits BOTH ``county_fips_2020`` and ``county_fips_2022``:
  Connecticut 10-digit COUSUB codes in ``General Dataset.tab`` (including scientific-notation
  ``9.0130108E8`` / 9-digit ``901301080``) resolve via ``eavs.fips.load_ct_planning_region_map``
  to both legacy 2020 counties (``09001-09015``) and 2022+ Planning Regions (``09110-09190``),
  while standalone 5-digit legacy CT counties populate ``county_fips_2020`` only (leaving
  ``county_fips_2022`` null rather than inventing an invalid 1:1 Planning Region match).
- Backfills ``county_fips_2020`` / ``county_fips_2022`` onto ``mohr_mit_opcap_finance`` using
  an unambiguous ``(State_Abbr, normalized_jurisdiction)`` crosswalk built from
  ``General Dataset.tab``, ``Rural-Urban Codes-2013.tab``, and ``eavs.fips.parse_wi_county_fips``.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_tier_a_url_safe,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import (
    PLACE_TO_COUNTY_FIPS,
    STATE_ABBR_TO_FIPS,
    SYNTHETIC_COUNTY_PREFIXES,
    SYNTHETIC_FIPS_TO_COUNTY_FIPS,
    load_ct_planning_region_map,
    parse_wi_county_fips,
)
from eavs.io import (
    apply_arrow_schema,
    apply_default_file_mode,
    clean_opt_str,
    clean_opt_str_scalar,
    file_sha256,
    is_exact_int_array,
)

CONNECTOR_NAME: str = "finance_mohr"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/mohr"

DATAVERSE_BASE_URL: str = "https://dataverse.harvard.edu"
MOHR_2024_DOI: str = "doi:10.7910/DVN/CSA1IL"
MOHR_MIT2017_DOI: str = "doi:10.7910/DVN/YTIS9L"

MOHR_2024_METADATA_URL: str = (
    f"{DATAVERSE_BASE_URL}/api/datasets/:persistentId/?persistentId={MOHR_2024_DOI}"
)
MOHR_MIT2017_METADATA_URL: str = (
    f"{DATAVERSE_BASE_URL}/api/datasets/:persistentId/?persistentId={MOHR_MIT2017_DOI}"
)

MOHR_GENERAL_TAB: str = "General Dataset.tab"
MOHR_RUCC_TAB: str = "Rural-Urban Codes-2013.tab"
MOHR_MIT_TAB: str = "dataset_mit2017grant_final.tab"

MOHR_2024_TARGET_FILES: tuple[str, ...] = (MOHR_GENERAL_TAB, MOHR_RUCC_TAB)
MOHR_MIT2017_TARGET_FILES: tuple[str, ...] = (MOHR_MIT_TAB,)
MOHR_2024_SKIPPED_FILES: frozenset[str] = frozenset(
    {
        "SPAE 2008-2012-2014-2016-2020.dta",
        "SPAE 2008-2020.dta",
    }
)

DEFAULT_SLEEP_SECONDS: float = 1.5

_THROTTLE_CONTENT_TYPES: tuple[str, ...] = (
    "application/xhtml+xml",
    "application/xhtml",
    "text/html",
)

_THROTTLE_BODY_MARKERS: tuple[bytes, ...] = (
    b"<?xml",
    b"<html",
    b"<!doctype html",
    b"http://www.w3.org/1999/xhtml",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"just a moment...",
    b"too many requests",
    b"access denied",
)

CT_LEGACY_COUNTY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)
HISTORICAL_COUNTY_RENAME_2020_TO_2022: dict[str, str] = {
    "51515": "51019",  # VA Bedford City -> Bedford County (2013)
    "46113": "46102",  # SD Shannon County -> Oglala Lakota County (2015)
    "02270": "02158",  # AK Wade Hampton Census Area -> Kusilvak Census Area (2015)
}
HISTORICAL_COUNTY_SPLIT_2020_ONLY: frozenset[str] = frozenset(
    {
        "02261",  # AK Valdez-Cordova split into Chugach (02063) & Copper River (02066)
    }
)
MULTI_COUNTY_PLACE_FIPS: frozenset[str] = frozenset(
    {
        "1703012000",  # Aurora, IL municipal board spanning Kane/DuPage/Kendall/Will
    }
)
INVALID_UPSTREAM_FIPS10: frozenset[str] = frozenset(
    {
        "3612295082",  # Corrupted NY 10-digit row in General Dataset.tab (36122 is non-existent)
    }
)

_FIVE_DIGIT_RE = re.compile(r"^\d{5}$")
_STATE_SUFFIX_RE = re.compile(r",\s*[A-Za-z .]+$")
_COUNTY_SUFFIX_RE = re.compile(
    r"\s+(county|parish|borough|census area|municipality|city and borough)$",
    re.IGNORECASE,
)

MOHR_GENERAL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("jurisdiction_fips_10", pa.string()),
    ("ct_town_fips", pa.string()),
    ("state_fips", pa.string()),
    ("place_fips", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("jurisdiction_type", pa.string()),
    ("fy_end_month", pa.int64()),
    ("gaap", pa.int64()),
    ("total_expenditure", pa.float64()),
    ("total_expenditure_real", pa.float64()),
    ("ballots_cast", pa.float64()),
    ("registered_voters", pa.float64()),
    ("cost_per_registered_voter", pa.float64()),
    ("cost_per_ballot", pa.float64()),
    ("real_cost_per_registered_voter", pa.float64()),
    ("real_cost_per_ballot", pa.float64()),
    ("sum_real_cost_per_registered_voter", pa.float64()),
    ("sum_real_cost_per_ballot", pa.float64()),
    ("rucc_2013", pa.int64()),
    ("rucc_2013_description", pa.string()),
    ("population_2010", pa.int64()),
)

_MIT_BREAKDOWN_RENAME: tuple[tuple[str, str], ...] = (
    ("elect_tot_expnd", "elect_tot_expnd"),
    ("OperatingExpenditure", "operating_expenditure"),
    ("CapitalOutlay", "capital_outlay"),
    ("personalservices", "personal_services"),
    ("debtservice", "debt_service"),
    ("personalserv", "personal_serv"),
    ("opexpnd", "op_expnd"),
    ("supplesmaterials", "supplies_materials"),
    ("capitaloutlay_A", "capital_outlay_a"),
    ("equiprental", "equip_rental"),
    ("SalariesandWages", "salaries_and_wages"),
    ("EmployeeBenefits", "employee_benefits"),
    ("ServicesandSupplies", "services_and_supplies"),
    ("CapitalOutlay_B", "capital_outlay_b"),
    ("BOEsalaries", "boe_salaries"),
    ("BOEother", "boe_other"),
    ("specialelecexpns", "special_elec_expns"),
    ("SupofElectsalary", "sup_of_elect_salary"),
    ("SupofElectother", "sup_of_elect_other"),
    ("clerkelectsalary", "clerk_elect_salary"),
    ("clerkelectother", "clerk_elect_other"),
    ("countyclerkelectionnobreakdown", "county_clerk_election_no_breakdown"),
    ("elections", "elections"),
    ("salaries", "salaries"),
    ("operating", "operating"),
    ("election_serv_charges_revenue", "election_serv_charges_revenue"),  # NY A1450 exp sub-acct
    ("elect_contr_expnd", "elect_contr_expnd"),
    ("elections_empl_bnfts", "elections_empl_bnfts"),
    ("elect_equip_and_cap_outlay", "elect_equip_and_cap_outlay"),
    ("elect_pers_serv", "elect_pers_serv"),
    ("electwages", "elect_wages"),
    ("electother", "elect_other"),
    ("electop", "elect_op"),
    ("electconst", "elect_const"),
    ("electfixed", "elect_fixed"),
    ("general", "general"),
    ("primary", "primary"),
    ("ElectionServices", "election_services"),
    ("VotersRegistrationServices", "voters_registration_services"),
    ("Notices", "notices"),
    ("Ballots", "ballots"),
    ("Absentee", "absentee"),
    ("VotingEquipment", "voting_equipment"),
    ("PollingPlace", "polling_place"),
    ("PollWorkers", "poll_workers"),
    ("OtherLocalElectionOfficials", "other_local_election_officials"),
    ("Miscellaneous", "miscellaneous"),
)

MOHR_MIT_OPCAP_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county", pa.string()),
    ("fy_end_month", pa.int64()),
    ("gaap", pa.int64()),
    ("operating_total", pa.float64()),
    ("capital_total", pa.float64()),
    *((dst, pa.float64()) for _, dst in _MIT_BREAKDOWN_RENAME),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mohr_general_finance": DatasetSpec(
        dataset_id="finance_mohr_general",
        table_name="mohr_general_finance",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=(),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal 2022+ county/CT Planning Region foreign key to single-PK "
                    "dim_county_2022."
                ),
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal pre-2022 legacy county foreign key to single-PK dim_county_2020."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Mohr et al. (2024) doi:10.7910/DVN/CSA1IL v1.0; excludes SPAE 2008-2020.dta (282 MB).",
            "New England towns carry 10-digit COUSUB codes in jurisdiction_fips_10; CT towns map "
            "to both legacy county_fips_2020 (09001-09015) and 2022+ Planning Regions "
            "(09110-09190) via ct_town_fips.",
            "Statewide (AK/DE), multi-county municipal boards (Aurora IL), and standalone legacy "
            "CT counties without town FIPS intentionally leave county_fips_2022 null.",
            "No non-null natural primary key exists verbatim upstream: only Year, State_Abbr, "
            "and state_fips are non-null across all 67,938 rows while county_fips_2022 (25), "
            "jurisdiction_fips_10 (43,516), jurisdiction_name (7,739), and jurisdiction_type "
            "(23,107) contain nulls.",
        ),
        description=(
            "Mohr et al. (2024) local election administration expenditure panel (1994-2017) "
            "enriched with USDA 2013 Rural-Urban Continuum Codes."
        ),
        physical_name="mohr_general_finance.parquet",
        tags=("finance", "mohr", "dataverse"),
    ),
    "mohr_mit_opcap_finance": DatasetSpec(
        dataset_id="finance_mohr_mit_opcap",
        table_name="mohr_mit_opcap_finance",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=(),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Bitemporal 2022+ county foreign key to single-PK dim_county_2022.",
            ),
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Bitemporal pre-2022 legacy county foreign key to single-PK dim_county_2020."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Mohr et al. MIT 2017 Grant doi:10.7910/DVN/YTIS9L v1.0 omits FIPS codes upstream; "
            "county_fips_2020/county_fips_2022 are backfilled via unambiguous (State_Abbr, "
            "jurisdiction) crosswalk from General Dataset.tab, RUCC 2013, and WI county parser.",
            "Blank trailing rows (314 upstream all-null lines) are removed; non-empty upstream "
            "duplicate (State_Abbr, county, Year) rows are preserved verbatim.",
            "No non-null natural primary key exists verbatim upstream: (Year, State_Abbr, county) "
            "is non-null but carries 62 duplicate rows (MA, ME, MI, WI, TN, VA, FL), and "
            "county_fips_2022 is null on 8,178 rows.",
            "NY subcolumns are shifted relative to NY OSC ST-3 A1450 accounts: operating_total "
            "and capital_total are intentionally NULL for NY. Despite its upstream label, "
            "election_serv_charges_revenue ($377.96M across 2004-2016) behaves as an A1450 "
            "operating expenditure sub-account rather than offsetting revenue: across 285 "
            "NY OSC overlap rows (2012-2016), rev+contr+equip+pers equals A1450 operating within "
            "$1 on 269/285 rows, elections_empl_bnfts equals A14502 capital on 274/285 rows, and "
            "where elect_tot_expnd equals NY OSC total (115 rows), rev is >0 on all 115 and "
            "sum(all 5 subcolumns) matches elect_tot_expnd within $1 on 114/115 rows. Keep "
            "election_serv_charges_revenue verbatim and DO NOT subtract it from elect_tot_expnd.",
        ),
        description=(
            "Mohr et al. MIT 2017 Grant local election finance panel with total expenditure and "
            "state-specific operating vs. capital expenditure breakdowns (1994-2017)."
        ),
        physical_name="mohr_mit_opcap_finance.parquet",
        tags=("finance", "mohr", "mit2017", "dataverse"),
    ),
}


@dataclass(frozen=True)
class DataverseFileSpec:
    """Resolved Harvard Dataverse datafile metadata for one target `.tab` file."""

    doi: str
    filename: str
    file_id: int
    download_url: str
    directory_label: str | None = None
    filesize: int | None = None


@dataclass(frozen=True)
class MohrBuildResult:
    """Outputs and provenance receipts produced by `build_mohr`."""

    paths: CompanionPaths
    general_parquet: Path
    general_receipt: Path
    general_odcs: Path
    mit_opcap_parquet: Path
    mit_opcap_receipt: Path
    mit_opcap_odcs: Path
    row_counts: dict[str, int]
    file_specs: dict[str, DataverseFileSpec]


def _assert_not_xhtml_or_html_response(resp: httpx.Response, *, context: str) -> None:
    """Fail closed if Dataverse returns an HTML/XHTML throttle or WAF response."""
    content_type = (resp.headers.get("content-type") or "").lower()
    for bad_ct in _THROTTLE_CONTENT_TYPES:
        if bad_ct in content_type:
            raise ValueError(
                f"Rejected Dataverse throttle/HTML response ({content_type!r}) for {context}."
            )


def _validate_non_xhtml_bytes(path: Path, *, expected: str) -> None:
    """Reject empty files and HTML/XHTML throttle payloads on disk."""
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"Empty or missing Dataverse {expected} payload at {path}.")
    with path.open("rb") as fh:
        head = fh.read(1024)
    head_nobom = head[3:] if head.startswith(b"\xef\xbb\xbf") else head
    head_low = head_nobom.lstrip().lower()
    for marker in _THROTTLE_BODY_MARKERS:
        if marker in head_low:
            raise ValueError(
                f"Rejected XHTML/HTML throttle page while expecting Dataverse {expected} at {path}."
            )
    if expected == "json" and not (head_low.startswith(b"{") or head_low.startswith(b"[")):
        raise ValueError(f"Expected JSON metadata payload at {path}, got {head[:32]!r}.")


def resolve_dataverse_files(
    metadata: Mapping[str, Any],
    *,
    doi: str,
    target_files: Sequence[str],
    base_url: str = DATAVERSE_BASE_URL,
) -> dict[str, DataverseFileSpec]:
    """Resolve ONLY `target_files` to Dataverse datafile IDs, skipping large `.dta` archives."""
    data = metadata.get("data")
    if not isinstance(data, Mapping):
        raise ValueError(f"Dataverse metadata JSON for {doi} missing 'data' object.")
    latest = data.get("latestVersion")
    if not isinstance(latest, Mapping):
        raise ValueError(f"Dataverse metadata JSON for {doi} missing 'data.latestVersion' object.")
    files = latest.get("files")
    if not isinstance(files, list):
        raise ValueError(f"Dataverse metadata JSON for {doi} missing 'data.latestVersion.files'.")

    wanted = {name.lower(): name for name in target_files}
    skipped_low = {name.lower() for name in MOHR_2024_SKIPPED_FILES}
    resolved: dict[str, DataverseFileSpec] = {}
    root = base_url.rstrip("/")

    for entry in files:
        if not isinstance(entry, Mapping):
            continue
        df_meta = entry.get("dataFile")
        if not isinstance(df_meta, Mapping):
            continue
        raw_label = entry.get("label") or df_meta.get("filename") or ""
        basename = Path(str(raw_label).strip()).name
        key = basename.lower()
        if key in skipped_low or key.endswith(".dta"):
            continue
        if key not in wanted:
            continue
        canonical = wanted[key]
        raw_id = df_meta.get("id")
        if isinstance(raw_id, bool) or not isinstance(raw_id, (int, str)):
            raise ValueError(f"Invalid Dataverse file id {raw_id!r} for {canonical}.")
        try:
            file_id = int(str(raw_id).strip())
        except ValueError as exc:
            raise ValueError(f"Non-integer Dataverse file id {raw_id!r} for {canonical}.") from exc
        if file_id <= 0:
            raise ValueError(f"Non-positive Dataverse file id {file_id} for {canonical}.")
        if canonical in resolved:
            raise ValueError(
                f"Duplicate Dataverse metadata entries for {canonical!r}: "
                f"{resolved[canonical].file_id} vs {file_id}."
            )
        dl_url = f"{root}/api/access/datafile/{file_id}"
        assert_tier_a_url_safe(dl_url)
        raw_size = df_meta.get("filesize")
        filesize = (
            int(raw_size) if isinstance(raw_size, int) and not isinstance(raw_size, bool) else None
        )
        resolved[canonical] = DataverseFileSpec(
            doi=doi,
            filename=canonical,
            file_id=file_id,
            download_url=dl_url,
            directory_label=clean_opt_str_scalar(entry.get("directoryLabel")),
            filesize=filesize,
        )

    missing = [name for name in target_files if name not in resolved]
    if missing:
        raise ValueError(f"Dataverse dataset {doi} metadata missing required file(s): {missing}.")
    return resolved


def _stream_dataverse_file(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    expected: str,
    timeout: float = 180.0,
) -> tuple[Path, str]:
    """Stream one full Dataverse URL atomically, rejecting HTTP != 200 (incl. 206) and HTML."""
    assert_tier_a_url_safe(url)
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        logger.info(f"Fetching Dataverse {expected}: {url} -> {target}")
        with client.stream("GET", url, timeout=timeout) as resp:
            _assert_not_xhtml_or_html_response(resp, context=url)
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for full Dataverse {expected} download from {url}, "
                    f"got HTTP {resp.status_code}."
                )
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                for chunk in resp.iter_bytes():
                    tmp_file.write(chunk)
        assert tmp_path is not None
        _validate_non_xhtml_bytes(tmp_path, expected=expected)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, file_sha256(target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def download_mohr_tabs(
    raw_dir: Path,
    *,
    mohr_2024_metadata_url: str = MOHR_2024_METADATA_URL,
    mohr_mit_metadata_url: str = MOHR_MIT2017_METADATA_URL,
    base_url: str = DATAVERSE_BASE_URL,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 180.0,
) -> tuple[dict[str, Path], dict[str, str], dict[str, DataverseFileSpec]]:
    """Resolve and download the 3 Mohr `.tab` files (skipping 282 MB SPAE `.dta`)."""
    if sleep_seconds < 0:
        raise ValueError(f"sleep_seconds must be non-negative, got {sleep_seconds!r}.")
    assert_tier_a_url_safe(mohr_2024_metadata_url)
    assert_tier_a_url_safe(mohr_mit_metadata_url)

    out_dir = Path(raw_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    dataset_jobs: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
        (
            MOHR_2024_DOI,
            mohr_2024_metadata_url,
            "metadata_mohr_2024.json",
            MOHR_2024_TARGET_FILES,
        ),
        (
            MOHR_MIT2017_DOI,
            mohr_mit_metadata_url,
            "metadata_mohr_mit2017.json",
            MOHR_MIT2017_TARGET_FILES,
        ),
    )
    all_targets = (*MOHR_2024_TARGET_FILES, *MOHR_MIT2017_TARGET_FILES)

    cached_paths: dict[str, Path] = {}
    cached_shas: dict[str, str] = {}
    all_cached = True
    for fname in all_targets:
        candidate = out_dir / fname
        if candidate.is_file() and candidate.stat().st_size > 0:
            _validate_non_xhtml_bytes(candidate, expected="tab")
            cached_paths[fname] = candidate
            cached_shas[fname] = file_sha256(candidate)
        else:
            all_cached = False

    if all_cached:
        specs: dict[str, DataverseFileSpec] = {}
        for doi, _, meta_name, targets in dataset_jobs:
            meta_cache = out_dir / meta_name
            if meta_cache.is_file() and meta_cache.stat().st_size > 0:
                _validate_non_xhtml_bytes(meta_cache, expected="json")
                specs.update(
                    resolve_dataverse_files(
                        json.loads(meta_cache.read_text(encoding="utf-8")),
                        doi=doi,
                        target_files=targets,
                        base_url=base_url,
                    )
                )
        return cached_paths, cached_shas, specs

    if offline:
        missing = [f for f in all_targets if f not in cached_paths]
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached Mohr .tab file(s) "
            f"{missing} in {out_dir}."
        )

    eff_transport = blocked_network_transport() if offline else transport
    requests_made = 0

    def _pace() -> None:
        nonlocal requests_made
        if requests_made > 0 and sleep_seconds > 0:
            sleep_fn(sleep_seconds)
        requests_made += 1

    paths: dict[str, Path] = dict(cached_paths)
    shas: dict[str, str] = dict(cached_shas)
    specs = {}

    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        for doi, meta_url, meta_name, targets in dataset_jobs:
            meta_cache = out_dir / meta_name
            if meta_cache.is_file() and meta_cache.stat().st_size > 0:
                _validate_non_xhtml_bytes(meta_cache, expected="json")
                metadata = json.loads(meta_cache.read_text(encoding="utf-8"))
            else:
                _pace()
                meta_path, _ = _stream_dataverse_file(
                    meta_url,
                    meta_cache,
                    client=client,
                    expected="json",
                    timeout=timeout,
                )
                metadata = json.loads(meta_path.read_text(encoding="utf-8"))

            ds_specs = resolve_dataverse_files(
                metadata,
                doi=doi,
                target_files=targets,
                base_url=base_url,
            )
            specs.update(ds_specs)

            for fname in targets:
                if fname in paths:
                    continue
                _pace()
                dl_path, sha = _stream_dataverse_file(
                    ds_specs[fname].download_url,
                    out_dir / fname,
                    client=client,
                    expected="tab",
                    timeout=timeout,
                )
                paths[fname] = dl_path
                shas[fname] = sha

    return paths, shas, specs


def _parse_fips_digits(raw: object) -> str | None:
    """Parse raw integer, float (`37001.0`), or scientific (`9.0130108E8`) FIPS to digits."""
    if raw is None or pd.isna(raw):
        return None
    text = str(raw).strip()
    if not text:
        return None
    if text.isdigit():
        return text
    if text.endswith(".0") and text[:-2].isdigit():
        return text[:-2]
    try:
        fval = float(text)
    except ValueError as exc:
        raise ValueError(f"Malformed Mohr FIPS value: {raw!r}") from exc
    if not np.isfinite(fval) or fval <= 0 or fval != np.trunc(fval):
        raise ValueError(f"Non-integer Mohr FIPS value: {raw!r}")
    return str(int(round(fval)))


def resolve_bitemporal_county_fips(
    raw_fips: object,
    *,
    ct_map: Mapping[str, str] | None = None,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Resolve raw FIPS to `(county_fips_2020, county_fips_2022, jurisdiction_fips_10, ct_town)`.

    Handles:
    - 4/5-digit county FIPS (including VA 51515->51019, SD 46113->46102, AK 02270->02158,
      AK 02261 split, statewide `SS000`, CT legacy `09001-09015` -> 2020 only, and CT 2022+
      Planning Regions `09110-09190` -> 2022 only).
    - 9/10-digit COUSUB/PLACE codes (CT 169 towns via `load_ct_planning_region_map`, New England
      towns `SSCCCTTTTT`, IL municipal boards via `PLACE_TO_COUNTY_FIPS`, multi-county Aurora IL).
    """
    digits = _parse_fips_digits(raw_fips)
    if digits is None:
        return None, None, None, None

    active_ct = load_ct_planning_region_map() if ct_map is None else ct_map

    def _classify_5(code5: str) -> tuple[str | None, str | None]:
        if not _FIVE_DIGIT_RE.match(code5):
            raise ValueError(f"Invalid 5-digit county FIPS: {code5!r}")
        if code5[2:5] == "000" or code5 in SYNTHETIC_COUNTY_PREFIXES:
            return None, None
        if code5 in CT_LEGACY_COUNTY_FIPS:
            return code5, None
        if code5 in CT_PLANNING_REGION_FIPS:
            return None, code5
        if code5 in HISTORICAL_COUNTY_RENAME_2020_TO_2022:
            return code5, HISTORICAL_COUNTY_RENAME_2020_TO_2022[code5]
        if code5 in HISTORICAL_COUNTY_SPLIT_2020_ONLY:
            return code5, None
        return code5, code5

    if len(digits) <= 5:
        c2020, c2022 = _classify_5(digits.zfill(5))
        return c2020, c2022, None, None

    if len(digits) in (9, 10):
        code10 = digits.zfill(10)
        if code10 in MULTI_COUNTY_PLACE_FIPS or code10 in INVALID_UPSTREAM_FIPS10:
            return None, None, code10, None
        if code10 in PLACE_TO_COUNTY_FIPS:
            mapped = PLACE_TO_COUNTY_FIPS[code10]
            return mapped, mapped, code10, None
        if code10 in SYNTHETIC_FIPS_TO_COUNTY_FIPS:
            mapped = SYNTHETIC_FIPS_TO_COUNTY_FIPS[code10]
            return mapped, mapped, code10, None
        if code10 in active_ct:
            return code10[:5], active_ct[code10], code10, code10
        if code10[:5] in CT_LEGACY_COUNTY_FIPS:
            return code10[:5], None, code10, code10
        c2020, c2022 = _classify_5(code10[:5])
        return c2020, c2022, code10, None

    raise ValueError(f"Malformed Mohr FIPS digit length ({len(digits)}): {raw_fips!r}")


def _coerce_nullable_int(series: pd.Series, *, col_name: str) -> pd.Series:
    num = pd.to_numeric(series, errors="coerce")
    valid = num.dropna()
    if not valid.empty and not is_exact_int_array(valid):
        raise ValueError(f"Mohr column {col_name!r} contains non-integer values.")
    return num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))


def _clean_county_text(value: object) -> str | None:
    text = clean_opt_str_scalar(value)
    if text is None:
        return None
    cleaned = text.replace("\xa0", " ").replace("\ufffd", "").strip()
    cleaned = re.sub(r"\s+", " ", cleaned)
    return cleaned or None


def _jurisdiction_lookup_key(name: object) -> str | None:
    cleaned = _clean_county_text(name)
    if cleaned is None:
        return None
    norm = _STATE_SUFFIX_RE.sub("", cleaned).strip()
    norm = _COUNTY_SUFFIX_RE.sub("", norm).strip()
    norm = re.sub(r"\s+", " ", norm).upper()
    return norm or None


def _read_tab_with_encoding_fallback(path: Path) -> pd.DataFrame:
    """Read tab-delimited Dataverse file cleanly (handling occasional latin-1 NBSP bytes)."""
    tab_path = Path(path)
    _validate_non_xhtml_bytes(tab_path, expected="tab")
    for encoding in ("utf-8", "cp1252", "latin-1"):
        try:
            df = pd.read_csv(
                tab_path,
                sep="\t",
                dtype=str,
                keep_default_na=True,
                na_values=["", ".", "NA", "NaN", "nan"],
                low_memory=False,
                encoding=encoding,
            )
            df.columns = [str(c).strip() for c in df.columns]
            return df
        except UnicodeDecodeError:
            continue
    raise ValueError(f"Unable to decode Dataverse tab file {tab_path} as UTF-8/CP1252/Latin-1.")


def parse_mohr_rucc_tab(path: Path) -> pd.DataFrame:
    """Parse `Rural-Urban Codes-2013.tab` into normalized county RUCC metadata."""
    raw = _read_tab_with_encoding_fallback(path)
    raw = raw.dropna(how="all").reset_index(drop=True)
    required = {"CountyFIPS", "State"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Mohr RUCC file {path} missing required column(s): {missing}.")

    ct_map = load_ct_planning_region_map()
    fips_2020: list[str | None] = []
    fips_2022: list[str | None] = []
    for val in raw["CountyFIPS"].tolist():
        c2020, c2022, _, _ = resolve_bitemporal_county_fips(val, ct_map=ct_map)
        fips_2020.append(c2020)
        fips_2022.append(c2022)

    out = pd.DataFrame(
        {
            "State_Abbr": normalize_state_abbr(raw["State"]),
            "county_fips_2020": pd.Series(
                fips_2020, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "county_fips_2022": pd.Series(
                fips_2022, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "county_name": (
                clean_opt_str(raw["County_Name"])
                if "County_Name" in raw.columns
                else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.string()))
            ),
            "population_2010": (
                _coerce_nullable_int(raw["Population_2010"], col_name="Population_2010")
                if "Population_2010" in raw.columns
                else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.int64()))
            ),
            "rucc_2013": (
                _coerce_nullable_int(raw["RUCC_2013"], col_name="RUCC_2013")
                if "RUCC_2013" in raw.columns
                else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.int64()))
            ),
            "rucc_2013_description": (
                clean_opt_str(raw["Description"])
                if "Description" in raw.columns
                else pd.Series([pd.NA] * len(raw), dtype=pd.ArrowDtype(pa.string()))
            ),
        }
    )
    return out.reset_index(drop=True)


def parse_mohr_general_tab(
    path: Path,
    *,
    rucc_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Parse Mohr et al. 2024 `General Dataset.tab` with bitemporal FIPS and optional RUCC join."""
    raw = _read_tab_with_encoding_fallback(path)
    raw = raw.dropna(how="all").reset_index(drop=True)

    required = {"State", "Year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Mohr General Dataset {path} missing required column(s): {missing}.")
    if "CountyFIPS_str" not in raw.columns and "CountyFIPS" not in raw.columns:
        raise ValueError(f"Mohr General Dataset {path} missing CountyFIPS/CountyFIPS_str columns.")

    states = normalize_state_abbr(raw["State"])
    years = _coerce_nullable_int(raw["Year"], col_name="Year")

    if "CountyFIPS_str" in raw.columns and "CountyFIPS" in raw.columns:
        raw_fips_series = raw["CountyFIPS_str"].where(
            raw["CountyFIPS_str"].notna(), raw["CountyFIPS"]
        )
    elif "CountyFIPS_str" in raw.columns:
        raw_fips_series = raw["CountyFIPS_str"]
    else:
        raw_fips_series = raw["CountyFIPS"]

    ct_map = load_ct_planning_region_map()
    c2020_list: list[str | None] = []
    c2022_list: list[str | None] = []
    fips10_list: list[str | None] = []
    ct_town_list: list[str | None] = []
    for raw_f in raw_fips_series.tolist():
        c2020, c2022, f10, ct_town = resolve_bitemporal_county_fips(raw_f, ct_map=ct_map)
        c2020_list.append(c2020)
        c2022_list.append(c2022)
        fips10_list.append(f10)
        ct_town_list.append(ct_town)

    # Derive canonical 2-digit state_fips from StateFIPS or STATE_ABBR_TO_FIPS fallback.
    raw_st_fips = raw["StateFIPS"].tolist() if "StateFIPS" in raw.columns else [None] * len(raw)
    st_fips_list: list[str | None] = []
    for st_abbr, st_raw in zip(states.tolist(), raw_st_fips, strict=True):
        parsed = _parse_fips_digits(st_raw)
        if parsed is not None and len(parsed) <= 2:
            st_fips_list.append(parsed.zfill(2))
        elif st_abbr is not None and not pd.isna(st_abbr):
            st_fips_list.append(STATE_ABBR_TO_FIPS.get(str(st_abbr)))
        else:
            st_fips_list.append(None)

    def _opt_float(col: str) -> pd.Series:
        if col not in raw.columns:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.float64()))
        return (
            pd.to_numeric(raw[col], errors="coerce")
            .astype("Float64")
            .astype(pd.ArrowDtype(pa.float64()))
        )

    def _opt_int(col: str) -> pd.Series:
        if col not in raw.columns:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.int64()))
        return _coerce_nullable_int(raw[col], col_name=col)

    def _opt_str(col: str) -> pd.Series:
        if col not in raw.columns:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        return clean_opt_str(raw[col])

    out = pd.DataFrame(
        {
            "Year": years,
            "State_Abbr": states,
            "county_fips_2022": pd.Series(
                c2022_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "county_fips_2020": pd.Series(
                c2020_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "jurisdiction_fips_10": pd.Series(
                fips10_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "ct_town_fips": pd.Series(
                ct_town_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "state_fips": pd.Series(
                st_fips_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "place_fips": _opt_str("PlaceFIPS"),
            "jurisdiction_name": _opt_str("Jurisdiction"),
            "jurisdiction_type": _opt_str("Jurisdiction_Type"),
            "fy_end_month": _opt_int("FY_End"),
            "gaap": _opt_int("GAAP"),
            "total_expenditure": _opt_float("Total_num"),
            "total_expenditure_real": _opt_float("Total_num_real"),
            "ballots_cast": _opt_float("newballotscast"),
            "registered_voters": _opt_float("newregvoters"),
            "cost_per_registered_voter": _opt_float("newcostperreg"),
            "cost_per_ballot": _opt_float("newcostperbal"),
            "real_cost_per_registered_voter": _opt_float("realcostperreg"),
            "real_cost_per_ballot": _opt_float("realcostperbal"),
            "sum_real_cost_per_registered_voter": _opt_float("sumrealcostperreg"),
            "sum_real_cost_per_ballot": _opt_float("sumrealcostperbal"),
        }
    )

    if rucc_df is not None and not rucc_df.empty:
        rucc_valid = rucc_df.dropna(subset=["county_fips_2020"]).copy()
        # Keep unique 5-digit county_fips_2020 rows so statewide/duplicate rows never fan out.
        rucc_unique = rucc_valid.drop_duplicates(subset=["county_fips_2020"], keep="first")[
            ["county_fips_2020", "rucc_2013", "rucc_2013_description", "population_2010"]
        ]
        out = out.merge(rucc_unique, on="county_fips_2020", how="left", validate="many_to_one")
    else:
        out["rucc_2013"] = pd.Series([pd.NA] * len(out), dtype=pd.ArrowDtype(pa.int64()))
        out["rucc_2013_description"] = pd.Series(
            [pd.NA] * len(out), dtype=pd.ArrowDtype(pa.string())
        )
        out["population_2010"] = pd.Series([pd.NA] * len(out), dtype=pd.ArrowDtype(pa.int64()))

    out = out.sort_values(
        by=["Year", "State_Abbr", "county_fips_2020", "jurisdiction_fips_10", "jurisdiction_name"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)
    return apply_arrow_schema(out, MOHR_GENERAL_SCHEMA)


def build_mohr_county_crosswalk(
    general_df: pd.DataFrame,
    rucc_df: pd.DataFrame | None = None,
) -> dict[tuple[str, str], tuple[str | None, str | None]]:
    """Build unambiguous `(State_Abbr, normalized_jurisdiction) -> (fips_2020, fips_2022)` map."""
    candidates: dict[tuple[str, str], set[tuple[str | None, str | None]]] = {}

    def _add_source(df: pd.DataFrame, name_col: str) -> None:
        if not {"State_Abbr", name_col, "county_fips_2020", "county_fips_2022"}.issubset(
            df.columns
        ):
            return
        sub = df[["State_Abbr", name_col, "county_fips_2020", "county_fips_2022"]]
        for st, jname, f20, f22 in sub.itertuples(index=False):
            st_clean = clean_opt_str_scalar(st)
            key_name = _jurisdiction_lookup_key(jname)
            c20 = clean_opt_str_scalar(f20)
            c22 = clean_opt_str_scalar(f22)
            if not st_clean or not key_name or (c20 is None and c22 is None):
                continue
            candidates.setdefault((st_clean.upper(), key_name), set()).add((c20, c22))

    if rucc_df is not None and not rucc_df.empty:
        _add_source(rucc_df, "county_name")
    _add_source(general_df, "jurisdiction_name")

    return {key: next(iter(vals)) for key, vals in candidates.items() if len(vals) == 1}


def parse_mohr_mit_opcap_tab(
    path: Path,
    *,
    county_crosswalk: Mapping[tuple[str, str], tuple[str | None, str | None]] | None = None,
) -> pd.DataFrame:
    """Parse Mohr et al. MIT 2017 Grant `dataset_mit2017grant_final.tab`."""
    raw = _read_tab_with_encoding_fallback(path)
    # Drop completely blank trailing rows (314 all-null lines in upstream Dataverse tab).
    raw = raw.dropna(how="all").reset_index(drop=True)

    required = {"state", "county", "year"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"Mohr MIT 2017 file {path} missing required column(s): {missing}.")

    # Drop rows where all three key identifiers are null.
    raw = raw.dropna(subset=["state", "county", "year"], how="all").reset_index(drop=True)

    states = normalize_state_abbr(raw["state"])
    years = _coerce_nullable_int(raw["year"], col_name="year")
    counties = pd.Series(
        [_clean_county_text(v) for v in raw["county"].tolist()],
        index=raw.index,
        dtype=pd.ArrowDtype(pa.string()),
    )

    c2020_list: list[str | None] = []
    c2022_list: list[str | None] = []
    for st, cty in zip(states.tolist(), counties.tolist(), strict=True):
        st_clean = clean_opt_str_scalar(st)
        cty_clean = clean_opt_str_scalar(cty)
        hit: tuple[str | None, str | None] | None = None
        if st_clean == "WI" and cty_clean:
            wi_fips = parse_wi_county_fips(cty_clean)
            if wi_fips is not None:
                hit = (wi_fips, wi_fips)
        if hit is None and county_crosswalk and st_clean and cty_clean:
            key_name = _jurisdiction_lookup_key(cty_clean)
            if key_name:
                hit = county_crosswalk.get((st_clean.upper(), key_name))
                if hit is None and key_name.endswith(" CITY"):
                    hit = county_crosswalk.get((st_clean.upper(), key_name[:-5].strip()))
        if hit is not None:
            c2020_list.append(hit[0])
            c2022_list.append(hit[1])
        else:
            c2020_list.append(None)
            c2022_list.append(None)

    out_cols: dict[str, Any] = {
        "Year": years,
        "State_Abbr": states,
        "county_fips_2022": pd.Series(
            c2022_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
        ),
        "county_fips_2020": pd.Series(
            c2020_list, index=raw.index, dtype=pd.ArrowDtype(pa.string())
        ),
        "county": counties,
        "fy_end_month": (
            _coerce_nullable_int(raw["FYend"], col_name="FYend")
            if "FYend" in raw.columns
            else pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.int64()))
        ),
        "gaap": (
            _coerce_nullable_int(raw["gaap"], col_name="gaap")
            if "gaap" in raw.columns
            else pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.int64()))
        ),
    }

    for src_col, dst_col in _MIT_BREAKDOWN_RENAME:
        if src_col in raw.columns:
            out_cols[dst_col] = (
                pd.to_numeric(raw[src_col], errors="coerce")
                .astype("Float64")
                .astype(pd.ArrowDtype(pa.float64()))
            )
        else:
            out_cols[dst_col] = pd.Series(
                [pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.float64())
            )

    out = pd.DataFrame(out_cols, index=raw.index)

    # State-verified operating & capital totals matching budget_harmonizer accounting rules.
    # Avoid cross-state coalescing that silently drops companion lines (e.g., FL personal_services,
    # NE personal_serv, NM salaries, NV salaries_and_wages/employee_benefits, NC elect_const/fixed)
    # and leave NY NULL where upstream subcolumns are shifted relative to NY OSC ST-3 A1450.
    f64 = pd.ArrowDtype(pa.float64())
    na_f64 = pd.Series([pd.NA] * len(out), index=out.index, dtype=f64)
    st_s = out["State_Abbr"].astype("string")
    is_ny = (st_s == "NY").fillna(False)
    is_fl = (st_s == "FL").fillna(False)
    is_nc = (st_s == "NC").fillna(False)
    is_nv = (st_s == "NV").fillna(False)
    is_nm = (st_s == "NM").fillna(False)
    is_ne = (st_s == "NE").fillna(False)

    op_total = na_f64.copy()
    cap_total = na_f64.copy()

    # FL: full operating = personal_services + operating_expenditure (strict: NA if either missing).
    fl_op = (out["personal_services"] + out["operating_expenditure"]).where(
        out["personal_services"].notna() & out["operating_expenditure"].notna(), pd.NA
    )
    op_total = op_total.where(~is_fl, fl_op)
    cap_total = cap_total.where(~is_fl, out["capital_outlay"])

    # NC: operating = elect_op; capital = elect_const + elect_fixed (strict when both present).
    nc_op = out["elect_op"].where(out["elect_op"].notna(), out["operating_expenditure"])
    nc_cap_raw = (out["elect_const"] + out["elect_fixed"]).where(
        out["elect_const"].notna() & out["elect_fixed"].notna(), pd.NA
    )
    nc_no_split_cols = out["elect_const"].isna() & out["elect_fixed"].isna()
    nc_cap = nc_cap_raw.where(~nc_no_split_cols, out["capital_outlay"])
    op_total = op_total.where(~is_nc, nc_op)
    cap_total = cap_total.where(~is_nc, nc_cap)

    # NV: operating = salaries_and_wages + employee_benefits + services_and_supplies (strict).
    nv_op = (
        out["salaries_and_wages"] + out["employee_benefits"] + out["services_and_supplies"]
    ).where(
        out["salaries_and_wages"].notna()
        & out["employee_benefits"].notna()
        & out["services_and_supplies"].notna(),
        pd.NA,
    )
    op_total = op_total.where(~is_nv, nv_op)
    cap_total = cap_total.where(~is_nv, out["capital_outlay_b"])

    # NM: operating = salaries + operating (strict); no capital line in upstream Mohr NM table.
    nm_op = (out["salaries"] + out["operating"]).where(
        out["salaries"].notna() & out["operating"].notna(), pd.NA
    )
    op_total = op_total.where(~is_nm, nm_op)

    # NE: require both personal_serv and op_expnd; add supplies_materials/equip_rental when present
    # (median ratio vs elect_tot_expnd rises from 0.738 to 0.950 when supplies & rentals are added).
    ne_base = out["personal_serv"].notna() & out["op_expnd"].notna()
    ne_op = (
        out["personal_serv"]
        + out["op_expnd"]
        + out["supplies_materials"].fillna(0.0)
        + out["equip_rental"].fillna(0.0)
    ).where(ne_base, pd.NA)
    op_total = op_total.where(~is_ne, ne_op)
    cap_total = cap_total.where(~is_ne, out["capital_outlay_a"])

    # CA and any other non-NY state using direct operating_expenditure / capital_outlay columns.
    is_other = ~(is_ny | is_fl | is_nc | is_nv | is_nm | is_ne)
    op_total = op_total.where(~is_other, out["operating_expenditure"])
    cap_total = cap_total.where(~is_other, out["capital_outlay"])

    # NY explicitly stays NULL because upstream Mohr MIT NY subcolumns are shifted vs NY OSC ST-3.
    out["operating_total"] = op_total.astype(f64)
    out["capital_total"] = cap_total.astype(f64)

    out = out.sort_values(
        by=["Year", "State_Abbr", "county_fips_2022", "county"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)
    return apply_arrow_schema(out, MOHR_MIT_OPCAP_SCHEMA)


def build_mohr(
    data_dir: Path | None = None,
    *,
    mohr_2024_metadata_url: str = MOHR_2024_METADATA_URL,
    mohr_mit_metadata_url: str = MOHR_MIT2017_METADATA_URL,
    base_url: str = DATAVERSE_BASE_URL,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MohrBuildResult:
    """Download, normalize, and emit Parquet, SHA-256 receipts, and ODCS contracts for Mohr."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    tab_paths, raw_shas, specs = download_mohr_tabs(
        paths.raw_dir,
        mohr_2024_metadata_url=mohr_2024_metadata_url,
        mohr_mit_metadata_url=mohr_mit_metadata_url,
        base_url=base_url,
        sleep_seconds=sleep_seconds,
        sleep_fn=sleep_fn,
        transport=transport,
        offline=offline,
    )

    rucc_df = parse_mohr_rucc_tab(tab_paths[MOHR_RUCC_TAB])
    general_df = parse_mohr_general_tab(tab_paths[MOHR_GENERAL_TAB], rucc_df=rucc_df)
    crosswalk = build_mohr_county_crosswalk(general_df, rucc_df)
    mit_df = parse_mohr_mit_opcap_tab(tab_paths[MOHR_MIT_TAB], county_crosswalk=crosswalk)

    gen_urls = [mohr_2024_metadata_url]
    for fname in MOHR_2024_TARGET_FILES:
        if fname in specs:
            gen_urls.append(specs[fname].download_url)

    mit_urls = [mohr_mit_metadata_url]
    if MOHR_MIT_TAB in specs:
        mit_urls.append(specs[MOHR_MIT_TAB].download_url)

    general_pq, general_rec = write_parquet_with_receipt(
        general_df,
        paths.external_dir / "mohr_general_finance.parquet",
        source_urls=gen_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={
            MOHR_GENERAL_TAB: raw_shas[MOHR_GENERAL_TAB],
            MOHR_RUCC_TAB: raw_shas[MOHR_RUCC_TAB],
        },
        extra_meta={
            "connector": CONNECTOR_NAME,
            "doi": MOHR_2024_DOI,
            "skipped_files": sorted(MOHR_2024_SKIPPED_FILES),
            "rucc_matched_rows": int(general_df["rucc_2013"].notna().sum()),
            "ct_town_mapped_rows": int(general_df["ct_town_fips"].notna().sum()),
        },
    )
    general_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(general_pq, DATASET_SPECS["mohr_general_finance"]),
        general_pq.with_suffix(".odcs.json"),
    )

    mit_pq, mit_rec = write_parquet_with_receipt(
        mit_df,
        paths.external_dir / "mohr_mit_opcap_finance.parquet",
        source_urls=mit_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={MOHR_MIT_TAB: raw_shas[MOHR_MIT_TAB]},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "doi": MOHR_MIT2017_DOI,
            "crosswalk_matched_fips_2022_rows": int(mit_df["county_fips_2022"].notna().sum()),
            "crosswalk_matched_fips_2020_rows": int(mit_df["county_fips_2020"].notna().sum()),
            "ny_election_serv_charges_revenue_note": (
                "Retained verbatim and NOT subtracted from elect_tot_expnd; NY OSC ST-3 "
                "overlap (2012-2016) shows it behaves as an A1450 operating expenditure "
                "sub-account rather than offsetting revenue."
            ),
        },
    )
    mit_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(mit_pq, DATASET_SPECS["mohr_mit_opcap_finance"]),
        mit_pq.with_suffix(".odcs.json"),
    )

    row_counts = {
        "mohr_general_finance": len(general_df),
        "mohr_mit_opcap_finance": len(mit_df),
    }
    logger.success(f"Built Mohr election finance artifacts: {row_counts}")
    return MohrBuildResult(
        paths=paths,
        general_parquet=general_pq,
        general_receipt=general_rec,
        general_odcs=general_odcs,
        mit_opcap_parquet=mit_pq,
        mit_opcap_receipt=mit_rec,
        mit_opcap_odcs=mit_odcs,
        row_counts=row_counts,
        file_specs=specs,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest Mohr et al. 2024 and MIT 2017 Grant election finance Dataverse tables."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=DEFAULT_SLEEP_SECONDS,
        help=f"Minimum delay between Dataverse HTTP calls (default: {DEFAULT_SLEEP_SECONDS}s).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw .tab files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_mohr(
        args.data_dir,
        sleep_seconds=args.sleep_seconds,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_SLEEP_SECONDS",
    "ENTITY_GRAIN",
    "MOHR_2024_DOI",
    "MOHR_2024_METADATA_URL",
    "MOHR_2024_SKIPPED_FILES",
    "MOHR_2024_TARGET_FILES",
    "MOHR_GENERAL_SCHEMA",
    "MOHR_MIT2017_DOI",
    "MOHR_MIT2017_METADATA_URL",
    "MOHR_MIT2017_TARGET_FILES",
    "MOHR_MIT_OPCAP_SCHEMA",
    "SUBDIR",
    "DataverseFileSpec",
    "MohrBuildResult",
    "build_mohr",
    "build_mohr_county_crosswalk",
    "download_mohr_tabs",
    "main",
    "parse_mohr_general_tab",
    "parse_mohr_mit_opcap_tab",
    "parse_mohr_rucc_tab",
    "resolve_bitemporal_county_fips",
    "resolve_dataverse_files",
]
