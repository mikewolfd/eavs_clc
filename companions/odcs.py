"""Standalone ODCS v3.2.0 DataContract generator and Arrow schema parity verifier.

Implements DDK's exact Arrow declaration profile (``urn:ddk:odcs:arrow-declaration:3``) using
pure Python stdlib and ``pyarrow`` with zero ``ddk`` runtime dependency so ``eavs_clc`` stays
100% standalone while remaining mechanically interoperable with DDK catalogs, RefSpec concept
registries, and SpicyGov / Congressional-Tech federation.

Contract boundary (3-bucket model):
1. Raw upstream files (``data/raw/**`` & transient Tier C streams): NO ODCS contracts
   (pinned strictly by SHA-256 + capture metadata in ``build_manifest.json`` / ``.sha256.json``).
2. External normalized Parquet tables (``data/external/**``, ``companions*/``): emit ODCS v3.2.0
   contracts tagged ``origin="publisher"`` or ``"third_party"``.
3. Internal EAVS tables (``data/cleaned/**``, ``data/enriched/**``, ``data/processed/**``, and
   analytical marts): emit ODCS v3.2.0 contracts tagged ``origin="rule"`` with explicit
   ``primaryKey``, declared verified ``relationships``, and ``visibility="internal"`` for
   diagnostic/helper tables.

Bitemporal geographic succession guardrail:
Never assert ``owl:sameAs`` across historical geographic splits or renames (e.g., CT legacy
counties ``09001-09015`` vs. 2022 Planning Regions ``09110-09190``, VA Bedford City ``51515``
vs. ``51019``, or ``historical_geo_overrides.csv``). Model succession strictly via explicit
bridge-table relationships referencing ``eavs_geo_bridge.parquet`` (``match="project_rule"``).
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field, replace
from functools import lru_cache
import hashlib
import importlib
import json
import math
from pathlib import Path
import posixpath
import re
import sys
from types import MappingProxyType
from typing import Any, Literal

from loguru import logger
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from companions.common import ConnectorTier, EntityGrain, receipt_path_for
from companions.plain_language import PLAIN_WORDING
from eavs.config import resolve_data_dir
from eavs.fips import GEO_RESOLUTIONS
from eavs.io import file_sha256, write_text_atomic
from eavs.policy_survey import ERIC_INTERCYCLE_STATUSES, POLICY_SENTINELS
from eavs.provenance import (
    VALID_MANIFEST_TIERS,
    _classify_rel_tier,
    _normalize_manifest_tiers,
)
from verified_voting.audit import DRE_AGREEMENT_STATUSES
from verified_voting.clean import VERIFIER_JOIN_METHODS

ODCS_API_VERSION: str = "v3.2.0"
ODCS_CONTRACT_VERSION: str = "1.0.0"
DDK_ARROW_EXACT_PROFILE: str = "urn:ddk:odcs:arrow-declaration:3"
DDK_ARROW_OBSERVER_PROFILE: str = "urn:ddk:metadata:arrow-odcs:3"

ContractRole = Literal["original", "source_record", "derived", "application", "evidence"]
ContractOrigin = Literal["publisher", "third_party", "rule", "human", "model"]
ContractLayer = Literal["original", "source", "extracted", "linked", "answers"]
ModelReviewState = Literal["unreviewed", "spot_checked", "reviewed"]
ContractVisibility = Literal["public", "internal"]
ConceptKind = Literal["identifier", "attribute"]

_DIGEST_SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
_VALID_CONTRACT_ROLES: frozenset[str] = frozenset(
    {"original", "source_record", "derived", "application", "evidence"}
)
_VALID_CONTRACT_ORIGINS: frozenset[str] = frozenset(
    {"publisher", "third_party", "rule", "human", "model"}
)
_VALID_CONTRACT_LAYERS: frozenset[str] = frozenset(
    {"original", "source", "extracted", "linked", "answers"}
)
_VALID_MODEL_REVIEW_STATES: frozenset[str] = frozenset({"unreviewed", "spot_checked", "reviewed"})
_ROLES_REQUIRING_LINEAGE: frozenset[str] = frozenset({"derived", "application", "evidence"})

PRECINCT_CROSSWALK_SERIES_ID: str = "urn:eavs-clc:series:precinct-crosswalk"
PRECINCT_CROSSWALK_SERIES_TITLE: str = "U.S. Precinct-to-Block Crosswalk"

CLEAN_TOPICS: Mapping[str, str] = MappingProxyType(
    {
        "turnout-benchmarks": "Turnout & Benchmarks",
        "mail-voting-usps": "Mail Voting & USPS",
        "voter-rolls-eric": "Voter Rolls & ERIC",
        "polling-access-waits": "Polling Access & Wait Times",
        "voting-equipment-audits": "Voting Equipment & Audits",
        "election-finance-vendors": "Election Finance & Vendors",
        "election-laws-litigation": "Election Laws & Litigation",
        "precincts-redistricting": "Precincts & Redistricting",
        "geographic-reference": "Geographic Dimensions & Context",
        "data-transparency": "Data Transparency & Core EAVS",
    }
)


@dataclass(frozen=True)
class DatasetSeriesSpec:
    """DDK 0.1 DCAT 3 ``DatasetSeries`` membership (``project.schema.json#artifacts.series``)."""

    id: str
    edition: str | int | float | None = None
    title: str | None = None

    def __post_init__(self) -> None:
        if not self.id or not self.id.strip():
            raise ValueError("DatasetSeriesSpec.id must be a non-empty string.")
        if self.title is not None and not self.title.strip():
            raise ValueError("DatasetSeriesSpec.title, when provided, must be non-empty.")

    def to_ddk_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"id": self.id}
        if self.edition is not None:
            out["edition"] = self.edition
        if self.title is not None:
            out["title"] = self.title
        return out


@dataclass(frozen=True)
class ODPSDomainProductSpec:
    """Declarative ODPS v1.1.0 domain product metadata for multi-product DDK catalogs."""

    alias: str
    product_id: str
    name: str
    domain: str
    purpose: str
    limitations: str = (
        "Excludes Bucket 1 raw upstream files (pinned via SHA-256 receipts) and "
        "restricted voter-level PII panels."
    )


ODPS_DOMAIN_PRODUCTS: Mapping[str, ODPSDomainProductSpec] = MappingProxyType(
    {
        "eavs-analytical-marts": ODPSDomainProductSpec(
            alias="eavs-analytical-marts",
            product_id="urn:eavs-clc:product:analytical-marts",
            name="Analytical Marts (Flagship Answers)",
            domain="election-administration",
            purpose=(
                "Ready-to-query flagship analytical marts (mart_1-mart_9) joining EAVS with "
                "federal, postal, legal, financial, and redistricting evidence at state, county, "
                "sub-county VCU/town, and congressional-district grains."
            ),
        ),
        "eavs-core-administration": ODPSDomainProductSpec(
            alias="eavs-core-administration",
            product_id="urn:eavs-clc:product:core-administration",
            name="Core EAVS Survey & Data Transparency",
            domain="election-administration",
            purpose=(
                "Cleaned EAC EAVS 2004-2024 jurisdiction timeseries, Policy Survey with ERIC "
                "membership, bitemporal EAVS geo bridge, and reporting transparency scorecards."
            ),
        ),
        "eavs-geographic-reference": ODPSDomainProductSpec(
            alias="eavs-geographic-reference",
            product_id="urn:eavs-clc:product:geographic-reference",
            name="Geographic Dimensions, Demographics & Equipment",
            domain="civic-geography",
            purpose=(
                "Single-PK geographic dimension anchors (dim_state, dim_county_2020/2022, "
                "dim_cd_118/119/120, dim_vcu_jurisdiction), bitemporal county bridge, ACS CVAP, "
                "USDA ERS, OpenFEMA, VRA Sec 203, MEDSL returns, and Verified Voting equipment "
                "& DRE audits."
            ),
        ),
        "eavs-mail-usps": ODPSDomainProductSpec(
            alias="eavs-mail-usps",
            product_id="urn:eavs-clc:product:mail-usps",
            name="Mail Voting Lifecycle & USPS Delivery",
            domain="mail-voting",
            purpose=(
                "7-state mail ballot lifecycle funnels, late-arrival risk, BIRDiE/NC k>=11 race "
                "disparities, multi-state rejection archives, and USPS SPM/FAST/RTO service "
                "performance datasets."
            ),
        ),
        "eavs-polling-access": ODPSDomainProductSpec(
            alias="eavs-polling-access",
            product_id="urn:eavs-clc:product:polling-access",
            name="Polling Place Access & Wait Times",
            domain="polling-access",
            purpose=(
                "County polling consolidation shocks, kill-gate-enforced SPAE MRP wait estimates, "
                "Chen 2016 smartphone dwell calibrations, and FL/NC/RI/Socrata/Tenex site and "
                "check-in telemetry."
            ),
        ),
        "eavs-voter-rolls-eric": ODPSDomainProductSpec(
            alias="eavs-voter-rolls-eric",
            product_id="urn:eavs-clc:product:voter-rolls-eric",
            name="Voter Roll Maintenance, Churn & ERIC",
            domain="voter-rolls",
            purpose=(
                "Longitudinal k>=11 sentinel voter-roll churn transitions, empirical-Bayes/NMF "
                "churn anomaly scores, multi-state ERIC exit panel, Jansa DORI index, and "
                "McDonald ERIC EBU RCT summary."
            ),
        ),
        "eavs-laws-litigation": ODPSDomainProductSpec(
            alias="eavs-laws-litigation",
            product_id="urn:eavs-clc:product:laws-litigation",
            name="Election Laws, Purcell & Judicial Docket",
            domain="election-law",
            purpose=(
                "Harmonized election-day Law-in-Force master panel, statutory/judicial event "
                "history, COVI 1996-2024, Verified Voting audit/recount statutes, Purcell "
                "litigation corpus, CourtListener citation graph, and SCOTUS shadow docket."
            ),
        ),
        "eavs-finance-vendors": ODPSDomainProductSpec(
            alias="eavs-finance-vendors",
            product_id="urn:eavs-clc:product:finance-vendors",
            name="Election Finance, Budgets, Grants & Vendors",
            domain="election-finance",
            purpose=(
                "Unified COA county election budgets (incl. MI/WA/VA actuals), unified 15-portal "
                "election vendor checkbooks with per-voter pricing, Census ALFIN fiscal "
                "benchmarks, state comptrollers, academic panels, and IRS Form 990 election grants."
            ),
        ),
        "eavs-precincts-redistricting": ODPSDomainProductSpec(
            alias="eavs-precincts-redistricting",
            product_id="urn:eavs-clc:product:precincts-redistricting",
            name="Precinct Crosswalks, Block Weights & Redistricting",
            domain="precinct-redistricting",
            purpose=(
                "Unified 51-state 2024 and 8-state 2026 precinct-to-2020-Census-block crosswalks "
                "(DatasetSeries), NLCD dasymetric block weights, Census RDO 2027 CD120/SLD26 BEF, "
                "and Monotone EI ecological inference diagnostics."
            ),
        ),
    }
)
DEFAULT_ODPS_PRODUCT_ALIAS: str = "eavs-core-administration"


@dataclass(frozen=True)
class ModelMethodSpec:
    """DDK 0.1 ``common.schema.json#/$defs/modelMethod`` record for ``origin="model"`` tables."""

    id: str
    version: str
    configuration_sha256: str
    review: ModelReviewState
    reviewer: str | None = None

    def __post_init__(self) -> None:
        if not self.id or not self.id.strip():
            raise ValueError("ModelMethodSpec.id must be a non-empty string.")
        if not self.version or not self.version.strip():
            raise ValueError("ModelMethodSpec.version must be a non-empty string.")
        if not _DIGEST_SHA256_RE.fullmatch(self.configuration_sha256):
            raise ValueError(
                "ModelMethodSpec.configuration_sha256 must be exactly 64 lowercase hex characters: "
                f"{self.configuration_sha256!r}"
            )
        if self.review not in _VALID_MODEL_REVIEW_STATES:
            raise ValueError(f"Invalid ModelMethodSpec.review: {self.review!r}")
        if self.reviewer is not None and not self.reviewer.strip():
            raise ValueError("ModelMethodSpec.reviewer, when provided, must be non-empty.")

    def to_ddk_dict(self) -> dict[str, str]:
        """Serialize to exact DDK ``modelMethod`` shape (no extra keys)."""
        out: dict[str, str] = {
            "id": self.id,
            "version": self.version,
            "configurationSha256": self.configuration_sha256,
            "review": self.review,
        }
        if self.reviewer is not None:
            out["reviewer"] = self.reviewer
        return out


def _model_config_sha256(config: Mapping[str, Any]) -> str:
    """Return deterministic SHA-256 hex digest over canonical JSON model configuration."""
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _local_ref(dataset_id: str, *, optional: bool = False) -> dict[str, Any]:
    """Declare a derivation dependency on a local catalog dataset by ``dataset_id``."""
    ref: dict[str, Any] = {"kind": "local_dataset", "dataset_id": dataset_id}
    if optional:
        ref["optional"] = True
    return ref


def _ext_ref(
    source: str,
    upstream_origin: Literal["publisher", "third_party"],
) -> dict[str, str]:
    """Declare a derivation dependency on an external upstream source outside this catalog."""
    return {
        "kind": "external_upstream",
        "source": source,
        "upstream_origin": upstream_origin,
    }


@dataclass(frozen=True)
class ConceptDef:
    """Shared DDK/RefSpec semantic concept definition with canonical Arrow/ODCS physical type."""

    key: str
    urn: str
    kind: ConceptKind
    description: str
    logical_type: str
    physical_type: str
    logical_format: str | None = None
    pattern: str | None = None
    exact_match: tuple[str, ...] = ()
    close_match: tuple[str, ...] = ()
    multiplicity: str | None = None
    usage_note: str | None = None
    resolver: str | None = None
    examples: tuple[str, ...] = ()
    canonical_urls: tuple[str, ...] = ()

    @property
    def type_signature(self) -> tuple[str, str | None, str]:
        """Canonical `(logicalType, logicalTypeOptions.format, physicalType)` signature."""
        return (self.logical_type, self.logical_format, self.physical_type)


# Canonical RefSpec URNs (reused verbatim where columns match cross-catalog spines) plus
# civic-election concepts for EAVS & companion tables. Every concept pins one canonical
# physical Arrow type so joins on identically tagged fields are seamless across catalogs.
CONCEPT_REGISTRY: dict[str, ConceptDef] = {
    # --- Core EAVS / Civic Geography Identifiers ---
    "eavs-row-id": ConceptDef(
        key="eavs-row-id",
        urn="urn:ddk:eavs:concept:eavs-row-id",
        kind="identifier",
        description="Deterministic row key (Year, State_Abbr, FIPSCode) in EAVS timeseries.",
        logical_type="string",
        physical_type="Utf8",
    ),
    "canonical-geo-id": ConceptDef(
        key="canonical-geo-id",
        urn="urn:ddk:eavs:concept:canonical-geo-id",
        kind="identifier",
        description="Bitemporal EAVS jurisdiction key bridged across historical splits/renames.",
        logical_type="string",
        physical_type="Utf8",
    ),
    "eavs-fips-10": ConceptDef(
        key="eavs-fips-10",
        urn="urn:ddk:eavs:concept:eavs-fips-10",
        kind="identifier",
        description="10-digit zero-padded EAC EAVS reporting jurisdiction FIPSCode.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^([0-9]{2}|[0-9]{5}|[0-9]{10})$",
    ),
    "county-fips-2020": ConceptDef(
        key="county-fips-2020",
        urn="urn:ddk:geography:concept:county-fips-2020",
        kind="identifier",
        description=(
            "Five-digit zero-padded Census 2020 vintage county or county-equivalent FIPS GEOID "
            "(STATE + COUNTY), e.g. 01001, 09001, 48201."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{5}$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:county-fips-2020 (superseding "
            "urn:ddk:eavs:concept:county-fips-2020; distinct from unvintage county-geoid). "
            "Census 2020 / pre-2022 county vintage retaining Connecticut's 8 legacy counties "
            "(09001-09015) and historical county codes where preserved (e.g. VA Bedford City "
            "51515, SD Shannon County 46113, AK Valdez-Cordova 02261, AK Wade Hampton 02270). "
            "Never assert owl:sameAs or join directly by string equality with 2022+ Connecticut "
            "Planning Regions (09110-09190); bridge across vintages via ct-town-fips or an "
            "explicit bitemporal crosswalk. Never truncate raw EAVS 10-digit PLACE municipal "
            "boards via [:5] (e.g. 17140, 17185, 29380) or Wisconsin 5-digit MCD codes (55xxx) "
            "directly into county-fips-2020 without jurisdiction disambiguation. CountyFips2020Key "
            "rejects CT Planning Regions (09110-09190), statewide SS000/unknown SS999 sentinels, "
            "and synthetic EAC Maine prefix 23099."
        ),
        examples=("01001", "09001", "48201", "51515"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www.census.gov/library/reference/code-lists/ansi.html",
        ),
    ),
    "county-fips-2022": ConceptDef(
        key="county-fips-2022",
        urn="urn:ddk:geography:concept:county-fips-2022",
        kind="identifier",
        description=(
            "Five-digit zero-padded Census 2022+ vintage county, county-equivalent, or "
            "Connecticut Planning Region FIPS GEOID (STATE + COUNTY), e.g. 01001, 09110, 48201."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{5}$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:county-fips-2022 (superseding "
            "urn:ddk:eavs:concept:county-fips-2022; distinct from unvintage county-geoid). "
            "Census 2022+ county/equivalent vintage adopting Connecticut's 9 Planning Regions "
            "(09110-09190) in place of the 8 retired CT legacy counties (09001-09015), alongside "
            "post-split/post-rename codes (AK Chugach 02063 / Copper River 02066, AK Kusilvak "
            "02158, SD Oglala Lakota 46102, VA Bedford County 51019). Never assert owl:sameAs or "
            "join directly with county-fips-2020 for Connecticut; bridge via ct-town-fips or an "
            "explicit bitemporal crosswalk. Never truncate raw EAVS 10-digit PLACE municipal "
            "boards via [:5] (e.g. 17140, 17185, 29380) or Wisconsin 5-digit MCD codes (55xxx) "
            "directly into county-fips-2022 without jurisdiction disambiguation. CountyFips2022Key "
            "rejects CT legacy counties (09001-09015), retired pre-2020 county codes (02201, "
            "02232, 02261, 02270, 02280, 12025, 30113, 46113, 51515, 51560), statewide "
            "SS000/unknown SS999 sentinels, and synthetic EAC Maine prefix 23099."
        ),
        examples=("01001", "09110", "46102", "48201", "51019"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www.census.gov/library/reference/code-lists/ansi.html",
        ),
    ),
    "ct-town-fips": ConceptDef(
        key="ct-town-fips",
        urn="urn:ddk:geography:concept:ct-town-fips",
        kind="identifier",
        description=(
            "Ten-digit Census TIGER Connecticut Minor Civil Division (COUSUB) FIPS GEOID "
            "(09 + 3-digit legacy county or Planning Region + 5-digit town code), "
            "e.g. 0900104720, 0919004720."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^09[0-9]{8}$",
        multiplicity="multiple",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:ct-town-fips (superseding "
            "urn:ddk:eavs:concept:ct-town-fips). Connecticut's 169 towns carry two distinct "
            "10-digit Census COUSUB GEOIDs across active datasets: pre-2022 legacy county-prefixed "
            "codes (09001-09015 + 5-digit town code, retained by EAC EAVS and Census rel2020) and "
            "2022+ Planning Region-prefixed codes (09110-09190 + the same 5-digit FIPS 55 town "
            "code, published in 2022+ Census TIGER/ACS). Never equate raw 10-digit strings across "
            "vintages without bridging on the 5-digit town suffix and an explicit CT town "
            "crosswalk. CtTownFipsKey requires a valid CT legacy county or Planning Region prefix "
            "and refuses undefined water-remainder or placeholder suffixes (00000, 99999)."
        ),
        examples=("0900104720", "0919004720", "0900337070", "0911037070"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www.census.gov/programs-surveys/geography/technical-documentation/complete-technical-documentation/tiger-geo-line.html",
        ),
    ),
    "cd-118": ConceptDef(
        key="cd-118",
        urn="urn:ddk:geography:concept:cd-118",
        kind="identifier",
        description=(
            "Four-character Census TIGER/Line 118th U.S. Congressional District GEOID "
            "(STATE + CD, e.g. 0101, 0200, 0902, 1198, 17ZZ)."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{2}(?:[0-9]{2}|ZZ)$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:cd-118 (superseding "
            "urn:ddk:eavs:concept:cd-118). Vintage-scoped strictly to the 118th Congress "
            "(2023-2025): cannot share an unvintage URN with cd-119 or cd-120 due to mid-decade "
            "court-ordered and enacted redistricting (e.g. AL, GA, LA, NC, NY between 118 and "
            "119). Census canonical 4-char GEOID uses '00' for single-district at-large states "
            "(AK/DE/ND/SD/VT/WY), '98' for non-voting DC/territory delegates (1198, 6098, 6698, "
            "6998, 7298, 7898), and 'ZZ' for zero-population unassigned water-only areas (exclude "
            "SSZZ before district rollups). Distinct from HUD crosswalk aliases (hud_cd_geoid, "
            "e.g. 1100/7200), EAC un-prefixed 2-char cd_code ('01'), and integer-stripped '902'."
        ),
        examples=("0101", "0200", "0902", "1198", "17ZZ"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www.census.gov/programs-surveys/geography/technical-documentation/complete-technical-documentation/tiger-geo-line.html",
        ),
    ),
    "cd-119": ConceptDef(
        key="cd-119",
        urn="urn:ddk:geography:concept:cd-119",
        kind="identifier",
        description=(
            "Four-character Census TIGER/Line 119th U.S. Congressional District GEOID "
            "(STATE + CD, e.g. 0102, 0200, 0902, 1198, 17ZZ)."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{2}(?:[0-9]{2}|ZZ)$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:cd-119 (superseding "
            "urn:ddk:eavs:concept:cd-119). Vintage-scoped strictly to the 119th Congress "
            "(2025-2027): cannot share an unvintage URN with cd-118 or cd-120 due to mid-decade "
            "court-ordered and enacted redistricting (AL, GA, LA, NC, NY for 118->119, plus "
            "2025-2026 redistricting in TX, CA, OH, UT, NC ahead of 120). Census canonical 4-char "
            "GEOID uses '00' for single-district at-large states (AK/DE/ND/SD/VT/WY), '98' for "
            "non-voting DC/territory delegates (1198, 6098, 6698, 6998, 7298, 7898), and 'ZZ' for "
            "zero-population unassigned water-only areas (exclude SSZZ before district rollups). "
            "Distinct from HUD crosswalk aliases (hud_cd_geoid, e.g. 1100/7200), EAC un-prefixed "
            "2-char cd_code ('01'), and integer-stripped '902'."
        ),
        examples=("0102", "0200", "0902", "1198", "7298", "17ZZ"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www.census.gov/programs-surveys/geography/technical-documentation/complete-technical-documentation/tiger-geo-line.html",
        ),
    ),
    "cd-120": ConceptDef(
        key="cd-120",
        urn="urn:ddk:geography:concept:cd-120",
        kind="identifier",
        description=(
            "Four-character Census RDO 2027 / TIGER 120th U.S. Congressional District GEOID "
            "(STATE + CD, e.g. 0102, 0200, 0902, 1198, 17ZZ)."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{2}(?:[0-9]{2}|ZZ)$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:cd-120 (superseding "
            "urn:ddk:eavs:concept:cd-120). Vintage-scoped strictly to the 120th Congress "
            "(2027-2029, Census Redistricting Data Office 2027 cd120 BEFs): cannot share an "
            "unvintage URN with cd-118 or cd-119 due to mid-decade court-ordered and enacted "
            "redistricting (AL, GA, LA, NC, NY between 118 and 119, and 2025-2026 redistricting "
            "in TX, CA, OH, UT, NC ahead of 120). Census canonical 4-char GEOID uses '00' for "
            "single-district at-large states (AK/DE/ND/SD/VT/WY), '98' for non-voting DC/territory "
            "delegates (1198, 6098, 6698, 6998, 7298, 7898), and 'ZZ' for zero-population "
            "unassigned water-only areas (exclude SSZZ before district rollups). Distinct from HUD "
            "crosswalk aliases (hud_cd_geoid, e.g. 1100/7200), EAC un-prefixed 2-char cd_code "
            "('01'), and integer-stripped '902'."
        ),
        examples=("0102", "0200", "0902", "1198", "7298", "17ZZ"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2027/120-congressional-district-befs/",
            "https://www.census.gov/programs-surveys/geography/technical-documentation/complete-technical-documentation/tiger-geo-line.html",
        ),
    ),
    "sldu": ConceptDef(
        key="sldu",
        urn="urn:ddk:geography:concept:sldu",
        kind="identifier",
        description=(
            "Five-character Census 2026 upper or unicameral state legislative district GEOID "
            "(STATEFP + SLDUST)."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=(
            r"^(?:[0-9]{5}|0200[A-T]|25D(?:0[1-9]|[1-3][0-9]|40)"
            r"|50(?:ADD|BEN|CAL|CH[CNS]|ESX|FRA|GRI|LAM|OR[AL]|RUT|WAS|WDH|WSR))$"
        ),
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:sldu. Use the 2026 assignments in the "
            "Census Redistricting Data Office 2027 Block Equivalency Files. Keep chamber and "
            "vintage with the code. ZZZ indicates an unassigned block and has no district key. "
            "DC and Nebraska use this field alone. Preserve the letter codes in Alaska, "
            "Massachusetts and Vermont. SlduKey checks each state range."
        ),
        examples=("01001", "0200A", "11001", "25D01", "31001", "50ADD"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2027/2026-state-legislative-bef/sldu26.zip",
        ),
    ),
    "sldl": ConceptDef(
        key="sldl",
        urn="urn:ddk:geography:concept:sldl",
        kind="identifier",
        description=(
            "Five-character Census 2026 lower state legislative district GEOID (STATEFP + SLDLST)."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=(
            r"^(?:[0-9]{5}|(?:24|27|38|46)[0-9]{2}[AB]|24[0-9]{2}C"
            r"|50(?:[AB]-[1-5R]|C-[1-9F]|C(?:1[0-9]|2[0-5])|CA[123EW]|E-[CO]|F-[1-8]"
            r"|GIC|L-[123W]|O-[1-4L]|OR[123C]|OWA|R-[1-9BW]|R1[01]|W-[1-9]|WA[1-6CO]"
            r"|WWB|Y-[1-6AW]|YO[12]))$"
        ),
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:sldl. Use the 2026 assignments in the "
            "Census Redistricting Data Office 2027 Block Equivalency Files. Keep chamber and "
            "vintage with the code. ZZZ indicates an unassigned block and has no district key. "
            "DC and Nebraska have no lower chamber. Preserve split districts and Vermont "
            "hyphens. SldlKey checks each state range and disallows the unsplit number for a "
            "split district."
        ),
        examples=("01001", "2401A", "2701B", "50A-1", "50YO2", "72001"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2027/2026-state-legislative-bef/sldl26.zip",
        ),
    ),
    "ocd-division-id": ConceptDef(
        key="ocd-division-id",
        urn="urn:ddk:geography:concept:ocd-division-id",
        kind="identifier",
        description=(
            "Open Civic Data (OCD) Division Identifier encoding hierarchical political "
            "geography, e.g. ocd-division/country:us/state:al/cd:2."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^ocd-division/country:[a-z]{2}(?:/[a-z][a-z_-]*:[a-z0-9._~-]+)*$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:ocd-division-id (superseding "
            "urn:ddk:civic:concept:ocd-division-id). Identifies an Open Civic Data political "
            "division, distinct from ocd-jurisdiction/... governing-body identifiers (never "
            "accept or conflate ocd-jurisdiction IDs as divisions). OCD congressional and "
            "legislative division IDs (e.g. .../state:al/cd:2) are NOT "
            "redistricting-vintage-scoped: pre- and post-redistricting maps reuse the same OCD-ID "
            "string, so qualify joins to cd-118/cd-119/cd-120 by Congress or effective era. "
            "OCDEP 2 permits lowercase UTF-8 letters, whereas RefSpec restricts to ASCII-only "
            "lowercase letters (<type> matches [a-z][a-z_-]*; <type_id> matches "
            "[a-z0-9._~-]+) for identical DuckDB RE2 and Python validation across U.S. division "
            "IDs; refuse uppercase, whitespace, and trailing slashes."
        ),
        examples=(
            "ocd-division/country:us",
            "ocd-division/country:us/state:vt",
            "ocd-division/country:us/district:dc",
            "ocd-division/country:us/state:al/cd:2",
            "ocd-division/country:us/state:ak/cd:at-large",
            "ocd-division/country:us/state:ca/county:los_angeles",
        ),
        canonical_urls=(
            "https://open-civic-data.readthedocs.io/en/latest/data/division.html",
            "https://open-civic-data.readthedocs.io/en/latest/proposals/0002.html",
            "https://github.com/opencivicdata/ocd-division-ids",
        ),
    ),
    "zcta3": ConceptDef(
        key="zcta3",
        urn="urn:ddk:eavs:concept:zcta3",
        kind="identifier",
        description="3-digit USPS ZIP prefix / ZCTA3 geographic unit.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{3}$",
        usage_note=(
            "Live columns store operational 3-digit USPS Sectional Center Facility (SCF) ZIP "
            "prefixes (e.g. USPS SPM and HUD ZIP3 rollups); the Census Bureau retired formal "
            "ZCTA3 tabulation areas after the 2000 Census."
        ),
    ),
    "zip5": ConceptDef(
        key="zip5",
        urn="urn:ddk:eavs:concept:zip5",
        kind="identifier",
        description="5-digit operational USPS ZIP Code (distinct from Census ZCTA5).",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{5}$",
        usage_note=(
            "Operational USPS mail-routing ZIP5 code; strictly separate from Census Bureau "
            "ZCTA5 polygons (urn:ddk:geography:concept:zcta5) because PO-Box, point/unique, "
            "and military APO/FPO ZIPs do not map 1:1 to ZCTA5 areas."
        ),
    ),
    "census-block-2020": ConceptDef(
        key="census-block-2020",
        urn="urn:ddk:eavs:concept:census-block-2020",
        kind="identifier",
        description="15-digit 2020 Census block GEOID.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{15}$",
    ),
    "state-fips": ConceptDef(
        key="state-fips",
        urn="urn:ddk:geography:concept:state-fips",
        kind="identifier",
        description=(
            "Two-digit zero-padded Census/ANSI INCITS 38 state, District of Columbia, or "
            "territory FIPS code, e.g. 01, 09, 48, 72."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{2}$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:state-fips (superseding "
            "urn:ddk:eavs:concept:state-fips). Must remain a zero-padded 2-character ASCII "
            "string ('01'..'78'); never coerce to integer or strip leading zeros ('1' or '9'). "
            "StateFipsKey enforces the 60 active Census/ANSI state, DC, territory, and "
            "outlying-area codes, rejecting reserved gap codes (03, 07, 14, 43, 52) and "
            "sentinels (00, 99)."
        ),
        examples=("01", "09", "48", "72"),
        canonical_urls=(
            "https://www.census.gov/programs-surveys/geography/guidance/geo-identifiers.html",
            "https://www.census.gov/library/reference/code-lists/ansi.html",
        ),
    ),
    "election-year": ConceptDef(
        key="election-year",
        urn="urn:ddk:eavs:concept:election-year",
        kind="identifier",
        description="Four-digit federal or state election cycle year.",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "calendar-year": ConceptDef(
        key="calendar-year",
        urn="urn:ddk:eavs:concept:calendar-year",
        kind="identifier",
        description="Four-digit non-election calendar observation or reporting year.",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "acs-vintage-year": ConceptDef(
        key="acs-vintage-year",
        urn="urn:ddk:eavs:concept:acs-vintage-year",
        kind="identifier",
        description="Census American Community Survey (ACS) vintage end-year.",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "crosswalk-vintage-year": ConceptDef(
        key="crosswalk-vintage-year",
        urn="urn:ddk:eavs:concept:crosswalk-vintage-year",
        kind="identifier",
        description="Geographic crosswalk release vintage year (e.g., HUD USPS quarterly file).",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "congress-number": ConceptDef(
        key="congress-number",
        urn="urn:ddk:eavs:concept:congress-number",
        kind="identifier",
        description="Ordinal U.S. Congress session number (e.g., 118, 119).",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "state-abbr": ConceptDef(
        key="state-abbr",
        urn="urn:ddk:geography:concept:state-abbr",
        kind="identifier",
        description=(
            "Two-letter uppercase USPS/ANSI postal abbreviation for a U.S. state, District of "
            "Columbia, territory, or freely associated area, e.g. AL, CT, DC, PR."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[A-Z]{2}$",
        multiplicity="once_per_entity",
        usage_note=(
            "Canonical concept urn:ddk:geography:concept:state-abbr (superseding "
            "urn:ddk:eavs:concept:state-abbr). The ODCS SQL/JSON-Schema pattern admits "
            "^[A-Z]{2}$, while StateAbbrKey restricts to the 63 recognized codes: 60 "
            "Census/ANSI INCITS 38 jurisdictions (50 states + DC + AS, GU, MP, PR, VI + Freely "
            "Associated States FM, MH, PW + ANSI/ISO Minor Outlying Islands UM, which is not a "
            "USPS Pub 28 mail code) plus 3 USPS armed-forces postal codes (AA, AE, AP), refusing "
            "the 'US' national aggregate sentinel. EAVS 56 units cover only the 50 states + DC + "
            "AS, GU, MP, PR, VI."
        ),
        examples=("AL", "CA", "CT", "DC", "PR"),
        canonical_urls=(
            "https://pe.usps.com/text/pub28/28apb.htm",
            "https://www.census.gov/library/reference/code-lists/ansi.html",
        ),
    ),
    # --- Shared RefSpec Cross-Catalog Spine Identifiers (synced verbatim with RefSpec) ---
    "bioguide-id": ConceptDef(
        key="bioguide-id",
        urn="urn:ddk:legislative:concept:bioguide-id",
        kind="identifier",
        description=(
            "Biographical Directory of the United States Congress member identifier, e.g. P000197."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[A-Z][0-9]{6}$",
        exact_match=("https://www.wikidata.org/entity/P1157",),
        multiplicity="once_per_entity",
        usage_note=(
            "Retired IDs are re-issued to new members (e.g. W000790 Enid Greene Waldholtz, "
            "then Raphael Warnock); identify together with an era."
        ),
        resolver="https://bioguide.congress.gov/search/bio/$1",
        examples=("P000197", "S000148", "C001098"),
        canonical_urls=(
            "https://www.wikidata.org/entity/P1157",
            "https://bioguide.congress.gov/",
        ),
    ),
    "bill-id": ConceptDef(
        key="bill-id",
        urn="urn:ddk:legislative:concept:bill-id",
        kind="identifier",
        description=(
            "Bill or resolution identifier in CongressKey form: congress-type-number, "
            "e.g. 119-hr-1."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]+-(hr|s|hjres|sjres|hconres|sconres|hres|sres)-[0-9]+$",
        close_match=("https://schema.org/legislationIdentifier",),
        multiplicity="once_per_entity",
        examples=("119-hr-1", "117-hr-5376", "118-s-222"),
        canonical_urls=("https://github.com/unitedstates/congress/wiki/bills",),
    ),
    "icpsr-id": ConceptDef(
        key="icpsr-id",
        urn="urn:ddk:legislative:concept:icpsr-id",
        kind="identifier",
        description="ICPSR/Voteview congressional member code (up to 5 digits, no leading zeros).",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[1-9][0-9]{0,4}$",
        multiplicity="multiple",
        usage_note=(
            "A member gets a new ICPSR code on a party switch or re-entry; 99999 is Voteview's "
            "placeholder, not a member."
        ),
        examples=("29147", "15448", "14921"),
        canonical_urls=("https://voteview.com/",),
    ),
    "roll-call-id": ConceptDef(
        key="roll-call-id",
        urn="urn:ddk:legislative:concept:roll-call-id",
        kind="identifier",
        description=(
            "Roll call vote identifier scoped by session: congress-chamber-session-roll, "
            "e.g. 119-house-1-12."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]+-(house|senate)-[1-2]-[0-9]+$",
        multiplicity="once_per_entity",
        examples=("119-house-1-12", "119-house-2-99", "118-senate-1-450"),
        canonical_urls=(
            "https://clerk.house.gov/",
            "https://www.senate.gov/legislative/votes_new.htm",
        ),
    ),
    "fec-candidate-id": ConceptDef(
        key="fec-candidate-id",
        urn="urn:ddk:fec:concept:candidate-id",
        kind="identifier",
        description="FEC nine-character candidate identifier, e.g. P80001571, H8NY14149.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[HSP][0-9][A-Z0-9]{2}[0-9]{5}$",
        multiplicity="multiple",
        usage_note=(
            "A person holds one ID per office sought; group a person's candidate IDs through "
            "a crosswalk, never by name."
        ),
        resolver="https://www.fec.gov/data/candidate/$1/",
        examples=("P80001571", "H8NY14149", "H8CA05035"),
        canonical_urls=("https://www.fec.gov/data/browse-data/?tab=candidates",),
    ),
    "fec-committee-id": ConceptDef(
        key="fec-committee-id",
        urn="urn:ddk:fec:concept:committee-id",
        kind="identifier",
        description="FEC nine-character committee identifier, e.g. C00003418.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^C[0-9]{8}$",
        multiplicity="once_per_entity",
        resolver="https://www.fec.gov/data/committee/$1/",
        examples=("C00003418", "C00213512"),
        canonical_urls=("https://www.fec.gov/data/browse-data/?tab=committees",),
    ),
    "federal-register-document-number": ConceptDef(
        key="federal-register-document-number",
        urn="urn:ddk:regulatory:concept:federal-register-document-number",
        kind="identifier",
        description=(
            "Document number assigned by the Office of the Federal Register, e.g. 2026-16134."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[A-Z0-9]*-?\d{4}-\d{4,6}$",
        multiplicity="multiple",
        usage_note=(
            "Numbers before 1996 can collide across documents; a publication date disambiguates."
        ),
        resolver="https://www.federalregister.gov/d/$1",
        examples=("2026-16134", "C1-2026-13078"),
        canonical_urls=("https://www.federalregister.gov/developers/documentation/api/v1",),
    ),
    "cfr-reference": ConceptDef(
        key="cfr-reference",
        urn="urn:ddk:regulatory:concept:cfr-reference",
        kind="identifier",
        description=(
            "Code of Federal Regulations title and part/section reference, e.g. 40 CFR Part 60."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{1,2}\s*CFR\s+\S.*$",
        multiplicity="once_per_entity",
        examples=("40 CFR Part 60", "21 CFR 314.50", "45 CFR 162.406"),
        canonical_urls=("https://www.ecfr.gov/",),
    ),
    "courtlistener-court-id": ConceptDef(
        key="courtlistener-court-id",
        urn="urn:ddk:judicial:concept:courtlistener-court-id",
        kind="identifier",
        description="CourtListener court identifier, e.g. scotus, ca9, dcd.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[a-z0-9][a-z0-9-]{0,31}$",
        multiplicity="once_per_entity",
        examples=("scotus", "ca9", "dcd", "cadc"),
        canonical_urls=("https://www.courtlistener.com/",),
    ),
    "courtlistener-cluster-id": ConceptDef(
        key="courtlistener-cluster-id",
        urn="urn:ddk:judicial:concept:courtlistener-cluster-id",
        kind="identifier",
        description="CourtListener opinion cluster identifier, e.g. 104523.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{1,12}$",
        multiplicity="once_per_entity",
        examples=("104523", "9812450"),
        canonical_urls=("https://www.courtlistener.com/",),
    ),
    "ein": ConceptDef(
        key="ein",
        urn="urn:ddk:entity:concept:ein",
        kind="identifier",
        description=(
            "IRS 9-digit Employer Identification Number bridging IRS Form 990, SEC EDGAR, "
            "SAM, and FEC/LDA organizations."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[0-9]{9}$",
        multiplicity="multiple",
        usage_note=(
            "Shared across related filers (e.g. a sponsor and its PAC); "
            "a crosswalk attribute, never a merge key."
        ),
        examples=("410417775", "360727175"),
        canonical_urls=(
            "https://www.irs.gov/charities-non-profits/tax-exempt-organization-search",
        ),
    ),
    "opensecrets-id": ConceptDef(
        key="opensecrets-id",
        urn="urn:ddk:campaign-finance:concept:opensecrets-id",
        kind="identifier",
        description=(
            "OpenSecrets (Center for Responsive Politics) candidate identifier: N + 8 digits."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^N[0-9]{8}$",
        exact_match=("https://www.wikidata.org/entity/P2686",),
        multiplicity="once_per_entity",
        examples=("N00000528", "N00007360", "N00027500"),
        canonical_urls=(
            "https://www.wikidata.org/entity/P2686",
            "https://www.opensecrets.org/",
        ),
    ),
    "votesmart-id": ConceptDef(
        key="votesmart-id",
        urn="urn:ddk:campaign-finance:concept:votesmart-id",
        kind="identifier",
        description="Vote Smart candidate identifier.",
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[1-9][0-9]*$",
        multiplicity="once_per_entity",
        examples=("27110", "26732", "65092"),
        canonical_urls=("https://justfacts.votesmart.org/",),
    ),
    "ballotpedia-title": ConceptDef(
        key="ballotpedia-title",
        urn="urn:ddk:campaign-finance:concept:ballotpedia-title",
        kind="identifier",
        description=(
            "Ballotpedia page title in its spaced form, e.g. Bernie Sanders; "
            "the underscore form is an alias."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^[^\s_](?:[^_\t\n\r]*[^\s_])?$",
        exact_match=("https://www.wikidata.org/entity/P2390",),
        multiplicity="multiple",
        usage_note=(
            "Page titles rename; an attribute that locates a page, not a merge key. "
            "Underscored URL forms (e.g. Barack_Obama) normalize to spaces before validation."
        ),
        examples=("Bernie Sanders", "Mitch McConnell", "Amy Klobuchar"),
        canonical_urls=(
            "https://www.wikidata.org/entity/P2390",
            "https://ballotpedia.org/",
        ),
    ),
    # --- Core Harmonized Civic-Election Attributes ---
    "nvra-removal-nonvoting-a12e": ConceptDef(
        key="nvra-removal-nonvoting-a12e",
        urn="urn:ddk:eavs:concept:nvra-removal-nonvoting-a12e",
        kind="attribute",
        description=(
            "NVRA Section 8(d) removals for failure to vote + non-response (EAVS A12e, NOT A12d)."
        ),
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "mail-rejection-count": ConceptDef(
        key="mail-rejection-count",
        urn="urn:ddk:eavs:concept:mail-rejection-count",
        kind="attribute",
        description="Count of rejected mail/absentee ballots.",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "cvap-adult-citizen": ConceptDef(
        key="cvap-adult-citizen",
        urn="urn:ddk:eavs:concept:cvap-adult-citizen",
        kind="attribute",
        description="Total Citizen Voting Age Population (all adult U.S. citizens age 18+).",
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "cvap-aian-subgroup": ConceptDef(
        key="cvap-aian-subgroup",
        urn="urn:ddk:eavs:concept:cvap-aian-subgroup",
        kind="attribute",
        description=(
            "American Indian / Alaska Native (AIAN) subgroup Citizen Voting Age Population count."
        ),
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "uf-vep": ConceptDef(
        key="uf-vep",
        urn="urn:ddk:eavs:concept:uf-vep",
        kind="attribute",
        description=(
            "UF Election Lab Voting-Eligible Population (adjusts VAP for non-citizens, "
            "ineligible felons, and overseas citizens)."
        ),
        logical_type="integer",
        logical_format="i64",
        physical_type="Int64",
    ),
    "race-schema-vintage": ConceptDef(
        key="race-schema-vintage",
        urn="urn:ddk:eavs:concept:race-schema-vintage",
        kind="attribute",
        description=(
            "OMB Statistical Policy Directive No. 15 race/ethnicity schema vintage "
            "(spd15_1997 vs spd15_2024 for >=2027 combined Hispanic/MENA break)."
        ),
        logical_type="string",
        physical_type="Utf8",
        pattern=r"^spd15_(1997|2024)$",
    ),
    "paperless-dre-flag": ConceptDef(
        key="paperless-dre-flag",
        urn="urn:ddk:eavs:concept:paperless-dre-flag",
        kind="attribute",
        description=(
            "Indicator for jurisdictions deploying paperless DRE voting equipment without VVPAT."
        ),
        logical_type="boolean",
        physical_type="Boolean",
    ),
    "residual-vote-rate": ConceptDef(
        key="residual-vote-rate",
        urn="urn:ddk:eavs:concept:residual-vote-rate",
        kind="attribute",
        description="Share of ballots cast with undervotes or overvotes in the benchmark contest.",
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "all-contest-cvr-residual-vote-rate": ConceptDef(
        key="all-contest-cvr-residual-vote-rate",
        urn="urn:ddk:eavs:concept:all-contest-cvr-residual-vote-rate",
        kind="attribute",
        description=(
            "Share of ballot-contest evaluations across ALL contests (including down-ballot races) "
            "recorded as undervotes, overvotes, or non-valid - NOT comparable to single "
            "benchmark-contest residual vote rates. Filter by cvr_contest_scope "
            "(top_federal_only vs. all_contests vs. mixed) before comparing across districts."
        ),
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "polling-place-site": ConceptDef(
        key="polling-place-site",
        urn="urn:ddk:eavs:concept:polling-place-site",
        kind="attribute",
        description="Public in-person voting, early voting, vote center, or ballot drop-box site.",
        logical_type="string",
        physical_type="Utf8",
    ),
    "weight-basis": ConceptDef(
        key="weight-basis",
        urn="urn:ddk:eavs:concept:weight-basis",
        kind="attribute",
        description=(
            "Geographic allocation weight basis for county-to-district rollups "
            "(precinct_block_vap_nlcd_2020, block_vap_2020, pop_2020_geocorr, "
            "arealand_2020_fallback, statewide_at_large, direct_cd_city_scoped)."
        ),
        logical_type="string",
        physical_type="Utf8",
    ),
    # --- Civic Election Expansion Concepts (Dreams #2-#6) ---
    "election-spend-operating-usd": ConceptDef(
        key="election-spend-operating-usd",
        urn="urn:ddk:eavs:concept:election-spend-operating-usd",
        kind="attribute",
        description="Jurisdiction election administration operating expenditure in USD.",
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "election-spend-capital-usd": ConceptDef(
        key="election-spend-capital-usd",
        urn="urn:ddk:eavs:concept:election-spend-capital-usd",
        kind="attribute",
        description=(
            "Jurisdiction election administration capital expenditure in USD (signed; may be "
            "negative for prior-year GAAP capital credit adjustments)."
        ),
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "vendor-contract-usd": ConceptDef(
        key="vendor-contract-usd",
        urn="urn:ddk:eavs:concept:vendor-contract-usd",
        kind="attribute",
        description=(
            "Election vendor contract ceiling award or annual cash disbursement in USD "
            "(separate ceiling awards from annual cash disbursements via usd_basis and "
            "fiscal_year)."
        ),
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "vendor-cash-disbursement-usd": ConceptDef(
        key="vendor-cash-disbursement-usd",
        urn="urn:ddk:eavs:concept:vendor-cash-disbursement-usd",
        kind="attribute",
        description=(
            "County annual election-vendor cash disbursements in USD "
            "(excludes contract ceiling awards and unallocated statewide payments)."
        ),
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "precinct-id-canonical": ConceptDef(
        key="precinct-id-canonical",
        urn="urn:ddk:eavs:concept:precinct-id-canonical",
        kind="identifier",
        description=(
            "Bitemporal canonical state-county-precinct identifier scoped per election vintage "
            "across return and GIS spines."
        ),
        logical_type="string",
        physical_type="Utf8",
    ),
    "polling-wait-minutes": ConceptDef(
        key="polling-wait-minutes",
        urn="urn:ddk:eavs:concept:polling-wait-minutes",
        kind="attribute",
        description=(
            "Observed live telemetry or calibrated polling-place wait duration in minutes "
            "(distinct from raw SPAE 5-bin midpoint imputation)."
        ),
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "voter-churn-rate": ConceptDef(
        key="voter-churn-rate",
        urn="urn:ddk:eavs:concept:voter-churn-rate",
        kind="attribute",
        description="Longitudinal voter-roll transition or removal churn rate share.",
        logical_type="number",
        logical_format="f64",
        physical_type="Float64",
    ),
    "race-taxonomy-vintage": ConceptDef(
        key="race-taxonomy-vintage",
        urn="urn:ddk:eavs:concept:race-taxonomy-vintage",
        kind="attribute",
        description=(
            "Controlled race and ethnicity taxonomy vintage "
            "(omb_1997, omb_2024_spd15, state_voter_file_legacy, bisg_2020_5cat)."
        ),
        logical_type="string",
        physical_type="Utf8",
    ),
}

# Concepts inferred from column names. An identifier in _IDENTIFIER_LISTS also links to its list, so
# add a name here only if every column with that name holds that identifier.
_DEFAULT_COLUMN_CONCEPTS: dict[str, str] = {
    "eavs_row_id": "eavs-row-id",
    "canonical_geo_id": "canonical-geo-id",
    "state_abbr": "state-abbr",
    "state_po": "state-abbr",
    "state_fips": "state-fips",
    "year": "election-year",
    "election_year": "election-year",
    "cvap_vintage": "acs-vintage-year",
    "congress": "congress-number",
    "fipscode": "eavs-fips-10",
    "fips_10_digit": "eavs-fips-10",
    "county_fips_2020": "county-fips-2020",
    "county_fips_2022": "county-fips-2022",
    "primary_county_fips_2022": "county-fips-2022",
    "ct_town_fips": "ct-town-fips",
    "cd118": "cd-118",
    "cd119": "cd-119",
    "cd120": "cd-120",
    "cd_geoid_118": "cd-118",
    "cd_geoid_119": "cd-119",
    "cd_geoid_119_census": "cd-119",
    "cd_geoid_120": "cd-120",
    "cd120_geoid": "cd-120",
    "sldl26_geoid": "sldl",
    "sldu26_geoid": "sldu",
    "ocd_division_id": "ocd-division-id",
    "ocd_id": "ocd-division-id",
    "block_geoid_2020": "census-block-2020",
    "zcta3": "zcta3",
    "zip3": "zcta3",
    "zip5": "zip5",
    "zip_code": "zip5",
    "bioguide_id": "bioguide-id",
    "congress_bill_id": "bill-id",
    "icpsr": "icpsr-id",
    "icpsr_id": "icpsr-id",
    "congress_roll_call_id": "roll-call-id",
    "fec_id": "fec-candidate-id",
    "fec_candidate_id": "fec-candidate-id",
    "fec_committee_id": "fec-committee-id",
    "document_number": "federal-register-document-number",
    "court_id": "courtlistener-court-id",
    "courtlistener_court_id": "courtlistener-court-id",
    "cluster_id": "courtlistener-cluster-id",
    "cited_cluster_id": "courtlistener-cluster-id",
    "citing_cluster_id": "courtlistener-cluster-id",
    "funder_ein": "ein",
    "recipient_ein": "ein",
    "opensecrets_id": "opensecrets-id",
    "votesmart_id": "votesmart-id",
    "ballotpedia": "ballotpedia-title",
    "remov_novote": "nvra-removal-nonvoting-a12e",
    "mail_rej_tot": "mail-rejection-count",
    "residual_vote_rate": "residual-vote-rate",
    "cvap_est": "cvap-adult-citizen",
    "cvap_5yr_est": "cvap-adult-citizen",
    "cvap_total": "cvap-adult-citizen",
    "race_schema_vintage": "race-schema-vintage",
    "verifier_has_paperless_dre": "paperless-dre-flag",
    "weight_basis": "weight-basis",
    "election_spend_operating_usd": "election-spend-operating-usd",
    "election_spend_capital_usd": "election-spend-capital-usd",
    "vendor_contract_usd": "vendor-contract-usd",
    "precinct_id_canonical": "precinct-id-canonical",
    "polling_wait_minutes": "polling-wait-minutes",
    "voter_churn_rate": "voter-churn-rate",
    "race_taxonomy_vintage": "race-taxonomy-vintage",
}

_DECIMAL128_RE = re.compile(r"^decimal128\(([1-9]\d*),(\d+)\)$")
_DECIMAL256_RE = re.compile(r"^decimal256\(([1-9]\d*),(\d+)\)$")
_FIXED_BIN_RE = re.compile(r"^fixed\[([1-9]\d*)\]$")

_INT_ARROW_TO_ODCS: dict[pa.DataType, tuple[str, str]] = {
    pa.int8(): ("i8", "Int8"),
    pa.int16(): ("i16", "Int16"),
    pa.int32(): ("i32", "Int32"),
    pa.int64(): ("i64", "Int64"),
    pa.uint8(): ("u8", "UInt8"),
    pa.uint16(): ("u16", "UInt16"),
    pa.uint32(): ("u32", "UInt32"),
    pa.uint64(): ("u64", "UInt64"),
}
_INT_FORMAT_TO_ARROW: dict[str, tuple[pa.DataType, str]] = {
    fmt: (atype, phys) for atype, (fmt, phys) in _INT_ARROW_TO_ODCS.items()
}

_FLOAT_ARROW_TO_ODCS: dict[pa.DataType, tuple[str, str]] = {
    pa.float32(): ("f32", "Float32"),
    pa.float64(): ("f64", "Float64"),
}
_FLOAT_FORMAT_TO_ARROW: dict[str, tuple[pa.DataType, str]] = {
    fmt: (atype, phys) for atype, (fmt, phys) in _FLOAT_ARROW_TO_ODCS.items()
}


RelationshipCardinality = Literal["one_to_one", "one_to_many", "many_to_one", "many_to_many"]
RelationshipNulls = Literal["skip", "reject", "match", "unknown"]


@dataclass(frozen=True)
class RelationshipSpec:
    """Declared verified foreign-key or bitemporal bridge relationship in ODCS v3.2.0 / DDK."""

    from_columns: tuple[str, ...]
    to_dataset: str
    to_columns: tuple[str, ...]
    relationship_type: Literal["foreignKey", "project_rule"] = "foreignKey"
    description: str = ""
    cardinality: RelationshipCardinality = "many_to_one"
    nulls: RelationshipNulls = "skip"
    rule_id: str | None = None
    # Follow the link only from rows where this column holds this value.
    when_equals: tuple[str, str | int | bool] | None = None

    def to_odcs_dict(self, *, from_table: str | None = None) -> dict[str, Any]:
        """Emit an ODCS v3.2.0 schema-level relationship compliant with `$defs/RelationshipBase`.

        ODCS v3.2.0 requires `type == 'foreignKey'`, `ShorthandReference` (`table.column`) on
        both `from` and `to`, and prohibits top-level `description`
        (`unevaluatedProperties: false`).
        """
        if len(self.from_columns) != len(self.to_columns) or not self.from_columns:
            raise ValueError(
                f"Invalid relationship column mapping: {self.from_columns!r} -> {self.to_columns!r}"
            )
        src_prefix = f"{from_table}." if from_table else ""
        from_val: str | list[str] = (
            f"{src_prefix}{self.from_columns[0]}"
            if len(self.from_columns) == 1
            else [f"{src_prefix}{c}" for c in self.from_columns]
        )
        to_val: str | list[str] = (
            f"{self.to_dataset}.{self.to_columns[0]}"
            if len(self.to_columns) == 1
            else [f"{self.to_dataset}.{c}" for c in self.to_columns]
        )
        rel_id_parts = [p for p in (from_table, "to", self.to_dataset, *self.from_columns) if p]
        rel_id = re.sub(r"[^A-Za-z0-9_-]+", "_", "_".join(rel_id_parts))
        match_mode = "project_rule" if self.relationship_type == "project_rule" else "equal"
        cprops: list[dict[str, Any]] = [
            {"vendor": "ddk", "property": "match", "value": match_mode},
            {"vendor": "ddk", "property": "cardinality", "value": self.cardinality},
        ]
        if self.when_equals is not None:
            when_col, when_val = self.when_equals
            cprops.append(
                {
                    "vendor": "ddk",
                    "property": "when",
                    "value": {"field": when_col, "equals": when_val},
                }
            )
        if self.rule_id:
            cprops.append({"vendor": "ddk", "property": "ruleId", "value": self.rule_id})
        if self.description:
            cprops.append({"vendor": "eavs", "property": "description", "value": self.description})
        return {
            "id": rel_id,
            "type": "foreignKey",
            "from": from_val,
            "to": to_val,
            "customProperties": cprops,
        }

    def to_ddk_catalog_dict(
        self,
        *,
        rel_id: str,
        source_alias: str,
        target_alias: str,
    ) -> dict[str, Any]:
        """Emit a DDK `catalog.relationships` declaration for `project.ddk.json`."""
        match_mode = "project_rule" if self.relationship_type == "project_rule" else "equal"
        out: dict[str, Any] = {
            "id": rel_id,
            "source": {
                "dataset": source_alias,
                "paths": [[{"field": c}] for c in self.from_columns],
            },
            "target": {
                "dataset": target_alias,
                "paths": [[{"field": c}] for c in self.to_columns],
            },
            "match": match_mode,
            "cardinality": self.cardinality,
            "scope": "version_pair",
            "resolution": "unresolved_allowed",
            "meaning": self.description
            or f"Join {source_alias}({', '.join(self.from_columns)}) to "
            f"{target_alias}({', '.join(self.to_columns)}).",
            "nulls": self.nulls,
        }
        if self.when_equals is not None:
            column, value = self.when_equals
            out["source"]["when"] = {"field": column, "equals": value}
        if match_mode == "project_rule":
            out["rule"] = {
                "id": self.rule_id or f"urn:eavs-clc:rule:{source_alias}-to-{target_alias}",
                "version": ODCS_CONTRACT_VERSION,
            }
        return out


@dataclass(frozen=True)
class DatasetSpec:
    """Declarative ODCS v3.2.0 metadata contract for one normalized or internal Parquet table."""

    dataset_id: str
    table_name: str
    tier: ConnectorTier
    origin: ContractOrigin
    entity_grain: EntityGrain
    pii_status: str = "no_pii_aggregate"
    primary_key: tuple[str, ...] = ()
    unique_keys: tuple[tuple[str, ...], ...] = ()
    relationships: tuple[RelationshipSpec, ...] = ()
    concept_tags: Mapping[str, str | None] = field(default_factory=dict)
    skip_auto_links: tuple[str, ...] = ()
    caveats: tuple[str, ...] = ()
    visibility: ContractVisibility = "public"
    description: str = ""
    physical_name: str | None = None
    domain: str = "eavs_clc"
    tags: tuple[str, ...] = ()
    ddk_role: ContractRole | None = None
    ddk_layer: ContractLayer | None = None
    product_alias: str | None = None
    series: DatasetSeriesSpec | None = None
    model_method: ModelMethodSpec | None = None
    derived_from: tuple[dict[str, Any] | str, ...] = ()
    column_constraints: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    quality: tuple[Mapping[str, Any], ...] = ()


_ODCS_STABLE_ID_RE = re.compile(r"^[^\s.#/\\@!%&^]+$")
_VALID_COLUMN_CONSTRAINT_KEYS: frozenset[str] = frozenset(
    {
        "enum",
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "minLength",
        "maxLength",
        "pattern",
        "minItems",
        "maxItems",
        "uniqueItems",
        "quality",
    }
)
_VALID_ODCS_QUALITY_TYPES: frozenset[str] = frozenset({"library", "sql", "text", "custom"})
_VALID_ODCS_QUALITY_METRICS: frozenset[str] = frozenset(
    {"nullValues", "missingValues", "invalidValues", "duplicateValues", "rowCount"}
)
_VALID_ODCS_QUALITY_OPERATORS: frozenset[str] = frozenset(
    {
        "mustBe",
        "mustNotBe",
        "mustBeGreaterThan",
        "mustBeGreaterOrEqualTo",
        "mustBeLessThan",
        "mustBeLessOrEqualTo",
        "mustBeBetween",
        "mustNotBeBetween",
    }
)
_NUMERIC_RANGE_KEYS: tuple[str, ...] = (
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
)
_SQL_SINGLE_QUOTE_RE = re.compile(r"'(?:''|[^'])*'")
_SQL_DOUBLE_QUOTE_IDENT_RE = re.compile(r'"((?:""|[^"])+)"')


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _is_strict_nonneg_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _validate_odcs_quality_rules(
    rules: Sequence[Mapping[str, Any]],
    *,
    context: str,
) -> list[dict[str, Any]]:
    """Validate and deep-copy ODCS v3.2.0 ``DataQuality`` rule mappings."""
    out: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, raw_rule in enumerate(rules):
        if not isinstance(raw_rule, Mapping):
            raise ValueError(f"{context} quality[{idx}] must be a mapping.")
        rule = deepcopy(dict(raw_rule))
        raw_id = rule.get("id")
        if raw_id is not None:
            if not isinstance(raw_id, str) or not _ODCS_STABLE_ID_RE.fullmatch(raw_id):
                raise ValueError(
                    f"{context} quality[{idx}] id {raw_id!r} violates ODCS StableId pattern."
                )
            if raw_id in seen_ids:
                raise ValueError(f"{context} quality contains duplicate id {raw_id!r}.")
            seen_ids.add(raw_id)
        q_type = rule.get("type", "library")
        if not isinstance(q_type, str) or q_type not in _VALID_ODCS_QUALITY_TYPES:
            raise ValueError(
                f"{context} quality[{idx}] has invalid type {q_type!r} "
                f"(valid: {sorted(_VALID_ODCS_QUALITY_TYPES)})."
            )
        has_operator = any(op in rule for op in _VALID_ODCS_QUALITY_OPERATORS)
        if q_type == "sql":
            query = rule.get("query")
            if not isinstance(query, str) or not query.strip():
                raise ValueError(f"{context} quality[{idx}] SQL rule requires non-empty 'query'.")
            if not has_operator:
                raise ValueError(
                    f"{context} quality[{idx}] SQL rule requires an ODCS comparison operator."
                )
        elif q_type == "library" or "metric" in rule:
            metric = rule.get("metric")
            if not isinstance(metric, str) or metric not in _VALID_ODCS_QUALITY_METRICS:
                raise ValueError(
                    f"{context} quality[{idx}] has invalid library metric {metric!r} "
                    f"(valid: {sorted(_VALID_ODCS_QUALITY_METRICS)})."
                )
            if not has_operator:
                raise ValueError(
                    f"{context} quality[{idx}] library rule requires an ODCS comparison operator."
                )
            if "arguments" in rule:
                args = rule["arguments"]
                if not isinstance(args, Mapping):
                    raise ValueError(
                        f"{context} quality[{idx}] library rule 'arguments' must be a mapping."
                    )
                if metric == "duplicateValues" and "properties" in args:
                    props_arg = args["properties"]
                    if (
                        isinstance(props_arg, (str, bytes))
                        or not isinstance(props_arg, (list, tuple))
                        or not props_arg
                        or not all(isinstance(p, str) and p.strip() for p in props_arg)
                    ):
                        raise ValueError(
                            f"{context} quality[{idx}] duplicateValues arguments.properties "
                            "must be a non-empty list/tuple of non-empty column names."
                        )
        elif q_type == "custom":
            if not isinstance(rule.get("engine"), str) or not rule["engine"].strip():
                raise ValueError(f"{context} quality[{idx}] custom rule requires 'engine'.")
            impl = rule.get("implementation")
            if not isinstance(impl, (str, Mapping)):
                raise ValueError(
                    f"{context} quality[{idx}] custom rule requires string/object 'implementation'."
                )
        out.append(rule)
    return out


def _normalize_odcs_enum_values(
    raw_enum: Any,
    *,
    context: str,
) -> list[dict[str, Any]]:
    """Normalize enum constraint entries to ODCS v3.2.0 RFC 0033 ``{\"value\": ...}`` objects."""
    if isinstance(raw_enum, (str, bytes)) or not isinstance(raw_enum, Sequence) or not raw_enum:
        raise ValueError(f"{context}.enum must be a non-empty sequence.")
    out: list[dict[str, Any]] = []
    seen: set[tuple[type, Any]] = set()
    for item in raw_enum:
        if isinstance(item, Mapping):
            if "value" not in item:
                raise ValueError(f"{context}.enum object entry missing required 'value': {item!r}.")
            entry = deepcopy(dict(item))
            val = entry["value"]
        else:
            val = item
            entry = {"value": val}
        if not isinstance(val, (str, int, float, bool)) or (
            isinstance(val, float) and not math.isfinite(val)
        ):
            raise ValueError(f"{context}.enum contains invalid scalar value: {val!r}.")
        dedup_key = (type(val), val)
        if dedup_key in seen:
            raise ValueError(f"{context}.enum contains duplicate value: {val!r}.")
        seen.add(dedup_key)
        out.append(entry)
    return out


def _apply_column_constraints(
    prop: dict[str, Any],
    constraints: Mapping[str, Any],
    *,
    context: str,
) -> None:
    """Validate and apply declarative column constraints onto an ODCS v3.2.0 property dict."""
    unknown_keys = sorted(set(constraints.keys()) - _VALID_COLUMN_CONSTRAINT_KEYS)
    if unknown_keys:
        raise ValueError(f"{context} has unknown column_constraints key(s): {unknown_keys}.")

    lt = str(prop.get("logicalType") or "")
    opts = dict(prop.get("logicalTypeOptions") or {})

    if "enum" in constraints:
        prop["enum"] = _normalize_odcs_enum_values(constraints["enum"], context=context)

    if any(k in constraints for k in ("minLength", "maxLength", "pattern")):
        if lt != "string":
            raise ValueError(
                f"{context} string constraints require logicalType='string', got {lt!r}."
            )
        min_len = constraints.get("minLength")
        max_len = constraints.get("maxLength")
        if min_len is not None:
            if not _is_strict_nonneg_int(min_len):
                raise ValueError(f"{context}.minLength must be a non-negative integer.")
            opts["minLength"] = min_len
        if max_len is not None:
            if not _is_strict_nonneg_int(max_len):
                raise ValueError(f"{context}.maxLength must be a non-negative integer.")
            opts["maxLength"] = max_len
        if min_len is not None and max_len is not None and min_len > max_len:
            raise ValueError(f"{context}: minLength ({min_len}) exceeds maxLength ({max_len}).")
        if "pattern" in constraints:
            pat = constraints["pattern"]
            if not isinstance(pat, str) or not pat:
                raise ValueError(f"{context}.pattern must be a non-empty string.")
            try:
                re.compile(pat)
            except re.error as exc:
                raise ValueError(f"{context}.pattern is not a valid regex: {exc}") from exc
            existing_pat = opts.get("pattern")
            if existing_pat is not None and existing_pat != pat:
                raise ValueError(
                    f"{context}.pattern {pat!r} conflicts with concept pattern {existing_pat!r}."
                )
            opts["pattern"] = pat

    if any(k in constraints for k in ("minItems", "maxItems", "uniqueItems")):
        if lt != "array":
            raise ValueError(
                f"{context} array constraints require logicalType='array', got {lt!r}."
            )
        min_items = constraints.get("minItems")
        max_items = constraints.get("maxItems")
        if min_items is not None:
            if not _is_strict_nonneg_int(min_items):
                raise ValueError(f"{context}.minItems must be a non-negative integer.")
            opts["minItems"] = min_items
        if max_items is not None:
            if not _is_strict_nonneg_int(max_items):
                raise ValueError(f"{context}.maxItems must be a non-negative integer.")
            opts["maxItems"] = max_items
        if min_items is not None and max_items is not None and min_items > max_items:
            raise ValueError(f"{context}: minItems ({min_items}) exceeds maxItems ({max_items}).")
        if "uniqueItems" in constraints:
            uniq_items = constraints["uniqueItems"]
            if not isinstance(uniq_items, bool):
                raise ValueError(f"{context}.uniqueItems must be a boolean.")
            opts["uniqueItems"] = uniq_items

    if any(k in constraints for k in _NUMERIC_RANGE_KEYS):
        if lt in {"integer", "number"}:
            for key in _NUMERIC_RANGE_KEYS:
                if key not in constraints:
                    continue
                val = constraints[key]
                if not _is_finite_number(val):
                    raise ValueError(
                        f"{context}.{key} must be a finite number for logicalType={lt!r}, "
                        f"got {val!r}."
                    )
                opts[key] = val
            lo = opts.get("minimum")
            hi = opts.get("maximum")
            ex_lo = opts.get("exclusiveMinimum")
            ex_hi = opts.get("exclusiveMaximum")
            if lo is not None and hi is not None and lo > hi:
                raise ValueError(f"{context}: minimum ({lo}) exceeds maximum ({hi}).")
            if ex_lo is not None and ex_hi is not None and ex_lo >= ex_hi:
                raise ValueError(
                    f"{context}: exclusiveMinimum ({ex_lo}) must be < exclusiveMaximum ({ex_hi})."
                )
            if lo is not None and ex_hi is not None and lo >= ex_hi:
                raise ValueError(f"{context}: minimum ({lo}) must be < exclusiveMaximum ({ex_hi}).")
            if ex_lo is not None and hi is not None and ex_lo >= hi:
                raise ValueError(f"{context}: exclusiveMinimum ({ex_lo}) must be < maximum ({hi}).")
        elif lt in {"date", "timestamp", "time"}:
            raise ValueError(
                f"{context} range constraints are unsupported for logicalType={lt!r}: "
                "ddk.odcs_sql_counters only compiles numeric range bounds."
            )
        else:
            raise ValueError(f"{context} range constraints are unsupported for logicalType={lt!r}.")

    if opts:
        prop["logicalTypeOptions"] = opts

    if "quality" in constraints:
        raw_q = constraints["quality"]
        if isinstance(raw_q, (str, bytes, Mapping)) or not isinstance(raw_q, Sequence):
            raise ValueError(f"{context}.quality must be a sequence of rule mappings.")
        prop["quality"] = _validate_odcs_quality_rules(raw_q, context=context)


def _quality_rule_referenced_columns(rule: Mapping[str, Any]) -> set[str]:
    """Extract referenced column names from SQL double-quoted idents or duplicateValues args."""
    q_type = rule.get("type", "library")
    if q_type == "sql" and isinstance(rule.get("query"), str):
        stripped = _SQL_SINGLE_QUOTE_RE.sub("''", rule["query"])
        return {m.replace('""', '"') for m in _SQL_DOUBLE_QUOTE_IDENT_RE.findall(stripped)}
    args = rule.get("arguments")
    if (
        rule.get("metric") == "duplicateValues"
        and isinstance(args, Mapping)
        and isinstance(args.get("properties"), (list, tuple))
    ):
        return {str(col) for col in args["properties"] if isinstance(col, str)}
    return set()


def _filter_quality_rules_for_columns(
    rules: Sequence[Mapping[str, Any]],
    schema_cols: Collection[str],
) -> tuple[Mapping[str, Any], ...]:
    """Keep table-level quality rules whose referenced columns exist in ``schema_cols``."""
    return tuple(
        rule for rule in rules if _quality_rule_referenced_columns(rule).issubset(schema_cols)
    )


def _sql_zero_rule(rule_id: str, where_sql: str, description: str) -> dict[str, Any]:
    """Build an ODCS v3.2.0 SQL zero-counter rule dict using ``${object}``."""
    return {
        "id": rule_id,
        "type": "sql",
        "query": f"SELECT COUNT(*) FROM ${{object}} WHERE {where_sql}",
        "mustBe": 0,
        "description": description,
    }


def _not_null_rule(col: str) -> dict[str, Any]:
    """Build an ODCS v3.2.0 ``nullValues == 0`` property rule for ``col``."""
    return {
        "id": f"{col}-not-null",
        "metric": "nullValues",
        "mustBe": 0,
        "description": f"Column {col!r} must not contain NULL values.",
    }


def _with_not_null_rules(
    constraints: Mapping[str, Mapping[str, Any]],
    not_null_cols: Sequence[str],
) -> dict[str, dict[str, Any]]:
    """Attach explicit ``nullValues == 0`` property rules without dropping existing rules."""
    out: dict[str, dict[str, Any]] = {col: deepcopy(dict(cfg)) for col, cfg in constraints.items()}
    for col in not_null_cols:
        cfg = out.setdefault(col, {})
        existing = list(cfg.get("quality") or ())
        has_nn = any(
            isinstance(r, Mapping)
            and (r.get("metric") or r.get("rule")) in {"nullValues", "notNull"}
            and r.get("mustBe") in (None, 0)
            for r in existing
        )
        if not has_nn:
            existing.append(_not_null_rule(col))
            cfg["quality"] = existing
    return out


def _build_state_rates_constraints() -> dict[str, dict[str, Any]]:
    """Build empirically verified ODCS constraints for ``state_rates``."""
    constraints: dict[str, dict[str, Any]] = {"Year": {"minimum": 2004}}
    for col in (
        "reg_rejection_rate",
        "reg_rejection_rate_new_applicants",
        "reg_rejection_rate_excl_updates",
        "mail_rejection_rate",
        "provisional_rejection_rate",
    ):
        constraints[col] = {"minimum": 0.0, "maximum": 1.0}
    for col in (
        "turnout_rate",
        "turnout_rate_cvap",
        "turnout_rate_regist_actv",
        "purge_rate",
        "registration_rate",
        "active_registration_rate",
    ):
        constraints[col] = {"minimum": 0.0}
    for col in (
        "registration_rate_coverage_share",
        "active_registration_rate_coverage_share",
        "turnout_rate_cvap_coverage_share",
        "max_missing_jurisdiction_voter_share",
    ):
        constraints[col] = {"minimum": 0.0, "maximum": 1.0}
    rate_bases = (
        "turnout_rate",
        "reg_rejection_rate",
        "purge_rate",
        "mail_rejection_rate",
        "reg_rejection_rate_new_applicants",
        "reg_rejection_rate_excl_updates",
        "provisional_rejection_rate",
        "turnout_rate_regist_actv",
    )
    for base in rate_bases:
        for suffix in (
            "coverage_share",
            "metric_coverage_share",
            "voter_base_coverage_share",
            "not_available_share",
            "not_applicable_share",
        ):
            constraints[f"{base}_{suffix}"] = {"minimum": 0.0, "maximum": 1.0}
        constraints[f"{base}_reporting_jurisdictions"] = {"minimum": 0}
    for col in (
        "turnout_tot",
        "regist_tot",
        "regist_actv",
        "reg_tot",
        "reg_valid",
        "reg_updt",
        "reg_rej",
        "remov_tot",
        "remov_moved",
        "remov_death",
        "remov_convic",
        "remov_novote",
        "remov_incomp",
        "remov_voterreq",
        "remov_duplicate",
        "remov_oth1",
        "remov_oth2",
        "remov_oth3",
        "mail_trans_tot",
        "mail_ret",
        "mail_rej_tot",
        "prov_tot",
        "prov_rej",
        "prov_countfull",
        "prov_countpart",
        "prov_oth",
        "cvap_est",
        "cvap_moe",
    ):
        constraints[col] = {"minimum": 0}
    return constraints


def _build_scorecard_share_constraints() -> dict[str, dict[str, Any]]:
    """Build closed [0, 1] share and tier constraints shared by transparency scorecards."""
    constraints: dict[str, dict[str, Any]] = {
        "completeness_tier": {"enum": ("high", "low", "moderate")}
    }
    for col in (
        "reported_share",
        "not_available_share",
        "not_applicable_share",
        "valid_skip_share",
        "blank_and_anomaly_share",
        "reported_of_applicable_share",
        "not_available_of_applicable_share",
        "blank_and_anomaly_of_applicable_share",
    ):
        constraints[col] = {"minimum": 0.0, "maximum": 1.0}
    return constraints


def _build_policy_survey_constraints() -> dict[str, dict[str, Any]]:
    """Build sentinel-free ODCS constraints for ``policy_survey``."""
    constraints: dict[str, dict[str, Any]] = {
        "Year": {"minimum": 2008},
        "eric_membership_spell": {"minimum": 1},
        "eac_selfreported_autoreg_tier": {"enum": ("none", "optout_avr", "prompted_optinout_only")},
        "reg_database_type": {"enum": ("bottom_up", "hybrid", "top_down")},
        "voter_id_policy": {"enum": ("non_photo_id", "none", "photo_id")},
        "eric_member_intercycle": {"enum": ERIC_INTERCYCLE_STATUSES},
    }
    for col in (
        "autoreg_use",
        "autoreg_optoutinter",
        "autoreg_optinout",
        "autoreg_optoutmail",
        "autoreg_automatic",
        "autoreg_oth",
        "autoreg_notavailable",
        "cureerr_nomatchsign",
        "cureerr_misssign",
        "cureerr_misswitsign",
        "cureerr_missdoc",
        "cureerr_oth",
        "curenotif_mail",
        "curenotif_email",
        "curenotif_phone",
        "curenotif_online",
        "curenotif_oth",
        "maildeadline_notpostmark",
        "sdr_when_ed",
        "sdr_when_ev",
        "sdr_when_overlap",
        "sdr_when_oth",
        "sdr_loc_eo",
        "sdr_loc_allpolls",
        "sdr_loc_somepolls",
        "sdr_loc_oth",
        "ineligsource_eric",
    ):
        constraints[col] = {"minimum": 0, "maximum": 1}
    for col in (
        "cure_use",
        "sdr_use",
        "dropbox_use",
        "allmail_use",
        "allmail_statejuris",
        "idreq_use",
        "idreq_photo",
    ):
        constraints[col] = {"enum": (1, 2)}
    constraints["reg_database"] = {"enum": (1, 2, 3)}
    constraints["dropbox_quant"] = {"enum": (1, 2, 3, 4)}
    for col in (
        "eric_join_date",
        "eric_exit_announced_date",
        "eric_exit_effective_date",
        "eric_exit_operational_date",
    ):
        constraints[col] = {"pattern": r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"}
    return constraints


def _effective_ddk_role(spec: DatasetSpec) -> ContractRole:
    """Return explicit ``ddk_role`` or safe backward-compatible default from ``origin``."""
    if spec.ddk_role is not None:
        return spec.ddk_role
    return "source_record" if spec.origin in {"publisher", "third_party"} else "derived"


def _effective_ddk_layer(spec: DatasetSpec) -> ContractLayer:
    """Return explicit valid DDK ``layer`` or safe default derived from role/origin."""
    if spec.ddk_layer is not None:
        if spec.ddk_layer not in _VALID_CONTRACT_LAYERS:
            raise ValueError(
                f"DatasetSpec {spec.dataset_id}: invalid ddk_layer {spec.ddk_layer!r}."
            )
        return spec.ddk_layer
    role = _effective_ddk_role(spec)
    if role == "application":
        return "answers"
    if role == "original":
        return "original"
    if role == "source_record" or spec.origin in {"publisher", "third_party"}:
        return "source"
    return "linked"


def _effective_product_alias(spec: DatasetSpec) -> str:
    """Return explicit ODPS domain product alias or default core administration product."""
    if spec.product_alias:
        if spec.product_alias not in ODPS_DOMAIN_PRODUCTS:
            raise ValueError(
                f"DatasetSpec {spec.dataset_id}: unknown product_alias {spec.product_alias!r}."
            )
        return spec.product_alias
    return DEFAULT_ODPS_PRODUCT_ALIAS


def _validate_ddk_layer_contract(spec: DatasetSpec, *, context: str) -> ContractRole:
    """Enforce DDK ``project.schema.json`` + ``DDK-CATALOG-003`` role/origin/model invariants."""
    role = _effective_ddk_role(spec)
    if role not in _VALID_CONTRACT_ROLES:
        raise ValueError(f"{context}: invalid ddk_role {role!r}.")
    if spec.origin not in _VALID_CONTRACT_ORIGINS:
        raise ValueError(f"{context}: invalid origin {spec.origin!r}.")
    if role == "original" and spec.origin not in {"publisher", "third_party"}:
        raise ValueError(
            f"{context}: role='original' requires origin in ('publisher', 'third_party'), "
            f"got {spec.origin!r}."
        )
    if spec.origin == "model" and spec.model_method is None:
        raise ValueError(
            f"{context}: origin='model' requires a valid model_method (DDK-CATALOG-003)."
        )
    if spec.origin != "model" and spec.model_method is not None:
        raise ValueError(
            f"{context}: model_method must be omitted when origin={spec.origin!r} (!= 'model')."
        )
    return role


def _normalize_derived_from(
    entries: Sequence[Mapping[str, Any] | str],
) -> list[dict[str, Any] | str]:
    """Return JSON-safe copy of ``derived_from`` lineage references."""
    out: list[dict[str, Any] | str] = []
    for item in entries:
        if isinstance(item, Mapping):
            entry: dict[str, Any] = {}
            for k, v in item.items():
                key = str(k)
                if key == "optional":
                    if not isinstance(v, bool):
                        raise ValueError(
                            f"derived_from local_dataset optional flag must be bool, got {v!r}."
                        )
                    if v is True:
                        entry[key] = True
                    continue
                entry[key] = v
            out.append(entry)
        else:
            out.append(str(item))
    return out


def _is_sentinel_matrix_spec(spec: DatasetSpec) -> bool:
    """Return True when `spec` represents an internal EAC sentinel-code matrix."""
    return spec.table_name.lower().endswith("_sentinels") or "sentinels" in {
        t.lower() for t in spec.tags
    }


def infer_default_concept_tags(
    column_names: Sequence[str],
    *,
    identifiers_only: bool = False,
) -> dict[str, str]:
    """Infer canonical concept registry keys for recognized shared join/measure columns.

    When `identifiers_only=True` (used for internal `*_sentinels` matrices whose measure-named
    columns store `Int8` EAC sentinel codes rather than counts), only `kind == "identifier"`
    columns are auto-tagged.
    """
    out: dict[str, str] = {}
    for col in column_names:
        low = str(col).strip().lower()
        if low in _DEFAULT_COLUMN_CONCEPTS:
            key = _DEFAULT_COLUMN_CONCEPTS[low]
            if identifiers_only and CONCEPT_REGISTRY[key].kind != "identifier":
                continue
            out[str(col)] = key
    return out


def _column_concepts(spec: DatasetSpec, column_names: Sequence[str]) -> dict[str, str]:
    """Return each column's concept key: inferred from its name, then overridden by the spec."""
    concepts = infer_default_concept_tags(
        column_names, identifiers_only=_is_sentinel_matrix_spec(spec)
    )
    for column, key in spec.concept_tags.items():
        if key is None:
            concepts.pop(column, None)
        else:
            concepts[column] = key
    return concepts


def arrow_type_to_odcs(pa_type: pa.DataType, *, field_name: str = "") -> dict[str, Any]:
    """Map a PyArrow DataType to exact ODCS v3.2.0 fields under arrow-declaration:3."""
    if pa.types.is_string(pa_type):
        return {"logicalType": "string", "physicalType": "Utf8"}
    if pa.types.is_large_string(pa_type):
        return {"logicalType": "string", "physicalType": "LargeUtf8"}
    if pa_type in _INT_ARROW_TO_ODCS:
        fmt, phys = _INT_ARROW_TO_ODCS[pa_type]
        return {
            "logicalType": "integer",
            "logicalTypeOptions": {"format": fmt},
            "physicalType": phys,
        }
    if pa_type in _FLOAT_ARROW_TO_ODCS:
        fmt, phys = _FLOAT_ARROW_TO_ODCS[pa_type]
        return {
            "logicalType": "number",
            "logicalTypeOptions": {"format": fmt},
            "physicalType": phys,
        }
    if pa.types.is_boolean(pa_type):
        return {"logicalType": "boolean", "physicalType": "Boolean"}
    if pa.types.is_date32(pa_type):
        return {"logicalType": "date", "physicalType": "Date32"}
    if pa.types.is_decimal128(pa_type):
        return {
            "logicalType": "number",
            "physicalType": f"decimal128({pa_type.precision},{pa_type.scale})",
        }
    if pa.types.is_decimal256(pa_type):
        return {
            "logicalType": "number",
            "physicalType": f"decimal256({pa_type.precision},{pa_type.scale})",
        }
    if pa.types.is_binary(pa_type):
        return {
            "logicalType": "string",
            "logicalTypeOptions": {"format": "binary"},
            "physicalType": "binary",
        }
    if pa.types.is_large_binary(pa_type):
        return {
            "logicalType": "string",
            "logicalTypeOptions": {"format": "binary"},
            "physicalType": "large_binary",
        }
    if pa.types.is_fixed_size_binary(pa_type):
        return {
            "logicalType": "string",
            "logicalTypeOptions": {"format": "binary"},
            "physicalType": f"fixed[{pa_type.byte_width}]",
        }
    if pa.types.is_timestamp(pa_type):
        frac_map = {"s": "", "ms": ".SSS", "us": ".SSSSSS", "ns": ".SSSSSSSSS"}
        frac = frac_map.get(pa_type.unit, ".SSSSSS")
        if pa_type.tz is not None:
            if pa_type.tz not in {"UTC", "Etc/UTC", "+00:00"}:
                raise ValueError(
                    f"Unsupported non-UTC timestamp timezone {pa_type.tz!r} on {field_name!r}."
                )
            return {
                "logicalType": "timestamp",
                "logicalTypeOptions": {
                    "timezone": True,
                    "defaultTimezone": "UTC",
                    "format": f"yyyy-MM-dd'T'HH:mm:ss{frac}XXX",
                },
            }
        return {
            "logicalType": "timestamp",
            "logicalTypeOptions": {
                "timezone": False,
                "format": f"yyyy-MM-dd'T'HH:mm:ss{frac}",
            },
        }
    if pa.types.is_time64(pa_type):
        frac = ".SSSSSSSSS" if pa_type.unit == "ns" else ".SSSSSS"
        return {
            "logicalType": "time",
            "logicalTypeOptions": {"timezone": False, "format": f"HH:mm:ss{frac}"},
        }
    if pa.types.is_list(pa_type) or pa.types.is_large_list(pa_type):
        val_field = pa_type.value_field
        item_decl = arrow_type_to_odcs(val_field.type, field_name=f"{field_name}.element")
        item_decl["name"] = "element"
        item_decl["required"] = not val_field.nullable
        out_arr: dict[str, Any] = {
            "logicalType": "array",
            "items": item_decl,
        }
        if pa.types.is_large_list(pa_type):
            out_arr["physicalType"] = "LargeList"
        return out_arr
    if pa.types.is_struct(pa_type):
        if len(pa_type) == 0:
            raise ValueError(
                f"Empty Arrow struct is unsupported in arrow-declaration:3: {field_name}"
            )
        children: list[dict[str, Any]] = []
        for idx in range(len(pa_type)):
            child = pa_type.field(idx)
            child_decl = arrow_type_to_odcs(child.type, field_name=f"{field_name}.{child.name}")
            child_decl["name"] = child.name
            child_decl["required"] = not child.nullable
            children.append(child_decl)
        return {
            "logicalType": "object",
            "properties": children,
        }
    if pa.types.is_null(pa_type):
        return {"logicalType": "string", "physicalType": "Null"}
    raise ValueError(f"Unsupported Arrow type {pa_type!r} on field {field_name!r} for ODCS v3.2.0.")


def odcs_property_to_arrow(prop: Mapping[str, Any]) -> pa.DataType:
    """Reconstruct exact PyArrow DataType from an ODCS arrow-declaration:3 property dict."""
    ltype = str(prop.get("logicalType") or "")
    opts = prop.get("logicalTypeOptions") or {}
    phys = str(prop.get("physicalType") or "")
    fmt = opts.get("format") if isinstance(opts, Mapping) else None

    if ltype == "string":
        if fmt == "binary":
            if phys == "binary":
                return pa.binary()
            if phys == "large_binary":
                return pa.large_binary()
            m_fix = _FIXED_BIN_RE.match(phys)
            if m_fix:
                return pa.binary(int(m_fix.group(1)))
            raise ValueError(f"Invalid binary physicalType: {phys!r}")
        if phys == "Null":
            return pa.null()
        if phys == "LargeUtf8":
            return pa.large_string()
        return pa.string()
    if ltype == "integer":
        if not isinstance(fmt, str) or fmt not in _INT_FORMAT_TO_ARROW:
            raise ValueError(f"Integer property missing explicit format (i8..u64): {prop!r}")
        return _INT_FORMAT_TO_ARROW[fmt][0]
    if ltype == "number":
        if fmt is not None:
            if not isinstance(fmt, str) or fmt not in _FLOAT_FORMAT_TO_ARROW:
                raise ValueError(f"Invalid number format: {fmt!r}")
            return _FLOAT_FORMAT_TO_ARROW[fmt][0]
        m128 = _DECIMAL128_RE.match(phys)
        if m128:
            return pa.decimal128(int(m128.group(1)), int(m128.group(2)))
        m256 = _DECIMAL256_RE.match(phys)
        if m256:
            return pa.decimal256(int(m256.group(1)), int(m256.group(2)))
        raise ValueError(
            f"Number property missing float format or canonical decimal physicalType: {prop!r}"
        )
    if ltype == "boolean":
        return pa.bool_()
    if ltype == "date":
        return pa.date32()
    if ltype == "timestamp":
        if isinstance(fmt, str) and ".SSSSSSSSS" in fmt:
            unit = "ns"
        elif isinstance(fmt, str) and ".SSSSSS" in fmt:
            unit = "us"
        elif isinstance(fmt, str) and ".SSS" in fmt:
            unit = "ms"
        elif isinstance(fmt, str) and "HH:mm:ss" in fmt and "." not in fmt:
            unit = "s"
        elif phys.startswith("Timestamp(s"):
            unit = "s"
        else:
            unit = "us"
        tz_flag = bool(opts.get("timezone")) if isinstance(opts, Mapping) else False
        return pa.timestamp(unit, tz="UTC" if tz_flag else None)
    if ltype == "time":
        unit = "ns" if isinstance(fmt, str) and ".SSSSSSSSS" in fmt else "us"
        return pa.time64(unit)
    if ltype == "array":
        items = prop.get("items")
        if not isinstance(items, Mapping):
            raise ValueError(f"Array property missing items definition: {prop!r}")
        item_type = odcs_property_to_arrow(items)
        item_nullable = not bool(items.get("required", False))
        item_field = pa.field("element", item_type, nullable=item_nullable)
        return pa.large_list(item_field) if phys == "LargeList" else pa.list_(item_field)
    if ltype == "object":
        subprops = prop.get("properties")
        if not isinstance(subprops, Sequence) or not subprops:
            raise ValueError(f"Object property requires non-empty properties list: {prop!r}")
        fields = [
            pa.field(
                str(sp["name"]),
                odcs_property_to_arrow(sp),
                nullable=not bool(sp.get("required", False)),
            )
            for sp in subprops
        ]
        return pa.struct(fields)
    raise ValueError(f"Unsupported ODCS logicalType {ltype!r}: {prop!r}")


def _resolve_concept(concept_ref: str) -> ConceptDef:
    if concept_ref in CONCEPT_REGISTRY:
        return CONCEPT_REGISTRY[concept_ref]
    for cdef in CONCEPT_REGISTRY.values():
        if cdef.urn == concept_ref:
            return cdef
    raise ValueError(
        f"Unknown DDK concept {concept_ref!r}; register it in CONCEPT_REGISTRY before emitting."
    )


def _property_type_signature(prop: Mapping[str, Any]) -> tuple[str, str | None, str]:
    """Extract canonical `(logicalType, format, physicalType)` tuple from an ODCS property."""
    opts = prop.get("logicalTypeOptions")
    fmt = opts.get("format") if isinstance(opts, Mapping) else None
    return (
        str(prop.get("logicalType") or ""),
        str(fmt) if fmt is not None else None,
        str(prop.get("physicalType") or ""),
    )


def _property_concept_urn(prop: Mapping[str, Any]) -> str | None:
    """Return the `ddk.concept` URN attached to `prop`, or None if untagged."""
    for cp in prop.get("customProperties") or ():
        if (
            isinstance(cp, Mapping)
            and cp.get("vendor") == "ddk"
            and cp.get("property") == "concept"
            and cp.get("value")
        ):
            return str(cp["value"])
    return None


def verify_concept_type_consistency(
    contracts: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]],
) -> list[str]:
    """Verify every tagged `ddk.concept` matches its canonical type and is uniform across tables.

    Checks two invariants across all supplied ODCS v3.2.0 contracts:
    1. Every tagged column's `(logicalType, format, physicalType)` equals its registered
       :class:`ConceptDef.type_signature` in :data:`CONCEPT_REGISTRY`.
    2. Across all contracts, each `ddk.concept` URN maps to strictly one physical Arrow type
       (nullability `required` may legitimately differ between primary-key and outer-joined tables).
    """
    items: list[tuple[str, Mapping[str, Any]]] = (
        list(contracts.items())
        if isinstance(contracts, Mapping)
        else [(str(c.get("id") or f"contract_{i}"), c) for i, c in enumerate(contracts)]
    )
    by_urn: dict[str, dict[tuple[str, str | None, str], list[str]]] = {}
    errors: list[str] = []

    for label, contract in items:
        for tbl in contract.get("schema") or ():
            if not isinstance(tbl, Mapping):
                continue
            tname = str(tbl.get("name") or label)
            for prop in tbl.get("properties") or ():
                if not isinstance(prop, Mapping):
                    continue
                urn = _property_concept_urn(prop)
                if urn is None:
                    continue
                cname = str(prop.get("name") or "")
                sig = _property_type_signature(prop)
                try:
                    cdef = _resolve_concept(urn)
                except ValueError as exc:
                    errors.append(f"{tname}.{cname}: {exc}")
                    by_urn.setdefault(urn, {}).setdefault(sig, []).append(f"{tname}.{cname}")
                    continue
                by_urn.setdefault(cdef.urn, {}).setdefault(sig, []).append(f"{tname}.{cname}")
                if sig != cdef.type_signature:
                    errors.append(
                        f"{tname}.{cname} ({cdef.urn}): physical type {sig!r} diverges from "
                        f"canonical concept type {cdef.type_signature!r}."
                    )

    for urn, sig_map in sorted(by_urn.items()):
        if len(sig_map) > 1:
            detail = ", ".join(
                f"{sig!r} in {cols[:3]}" + (f" (+{len(cols) - 3})" if len(cols) > 3 else "")
                for sig, cols in sorted(sig_map.items(), key=lambda kv: -len(kv[1]))
            )
            errors.append(f"Cross-table concept type conflict for {urn}: {detail}.")
    return errors


def assert_concept_type_consistency(
    contracts: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]],
) -> None:
    """Fail closed if any tagged concept violates canonical or cross-table Arrow type parity."""
    errors = verify_concept_type_consistency(contracts)
    if errors:
        raise ValueError("ODCS concept type consistency failure:\n- " + "\n- ".join(errors))


def build_concept_definition_doc(cdef: ConceptDef) -> dict[str, Any]:
    """Build a standalone DDK/RefSpec-compliant `definitions/<key>.json` fragment."""
    doc: dict[str, Any] = {
        "description": cdef.description,
        "logicalType": cdef.logical_type,
    }
    opts: dict[str, Any] = {}
    if cdef.logical_format is not None:
        opts["format"] = cdef.logical_format
    if cdef.pattern is not None and cdef.logical_type == "string":
        opts["pattern"] = cdef.pattern
    if opts:
        doc["logicalTypeOptions"] = opts
    if cdef.examples:
        doc["examples"] = list(cdef.examples)

    cprops: list[dict[str, Any]] = [
        {"vendor": "ddk", "property": "concept", "value": cdef.urn},
        {"vendor": "ddk", "property": "conceptKind", "value": cdef.kind},
    ]
    if cdef.exact_match:
        cprops.append({"vendor": "ddk", "property": "exactMatch", "value": list(cdef.exact_match)})
    if cdef.close_match:
        cprops.append({"vendor": "ddk", "property": "closeMatch", "value": list(cdef.close_match)})
    if cdef.multiplicity:
        cprops.append({"vendor": "refspec", "property": "multiplicity", "value": cdef.multiplicity})
    if cdef.usage_note:
        cprops.append({"vendor": "refspec", "property": "usageNote", "value": cdef.usage_note})
    if cdef.resolver:
        cprops.append({"vendor": "refspec", "property": "resolver", "value": cdef.resolver})
    doc["customProperties"] = cprops

    if cdef.canonical_urls:
        doc["authoritativeDefinitions"] = [
            {"type": "canonicalUrl", "url": url} for url in cdef.canonical_urls
        ]
    return doc


def _ddk_alias(raw: str) -> str:
    """Convert a dataset/definition identifier to a DDK-valid alias (`^[a-z][a-z0-9-]*$`)."""
    cleaned = re.sub(r"[^a-z0-9]+", "-", str(raw).strip().lower()).strip("-")
    if not cleaned or not cleaned[0].isalpha():
        cleaned = f"d-{cleaned}" if cleaned else "d-table"
    return cleaned


def _sanitize_odcs_table_name(raw_name: str, rel: Path | None = None) -> str:
    """Ensure ODCS `table_name` matches `$defs/ShorthandReference` (`^[A-Za-z_][A-Za-z0-9_-]*$`)."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", str(raw_name).strip())
    if cleaned and (cleaned[0].isalpha() or cleaned[0] == "_"):
        return cleaned
    if rel is not None and len(rel.parts) >= 2:
        parent = re.sub(r"[^A-Za-z0-9_-]+", "_", rel.parts[-2].strip().lower())
        if parent and (parent[0].isalpha() or parent[0] == "_"):
            return f"{parent}_{cleaned}" if cleaned else parent
    return f"t_{cleaned}" if cleaned else "t_table"


_COLUMN_DESCRIPTION_AND_UNIT: dict[str, tuple[str, str]] = {
    # Mixed 0-1 proportions vs 0-100 percentage-point columns (explicitly disambiguated).
    "fec_pres_margin_pct": (
        "Presidential victory margin from FEC official totals "
        "(proportion [0, 1]: margin_votes / state_total).",
        "proportion [0, 1]",
    ),
    "medsl_pres_margin_pct": (
        "Presidential victory margin from MEDSL returns "
        "(proportion [0, 1]: margin_votes / candidate_sum).",
        "proportion [0, 1]",
    ),
    "margin_pct": (
        "County presidential victory margin (proportion [0, 1]: margin_votes / total_pres_votes).",
        "proportion [0, 1]",
    ),
    "map_overall_score_pct": (
        "Movement Advancement Project overall voting-policy score normalized to [-1, 1] "
        "(signed normalized score [-1, 1]; historical '_pct' suffix is NOT 0-100 percentage "
        "points and may be negative, e.g. MS 2024 = -0.02055). Forward-looking "
        "map_score_year=2026 snapshot applied to Year >= 2024; filter map_score_year <= Year for "
        "strict pre-election causal modeling.",
        "signed normalized score [-1, 1]",
    ),
    "map_overall_score": (
        "Movement Advancement Project raw overall voting-policy score. Forward-looking "
        "map_score_year=2026 snapshot applied to Year >= 2024 (NULL before 2024).",
        "signed score",
    ),
    "map_score_year": (
        "Snapshot year of Movement Advancement Project policy scores (2026 forward-looking "
        "snapshot applied to Year >= 2024; NULL before 2024).",
        "year",
    ),
    "eavs_purge_rate_tot": (
        "County-year strict-binomial voter removal rate (remov_tot / regist_tot; "
        "proportion [0, 1]; masked to NULL on confirmed 2020 IL Section A swap rows).",
        "proportion [0, 1]",
    ),
    "mohr_operating_total": (
        "County annual election administration operating expenditure from Mohr et al. (USD).",
        "USD",
    ),
    "mohr_capital_total": (
        "County annual election administration capital expenditure from Mohr et al. (signed USD; "
        "may be negative for prior-year GAAP capital credit adjustments).",
        "USD (signed)",
    ),
    "eavs_registration_rate": (
        "Statewide registered voters divided by citizen voting-age population "
        "(ratio; may exceed 1.0 due to inactive rolls or CVAP estimation differences).",
        "ratio (may exceed 1.0)",
    ),
    "eavs_active_registration_rate": (
        "Statewide active registered voters divided by citizen voting-age population "
        "(ratio; may exceed 1.0; check eavs_active_registration_rate_exceeds_one_flag).",
        "ratio (may exceed 1.0)",
    ),
    "eavs_uocava_return_rate": (
        "Statewide matched UOCAVA ballots returned divided by transmitted "
        "(ratio, raw; may exceed 1.0 - see eavs_uocava_rate_exceeds_one_flag).",
        "ratio (raw; may exceed 1.0 — see *_exceeds_one_flag)",
    ),
    "eavs_uocava_count_rate": (
        "Statewide matched UOCAVA ballots counted divided by returned "
        "(ratio, raw; may exceed 1.0 - see eavs_uocava_rate_exceeds_one_flag).",
        "ratio (raw; may exceed 1.0 — see *_exceeds_one_flag)",
    ),
    "eavs_sdr_election_day_share": (
        "Statewide matched Election-Day SDR registrations divided by total SDR "
        "(ratio, raw; may exceed 1.0 - see eavs_sdr_rate_exceeds_one_flag).",
        "ratio (raw; may exceed 1.0 — see *_exceeds_one_flag)",
    ),
    "implied_eavs_fec_residual_rate": (
        "Implied residual vote rate comparing EAVS total ballots to FEC highest-office votes "
        "(signed rate, unbounded; negative when FEC exceeds EAVS turnout).",
        "signed rate (unbounded)",
    ),
    "residual_vote_rate_clean": (
        "Outlier-masked presidential residual vote rate (signed proportion [-0.05, 0.05]).",
        "signed proportion [-0.05, 0.05]",
    ),
    "LEPPCT": (
        "VRA Section 203 limited-English-proficient voting-age citizen percentage "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "state_confnotc_rate_of_registered": (
        "Statewide matched cumulative 2-year NVRA confirmation notices divided by registered "
        "voters (ratio; may exceed 1.0; multi-notice cumulative - see "
        "state_confnotc_rate_exceeds_one_flag).",
        "ratio (may exceed 1.0; multi-notice cumulative)",
    ),
    "ctcl_grant_amount_usd": (
        "Legacy 2020 CTCL COVID-19 Response Grant amount in USD (Year=2020 only). "
        "WARNING: 875/882 overlapping 2020 counties share identical grant dollars with "
        "irs990_election_grants_usd - do NOT sum both columns together.",
        "USD",
    ),
    "irs990_election_grants_usd": (
        "Verified local/county government election-office grant total from IRS 990 filings in "
        "USD (county-name-first resolution overriding mailing/fiscal-agent ZIPs; excludes "
        "501(c)/watchdog nonprofits). WARNING: 2020 IRS 990 CTCL grants overlap with "
        "ctcl_grant_amount_usd - do NOT sum both columns together.",
        "USD",
    ),
    "eavs_turnout_all_zero_flag": (
        "True when eavs_turnout_tot == 0 despite eavs_jurisdiction_count > 0 (catches EAC "
        "v2.0 literal-zero missingness in MD/NY/WI 2006 even when coverage_share == 1.0).",
        "boolean",
    ),
    "mail_funnel_accepted_gt_returned_flag": (
        "True when both mail_funnel_accepted_count and mail_funnel_returned_count are "
        "non-null and accepted > returned (upstream EAVS mail_count > mail_ret, e.g. FL "
        "2024 Broward/Lake); False when accepted <= returned; NULL otherwise.",
        "boolean",
    ),
    "lodes_od_year": (
        "Latest-vintage Census LODES 8 OD/WAC/RAC data year applied as a static "
        "cross-sectional county covariate (look-ahead when lodes_od_year > Year).",
        "year",
    ),
    "urban_ed_data_year": (
        "Latest-vintage Urban Institute CCD/SAIPE education data year applied as a static "
        "cross-sectional county covariate (look-ahead when urban_ed_data_year > Year on "
        "2020/2022 cycles).",
        "year",
    ),
    "felony_disenfranchised_pct_vep": (
        "Sentencing Project share of voting-eligible population disenfranchised due to "
        "felony convictions (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "state_felony_disenfranchised_black_pct_vep": (
        "Sentencing Project share of Black voting-eligible population disenfranchised due to "
        "felony convictions (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "state_felony_disenfranchised_latino_pct_vep": (
        "Sentencing Project share of Latino voting-eligible population disenfranchised due to "
        "felony convictions (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "usps_spm_on_time_pct": (
        "USPS Service Performance Measurement on-time delivery rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "usps_spm_on_time_plus1_pct": (
        "USPS Service Performance Measurement on-time + 1 day delivery rate "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "usps_spm_election_mail_ontime_pct": (
        "USPS Service Performance Measurement Election Mail on-time delivery rate "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "weighted_on_time_pct": (
        "County-weighted USPS SPM on-time delivery rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "weighted_on_time_plus1_pct": (
        "County-weighted USPS SPM on-time + 1 day delivery rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "on_time_pct": (
        "USPS SPM on-time delivery rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "on_time_plus1_pct": (
        "USPS SPM on-time + 1 day delivery rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "overall_moe_pct": (
        "USPS SPM overall margin of error (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "site_load_spike_pct": (
        "Percent change in assigned voters or precincts per polling site across cycles "
        "(percent change (%, signed), unbounded above 100).",
        "percent change (%, signed)",
    ),
    "site_load_change_pct": (
        "Percent change in assigned voters per polling site between cycles "
        "(percent change (%, signed), unbounded above 100).",
        "percent change (%, signed)",
    ),
    "eavs_site_load_pct_change_2020_2024": (
        "Percent change in EAVS polling-site load from 2020 to 2024 (percent change (%, signed)).",
        "percent change (%, signed)",
    ),
    "publici_max_site_drop_pct": (
        "Maximum inter-cycle polling-site count reduction in Center for Public Integrity "
        "records (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "publici_max_precincts_per_site_spike_pct": (
        "Maximum inter-cycle spike in precincts per polling site in Center for Public Integrity "
        "records (percent change (%, signed)).",
        "percent change (%, signed)",
    ),
    "evic_natl_tier_retire_elig_pct": (
        "EVIC national jurisdiction-size-tier share of local election officials eligible "
        "to retire (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "evic_natl_tier_leave_leo_pct": (
        "EVIC national jurisdiction-size-tier share of local election officials considering "
        "leaving the profession (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "evic_natl_tier_harass_myself_pct": (
        "EVIC national jurisdiction-size-tier share of local election officials reporting "
        "personal harassment (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "svi_ep_disabl": (
        "CDC SVI estimated percentage of civilian noninstitutionalized population with a "
        "disability (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "svi_ep_limeng": (
        "CDC SVI estimated percentage of population age 5+ speaking English less than well "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "svi_ep_noint": (
        "CDC SVI estimated percentage of housing units without broadband internet "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "svi_rpl_themes": (
        "CDC SVI overall social vulnerability percentile ranking across counties "
        "(proportion [0, 1]).",
        "proportion [0, 1]",
    ),
    "svi_rpl_theme1": (
        "CDC SVI Theme 1 (Socioeconomic Status) percentile ranking (proportion [0, 1]).",
        "proportion [0, 1]",
    ),
    "svi_rpl_theme2": (
        "CDC SVI Theme 2 (Household Characteristics) percentile ranking (proportion [0, 1]).",
        "proportion [0, 1]",
    ),
    "svi_rpl_theme3": (
        "CDC SVI Theme 3 (Racial & Ethnic Minority Status) percentile ranking (proportion [0, 1]).",
        "proportion [0, 1]",
    ),
    "svi_rpl_theme4": (
        "CDC SVI Theme 4 (Housing Type & Transportation) percentile ranking (proportion [0, 1]).",
        "proportion [0, 1]",
    ),
    "pdb_self_response_rate_cen_2020": (
        "Census Planning Database 2020 decennial self-response rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "pdb_pct_rural_pop_cen_2020": (
        "Census Planning Database 2020 decennial rural population share "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "self_response_rate_acs_20_24": (
        "Census Planning Database 2020-2024 ACS self-response rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "mail_return_rate_cen_2010": (
        "Census Planning Database 2010 decennial mail return rate (percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    "bls_unemployment_rate": (
        "BLS Local Area Unemployment Statistics annual unemployment rate "
        "(percentage points [0, 100]).",
        "percentage points [0, 100]",
    ),
    # Wave 2 high-scrutiny finance, CVR, scope, and nullable-boolean fields.
    "election_share_of_county_budget": (
        "Harmonized election expenditure divided by complete Census ALFIN county direct "
        "general expenditure (proportion [0, 1]; NULL when ALFIN code 89 stub check fails "
        "or municipal authority splits apply).",
        "proportion [0, 1]",
    ),
    "alfin_total_direct_exp_usd": (
        "Census Annual Survey of State and Local Government Finances (ALFIN) county total "
        "direct expenditure denominator (USD).",
        "USD",
    ),
    "alfin_code89_general_gov_usd": (
        "Census ALFIN county general-government expenditure (item code 89) completeness "
        "guardrail denominator (USD).",
        "USD",
    ),
    "cvr_ballot_contest_evaluations": (
        "Total Cast Vote Record contest-level ballot evaluations aggregated across contests "
        "(apportioned count; NOT unique voter turnout; emitted once per canonical (Year, cd_geoid) "
        "on metric_name='cvr_forensics_only').",
        "count (may be fractional)",
    ),
    "cvr_undervotes": (
        "Cast Vote Record contest-level undervote evaluations (apportioned count; NULL when source "
        "reports inseparable combined residual votes such as NYC/Dominion).",
        "count (may be fractional)",
    ),
    "cvr_overvotes": (
        "Cast Vote Record contest-level overvote evaluations (apportioned count; NULL when source "
        "reports inseparable combined residual votes such as NYC/Dominion).",
        "count (may be fractional)",
    ),
    "hall_vbm_adopted_flag": (
        "California Voter's Choice Act (VCA) all-mail adoption indicator (boolean; TRUE/FALSE "
        "strictly within California study scope and NULL for all non-CA states).",
        "boolean",
    ),
    "is_active_congress_boundary": (
        "Indicates whether the election Year falls within the active biennial election cycle "
        "of this congressional district map (boolean).",
        "boolean",
    ),
    "geo_vintage": (
        "County geography vintage tag distinguishing legacy 2020 CT counties ('2020_legacy') "
        "from 2022+ CT Planning Regions and modern counties ('2022_modern').",
        "category/code",
    ),
    "large_missing_jurisdiction_metrics": (
        "Semicolon-delimited sorted list of state_rates metrics where a single missing or "
        "unmatched jurisdiction accounts for >= 5% of state voters (NULL when none).",
        "text/code",
    ),
    "material_rejection_flag": (
        "Nullable indicator that documented mail+provisional ballot rejections meet or exceed "
        "the presidential victory margin (boolean; TRUE when total or known rejections >= "
        "margin, FALSE only when both rejection modes reported and total < margin, NULL else).",
        "boolean",
    ),
    "negative_residual_flag": (
        "Nullable indicator that presidential residual vote count is negative "
        "(boolean; NULL when residual_vote_count is NULL).",
        "boolean",
    ),
    "residual_vote_outlier_flag": (
        "Nullable indicator that |residual_vote_rate| > 0.05 or turnout_tot == 0 with "
        "positive presidential votes (boolean; NULL when inputs are unavailable).",
        "boolean",
    ),
    "excess_purge_anomaly_flag": (
        "Nullable indicator that observed 2-year EAVS purge rate exceeds 2.0x biennial "
        "compounded expected natural churn rate r * (2 - r) (boolean; NULL when inputs are "
        "unavailable).",
        "boolean",
    ),
    "cps_hur_achen_raked_flag": (
        "Nullable indicator that CPS November Voting Supplement estimates were Hur-Achen "
        "raked to official turnout (boolean; NULL when CPS estimates are absent).",
        "boolean",
    ),
    "ecological_fallacy_guard_flag": (
        "Indicates that county-level self-reported voter race (SVRA) is absent on this row "
        "and demographic comparisons rely on ecological covariates (boolean).",
        "boolean",
    ),
    "eavs_active_registration_rate_exceeds_one_flag": (
        "Nullable indicator that EAVS active registration rate exceeds 1.0 "
        "(boolean; NULL when active registration rate is NULL).",
        "boolean",
    ),
    "uocava_rate_exceeds_one_flag": (
        "Nullable indicator that any state-year UOCAVA rate exceeds 1.0 "
        "(boolean; NULL when all UOCAVA rates are NULL or quarantined).",
        "boolean",
    ),
    "sdr_rate_exceeds_one_flag": (
        "Nullable indicator that any state-year same-day registration share exceeds 1.0 "
        "(boolean; NULL when all SDR shares are NULL).",
        "boolean",
    ),
    "hybrid_only_paperless_dre": (
        "Nullable indicator that a jurisdiction uses paperless DREs only in hybrid/accessible "
        "configuration rather than as primary voting equipment (boolean; NULL when unmatched).",
        "boolean",
    ),
    "election_year": (
        "Federal general election year associated with the record or pre-election incident "
        "window (year).",
        "year",
    ),
    # Shared core EAVS & completeness columns across marts.
    "eavs_jurisdiction_count": (
        "Count of EAVS reporting jurisdictions aggregated into this row.",
        "count",
    ),
    "eavs_county_count": (
        "Count of distinct 2022+ county/equivalent FIPS codes represented in this state-year.",
        "count",
    ),
    "is_partial_county_reporting": (
        "True when a county row has incomplete within-county jurisdiction reporting or belongs "
        "to a state-year with dropped municipalities (dropped_muni_voter_share > 0).",
        "boolean",
    ),
    "dropped_muni_voter_share": (
        "State-year share of registered/turnout voter weight excluded from the county spine "
        "due to null county_fips_2022 (e.g., multi-county MCDs).",
        "proportion [0, 1]",
    ),
    "county_rollup_completeness_tier": (
        "County aggregation completeness tier: complete, partial_intra_county, "
        "partial_dropped_mcds_minor (< 5%), or partial_dropped_mcds_material (>= 5%).",
        "category/code",
    ),
    "has_upstream_errata_flag": (
        "True when this county-year (or state-year) intersects a documented raw EAC workbook "
        "defect in eavs/assets/upstream_errata.csv; raw L1 counts stay retained while affected "
        "derived metrics are masked to NULL in owning marts.",
        "boolean",
    ),
    "eavs_turnout_tot": ("Total ballots cast reported in EAVS Section F.", "count"),
    "eavs_turnout_ed": ("Election-Day in-person ballots cast reported in EAVS Section F.", "count"),
    "eavs_turnout_ev": ("Early in-person ballots cast reported in EAVS Section F.", "count"),
    "eavs_turnout_mail": ("Mail/absentee ballots cast reported in EAVS Section F.", "count"),
    "eavs_regist_tot": ("Total registered voters (active + inactive) in EAVS Section A.", "count"),
    "eavs_regist_actv": ("Active registered voters reported in EAVS Section A.", "count"),
    "eavs_regist_inctv": ("Inactive registered voters reported in EAVS Section A.", "count"),
    "eavs_remov_tot": ("Total voter registrations removed in EAVS Section A12.", "count"),
    "eavs_remov_moved": ("Voters removed for moving out of jurisdiction (EAVS A12b).", "count"),
    "eavs_remov_death": ("Voters removed due to death (EAVS A12c).", "count"),
    "eavs_remov_convic_a12d": (
        "Voters removed due to felony conviction (EAVS A12d; distinct from A12e non-voting).",
        "count",
    ),
    "eavs_mail_trans_tot": (
        "Domestic mail/absentee ballots transmitted to voters (EAVS Section C).",
        "count",
    ),
    "eavs_mail_ret": ("Domestic mail/absentee ballots returned by voters (EAVS C1b).", "count"),
    "eavs_mail_count": ("Domestic mail/absentee ballots counted (EAVS 2024 C8a).", "count"),
    "eavs_mail_rej_late": (
        "Mail/absentee ballots rejected for missing the receipt deadline (EAVS 2024 C9b).",
        "count",
    ),
    "eavs_mail_rej_novotersign": (
        "Mail/absentee ballots rejected for missing voter signature (EAVS 2024 C9c).",
        "count",
    ),
    "eavs_mail_rej_nomatchsign": (
        "Mail/absentee ballots rejected for non-matching signature (EAVS 2024 C9e).",
        "count",
    ),
    "eavs_mail_cure_tot": (
        "Mail/absentee ballots flagged with a curable defect and offered cure (EAVS 2024 C7a).",
        "count",
    ),
    "eavs_mail_cure_count": (
        "Defective mail/absentee ballots successfully cured and counted (EAVS 2024 C7b).",
        "count",
    ),
    "eavs_mail_cure_rej": (
        "Defective mail/absentee ballots offered cure but ultimately rejected (EAVS 2024 C7c).",
        "count",
    ),
    "eavs_prov_rej": ("Provisional ballots rejected (EAVS Section E).", "count"),
    "eavs_pworker_tot": ("Total poll workers serving in EAVS Section D.", "count"),
    "eavs_pworker_new": ("Newly recruited first-time poll workers (EAVS 2022+).", "count"),
    "eavs_dropbox_tot": ("Ballot drop boxes deployed (EAVS 2022+).", "count"),
    "eavs_mail_ret_dropbox_tot": (
        "Mail/absentee ballots returned via ballot drop boxes (EAVS 2022+).",
        "count",
    ),
    "ers_rucc_2023": (
        "USDA ERS 2023 Rural-Urban Continuum Code (1=most metro to 9=most rural; Year >= 2020).",
        "category/code",
    ),
    "ers_uic_2024": (
        "USDA ERS 2024 Urban Influence Code (1 to 12; Year >= 2020).",
        "category/code",
    ),
    "ers_rural_flag": (
        "True when ers_rucc_2023 >= 4 (non-metro county; NULL before Year=2020).",
        "boolean",
    ),
    # Mart 1: Turnout, Benchmarks, UOCAVA, SDR
    "eavs_regist_jurisdiction_coverage_share": (
        "Share of state-year EAVS jurisdictions reporting non-null regist_tot.",
        "proportion [0, 1]",
    ),
    "eavs_turnout_jurisdiction_coverage_share": (
        "Share of state-year EAVS jurisdictions reporting non-null turnout_tot.",
        "proportion [0, 1]",
    ),
    "eavs_is_pre2020_ungated_sum": (
        "True for Year < 2020 cycles where state sums are ungated raw totals without state_rates.",
        "boolean",
    ),
    "eavs_regist_all_zero_flag": (
        "True when eavs_regist_tot == 0 despite eavs_jurisdiction_count > 0 (catches EAC v2.0 "
        "literal-zero missing registration in NY/NH 2006 even when coverage_share == 1.0; note "
        "2006|ND has no statutory voter registration, distinct from literal-zero missingness).",
        "boolean",
    ),
    "eavs_turnout_rate_registered": (
        "Coverage-gated statewide turnout divided by registered voters (from state_rates; 2020+).",
        "proportion [0, 1]",
    ),
    "eavs_turnout_rate_coverage_share": (
        "Voter-weighted matched-coverage share supporting eavs_turnout_rate_registered.",
        "proportion [0, 1]",
    ),
    "eavs_turnout_rate_cvap": (
        "Coverage-gated statewide turnout divided by ACS 1-year CVAP (from state_rates; 2020+).",
        "proportion [0, 1]",
    ),
    "eavs_turnout_rate_cvap_coverage_share": (
        "Voter-weighted matched-coverage share supporting eavs_turnout_rate_cvap.",
        "proportion [0, 1]",
    ),
    "uf_vap": (
        "UF Election Lab voting-age population estimate for the state-year.",
        "count",
    ),
    "uf_total_ballots_counted": (
        "UF Election Lab total ballots counted in the federal general election.",
        "count",
    ),
    "uf_highest_office_votes": (
        "UF Election Lab votes cast for the highest office on the ballot.",
        "count",
    ),
    "uf_vep_turnout_rate": (
        "UF Election Lab total-ballots turnout rate divided by voting-eligible population (VEP).",
        "proportion [0, 1]",
    ),
    "uf_vap_turnout_rate": (
        "UF Election Lab total-ballots turnout rate divided by voting-age population (VAP).",
        "proportion [0, 1]",
    ),
    "uf_ineligible_felons_total": (
        "UF Election Lab estimate of citizens ineligible to vote due to felony convictions.",
        "count",
    ),
    "eavs_vs_uf_ballots_ratio": (
        "Ratio of EAVS total ballots cast to UF Election Lab total ballots counted.",
        "ratio",
    ),
    "eavs_cvap_vs_uf_vep_turnout_gap": (
        "Signed difference: eavs_turnout_rate_cvap minus uf_vep_turnout_rate.",
        "signed proportion [-1, 1]",
    ),
    "mit_epi_index": (
        "MIT Elections Performance Index (EPI) composite state election-administration score.",
        "index",
    ),
    "mit_epi_release_year": (
        "Publication/release year of the MIT EPI indicator snapshot.",
        "year",
    ),
    "fec_pres_total_votes": (
        "FEC certified statewide presidential general-election votes.",
        "count",
    ),
    "fec_senate_total_votes": (
        "FEC certified statewide U.S. Senate general-election votes.",
        "count",
    ),
    "fec_house_total_votes": (
        "FEC certified statewide U.S. House general-election votes.",
        "count",
    ),
    "fec_highest_office_votes": (
        "FEC highest-office statewide vote total (Presidential, Senate, or House; midterm House "
        "totals may undercount ballots when districts are uncontested or governor races lead).",
        "count",
    ),
    "fec_highest_office_kind": (
        "Highest federal office supplying fec_highest_office_votes ('pres', 'sen', or 'house'; "
        "NULL when FEC highest-office total is absent).",
        "category/code",
    ),
    "eavs_vs_fec_highest_office_ratio": (
        "Ratio of EAVS total ballots cast to FEC highest-office statewide votes.",
        "ratio",
    ),
    "medsl_pres_total_votes": ("MEDSL statewide general-election presidential votes.", "count"),
    "medsl_pres_residual_votes": (
        "MEDSL statewide presidential residual votes (turnout minus presidential votes; sparse "
        "before 2016, populated only where state MEDSL returns include total ballots cast).",
        "count",
    ),
    "medsl_pres_residual_vote_rate": (
        "MEDSL county-matched presidential residual vote rate (signed proportion; raw unbounded, "
        "matching residual_vote_rate).",
        "signed proportion",
    ),
    "medsl_senate_total_votes": ("MEDSL statewide general-election U.S. Senate votes.", "count"),
    "medsl_senate_residual_votes": (
        "MEDSL statewide U.S. Senate residual votes.",
        "count",
    ),
    "medsl_senate_residual_vote_rate": (
        "MEDSL statewide U.S. Senate residual vote rate (signed proportion).",
        "signed proportion",
    ),
    "medsl_county_matched_jurisdictions": (
        "Count of EAVS jurisdictions matched to MEDSL county presidential returns in state-year.",
        "count",
    ),
    "medsl_county_pres_total_votes": (
        "Sum of MEDSL county presidential votes across matched jurisdictions.",
        "count",
    ),
    "eavs_vs_medsl_county_ratio": (
        "Ratio of EAVS statewide turnout to summed MEDSL county presidential votes.",
        "ratio",
    ),
    "felony_disenfranchised_total": (
        "Sentencing Project estimate of total citizens disenfranchised due to felony convictions.",
        "count",
    ),
    "felony_disenfranchisement_category": (
        "Sentencing Project statutory felony disenfranchisement restriction tier.",
        "category/code",
    ),
    "felony_disenfranchised_black": (
        "Sentencing Project estimate of Black citizens disenfranchised by felony laws.",
        "count",
    ),
    "felony_disenfranchised_latino": (
        "Sentencing Project estimate of Latino citizens disenfranchised by felony laws.",
        "count",
    ),
    "fvap_pevs_national_uocava_records": (
        "National FVAP PEVS voter-survey respondent record total (survey_* scopes only; "
        "non-additive across states).",
        "count",
    ),
    "fvap_pevs_series_count": (
        "Count of distinct FVAP PEVS national survey series present for the cycle "
        "(non-additive across states).",
        "count",
    ),
    "fvap_pevs_state_leo_jurisdictions": (
        "State-level count of administrative LEO jurisdictions reported in FVAP PEVS.",
        "count",
    ),
    "eavs_uocava_trans_tot": (
        "Coverage-gated statewide UOCAVA ballots transmitted (NULL on AL 2024 quarantine).",
        "count",
    ),
    "eavs_uocava_retrn_tot": (
        "Coverage-gated statewide UOCAVA ballots returned (NULL on AL 2024 quarantine).",
        "count",
    ),
    "eavs_uocava_count_tot": (
        "Coverage-gated statewide UOCAVA ballots counted (NULL on AL 2024 quarantine).",
        "count",
    ),
    "eavs_uocava_rej_tot": (
        "Coverage-gated statewide UOCAVA ballots rejected (NULL on AL 2024 quarantine).",
        "count",
    ),
    "eavs_uocava_rejection_rate": (
        "Statewide matched UOCAVA ballots rejected divided by returned.",
        "proportion [0, 1]",
    ),
    "eavs_uocava_late_rejection_share": (
        "Share of rejected UOCAVA ballots rejected for late receipt.",
        "proportion [0, 1]",
    ),
    "eavs_uocava_signature_rejection_share": (
        "Share of rejected UOCAVA ballots rejected for signature issues.",
        "proportion [0, 1]",
    ),
    "eavs_fpca_rejection_rate": (
        "Statewide matched Federal Post Card Application (FPCA) rejection rate.",
        "proportion [0, 1]",
    ),
    "eavs_uocava_structural_quarantine_flag": (
        "True when statewide UOCAVA records are quarantined (e.g., AL 2024 domestic mail dup).",
        "boolean",
    ),
    "eavs_uocava_rate_exceeds_one_flag": (
        "True when any raw state-year UOCAVA return/count ratio exceeds 1.0 (NULL if all NA).",
        "boolean",
    ),
    "eavs_uocava_cross_item_anomaly_count": (
        "Count of jurisdiction-level UOCAVA cross-item anomalies detected in the state-year.",
        "count",
    ),
    "eavs_sdr_tot": (
        "Coverage-gated statewide same-day voter registrations (EAVS 2020+).",
        "count",
    ),
    "eavs_sdr_share_of_turnout": (
        "Statewide matched same-day registrations divided by total turnout.",
        "proportion [0, 1]",
    ),
    "eavs_sdr_non_election_day_share": (
        "Statewide matched early-voting/non-Election-Day SDR divided by total SDR (independent "
        "denominator; may not sum with eavs_sdr_election_day_share to 1.0).",
        "proportion [0, 1]",
    ),
    "eavs_sdr_rate_exceeds_one_flag": (
        "True when any state-year SDR share exceeds 1.0 (NULL when all SDR shares are NULL).",
        "boolean",
    ),
    "has_state_rates": (
        "True when Core EAVS coverage-gated state_rates row exists for this (Year, State_Abbr).",
        "boolean",
    ),
    "sources_attached_count": (
        "Per-row count (0 to 7) of external source families (UF VEP, MIT EPI, FEC, MEDSL state, "
        "MEDSL county, Sentencing Project, FVAP PEVS) with non-null data attached to this row.",
        "count",
    ),
    # Mart 2: Mail Rejection, Curing, Funnel, USPS
    "eavs_mail_return_rate": (
        "County pairwise strict-binomial domestic mail return rate (mail_ret / mail_trans_tot).",
        "proportion [0, 1]",
    ),
    "eavs_mail_rejection_rate": (
        "County pairwise strict-binomial mail rejection rate (mail_rej_tot / mail_ret; masked "
        "to NULL on mail-funnel conservation violations or registered mail-swap errata).",
        "proportion [0, 1]",
    ),
    "eavs_mail_cure_success_rate": (
        "County pairwise mail cure success rate (mail_cure_count / mail_cure_tot; exact alias "
        "of eavs_mail_cure_rate).",
        "proportion [0, 1]",
    ),
    "eavs_mail_cure_rejection_rate": (
        "County pairwise mail cure rejection rate (mail_cure_rej / mail_cure_tot; Year >= 2024).",
        "proportion [0, 1]",
    ),
    "eavs_mail_cure_rate": (
        "County pairwise mail cure success rate (exact alias of eavs_mail_cure_success_rate).",
        "proportion [0, 1]",
    ),
    "eavs_cured_share_of_returned_mail": (
        "County pairwise cured mail ballots divided by returned mail ballots (Year >= 2022).",
        "proportion [0, 1]",
    ),
    "state_mail_cure_success_rate": (
        "State-year matched-coverage mail cure success benchmark repeated on counties (2024+).",
        "proportion [0, 1]",
    ),
    "state_mail_cure_rejection_rate": (
        "State-year matched-coverage mail cure rejection benchmark repeated on counties (2024+).",
        "proportion [0, 1]",
    ),
    "state_cured_share_of_returned_mail": (
        "State-year matched-coverage cured share of returned mail repeated on counties (2022+).",
        "proportion [0, 1]",
    ),
    "state_mail_cure_share_sum_exceeds_one_flag": (
        "True when state-year cure success + rejection shares exceed 1.0.",
        "boolean",
    ),
    "eavs_unreturned_mail_count": (
        "Unreturned domestic mail ballots (eavs_mail_trans_tot - eavs_mail_ret; masked to NULL "
        "when mail-funnel conservation fails or on registered mail-swap errata).",
        "count",
    ),
    "eavs_unreturned_mail_rate": (
        "Complement of county mail return rate (1 - eavs_mail_return_rate).",
        "proportion [0, 1]",
    ),
    "state_admin_mail_sent": (
        "State administrative portal mail/absentee ballots sent/issued (NULL if unobserved).",
        "count",
    ),
    "state_admin_mail_returned": (
        "State administrative portal mail/absentee ballots returned (NULL if unobserved).",
        "count",
    ),
    "state_admin_mail_accepted": (
        "State administrative portal mail/absentee ballots accepted/counted.",
        "count",
    ),
    "state_admin_mail_rejected": (
        "State administrative portal mail/absentee ballots rejected.",
        "count",
    ),
    "state_admin_mail_cured": (
        "State administrative portal defective mail ballots cured.",
        "count",
    ),
    "state_admin_mail_rejection_rate": (
        "State administrative mail rejection rate (rejected / returned, fallback sent).",
        "proportion [0, 1]",
    ),
    "state_admin_mail_cure_success_rate": (
        "State administrative cure success rate (cured / (cured + rejected)).",
        "proportion [0, 1]",
    ),
    "state_admin_mail_source": (
        "Source identifier for attached state administrative mail detail (e.g., ca_votecal).",
        "category/code",
    ),
    "has_state_admin_mail_detail": (
        "True iff a state administrative mail source matched AND at least one numeric mail "
        "detail column is non-null.",
        "boolean",
    ),
    "usps_spm_avg_days_to_deliver": (
        "USPS SPM county-rollup mean delivery transit time in calendar days (paired with "
        "usps_spm_election_mail_days_mean from late-risk table).",
        "days",
    ),
    "usps_spm_zcta3_count": (
        "Count of 3-digit ZCTA3 prefixes bridged into the county USPS SPM estimate.",
        "count",
    ),
    "usps_spm_bridged_flag": (
        "True when USPS SPM delivery metrics were attached via county rollup or ZCTA3 bridge.",
        "boolean",
    ),
    "estimated_unreturned_plus_rejected_mail": (
        "Sum of unreturned + rejected domestic mail ballots (requires non-null unreturned and "
        "eavs_mail_rej_tot, <= eavs_mail_trans_tot, and clean mail-funnel conservation).",
        "count",
    ),
    "lost_votes_understate_caveat_flag": (
        "Meredith et al. (2024) caveat flag: True when positive mail activity exists alongside "
        "non-null estimated_unreturned_plus_rejected_mail; NULL when that estimate is NULL.",
        "boolean",
    ),
    "mail_funnel_channel": (
        "Selected 7-state mail lifecycle channel (preferring domestic_mail over combined).",
        "category/code",
    ),
    "mail_funnel_requested_count": ("7-state funnel Stage 1 requested mail ballots.", "count"),
    "mail_funnel_sent_count": ("7-state funnel Stage 2/3 mailed or issued ballots.", "count"),
    "mail_funnel_returned_count": ("7-state funnel Stage 4 returned mail ballots.", "count"),
    "mail_funnel_accepted_count": ("7-state funnel Stage 7 counted mail ballots.", "count"),
    "mail_funnel_rejected_late_count": (
        "7-state funnel mail ballots rejected as arriving after deadline.",
        "count",
    ),
    "mail_funnel_cured_count": (
        "7-state funnel Stage 6/6a cured or substituted mail ballots.",
        "count",
    ),
    "mail_funnel_unreturned_rate": (
        "7-state funnel unreturned mail rate (masked to NULL when "
        "mail_funnel_accepted_gt_returned_flag is True).",
        "proportion [0, 1]",
    ),
    "mail_funnel_late_rejection_rate": (
        "7-state funnel postal-late rejection share of returned ballots (masked to NULL when "
        "mail_funnel_accepted_gt_returned_flag is True).",
        "proportion [0, 1]",
    ),
    "usps_spm_election_mail_days_mean": (
        "Late-risk model mean USPS SPM Election Mail transit time in days (paired with "
        "usps_spm_avg_days_to_deliver).",
        "days",
    ),
    "usps_mod_has_sdc_or_mpfr": (
        "Kleene three-valued OR of usps_sdc_active_flag and usps_mpfr_lpc_affected_flag "
        "(True if either True; False only if both False; NULL if indeterminate).",
        "boolean",
    ),
    "postal_delay_risk_tier": (
        "Categorical postal-delay risk tier from mail lifecycle late-risk table.",
        "category/code",
    ),
    "usps_sdc_active_flag": (
        "True when a USPS Sorting and Delivery Center (SDC) affects the county in this cycle.",
        "boolean",
    ),
    "usps_mpfr_lpc_affected_flag": (
        "True when a USPS Mail Processing Facility Review (MPFR/LPC) affects the county.",
        "boolean",
    ),
    "usps_suspended_po_count": (
        "Count of suspended or emergency-closed USPS post offices overlapping the county.",
        "count",
    ),
    "noaa_ev_storm_exposure_tier": (
        "Early-voting-window NOAA storm exposure tier from mail late-risk model.",
        "category/code",
    ),
    "mail_late_risk_kill_gate_passed": (
        "True when LOSO cross-validation kill gate permits emitting mail_predicted_late_rate.",
        "boolean",
    ),
    "mail_predicted_late_rate": (
        "Model-predicted postal-late mail ballot rejection rate (NULL unless "
        "mail_late_risk_kill_gate_passed is True).",
        "proportion [0, 1]",
    ),
    "usps_rto_gt50mi_share": (
        "Share of county residences routed > 50 miles to a USPS hub post-RTO (Year >= 2026).",
        "proportion [0, 1]",
    ),
    "usps_rto_majority_gt50mi_flag": (
        "True when > 50% of county residences route > 50 miles post-RTO (Year >= 2026).",
        "boolean",
    ),
    "usps_rto_mean_hub_distance_miles": (
        "Residential-weighted mean distance in miles to USPS hub post-RTO (Year >= 2026).",
        "miles",
    ),
    "usps_rto_imb_probe_stratum": (
        "Intelligent Mail Barcode (IMb) probe sampling stratum (Year >= 2026).",
        "category/code",
    ),
    "lif_mail_cure_flag": (
        "State Law-in-Force indicator: statutory mail-ballot cure process on Election Day.",
        "boolean",
    ),
    "lif_mail_receipt_deadline_kind": (
        "State Law-in-Force mail-ballot receipt deadline category (e.g., election_day/postmark).",
        "category/code",
    ),
    "lif_all_mail_voting_flag": (
        "State Law-in-Force indicator: universal all-mail general election.",
        "boolean",
    ),
    "lif_mail_excuse_required_flag": (
        "State Law-in-Force indicator: excuse required to vote absentee by mail.",
        "boolean",
    ),
    # Mart 3: List Maintenance, Policy & Churn Detectors
    "eavs_a12e_verified_not_a12d": (
        "True iff eavs_remov_novote_a12e IS NOT NULL OR eavs_remov_convic_a12d IS NOT NULL "
        "(tracks separate reporting of A12e non-voting or A12d felony removals).",
        "boolean",
    ),
    "eavs_confnotc_tot": ("Total NVRA confirmation notices sent (EAVS 2024 A10a).", "count"),
    "eavs_confnotc_udeliv": (
        "NVRA confirmation notices returned undeliverable (EAVS 2024 A10e).",
        "count",
    ),
    "eavs_confnotc_unret": (
        "NVRA confirmation notices unreturned with no response (EAVS 2024 A10f).",
        "count",
    ),
    "eavs_confnotc_nochange": (
        "NVRA confirmation notices returned confirming no address change (EAVS 2024 A10b).",
        "count",
    ),
    "eavs_confnotc_update": (
        "NVRA confirmation notices returned updating address (EAVS 2024+ only).",
        "count",
    ),
    "eavs_confnotc_rate_of_registered": (
        "County strict-binomial NVRA confirmation notices divided by registered voters (masked "
        "on IL Section A-E swap / registration-drop errata).",
        "proportion [0, 1]",
    ),
    "eavs_confnotc_unreturned_share": (
        "County share of confirmation notices unreturned.",
        "proportion [0, 1]",
    ),
    "eavs_confnotc_undeliverable_share": (
        "County share of confirmation notices returned undeliverable.",
        "proportion [0, 1]",
    ),
    "eavs_confnotc_update_share": (
        "County share of confirmation notices resulting in address update (Year >= 2024).",
        "proportion [0, 1]",
    ),
    "eavs_confnotc_nochange_share": (
        "County share of confirmation notices confirming unchanged registration.",
        "proportion [0, 1]",
    ),
    "eavs_active_share_of_registered": (
        "County strict-binomial active share of registered voters (masked on IL errata).",
        "proportion [0, 1]",
    ),
    "state_confnotc_rate_exceeds_one_flag": (
        "True when state_confnotc_rate_of_registered > 1.0 (cumulative 2-year notices).",
        "boolean",
    ),
    "state_confnotc_unreturned_share": (
        "State-year matched-coverage share of confirmation notices unreturned (2020+).",
        "proportion [0, 1]",
    ),
    "state_confnotc_undeliverable_share": (
        "State-year matched-coverage share of confirmation notices undeliverable (2020+).",
        "proportion [0, 1]",
    ),
    "state_confnotc_update_share": (
        "State-year matched-coverage share of confirmation notices updated (2024+).",
        "proportion [0, 1]",
    ),
    "state_confnotc_nochange_share": (
        "State-year matched-coverage share of confirmation notices unchanged (2020+).",
        "proportion [0, 1]",
    ),
    "state_confnotc_share_sum_exceeds_one_flag": (
        "True when state confirmation-notice outcome shares sum above 1.0.",
        "boolean",
    ),
    "state_confnotc_top_reason_key": (
        "Most frequent confirmation-notice trigger reason key in the state-year (2024+).",
        "category/code",
    ),
    "state_confnotc_top_reason_share": (
        "Share of state-year confirmation notices attributed to state_confnotc_top_reason_key.",
        "proportion [0, 1]",
    ),
    "eavs_a12e_nonvoting_removal_rate": (
        "County strict-binomial A12e non-voting removal rate (remov_novote / regist_tot; "
        "masked on IL Section A-E swap / registration-drop errata).",
        "proportion [0, 1]",
    ),
    "eric_member_election_day": (
        "True when the state was an ERIC member on Election Day of this cycle.",
        "boolean",
    ),
    "eric_member_intercycle": (
        "Inter-cycle ERIC membership trajectory (full_cycle_member, joined_mid_cycle, "
        "rejoined_mid_cycle, exited_mid_cycle, or non_member).",
        "category/code",
    ),
    "covi_final_score": (
        "Cost of Voting Index (COVI) state-year composite score (lower = easier access).",
        "index",
    ),
    "covi_final_rank": ("Cost of Voting Index (COVI) ordinal state rank (1 = easiest).", "rank"),
    "covi_2022_irt": (
        "COVI 2022 Item Response Theory (IRT) latent voting-cost score.",
        "index",
    ),
    "sdi_democracy_mcmc": ("State Democracy Index 2.0 MCMC latent democracy score.", "index"),
    "sdi_democracy_additive": (
        "State Democracy Index 2.0 additive composite democracy score.",
        "index",
    ),
    "jloffredo_ncsl_bill_count": (
        "State-year count of NCSL election-policy bills tracked in jloffredo dataset.",
        "count",
    ),
    "jloffredo_ncsl_enacted_count": (
        "State-year count of enacted NCSL election-policy bills in jloffredo dataset.",
        "count",
    ),
    "jloffredo_vrl_bill_count": (
        "State-year count of Voting Rights Lab bills tracked in jloffredo dataset.",
        "count",
    ),
    "jloffredo_vrl_expansive_count": (
        "State-year count of Voting Rights Lab expansive voting bills.",
        "count",
    ),
    "jloffredo_vrl_restrictive_count": (
        "State-year count of Voting Rights Lab restrictive voting bills.",
        "count",
    ),
    "legiscan_election_bills_count": (
        "State-cycle count of election-related bills from LegiScan (biennial mapped to even yr).",
        "count",
    ),
    "legiscan_enacted_election_bills": (
        "State-cycle count of enacted election-related bills from LegiScan.",
        "count",
    ),
    "openstates_election_bill_count": (
        "State-year count of election-related bills ingested from OpenStates.",
        "count",
    ),
    "state_nvra_removals_total": (
        "County-level total NVRA removals reported by state administrative portals.",
        "count",
    ),
    "state_nvra_inactive_purge": (
        "County-level inactive-voter purge count reported by state administrative portals.",
        "count",
    ),
    "state_nvra_removals_statewide": (
        "Statewide total NVRA removals (kept separate from county counts to avoid broadcast).",
        "count",
    ),
    "state_nvra_geo_level": (
        "Geographic reporting level of attached state NVRA removal records (county/state).",
        "category/code",
    ),
    "state_nvra_source": (
        "Source portal identifier for attached state NVRA removal records.",
        "category/code",
    ),
    "expected_migration_outflow_count": (
        "Expected 1-year annual adult domestic out-migration count for the county "
        "(may be fractional).",
        "count (may be fractional)",
    ),
    "expected_adult_deaths_count": (
        "Expected 1-year annual adult mortality count for the county (may be fractional).",
        "count (may be fractional)",
    ),
    "expected_natural_churn_count": (
        "1-year annual Census-CVAP expected natural demographic churn benchmark (migration + "
        "deaths; may be fractional; biennial mart_3 purge comparisons scale r * (2 - r) onto "
        "matched EAVS registered voters).",
        "count (may be fractional)",
    ),
    "expected_natural_churn_rate": (
        "1-year annual ceiling expected natural churn rate (NOT comparable directly to 2-year "
        "730.5-day compounded sentinel_expected_churn_rate = 1 - (1 - r)^2, ~1.92x annual).",
        "proportion [0, 1]",
    ),
    "churn_components_complete": (
        "True when both migration outflow and adult mortality inputs are populated.",
        "boolean",
    ),
    "purge_vs_expected_churn_ratio": (
        "Observed 2-year EAVS purge rate (eavs_purge_rate_tot) divided by 2-year compounded "
        "expected churn rate r * (2 - r) on matched registered-voter denominators (masked on "
        "documented Section A-E errata).",
        "ratio",
    ),
    "excess_removals_above_churn": (
        "Signed difference on matched registered-voter denominators: matched_remov_tot minus "
        "matched_regist_tot * r * (2 - r) (sign-consistent with purge_vs_expected_churn_ratio > "
        "1.0; masked on documented Section A-E errata).",
        "count (signed)",
    ),
    "sentinel_expected_churn_rate": (
        "2-year (730.5-day) compounded expected churn rate 1 - (1 - r)^2 (~1.92x annual "
        "expected_natural_churn_rate; masked on IL errata).",
        "proportion [0, 1]",
    ),
    "sentinel_eb_posterior_churn_rate": (
        "Empirical-Bayes posterior voter-roll churn rate over the sentinel window (masked on IL "
        "errata).",
        "proportion [0, 1]",
    ),
    "sentinel_churn_anomaly_z": (
        "Standardized z-score of observed vs. expected voter-roll churn (masked on IL errata).",
        "z-score",
    ),
    "sentinel_nmf_residual": (
        "Non-negative matrix factorization (NMF) reconstruction residual for roll churn "
        "(masked on IL errata).",
        "index",
    ),
    "sentinel_churn_anomaly_flag": (
        "Nullable sentinel churn anomaly indicator (strictly NULL whenever "
        "sentinel_churn_anomaly_z is NULL or on IL errata).",
        "boolean",
    ),
    "sentinel_data_source_tier": (
        "Data-source tier backing the sentinel churn estimate.",
        "category/code",
    ),
    "sentinel_eric_status": (
        "ERIC membership status tag recorded inside the sentinel churn panel.",
        "category/code",
    ),
    "sentinel_interval_days": (
        "Sentinel observation window in days: exact elapsed days between "
        "sentinel_snapshot_t0_date and sentinel_snapshot_t1_date on sentinel_roll_panel rows, "
        "or the imputed 730.5-day biennial cycle window on eavs_a12_national rows where "
        "snapshot dates are NULL.",
        "days",
    ),
    "sentinel_snapshot_t0_date": (
        "Baseline snapshot ISO date (t0) for sentinel voter-roll churn window.",
        "date string",
    ),
    "sentinel_snapshot_t1_date": (
        "Comparison snapshot ISO date (t1) for sentinel voter-roll churn window.",
        "date string",
    ),
    "sentinel_black_vs_white_removal_gap_pp": (
        "Signed Black-minus-White voter removal rate gap in percentage points (self-reported "
        "or BIRDIE-validated only).",
        "percentage points (signed)",
    ),
    "sentinel_hisp_vs_white_removal_gap_pp": (
        "Signed Hispanic-minus-White voter removal rate gap in percentage points (self-reported "
        "or BIRDIE-validated only).",
        "percentage points (signed)",
    ),
    "sentinel_race_disparity_source": (
        "Provenance/gate status for racial removal gaps (self_reported, birdie_validated, or "
        "suppressed_kill_gate).",
        "category/code",
    ),
    "sentinel_source_license": (
        "Source license identifier for sentinel voter-roll churn records.",
        "category/code",
    ),
    "lif_voter_identification_tier": (
        "State Law-in-Force Election-Day voter ID strictness tier.",
        "category/code",
    ),
    "lif_same_day_registration_flag": (
        "State Law-in-Force indicator: Election-Day same-day registration available.",
        "boolean",
    ),
    "lif_automatic_registration_flag": (
        "State Law-in-Force indicator: automatic voter registration (AVR) enacted.",
        "boolean",
    ),
    "lif_pre_election_judicial_events_count": (
        "Count of pre-election judicial events affecting state election rules (post-election "
        "filings excluded).",
        "count",
    ),
    "lif_pre_election_scotus_shadow_orders_count": (
        "Count of pre-election SCOTUS shadow-docket orders affecting state election rules.",
        "count",
    ),
    "lif_pre_election_dd_emergency_count": (
        "Count of pre-election emergency election-rule filings (Democracy Docket tracker).",
        "count",
    ),
    "jansa_dori_score": (
        "Jansa et al. state voter-registration restrictiveness/accessibility index (2004-2024, "
        "50 states excluding DC).",
        "index",
    ),
    "eric_panel_active_registered": (
        "County active registered voters from ERIC-exit multistate panel (FL/MD/CO county only).",
        "count",
    ),
    "eric_panel_removed_total": (
        "County total removed voters from ERIC-exit multistate panel (FL/MD/CO county only).",
        "count",
    ),
    "eric_panel_eric_membership_status": (
        "ERIC membership status reported in ERIC-exit multistate panel.",
        "category/code",
    ),
    "has_policy_survey": (
        "True when Core EAVS policy_survey row exists for this (Year, State_Abbr) (2008+).",
        "boolean",
    ),
    "has_jansa_dori": (
        "True when Jansa DORI score exists for this (Year, State_Abbr) (2004-2024, non-DC).",
        "boolean",
    ),
    # Mart 4: Polling Access, Wait Telemetry, SPAE, CES, GHCN, LODES
    "eavs_dropbox_mail_return_share": (
        "County pairwise share of returned mail ballots deposited via drop boxes (2022+).",
        "proportion [0, 1]",
    ),
    "eavs_dropboxes_per_100k_registered": (
        "County pairwise drop boxes per 100,000 registered voters (2022+).",
        "drop boxes per 100k registered",
    ),
    "state_dropbox_mail_return_share": (
        "State-year matched-coverage drop-box share of returned mail repeated on counties (2022+).",
        "proportion [0, 1]",
    ),
    "state_dropboxes_per_100k_registered": (
        "State-year matched-coverage drop boxes per 100k registered repeated on counties (2022+).",
        "drop boxes per 100k registered",
    ),
    "eavs_new_pollworker_share": (
        "County pairwise share of poll workers who are newly recruited (2022+).",
        "proportion [0, 1]",
    ),
    "eavs_voters_per_pollworker": (
        "In-person ballots (turnout_ed + turnout_ev, requiring explicit -88/-77 sentinel when "
        "either sibling mode is NULL and strictly positive total > 0, never falling back to "
        "all-mail turnout_tot) divided by poll workers; masks pworker_tot < 1.0, TX 2012 "
        "pollplace-into-turnout swaps, statewide pworker_tot literal-zero cycles, all-mail/low "
        "in-person regimes (< 2% in-person share), Section D/F errata rows, and outliers > 5,000 "
        "when pworker_tot <= 5.",
        "voters/pollworker",
    ),
    "publici_state_site_count": (
        "State-year total polling places from PublicI 2012-2020 panel (repeated on counties).",
        "count",
    ),
    "publici_state_precinct_count": (
        "State-year total precincts from PublicI 2012-2020 panel (repeated on counties).",
        "count",
    ),
    "registry_polling_site_count": (
        "County count of polling sites in the 50-feed national registry (Year >= 2024).",
        "count",
    ),
    "registry_dropbox_count": (
        "County count of ballot drop-box sites in the 50-feed national registry (Year >= 2024).",
        "count",
    ),
    "registry_early_vote_site_count": (
        "County count of early-voting/vote-center sites in the national registry (Year >= 2024).",
        "count",
    ),
    "registry_ada_accessible_share": (
        "Mean share of county national-registry sites marked ADA accessible (Year >= 2024).",
        "proportion [0, 1]",
    ),
    "pdf_dropbox_site_count": (
        "County count of drop-box locations extracted from FL/MD official PDFs.",
        "count",
    ),
    "pdf_ev_site_count": (
        "County count of early-voting sites extracted from FL official PDFs.",
        "count",
    ),
    "spae_state_wait_mean_minutes": (
        "MIT SPAE statewide mean reported polling-place wait time in minutes.",
        "minutes",
    ),
    "spae_state_wait_over_30m_share": (
        "MIT SPAE statewide share of in-person voters waiting > 30 minutes.",
        "proportion [0, 1]",
    ),
    "spae_state_polling_difficult_share": (
        "MIT SPAE statewide share reporting difficulty finding their polling place.",
        "proportion [0, 1]",
    ),
    "spae_state_reg_problem_rate": (
        "MIT SPAE statewide share reporting voter-registration problems at the polls.",
        "proportion [0, 1]",
    ),
    "spae_state_confidence_own_share": (
        "MIT SPAE statewide share confident their own ballot was counted accurately.",
        "proportion [0, 1]",
    ),
    "spae_county_unweighted_n": (
        "Unweighted MIT SPAE respondent count mapped to county via HUD ZIP crosswalk "
        "(preserved even when < 10 while county point estimates are suppressed).",
        "count",
    ),
    "spae_county_wait_mean_minutes": (
        "MIT SPAE county mean wait time in minutes (suppressed to NULL when "
        "spae_county_unweighted_n < 10).",
        "minutes",
    ),
    "spae_county_wait_over_30m_share": (
        "MIT SPAE county share waiting > 30 minutes (NULL when spae_county_unweighted_n < 10).",
        "proportion [0, 1]",
    ),
    "spae_county_polling_difficult_share": (
        "MIT SPAE county share reporting polling-place difficulty (NULL when "
        "spae_county_unweighted_n < 10).",
        "proportion [0, 1]",
    ),
    "spae_county_equipment_problem_rate": (
        "MIT SPAE county share reporting voting-equipment problems (NULL when "
        "spae_county_unweighted_n < 10).",
        "proportion [0, 1]",
    ),
    "ces_county_unweighted_n": (
        "Unweighted Cumulative CES respondent count in the county-year.",
        "count",
    ),
    "ces_county_vv_turnout_rate": (
        "Cumulative CES county voter-file-validated turnout rate.",
        "proportion [0, 1]",
    ),
    "ces_county_self_turnout_rate": (
        "Cumulative CES county self-reported turnout rate (WARNING: social-desirability "
        "over-reporting bias; median ~99.7% vs ~55.4% validated ces_county_vv_turnout_rate).",
        "proportion [0, 1]",
    ),
    "ces_county_mode_mail_share": (
        "Cumulative CES county share of voters casting ballots by mail/absentee.",
        "proportion [0, 1]",
    ),
    "ces_state_vv_turnout_rate": (
        "Cumulative CES statewide voter-file-validated turnout rate.",
        "proportion [0, 1]",
    ),
    "ces_state_mode_mail_share": (
        "Cumulative CES statewide share of voters casting ballots by mail/absentee.",
        "proportion [0, 1]",
    ),
    "ghcn_ed_station_count": (
        "Count of NOAA GHCN weather stations reporting Election-Day observations in county.",
        "count",
    ),
    "ghcn_ed_prcp_mean_mm": (
        "Mean Election-Day precipitation across county GHCN stations (millimeters).",
        "mm",
    ),
    "ghcn_ed_rain_any_flag": (
        "True when mean Election-Day precipitation > 0 mm (NULL if observation/stations absent).",
        "boolean",
    ),
    "ghcn_ed_heavy_rain_flag": (
        "True when heavy Election-Day rain threshold is met (NULL if observation/stations absent).",
        "boolean",
    ),
    "ghcn_ed_snow_mean_mm": (
        "Mean Election-Day snowfall across county GHCN stations (millimeters).",
        "mm",
    ),
    "ghcn_ed_tmax_mean_c": (
        "Mean Election-Day daily maximum temperature across county GHCN stations (deg C).",
        "degrees Celsius",
    ),
    "ghcn_ed_tmin_mean_c": (
        "Mean Election-Day daily minimum temperature across county GHCN stations (deg C).",
        "degrees Celsius",
    ),
    "ghcn_ed_freeze_flag": (
        "True when Election-Day minimum temperature <= 0 C (NULL if observation/stations absent).",
        "boolean",
    ),
    "ghcn_ev_prcp_mean_daily_mm": (
        "Mean daily precipitation over the county early-voting window (millimeters).",
        "mm",
    ),
    "ghcn_ev_rainy_day_share": (
        "Share of early-voting days with measurable precipitation in county.",
        "proportion [0, 1]",
    ),
    "ghcn_ev_snow_day_share": (
        "Share of early-voting days with measurable snowfall in county.",
        "proportion [0, 1]",
    ),
    "lodes_rac_total_jobs": (
        "Census LODES 8 resident-area jobs (masked if rac_year != wac_year). "
        "Static latest-vintage cross-sectional covariate (look-ahead when lodes_od_year > Year).",
        "count",
    ),
    "lodes_wac_total_jobs": (
        "Census LODES 8 workplace-area jobs. Static latest-vintage cross-sectional covariate "
        "(look-ahead when lodes_od_year > Year).",
        "count",
    ),
    "lodes_jobs_to_resident_workers_ratio": (
        "Ratio of LODES workplace jobs to resident workers (masked if rac_year != wac_year). "
        "Static latest-vintage cross-sectional covariate (look-ahead when lodes_od_year > Year).",
        "ratio",
    ),
    "lodes_res_cross_county_commute_share": (
        "Share of resident workers commuting to another county. Static latest-vintage "
        "cross-sectional covariate (look-ahead when lodes_od_year > Year).",
        "proportion [0, 1]",
    ),
    "lodes_res_out_of_state_commute_share": (
        "Share of resident workers commuting out of state. Static latest-vintage "
        "cross-sectional covariate (look-ahead when lodes_od_year > Year).",
        "proportion [0, 1]",
    ),
    "lodes_work_cross_county_inflow_share": (
        "Share of workplace jobs held by workers commuting from another county. Static "
        "latest-vintage cross-sectional covariate (look-ahead when lodes_od_year > Year).",
        "proportion [0, 1]",
    ),
    "polling_wait_minutes_live_p90": (
        "90th-percentile continuous live polling-place wait time in minutes (NULL on "
        "non-continuous/coded telemetry).",
        "minutes",
    ),
    "polling_wait_minutes_live_mean": (
        "Mean continuous live polling-place wait time in minutes (NULL on "
        "non-continuous/coded telemetry).",
        "minutes",
    ),
    "mrp_wait_minutes_mean": (
        "Multilevel regression and poststratification (MRP) modeled county polling-place wait "
        "time in minutes (NULL unless mrp_kill_gate_passed is True).",
        "minutes",
    ),
    "polling_wait_live_site_count": (
        "Count of polling sites reporting live wait telemetry in the county-year.",
        "count",
    ),
    "polling_wait_coded_gt60min_share": (
        "Share of live telemetry reports falling in coded > 60-minute interval.",
        "proportion [0, 1]",
    ),
    "polling_wait_telemetry_scale_type": (
        "Measurement scale of attached live wait telemetry (continuous, coded interval, or mixed).",
        "category/code",
    ),
    "consolidation_load_spike_gt100pct": (
        "True when polling-site consolidation increased voter load per site by > 100%.",
        "boolean",
    ),
    "distance_jump_gt025mi": (
        "True when mean polling-site catchment radius jumped by > 0.25 miles.",
        "boolean",
    ),
    "catchment_radius_jump_miles": (
        "Inter-cycle change in estimated polling-site catchment radius (miles).",
        "miles",
    ),
    "consolidation_shock_source": (
        "Data source backing polling-place consolidation shock metrics (publici_2012_2020 "
        "strictly gated to Year <= 2020).",
        "category/code",
    ),
    "density_calibrated_site_load": (
        "Population-density-calibrated voters per polling site.",
        "voters/site",
    ),
    "vote_center_indicator": (
        "True when county operates consolidated vote centers.",
        "boolean",
    ),
    "ces_geo_bridged_ct_flag": (
        "True when Connecticut legacy county CES/shock rows were bridged onto 2022+ PRs.",
        "boolean",
    ),
    "mrp_kill_gate_passed": (
        "True when MRP wait-time model passed cross-validation kill gate.",
        "boolean",
    ),
    "wait_model_mode": (
        "Wait-time reporting mode (mrp_validated, descriptive_shock_and_telemetry_only, "
        "or telemetry_only).",
        "category/code",
    ),
    "chen_2016_wait_min_ebayes": (
        "Chen et al. (2016) empirical-Bayes mean Election-Day smartphone wait time in minutes "
        "(Year == 2016, non-CT-PR only; masked to NULL when chen_2016_wait_n < 30).",
        "polling-wait-minutes",
    ),
    "chen_2016_wait_racial_gap_ebayes": (
        "Chen et al. (2016) empirical-Bayes Black minus White smartphone wait-time gap in minutes "
        "(Year == 2016, non-CT-PR only; masked to NULL when chen_2016_wait_n < 30; exercise "
        "caution for small minority subgroup samples).",
        "signed minutes (Black minus White)",
    ),
    "chen_2016_wait_n": (
        "Chen et al. (2016) smartphone-ping sample size in county (Year == 2016, non-CT-PR only; "
        "preserved even when EB wait metrics are masked on chen_2016_wait_n < 30).",
        "count",
    ),
    "tenex_hourly_telemetry_available_flag": (
        "True when Tenex ElectionLink hourly check-in telemetry exists (Year in {2024, 2026}).",
        "boolean",
    ),
    "tenex_ed_checkins_total": (
        "Tenex ElectionLink Election-Day check-ins sum (early-vote-only counties remain NULL).",
        "count",
    ),
    "nc_polling_site_count": (
        "Count of deduplicated North Carolina polling sites in the county-cycle (2020-2026).",
        "count",
    ),
    "nc_polling_site_exit_rate_next_cycle": (
        "Forward-looking t -> t+2 share of North Carolina polling sites absent in the next "
        "cycle (including 2024 -> 2026 pre-election registry exit; NOT contemporaneous).",
        "proportion [0, 1]",
    ),
    "has_chen_2016_wait_times": (
        "True when Chen et al. (2016) smartphone wait times attach (Year == 2016, non-CT-PR; "
        "chen_2016_wait_min_ebayes and chen_2016_wait_racial_gap_ebayes remain NULL when "
        "chen_2016_wait_n < 30).",
        "boolean",
    ),
    # Mart 5: Tech, Audits, EAC VVSG/VSTL, RLA
    "eavs_in_person_turnout": (
        "Coverage-gated statewide in-person ballots cast (turnout_ed + turnout_ev; 2020+).",
        "count",
    ),
    "eavs_in_person_voters_per_pollworker": (
        "Coverage-gated statewide in-person ballots divided by poll workers (2020+).",
        "voters/pollworker",
    ),
    "eavs_paperless_dre_jurisdictions": (
        "State-year count of EAVS jurisdictions reporting drenovvpat_use > 0 (NULL before 2008).",
        "count",
    ),
    "eavs_paperless_dre_voter_share": (
        "Coverage-gated voter-weighted share in paperless DRE jurisdictions (2020+).",
        "proportion [0, 1]",
    ),
    "eavs_epb_jurisdictions": (
        "State-year count of EAVS jurisdictions reporting epb_use > 0 (NULL before 2024).",
        "count",
    ),
    "eavs_epb_voter_share": (
        "Coverage-gated voter-weighted share in electronic poll-book jurisdictions (2024+).",
        "proportion [0, 1]",
    ),
    "eavs_pworker_recruit_difficult_jurisdiction_share": (
        "Share of responding jurisdictions reporting poll-worker recruitment difficulty (2020+).",
        "proportion [0, 1]",
    ),
    "eavs_pworker_recruit_difficult_voter_share": (
        "Voter-weighted share reporting poll-worker recruitment difficulty (2020+).",
        "proportion [0, 1]",
    ),
    "eavs_pworker_recruit_response_share": (
        "Share of jurisdictions responding to EAVS poll-worker recruitment Likert item (2020+).",
        "proportion [0, 1]",
    ),
    "vv_jurisdiction_count": (
        "Count of Verified Voting jurisdictions matched in state-year.",
        "count",
    ),
    "vv_paperless_dre_count": (
        "Count of Verified Voting jurisdictions with any paperless DRE deployment.",
        "count",
    ),
    "vv_standalone_paperless_dre_count": (
        "Count of Verified Voting jurisdictions using standalone paperless DREs.",
        "count",
    ),
    "vv_hybrid_paperless_dre_count": (
        "Count of Verified Voting jurisdictions using hybrid/accessible paperless DREs.",
        "count",
    ),
    "vv_all_mail_count": (
        "Count of Verified Voting all-mail jurisdictions in state-year.",
        "count",
    ),
    "vv_has_audit_law": ("True when state statute mandates post-election audits.", "boolean"),
    "vv_has_rla": (
        "True when state statute authorizes or mandates risk-limiting audits.",
        "boolean",
    ),
    "vv_audit_is_binding": (
        "True when audit outcomes can affect official certification.",
        "boolean",
    ),
    "vv_all_ballots_audited": ("True when audit scope covers all ballots cast.", "boolean"),
    "vv_audit_main_text": (
        "Verified Voting summary description of the state's post-election audit statute.",
        "text/code",
    ),
    "eac_certified_systems_total": (
        "National count of active EAC-certified voting systems in this cycle (non-additive).",
        "count",
    ),
    "eac_vvsg_2_0_systems_total": (
        "National count of active EAC VVSG 2.0-certified systems (0 across 2004-2024 is "
        "historically accurate; first VVSG 2.0 certifications occurred July 2025).",
        "count",
    ),
    "eac_accredited_vstls_total": (
        "National count of accredited EAC Voting System Test Laboratories (non-additive).",
        "count",
    ),
    "eac_state_vstls_count": (
        "Count of accredited EAC VSTLs physically located in this state.",
        "count",
    ),
    "fedreg_eac_notice_count": (
        "National count of Federal Register EAC notices published in this year (non-additive).",
        "count",
    ),
    "state_rla_contests_audited": (
        "Count of contests audited in state RLA/post-election audit logs.",
        "count",
    ),
    "state_rla_batches_or_precincts_audited": (
        "Count of batches or precincts audited in state RLA/post-election audit logs.",
        "count",
    ),
    "state_rla_total_abs_variance": (
        "Total absolute ballot-count variance observed across audited batches/precincts.",
        "count",
    ),
    "state_rla_source": (
        "Source state audit portal identifier (e.g., co_rla, ri_rla, ga_rla, nc_rla, nm_rla).",
        "category/code",
    ),
    "has_state_rla_audit_data": (
        "True iff state_rla_source is populated for this state-year.",
        "boolean",
    ),
    # Mart 6: Governance, Finance, Shocks
    "mohr_total_expenditure": (
        "Total county election administration expenditure from Mohr et al. (USD).",
        "USD",
    ),
    "mohr_cost_per_registered_voter": (
        "Mohr et al. election expenditure per registered voter (USD/voter).",
        "USD/voter",
    ),
    "mohr_cost_per_ballot": (
        "Mohr et al. election expenditure per ballot cast (USD/ballot; masks partial counties "
        "< 80% coverage, registered EAVS turnout errata rows such as 2014 AL and 2006 NJ, "
        "values <= 0, or > $500/ballot).",
        "USD/ballot",
    ),
    "ctcl_grant_per_capita": (
        "Legacy 2020 CTCL COVID-19 Response Grant amount per capita (USD/capita; Year=2020 only).",
        "USD/capita",
    ),
    "ctcl_received_grant": (
        "True when county received a legacy 2020 CTCL COVID-19 grant (Year=2020 only).",
        "boolean",
    ),
    "hava_state_award_count": (
        "Count of USAspending HAVA federal grant awards to state in cycle.",
        "count",
    ),
    "hava_state_total_award_amount": (
        "Total USAspending HAVA federal grant award dollars to state in cycle (USD).",
        "USD",
    ),
    "hava_state_covid_cares_amount": (
        "USAspending HAVA CARES Act COVID-19 supplemental award dollars to state (USD).",
        "USD",
    ),
    "ca_sco_total_election_expenditure": (
        "California State Controller's Office county election expenditure (USD).",
        "USD",
    ),
    "ca_sco_expenditure_per_capita": (
        "California SCO county election expenditure per capita (USD/capita).",
        "USD/capita",
    ),
    "ferrer_clerk_turnover": (
        "Nullable indicator (0 or 1) that an elected county clerk turned over during the 2-year "
        "inter-election window {Y-1, Y} mapped onto EAVS cycle Y via ((yr + 1) // 2) * 2.",
        "binary indicator (0/1)",
    ),
    "ferrer_clerk_party": (
        "Party affiliation of county clerk from Ferrer local election officials panel.",
        "category/code",
    ),
    "ferrer_has_incumbent": (
        "True when an incumbent clerk appeared in the Ferrer inter-election window {Y-1, Y}.",
        "boolean",
    ),
    "lde_contest_count": (
        "Local Elections Database (LDE) count of local contests in county-year.",
        "count",
    ),
    "lde_contested_share": (
        "LDE share of local contests with more than one candidate.",
        "proportion [0, 1]",
    ),
    "lde_incumbent_turnover_rate": (
        "LDE share of local contests exhibiting incumbent turnover.",
        "proportion [0, 1]",
    ),
    "bpc_state_job_posting_count": (
        "BPC deduplicated election-official job postings count for state-year.",
        "count",
    ),
    "bpc_state_mean_salary": (
        "BPC state-year mean election-official salary (USD/year; computed from non-duplicate "
        "postings with 0 < salary_mean <= $500,000, excluding $0 and hourly-multiplier typos).",
        "USD",
    ),
    "hall_vca_first_year": (
        "First general-election year of California Voter's Choice Act (VCA) adoption (NULL "
        "outside California).",
        "year",
    ),
    "voteview_mean_nominate_dim1": (
        "Mean DW-NOMINATE dimension-1 ideology score of state congressional delegation [-1, 1].",
        "index",
    ),
    "voteview_sd_nominate_dim1": (
        "Within-state standard deviation of DW-NOMINATE dimension-1 ideology scores.",
        "index",
    ),
    "voteview_dem_share": (
        "Democratic share of state congressional delegation (Voteview).",
        "proportion [0, 1]",
    ),
    "voteview_rep_share": (
        "Republican share of state congressional delegation (Voteview).",
        "proportion [0, 1]",
    ),
    "fema_disaster_count": (
        "Distinct OpenFEMA pre-election county disaster declarations (tribal 000 excluded).",
        "count",
    ),
    "fema_has_pre_election_dr": (
        "True when fema_disaster_count > 0 for the county-year (tribal 000 excluded).",
        "boolean",
    ),
    "fema_state_has_tribal_decl": (
        "True when any tribal non-county (000) OpenFEMA declaration occurred in state-year.",
        "boolean",
    ),
    "noaa_storm_event_count": (
        "Count of NOAA Storm Events recorded in the county pre-election window.",
        "count",
    ),
    "noaa_election_day_event_count": (
        "Count of NOAA Storm Events occurring on Election Day in the county.",
        "count",
    ),
    "noaa_severe_storm_event_count": (
        "Count of severe NOAA Storm Events recorded in the county pre-election window.",
        "count",
    ),
    "noaa_damage_property_usd": (
        "Estimated property damage from county NOAA Storm Events (USD).",
        "USD",
    ),
    "evic_jurisdiction_size_tier": (
        "EVIC official registration size tier (0_5k, 5k_25k, 25k_100k, over_100k).",
        "category/code",
    ),
    "alarm_cd2020_n_districts": (
        "State congressional district count in ALARM 2020 enacted-map simulations (2020+).",
        "count",
    ),
    "alarm_cd2020_enacted_e_dem": (
        "Expected Democratic seats under 2020 enacted congressional map (ALARM).",
        "expected seats (continuous)",
    ),
    "alarm_cd2020_sim_e_dem_mean": (
        "Mean expected Democratic seats across ALARM simulated redistricting ensemble.",
        "expected seats (continuous)",
    ),
    "alarm_cd2020_enacted_egap": (
        "Efficiency gap of 2020 enacted congressional map (ALARM signed proportion).",
        "signed proportion [-1, 1]",
    ),
    "alarm_cd2020_sim_egap_mean": (
        "Mean efficiency gap across ALARM simulated redistricting ensemble.",
        "signed proportion [-1, 1]",
    ),
    "alarm_cd2020_enacted_pbias": (
        "Partisan bias of 2020 enacted congressional map (ALARM signed proportion).",
        "signed proportion [-1, 1]",
    ),
    "alarm_cd2020_sim_pbias_mean": (
        "Mean partisan bias across ALARM simulated redistricting ensemble.",
        "signed proportion [-1, 1]",
    ),
    "alarm_cd2020_enacted_county_splits": (
        "Count of split counties in 2020 enacted congressional map (ALARM).",
        "count",
    ),
    "alarm_cd2020_sim_county_splits_mean": (
        "Mean count of split counties across ALARM simulated redistricting ensemble.",
        "mean count (continuous)",
    ),
    "state_cf_txn_count": (
        "State-year campaign-finance contribution transaction count (CO TRACER / NY Socrata).",
        "count",
    ),
    "state_cf_total_dollars": (
        "State-year campaign-finance contribution total dollars (USD; CO TRACER / NY Socrata).",
        "USD",
    ),
    "state_cf_small_txn_count_le200": (
        "Count of individual <= $200 contribution transactions (NOT deduplicated unique donors).",
        "count",
    ),
    "state_cf_small_txn_dollars_le200": (
        "Dollar sum of individual <= $200 contribution transactions (USD).",
        "USD",
    ),
    "state_cf_source": (
        "State campaign-finance disclosure portal (co_tracer or ny_socrata).",
        "category/code",
    ),
    "election_spend_capital_usd": (
        "Harmonized county election administration capital expenditure (signed USD; may be "
        "negative for prior-year GAAP capital credit adjustments).",
        "USD (signed)",
    ),
    "election_spend_debt_usd": (
        "Harmonized county election administration debt-service expenditure in USD "
        "(separate from operating and capital totals).",
        "USD",
    ),
    "state_admin_mail_channel": (
        "State administrative mail-ballot reporting channel/pipeline scope code.",
        "category/code",
    ),
    "state_admin_mail_conservation_bad_flag": (
        "True when state administrative mail-ballot funnel components violate conservation bounds.",
        "boolean",
    ),
    "state_confnotc_reasons_accounted_share": (
        "Sum of reported statewide NVRA confirmation-notice reason shares relative to "
        "confnotc_tot (may exceed 1.0 when counties report overlapping reason categories).",
        "ratio >= 0 (may exceed 1.0)",
    ),
    "mohr_reporting_jurisdiction_count": (
        "Count of reporting jurisdictions with non-null total_expenditure aggregated into this "
        "county-year Mohr et al. finance row (NULL when mohr_total_expenditure is NULL).",
        "count",
    ),
    "mohr_is_partial_county": (
        "True when matched Mohr et al. county-year ballots_cast or registered_voters "
        "coverage is < 80% vs EAVS (nulling unit costs when True).",
        "boolean",
    ),
    "county_cvap_5yr_vintage": (
        "ACS 5-year county CVAP release vintage label attached to this row (e.g., 2020-2024).",
        "text/code",
    ),
    "svi_vintage_year": (
        "CDC/ATSDR Social Vulnerability Index (SVI) release vintage year attached to this row.",
        "year",
    ),
    "election_spend_total_usd": (
        "Harmonized county total election expenditure (operating + capital; USD).",
        "USD",
    ),
    "election_spend_per_reg_voter_usd": (
        "Harmonized total election expenditure divided by eavs_regist_tot (USD/voter); masked "
        "to NULL whenever is_headline_comparable is False or dropped_muni_voter_share > 0.05.",
        "USD/voter",
    ),
    "cycle4_operating_spend_per_active_voter": (
        "4-year rolling cycle operating election spend per active registered voter (USD/voter).",
        "USD/voter",
    ),
    "cycle4_total_spend_per_active_voter": (
        "4-year rolling cycle total election spend per active registered voter (USD/voter).",
        "USD/voter",
    ),
    "coa_scope_grade": (
        "Chart-of-accounts scope grade (e.g., election_only vs general_admin_proxy).",
        "category/code",
    ),
    "spend_basis": (
        "Fiscal accounting basis of harmonized election spend (e.g., actual_expenditure).",
        "category/code",
    ),
    "is_headline_comparable": (
        "True for election_only comparable budgets; forced False when election_spend_total_usd "
        "< $500 or election_spend_per_reg_voter_usd < $0.25.",
        "boolean",
    ),
    "finance_harmonized_source": (
        "Preferred underlying source system supplying harmonized county election budgets.",
        "category/code",
    ),
    "alfin_survey_kind": (
        "Census ALFIN survey vintage/kind (census_of_govs vs annual_sample).",
        "category/code",
    ),
    "vendor_ceiling_award_usd": (
        "Contract ceiling / maximum award amount from vendor portals (USD; distinct from cash).",
        "USD",
    ),
    "vendor_canonical_count": (
        "Count of distinct canonical election vendors observed in county-year checkbook.",
        "count",
    ),
    "coa_authority_tier": (
        "Local election finance authority tier (e.g., county_plus_muni_twp_total).",
        "category/code",
    ),
    "chicago_boec_vendor_cash_usd": (
        "Chicago Board of Election Commissioners separate vendor cash disbursements (USD).",
        "USD",
    ),
    "liberty_vote_rebrand_flag": (
        "True for post-rebrand Liberty Vote vendor payments (strictly gated to Year >= 2025).",
        "boolean",
    ),
    "irs990_election_grants_count": (
        "Count of verified local/county government election-office IRS 990 grants in cycle.",
        "count",
    ),
    # Mart 7: Equity, Disability, Tribal, Litigation
    "is_self_reported_race_state": (
        "True for statutory self-reported voter-race states "
        "(AL, FL, LA, NC, SC; modeled WA UWED excluded).",
        "boolean",
    ),
    "svra_black_share": (
        "Self-reported voter registration share identifying as Black "
        "(non-null only in SVRA states).",
        "proportion [0, 1]",
    ),
    "svra_hispanic_share": (
        "Self-reported voter registration share identifying as Hispanic.",
        "proportion [0, 1]",
    ),
    "svra_white_share": (
        "Self-reported voter registration share identifying as White.",
        "proportion [0, 1]",
    ),
    "svra_asian_share": (
        "Self-reported voter registration share identifying as Asian.",
        "proportion [0, 1]",
    ),
    "svra_source": (
        "Source portal for county self-reported voter race anchors (NULL when absent).",
        "category/code",
    ),
    "svi_rpl_theme1_ses": (
        "CDC SVI Theme 1 (Socioeconomic Status) county percentile ranking (2020+).",
        "proportion [0, 1]",
    ),
    "svi_rpl_theme3_minority": (
        "CDC SVI Theme 3 (Racial/Ethnic Minority Status) county percentile ranking (2020+).",
        "proportion [0, 1]",
    ),
    "acs_b18101_adult_disability_rate": (
        "ACS B18101 adult (18+) disability share (2020+; exact alias of "
        "acs_s1810_adult_disability_share when definitions match).",
        "proportion [0, 1]",
    ),
    "acs_b18101_senior_65plus_disability_rate": (
        "ACS B18101 senior (65+) disability share (2020+).",
        "proportion [0, 1]",
    ),
    "acs_s1810_adult_disability_share": (
        "ACS S1810 adult (18+) disability share (2020+; exact alias of "
        "acs_b18101_adult_disability_rate when definitions match).",
        "proportion [0, 1]",
    ),
    "acs_s1810_ambulatory_18plus_share": (
        "ACS S1810 adult (18+) ambulatory difficulty share (2020+).",
        "proportion [0, 1]",
    ),
    "acs_s1810_vision_18plus_share": (
        "ACS S1810 adult (18+) vision difficulty share (2020+).",
        "proportion [0, 1]",
    ),
    "acs_mobility_rate_1yr": (
        "ACS 1-year residential mobility rate (moved in past year; 2020+).",
        "proportion [0, 1]",
    ),
    "acs_broadband_any_share": (
        "ACS share of households with any broadband internet subscription (2020+).",
        "proportion [0, 1]",
    ),
    "acs_no_internet_share": (
        "ACS share of households with no internet access (2020+).",
        "proportion [0, 1]",
    ),
    "acs_adult_18plus_lep_share": (
        "ACS share of adults (18+) with limited English proficiency (2020+).",
        "proportion [0, 1]",
    ),
    "cps_raked_turnout_rate": (
        "Hur-Achen raked CPS November Supplement overall state-year turnout rate.",
        "proportion [0, 1]",
    ),
    "cps_raked_disability_turnout_rate": (
        "Hur-Achen raked CPS state-year turnout rate among voters with disabilities.",
        "proportion [0, 1]",
    ),
    "cps_raked_nondisability_turnout_rate": (
        "Hur-Achen raked CPS state-year turnout rate among voters without disabilities.",
        "proportion [0, 1]",
    ),
    "cps_raked_disability_turnout_gap": (
        "Signed Hur-Achen raked CPS disability minus non-disability turnout gap.",
        "signed proportion [-1, 1]",
    ),
    "has_aiannh_overlap": (
        "True when county overlaps a Census AIANNH tribal area (2020+; nullable).",
        "boolean",
    ),
    "aiannh_land_area_share": (
        "Share of county land area overlapping Census AIANNH tribal lands (2020+).",
        "proportion [0, 1]",
    ),
    "aian_cvap_share": (
        "Share of county CVAP identifying as American Indian/Alaska Native (2020-2024 CVAP "
        "Special Tabulation; gated to Year >= 2022 to avoid 4-year look-ahead on Year=2020).",
        "proportion [0, 1]",
    ),
    "aiannh_tract_cvap_share": (
        "Share of county CVAP residing in tracts overlapping AIANNH areas (2020-2024 CVAP "
        "Special Tabulation; gated to Year >= 2022 to avoid 4-year look-ahead on Year=2020).",
        "proportion [0, 1]",
    ),
    "tribal_total_cvap_est": (
        "Total county CVAP count from the 2020-2024 Tribal AIANNH CVAP Special Tabulation "
        "(gated to Year >= 2022 to avoid 4-year look-ahead on Year=2020).",
        "count",
    ),
    "pdb_low_response_score_pop_wtd": (
        "Census Planning Database population-weighted Low Response Score (0-100 index; 2020+).",
        "index",
    ),
    "pdb_med_hhd_inc": (
        "Census Planning Database ACS 2020-2024 median household income (USD; 2020+).",
        "USD",
    ),
    "bls_labor_force_count": (
        "BLS LAUS county civilian labor force count (preferring annual average M13).",
        "count",
    ),
    "state_vra_case_count": (
        "UMich VRA Section 2 litigation case count in state-year (state-level context repeated on "
        "county rows; non-summable across counties).",
        "count",
    ),
    "state_vra_plaintiff_success_count": (
        "UMich VRA Section 2 cases with plaintiff success in state-year (state-level context "
        "repeated on county rows; non-summable across counties).",
        "count",
    ),
    "state_vra_violation_found_count": (
        "UMich VRA Section 2 cases with judicial violation finding in state-year (state-level "
        "context repeated on county rows; non-summable across counties).",
        "count",
    ),
    "state_courtlistener_opinion_count": (
        "Count of CourtListener v4 election-law opinions in state-year (state-level context "
        "repeated on county rows; non-summable across counties).",
        "count",
    ),
    "state_courtlistener_published_opinion_count": (
        "Count of published CourtListener v4 election-law opinions in state-year (state-level "
        "context repeated on county rows; non-summable across counties).",
        "count",
    ),
    "tx_ssvr_share": (
        "Texas Spanish Surname Voter Registration share of registered voters (TX counties).",
        "proportion [0, 1]",
    ),
    "tx_ss_turnout_share": (
        "Texas Spanish Surname share of ballots cast in general election (TX counties).",
        "proportion [0, 1]",
    ),
    "urban_ed_n_leas": (
        "Urban Institute CCD count of local education agencies. Static latest-vintage "
        "cross-sectional covariate (look-ahead when urban_ed_data_year > Year on 2020/2022).",
        "count",
    ),
    "urban_ed_number_of_schools": (
        "Urban Institute CCD count of public schools. Static latest-vintage cross-sectional "
        "covariate (look-ahead when urban_ed_data_year > Year on 2020/2022).",
        "count",
    ),
    "urban_ed_ccd_total_enrollment": (
        "Urban Institute CCD total K-12 student enrollment. Static latest-vintage "
        "cross-sectional covariate (look-ahead when urban_ed_data_year > Year on 2020/2022).",
        "count",
    ),
    "urban_ed_saipe_child_poverty_rate": (
        "Urban Institute SAIPE child poverty rate. Static latest-vintage cross-sectional "
        "covariate (look-ahead when urban_ed_data_year > Year on 2020/2022).",
        "proportion [0, 1]",
    ),
    "urban_ed_locale_rural_share": (
        "Share of enrolled students in rural-locale schools. Static latest-vintage "
        "cross-sectional covariate (look-ahead when urban_ed_data_year > Year on 2020/2022).",
        "proportion [0, 1]",
    ),
    "urban_ed_locale_city_share": (
        "Share of enrolled students in city-locale schools. Static latest-vintage "
        "cross-sectional covariate (look-ahead when urban_ed_data_year > Year on 2020/2022).",
        "proportion [0, 1]",
    ),
    "state_felony_disenfranchised_black": (
        "Sentencing Project statewide Black felony-disenfranchised citizens (non-additive).",
        "count",
    ),
    "state_felony_disenfranchised_latino": (
        "Sentencing Project statewide Latino felony-disenfranchised citizens (non-additive).",
        "count",
    ),
    "vra_sec203_covered": (
        "True when county is covered under VRA Section 203 language-assistance mandate.",
        "boolean",
    ),
    "vra_sec203_language_count": (
        "Count of VRA Section 203 covered minority-language groups in county.",
        "count",
    ),
    "vra_sec203_determination_year": (
        "Census VRA Section 203 determination year governing coverage.",
        "year",
    ),
    "county_cvap_5yr_est": (
        "ACS 5-year county citizen voting-age population (CVAP) estimate.",
        "count",
    ),
    "county_cvap_5yr_moe": (
        "ACS 5-year county CVAP 90% margin of error.",
        "count",
    ),
    "county_cvap_high_moe_flag": (
        "True when county_cvap_5yr_moe / county_cvap_5yr_est > 0.20 "
        "(unreliable small-county CVAP).",
        "boolean",
    ),
    "county_cvap_suppression_reason": (
        "Reason county CVAP rate was suppressed (e.g., upstream_errata:VT_S_TOWN_FIPS_SHIFT).",
        "category/code",
    ),
    # Mart 8: CD Manski Rollups & CVR Forensics
    "cd_geoid": (
        "4-character congressional district GEOID (2-digit state FIPS + 2-digit CD; 00 at-large, "
        "98 DC delegate; 5 territory delegate districts excluded).",
        "FIPS/GEOID",
    ),
    "metric_name": (
        "Metric identifier carried by this long-format CD row (or cvr_forensics_only / "
        "cvr_state_summary for CVR rows).",
        "category/code",
    ),
    "aggregation_mode": (
        "District aggregation mode (rate_from_counts, bounded_rate, statewide_at_large, "
        "cvr_only, or state_fallback).",
        "category/code",
    ),
    "n_counties_total": (
        "Total counties overlapping this congressional district in the crosswalk.",
        "count",
    ),
    "n_unsplit_counties": (
        "Count of counties lying 100% inside this congressional district.",
        "count",
    ),
    "n_split_counties": (
        "Count of counties split across multiple congressional districts.",
        "count",
    ),
    "exact_share": (
        "Observed unsplit-county weight share in [0, 1]; < 0.50 forces "
        "requires_manski_bounds=True; intermediate [0.50, 1.0) has split counties so neither "
        "flag nor point_safe is set.",
        "proportion [0, 1]",
    ),
    "has_split_counties": (
        "True when one or more crosswalk counties cross this congressional district boundary.",
        "boolean",
    ),
    "requires_manski_bounds": (
        "True when exact_share < 0.50 or any crosswalk county is unobserved.",
        "boolean",
    ),
    "cd_metric_lower": (
        "Sharp Manski worst-case lower bound for metric_name on this congressional district "
        "(units depend on metric_name; non-additive across mixed metric_name rows).",
        "metric unit (rate/proportion or apportioned count; non-additive across metric_name)",
    ),
    "cd_metric_weighted_est": (
        "VAP/population-weighted point estimate for metric_name (masked to NULL whenever "
        "cd_denom_weighted_est < 10.0; units depend on metric_name and are non-additive across "
        "mixed metric_name rows).",
        "metric unit (rate/proportion or apportioned count; non-additive across metric_name)",
    ),
    "cd_metric_upper": (
        "Sharp Manski worst-case upper bound for metric_name on this congressional district "
        "(units depend on metric_name; non-additive across mixed metric_name rows).",
        "metric unit (rate/proportion or apportioned count; non-additive across metric_name)",
    ),
    "manski_bound_width": (
        "Width of the Manski identification interval (cd_metric_upper - cd_metric_lower; "
        "units depend on metric_name and are non-additive across mixed metric_name rows).",
        "metric unit (rate/proportion or apportioned count; non-additive across metric_name)",
    ),
    "cd_denom_weighted_est": (
        "Estimated weighted denominator mass supporting cd_metric_weighted_est.",
        "count (weighted denominator)",
    ),
    "cd_metric_point_safe": (
        "Exact point estimate populated strictly when has_split_counties is False and all "
        "crosswalk counties are observed (NULL in [0.50, 1.0) split band; units depend on "
        "metric_name and are non-additive across mixed metric_name rows).",
        "metric unit (rate/proportion or apportioned count; non-additive across metric_name)",
    ),
    "cvr_residual_votes": (
        "Exact Cast Vote Record residual votes across ALL contests (undervotes + overvotes; "
        "apportioned count; preserved even when non-separable under/overvotes are NULL).",
        "count (may be fractional)",
    ),
    "cvr_rcv_ballots_cast": (
        "CVR ballot evaluations restricted strictly to multi-round ranked-choice contests "
        "(is_rcv=True and rcv_rounds>1; apportioned count).",
        "count (may be fractional)",
    ),
    "cvr_rcv_exhausted_ballots": (
        "CVR exhausted ballots in multi-round ranked-choice contests (apportioned count).",
        "count (may be fractional)",
    ),
    "cvr_rcv_exhaustion_rate": (
        "Multi-round RCV exhausted ballots divided by cvr_rcv_ballots_cast.",
        "proportion [0, 1]",
    ),
    "cvr_observed_vap_share": (
        "Share of congressional-district VAP/population/land crosswalk weight covered by "
        "observed CVR-reporting counties in [0, 1] (NULL on non-CVR Manski rows).",
        "proportion [0, 1]",
    ),
    "cvr_residual_vote_rate": (
        "CVR residual votes divided by cvr_ballot_contest_evaluations (across ALL contests for "
        "all-contest sources, or top federal contests only for kuriwaki_2020; masked to NULL "
        "when cvr_observed_vap_share < 0.50 or cvr_ballot_contest_evaluations < 100; NOT "
        "comparable to single benchmark-contest residual vote rates). Filter by cvr_contest_scope "
        "(top_federal_only vs. all_contests vs. mixed) before comparing across districts or "
        "jurisdictions.",
        "proportion [0, 1]",
    ),
    "cvr_sources": (
        "Semicolon-delimited sorted CVR source stream tokens contributing to this row.",
        "text/code",
    ),
    "cvr_contest_scope": (
        "Contest coverage scope of attached CVR records: 'top_federal_only' (kuriwaki_2020), "
        "'all_contests' (ak_cvr, ga_cvr, clark_nv_cvr, nv_2026g_cvr, nyc_*, wi_dane_*, "
        "minneapolis_*), 'mixed' if combined, or NULL on non-CVR rows.",
        "category/code",
    ),
    "has_cvr_forensics": (
        "True on the single canonical row per (Year, cd_geoid) carrying CVR forensics.",
        "boolean",
    ),
    "is_retrojected_boundary": (
        "True when the election Year precedes the enactment cycle of this Congress map.",
        "boolean",
    ),
    "precinct_spine_join_level": (
        "Precinct-to-block spine attachment level (requires separate certified precinct-spine "
        "bundle; WARN_DRIFT/GATED rows are masked).",
        "category/code",
    ),
    "precinct_spine_canonical_count": (
        "Count of canonical precinct polygons linked to district (PASS spines only).",
        "count",
    ),
    "precinct_spine_geographic_votes": (
        "Total geographic-precinct votes linked to district (PASS spines only).",
        "count",
    ),
    "precinct_spine_nongeo_vote_share": (
        "Share of votes in non-geographic/administrative precincts (PASS spines only).",
        "proportion [0, 1]",
    ),
    "precinct_spine_block_vap_2020": (
        "Census 2020 block voting-age population matched on PASS precinct spines.",
        "count",
    ),
    "precinct_spine_das_small_area_share": (
        "Small-area DAS-noise exposure share on PASS precinct spines.",
        "proportion [0, 1]",
    ),
    "precinct_spine_qa_status": (
        "Precinct-spine QA certification status (PASS, WARN_DRIFT, or GATED).",
        "category/code",
    ),
    # --- VCU / New England / Sub-County Governance, Dimensions, MEDSL, Finance & Mart 9 ---
    "eavs_reporting_grain": (
        "Primary EAVS reporting-unit grain for the state or county container "
        "('county', 'municipality', 'county_and_board', 'statewide', or 'territory_statewide').",
        "category/code",
    ),
    "admin_authority_grain": (
        "Statutory local election administration authority grain ('county', 'municipality', "
        "'municipality_and_county', 'mixed', 'statewide', or 'territory_statewide').",
        "category/code",
    ),
    "has_county_election_admin": (
        "True when county governments participate in election administration (False for "
        "municipality-administered CT/MA/ME/NH/RI/VT/WI, statewide AK, and territories).",
        "boolean",
    ),
    "geo_reporting_grain": (
        "Underlying EAVS jurisdiction reporting grain rolled into this county container "
        "('county', 'municipality', 'county_and_board', 'statewide', or 'territory_statewide').",
        "category/code",
    ),
    "is_statistical_county_rollup": (
        "True when the county row is a statistical Census rollup of municipal/town EAVS "
        "reporters rather than a single county election board (CT, MA, ME, NH, RI, VT, WI).",
        "boolean",
    ),
    "excluded_errata_voter_share": (
        "Share of registered voters excluded before county aggregation due to single-municipality "
        "upstream EAVS errata (0.0 when no errata units were excluded).",
        "proportion [0, 1]",
    ),
    "medsl_blanks_folded_into_other_flag": (
        "True when upstream MIT MEDSL countypres folded blank/undervotes into OTHER/OTHER "
        "(e.g. 2020 MA and ME), masking spurious exact-zero residual votes and ratios.",
        "boolean",
    ),
    "eavs_pworker_statutory_floor_flag": (
        "True when reported EAVS pollworker counts equal a 4x statutory Election Day precinct "
        "floor (e.g. MA 2022/2024), masking eavs_voters_per_pollworker (mart_4/mart_9) and "
        "eavs_in_person_voters_per_pollworker (mart_5) to NULL while retaining raw pworker_tot.",
        "boolean",
    ),
    "registry_is_partial_county_feed": (
        "True when the attached live polling-place registry covers only a single municipality "
        "inside a multi-municipality county (e.g. Boston, Cambridge, Detroit, Milwaukee).",
        "boolean",
    ),
    "registry_covered_jurisdiction_name": (
        "Name of the single municipality covered when registry_is_partial_county_feed is True; "
        "NULL for full-county polling registries.",
        "text/code",
    ),
    "is_admissible_county_budget": (
        "True strictly for admissible election-only county budget rows (False for "
        "general_admin_proxy fallback rows such as ct_opm_ucoa and wi_dor_cmreb).",
        "boolean",
    ),
    "alfin_has_county_gov": (
        "True when Census ALFIN reports an active county government in this county with "
        "observed ALFIN expenditure dollars (False in CT, RI, and abolished-county MA counties "
        "with ALFIN dollars; NULL when county government was unsampled or both ALFIN dollar "
        "columns are NULL).",
        "boolean",
    ),
    "alfin_unit_scope": (
        "Census ALFIN local-government aggregation scope ('county_gov_only' vs "
        "'all_local_units_combined' where county government is absent).",
        "category/code",
    ),
    "vra_sec203_scope": (
        "Geographic coverage scope of VRA Section 203 minority-language determination "
        "('none', 'statewide', 'county', or 'mcd_subset' for sub-county town/MCD coverage).",
        "category/code",
    ),
    "vra_sec203_covered_mcd_count": (
        "Count of covered minor civil divisions (towns/cities/townships) inside the county when "
        "vra_sec203_scope is 'mcd_subset' (0 for county/statewide/none determinations).",
        "count",
    ),
    "vra_sec203_covered_vap_share": (
        "Estimated share of county electorate covered by VRA Section 203 determinations "
        "(1.0 for county/statewide coverage, 0.0 for none; on MCD-grain CT/MA/RI/WI counties "
        "computed via EAVS registered-voter proxy allocating multi-county WI municipalities "
        "by Census 2020 block VAP, and NULL on county-grain MCD states such as MI).",
        "proportion [0, 1]",
    ),
    "cd_aggregation_grain": (
        "Source geographic grain aggregated to Congressional Districts ('vcu_town', 'precinct', "
        "'county', or 'statewide_at_large').",
        "category/code",
    ),
    "vcu_unit_count": (
        "Count of sub-county Vote-Counting Units (VCUs/towns) aggregated into the Congressional "
        "District when cd_aggregation_grain is 'vcu_town'; NULL otherwise.",
        "count",
    ),
    "das_small_area_risk_flag": (
        "True when small-area Census Disclosure Avoidance System (DAS) noise risk applies "
        "(e.g. eavs_regist_tot < 100 or flagged block-weight split; Kenny et al. 2021).",
        "boolean",
    ),
    # dim_vcu_jurisdiction & Mart 9 VCU identity / guard columns
    "normalized_muni_name": (
        "Upper-cased normalized municipal/jurisdiction name with standardized type suffixes "
        "stripped for deterministic 1:1 sub-county matching.",
        "text/code",
    ),
    "cousub_geoid_10": (
        "10-digit U.S. Census County Subdivision (COUSUB) GEOID when available for the VCU.",
        "identifier",
    ),
    "vcu_admin_grain": (
        "Fine-grained election-authority unit type ('town', 'city', 'township', 'village', "
        "'ward', 'municipal_board', 'county', 'statewide', or 'territory_statewide').",
        "category/code",
    ),
    "is_multi_county_vcu": (
        "True when the VCU spans multiple counties (e.g. multi-county WI municipalities), "
        "keeping county_fips_2022 NULL.",
        "boolean",
    ),
    "is_sub_county_vcu": (
        "True when the reporting entity is a sub-county VCU (municipality_single_county, "
        "multi_county, or municipal_board).",
        "boolean",
    ),
    "vt_shift_quarantine_flag": (
        "True on Vermont sub-county rows affected by EAC's upstream VT_S_TOWN_FIPS_SHIFT "
        "erratum (2014, 2016, 2020, 2024), quarantining EAVS counts and rates to NULL.",
        "boolean",
    ),
    "first_eavs_year": (
        "Earliest EAVS federal election cycle year in which this VCU reported.",
        "year",
    ),
    "last_eavs_year": (
        "Most recent EAVS federal election cycle year in which this VCU reported.",
        "year",
    ),
    "reporting_years_csv": (
        "Comma-separated sorted list of EAVS federal election cycle years observed for this VCU.",
        "text/code",
    ),
    "small_n_suppressed_flag": (
        "True when one or more EAVS derived proportion rates were suppressed to NULL because "
        "their positive denominator was below 30 (Kuriwaki et al. 2023).",
        "boolean",
    ),
    "eavs_prov_tot": (
        "Total provisional ballots cast/submitted reported in EAVS Section E for the VCU.",
        "count",
    ),
    "eavs_provisional_rejection_rate": (
        "EAVS provisional ballot rejection rate (rejected provisional ballots divided by total "
        "provisional ballots cast; masked to NULL on small-N denominators < 30).",
        "proportion [0, 1]",
    ),
    # Mart 9 native state-admin, equipment, polling, 2024 precinct, finance & VRA MCD columns
    "ma_sec_registered_voters": (
        "Massachusetts Secretary of the Commonwealth (SEC) official town registered voters.",
        "count",
    ),
    "ma_sec_ballots_cast": (
        "Massachusetts SEC official town total ballots cast.",
        "count",
    ),
    "ma_sec_mail_ballots_mailed": (
        "Massachusetts SEC official town mail-in/absentee ballots mailed to voters.",
        "count",
    ),
    "ma_sec_mail_ballots_returned": (
        "Massachusetts SEC official town mail-in/absentee ballots returned.",
        "count",
    ),
    "ma_sec_mail_ballots_accepted": (
        "Massachusetts SEC official town mail-in/absentee ballots accepted for counting.",
        "count",
    ),
    "ma_sec_mail_ballots_rejected": (
        "Massachusetts SEC official town mail-in/absentee ballots rejected.",
        "count",
    ),
    "wi_list_maint_total_deactivated": (
        "Wisconsin Elections Commission municipal four-year voter list maintenance total "
        "deactivated registrations (2023 report mapped to 2024 cycle).",
        "count",
    ),
    "wi_list_maint_no_response": (
        "Wisconsin Elections Commission municipal voter list maintenance deactivations due to "
        "no response to statutory mailing.",
        "count",
    ),
    "ri_rla_batches_audited": (
        "Count of Rhode Island Board of Elections post-election risk-limiting audit (RLA) "
        "ballot batches audited in the municipality.",
        "count",
    ),
    "ri_rla_ballots_audited": (
        "Count of Rhode Island post-election risk-limiting audit (RLA) ballots hand-examined "
        "in the municipality.",
        "count",
    ),
    "me_absentee_ballots_accepted": (
        "Maine Secretary of State municipal absentee ballots accepted (with statewide summary "
        "footer rows stripped in memory).",
        "count",
    ),
    "me_absentee_ballots_rejected": (
        "Maine Secretary of State municipal absentee ballots rejected (with statewide summary "
        "footer rows stripped in memory).",
        "count",
    ),
    "vv_dre_agreement_status": (
        "Verified Voting vs EAVS 2024 jurisdiction-level paperless DRE agreement status.",
        "category/code",
    ),
    "publici_distinct_site_count": (
        "Count of distinct Election Day polling places observed for the municipality in the "
        "Center for Public Integrity polling-place panel.",
        "count",
    ),
    "publici_distinct_precinct_count": (
        "Count of distinct voting precincts observed for the municipality in the Center for "
        "Public Integrity polling-place panel.",
        "count",
    ),
    "precinct_pres_votes_total": (
        "2024 presidential total votes aggregated from precinct returns directly to the VCU.",
        "count",
    ),
    "precinct_pres_votes_dem": (
        "2024 Democratic presidential candidate votes aggregated from precinct returns to the VCU.",
        "count",
    ),
    "precinct_pres_votes_rep": (
        "2024 Republican presidential candidate votes aggregated from precinct returns to the VCU.",
        "count",
    ),
    "precinct_pres_source": (
        "Provenance source for 2024 VCU presidential totals ('medsl_2024_official' primary, or "
        "'nyt_2024_pres' fallback where MEDSL is absent).",
        "category/code",
    ),
    "mohr_vcu_total_expenditure_usd": (
        "Annual municipal election administration total expenditure in USD from the Mohr et al. "
        "sub-county/New England town fiscal panel.",
        "USD",
    ),
    "comptroller_vcu_spend_total_usd": (
        "Annual municipal election/general-admin expenditure in USD from state comptroller "
        "disclosures (e.g. CT OPM UCOA, WI DOR CMREB).",
        "USD",
    ),
    "comptroller_vcu_coa_scope_grade": (
        "Chart-of-accounts scope grade for comptroller_vcu_spend_total_usd (e.g. "
        "'election_only' vs 'general_admin_proxy').",
        "category/code",
    ),
    "irs990_vcu_grants_usd": (
        "Philanthropic election-administration grants awarded directly to this municipal "
        "government grantee in IRS Form 990 Schedule I filings (USD).",
        "USD",
    ),
    "vra_sec203_mcd_covered": (
        "True when this minor civil division (town/city/township) is directly covered by a "
        "VRA Section 203 minority-language determination.",
        "boolean",
    ),
    "vra_sec203_mcd_language_count": (
        "Count of minority languages covered by VRA Section 203 in this minor civil division "
        "(0 when uncovered, NULL when coverage is unavailable).",
        "count",
    ),
    # county_election_budgets_harmonized columns
    "authority_coverage_tier": (
        "Government-tier coverage classification of the harmonized county election budget "
        "(e.g. 'county_gov_full_authority', 'county_gov_only', 'county_plus_muni_twp_total').",
        "category/code",
    ),
    "cost_class": (
        "Expenditure cost classification ('operating', 'capital', or 'total') in harmonized "
        "county election budget records.",
        "category/code",
    ),
    "cycle4_capital_spend_usd": (
        "Trailing 4-year federal election cycle cumulative capital election expenditure (USD).",
        "USD",
    ),
    "cycle4_operating_spend_per_fed_general_ballot": (
        "Trailing 4-year cycle operating election expenditure divided by federal general ballots "
        "cast (USD per ballot).",
        "USD per ballot",
    ),
    "cycle4_operating_spend_usd": (
        "Trailing 4-year federal election cycle cumulative operating election expenditure (USD).",
        "USD",
    ),
    "cycle4_total_spend_usd": (
        "Trailing 4-year federal election cycle cumulative total election expenditure (USD).",
        "USD",
    ),
    "cycle4_window_start_year": (
        "First fiscal year included in the trailing 4-year election cycle budget window.",
        "year",
    ),
    "cycle4_years_observed": (
        "Count of fiscal years observed within the trailing 4-year election cycle budget window.",
        "count",
    ),
    "data_quality_flag": (
        "True when a harmonized budget record carries an upstream data-quality caution.",
        "boolean",
    ),
    "eavs_active_voters": (
        "EAVS active registered voter denominator attached to harmonized county budget rows.",
        "count",
    ),
    "eavs_denominator_anomaly_flag": (
        "True when the attached EAVS voter or ballot denominator exhibits a coverage or "
        "reporting anomaly.",
        "boolean",
    ),
    "eavs_fed_general_ballots_4yr": (
        "Cumulative federal general-election ballots cast over the 4-year cycle window used as "
        "denominator for per-ballot election spending.",
        "count",
    ),
    "fiscal_year": (
        "Government fiscal year reported in the harmonized election budget source.",
        "year",
    ),
    "is_preferred_source": (
        "True on the single preferred election_only budget source selected per county-year "
        "(False for secondary or general_admin_proxy sources).",
        "boolean",
    ),
    "revenue_source": (
        "Funding or revenue source category recorded in harmonized election budget filings.",
        "category/code",
    ),
    "source_system": (
        "Identifier of the upstream state comptroller, academic, or local finance system "
        "providing the harmonized budget row.",
        "category/code",
    ),
    "sum_check_verified": (
        "True when operating plus capital budget sub-components reconcile to reported total spend.",
        "boolean",
    ),
}


_TABLE_COLUMN_DESCRIPTION_AND_UNIT: dict[tuple[str, str], tuple[str, str]] = {
    ("state_rates", "registration_rate"): (
        "Statewide registered voters divided by citizen voting-age population "
        "(ratio; may exceed 1.0 due to inactive rolls or CVAP estimation differences).",
        "ratio (may exceed 1.0)",
    ),
    ("state_rates", "active_registration_rate"): (
        "Statewide active registered voters divided by citizen voting-age population "
        "(ratio; may exceed 1.0).",
        "ratio (may exceed 1.0)",
    ),
    ("eavs_medsl_presidential", "residual_vote_rate"): (
        "Raw presidential residual vote rate comparing EAVS ballots to MEDSL candidate votes "
        "(signed rate, raw unbounded; see residual_vote_rate_clean for [-0.05, 0.05] clean rate).",
        "signed rate (raw unbounded; see residual_vote_rate_clean)",
    ),
    ("mart_6_governance_finance_shocks", "mohr_capital_total"): (
        "County annual election administration capital expenditure from Mohr et al. (signed USD; "
        "may be negative for prior-year credit adjustments, e.g. 2016|CA|06081 -$3,836).",
        "USD (signed)",
    ),
    ("mart_6_governance_finance_shocks", "ctcl_grant_amount_usd"): (
        "Legacy 2020 CTCL COVID-19 Response Grant amount in USD (Year=2020 only). "
        "WARNING: 2020 IRS 990 CTCL government grants overlap with positive "
        "ctcl_grant_amount_usd (> 0) and irs990_election_grants_usd - do NOT sum both columns.",
        "USD",
    ),
    ("mart_3_list_maintenance_policy", "voter_churn_rate"): (
        "Biennial county removal rate alias mirroring eavs_purge_rate_tot on EAVS National "
        "a12 baseline rows (or observed voter-roll panel transition rate when Tier-C k >= 11 "
        "voter-roll panels attach).",
        "proportion [0, 1]",
    ),
    ("mart_6_governance_finance_shocks", "irs990_election_grants_usd"): (
        "Verified local/county government election-office grant total from IRS 990 filings in "
        "USD (county-name-first resolution overriding mailing/fiscal-agent ZIPs; excludes "
        "501(c)/watchdog nonprofits). WARNING: overlaps with positive ctcl_grant_amount_usd in "
        "2020 - do NOT sum both columns together.",
        "USD",
    ),
    ("mart_7_equity_disability_tribal_litigation", "ecological_fallacy_guard_flag"): (
        "True iff county-level self-reported voter race (svra_source / svra_black_share) is "
        "absent on this row and demographic comparisons rely on ecological covariates (boolean).",
        "boolean",
    ),
    ("eavs_medsl_presidential", "residual_vote_count"): (
        "EAVS total ballots cast minus MEDSL presidential candidate votes (signed count; may be "
        "negative when MEDSL votes exceed reported EAVS turnout).",
        "signed count",
    ),
    ("eavs_medsl_presidential", "dem_votes"): (
        "MIT MEDSL county Democratic presidential candidate vote total.",
        "count",
    ),
    ("eavs_medsl_presidential", "rep_votes"): (
        "MIT MEDSL county Republican presidential candidate vote total.",
        "count",
    ),
    ("eavs_medsl_presidential", "other_votes"): (
        "MIT MEDSL county third-party and write-in presidential vote total.",
        "count",
    ),
    ("eavs_medsl_presidential", "total_pres_votes"): (
        "MIT MEDSL county total presidential votes cast.",
        "count",
    ),
    ("eavs_medsl_presidential", "top_candidate_votes"): (
        "MIT MEDSL vote count for the leading presidential candidate in the county.",
        "count",
    ),
    ("eavs_medsl_presidential", "runner_up_votes"): (
        "MIT MEDSL vote count for the second-place presidential candidate in the county.",
        "count",
    ),
    ("eavs_medsl_presidential", "margin_votes"): (
        "MIT MEDSL vote margin between top and runner-up presidential candidates.",
        "count",
    ),
    ("medsl_countypres_clean", "dem_votes"): (
        "MIT MEDSL county Democratic presidential candidate vote total.",
        "count",
    ),
    ("medsl_countypres_clean", "rep_votes"): (
        "MIT MEDSL county Republican presidential candidate vote total.",
        "count",
    ),
    ("medsl_countypres_clean", "other_votes"): (
        "MIT MEDSL county third-party and write-in presidential vote total.",
        "count",
    ),
    ("medsl_countypres_clean", "total_pres_votes"): (
        "MIT MEDSL county total presidential votes cast.",
        "count",
    ),
    ("medsl_countypres_clean", "top_candidate_votes"): (
        "MIT MEDSL vote count for the leading presidential candidate in the county.",
        "count",
    ),
    ("medsl_countypres_clean", "runner_up_votes"): (
        "MIT MEDSL vote count for the second-place presidential candidate in the county.",
        "count",
    ),
    ("medsl_countypres_clean", "margin_votes"): (
        "MIT MEDSL vote margin between top and runner-up presidential candidates.",
        "count",
    ),
    ("verified_voting_dre_audit_2024_jurisdiction", "drenovvpat_use"): (
        "EAC EAVS 2024 indicator code for paperless DRE voting equipment without VVPAT "
        "(0=No, 1=Yes; missingness sentinels moved to timeseries_sentinels).",
        "category/code",
    ),
    ("policy_survey_sentinels", "sentinel_code"): (
        "EAC Policy Survey integer missingness sentinel code (-66 not asked / -77 valid skip / "
        "-88 not applicable / -99 data not available).",
        "category/code",
    ),
    ("policy_survey_sentinels", "variable"): (
        "EAC Policy Survey column name carrying the missingness sentinel code.",
        "text/code",
    ),
    ("policy_survey_sentinels", "sentinel_label"): (
        "Human-readable label corresponding to EAC Policy Survey sentinel_code.",
        "category/code",
    ),
    ("timeseries_negative_anomalies", "raw_value"): (
        "Original negative numeric value retained before masking in cleaned timeseries.",
        "signed numeric",
    ),
    ("timeseries_negative_anomalies", "column"): (
        "EAVS timeseries column name containing the negative anomaly value.",
        "text/code",
    ),
    ("uocava_anomalies", "subitem_value"): (
        "Reported UOCAVA sub-item count exceeding the parent item total.",
        "count",
    ),
    ("uocava_anomalies", "total_value"): (
        "Reported parent UOCAVA total against which subitem_value was compared.",
        "count",
    ),
    ("uocava_anomalies", "anomaly_type"): (
        "UOCAVA cross-item consistency anomaly code (e.g., retrn_gt_trans_tot, "
        "rej_subitems_sum_gt_rej_tot).",
        "category/code",
    ),
}

_NON_MART_COLUMN_DESCRIPTIONS: dict[str, tuple[str, str]] = {
    # Shared core / dimension / geographic fields
    "State_Full": ("Full U.S. state, District of Columbia, or territory name.", "text/code"),
    "state_full": ("Full U.S. state, District of Columbia, or territory name.", "text/code"),
    "is_territory": ("True for U.S. territories (AS, GU, MP, PR, VI).", "boolean"),
    "Jurisdiction_Name": ("EAC EAVS reporting jurisdiction name.", "text/code"),
    "jurisdiction_name": ("County or county-equivalent jurisdiction name.", "text/code"),
    "county_name": ("County, parish, borough, or Planning Region name.", "text/code"),
    "county_fips": ("5-digit zero-padded county FIPS code.", "FIPS/GEOID"),
    "geo_resolution": (
        "Geographic mapping resolution tier assigned by eavs_geo_bridge.",
        "category/code",
    ),
    "regist_tot_jump_flag": (
        "True when jurisdiction regist_tot exhibits a large inter-cycle discontinuity flag.",
        "boolean",
    ),
    "bitemporal_relation_type": (
        "Bitemporal county succession relation type (e.g., unchanged, ct_town_split, rename).",
        "category/code",
    ),
    "ct_town_count": (
        "Number of Connecticut towns mapped between legacy 2020 county and 2022 Planning Region.",
        "count",
    ),
    "town_share_of_2020_county": (
        "Share of legacy 2020 Connecticut county towns allocated to the 2022 Planning Region.",
        "proportion [0, 1]",
    ),
    "voter_share_of_2020_county": (
        "Share of legacy 2020 Connecticut county registered voters allocated to the 2022 "
        "Planning Region.",
        "proportion [0, 1]",
    ),
    "cd_code": (
        "2-character congressional district code (e.g., '00' at-large, '01').",
        "FIPS/GEOID",
    ),
    "cd_name": ("Human-readable congressional district label.", "text/code"),
    "hud_cd_geoid": ("HUD USPS crosswalk 4-character congressional district alias.", "FIPS/GEOID"),
    "is_ct_legacy_county": (
        "True for retired pre-2022 Connecticut legacy counties (09001-09015).",
        "boolean",
    ),
    "is_historical_override": (
        "True for counties carrying a historical FIPS succession override.",
        "boolean",
    ),
    "is_ct_planning_region": (
        "True for 2022+ Connecticut Planning Regions (09110-09190).",
        "boolean",
    ),
    # Core CVAP / MEDSL / transparency / missingness
    "cvap_5yr_moe": ("ACS 5-year county CVAP 90% margin of error (adult citizens).", "count"),
    "cvap_5yr_vintage": ("ACS 5-year CVAP release vintage label (e.g., 2019-2023).", "text/code"),
    "cvap_rounding_grid": ("Census CVAP rounding increment applied to published counts.", "count"),
    "cvap_5yr_rel_moe": (
        "Relative 90% margin of error for ACS 5-year county CVAP (cvap_5yr_moe / cvap_5yr_est).",
        "ratio",
    ),
    "state_join": (
        "Normalized uppercase state name/abbreviation join key for ACS CVAP.",
        "text/code",
    ),
    "cvap_moe": ("ACS 1-year state CVAP 90% margin of error (adult citizens).", "count"),
    "has_cvap": ("True when ACS 1-year state CVAP denominator is attached.", "boolean"),
    "medsl_join_fips": (
        "5-digit normalized county/state FIPS join key used for MEDSL.",
        "FIPS/GEOID",
    ),
    "medsl_unit_count": ("Number of MEDSL reporting rows aggregated to this county-year.", "count"),
    "medsl_matched": (
        "True when EAVS county row matched MIT MEDSL presidential returns.",
        "boolean",
    ),
    "total_ballots_rejected": (
        "Sum of EAVS mail and provisional ballots rejected when both modes are reported.",
        "count",
    ),
    "known_ballots_rejected": (
        "Sum of non-null EAVS mail and provisional ballots rejected (partial-mode lower bound).",
        "count",
    ),
    "both_rejection_modes_reported": (
        "True when both mail_rej_tot and prov_rej are non-null on the county-year row.",
        "boolean",
    ),
    "rejection_to_margin_ratio": (
        "Known rejected ballots divided by presidential margin_votes.",
        "ratio",
    ),
    "variable": ("EAVS survey column name evaluated in this diagnostic ledger row.", "text/code"),
    "total_jurisdictions": ("Total EAVS jurisdictions in the state-year cohort.", "count"),
    "jurisdictions": ("Total EAVS jurisdictions evaluated in the state-year scorecard.", "count"),
    "variables_evaluated": ("Number of EAVS survey variables scored.", "count"),
    "total_cells": ("Total jurisdiction-by-variable cells evaluated.", "count"),
    "asked_cells": ("Cells where the EAVS survey item was asked in that cycle.", "count"),
    "applicable_cells": (
        "Asked cells excluding valid skips (-77) and not applicable (-88).",
        "count",
    ),
    "n_asked": ("Number of EAVS items asked for this jurisdiction-year.", "count"),
    "n_applicable": ("Number of applicable EAVS items for this jurisdiction-year.", "count"),
    "n_reported": ("Number of EAVS items with valid reported non-negative values.", "count"),
    "n_not_available": ("Number of EAVS items coded -99 (Data not available).", "count"),
    "n_not_applicable": ("Number of EAVS items coded -88 (Not applicable).", "count"),
    "n_valid_skip": ("Number of EAVS items coded -77 (Valid skip).", "count"),
    "n_not_asked": ("Number of EAVS items coded -66 (Not asked in cycle).", "count"),
    "n_blank": ("Number of EAVS items left blank or uncoded missing.", "count"),
    "reported": ("Count of cells with valid reported non-negative values.", "count"),
    "not_available": ("Count of cells coded -99 (Data not available).", "count"),
    "not_applicable": ("Count of cells coded -88 (Not applicable).", "count"),
    "valid_skip": ("Count of cells coded -77 (Valid skip).", "count"),
    "not_asked": ("Count of cells coded -66 (Not asked in cycle).", "count"),
    "negative_anomaly": (
        "Count of cells with unexpected negative values outside sentinels.",
        "count",
    ),
    "blank": ("Count of cells left blank or null in the source workbook.", "count"),
    "reported_share": ("Share of total evaluated cells with reported values.", "proportion [0, 1]"),
    "not_available_share": ("Share of total evaluated cells coded -99.", "proportion [0, 1]"),
    "not_applicable_share": ("Share of total evaluated cells coded -88.", "proportion [0, 1]"),
    "valid_skip_share": ("Share of total evaluated cells coded -77.", "proportion [0, 1]"),
    "blank_and_anomaly_share": (
        "Share of total evaluated cells that are blank or negative anomalies.",
        "proportion [0, 1]",
    ),
    "reported_of_applicable_share": (
        "Share of applicable cells with valid reported values.",
        "proportion [0, 1]",
    ),
    "not_available_of_applicable_share": (
        "Share of applicable cells coded -99 (Data not available).",
        "proportion [0, 1]",
    ),
    "blank_and_anomaly_of_applicable_share": (
        "Share of applicable cells that are blank or negative anomalies.",
        "proportion [0, 1]",
    ),
    "completeness_tier": (
        "Transparency completeness band assigned from reported_of_applicable_share.",
        "category/code",
    ),
    # Verified Voting 2024 & DRE audit
    "verifier_state": ("State name/abbreviation as published by Verified Voting.", "text/code"),
    "verifier_jurisdiction": (
        "Jurisdiction name as published in Verified Voting Verifier 2024.",
        "text/code",
    ),
    "verifier_join_method": (
        "Join strategy linking EAVS jurisdiction to Verified Voting (e.g., exact_fips, name).",
        "category/code",
    ),
    "verifier_has_standalone_paperless_dre": (
        "True if Verified Voting lists standalone paperless DREs without VVPAT.",
        "boolean",
    ),
    "verifier_has_hybrid_paperless_dre": (
        "True if Verified Voting lists hybrid/BMD-DRE paperless equipment without VVPAT.",
        "boolean",
    ),
    "verifier_dre_models": ("Semicolon/comma-joined paperless DRE model names.", "text/code"),
    "verifier_manufacturers": ("Equipment manufacturers listed by Verified Voting.", "text/code"),
    "verifier_primary_manufacturer": ("Primary voting equipment manufacturer.", "text/code"),
    "equipment_types": ("Verified Voting equipment type summary string.", "text/code"),
    "verifier_machine_rows": ("Number of Verified Voting equipment rows aggregated.", "count"),
    "verifier_all_mail_ballot": ("Verified Voting all-mail ballot indicator text.", "text/code"),
    "verifier_ed_marking_method": ("Election-Day ballot marking method summary.", "text/code"),
    "verifier_ed_tabulation": ("Election-Day ballot tabulation method summary.", "text/code"),
    "verifier_snapshot_header": (
        "Source snapshot date/header from Verified Voting export.",
        "text/code",
    ),
    "dre_agreement_status": (
        "Cross-audit agreement status between EAVS drenovvpat_use and Verified Voting.",
        "category/code",
    ),
    "eavs_jurisdictions": (
        "Total EAVS jurisdictions in the state for the 2024 DRE audit.",
        "count",
    ),
    "matched_jurisdictions": ("Jurisdictions matched to Verified Voting records.", "count"),
    "comparable_jurisdictions": (
        "Matched jurisdictions where both EAVS and Verified Voting observe paperless DRE status.",
        "count",
    ),
    "eavs_paperless_dre_count": ("Jurisdictions reporting paperless DRE use in EAVS.", "count"),
    "verifier_standalone_paperless_dre_count": (
        "Jurisdictions with standalone paperless DREs in Verified Voting.",
        "count",
    ),
    "verifier_hybrid_paperless_dre_count": (
        "Jurisdictions with hybrid paperless DREs in Verified Voting.",
        "count",
    ),
    "agree_paperless_dre": (
        "Comparable jurisdictions where both sources report paperless DRE.",
        "count",
    ),
    "agree_no_paperless_dre": (
        "Comparable jurisdictions where neither source reports paperless DRE.",
        "count",
    ),
    "verifier_only_paperless_dre": (
        "Comparable jurisdictions flagged paperless DRE by Verified Voting only.",
        "count",
    ),
    "eavs_only_paperless_dre": (
        "Comparable jurisdictions flagged paperless DRE by EAVS only.",
        "count",
    ),
    "eavs_missing": ("Matched jurisdictions where EAVS drenovvpat_use is missing.", "count"),
    "verifier_unmatched": ("EAVS jurisdictions unmatched in Verified Voting.", "count"),
    "discrepancy_count": ("Sum of verifier_only_paperless_dre + eavs_only_paperless_dre.", "count"),
    "overall_agreement_rate": (
        "Share of comparable jurisdictions where EAVS and Verified Voting agree on paperless DRE.",
        "proportion [0, 1]",
    ),
    "eavs_positive_agreement_rate": (
        "Share of Verified Voting paperless-DRE jurisdictions also flagged by EAVS.",
        "proportion [0, 1]",
    ),
    # OpenFEMA disasters
    "disaster_number": ("FEMA disaster declaration integer identifier.", "category/code"),
    "fema_declaration_string": ("FEMA declaration string (e.g., DR-4827-NC).", "identifier"),
    "fips_state_code": ("2-digit FEMA/FIPS state code.", "FIPS/GEOID"),
    "fips_county_code": (
        "3-digit FEMA/FIPS county code ('000' for statewide/tribal).",
        "FIPS/GEOID",
    ),
    "is_statewide_declaration": ("True when FEMA declaration covers the entire state.", "boolean"),
    "is_tribal_noncounty_declaration": (
        "True for tribal non-county FEMA declarations (fips_county_code='000').",
        "boolean",
    ),
    "declaration_type": ("FEMA declaration type code (DR, EM, FM).", "category/code"),
    "incident_type": ("FEMA incident category (e.g., Hurricane, Severe Storm).", "category/code"),
    "incident_begin_date": ("ISO date when the disaster incident began.", "date string"),
    "incident_end_date": ("ISO date when the disaster incident ended (if closed).", "date string"),
    "declaration_date": ("ISO date when FEMA issued the declaration.", "date string"),
    "designated_area": ("FEMA designated county, parish, or tribal area name.", "text/code"),
    # VRA Section 203
    "SUMLVL": (
        "Census VRA Section 203 summary level code (e.g., 040 state, 050 county).",
        "category/code",
    ),
    "LEVEL": ("Census VRA Section 203 geographic level label.", "category/code"),
    "S203_GEOID": ("Census VRA Section 203 geographic identifier.", "FIPS/GEOID"),
    "ST": ("2-digit Census state FIPS code in VRA Section 203 table.", "FIPS/GEOID"),
    "CNTY": ("3-digit Census county FIPS code in VRA Section 203 table.", "FIPS/GEOID"),
    "MCD": (
        "5-digit Census MCD FIPS code in VRA Section 203 table (where applicable).",
        "FIPS/GEOID",
    ),
    "NAMELSAD": ("Census legal/statistical area name for the covered jurisdiction.", "text/code"),
    "LANGUAGE": ("Covered minority language group name under VRA Section 203.", "text/code"),
    "VACIT": ("Estimated voting-age citizen population in the language group.", "count"),
    "VACLEP": ("Estimated limited-English-proficient voting-age citizen population.", "count"),
    "FLAG_COV": ("Census VRA Section 203 coverage flag indicator code.", "category/code"),
    "determination_year": ("Federal Register VRA Section 203 determination year.", "year"),
    # USDA ERS (RUCC, UIC, ERSCT 2025)
    "ers_fips_code": ("5-digit county FIPS code published by USDA ERS.", "FIPS/GEOID"),
    "rural_urban_continuum_code_2023": (
        "USDA ERS 2023 Rural-Urban Continuum Code (1=most metro to 9=most rural).",
        "category/code",
    ),
    "rural_urban_continuum_desc_2023": (
        "USDA ERS 2023 Rural-Urban Continuum Code label.",
        "text/code",
    ),
    "is_in_metro_2023": ("True for metropolitan counties (RUCC 2023 codes 1-3).", "boolean"),
    "urban_influence_code_2024": (
        "USDA ERS 2024 Urban Influence Code (1 to 12).",
        "category/code",
    ),
    "urban_influence_desc_2024": ("USDA ERS 2024 Urban Influence Code label.", "text/code"),
    "metro_2023": ("USDA ERS 2023 metro indicator code (0=non-metro, 1=metro).", "category/code"),
    "high_farming_2025": ("USDA ERS 2025 farming-dependent typology code (0/1).", "category/code"),
    "high_mining_2025": ("USDA ERS 2025 mining-dependent typology code (0/1).", "category/code"),
    "high_manufacturing_2025": (
        "USDA ERS 2025 manufacturing-dependent typology code (0/1).",
        "category/code",
    ),
    "high_government_2025": (
        "USDA ERS 2025 government-dependent typology code (0/1).",
        "category/code",
    ),
    "high_recreation_2025": (
        "USDA ERS 2025 recreation-dependent typology code (0/1).",
        "category/code",
    ),
    "nonspecialized_2025": (
        "USDA ERS 2025 nonspecialized economy typology code (0/1).",
        "category/code",
    ),
    "industry_dependence_2025": (
        "USDA ERS 2025 primary industry-dependence typology code (0=nonspecialized to 5).",
        "category/code",
    ),
    "low_postsecondary_ed_2025": (
        "USDA ERS 2025 low-postsecondary-education indicator code (0/1).",
        "category/code",
    ),
    "low_employment_2025": ("USDA ERS 2025 low-employment indicator code (0/1).", "category/code"),
    "population_loss_2025": (
        "USDA ERS 2025 population-loss indicator code (0/1).",
        "category/code",
    ),
    "housing_stress_2025": ("USDA ERS 2025 housing-stress indicator code (0/1).", "category/code"),
    "retirement_destination_2025": (
        "USDA ERS 2025 retirement-destination indicator code (0/1).",
        "category/code",
    ),
    "persistent_poverty_1721": (
        "USDA ERS persistent poverty indicator code across 2017-2021 ACS (0/1).",
        "category/code",
    ),
    # EAC Policy Survey (categorical codes, date strings, derived flags)
    "autoreg_use": ("EAC Policy Survey AVR adoption code (0/1/2).", "category/code"),
    "autoreg_optoutinter": (
        "EAC Policy Survey AVR opt-out at interaction code (0/1).",
        "category/code",
    ),
    "autoreg_optinout": ("EAC Policy Survey AVR opt-in/out choice code (0/1).", "category/code"),
    "autoreg_optoutmail": ("EAC Policy Survey AVR opt-out by mail code (0/1).", "category/code"),
    "autoreg_automatic": ("EAC Policy Survey fully automatic AVR code (0/1).", "category/code"),
    "autoreg_oth": ("EAC Policy Survey other AVR design code (0/1).", "category/code"),
    "autoreg_notavailable": (
        "EAC Policy Survey AVR unavailable/not reported code (0/1).",
        "category/code",
    ),
    "autoreg_oth_str": (
        "EAC Policy Survey free-text description of other AVR design.",
        "text/code",
    ),
    "cure_use": ("EAC Policy Survey ballot-curing offered code (1=Yes, 2=No).", "category/code"),
    "cureerr_nomatchsign": (
        "EAC Policy Survey curable mismatched-signature code (0/1).",
        "category/code",
    ),
    "cureerr_misssign": (
        "EAC Policy Survey curable missing-signature code (0/1).",
        "category/code",
    ),
    "cureerr_misswitsign": (
        "EAC Policy Survey curable missing witness-signature code (0/1).",
        "category/code",
    ),
    "cureerr_missdoc": (
        "EAC Policy Survey curable missing-document/ID code (0/1).",
        "category/code",
    ),
    "cureerr_oth": ("EAC Policy Survey other curable defect code (0/1).", "category/code"),
    "cure_deadline": (
        "EAC Policy Survey ballot-cure submission deadline date string.",
        "date string",
    ),
    "curenotif_mail": ("EAC Policy Survey mail cure-notification code (0/1).", "category/code"),
    "curenotif_email": ("EAC Policy Survey email cure-notification code (0/1).", "category/code"),
    "curenotif_phone": ("EAC Policy Survey phone cure-notification code (0/1).", "category/code"),
    "curenotif_online": (
        "EAC Policy Survey online portal cure-notification code (0/1).",
        "category/code",
    ),
    "curenotif_oth": (
        "EAC Policy Survey other cure-notification channel code (0/1).",
        "category/code",
    ),
    "maildeadline_postmark": (
        "EAC Policy Survey mail-ballot postmark deadline date string.",
        "date string",
    ),
    "maildeadline_notpostmark": (
        "EAC Policy Survey indicator code that no postmark deadline applies (0/1).",
        "category/code",
    ),
    "maildeadline_receipt": (
        "EAC Policy Survey mail-ballot receipt deadline date string.",
        "date string",
    ),
    "maildeadline_com": (
        "EAC Policy Survey free-text comments on mail-ballot deadlines.",
        "text/code",
    ),
    "sdr_use": (
        "EAC Policy Survey Same-Day Registration offered code (1=Yes, 2=No).",
        "category/code",
    ),
    "sdr_when_ed": ("EAC Policy Survey SDR available on Election Day code (0/1).", "category/code"),
    "sdr_when_ev": (
        "EAC Policy Survey SDR available during early voting code (0/1).",
        "category/code",
    ),
    "sdr_when_overlap": (
        "EAC Policy Survey SDR during reg/EV overlap window code (0/1).",
        "category/code",
    ),
    "sdr_when_oth": ("EAC Policy Survey other SDR timing code (0/1).", "category/code"),
    "sdr_loc_eo": ("EAC Policy Survey SDR at election office code (0/1).", "category/code"),
    "sdr_loc_allpolls": (
        "EAC Policy Survey SDR at all polling places code (0/1).",
        "category/code",
    ),
    "sdr_loc_somepolls": (
        "EAC Policy Survey SDR at select polling places code (0/1).",
        "category/code",
    ),
    "sdr_loc_oth": ("EAC Policy Survey SDR at other locations code (0/1).", "category/code"),
    "dropbox_use": (
        "EAC Policy Survey ballot drop-box authorization code (1=Yes, 2=No).",
        "category/code",
    ),
    "dropbox_quant": (
        "EAC Policy Survey drop-box availability tier code (1-4 categorical scale).",
        "category/code",
    ),
    "reg_database": (
        "EAC Policy Survey statewide voter registration database architecture code "
        "(1=top-down, 2=bottom-up, 3=hybrid).",
        "category/code",
    ),
    "allmail_use": (
        "EAC Policy Survey statewide all-mail election code (1=Yes, 2=No).",
        "category/code",
    ),
    "allmail_statejuris": (
        "EAC Policy Survey all-mail scope code (1=statewide, 2=select jurisdictions).",
        "category/code",
    ),
    "idreq_use": ("EAC Policy Survey voter ID requirement code (1=Yes, 2=No).", "category/code"),
    "idreq_photo": (
        "EAC Policy Survey photo vs non-photo ID code (1=photo, 2=non-photo).",
        "category/code",
    ),
    "ineligsource_eric": (
        "EAC Policy Survey state uses ERIC for ineligibility checks code (0/1).",
        "category/code",
    ),
    "eac_selfreported_autoreg_tier": (
        "Harmonized categorical tier of state-reported AVR policy (none, optin, optout_avr, etc.).",
        "category/code",
    ),
    "has_ballot_curing": ("True when Policy Survey reports ballot-curing offered.", "boolean"),
    "has_sdr": ("True when Policy Survey reports Same-Day Registration offered.", "boolean"),
    "has_dropbox": ("True when Policy Survey reports ballot drop boxes permitted.", "boolean"),
    "has_allmail": ("True when Policy Survey reports all-mail voting offered.", "boolean"),
    "has_voter_id": ("True when Policy Survey reports voter ID required.", "boolean"),
    "reg_database_type": (
        "Labeled voter registration database architecture (top_down, bottom_up, hybrid).",
        "category/code",
    ),
    "is_statewide_allmail": (
        "True when state conducts universal statewide all-mail elections.",
        "boolean",
    ),
    "voter_id_policy": (
        "Labeled voter ID requirement tier (photo_id, non_photo_id, none).",
        "category/code",
    ),
    "eric_membership_spell": (
        "Ordinal ERIC membership spell index for the state (1+).",
        "ordinal index",
    ),
    "eric_join_date": ("ISO date when the state joined ERIC.", "date string"),
    "eric_exit_announced_date": (
        "ISO date when the state announced exit from ERIC.",
        "date string",
    ),
    "eric_exit_effective_date": ("ISO date when ERIC withdrawal took legal effect.", "date string"),
    "eric_exit_operational_date": (
        "ISO date when state ceased operational ERIC data exchange.",
        "date string",
    ),
    # state_rates summary columns
    "turnout_rate": (
        "Coverage-gated statewide turnout divided by registered voters (matched jurisdictions).",
        "proportion [0, 1]",
    ),
    "turnout_rate_cvap": (
        "Coverage-gated statewide turnout divided by ACS 1-year CVAP (95% coverage floor).",
        "proportion [0, 1]",
    ),
    "registration_rate_coverage_share": (
        "Voter-base coverage share supporting registration_rate.",
        "proportion [0, 1]",
    ),
    "active_registration_rate_coverage_share": (
        "Voter-base coverage share supporting active_registration_rate.",
        "proportion [0, 1]",
    ),
    "turnout_rate_cvap_coverage_share": (
        "Voter-base coverage share supporting turnout_rate_cvap.",
        "proportion [0, 1]",
    ),
    "reg_rejection_rate": (
        "Coverage-gated statewide registration applications rejected divided by total received.",
        "proportion [0, 1]",
    ),
    "reg_rejection_rate_new_applicants": (
        "Coverage-gated registration rejections divided by new valid+rejected applications.",
        "proportion [0, 1]",
    ),
    "reg_rejection_rate_excl_updates": (
        "Coverage-gated registration rejections excluding address/party updates.",
        "proportion [0, 1]",
    ),
    "purge_rate": (
        "Coverage-gated statewide voter-roll removals divided by registered voters.",
        "proportion [0, 1]",
    ),
    "mail_rejection_rate": (
        "Coverage-gated statewide rejected mail ballots divided by returned mail ballots.",
        "proportion [0, 1]",
    ),
    "provisional_rejection_rate": (
        "Coverage-gated statewide rejected provisional ballots divided by dispositions.",
        "proportion [0, 1]",
    ),
    "turnout_rate_regist_actv": (
        "Coverage-gated statewide turnout divided by active registered voters.",
        "proportion [0, 1]",
    ),
    "uses_regist_tot_fallback": (
        "True when active registration is unavailable and regist_tot serves as voter base.",
        "boolean",
    ),
    "max_missing_jurisdiction_voter_share": (
        "Largest single missing jurisdiction's share of state voter base for gated metrics.",
        "proportion [0, 1]",
    ),
    "has_large_missing_jurisdiction_flag": (
        "True when a single missing jurisdiction exceeds the large-gap threshold.",
        "boolean",
    ),
}

_EAVS_TS_PREFIX_SECTIONS: dict[str, str] = {
    "turnout": "Section F (Turnout)",
    "regist": "Section A (Voter registration totals)",
    "reg": "Section A (Registration applications)",
    "regtot": "Section A (Registration applications total by channel)",
    "regnew": "Section A (New valid registrations by channel)",
    "regdup": "Section A (Duplicate registrations by channel)",
    "regupd": "Section A (Registration updates by channel)",
    "regrej": "Section A (Rejected registrations by channel)",
    "regoth": "Section A (Other registration applications by channel)",
    "regmerged": "Section A (Merged registration records)",
    "regsource": "Section A (Registration data source)",
    "sdr": "Section A (Same-Day Registration)",
    "confnotc": "Section A (NVRA confirmation notices)",
    "confrsn": "Section A (NVRA confirmation notice reasons)",
    "remov": "Section A (Voter-roll removals)",
    "uocv": "Section B (UOCAVA registered voters)",
    "fpca": "Section B (UOCAVA Federal Post Card Applications)",
    "trans": "Section B (UOCAVA ballots transmitted)",
    "retrn": "Section B (UOCAVA ballots returned)",
    "count": "Section B (UOCAVA ballots counted)",
    "rej": "Section B (UOCAVA ballots rejected)",
    "fwab": "Section B (UOCAVA Federal Write-In Absentee Ballots)",
    "mail": "Section C (Domestic mail/absentee ballots)",
    "dropbox": "Section C (Ballot drop boxes)",
    "pollplace": "Section D (Polling places)",
    "precinct": "Section D (Precincts)",
    "pworker": "Section D (Poll workers)",
    "prov": "Section E (Provisional ballots)",
    "provrsn": "Section E (Provisional ballot reasons)",
    "drevvpat": "Section F (DRE voting equipment with VVPAT)",
    "drenovvpat": "Section F (Paperless DRE voting equipment without VVPAT)",
    "bmd": "Section F (Ballot marking devices)",
    "scanner": "Section F (Optical/digital ballot scanners)",
    "handcount": "Section F (Hand-counted paper ballots)",
    "lever": "Section F (Mechanical lever voting machines)",
    "punchcard": "Section F (Punch-card voting systems)",
    "epb": "Section F (Electronic poll books)",
    "pb": "Section F (Paper poll books)",
    "pbepb": "Section F (Poll books comments)",
    "vrs": "Section F (Voter registration systems)",
    "votetally": "Section F (Vote tallying locations/methods)",
    "votingtech": "Section F (Voting technology comments)",
    "source": "Section F (Administrative data sources)",
    "generalcomments": "General survey comments",
}

_EAVS_TS_CODE_PREFIXES: frozenset[str] = frozenset(
    {
        "source",
        "epb",
        "pb",
        "drevvpat",
        "drenovvpat",
        "bmd",
        "scanner",
        "handcount",
        "lever",
        "punchcard",
        "votetally",
    }
)


@lru_cache(maxsize=1)
def _load_timeseries_yaml_sections() -> dict[str, str]:
    """Load EAC section headers from ``eavs/assets/column_mappings/timeseries.yaml``."""
    yaml_path = (
        Path(__file__).resolve().parents[1]
        / "eavs"
        / "assets"
        / "column_mappings"
        / "timeseries.yaml"
    )
    sections: dict[str, str] = {}
    if not yaml_path.is_file():
        return sections
    cur_sec = "Infrastructure"
    for line in yaml_path.read_text(encoding="utf-8").splitlines():
        m_sec = re.match(r"\s*#\s*---\s*(.+?)\s*---\s*$", line)
        if m_sec:
            cur_sec = m_sec.group(1).strip()
            continue
        m_col = re.match(r"\s*-\s*raw_name:\s*(\S+)", line)
        if m_col:
            sections[m_col.group(1).strip()] = cur_sec
    return sections


def _describe_eavs_ts_column(field_name: str, ltype: str) -> tuple[str, str] | None:
    """Return EAC section-grounded ``(description, unit_scale)`` for a timeseries stem."""
    yaml_secs = _load_timeseries_yaml_sections()
    prefix = field_name.split("_", 1)[0].lower()
    sec = yaml_secs.get(field_name) or _EAVS_TS_PREFIX_SECTIONS.get(prefix)
    if sec is None:
        return None
    low = field_name.lower()
    human = field_name.replace("_", " ").strip()
    if low.endswith("_com"):
        unit = "text"
        desc = f"EAC EAVS {sec} free-text respondent comment ({field_name})."
    elif low.endswith("_str"):
        unit = "text"
        desc = f"EAC EAVS {sec} free-text description/model label ({field_name})."
    elif ltype == "string":
        unit = "text/code"
        desc = f"EAC EAVS {sec} text item ({human})."
    elif low.endswith("_use") or (
        prefix in _EAVS_TS_CODE_PREFIXES
        and not any(tok in low for tok in ("_count", "_tot", "_total"))
    ):
        unit = "category/code"
        desc = f"EAC EAVS {sec} usage/indicator code ({human}; 0=No, 1=Yes where binary)."
    elif re.search(r"_mod[123]$", low):
        unit = "category/code"
        desc = f"EAC EAVS {sec} equipment/system model code ({human})."
    else:
        unit = "count"
        desc = f"EAC EAVS {sec} reported count ({human})."
    return desc, unit


def _describe_state_rate_column(field_name: str) -> tuple[str, str] | None:
    """Return grounded ``(description, unit_scale)`` for derived state_rates columns."""
    suffix_specs: tuple[tuple[str, str, str], ...] = (
        (
            "_metric_coverage_share",
            "Metric-weight matched-jurisdiction coverage share for {base}.",
            "proportion [0, 1]",
        ),
        (
            "_voter_base_coverage_share",
            "Voter-base (regist_tot/turnout_tot) coverage share for {base}.",
            "proportion [0, 1]",
        ),
        (
            "_coverage_share",
            "Effective dual-coverage share (min of metric and voter-base) supporting {base}.",
            "proportion [0, 1]",
        ),
        (
            "_reporting_jurisdictions",
            "Count of matched reporting jurisdictions supporting {base}.",
            "count",
        ),
        (
            "_not_available_share",
            "Share of jurisdictions coded -99 (Data not available) for {base}.",
            "proportion [0, 1]",
        ),
        (
            "_not_applicable_share",
            "Share of jurisdictions coded -88 (Not applicable) for {base}.",
            "proportion [0, 1]",
        ),
    )
    for sfx, tmpl, unit in suffix_specs:
        if field_name.endswith(sfx):
            base = field_name[: -len(sfx)]
            return tmpl.format(base=base), unit
    return None


_SENTINEL_KEY_COLUMNS: frozenset[str] = frozenset(
    {"eavs_row_id", "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"}
)


def _county_mart_repeated_source_grain(table_name: str, field_name: str) -> str | None:
    """Return higher-level source grain for repeated non-additive columns on mart tables."""
    if table_name == "mart_1_turnout_residual_votes":
        if field_name in {"fvap_pevs_national_uocava_records", "fvap_pevs_series_count"}:
            return "national_year"
        return None
    if table_name == "mart_5_tech_audits_certification":
        if field_name in {
            "eac_certified_systems_total",
            "eac_vvsg_2_0_systems_total",
            "eac_accredited_vstls_total",
            "fedreg_eac_notice_count",
        }:
            return "national_year"
        return None
    if table_name == "mart_2_mail_rejection_lost_votes":
        if field_name == "dropped_muni_voter_share" or field_name.startswith(
            ("state_mail_", "state_cured_", "lif_")
        ):
            return "state_year"
        return None
    if table_name == "mart_3_list_maintenance_policy":
        if field_name in {
            "dropped_muni_voter_share",
            "has_policy_survey",
            "has_jansa_dori",
            "state_nvra_removals_statewide",
        } or field_name.startswith(
            (
                "state_confnotc_",
                "eric_member_",
                "covi_",
                "sdi_",
                "map_",
                "jloffredo_",
                "legiscan_",
                "openstates_",
                "lif_",
                "jansa_",
            )
        ):
            return "state_year"
        return None
    if table_name == "mart_4_polling_access_voter_exp":
        if field_name == "dropped_muni_voter_share" or field_name.startswith(
            ("state_dropbox_", "publici_state_", "spae_state_", "ces_state_")
        ):
            return "state_year"
        return None
    if table_name == "mart_6_governance_finance_shocks":
        if field_name.startswith("evic_natl_tier_"):
            return "national_size_tier_year"
        if field_name in {
            "dropped_muni_voter_share",
            "fema_state_has_tribal_decl",
        } or field_name.startswith(
            ("hava_state_", "bpc_state_", "voteview_", "alarm_cd2020_", "state_cf_")
        ):
            return "state_year"
        return None
    if table_name == "mart_7_equity_disability_tribal_litigation":
        if field_name in {
            "dropped_muni_voter_share",
            "is_self_reported_race_state",
            "cps_hur_achen_raked_flag",
        } or field_name.startswith(
            ("cps_raked_", "state_vra_", "state_courtlistener_", "state_felony_disenfranchised_")
        ):
            return "state_year"
        return None
    return None


def _infer_unit_scale(
    field_name: str,
    prop: Mapping[str, Any],
    concept_def: ConceptDef | None,
    *,
    table_name: str | None = None,
) -> str:
    """Return a concise machine-readable unit/scale label for an ODCS property."""
    if table_name is not None and (table_name, field_name) in _TABLE_COLUMN_DESCRIPTION_AND_UNIT:
        return _TABLE_COLUMN_DESCRIPTION_AND_UNIT[(table_name, field_name)][1]
    if table_name == "timeseries_sentinels" and field_name not in _SENTINEL_KEY_COLUMNS:
        return "category/code"
    if field_name in _COLUMN_DESCRIPTION_AND_UNIT:
        return _COLUMN_DESCRIPTION_AND_UNIT[field_name][1]
    if field_name in _NON_MART_COLUMN_DESCRIPTIONS:
        return _NON_MART_COLUMN_DESCRIPTIONS[field_name][1]
    low = field_name.lower()
    ltype = str(prop.get("logicalType") or "")
    if concept_def is not None:
        if concept_def.key == "election-year":
            return "year"
        if concept_def.kind == "identifier":
            if any(tok in concept_def.key for tok in ("fips", "cd-", "zcta", "geoid")):
                return "FIPS/GEOID"
            return "identifier"
        if concept_def.key == "election-spend-capital-usd":
            return "USD (signed)"
        if concept_def.key.endswith("-usd"):
            return "USD"
    if low == "year":
        return "year"
    if table_name == "state_rates":
        sr_hit = _describe_state_rate_column(field_name)
        if sr_hit is not None:
            return sr_hit[1]
    if table_name in {"timeseries", "state_rates", "eavs_medsl_presidential"}:
        ts_hit = _describe_eavs_ts_column(field_name, ltype)
        if ts_hit is not None:
            return ts_hit[1]
    if ltype == "boolean" or low.endswith("_flag") or low.startswith(("is_", "has_")):
        return "boolean"
    if low in {"election_year", "fiscal_year", "survey_year"} or low.endswith(
        ("_year", "_vintage")
    ):
        return "year" if "vintage" not in low or ltype == "integer" else "category/code"
    if low.endswith("_usd") or "_usd_" in low:
        return "USD"
    if low.endswith("_minutes") or "_min_" in low:
        return "minutes"
    if low.endswith("_days") or "_days_" in low:
        return "days"
    if low.endswith("_miles"):
        return "miles"
    if low.endswith("_mm"):
        return "mm"
    if low.endswith(("_pct", "_percent")) or low.startswith("pct_"):
        return "percentage points [0, 100]"
    if low.endswith("_ratio"):
        return "ratio"
    if low.endswith(("_fips", "_geoid", "fipscode", "fips_10_digit", "cd_geoid")):
        return "FIPS/GEOID"
    if (
        low == "code"
        or low.endswith("_code")
        or "_code_" in low
        or "rucc" in low
        or "uic" in low
        or "sentinel_code" in low
        or "epb_encodebmd" in low
    ) and ltype in {"integer", "string"}:
        return "category/code"
    if ltype == "integer" or low.endswith(
        ("_count", "_tot", "_total", "_votes", "_jurisdictions", "_num", "_den", "_n")
    ):
        return "count"
    if ltype == "number" and (
        low.endswith(("_share", "_rate", "_prob", "_weight"))
        or "_rate_" in low
        or "_share_" in low
        or low.startswith(("rpl_", "ep_"))
    ):
        if low.startswith("ep_"):
            return "percentage points [0, 100]"
        return "proportion [0, 1]"
    if ltype in {"date", "timestamp", "time"}:
        return ltype
    if ltype == "array":
        return "array"
    if ltype == "number":
        return "numeric"
    return "text/code"


def _infer_property_description(
    field_name: str,
    prop: Mapping[str, Any],
    spec: DatasetSpec,
    concept_def: ConceptDef | None,
    unit_scale: str,
) -> str:
    """Return a non-empty, informative description including explicit unit/scale."""
    tbl_key = (spec.table_name, field_name)
    if tbl_key in _TABLE_COLUMN_DESCRIPTION_AND_UNIT:
        return _TABLE_COLUMN_DESCRIPTION_AND_UNIT[tbl_key][0]
    if spec.table_name == "timeseries_sentinels" and field_name not in _SENTINEL_KEY_COLUMNS:
        ts_hit = _describe_eavs_ts_column(field_name, "number")
        base_desc = ts_hit[0] if ts_hit is not None else f"EAVS item '{field_name}'."
        return (
            "EAC missingness sentinel code (-66 not asked / -77 valid skip / -88 not applicable / "
            f"-99 data not available) for: {base_desc}"
        )
    if field_name in _COLUMN_DESCRIPTION_AND_UNIT:
        return _COLUMN_DESCRIPTION_AND_UNIT[field_name][0]
    if field_name in _NON_MART_COLUMN_DESCRIPTIONS:
        return _NON_MART_COLUMN_DESCRIPTIONS[field_name][0]
    if (
        concept_def is not None
        and concept_def.description.strip()
        and (concept_def.key == "election-year" or concept_def.kind == "identifier")
    ):
        base_desc = concept_def.description.strip().rstrip(".")
        return f"{base_desc} (unit/scale: {unit_scale})."
    if field_name.lower() == "year":
        return f"Four-digit federal or state election cycle year (unit/scale: {unit_scale})."
    if spec.table_name == "state_rates":
        sr_hit = _describe_state_rate_column(field_name)
        if sr_hit is not None:
            return sr_hit[0]
    if spec.table_name in {"timeseries", "state_rates", "eavs_medsl_presidential"}:
        ts_hit = _describe_eavs_ts_column(field_name, str(prop.get("logicalType") or ""))
        if ts_hit is not None:
            return ts_hit[0]
    if concept_def is not None and concept_def.description.strip():
        base_desc = concept_def.description.strip().rstrip(".")
        return f"{base_desc} (unit/scale: {unit_scale})."
    human = field_name.replace("_", " ").strip()
    desc = f"{spec.table_name} column '{field_name}' ({human}; unit/scale: {unit_scale})."
    if spec.table_name == "mart_4_polling_access_voter_exp" and field_name.startswith("lodes_"):
        desc += (
            " Static latest-vintage cross-sectional covariate (look-ahead when "
            "lodes_od_year > Year)."
        )
    elif spec.table_name == "mart_7_equity_disability_tribal_litigation" and field_name.startswith(
        "urban_ed_"
    ):
        desc += (
            " Static latest-vintage cross-sectional covariate (look-ahead when "
            "urban_ed_data_year > Year on 2020/2022 cycles)."
        )
    elif spec.table_name == "mart_3_list_maintenance_policy" and field_name.startswith("map_"):
        desc += " Forward-looking map_score_year=2026 snapshot applied to Year >= 2024."
    return desc


_NON_ADDITIVE_UNIT_SUBSTRINGS: tuple[str, ...] = (
    "proportion",
    "ratio",
    "percent",
    "percentage",
    "per 100k",
    "usd/voter",
    "usd/capita",
    "usd/ballot",
    "voters/",
    "index",
    "z-score",
    "minutes",
    "degrees celsius",
    "score",
    "date string",
    "identifier",
    "fips/geoid",
    "boolean",
    "text",
    "category/code",
    "binary indicator",
    "mean count",
    "expected seats",
    "metric unit",
    "weighted denominator",
)
_NON_ADDITIVE_UNIT_TOKEN_RE = re.compile(
    r"\b(?:rate|rank|days|miles|mm|year|date|timestamp|time)\b"
)


def _is_non_additive_unit_scale(unit_scale: str) -> bool:
    """Return True when ``unit_scale`` denotes an intensive, categorical, or non-summable value."""
    low = unit_scale.strip().lower()
    if any(tok in low for tok in _NON_ADDITIVE_UNIT_SUBSTRINGS):
        return True
    return bool(_NON_ADDITIVE_UNIT_TOKEN_RE.search(low))


def build_odcs_contract(
    schema: pa.Schema,
    spec: DatasetSpec,
    *,
    enforce_concept_types: bool = True,
    definition_rel_prefix: str | None = None,
) -> dict[str, Any]:
    """Mechanically build a deterministic ODCS v3.2.0 DataContract from a PyArrow Schema.

    When `enforce_concept_types=True` (default), fails closed if any concept-tagged column's
    physical Arrow type diverges from its canonical type in :data:`CONCEPT_REGISTRY`.
    When `definition_rel_prefix` is provided (e.g. ``'../definitions'``), each concept-tagged
    property also emits an ODCS `authoritativeDefinitions` entry pointing to its standalone
    DDK definition file so DDK's `CatalogBuilder.concepts()` ingests it automatically.
    """
    col_names = [f.name for f in schema]
    if not col_names:
        raise ValueError(f"Cannot build ODCS contract for zero-column schema ({spec.dataset_id}).")
    missing_pk = [k for k in spec.primary_key if k not in col_names]
    if missing_pk:
        raise ValueError(f"DatasetSpec {spec.dataset_id} primary_key missing columns: {missing_pk}")
    for uk in spec.unique_keys:
        missing_uk = [k for k in uk if k not in col_names]
        if not uk or missing_uk:
            raise ValueError(
                f"DatasetSpec {spec.dataset_id} unique_keys {uk!r} missing columns: {missing_uk}"
            )
    missing_concepts = [c for c in spec.concept_tags if c not in col_names]
    if missing_concepts:
        raise ValueError(
            f"DatasetSpec {spec.dataset_id} concept_tags missing columns: {missing_concepts}"
        )
    missing_constraint_cols = [c for c in spec.column_constraints if c not in col_names]
    if missing_constraint_cols:
        raise ValueError(
            f"DatasetSpec {spec.dataset_id} column_constraints missing columns: "
            f"{missing_constraint_cols}"
        )
    for rel in spec.relationships:
        missing_rel_cols = [c for c in rel.from_columns if c not in col_names]
        if missing_rel_cols:
            raise ValueError(
                f"DatasetSpec {spec.dataset_id} relationship to {rel.to_dataset!r} "
                f"references missing source columns: {missing_rel_cols}"
            )
        if rel.when_equals is not None:
            w_col, w_val = rel.when_equals
            if w_col not in col_names:
                raise ValueError(
                    f"DatasetSpec {spec.dataset_id} relationship to {rel.to_dataset!r} "
                    f"when_equals references missing columns {[w_col]}."
                )
            if rel.cardinality in {"one_to_one", "one_to_many"} and w_col in rel.from_columns:
                raise ValueError(
                    f"DatasetSpec {spec.dataset_id} relationship to {rel.to_dataset!r} "
                    f"when_equals column {w_col!r} overlaps unique source key columns "
                    f"{rel.from_columns!r}."
                )
            wanted_w = _when_value_logical_type(w_val)
            actual_w = arrow_type_to_odcs(schema.field(w_col).type, field_name=w_col).get(
                "logicalType"
            )
            if wanted_w is None or actual_w != wanted_w:
                raise ValueError(
                    f"DatasetSpec {spec.dataset_id} relationship to {rel.to_dataset!r} "
                    f"when_equals field {w_col!r} has logicalType {actual_w!r}, "
                    f"expected {wanted_w!r} for value {w_val!r}."
                )

    table_name = _sanitize_odcs_table_name(spec.table_name)
    merged_concepts = _column_concepts(spec, col_names)

    pk_pos = {k: i + 1 for i, k in enumerate(spec.primary_key)}
    single_unique_cols = {uk[0] for uk in spec.unique_keys if len(uk) == 1}
    properties: list[dict[str, Any]] = []
    for fld in schema:
        prop: dict[str, Any] = {"name": fld.name}
        prop.update(arrow_type_to_odcs(fld.type, field_name=fld.name))
        prop["required"] = not fld.nullable
        if fld.name in pk_pos:
            prop["primaryKey"] = True
            prop["primaryKeyPosition"] = pk_pos[fld.name]
        if fld.name in single_unique_cols and spec.primary_key != (fld.name,):
            prop["unique"] = True
        cdef: ConceptDef | None = None
        cprops: list[dict[str, Any]] = []
        if fld.name in merged_concepts:
            cdef = _resolve_concept(merged_concepts[fld.name])
            actual_sig = _property_type_signature(prop)
            if enforce_concept_types and actual_sig != cdef.type_signature:
                raise ValueError(
                    f"Concept type mismatch in {spec.dataset_id}.{fld.name} ({cdef.urn}): "
                    f"actual={actual_sig!r} != canonical={cdef.type_signature!r}."
                )
            if cdef.pattern and prop.get("physicalType") in {"Utf8", "LargeUtf8"}:
                opts = dict(prop.get("logicalTypeOptions") or {})
                opts["pattern"] = cdef.pattern
                prop["logicalTypeOptions"] = opts
            if definition_rel_prefix is not None:
                def_url = posixpath.join(definition_rel_prefix, f"{cdef.key}.json")
                prop["authoritativeDefinitions"] = [{"type": "definition", "url": def_url}]
            cprops.extend(
                [
                    {"vendor": "ddk", "property": "concept", "value": cdef.urn},
                    {"vendor": "ddk", "property": "conceptKind", "value": cdef.kind},
                    {"vendor": "ddk", "property": "conceptDescription", "value": cdef.description},
                ]
            )
            if cdef.exact_match:
                cprops.append(
                    {
                        "vendor": "ddk",
                        "property": "exactMatch",
                        "value": list(cdef.exact_match),
                    }
                )
            if cdef.close_match:
                cprops.append(
                    {
                        "vendor": "ddk",
                        "property": "closeMatch",
                        "value": list(cdef.close_match),
                    }
                )
        unit_scale = _infer_unit_scale(fld.name, prop, cdef, table_name=spec.table_name)
        prop["description"] = _infer_property_description(fld.name, prop, spec, cdef, unit_scale)
        cprops.append({"vendor": "ddk", "property": "unit_scale", "value": unit_scale})
        cprops.append({"vendor": "ddk", "property": "required_tier", "value": spec.tier})
        repeated_grain = _county_mart_repeated_source_grain(spec.table_name, fld.name)
        if repeated_grain is not None:
            cprops.append({"vendor": "ddk", "property": "is_additive", "value": False})
            cprops.append({"vendor": "ddk", "property": "source_grain", "value": repeated_grain})
        elif _is_non_additive_unit_scale(unit_scale):
            cprops.append({"vendor": "ddk", "property": "is_additive", "value": False})
        prop["customProperties"] = cprops
        if fld.name in spec.column_constraints:
            _apply_column_constraints(
                prop,
                spec.column_constraints[fld.name],
                context=f"DatasetSpec {spec.dataset_id}.{fld.name}",
            )
        properties.append(prop)

    wording = PLAIN_WORDING.get(table_name)
    schema_obj: dict[str, Any] = {
        "id": table_name,
        "name": table_name,
        "physicalName": spec.physical_name or f"{table_name}.parquet",
        "logicalType": "object",
        "physicalType": "parquet",
        "description": spec.description or f"Normalized {table_name} Parquet table.",
        "properties": properties,
    }
    if wording:
        schema_obj["businessName"] = wording.title
        schema_obj["description"] = wording.description
        schema_obj["dataGranularityDescription"] = wording.row_meaning
    if spec.quality:
        validated_quality = _validate_odcs_quality_rules(
            spec.quality,
            context=f"DatasetSpec {spec.dataset_id}",
        )
        for q_idx, q_rule in enumerate(validated_quality):
            ref_cols = _quality_rule_referenced_columns(q_rule)
            if q_rule.get("metric") == "duplicateValues" and ref_cols:
                missing_q_cols = sorted(ref_cols - set(col_names))
                if missing_q_cols:
                    raise ValueError(
                        f"DatasetSpec {spec.dataset_id} quality[{q_idx}] duplicateValues "
                        f"references missing columns: {missing_q_cols}"
                    )
        schema_obj["quality"] = validated_quality
    if spec.primary_key:
        schema_obj["customProperties"] = [
            {"vendor": "ddk", "property": "rowIdentity", "value": list(spec.primary_key)}
        ]
    if spec.relationships:
        schema_obj["relationships"] = [
            rel.to_odcs_dict(from_table=table_name) for rel in spec.relationships
        ]

    effective_role = _validate_ddk_layer_contract(spec, context=f"DatasetSpec {spec.dataset_id}")
    effective_layer = _effective_ddk_layer(spec)
    effective_product = _effective_product_alias(spec)
    contract_custom_props: list[dict[str, Any]] = [
        {"vendor": "ddk", "property": "mappingProfile", "value": DDK_ARROW_EXACT_PROFILE},
        {"vendor": "ddk", "property": "observerProfile", "value": DDK_ARROW_OBSERVER_PROFILE},
        {"vendor": "ddk", "property": "layer", "value": effective_layer},
        {"vendor": "eavs", "property": "ddk_role", "value": effective_role},
        {"vendor": "eavs", "property": "origin", "value": spec.origin},
        {"vendor": "eavs", "property": "tier", "value": spec.tier},
        {"vendor": "eavs", "property": "entity_grain", "value": spec.entity_grain},
        {"vendor": "eavs", "property": "pii_status", "value": spec.pii_status},
        {"vendor": "eavs", "property": "visibility", "value": spec.visibility},
        {"vendor": "eavs", "property": "product_alias", "value": effective_product},
    ]
    if spec.series is not None:
        contract_custom_props.append(
            {"vendor": "ddk", "property": "series", "value": spec.series.to_ddk_dict()}
        )
    if spec.origin == "model" and spec.model_method is not None:
        contract_custom_props.append(
            {"vendor": "eavs", "property": "model", "value": spec.model_method.to_ddk_dict()}
        )
    if spec.derived_from:
        contract_custom_props.append(
            {
                "vendor": "eavs",
                "property": "derived_from",
                "value": _normalize_derived_from(spec.derived_from),
            }
        )
    if spec.caveats:
        contract_custom_props.append(
            {"vendor": "eavs", "property": "caveats", "value": list(spec.caveats)}
        )

    # Strip all colon-prefixed machine tags (role:*, origin:*, tier:*, grain:*, visibility:*,
    # layer:*) from ODCS tags so DDK discovery facets show clean human domain topics only.
    tags = sorted(
        {
            str(tag).strip()
            for tag in spec.tags
            if isinstance(tag, str) and tag.strip() and ":" not in tag
        }
    )

    description_obj: dict[str, str] = {
        "purpose": wording.description
        if wording
        else spec.description
        or f"Deterministic ODCS {ODCS_API_VERSION} DataContract for {spec.dataset_id}.",
    }
    if wording and spec.description:
        contract_custom_props.append(
            {"vendor": "eavs", "property": "technicalNotes", "value": spec.description}
        )
    if spec.caveats:
        description_obj["limitations"] = " ".join(spec.caveats)

    return {
        "apiVersion": ODCS_API_VERSION,
        "kind": "DataContract",
        "id": f"urn:eavs-clc:odcs:{spec.dataset_id}",
        "version": ODCS_CONTRACT_VERSION,
        "name": wording.title if wording else f"eavs_clc {table_name}",
        "status": "active",
        "domain": spec.domain,
        "dataProduct": spec.domain,
        "description": description_obj,
        "tags": tags,
        "customProperties": contract_custom_props,
        "schema": [schema_obj],
    }


def build_odcs_contract_from_parquet(
    parquet_path: Path,
    spec: DatasetSpec,
    *,
    enforce_concept_types: bool = True,
    definition_rel_prefix: str | None = None,
) -> dict[str, Any]:
    """Read Parquet Arrow footer metadata (zero row reads) and emit an ODCS v3.2.0 contract."""
    schema = pq.read_schema(Path(parquet_path))
    return build_odcs_contract(
        schema,
        spec,
        enforce_concept_types=enforce_concept_types,
        definition_rel_prefix=definition_rel_prefix,
    )


def verify_odcs_arrow_parity(
    parquet_or_schema: Path | pa.Schema | pq.ParquetFile,
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
) -> list[str]:
    """Return list of exact Arrow parity drift diagnostics (empty list == 100% parity)."""
    errors: list[str] = []
    if contract.get("apiVersion") != ODCS_API_VERSION:
        errors.append(
            f"Expected apiVersion={ODCS_API_VERSION!r}, got {contract.get('apiVersion')!r}."
        )
    if contract.get("kind") != "DataContract":
        errors.append(f"Expected kind='DataContract', got {contract.get('kind')!r}.")

    schema_list = contract.get("schema")
    if not isinstance(schema_list, Sequence) or not schema_list:
        return [*errors, "Contract missing non-empty 'schema' array."]

    target_obj: Mapping[str, Any] | None = None
    if table_name is None:
        if len(schema_list) != 1:
            return [
                *errors,
                f"Contract has {len(schema_list)} schema objects; pass table_name to select one.",
            ]
        target_obj = schema_list[0]
    else:
        for obj in schema_list:
            if isinstance(obj, Mapping) and obj.get("name") == table_name:
                target_obj = obj
                break
        if target_obj is None:
            return [*errors, f"Table {table_name!r} not found in ODCS contract schema."]

    if isinstance(parquet_or_schema, pa.Schema):
        actual = parquet_or_schema
    elif isinstance(parquet_or_schema, pq.ParquetFile):
        actual = parquet_or_schema.schema_arrow
    else:
        pq_path = Path(parquet_or_schema)
        try:
            actual = pq.read_schema(pq_path)
        except (pa.ArrowInvalid, OSError) as exc:
            return [*errors, f"Unreadable or corrupt Parquet file {pq_path.name}: {exc}"]
    props = target_obj.get("properties")
    if not isinstance(props, Sequence) or not props:
        return [*errors, "ODCS schema object missing non-empty 'properties'."]

    actual_names = [f.name for f in actual]
    declared_names = [str(p.get("name")) for p in props]
    if actual_names != declared_names:
        errors.append(
            f"Column name/order mismatch: actual={actual_names[:10]} vs "
            f"declared={declared_names[:10]} (len {len(actual_names)} vs {len(declared_names)})."
        )
        return errors

    for fld, prop in zip(actual, props, strict=True):
        try:
            expected_type = odcs_property_to_arrow(prop)
        except ValueError as exc:
            errors.append(f"Column {fld.name!r}: invalid ODCS declaration ({exc}).")
            continue
        if fld.type != expected_type:
            errors.append(
                f"Column {fld.name!r}: Arrow type mismatch actual={fld.type!r} "
                f"vs declared={expected_type!r}."
            )
        expected_nullable = not bool(prop.get("required", False))
        if fld.nullable != expected_nullable:
            errors.append(
                f"Column {fld.name!r}: nullability mismatch actual={fld.nullable} "
                f"vs declared={expected_nullable}."
            )
    return errors


def assert_odcs_arrow_parity(
    parquet_or_schema: Path | pa.Schema,
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
) -> None:
    """Fail closed if Parquet/Arrow schema diverges from its ODCS v3.2.0 DataContract."""
    errors = verify_odcs_arrow_parity(parquet_or_schema, contract, table_name=table_name)
    if errors:
        raise ValueError("ODCS Arrow schema parity failure:\n- " + "\n- ".join(errors))


def write_odcs_contract(contract: Mapping[str, Any], out_path: Path) -> Path:
    """Atomically write an ODCS v3.2.0 DataContract JSON file with `0o644` permissions."""
    payload = json.dumps(contract, indent=2, ensure_ascii=False) + "\n"
    return write_text_atomic(payload, Path(out_path), encoding="utf-8")


# ---------------------------------------------------------------------------
# Full-Catalog ODCS v3.2.0 Emitter & Parity Verifier (3-Bucket Model)
# ---------------------------------------------------------------------------

_CATALOG_PARQUET_BUCKETS: tuple[str, ...] = ("cleaned", "external", "enriched", "processed")
_INTERNAL_VISIBILITY_TOKENS: tuple[str, ...] = (
    "sentinel",
    "anomal",
    "missingness",
    "diagnostic",
    "raw_check",
)
_VALID_ENTITY_GRAINS: frozenset[str] = frozenset(
    {"voter_aggregate", "public_facility", "election_office", "public_official"}
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)
_COUNTY_2022_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning Regions).",
)
_COUNTY_2020_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2020",),
    to_dataset="dim_county_2020",
    to_columns=("county_fips_2020",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2020 (Census 2020 / CT legacy counties).",
)
# The table that lists every value of each shared identifier. A column tagged with the concept links
# to its list, so a spec declares only the links that a tag cannot express.
_IDENTIFIER_LISTS: dict[str, RelationshipSpec] = {
    "state-abbr": _STATE_DIM_REL,
    "county-fips-2020": _COUNTY_2020_DIM_REL,
    "county-fips-2022": _COUNTY_2022_DIM_REL,
    "cd-118": RelationshipSpec(
        from_columns=("cd_geoid_118",),
        to_dataset="dim_cd_118",
        to_columns=("cd_geoid_118",),
        description="Foreign key to single-PK dim_cd_118.",
    ),
    "cd-119": RelationshipSpec(
        from_columns=("cd_geoid_119",),
        to_dataset="dim_cd_119",
        to_columns=("cd_geoid_119",),
        description="Foreign key to single-PK dim_cd_119.",
    ),
    "cd-120": RelationshipSpec(
        from_columns=("cd_geoid_120",),
        to_dataset="dim_cd_120",
        to_columns=("cd_geoid_120",),
        description="Foreign key to single-PK dim_cd_120.",
    ),
    "census-block-2020": RelationshipSpec(
        from_columns=("block_geoid_2020",),
        to_dataset="census_rdo_2027_bef_cd120_sld26",
        to_columns=("block_geoid_2020",),
        description="The 2020 Census block, with its 120th Congress and 2026 state districts.",
    ),
}
_TIMESERIES_JURISDICTION_REL = RelationshipSpec(
    from_columns=("Year", "FIPSCode"),
    to_dataset="timeseries",
    to_columns=("Year", "FIPSCode"),
    cardinality="many_to_many",
    description=(
        "The jurisdiction's survey row for that year. One 2012 FIPSCode names two jurisdictions; "
        "every later code names one."
    ),
)
_TIMESERIES_ROW_1TO1_REL = RelationshipSpec(
    from_columns=("eavs_row_id",),
    to_dataset="timeseries",
    to_columns=("eavs_row_id",),
    relationship_type="foreignKey",
    cardinality="one_to_one",
    description="1:1 jurisdiction-cycle row anchor joining Core EAVS timeseries.",
)
_TIMESERIES_ROW_MTO1_REL = RelationshipSpec(
    from_columns=("eavs_row_id",),
    to_dataset="timeseries",
    to_columns=("eavs_row_id",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Many-to-one row anchor joining Core EAVS timeseries.",
)

# Path-suffix overrides for multi-directory basenames (e.g. USDA ERS RUCC/2023.parquet).
_PATH_SUFFIX_SPEC_KEYS: dict[str, str] = {
    "rucc/2023.parquet": "usda_ers_rucc_2023",
    "uic/2024.parquet": "usda_ers_uic_2024",
    "ersct/2025.parquet": "usda_ers_ersct_2025",
}

CORE_DATASET_SPECS: dict[str, DatasetSpec] = {
    # --- L2 Single-Column-PK Dimension & Bitemporal Bridge Anchors ---
    "dim_state": DatasetSpec(
        dataset_id="eavs_dim_state",
        table_name="dim_state",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("State_Abbr",),
        unique_keys=(("state_fips",),),
        column_constraints=_with_not_null_rules(
            {
                "State_Abbr": {"minLength": 2, "maxLength": 2},
                "state_fips": {"minLength": 2, "maxLength": 2},
                "state_full": {"minLength": 2},
                "eavs_reporting_grain": {
                    "enum": (
                        "county",
                        "municipality",
                        "county_and_board",
                        "statewide",
                        "territory_statewide",
                    )
                },
                "admin_authority_grain": {
                    "enum": (
                        "county",
                        "municipality",
                        "municipality_and_county",
                        "mixed",
                        "statewide",
                        "territory_statewide",
                    )
                },
            },
            (
                "State_Abbr",
                "state_fips",
                "eavs_reporting_grain",
                "admin_authority_grain",
                "has_county_election_admin",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "dim-state-has-county-admin-consistency",
                '"admin_authority_grain" IS NULL OR "has_county_election_admin" IS NULL '
                "OR (\"admin_authority_grain\" IN ('county', 'mixed', "
                "'municipality_and_county') AND NOT \"has_county_election_admin\") "
                "OR (\"admin_authority_grain\" IN ('municipality', 'statewide', "
                "'territory_statewide') AND \"has_county_election_admin\")",
                "has_county_election_admin must be non-null TRUE iff admin_authority_grain is "
                "county, mixed, or municipality_and_county.",
            ),
        ),
        description=(
            "Single-PK dimension anchor for the 56 EAVS states, DC, and U.S. territories "
            "(State_Abbr, state_fips, state_full, ocd_id, is_territory, and NIST SP 1500-100r2 "
            "governance grain metadata)."
        ),
        physical_name="dim_state.parquet",
        tags=("dimension", "anchor", "eavs", "state"),
    ),
    "dim_county_2020": DatasetSpec(
        dataset_id="eavs_dim_county_2020",
        table_name="dim_county_2020",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("county_fips_2020",),
        column_constraints=_with_not_null_rules(
            {
                "county_fips_2020": {"minLength": 5, "maxLength": 5},
                "state_fips": {"minLength": 2, "maxLength": 2},
            },
            ("county_fips_2020", "is_ct_legacy_county"),
        ),
        quality=(
            _sql_zero_rule(
                "ct-legacy-county-flag",
                '"is_ct_legacy_county" IS NULL OR "county_fips_2020" IS NULL '
                'OR ("is_ct_legacy_county" AND "county_fips_2020" NOT LIKE \'090%\') '
                'OR (NOT "is_ct_legacy_county" AND "county_fips_2020" LIKE \'090%\')',
                "is_ct_legacy_county must be non-null TRUE iff county_fips_2020 starts with 090.",
            ),
        ),
        description=(
            "Single-PK dimension anchor for Census 2020 county/equivalent FIPS codes "
            "(retains CT legacy counties 09001-09015 and historical override codes)."
        ),
        physical_name="dim_county_2020.parquet",
        tags=("dimension", "anchor", "eavs", "county", "bitemporal"),
    ),
    "dim_county_2022": DatasetSpec(
        dataset_id="eavs_dim_county_2022",
        table_name="dim_county_2022",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("county_fips_2022",),
        column_constraints=_with_not_null_rules(
            {
                "county_fips_2022": {"minLength": 5, "maxLength": 5},
                "state_fips": {"minLength": 2, "maxLength": 2},
                "eavs_reporting_grain": {
                    "enum": (
                        "county",
                        "municipality",
                        "county_and_board",
                        "statewide",
                        "territory_statewide",
                    )
                },
            },
            (
                "county_fips_2022",
                "is_ct_planning_region",
                "is_statistical_county_rollup",
                "eavs_reporting_grain",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "ct-planning-region-flag",
                '"is_ct_planning_region" IS NULL OR "county_fips_2022" IS NULL '
                'OR ("is_ct_planning_region" AND "county_fips_2022" NOT LIKE \'091%\') '
                'OR (NOT "is_ct_planning_region" AND "county_fips_2022" LIKE \'091%\')',
                "is_ct_planning_region must be non-null TRUE iff county_fips_2022 starts with 091.",
            ),
            _sql_zero_rule(
                "dim-county-2022-statistical-rollup-consistency",
                '"eavs_reporting_grain" IS NULL OR "is_statistical_county_rollup" IS NULL '
                "OR (\"eavs_reporting_grain\" = 'municipality' "
                'AND NOT "is_statistical_county_rollup") '
                "OR (\"eavs_reporting_grain\" <> 'municipality' "
                'AND "is_statistical_county_rollup")',
                "is_statistical_county_rollup must be non-null TRUE iff eavs_reporting_grain "
                "is 'municipality'.",
            ),
        ),
        description=(
            "Single-PK dimension anchor for Census 2022+ county/equivalent FIPS codes "
            "(uses CT Planning Regions 09110-09190 and tags statistical municipal rollups)."
        ),
        physical_name="dim_county_2022.parquet",
        tags=("dimension", "anchor", "eavs", "county", "bitemporal"),
    ),
    "dim_cd_118": DatasetSpec(
        dataset_id="eavs_dim_cd_118",
        table_name="dim_cd_118",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("cd_geoid_118",),
        unique_keys=(("cd_name",),),
        column_constraints=_with_not_null_rules(
            {
                "cd_code": {"minLength": 2, "maxLength": 2, "pattern": r"^[0-9]{2}$"},
                "hud_cd_geoid": {
                    "minLength": 4,
                    "maxLength": 4,
                    "pattern": r"^[0-9]{4}$",
                },
            },
            ("cd_geoid_118", "cd_code", "cd_name"),
        ),
        quality=(
            _sql_zero_rule(
                "dim-cd-118-statutory-no-zz",
                "\"cd_code\" = 'ZZ' OR \"cd_geoid_118\" LIKE '%ZZ'",
                "dim_cd_118 must exclude non-statutory Census ZZ water-sliver codes.",
            ),
            _sql_zero_rule(
                "dim-cd-118-unique-cd-name",
                '"cd_name" IS NULL OR "cd_name" IN ('
                'SELECT "cd_name" FROM ${object} GROUP BY "cd_name" HAVING COUNT(*) > 1)',
                "Every statutory 118th Congress district must have a non-null unique cd_name.",
            ),
        ),
        description=(
            "Single-PK dimension anchor for the 441 statutory 118th U.S. Congressional Districts "
            "(Census-canonical GEOIDs including 1198/7298 with hud_cd_geoid alias, excluding ZZ)."
        ),
        physical_name="dim_cd_118.parquet",
        tags=("dimension", "anchor", "eavs", "cd118"),
    ),
    "dim_cd_119": DatasetSpec(
        dataset_id="eavs_dim_cd_119",
        table_name="dim_cd_119",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("cd_geoid_119",),
        unique_keys=(("cd_name",),),
        column_constraints=_with_not_null_rules(
            {
                "cd_code": {"minLength": 2, "maxLength": 2, "pattern": r"^[0-9]{2}$"},
                "hud_cd_geoid": {
                    "minLength": 4,
                    "maxLength": 4,
                    "pattern": r"^[0-9]{4}$",
                },
            },
            ("cd_geoid_119", "cd_code", "cd_name"),
        ),
        quality=(
            _sql_zero_rule(
                "dim-cd-119-statutory-no-zz",
                "\"cd_code\" = 'ZZ' OR \"cd_geoid_119\" LIKE '%ZZ'",
                "dim_cd_119 must exclude non-statutory Census ZZ water-sliver codes.",
            ),
            _sql_zero_rule(
                "dim-cd-119-unique-cd-name",
                '"cd_name" IS NULL OR "cd_name" IN ('
                'SELECT "cd_name" FROM ${object} GROUP BY "cd_name" HAVING COUNT(*) > 1)',
                "Every statutory 119th Congress district must have a non-null unique cd_name.",
            ),
        ),
        description=(
            "Single-PK dimension anchor for the 441 statutory 119th U.S. Congressional Districts "
            "(Census-canonical GEOIDs including 1198/7298 with hud_cd_geoid alias, excluding ZZ)."
        ),
        physical_name="dim_cd_119.parquet",
        tags=("dimension", "anchor", "eavs", "cd119"),
    ),
    "dim_cd_120": DatasetSpec(
        dataset_id="eavs_dim_cd_120",
        table_name="dim_cd_120",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("cd_geoid_120",),
        unique_keys=(("cd_name",),),
        column_constraints=_with_not_null_rules(
            {
                "cd_code": {"minLength": 2, "maxLength": 2, "pattern": r"^[0-9]{2}$"},
                "hud_cd_geoid": {
                    "minLength": 4,
                    "maxLength": 4,
                    "pattern": r"^[0-9]{4}$",
                },
            },
            ("cd_geoid_120", "cd_code", "cd_name"),
        ),
        quality=(
            _sql_zero_rule(
                "dim-cd-120-statutory-no-zz",
                "\"cd_code\" = 'ZZ' OR \"cd_geoid_120\" LIKE '%ZZ'",
                "dim_cd_120 must exclude non-statutory Census ZZ water-sliver codes.",
            ),
            _sql_zero_rule(
                "dim-cd-120-unique-cd-name",
                '"cd_name" IS NULL OR "cd_name" IN ('
                'SELECT "cd_name" FROM ${object} GROUP BY "cd_name" HAVING COUNT(*) > 1)',
                "Every statutory 120th Congress district must have a non-null unique cd_name.",
            ),
        ),
        description=(
            "Single-PK dimension anchor for the 441 statutory 120th U.S. Congressional Districts "
            "(Census-canonical GEOIDs including 1198/7298 with hud_cd_geoid alias, excluding ZZ)."
        ),
        physical_name="dim_cd_120.parquet",
        tags=("dimension", "anchor", "eavs", "cd120"),
    ),
    "bridge_county_2020_2022": DatasetSpec(
        dataset_id="eavs_bridge_county_2020_2022",
        table_name="bridge_county_2020_2022",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("county_fips_2020", "county_fips_2022"),
        column_constraints=_with_not_null_rules(
            {
                "bitemporal_relation_type": {
                    "enum": ("merged_bedford", "renamed_1to1", "split_m2m_ct_towns", "unchanged")
                },
                "ct_town_count": {"minimum": 1},
                "town_share_of_2020_county": {"minimum": 0.0, "maximum": 1.0},
                "voter_share_of_2020_county": {"minimum": 0.0, "maximum": 1.0},
            },
            ("county_fips_2020", "county_fips_2022", "bitemporal_relation_type"),
        ),
        quality=(
            _sql_zero_rule(
                "ct-town-count-scope",
                '"bitemporal_relation_type" IS NULL '
                "OR (\"bitemporal_relation_type\" = 'split_m2m_ct_towns' "
                'AND "ct_town_count" IS NULL) '
                "OR (\"bitemporal_relation_type\" <> 'split_m2m_ct_towns' "
                'AND "ct_town_count" IS NOT NULL)',
                "ct_town_count must be populated iff "
                "bitemporal_relation_type='split_m2m_ct_towns' (and relation type non-null).",
            ),
        ),
        caveats=(
            "Connecticut Planning Region transitions are M:N splits (never owl:sameAs).",
            "Incomplete CT town voter totals fall back uniformly to town_share_of_2020_county.",
            "Includes pre-2020 historical county overrides (e.g., merged Bedford City VA and "
            "renamed Shannon/Oglala Lakota SD).",
        ),
        description=(
            "Explicit bitemporal bridge between Census 2020 counties and 2022+ counties / CT "
            "Planning Regions (never owl:sameAs across M:N splits; records relation type and "
            "CT town/VAP bridge weights)."
        ),
        physical_name="bridge_county_2020_2022.parquet",
        tags=("dimension", "bridge", "eavs", "bitemporal"),
    ),
    "dim_vcu_jurisdiction": DatasetSpec(
        dataset_id="eavs_dim_vcu_jurisdiction",
        table_name="dim_vcu_jurisdiction",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("canonical_geo_id",),
        relationships=(
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_state (56 EAVS states, DC, and territories)."
                ),
            ),
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                when_equals=("is_multi_county_vcu", False),
                description=(
                    "Scoped nullable foreign key to single-PK dim_county_2022 (skips multi-county "
                    "WI VCUs and statewide/territory units)."
                ),
            ),
        ),
        concept_tags={
            "canonical_geo_id": "canonical-geo-id",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
        },
        column_constraints=_with_not_null_rules(
            {
                "canonical_geo_id": {"minLength": 1},
                "State_Abbr": {"minLength": 2, "maxLength": 2, "pattern": r"^[A-Z]{2}$"},
                "county_fips_2022": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
                "county_fips_2020": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
                "vcu_admin_grain": {
                    "enum": (
                        "town",
                        "city",
                        "township",
                        "village",
                        "ward",
                        "municipal_board",
                        "county",
                        "statewide",
                        "territory_statewide",
                    )
                },
            },
            (
                "canonical_geo_id",
                "State_Abbr",
                "geo_resolution",
                "vcu_admin_grain",
                "is_multi_county_vcu",
                "is_sub_county_vcu",
                "vt_shift_quarantine_flag",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "dim-vcu-multi-county-flag-consistency",
                '"is_multi_county_vcu" IS NULL '
                'OR ("geo_resolution" = \'multi_county\' AND NOT "is_multi_county_vcu") '
                'OR ("geo_resolution" <> \'multi_county\' AND "is_multi_county_vcu") '
                'OR ("is_multi_county_vcu" AND "county_fips_2022" IS NOT NULL)',
                "is_multi_county_vcu must match geo_resolution='multi_county' and keep "
                "county_fips_2022 NULL on multi-county VCUs.",
            ),
            _sql_zero_rule(
                "dim-vcu-years-ordering",
                '("first_eavs_year" IS NULL) <> ("last_eavs_year" IS NULL) '
                'OR ("first_eavs_year" IS NOT NULL AND "last_eavs_year" IS NOT NULL '
                'AND "first_eavs_year" > "last_eavs_year")',
                "first_eavs_year and last_eavs_year must co-occur with first <= last.",
            ),
        ),
        caveats=(
            "Separates NIST SP 1500-100r2 ReportingUnits / election-authority VCUs (towns, cities, "
            "townships, villages, wards, and municipal boards) from statistical county rollup "
            "containers. Multi-county WI municipalities and statewide units carry NULL "
            "county_fips_2022.",
            "vt_shift_quarantine_flag=True marks Vermont sub-county VCUs observed during cycles "
            "affected by EAC's upstream VT_S_TOWN_FIPS_SHIFT erratum (2014, 2016, 2020, 2024).",
        ),
        description=(
            "Single-PK Vote-Counting Unit (VCU) and reporting-jurisdiction dimension anchor built "
            "offline from Core eavs_geo_bridge and tracked CT town-to-Planning-Region assets "
            "(plus optional local CT crosswalk / MI COA local-unit tables when present)."
        ),
        physical_name="dim_vcu_jurisdiction.parquet",
        tags=("dimension", "anchor", "eavs", "vcu", "municipality", "bitemporal"),
    ),
    # --- Core EAVS Cleaned & Processed Tables ---
    "timeseries": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries",
        table_name="timeseries",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        relationships=(
            RelationshipSpec(
                from_columns=("eavs_row_id",),
                to_dataset="eavs_geo_bridge",
                to_columns=("eavs_row_id",),
                relationship_type="foreignKey",
                cardinality="one_to_one",
                description="1:1 geographic crosswalk bridge for each EAVS jurisdiction-cycle row.",
            ),
        ),
        concept_tags={"county_fips": "county-fips-2022"},
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2004},
                "regist_tot": {"minimum": 0},
                "regist_actv": {"minimum": 0},
                "reg_tot": {"minimum": 0},
                "reg_rej": {"minimum": 0},
                "confnotc_tot": {"minimum": 0},
                "remov_tot": {"minimum": 0},
                "remov_novote": {"minimum": 0},
                "mail_ret": {"minimum": 0},
                "mail_rej_tot": {"minimum": 0},
                "prov_tot": {"minimum": 0},
                "prov_rej": {"minimum": 0},
                "turnout_tot": {"minimum": 0},
            },
            ("eavs_row_id", "Year"),
        ),
        quality=(
            _sql_zero_rule(
                "year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "EAVS election cycle Year must be non-null and even.",
            ),
        ),
        caveats=(
            "EAC EAVS v2.0 encodes some missing early-cycle counts (e.g., 2006 turnout/regist "
            "in several states) as literal 0 rather than NULL.",
            "Confirmed 2020 IL Section A swaps remain in upstream rows unless masked downstream.",
            "Missingness sentinel codes (-66/-77/-88/-99) are stripped into timeseries_sentinels; "
            "float-stored counts may reflect fractional or apportioned values on merged/split "
            "jurisdictions.",
        ),
        description="Cleaned Core EAVS v2.0 jurisdiction-by-cycle timeseries Parquet.",
        physical_name="timeseries.parquet",
        tags=("core", "eavs", "timeseries"),
    ),
    "eavs_geo_bridge": DatasetSpec(
        dataset_id="eavs_cleaned_geo_bridge",
        table_name="eavs_geo_bridge",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2004},
                "geo_resolution": {"enum": tuple(sorted(GEO_RESOLUTIONS))},
            },
            ("eavs_row_id", "Year"),
        ),
        quality=(
            _sql_zero_rule(
                "year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "EAVS election cycle Year must be non-null and even.",
            ),
        ),
        description=(
            "Bitemporal EAVS 2004-2024 geographic bridge mapping reporting units to both "
            "county_fips_2020 and county_fips_2022 without false owl:sameAs assertions."
        ),
        physical_name="eavs_geo_bridge.parquet",
        tags=("core", "eavs", "geo-bridge", "bitemporal"),
    ),
    "policy_survey": DatasetSpec(
        dataset_id="eavs_cleaned_policy_survey",
        table_name="policy_survey",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        column_constraints=_with_not_null_rules(
            _build_policy_survey_constraints(),
            ("Year", "State_Abbr", "eric_member_election_day", "eric_member_intercycle"),
        ),
        quality=(
            _sql_zero_rule(
                "year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "EAC Policy Survey election cycle Year must be non-null and even.",
            ),
            _sql_zero_rule(
                "eric-membership-consistency",
                '"eric_member_intercycle" IS NULL OR "eric_member_election_day" IS NULL '
                'OR ("eric_member_intercycle" IN '
                "('full_cycle_member', 'joined_mid_cycle', 'rejoined_mid_cycle') "
                'AND NOT "eric_member_election_day") '
                "OR (\"eric_member_intercycle\" IN ('non_member', 'exited_mid_cycle') "
                'AND "eric_member_election_day")',
                "eric_member_election_day must be non-null and agree with intercycle status.",
            ),
        ),
        caveats=(
            "EAC Policy Survey missingness sentinels (-66/-77/-88/-99) are stripped into "
            "policy_survey_sentinels.",
            "Integer policy items are non-additive categorical codes (e.g., 1=Yes, 2=No) and "
            "deadline columns are date strings.",
            "eric_member_election_day distinguishes Election Day status from "
            "eric_member_intercycle.",
        ),
        description="Cleaned EAC Election Administration Policy Survey with ERIC membership.",
        physical_name="policy_survey.parquet",
        tags=("core", "eavs", "policy-survey", "eric"),
    ),
    "state_rates": DatasetSpec(
        dataset_id="eavs_processed_state_rates",
        table_name="state_rates",
        tier="A",
        origin="rule",
        ddk_role="derived",
        visibility="internal",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        relationships=(
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="state_cvap_1yr",
                to_columns=("Year", "State_Abbr"),
                relationship_type="foreignKey",
                cardinality="one_to_one",
                when_equals=("has_cvap", True),
                description=(
                    "Year-matched ACS 1-year state CVAP denominator join "
                    "(50 states + DC + PR only; excludes AS, GU, MP, VI)."
                ),
            ),
        ),
        column_constraints=_with_not_null_rules(
            _build_state_rates_constraints(),
            ("Year", "State_Abbr", "has_cvap", "has_large_missing_jurisdiction_flag"),
        ),
        quality=(
            _sql_zero_rule(
                "year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "state_rates election cycle Year must be non-null and even.",
            ),
            _sql_zero_rule(
                "active-le-total-registration-rate",
                '"active_registration_rate" IS NOT NULL '
                'AND "registration_rate" IS NOT NULL '
                'AND "active_registration_rate" > "registration_rate" + 1e-12',
                "active_registration_rate must not exceed registration_rate.",
            ),
            _sql_zero_rule(
                "has-cvap-matches-cvap-est",
                '"has_cvap" IS NULL '
                'OR ("has_cvap" AND "cvap_est" IS NULL) '
                'OR (NOT "has_cvap" AND "cvap_est" IS NOT NULL)',
                "has_cvap must be non-null and true iff cvap_est is populated.",
            ),
            _sql_zero_rule(
                "state-rates-large-missing-jur-flag",
                '"has_large_missing_jurisdiction_flag" IS NULL '
                'OR ("max_missing_jurisdiction_voter_share" IS NOT NULL '
                'AND "max_missing_jurisdiction_voter_share" >= 0.05 '
                'AND NOT "has_large_missing_jurisdiction_flag") '
                'OR (("max_missing_jurisdiction_voter_share" IS NULL '
                'OR "max_missing_jurisdiction_voter_share" < 0.05) '
                'AND "has_large_missing_jurisdiction_flag")',
                "has_large_missing_jurisdiction_flag must be non-null and True iff "
                "max_missing_jurisdiction_voter_share >= 0.05.",
            ),
            _sql_zero_rule(
                "state-rates-large-missing-metrics-consistent",
                '("has_large_missing_jurisdiction_flag" AND '
                '"large_missing_jurisdiction_metrics" IS NULL) OR '
                '(NOT "has_large_missing_jurisdiction_flag" AND '
                '"large_missing_jurisdiction_metrics" IS NOT NULL)',
                "large_missing_jurisdiction_metrics must be populated iff "
                "has_large_missing_jurisdiction_flag is True.",
            ),
        ),
        caveats=(
            "registration_rate and active_registration_rate are ratios that may exceed 1.0 due "
            "to inactive rolls or ACS CVAP estimation lag.",
            "Metrics apply dual-coverage gating (95% CVAP / 80% EAVS) and set "
            "has_large_missing_jurisdiction_flag when a single missing jurisdiction reaches >= 5% "
            "of voter base.",
            "ACS 1-year cvap_est covers 2020+ cycles for 50 states + DC + PR only (excludes AS, "
            "GU, MP, VI).",
        ),
        description="Coverage-guarded state-by-cycle EAVS rates with year-matched ACS CVAP.",
        physical_name="state_rates.parquet",
        tags=("data-transparency",),
    ),
    "state_cvap_1yr": DatasetSpec(
        dataset_id="eavs_external_state_cvap_1yr",
        table_name="state_cvap_1yr",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2020},
                "cvap_est": {"minimum": 0},
                "cvap_moe": {"minimum": 0},
                "cvap_vintage": {"minimum": 2005},
            },
            ("Year", "State_Abbr"),
        ),
        description="Census ACS 1-year state Citizen Voting Age Population (B29001).",
        physical_name="state_cvap_1yr.parquet",
        tags=("core", "census", "cvap"),
    ),
    "timeseries_sentinels": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_sentinels",
        table_name="timeseries_sentinels",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        relationships=(_TIMESERIES_ROW_1TO1_REL,),
        column_constraints=_with_not_null_rules(
            {"Year": {"minimum": 2004}},
            ("eavs_row_id", "Year"),
        ),
        quality=(
            _sql_zero_rule(
                "year-even",
                '"Year" IS NULL OR ("Year" % 2) <> 0',
                "timeseries_sentinels election cycle Year must be non-null and even.",
            ),
        ),
        visibility="internal",
        description="Internal lossless int8 sentinel matrix (-99/-88/-77/-66) for EAVS timeseries.",
        physical_name="timeseries_sentinels.parquet",
        tags=("core", "eavs", "sentinels", "internal"),
    ),
    "timeseries_missingness": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_missingness",
        table_name="timeseries_missingness",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "variable"),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2004},
                "total_jurisdictions": {"minimum": 0},
                "reported": {"minimum": 0},
                "not_available": {"minimum": 0},
                "not_applicable": {"minimum": 0},
                "valid_skip": {"minimum": 0},
                "not_asked": {"minimum": 0},
                "negative_anomaly": {"minimum": 0},
                "blank": {"minimum": 0},
            },
            (
                "Year",
                "State_Abbr",
                "variable",
                "total_jurisdictions",
                "reported",
                "not_available",
                "not_applicable",
                "valid_skip",
                "not_asked",
                "negative_anomaly",
                "blank",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "missingness-conservation",
                '"total_jurisdictions" IS NULL OR '
                '("reported" + "not_available" + "not_applicable" + "valid_skip" '
                '+ "not_asked" + "negative_anomaly" + "blank") '
                'IS DISTINCT FROM "total_jurisdictions"',
                "Missingness category counts must be non-null and sum to total_jurisdictions.",
            ),
        ),
        visibility="internal",
        description="Internal per-variable missingness & sentinel tally ledger.",
        physical_name="timeseries_missingness.parquet",
        tags=("core", "eavs", "missingness", "internal"),
    ),
    "timeseries_negative_anomalies": DatasetSpec(
        dataset_id="eavs_cleaned_timeseries_negative_anomalies",
        table_name="timeseries_negative_anomalies",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id", "column"),
        relationships=(_TIMESERIES_ROW_MTO1_REL,),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2004},
                "raw_value": {"exclusiveMaximum": 0.0},
            },
            ("eavs_row_id", "column", "raw_value"),
        ),
        visibility="internal",
        description=(
            "Internal log of non-sentinel negative numeric anomalies stripped from raw EAVS."
        ),
        physical_name="timeseries_negative_anomalies.parquet",
        tags=("core", "eavs", "anomalies", "internal"),
    ),
    "policy_survey_sentinels": DatasetSpec(
        dataset_id="eavs_cleaned_policy_survey_sentinels",
        table_name="policy_survey_sentinels",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "variable"),
        relationships=(
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="policy_survey",
                to_columns=("Year", "State_Abbr"),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Sentinel ledger rows referencing EAC Policy Survey state-cycle.",
            ),
        ),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2008},
                "sentinel_code": {"enum": tuple(sorted(POLICY_SENTINELS.keys()))},
                "sentinel_label": {"enum": tuple(sorted(POLICY_SENTINELS.values()))},
            },
            ("Year", "State_Abbr", "variable", "sentinel_code", "sentinel_label"),
        ),
        visibility="internal",
        description="Internal int8 sentinel ledger for EAC Policy Survey.",
        physical_name="policy_survey_sentinels.parquet",
        tags=("core", "eavs", "policy-survey", "sentinels", "internal"),
    ),
    # --- Surviving Core Domain Modules (scorecards + internal UOCAVA anomaly ledger) ---
    "transparency_scorecard_state": DatasetSpec(
        dataset_id="eavs_module_transparency_scorecard_state",
        table_name="transparency_scorecard_state",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2020},
                "variables_evaluated": {"minimum": 0},
                "jurisdictions": {"minimum": 0},
                "total_cells": {"minimum": 0},
                "reported": {"minimum": 0},
                "not_available": {"minimum": 0},
                "not_applicable": {"minimum": 0},
                "valid_skip": {"minimum": 0},
                "not_asked": {"minimum": 0},
                "negative_anomaly": {"minimum": 0},
                "blank": {"minimum": 0},
                "asked_cells": {"minimum": 0},
                "applicable_cells": {"minimum": 0},
                **_build_scorecard_share_constraints(),
            },
            (
                "Year",
                "State_Abbr",
                "variables_evaluated",
                "jurisdictions",
                "total_cells",
                "reported",
                "not_available",
                "not_applicable",
                "valid_skip",
                "not_asked",
                "negative_anomaly",
                "blank",
                "asked_cells",
                "applicable_cells",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "scorecard-state-total-cells",
                '"total_cells" IS NULL '
                'OR "total_cells" IS DISTINCT FROM ("variables_evaluated" * "jurisdictions")',
                "total_cells must be non-null and equal variables_evaluated * jurisdictions.",
            ),
            _sql_zero_rule(
                "scorecard-state-asked-cells",
                '"asked_cells" IS NULL '
                'OR "asked_cells" IS DISTINCT FROM ("total_cells" - "not_asked")',
                "asked_cells must be non-null and equal total_cells - not_asked.",
            ),
            _sql_zero_rule(
                "scorecard-state-applicable-cells",
                '"applicable_cells" IS NULL OR "applicable_cells" '
                'IS DISTINCT FROM ("asked_cells" - "not_applicable" - "valid_skip")',
                "applicable_cells must be non-null and equal asked - not_applicable - valid_skip.",
            ),
            _sql_zero_rule(
                "scorecard-state-cell-conservation",
                '"total_cells" IS NULL OR '
                '("reported" + "not_available" + "not_applicable" + "valid_skip" '
                '+ "not_asked" + "negative_anomaly" + "blank") IS DISTINCT FROM "total_cells"',
                "State scorecard cell counts must be non-null and sum to total_cells.",
            ),
        ),
        description="State-cycle EAVS reporting completeness and sentinel transparency scorecard.",
        physical_name="transparency_scorecard_state.parquet",
        tags=("data-transparency",),
    ),
    "transparency_scorecard_jurisdiction": DatasetSpec(
        dataset_id="eavs_module_transparency_scorecard_jurisdiction",
        table_name="transparency_scorecard_jurisdiction",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        relationships=(_TIMESERIES_ROW_1TO1_REL,),
        concept_tags={"county_fips": "county-fips-2022"},
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2020},
                "n_asked": {"minimum": 0},
                "n_applicable": {"minimum": 0},
                "n_reported": {"minimum": 0},
                "n_not_available": {"minimum": 0},
                "n_not_applicable": {"minimum": 0},
                "n_valid_skip": {"minimum": 0},
                "n_not_asked": {"minimum": 0},
                "n_blank": {"minimum": 0},
                **_build_scorecard_share_constraints(),
            },
            (
                "eavs_row_id",
                "Year",
                "n_asked",
                "n_applicable",
                "n_reported",
                "n_not_available",
                "n_not_applicable",
                "n_valid_skip",
                "n_blank",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "scorecard-jur-asked-conservation",
                '"n_asked" IS NULL OR '
                '("n_reported" + "n_not_available" + "n_not_applicable" '
                '+ "n_valid_skip" + "n_blank") IS DISTINCT FROM "n_asked"',
                "Jurisdiction scorecard counts must be non-null and sum to n_asked.",
            ),
            _sql_zero_rule(
                "scorecard-jur-applicable-conservation",
                '"n_applicable" IS NULL OR "n_applicable" '
                'IS DISTINCT FROM ("n_asked" - "n_not_applicable" - "n_valid_skip")',
                "n_applicable must be non-null and equal "
                "n_asked - n_not_applicable - n_valid_skip.",
            ),
        ),
        description="Jurisdiction-cycle EAVS reporting completeness transparency scorecard.",
        physical_name="transparency_scorecard_jurisdiction.parquet",
        tags=("data-transparency",),
    ),
    "uocava_anomalies": DatasetSpec(
        dataset_id="eavs_module_uocava_anomalies",
        table_name="uocava_anomalies",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id", "anomaly_type"),
        relationships=(_TIMESERIES_ROW_MTO1_REL,),
        concept_tags={"county_fips": "county-fips-2022"},
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2020},
                "subitem_value": {"minimum": 0.0},
                "total_value": {"minimum": 0.0},
            },
            ("eavs_row_id", "anomaly_type", "subitem_value", "total_value"),
        ),
        quality=(
            _sql_zero_rule(
                "subitem-gt-total",
                '"subitem_value" IS NULL OR "total_value" IS NULL '
                'OR "subitem_value" <= "total_value"',
                "Logged UOCAVA anomalies must have non-null subitem_value > total_value.",
            ),
        ),
        visibility="internal",
        description="Jurisdiction-level UOCAVA cross-item and FPCA/FWAB anomaly diagnostics.",
        physical_name="uocava_anomalies.parquet",
        tags=("data-transparency",),
    ),
    # --- Core Connectors (USDA ERS, MEDSL, Verified Voting, Census Context) ---
    "usda_ers_rucc_2023": DatasetSpec(
        dataset_id="eavs_external_usda_ers_rucc_2023",
        table_name="usda_ers_rucc_2023",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("county_fips",),
        concept_tags={"county_fips": "county-fips-2022"},
        column_constraints=_with_not_null_rules(
            {"rural_urban_continuum_code_2023": {"minimum": 1, "maximum": 9}},
            ("county_fips",),
        ),
        description="USDA ERS 2023 Rural-Urban Continuum Codes (RUCC) by 2022+ county FIPS.",
        physical_name="RUCC/2023.parquet",
        tags=("tier_a", "usda_ers", "rucc"),
    ),
    "usda_ers_uic_2024": DatasetSpec(
        dataset_id="eavs_external_usda_ers_uic_2024",
        table_name="usda_ers_uic_2024",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("county_fips",),
        concept_tags={"county_fips": "county-fips-2022"},
        column_constraints=_with_not_null_rules(
            {"urban_influence_code_2024": {"minimum": 1, "maximum": 9}},
            ("county_fips",),
        ),
        description="USDA ERS 2024 Urban Influence Codes (UIC) by 2022+ county FIPS.",
        physical_name="UIC/2024.parquet",
        tags=("tier_a", "usda_ers", "uic"),
    ),
    "usda_ers_ersct_2025": DatasetSpec(
        dataset_id="eavs_external_usda_ers_ersct_2025",
        table_name="usda_ers_ersct_2025",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("county_fips",),
        column_constraints=_with_not_null_rules(
            {
                "county_fips": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
                "ers_fips_code": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
                "metro_2023": {"minimum": 0, "maximum": 1},
                "high_farming_2025": {"minimum": 0, "maximum": 1},
                "high_mining_2025": {"minimum": 0, "maximum": 1},
                "high_manufacturing_2025": {"minimum": 0, "maximum": 1},
                "high_government_2025": {"minimum": 0, "maximum": 1},
                "high_recreation_2025": {"minimum": 0, "maximum": 1},
                "nonspecialized_2025": {"minimum": 0, "maximum": 1},
                "industry_dependence_2025": {"minimum": 0, "maximum": 5},
                "low_postsecondary_ed_2025": {"minimum": 0, "maximum": 1},
                "low_employment_2025": {"minimum": 0, "maximum": 1},
                "population_loss_2025": {"minimum": 0, "maximum": 1},
                "housing_stress_2025": {"minimum": 0, "maximum": 1},
                "retirement_destination_2025": {"minimum": 0, "maximum": 1},
                "persistent_poverty_1721": {"minimum": 0, "maximum": 1},
                "geo_vintage": {"enum": ("2020_legacy", "2022_modern")},
            },
            ("county_fips", "geo_vintage"),
        ),
        caveats=(
            "USDA ERS 2025 County Typology Codes preserve dual CT coding (legacy 09001-09015 "
            "tagged geo_vintage='2020_legacy' and 2022 Planning Regions 09110-09190 tagged "
            "geo_vintage='2022_modern') in county_fips; filter by geo_vintage before aggregating "
            "Connecticut rows directly or join via eavs_geo_bridge.",
        ),
        description="USDA ERS 2025 County Economic & Policy Typology Codes (ERSCT).",
        physical_name="ERSCT/2025.parquet",
        tags=("tier_a", "usda_ers", "ersct"),
    ),
    "medsl_countypres_clean": DatasetSpec(
        dataset_id="eavs_external_medsl_countypres",
        table_name="medsl_countypres_clean",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("year", "medsl_join_fips"),
        relationships=(
            RelationshipSpec(
                from_columns=("state_po",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="MEDSL county presidential returns state link to dim_state.",
            ),
        ),
        column_constraints=_with_not_null_rules(
            {
                "year": {"minimum": 2000},
                "medsl_join_fips": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
                "medsl_unit_count": {"minimum": 1},
                "dem_votes": {"minimum": 0.0},
                "rep_votes": {"minimum": 0.0},
                "other_votes": {"minimum": 0.0},
                "total_pres_votes": {"minimum": 0.0},
                "top_candidate_votes": {"minimum": 0.0},
                "runner_up_votes": {"minimum": 0.0},
                "margin_votes": {"minimum": 0.0},
                "margin_pct": {"minimum": 0.0, "maximum": 1.0},
            },
            (
                "year",
                "medsl_join_fips",
                "dem_votes",
                "rep_votes",
                "other_votes",
                "total_pres_votes",
                "top_candidate_votes",
                "runner_up_votes",
                "margin_votes",
                "medsl_blanks_folded_into_other_flag",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "medsl-vote-total-conservation",
                '"total_pres_votes" IS NULL OR "dem_votes" IS NULL '
                'OR "rep_votes" IS NULL OR "other_votes" IS NULL '
                'OR ABS("total_pres_votes" - ("dem_votes" + "rep_votes" + "other_votes")) > 1e-6',
                "Vote columns must be non-null and sum to total_pres_votes.",
            ),
            _sql_zero_rule(
                "medsl-top-ge-runner",
                '"top_candidate_votes" IS NULL OR "runner_up_votes" IS NULL '
                'OR "top_candidate_votes" < "runner_up_votes"',
                "top_candidate_votes and runner_up_votes must be non-null with top >= runner_up.",
            ),
            _sql_zero_rule(
                "medsl-margin-conservation",
                '"margin_votes" IS NULL OR "top_candidate_votes" IS NULL '
                'OR "runner_up_votes" IS NULL '
                'OR ABS("margin_votes" - ("top_candidate_votes" - "runner_up_votes")) > 1e-6',
                "margin_votes must be non-null and equal top_candidate_votes - runner_up_votes.",
            ),
            _sql_zero_rule(
                "medsl-margin-pct-conservation",
                '"total_pres_votes" IS NULL OR "margin_votes" IS NULL '
                'OR ("total_pres_votes" > 0 AND ("margin_pct" IS NULL '
                'OR ABS("margin_pct" - ("margin_votes" / NULLIF("total_pres_votes", 0))) > 1e-9)) '
                'OR ("total_pres_votes" = 0 AND "margin_pct" IS NOT NULL)',
                "margin_pct must be NULL when total_pres_votes = 0 and equal "
                "margin_votes / total_pres_votes otherwise.",
            ),
        ),
        description="Cleaned MIT MEDSL County Presidential Election Returns (2020-2024).",
        physical_name="medsl_countypres_clean.parquet",
        tags=("tier_a", "medsl", "presidential"),
    ),
    "eavs_medsl_presidential": DatasetSpec(
        dataset_id="eavs_enriched_medsl_presidential",
        table_name="eavs_medsl_presidential",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "medsl_join_fips"),
        relationships=(
            RelationshipSpec(
                from_columns=("Year", "medsl_join_fips"),
                to_dataset="medsl_countypres_clean",
                to_columns=("year", "medsl_join_fips"),
                when_equals=("medsl_matched", True),
                description=(
                    "The county's certified presidential returns that year "
                    "(matched rows only; excludes unmatched Kalawao HI 15005)."
                ),
            ),
        ),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2020},
                "medsl_join_fips": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
                "eavs_jurisdiction_count": {"minimum": 1},
                "medsl_unit_count": {"minimum": 1},
                "turnout_tot": {"minimum": 0},
                "regist_tot": {"minimum": 0},
                "mail_ret": {"minimum": 0},
                "mail_rej_tot": {"minimum": 0},
                "prov_rej": {"minimum": 0},
                "prov_tot": {"minimum": 0},
                "dem_votes": {"minimum": 0.0},
                "rep_votes": {"minimum": 0.0},
                "other_votes": {"minimum": 0.0},
                "total_pres_votes": {"minimum": 0.0},
                "top_candidate_votes": {"minimum": 0.0},
                "runner_up_votes": {"minimum": 0.0},
                "margin_votes": {"minimum": 0.0},
                "margin_pct": {"minimum": 0.0, "maximum": 1.0},
                "total_ballots_rejected": {"minimum": 0.0},
                "known_ballots_rejected": {"minimum": 0.0},
                "rejection_to_margin_ratio": {"minimum": 0.0},
            },
            (
                "Year",
                "medsl_join_fips",
                "medsl_matched",
                "both_rejection_modes_reported",
                "medsl_blanks_folded_into_other_flag",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "medsl-matched-consistency",
                '"medsl_matched" IS NULL '
                'OR ("medsl_matched" AND "total_pres_votes" IS NULL) '
                'OR (NOT "medsl_matched" AND "total_pres_votes" IS NOT NULL)',
                "medsl_matched must be non-null and total_pres_votes populated iff TRUE.",
            ),
            _sql_zero_rule(
                "medsl-top-ge-runner",
                '("top_candidate_votes" IS NULL) <> ("runner_up_votes" IS NULL) '
                'OR ("top_candidate_votes" IS NOT NULL AND "runner_up_votes" IS NOT NULL '
                'AND "top_candidate_votes" < "runner_up_votes")',
                "top_candidate_votes and runner_up_votes must co-occur with top >= runner_up.",
            ),
            _sql_zero_rule(
                "both-rej-modes-consistency",
                '"both_rejection_modes_reported" IS NULL '
                'OR ("both_rejection_modes_reported" AND "total_ballots_rejected" IS NULL) '
                'OR (NOT "both_rejection_modes_reported" AND "total_ballots_rejected" IS NOT NULL)',
                "both_rejection_modes_reported must be non-null; total populated iff TRUE.",
            ),
            _sql_zero_rule(
                "medsl-residual-rate-clean-masks-outliers",
                '("residual_vote_outlier_flag" IS TRUE AND ("residual_vote_rate_clean" IS NOT NULL '
                'OR NOT (COALESCE("residual_vote_rate" IS NULL AND "turnout_tot" = 0 '
                'AND "total_pres_votes" > 0, FALSE) OR '
                'COALESCE(ABS("residual_vote_rate") > 0.05 - 1e-12, FALSE)))) '
                'OR ("residual_vote_outlier_flag" IS FALSE AND ('
                '"residual_vote_rate" IS NULL '
                'OR ABS("residual_vote_rate") > 0.05 + 1e-12 '
                'OR "residual_vote_rate_clean" IS NULL '
                'OR ABS("residual_vote_rate_clean" - "residual_vote_rate") > 1e-12)) '
                'OR ("residual_vote_outlier_flag" IS NULL AND ('
                '"residual_vote_rate" IS NOT NULL '
                'OR "residual_vote_rate_clean" IS NOT NULL '
                'OR (COALESCE("turnout_tot" = 0 AND "total_pres_votes" > 0, FALSE) '
                'AND NOT COALESCE("medsl_blanks_folded_into_other_flag", FALSE))))',
                "residual_vote_outlier_flag must be NULL on missing inputs (or blanks-folded "
                "rows), True iff |residual_vote_rate| > 0.05 or turnout_tot=0 with pres votes > 0, "
                "and residual_vote_rate_clean must mask outlier rows to NULL.",
            ),
            _sql_zero_rule(
                "medsl-blanks-folded-masks-residual",
                '"medsl_blanks_folded_into_other_flag" IS NULL '
                'OR ("medsl_blanks_folded_into_other_flag" AND ('
                '"residual_vote_count" IS NOT NULL '
                'OR "residual_vote_rate" IS NOT NULL '
                'OR "residual_vote_rate_clean" IS NOT NULL '
                'OR "negative_residual_flag" IS NOT NULL '
                'OR "residual_vote_outlier_flag" IS NOT NULL))',
                "medsl_blanks_folded_into_other_flag must be non-null and mask residual vote "
                "counts, rates, and flags to NULL when TRUE (e.g. 2020 MA/ME).",
            ),
            _sql_zero_rule(
                "medsl-material-rejection-lower-bound",
                '(COALESCE("margin_votes" > 0 AND ('
                'COALESCE("total_ballots_rejected" >= "margin_votes", FALSE) OR '
                'COALESCE("known_ballots_rejected" >= "margin_votes", FALSE)), FALSE) AND '
                'NOT COALESCE("material_rejection_flag", FALSE)) OR '
                '(COALESCE("both_rejection_modes_reported" AND "margin_votes" > 0 AND '
                '"total_ballots_rejected" < "margin_votes", FALSE) AND '
                '("material_rejection_flag" IS NULL OR "material_rejection_flag")) OR '
                '(NOT COALESCE("margin_votes" > 0 AND ('
                'COALESCE("total_ballots_rejected" >= "margin_votes", FALSE) OR '
                'COALESCE("known_ballots_rejected" >= "margin_votes", FALSE)), FALSE) AND '
                'NOT COALESCE("both_rejection_modes_reported" AND "margin_votes" > 0 AND '
                '"total_ballots_rejected" < "margin_votes", FALSE) AND '
                '"material_rejection_flag" IS NOT NULL)',
                "material_rejection_flag must be True when total or known rejections >= margin, "
                "False only when both modes are reported and total < margin, and NULL otherwise.",
            ),
            _sql_zero_rule(
                "medsl-negative-residual-flag-null-honest",
                '("residual_vote_count" IS NULL) <> ("negative_residual_flag" IS NULL) OR '
                '("residual_vote_count" IS NOT NULL AND ('
                '("residual_vote_count" < 0 AND NOT "negative_residual_flag") OR '
                '("residual_vote_count" >= 0 AND "negative_residual_flag")))',
                "negative_residual_flag must be NULL when residual_vote_count is NULL and match "
                "residual_vote_count < 0 otherwise.",
            ),
        ),
        caveats=(
            "margin_pct uses [0, 1] proportion scale despite its _pct suffix (NOT [0, 100] "
            "percentage points).",
            "Raw residual_vote_rate is signed and unbounded; use residual_vote_rate_clean for the "
            "[-0.05, 0.05] outlier-masked rate.",
            "Unmatched counties such as Kalawao County, HI (15005) have medsl_matched=False and "
            "NULL presidential return counts.",
        ),
        description="EAVS-to-MEDSL county presidential join with residual vote and margin ratios.",
        physical_name="eavs_medsl_presidential.parquet",
        tags=("tier_a", "medsl", "residual-votes"),
    ),
    "verified_voting_2024": DatasetSpec(
        dataset_id="eavs_external_verified_voting_2024",
        table_name="verified_voting_2024",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "fips_10_digit"),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2006},
                "verifier_machine_rows": {"minimum": 0},
                "verifier_all_mail_ballot": {"enum": ("No", "Yes")},
            },
            ("Year", "State_Abbr", "fips_10_digit"),
        ),
        description="Cleaned Verified Voting Verifier 2024 jurisdiction voting equipment table.",
        physical_name="verified_voting_2024.parquet",
        tags=("tier_a", "verified-voting", "equipment"),
    ),
    "verified_voting_dre_audit_2024_jurisdiction": DatasetSpec(
        dataset_id="eavs_enriched_vv_dre_audit_2024_jurisdiction",
        table_name="verified_voting_dre_audit_2024_jurisdiction",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("eavs_row_id",),
        relationships=(
            _TIMESERIES_ROW_1TO1_REL,
            RelationshipSpec(
                from_columns=("Year", "State_Abbr"),
                to_dataset="verified_voting_dre_audit_2024_state",
                to_columns=("Year", "State_Abbr"),
                description="The same audit, totaled for the state.",
            ),
            RelationshipSpec(
                from_columns=("Year", "State_Abbr", "fips_10_digit"),
                to_dataset="verified_voting_2024",
                to_columns=("Year", "State_Abbr", "fips_10_digit"),
                description="The equipment that Verified Voting lists for the jurisdiction.",
            ),
        ),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2024},
                "drenovvpat_use": {"enum": (0, 1)},
                "dre_agreement_status": {"enum": DRE_AGREEMENT_STATUSES},
                "verifier_join_method": {"enum": VERIFIER_JOIN_METHODS},
            },
            ("eavs_row_id",),
        ),
        quality=(
            _sql_zero_rule(
                "vv-dre-hybrid-only-null-honest",
                '(("verifier_has_paperless_dre" IS NULL OR '
                '"verifier_has_standalone_paperless_dre" IS NULL) AND '
                '"hybrid_only_paperless_dre" IS NOT NULL) OR '
                '("verifier_has_paperless_dre" IS NOT NULL AND '
                '"verifier_has_standalone_paperless_dre" IS NOT NULL AND ('
                '"hybrid_only_paperless_dre" IS NULL OR '
                '"hybrid_only_paperless_dre" <> ("verifier_has_paperless_dre" AND '
                'NOT "verifier_has_standalone_paperless_dre")))',
                "hybrid_only_paperless_dre must be NULL when Verifier equipment flags are NULL "
                "and match (verifier_has_paperless_dre AND NOT standalone) otherwise.",
            ),
        ),
        description="Jurisdiction-level 2024 EAVS vs Verified Voting paperless DRE audit.",
        physical_name="verified_voting_dre_audit_2024_jurisdiction.parquet",
        tags=("tier_a", "verified-voting", "audit"),
    ),
    "verified_voting_dre_audit_2024_state": DatasetSpec(
        dataset_id="eavs_enriched_vv_dre_audit_2024_state",
        table_name="verified_voting_dre_audit_2024_state",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        column_constraints=_with_not_null_rules(
            {
                "Year": {"minimum": 2024},
                "eavs_jurisdictions": {"minimum": 0},
                "matched_jurisdictions": {"minimum": 0},
                "comparable_jurisdictions": {"minimum": 0},
                "eavs_paperless_dre_count": {"minimum": 0},
                "verifier_standalone_paperless_dre_count": {"minimum": 0},
                "verifier_hybrid_paperless_dre_count": {"minimum": 0},
                "agree_paperless_dre": {"minimum": 0},
                "agree_no_paperless_dre": {"minimum": 0},
                "verifier_only_paperless_dre": {"minimum": 0},
                "eavs_only_paperless_dre": {"minimum": 0},
                "eavs_missing": {"minimum": 0},
                "verifier_unmatched": {"minimum": 0},
                "discrepancy_count": {"minimum": 0},
                "overall_agreement_rate": {"minimum": 0.0, "maximum": 1.0},
                "eavs_positive_agreement_rate": {"minimum": 0.0, "maximum": 1.0},
            },
            (
                "Year",
                "State_Abbr",
                "eavs_jurisdictions",
                "matched_jurisdictions",
                "comparable_jurisdictions",
                "agree_paperless_dre",
                "agree_no_paperless_dre",
                "verifier_only_paperless_dre",
                "eavs_only_paperless_dre",
                "eavs_missing",
                "verifier_unmatched",
                "discrepancy_count",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "dre-audit-match-conservation",
                '"eavs_jurisdictions" IS NULL OR "eavs_jurisdictions" '
                'IS DISTINCT FROM ("matched_jurisdictions" + "verifier_unmatched")',
                "eavs_jurisdictions must equal matched_jurisdictions + verifier_unmatched.",
            ),
            _sql_zero_rule(
                "dre-audit-comp-conservation",
                '"matched_jurisdictions" IS NULL OR "matched_jurisdictions" '
                'IS DISTINCT FROM ("comparable_jurisdictions" + "eavs_missing")',
                "matched_jurisdictions must equal comparable_jurisdictions + eavs_missing.",
            ),
            _sql_zero_rule(
                "dre-audit-status-conservation",
                '"comparable_jurisdictions" IS NULL OR "comparable_jurisdictions" IS DISTINCT FROM '
                '("agree_paperless_dre" + "agree_no_paperless_dre" '
                '+ "verifier_only_paperless_dre" + "eavs_only_paperless_dre")',
                "comparable_jurisdictions must equal the sum of the 4 agreement status counts.",
            ),
            _sql_zero_rule(
                "dre-audit-discrepancy-conservation",
                '"discrepancy_count" IS NULL OR "discrepancy_count" '
                'IS DISTINCT FROM ("verifier_only_paperless_dre" + "eavs_only_paperless_dre")',
                "discrepancy_count must equal verifier_only + eavs_only paperless DRE counts.",
            ),
        ),
        description="State-level 2024 EAVS vs Verified Voting paperless DRE concordance audit.",
        physical_name="verified_voting_dre_audit_2024_state.parquet",
        tags=("tier_a", "verified-voting", "audit"),
    ),
    "county_cvap_5yr": DatasetSpec(
        dataset_id="eavs_external_county_cvap_5yr",
        table_name="county_cvap_5yr",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("county_fips_2022",),
        column_constraints=_with_not_null_rules(
            {
                "cvap_5yr_est": {"minimum": 0},
                "cvap_5yr_moe": {"minimum": 0},
                "cvap_rounding_grid": {"minimum": 1},
                "cvap_5yr_rel_moe": {"minimum": 0.0},
            },
            ("county_fips_2022",),
        ),
        caveats=(
            "ACS 5-year CVAP (2020-2024 rolling pooled vintage) is not directly comparable to "
            "single-year ACS 1-year CVAP estimates.",
            "Published counts follow Census rounding grids; small counties can exhibit high "
            "relative 90% MOE (cvap_5yr_rel_moe > 0.20).",
            "Keyed on 2022 county FIPS vintage; use bridge_county_2020_2022 for 2020 legacy units.",
        ),
        description="Census ACS 5-year (2020-2024) county Citizen Voting Age Population.",
        physical_name="county_cvap_5yr.parquet",
        tags=("geographic-reference", "turnout-benchmarks"),
    ),
    "vra_sec203": DatasetSpec(
        dataset_id="eavs_external_vra_sec203",
        table_name="vra_sec203",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("S203_GEOID", "LANGUAGE"),
        relationships=(
            RelationshipSpec(
                from_columns=("ST",),
                to_dataset="dim_state",
                to_columns=("state_fips",),
                cardinality="many_to_one",
                description=(
                    "The state of the covered jurisdiction, by its unique 2-digit state FIPS."
                ),
            ),
        ),
        column_constraints=_with_not_null_rules(
            {
                "SUMLVL": {"enum": ("040", "050", "060")},
                "LEVEL": {"enum": ("County", "MCD", "State")},
                "ST": {"minLength": 2, "maxLength": 2, "pattern": r"^[0-9]{2}$"},
                "CNTY": {"minLength": 3, "maxLength": 3, "pattern": r"^[0-9]{3}$"},
                "MCD": {"minLength": 5, "maxLength": 5, "pattern": r"^([0-9]{5}|NNNNN)$"},
                "VACIT": {"minimum": 0},
                "VACLEP": {"minimum": 0},
                "LEPPCT": {"minimum": 0.0, "maximum": 100.0},
                "FLAG_COV": {"enum": ("1",)},
                "determination_year": {"minimum": 2000},
            },
            ("S203_GEOID", "LANGUAGE"),
        ),
        quality=(
            _sql_zero_rule(
                "vaclep-le-vacit",
                '("VACLEP" IS NULL) <> ("VACIT" IS NULL) '
                'OR ("VACLEP" IS NOT NULL AND "VACIT" IS NOT NULL AND "VACLEP" > "VACIT")',
                "VACLEP and VACIT must co-occur with VACLEP <= VACIT.",
            ),
        ),
        caveats=(
            "Based on the 2021 Census VRA Section 203 determination vintage.",
            "Mixes summary levels (040 State, 050 County, 060 MCD); filter by SUMLVL/LEVEL before "
            "aggregating.",
            "LEPPCT uses [0, 100] percentage-point scale (NOT [0, 1] proportion).",
        ),
        description="Census 2021 VRA Section 203 minority-language assistance determinations.",
        physical_name="vra_sec203.parquet",
        tags=("geographic-reference", "election-laws-litigation"),
    ),
    "openfema_disasters": DatasetSpec(
        dataset_id="eavs_external_openfema_disasters",
        table_name="openfema_disasters",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("disaster_number", "fips_state_code", "fips_county_code", "designated_area"),
        column_constraints=_with_not_null_rules(
            {
                "disaster_number": {"minimum": 1},
                "fema_declaration_string": {"pattern": r"^[A-Z]{2}-[0-9]+-[A-Z]{2}$"},
                "fips_state_code": {"minLength": 2, "maxLength": 2, "pattern": r"^[0-9]{2}$"},
                "fips_county_code": {"minLength": 3, "maxLength": 3, "pattern": r"^[0-9]{3}$"},
                "incident_begin_date": {"pattern": r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"},
                "incident_end_date": {"pattern": r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"},
                "declaration_date": {"pattern": r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"},
            },
            (
                "disaster_number",
                "fips_state_code",
                "fips_county_code",
                "designated_area",
                "incident_begin_date",
            ),
        ),
        quality=(
            _sql_zero_rule(
                "incident-begin-le-end",
                '"incident_begin_date" IS NULL '
                'OR ("incident_end_date" IS NOT NULL '
                'AND "incident_begin_date" > "incident_end_date")',
                "incident_begin_date must be non-null and <= incident_end_date when ended.",
            ),
        ),
        caveats=(
            "Tier-A openfema_disasters covers pre-election declarations for the 2024 cycle window "
            "only (use Tier-C openfema_bulk_2004_2026 for 2004-2026 multi-cycle panels).",
            "Keyed on 2020 county FIPS vintage; bridge to 2022+ counties via "
            "bridge_county_2020_2022.",
            "Includes tribal non-county (000) declarations; exclude or separate them when "
            "computing county-level disaster counts.",
        ),
        description="OpenFEMA pre-election major disaster declarations (uses 2020 county FIPS).",
        physical_name="openfema_disasters.parquet",
        tags=("geographic-reference", "election-finance-vendors"),
    ),
}


def default_odcs_dir(data_dir: Path) -> Path:
    """Return canonical catalog ODCS output directory (outside ``data/processed/``)."""
    return Path(data_dir).resolve() / "enriched" / "companions" / "odcs"


def _is_dataset_spec(obj: object) -> bool:
    """Return True if `obj` is a `DatasetSpec` (safe against `__main__` double-imports)."""
    if isinstance(obj, DatasetSpec):
        return True
    cls = type(obj)
    return cls.__name__ == "DatasetSpec" and cls.__module__ in {"companions.odcs", "__main__"}


_VINTAGE_SUFFIX_RE = re.compile(r"_(?:19|20)\d{2}(?:q[1-4]|_(?:19|20)\d{2})?$")
_HIVE_PARTITION_STEM_RE = re.compile(r"^[a-z0-9_]+=[a-z0-9_-]+$")
# The column that must hold a partitioned file's label, so keys stay unique across a table's files.
PARTITION_COLUMNS: Mapping[str, str] = MappingProxyType({"state": "State_Abbr"})
_PARTITION_COLUMNS: Mapping[str, str] = PARTITION_COLUMNS

# Case-sensitive exact sentinel strings that indicate accidental stringification of NaN/None/NA.
# Case-sensitive matching intentionally preserves legitimate uppercase surnames (e.g., "NULL",
# "NAN", "NONE") in internal name-prior lookup tables.
LITERAL_NULL_STRINGS: frozenset[str] = frozenset({"nan", "NaN", "None", "<NA>", "null"})
STRUCTURAL_GEO_ID_COLUMNS: tuple[str, ...] = (
    "State_Abbr",
    "state_abbr",
    "FIPSCode",
    "county_fips",
    "county_fips_2022",
    "county_fips_2020",
    "jurisdiction_fips",
    "cd_geoid",
    "cd_geoid_118",
    "cd_geoid_119",
    "cd_geoid_120",
    "cd118_geoid",
    "cd119_geoid",
    "cd120_geoid",
    "sldl26_geoid",
    "sldu26_geoid",
    "block_geoid_2020",
)


def discover_registered_dataset_specs_with_diagnostics(
    *,
    allowed_skipped_modules: Collection[str] = (),
) -> tuple[dict[str, DatasetSpec], list[dict[str, str]]]:
    """Collect registered :class:`DatasetSpec` entries and any skipped modules with reasons.

    Fails closed with :class:`RuntimeError` if any companion module import fails unless that
    module name is explicitly listed in ``allowed_skipped_modules``.
    """
    from companions import COMPANION_REGISTRY

    # Match both local DatasetSpec and canonical companions.odcs.DatasetSpec so invoking
    # ``python -m companions.odcs`` (where __name__ == "__main__") never misses registered specs.
    by_key: dict[str, DatasetSpec] = {}
    skipped_modules: list[dict[str, str]] = []
    allowed = frozenset(allowed_skipped_modules)
    unallowed_failures: list[tuple[str, Exception]] = []

    def _register(spec: DatasetSpec) -> None:
        if spec.physical_name:
            phys_low = spec.physical_name.lower()
            by_key.setdefault(phys_low, spec)
            phys_stem = Path(phys_low).stem
            by_key.setdefault(phys_stem, spec)
            stripped_phys = _VINTAGE_SUFFIX_RE.sub("", phys_stem)
            if stripped_phys and stripped_phys != phys_stem:
                by_key.setdefault(f"__vintage__:{stripped_phys}", spec)
        tbl_low = spec.table_name.lower()
        by_key.setdefault(tbl_low, spec)
        stripped_tbl = _VINTAGE_SUFFIX_RE.sub("", tbl_low)
        if stripped_tbl and stripped_tbl != tbl_low:
            by_key.setdefault(f"__vintage__:{stripped_tbl}", spec)

    for spec in CORE_DATASET_SPECS.values():
        _register(spec)

    for entry in COMPANION_REGISTRY:
        try:
            mod = importlib.import_module(entry.module)
        except Exception as exc:  # pragma: no cover - defensive against optional import errors
            if entry.module in allowed:
                logger.warning(f"Skipping allowlisted DatasetSpec scan for {entry.module}: {exc}")
                skipped_modules.append({"module": entry.module, "error": str(exc)})
                continue
            unallowed_failures.append((entry.module, exc))
            continue
        specs_map = getattr(mod, "DATASET_SPECS", None)
        if isinstance(specs_map, Mapping):
            for spec in specs_map.values():
                if _is_dataset_spec(spec):
                    _register(spec)
        elif isinstance(specs_map, Sequence):
            for spec in specs_map:
                if _is_dataset_spec(spec):
                    _register(spec)
        single = getattr(mod, "DATASET_SPEC", None)
        if _is_dataset_spec(single):
            _register(single)

    if unallowed_failures:
        summary = "; ".join(f"{mod_name}: {exc}" for mod_name, exc in unallowed_failures)
        raise RuntimeError(
            f"Failed to import registered companion module(s) for DatasetSpec discovery: {summary}"
        ) from unallowed_failures[0][1]

    return by_key, skipped_modules


def discover_registered_dataset_specs(
    *,
    allowed_skipped_modules: Collection[str] = (),
) -> dict[str, DatasetSpec]:
    """Collect declared :class:`DatasetSpec` entries from core and registered companion modules."""
    by_key, _skipped = discover_registered_dataset_specs_with_diagnostics(
        allowed_skipped_modules=allowed_skipped_modules
    )
    return by_key


def _discover_catalog_parquets(
    data_dir: Path,
    *,
    active_tiers: frozenset[str],
) -> list[tuple[Path, Path, str]]:
    """Return sorted ``(abs_path, rel_path, manifest_tier)`` for all contract-eligible tables.

    A table is one Parquet file, or a folder of partitions named like ``state=FL.parquet``.
    Strictly skips ``data/raw/**``, ``external/**/raw/**``, hidden paths, and ``*.tmp`` files.
    """
    base = Path(data_dir).resolve()
    found: list[tuple[Path, Path, str]] = []
    folders: set[Path] = set()
    for bucket in _CATALOG_PARQUET_BUCKETS:
        bdir = base / bucket
        if not bdir.is_dir():
            continue
        for pq_path in sorted(bdir.rglob("*.parquet")):
            if not pq_path.is_file():
                continue
            rel = pq_path.relative_to(base)
            if any(part.startswith(".") for part in rel.parts) or pq_path.name.endswith(".tmp"):
                continue
            # Bucket 1 hard exclusion: raw upstream files NEVER receive ODCS contracts.
            if rel.parts[0] == "raw" or (bucket == "external" and "raw" in rel.parts[1:-1]):
                continue
            rel_tier = _classify_rel_tier(rel)
            if rel_tier not in active_tiers:
                continue
            if _HIVE_PARTITION_STEM_RE.fullmatch(pq_path.stem.lower()):
                pq_path, rel = pq_path.parent, rel.parent
                if rel in folders:
                    continue
                folders.add(rel)
            found.append((pq_path, rel, rel_tier))
    return found


def _table_files(table_path: Path) -> list[Path]:
    """Return a table's Parquet file, or every Hive partition file in its folder."""
    if table_path.is_file():
        return [table_path]
    if not table_path.is_dir():
        return []
    return [
        f
        for f in sorted(table_path.glob("*.parquet"))
        if f.is_file() and _HIVE_PARTITION_STEM_RE.fullmatch(f.stem.lower())
    ]


def _rogue_partition_entries(
    table_path: Path,
    *,
    known_table_paths: Collection[Path] = (),
) -> list[str]:
    """Detect ``*.parquet`` directories or untracked non-Hive ``*.parquet`` files in a folder."""
    if not table_path.is_dir():
        return []
    known = {p.resolve() for p in known_table_paths}
    errors: list[str] = []
    for entry in sorted(table_path.glob("*.parquet")):
        if entry.is_dir():
            errors.append(
                f"{entry.name}: unexpected directory ending in '.parquet' inside partitioned table."
            )
            continue
        if not _HIVE_PARTITION_STEM_RE.fullmatch(entry.stem.lower()):
            if entry.resolve() not in known:
                errors.append(
                    f"{entry.name}: unexpected non-Hive '.parquet' file inside partitioned table."
                )
    return errors


def partition_values_for_path(file: Path) -> dict[str, str]:
    """Return the label in a partition's name: ``state=FL.parquet`` is ``{"state": "FL"}``."""
    key, _, value = file.stem.partition("=")
    return {key: value}


_partition_values = partition_values_for_path


def _verify_table(
    table_path: Path,
    contract: Mapping[str, Any],
    *,
    known_table_paths: Collection[Path] = (),
    open_files: dict[Path, pq.ParquetFile] | None = None,
) -> list[str]:
    """Check every file of a table against its contract, and every partition against its label."""
    errors = _rogue_partition_entries(table_path, known_table_paths=known_table_paths)
    files = _table_files(table_path)
    if not files:
        errors.append(f"No readable Parquet files found for {table_path.name}.")
        return errors
    for file in files:
        pf: pq.ParquetFile | None = open_files.get(file) if open_files is not None else None
        if pf is None:
            try:
                pf = pq.ParquetFile(file)
            except (pa.ArrowInvalid, OSError) as exc:
                prefix = f"{file.name}: " if file != table_path else ""
                errors.append(f"{prefix}Unreadable or corrupt Parquet file: {exc}")
                continue
            if open_files is not None:
                open_files[file] = pf
        found = verify_odcs_arrow_parity(pf, contract)
        if file != table_path:
            found = [
                f"{file.name}: {e}"
                for e in (*found, *_verify_partition_label(file, contract, pf=pf))
            ]
        errors += found
    return errors


def _verify_partition_label(
    file: Path,
    contract: Mapping[str, Any],
    *,
    pf: pq.ParquetFile | None = None,
) -> list[str]:
    """Check that a partition holds only the value in its name, and that the key includes it.

    Together these keep keys unique across a table's files when they are unique in each file.
    """
    errors = []
    primary_key = _extract_contract_primary_key(contract)
    try:
        reader = pf if pf is not None else pq.ParquetFile(file)
        schema_names = set(reader.schema_arrow.names)
    except (pa.ArrowInvalid, OSError) as exc:
        return [f"Unreadable or corrupt Parquet file: {exc}"]
    for key, value in partition_values_for_path(file).items():
        column = PARTITION_COLUMNS.get(key)
        if column is None or column not in schema_names:
            errors.append(f"no column holds partition {key!r} (expected {column}).")
            continue
        if not primary_key:
            errors.append(f"partitioned table lacks a declared primaryKey containing {column}.")
        elif column not in primary_key:
            errors.append(f"primaryKey {list(primary_key)} lacks the partition column {column}.")
        try:
            held = pc.unique(reader.read(columns=[column])[column]).to_pylist()
        except (pa.ArrowInvalid, OSError) as exc:
            errors.append(f"failed reading partition column {column!r}: {exc}")
            continue
        if held not in ([], [value]):
            errors.append(f"{column} holds {held[:5]}, not only {value!r}.")
    return errors


def _infer_entity_grain_from_receipt(pq_path: Path) -> EntityGrain:
    rec_path = receipt_path_for(pq_path)
    if rec_path.is_file():
        try:
            payload = json.loads(rec_path.read_text(encoding="utf-8"))
            grain = str(payload.get("entity_grain") or "")
            if grain in _VALID_ENTITY_GRAINS:
                return grain  # type: ignore[return-value]
        except (OSError, ValueError, TypeError):
            pass
    return "voter_aggregate"


# ---------------------------------------------------------------------------
# Centralized DDK 0.1 Layer (`role`), `origin`, `model`, and `derived_from` Registry
# ---------------------------------------------------------------------------
#
# Classification rule (consistent across all 235 catalog datasets):
# - ``source_record``: Faithful parsed/normalized direct official government/publisher records
#   (``origin="publisher"``).
# - ``application``: Consumer-facing analytical outputs, marts, state-rate summaries, BI/Tableau
#   presentation views, and non-diagnostic core summary modules (``origin="rule"``).
# - ``evidence``: QA scorecards, reporting completeness scorecards, concordance audits,
#   sentinel/missingness/anomaly matrices, and read-only probe/canary snapshots.
# - ``derived``: Deterministic internal transforms/bridges/crosswalks/rollups/joins
#   (``origin="rule"``), external third-party compiled/harmonized datasets derived from lower
#   official sources (``origin="third_party"``), AND all statistical/ML-modeled outputs
#   (``origin="model"`` with complete DDK ``modelMethod`` metadata). Note:
#   ``precinct_monotone_ei_diagnostics`` is consistently classified as ``role="derived"``,
#   ``origin="model"`` (rather than ``evidence``) so every statistical estimator carries
#   uniform ``(derived, model)`` provenance and a ``modelMethod`` record.


@dataclass(frozen=True)
class DDKLayerEntry:
    """Centralized DDK layer, origin, product, topics, visibility, series, and lineage entry."""

    role: ContractRole
    origin: ContractOrigin
    layer: ContractLayer = "linked"
    product_alias: str = DEFAULT_ODPS_PRODUCT_ALIAS
    topics: tuple[str, ...] = ()
    visibility: ContractVisibility | None = None
    series: DatasetSeriesSpec | None = None
    primary_key_override: tuple[str, ...] = ()
    derived_from: tuple[dict[str, Any], ...] = ()
    model_method: ModelMethodSpec | None = None
    is_external_source: bool = False
    description: str | None = None
    dataset_id_override: str | None = None


def _is_external_model_dataset(spec: DatasetSpec) -> bool:
    """Return True when an ``origin='model'`` dataset originates from an external producer."""
    entry = _lookup_ddk_layer_entry(spec.table_name)
    return entry is not None and entry.is_external_source


_MODEL_METHODS: dict[str, ModelMethodSpec] = {
    "sentinel_churn_anomaly_scores": ModelMethodSpec(
        id="eavs-clc/sentinel-churn-eb-nmf",
        version="1.0.0",
        configuration_sha256=_model_config_sha256(
            {
                "module": "companions/state_admin/sentinel_churn_ingest.py",
                "estimator": (
                    "hierarchical_empirical_bayes_partial_pooling_plus_rank2_irls_huber_nmf"
                ),
                "disclosure_control": "joint_k11_and_step4b",
                "utah_mn2_protected_filter": True,
                "compound_window_scaling": True,
            }
        ),
        review="spot_checked",
    ),
    "precinct_monotone_ei_diagnostics": ModelMethodSpec(
        id="eavs-clc/manski-pepper-monotone-ei",
        version="1.0.0",
        configuration_sha256=_model_config_sha256(
            {
                "module": "companions/crosswalks/precinct_block_spine.py",
                "estimator": "finite_sample_manski_pepper_miv_ei_plus_das_mc",
                "bounds": "duncan_davis_and_direction_agnostic_miv",
                "point_est_gate_max_width_pp": 20.0,
                "point_est_gate_max_quarantined_share": 0.20,
                "point_est_gate_max_unmatched_share": 0.05,
                "race_taxonomy_vintage": "omb_1997",
            }
        ),
        review="spot_checked",
    ),
    "polling_wait_times_mrp_county": ModelMethodSpec(
        id="eavs-clc/spae-2024-ordered-logit-mrp",
        version="1.0.0",
        configuration_sha256=_model_config_sha256(
            {
                "module": "companions/shocks_polls/wait_times_mrp_ingest.py",
                "estimator": "spae_2024_individual_ordered_logit_mrp",
                "cv_folds": 5,
                "cv_group": "county",
                "kill_gate_min_weighted_spearman": 0.60,
                "kill_gate_min_ppi90_coverage": 0.85,
                "mrp_point_estimates_killed": True,
            }
        ),
        review="spot_checked",
    ),
    "bluedown_2020_county_tract_diagnostics": ModelMethodSpec(
        id="google-research/bluedown-das-2020",
        version="2020-pl94-v1",
        configuration_sha256=_model_config_sha256(
            {
                "producer": "Google Research BlueDown",
                "source_doi": "10.7910/DVN/BLUEDOWN",
                "target": "2020 Census TopDown DAS P.L. 94-171",
                "geography": "state_county_tract",
                "race_taxonomy_vintage": "omb_1997",
            }
        ),
        review="spot_checked",
    ),
    "bluedown_2020_blocks": ModelMethodSpec(
        id="google-research/bluedown-das-2020",
        version="2020-pl94-v1",
        configuration_sha256=_model_config_sha256(
            {
                "producer": "Google Research BlueDown",
                "source_doi": "10.7910/DVN/BLUEDOWN",
                "target": "2020 Census TopDown DAS P.L. 94-171",
                "geography": "multi_child_2020_blocks",
                "race_taxonomy_vintage": "omb_1997",
            }
        ),
        review="unreviewed",
    ),
    "chen_2016_county_wait_times": ModelMethodSpec(
        id="chen-et-al-2022/smartphone-wait-ebayes",
        version="2016-dataverse-v1",
        configuration_sha256=_model_config_sha256(
            {
                "producer": "Chen, Haggag, Pope, and Rohla (2022)",
                "dataverse_file_id": 4161010,
                "estimator": "empirical_bayes_shrinkage_smartphone_dwell_model",
                "election_year": 2016,
            }
        ),
        review="unreviewed",
    ),
    "chen_2016_site_bg_wait_summary": ModelMethodSpec(
        id="chen-et-al-2022/smartphone-wait-dwell-summary",
        version="2016-dataverse-v1",
        configuration_sha256=_model_config_sha256(
            {
                "producer": "Chen, Haggag, Pope, and Rohla (2022)",
                "estimator": "smartphone_dwell_time_site_bg_quantiles",
                "election_year": 2016,
            }
        ),
        review="unreviewed",
    ),
    "jansa_dori_2004_2024": ModelMethodSpec(
        id="jansa-2026/bayesian-irt-dori",
        version="2004-2024-dvn-lzntjs",
        configuration_sha256=_model_config_sha256(
            {
                "producer": "Jansa (2026)",
                "source_doi": "10.7910/DVN/LZNTJS",
                "estimator": "bayesian_irt_difficulty_of_registration_index",
                "years": "2004-2024",
            }
        ),
        review="unreviewed",
    ),
}

_EXT_EAC_EAVS = _ext_ref("EAC EAVS 2004-2024 jurisdiction release files", "publisher")
_EXT_EAC_POLICY = _ext_ref("EAC Election Administration Policy Survey 2004-2024", "publisher")
_EXT_CENSUS_PL94 = _ext_ref(
    "U.S. Census Bureau 2020 Decennial P.L. 94-171 Redistricting Data", "publisher"
)
_EXT_CENSUS_TIGER_BLOCKS = _ext_ref(
    "U.S. Census Bureau TIGER/Line 2020 Tabulation Blocks", "publisher"
)
_EXT_MRLC_NLCD = _ext_ref("MRLC NLCD 2021 Land Cover L48", "publisher")
_EXT_CENSUS_GAZ = _ext_ref(
    "U.S. Census Bureau Gazetteer & FIPS Reference Files (2020/2022+)", "publisher"
)
_EXT_HUD_USPS = _ext_ref("HUD USPS ZIP-to-County Crosswalk API", "publisher")
_EXT_RDH_2024 = _ext_ref(
    "Redistricting Data Hub (RDH) 2024 General Election Precinct Returns & Shapefiles",
    "third_party",
)
_EXT_RDH_2026 = _ext_ref(
    "Redistricting Data Hub (RDH) 2026 General Election Precinct Returns & Shapefiles",
    "third_party",
)
_EXT_STATE_SOS_2024 = _ext_ref(
    "State Secretary of State 2024 Official Election Returns & County GIS", "publisher"
)
_EXT_STATE_SOS_2026 = _ext_ref(
    "State Secretary of State 2026 Official Election Returns & County GIS", "publisher"
)
_EXT_NOAA_GHCN = _ext_ref("NOAA NCEI GHCN-Daily Weather Station Observations", "publisher")
_EXT_LODES8 = _ext_ref("U.S. Census Bureau LEHD LODES8 Commuting Flows", "publisher")
_EXT_SPAE_2024 = _ext_ref("MIT SPAE 2024 Survey Microdata (doi:10.7910/DVN/GWBAP5)", "third_party")
_EXT_NC_SBE_ABSENTEE = _ext_ref(
    "NC State Board of Elections 2024 & 2026 Absentee Ballot Files", "publisher"
)
_EXT_NYT_2024_PRECINCT = _ext_ref(
    "New York Times 2024 National Precinct Election Map Data", "third_party"
)

_PRECINCT_SERIES_2024 = DatasetSeriesSpec(
    id=PRECINCT_CROSSWALK_SERIES_ID,
    edition="2024",
    title=PRECINCT_CROSSWALK_SERIES_TITLE,
)
_PRECINCT_SERIES_2026 = DatasetSeriesSpec(
    id=PRECINCT_CROSSWALK_SERIES_ID,
    edition="2026",
    title=PRECINCT_CROSSWALK_SERIES_TITLE,
)

DDK_LAYER_REGISTRY: dict[str, DDKLayerEntry] = {
    # =========================================================================
    # Tier A — L4 answers (9 Flagship Analytical Marts; ONLY role="application")
    # =========================================================================
    "mart_1_turnout_residual_votes": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("turnout-benchmarks",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_processed_state_rates"),
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_enriched_medsl_presidential", optional=True),
            _ext_ref("UF Election Lab VEP Turnout Dataset", "third_party"),
            _ext_ref("MIT Elections Performance Index (EPI)", "third_party"),
            _ext_ref("FEC Federal Election Totals Summary", "publisher"),
            _ext_ref("FVAP Post-Election Voting Survey (UOCAVA)", "publisher"),
            _ext_ref("Sentencing Project Locked-Out Felon Estimates", "third_party"),
        ),
    ),
    "mart_2_mail_rejection_lost_votes": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("mail-voting-usps",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_state"),
            _local_ref("policy_law_in_force_master_panel", optional=True),
            _local_ref("state_admin_mail_lifecycle_funnel_7state", optional=True),
            _local_ref("state_admin_mail_lifecycle_late_risk", optional=True),
            _local_ref("state_admin_usps_rto_county_exposure_2026", optional=True),
            _local_ref("state_admin_usps_spm_county_rollup", optional=True),
            _ext_ref(
                "State Admin Mail Return Details (CA/GA/ME/NC/NJ/NV/OH/OR/PA/UT/WA/WI)",
                "publisher",
            ),
        ),
    ),
    "mart_3_list_maintenance_policy": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("voter-rolls-eric", "election-laws-litigation"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_cleaned_policy_survey"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_state"),
            _local_ref("policy_law_in_force_master_panel", optional=True),
            _local_ref("state_admin_eric_exit_multistate_panel_2009_2026", optional=True),
            _local_ref("state_admin_jansa_dori_2004_2024", optional=True),
            _local_ref("sentinel_churn_anomaly_scores", optional=True),
            _local_ref("sentinel_voter_churn_k11", optional=True),
            _ext_ref("COVI Statutory Panel Values (covi_values_1996_2024.parquet)", "third_party"),
            _ext_ref("State Monthly List Maintenance Reports (KY/TN/UT/WI)", "publisher"),
            _ext_ref("LegiScan & OpenStates Election Legislation Feeds", "third_party"),
            _ext_ref("MAP Scores & SDI 2.0 Policy Indicators", "third_party"),
        ),
    ),
    "mart_4_polling_access_voter_exp": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("polling-access-waits",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_external_usda_ers_rucc_2023", optional=True),
            _local_ref("eavs_external_usda_ers_uic_2024", optional=True),
            _local_ref("shocks_polls_chen_2016_county_wait_times", optional=True),
            _local_ref("shocks_polls_county_polling_shock_features", optional=True),
            _local_ref("shocks_polls_live_10_feeds_canary_snapshot", optional=True),
            _local_ref("shocks_polls_nc_2020_2026_polling_places", optional=True),
            _local_ref("shocks_polls_polling_wait_times_mrp_county", optional=True),
            _local_ref("shocks_polls_tenex_hourly_checkins_2024_2026", optional=True),
            _EXT_LODES8,
            _EXT_NOAA_GHCN,
            _ext_ref("CES & SPAE Survey Aggregates", "third_party"),
            _ext_ref("Public Integrity Polling Places & FL/MD Drop-Box PDFs", "third_party"),
        ),
    ),
    "mart_5_tech_audits_certification": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("voting-equipment-audits",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_processed_state_rates"),
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_external_verified_voting_2024", optional=True),
            _ext_ref(
                "Verified Voting Audit Laws Panel (verified_voting_audit_laws.parquet)",
                "third_party",
            ),
            _ext_ref("EAC VVSG Voting Systems & VSTL Testing Labs", "publisher"),
            _ext_ref("Federal Register Voting-System Notices", "publisher"),
            _ext_ref("State Post-Election RLA/Sample Audits (CO/GA/NC/NM/RI)", "publisher"),
        ),
    ),
    "mart_6_governance_finance_shocks": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("election-finance-vendors",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_external_openfema_disasters", optional=True),
            _local_ref("eavs_external_usda_ers_rucc_2023", optional=True),
            _local_ref("finance_alfin_county_units", optional=True),
            _local_ref("finance_county_election_budgets_harmonized", optional=True),
            _local_ref("finance_election_vendor_checkbooks", optional=True),
            _local_ref("finance_irs_990_election_grants_2021_2025", optional=True),
            _ext_ref(
                "OpenFEMA Bulk Disaster Declarations (openfema_bulk_2004_2026.parquet)",
                "publisher",
            ),
            _ext_ref("NOAA Storm Events & USAspending HAVA Grants", "publisher"),
            _ext_ref("CA SCO, CO TRACER & NY Socrata Finance Disclosures", "publisher"),
            _ext_ref("EVIC/BPC/Ferrer/Hall/ALARM/Voteview Research Panels", "third_party"),
        ),
    ),
    "mart_7_equity_disability_tribal_litigation": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("election-laws-litigation", "geographic-reference"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_external_vra_sec203", optional=True),
            _local_ref("eavs_external_county_cvap_5yr", optional=True),
            _ext_ref(
                "Census ACS B18101/S1810, CPS Disability, PDB, AIANNH, BLS LAUS & CDC SVI",
                "publisher",
            ),
            _ext_ref("State Voter Race/Language Panels (AL/FL/LA/NC/SC/TX/WA)", "publisher"),
            _ext_ref(
                "CourtListener, Sentencing Project & UMich VRA Research Panels", "third_party"
            ),
        ),
    ),
    "mart_8_cd_rollups_cvr_forensics": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("precincts-redistricting", "turnout-benchmarks"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_bridge_county_2020_2022"),
            _local_ref("eavs_dim_cd_118"),
            _local_ref("eavs_dim_cd_119"),
            _local_ref("eavs_dim_cd_120"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_dim_vcu_jurisdiction", optional=True),
            _local_ref("crosswalks_census_rdo_2027_bef_cd120_sld26", optional=True),
            _local_ref("crosswalks_precinct_crosswalk_2024", optional=True),
            _local_ref("crosswalks_precinct_block_weights_2024", optional=True),
            _local_ref("crosswalks_precinct_crosswalk_2024_qa", optional=True),
            _local_ref("crosswalks_precinct_2024_expansion", optional=True),
            _local_ref("crosswalks_precinct_2024_block_weights", optional=True),
            _local_ref("crosswalks_precinct_2024_expansion_qa", optional=True),
            _local_ref("crosswalks_precinct_canonical_crosswalk", optional=True),
            _local_ref("crosswalks_precinct_block_weights_2020", optional=True),
            _ext_ref("MCDC Geocorr CD Crosswalk & Block-VAP Weights", "third_party"),
            _ext_ref(
                "Cast Vote Record (CVR) Archives (AK/NV/GA/MN/NYC/WI/Kuriwaki)", "third_party"
            ),
        ),
    ),
    "mart_9_vcu_jurisdictions": DDKLayerEntry(
        role="application",
        origin="rule",
        layer="answers",
        product_alias="eavs-analytical-marts",
        topics=("geographic-reference", "turnout-benchmarks"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_dim_vcu_jurisdiction"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020", optional=True),
            _local_ref("eavs_external_verified_voting_2024", optional=True),
            _local_ref("eavs_enriched_vv_dre_audit_2024_jurisdiction", optional=True),
            _local_ref("eavs_external_vra_sec203", optional=True),
            _local_ref("st_ma_sec_registration", optional=True),
            _local_ref("st_ma_sec_turnout_mail", optional=True),
            _local_ref("state_admin_wi_list_maintenance_muni", optional=True),
            _local_ref("state_admin_ri_rla_sampled_batches", optional=True),
            _local_ref("st_me_absentee_summary", optional=True),
            _local_ref("shocks_polls_publici_polling_jurisdiction_panel", optional=True),
            _local_ref("finance_mohr_general", optional=True),
            _local_ref("finance_state_comptroller_elections", optional=True),
            _local_ref("finance_irs_990_election_grants_2021_2025", optional=True),
            _local_ref("crosswalks_precinct_2024_block_weights", optional=True),
            _ext_ref(
                "MIT MEDSL 2024 Official Precinct Presidential Returns "
                "(medsl_2024_official_precinct)",
                "third_party",
            ),
            _ext_ref(
                "New York Times 2024 Precinct Presidential Results (nyt_2024_pres_precincts)",
                "third_party",
            ),
        ),
    ),
    # =========================================================================
    # Tier B — L3 linked (28 Public: 8 dims/bridges + 4 scorecards + 16 panels)
    # =========================================================================
    "dim_state": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        derived_from=(_EXT_CENSUS_GAZ, _EXT_EAC_EAVS),
    ),
    "dim_county_2020": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        derived_from=(_local_ref("eavs_dim_state"), _EXT_CENSUS_GAZ),
    ),
    "dim_county_2022": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        derived_from=(_local_ref("eavs_dim_state"), _EXT_CENSUS_GAZ),
    ),
    "dim_cd_118": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "precincts-redistricting"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_state"),
            _local_ref("crosswalks_rel2020_cd118_county_2020", optional=True),
            _ext_ref("U.S. Census Bureau 118th Congressional District Reference", "publisher"),
        ),
    ),
    "dim_cd_119": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "precincts-redistricting"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_state"),
            _local_ref("crosswalks_rel2020_cd119_county_2022", optional=True),
            _local_ref("crosswalks_rel2020_cd119_county_2020", optional=True),
            _ext_ref("U.S. Census Bureau 119th Congressional District Reference", "publisher"),
        ),
    ),
    "dim_cd_120": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "precincts-redistricting"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_state"),
            _local_ref("crosswalks_census_rdo_2027_bef_cd120_sld26", optional=True),
            _ext_ref("U.S. Census Bureau 120th Congressional District Reference", "publisher"),
        ),
    ),
    "bridge_county_2020_2022": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
        ),
    ),
    "dim_vcu_jurisdiction": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_state"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_county_2020", optional=True),
            _ext_ref(
                "Census Connecticut Town-to-Planning-Region Crosswalk "
                "(eavs/assets/ct_town_planning_region_fips.csv)",
                "publisher",
            ),
        ),
    ),
    "eavs_geo_bridge": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("geographic-reference", "data-transparency"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_dim_county_2020"),
            _local_ref("eavs_dim_county_2022"),
            _EXT_CENSUS_GAZ,
        ),
    ),
    "transparency_scorecard_state": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
            _local_ref("eavs_dim_state"),
        ),
    ),
    "transparency_scorecard_jurisdiction": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
        ),
    ),
    "verified_voting_dre_audit_2024_state": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("voting-equipment-audits", "data-transparency"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_enriched_vv_dre_audit_2024_jurisdiction"),
            _local_ref("eavs_dim_state"),
        ),
    ),
    "verified_voting_dre_audit_2024_jurisdiction": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("voting-equipment-audits", "data-transparency"),
        visibility="public",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_external_verified_voting_2024"),
        ),
    ),
    "county_election_budgets_harmonized": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        derived_from=(
            _local_ref("finance_alfin_county_units"),
            _local_ref("finance_state_comptroller_elections"),
            _local_ref("finance_mi_wa_va_election_coa_actuals"),
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _ext_ref("Mohr et al. county election finance panels", "third_party"),
            _ext_ref("California State Controller county election spending", "publisher"),
        ),
    ),
    "law_in_force_master_panel": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        derived_from=(
            _local_ref("policy_law_in_force_events"),
            _local_ref("policy_law_in_force_elections"),
            _local_ref("policy_law_in_force_context"),
            _local_ref("policy_covi_raw_statutory_1996_2024"),
            _local_ref("policy_verified_voting_audit_recount_laws"),
            _local_ref("eavs_dim_state"),
        ),
    ),
    "mail_lifecycle_funnel_7state": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("state_admin_nc_mail_arrival_county_agg"),
            _EXT_NC_SBE_ABSENTEE,
            _ext_ref("WA/NV/ME/GA/PA/FL/CA State & County Absentee Lifecycle Files", "publisher"),
            _EXT_EAC_EAVS,
        ),
    ),
    "mail_lifecycle_late_risk": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=False,
        model_method=None,
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("state_admin_mail_lifecycle_funnel_7state"),
            _local_ref("state_admin_usps_spm_county_rollup"),
            _EXT_NOAA_GHCN,
            _ext_ref("USPS MPFR/S&DC/PRC Facility Modernization Records", "publisher"),
        ),
    ),
    "mail_lifecycle_birdie_disparities_k11": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("state_admin_nc_mail_arrival_county_race_k11"),
            _EXT_NC_SBE_ABSENTEE,
            _ext_ref(
                "SC State Election Commission & FL Division of Elections Mail Data", "publisher"
            ),
        ),
    ),
    "usps_spm_county_rollup": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        derived_from=(
            _local_ref("state_admin_usps_spm_zcta3"),
            _local_ref("eavs_dim_county_2022"),
            _EXT_HUD_USPS,
        ),
    ),
    "usps_rto_county_exposure_2026": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        derived_from=(
            _local_ref("state_admin_usps_3d_base_service_standards_202611"),
            _local_ref("state_admin_usps_fast_facility_routing_2026"),
            _local_ref("state_admin_usps_district_tail_variance_fy21_fy26"),
            _local_ref("eavs_dim_county_2022"),
            _EXT_CENSUS_GAZ,
        ),
    ),
    "county_polling_shock_features": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("shocks_polls_spae_2024_mrp_design_matrix"),
            _local_ref("shocks_polls_nc_2020_2026_polling_places"),
            _ext_ref("Public Integrity Historical U.S. Polling Places", "third_party"),
            _EXT_LODES8,
            _EXT_NOAA_GHCN,
            _EXT_HUD_USPS,
        ),
    ),
    "polling_wait_times_mrp_county": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="linked",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        model_method=_MODEL_METHODS["polling_wait_times_mrp_county"],
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("shocks_polls_spae_2024_mrp_design_matrix"),
            _local_ref("shocks_polls_county_polling_shock_features"),
            _EXT_SPAE_2024,
            _EXT_HUD_USPS,
            _EXT_LODES8,
        ),
    ),
    "sentinel_voter_churn_k11": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric",),
        visibility="public",
        is_external_source=False,
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _ext_ref("NC SBE Historical Voter Registration Snapshots (2024-2026)", "publisher"),
            _ext_ref("Washoe County NV Official Voter Roll Datafiles", "publisher"),
            _ext_ref("Civic Tech DC voter-snapshots Aggregate Panel", "third_party"),
        ),
    ),
    "sentinel_churn_anomaly_scores": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="linked",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric",),
        visibility="public",
        model_method=_MODEL_METHODS["sentinel_churn_anomaly_scores"],
        derived_from=(
            _local_ref("sentinel_voter_churn_k11"),
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _ext_ref(
                "IRS SOI County Migration & CDC 18+ Mortality Expected Natural Churn",
                "publisher",
            ),
            _ext_ref(
                "Historical Prior-Release EAVS A12 Quality-Mask Bootstrap",
                "publisher",
            ),
        ),
    ),
    "precinct_crosswalk_2024": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="public",
        series=_PRECINCT_SERIES_2024,
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _EXT_RDH_2024,
            _EXT_STATE_SOS_2024,
            _ext_ref("Official State/County Precinct GIS Shapefiles", "publisher"),
            _EXT_CENSUS_TIGER_BLOCKS,
            _EXT_CENSUS_PL94,
            _EXT_MRLC_NLCD,
        ),
    ),
    "precinct_2026_rdh": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="public",
        series=_PRECINCT_SERIES_2026,
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _EXT_RDH_2026,
            _EXT_STATE_SOS_2026,
            _EXT_CENSUS_TIGER_BLOCKS,
            _EXT_CENSUS_PL94,
        ),
    ),
    "precinct_block_weights_2024": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("crosswalks_precinct_crosswalk_2024"),
            _EXT_RDH_2024,
            _EXT_STATE_SOS_2024,
            _EXT_CENSUS_TIGER_BLOCKS,
            _EXT_CENSUS_PL94,
            _EXT_MRLC_NLCD,
        ),
    ),
    "precinct_monotone_ei_diagnostics": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="public",
        model_method=_MODEL_METHODS["precinct_monotone_ei_diagnostics"],
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("crosswalks_precinct_crosswalk_2024"),
            _EXT_CENSUS_PL94,
            _EXT_NYT_2024_PRECINCT,
        ),
    ),
    # =========================================================================
    # Tier C — L1 source (54 Canonical Public Source Tables)
    # =========================================================================
    "timeseries": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="source",
        product_alias="eavs-core-administration",
        topics=("data-transparency", "turnout-benchmarks"),
        visibility="public",
        derived_from=(_EXT_EAC_EAVS, _local_ref("eavs_dim_state")),
    ),
    "policy_survey": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="source",
        product_alias="eavs-core-administration",
        topics=("data-transparency", "election-laws-litigation"),
        visibility="public",
        derived_from=(_EXT_EAC_POLICY, _local_ref("eavs_dim_state")),
    ),
    "county_cvap_5yr": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "turnout-benchmarks"),
        visibility="public",
        is_external_source=True,
    ),
    "state_cvap_1yr": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "turnout-benchmarks"),
        visibility="public",
        is_external_source=True,
    ),
    "medsl_countypres_clean": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("turnout-benchmarks",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State Secretary of State Official County Presidential Returns", "publisher"),
            _ext_ref("MIT Election Data and Science Lab (MEDSL) County Returns", "third_party"),
        ),
    ),
    "openfema_disasters": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "election-finance-vendors"),
        visibility="public",
        is_external_source=True,
    ),
    "usda_ers_ersct_2025": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        is_external_source=True,
    ),
    "usda_ers_rucc_2023": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        is_external_source=True,
    ),
    "usda_ers_uic_2024": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference",),
        visibility="public",
        is_external_source=True,
    ),
    "verified_voting_2024": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("voting-equipment-audits",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State & County Voting-Equipment Deployment Records", "publisher"),
            _ext_ref("Verified Voting Verifier 2024 Compilation", "third_party"),
        ),
    ),
    "vra_sec203": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-geographic-reference",
        topics=("geographic-reference", "election-laws-litigation"),
        visibility="public",
        is_external_source=True,
    ),
    "alfin_county_units": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "alfin_state_benchmarks": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "dataverse_hill_ca_election_finance": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref(
                "California County Election Expenditure Reports (1992-2003, via Hill 2012)",
                "publisher",
            ),
        ),
    ),
    "dataverse_pope_mohr_nc_spending": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref(
                "NC County Election Spending & Governance Filings (1994-2014, via Pope/Mohr 2019)",
                "publisher",
            ),
        ),
    ),
    "dataverse_ritter_tolbert_cea_index": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _EXT_EAC_EAVS,
            _ext_ref(
                "Ritter & Tolbert (2020) County Election Administration Index Compilation",
                "third_party",
            ),
        ),
    ),
    "election_vendor_checkbooks": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=False,
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_state"),
            _ext_ref(
                "15 U.S. State & County Election Vendor Checkbooks & Procurement Portals",
                "publisher",
            ),
        ),
    ),
    "irs_990_election_grants_2021_2025": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "irs_990_funder_filings_summary": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "macoupin_alliance_grant_items": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "mi_wa_va_election_coa_actuals": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "state_comptroller_elections": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-finance-vendors",
        topics=("election-finance-vendors",),
        visibility="public",
        is_external_source=True,
    ),
    "courtlistener_purcell_citations": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref(
                "Federal & State Judicial Opinions (Public Domain Court Records)", "publisher"
            ),
            _ext_ref("Free Law Project CourtListener Citation Graph", "third_party"),
        ),
    ),
    "covi_raw_statutory_1996_2024": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State Election Statutes & COVID Emergency Rules (1996-2024)", "publisher"),
            _ext_ref("Cost of Voting Index (COVI) Statutory Coding Panel", "third_party"),
        ),
    ),
    "law_in_force_context": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State Election Statutes, VRAs & Administrative Rules", "publisher"),
            _ext_ref("Times, Places and Manner (TPM) CC BY 4.0 Legal Panel", "third_party"),
        ),
    ),
    "law_in_force_elections": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State Election Statutes & Election-Day Rules", "publisher"),
            _ext_ref("Times, Places and Manner (TPM) CC BY 4.0 Legal Panel", "third_party"),
        ),
    ),
    "law_in_force_events": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref(
                "Statutory, Constitutional, Executive & Judicial Voting-Law Events", "publisher"
            ),
            _ext_ref("Times, Places and Manner (TPM) CC BY 4.0 Event Log", "third_party"),
        ),
    ),
    "purcell_litigation_cases": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("Democracy Docket Case Tracker", "third_party"),
            _ext_ref("Stanford Healthy Elections Case Tracker", "third_party"),
            _ext_ref("Supreme Court Database (SCDB 2026)", "third_party"),
            _ext_ref("Federal Judicial Center Integrated Database (FJC IDB)", "publisher"),
        ),
    ),
    "scotus_shadow_docket_elections": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("U.S. Supreme Court Emergency Applications & Orders", "publisher"),
            _ext_ref("Harvard Dataverse Shadow Docket Archive (DVN/89VEX8)", "third_party"),
        ),
    ),
    "verified_voting_audit_recount_laws": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-laws-litigation",
        topics=("voting-equipment-audits", "election-laws-litigation"),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State Post-Election Audit & Recount Statutes", "publisher"),
            _ext_ref("Verified Voting Audit & Recount Law Database", "third_party"),
        ),
    ),
    "nc_mail_arrival_county_race_k11": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_state"),
            _EXT_NC_SBE_ABSENTEE,
        ),
    ),
    "street_50state_sigrej_2010_2022": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _EXT_EAC_EAVS,
            _ext_ref("Street et al. Signature Rejection & Cure Panel (DVN/5YRY9T)", "third_party"),
        ),
    ),
    "tx_sb1_mail_rejections_county": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("Texas Secretary of State SB 1 County Mail Rejection Reports", "publisher"),
            _ext_ref("Harvard Dataverse TX SB 1 Archive (DVN/PYXNDA)", "third_party"),
        ),
    ),
    "ucs_7county_precinct_rejections": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps", "precincts-redistricting"),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref(
                "County Precinct Ballot Rejection & Turnout Records (7 Counties)", "publisher"
            ),
            _ext_ref("Union of Concerned Scientists Dataverse (DVN/DZKGSJ)", "third_party"),
        ),
    ),
    "usps_3d_base_service_standards_202611": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
    ),
    "usps_district_tail_variance_fy21_fy26": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
    ),
    "usps_fast_facility_routing_2026": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
    ),
    "usps_spm_zcta3": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
    ),
    "wa_signature_late_rejections": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("Washington Secretary of State Ballot Return Records", "publisher"),
            _ext_ref("Harvard Dataverse WA Signature/Late Archive (DVN/JHRTN6)", "third_party"),
        ),
    ),
    "wi_md_or_az_mail_returns_2024_2026": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="public",
        is_external_source=True,
    ),
    "chen_2016_county_wait_times": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
        model_method=_MODEL_METHODS["chen_2016_county_wait_times"],
        derived_from=(
            _ext_ref("Chen et al. (2022) Smartphone Location Dwell Observations", "third_party"),
            _ext_ref("2016 U.S. Polling-Place Locations & State Election Laws", "publisher"),
        ),
    ),
    "chen_2016_polling_buildings": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("State & County 2016 Polling-Place Directories", "publisher"),
            _ext_ref("Building Footprint Polygons (via Chen et al. 2022)", "third_party"),
        ),
    ),
    "chen_2016_site_bg_wait_summary": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
        model_method=_MODEL_METHODS["chen_2016_site_bg_wait_summary"],
        derived_from=(
            _ext_ref("Chen et al. (2022) Smartphone Location Dwell Observations", "third_party"),
            _ext_ref("U.S. Census Bureau 2016 Block Groups & Building Footprints", "publisher"),
        ),
    ),
    "fl_2012_2016_evid_5min_checkins": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=False,
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _ext_ref(
                "Cottrell/Herron/Smith UNC Dataverse FL EViD Logs (evid-db.sqlite3)",
                "third_party",
            ),
            _ext_ref("Florida County EViD Early-Voting Check-In Logs (2012 & 2016)", "publisher"),
        ),
    ),
    "nc_2020_2026_early_vote_site_daily": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=False,
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _ext_ref(
                "NC SBE Voter-Level Absentee Ballot Files (absentee_2020..2026.zip)",
                "publisher",
            ),
        ),
    ),
    "nc_2020_2026_polling_places": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
    ),
    "ri_2018_ds200_scanner_calibration": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits", "voting-equipment-audits"),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("Rhode Island Board of Elections 2018 DS200 Scanner Logs", "publisher"),
            _ext_ref("Bernardo et al. RI DS200 Calibration Archive", "third_party"),
        ),
    ),
    "socrata_county_polls_dropboxes_w7d": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
    ),
    "tenex_hourly_checkins_2024_2026": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
    ),
    "tenex_wayback_wait_snapshots": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="public",
        is_external_source=True,
    ),
    "eric_exit_multistate_panel_2009_2026": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric",),
        visibility="public",
        is_external_source=True,
    ),
    "jansa_dori_2004_2024": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="source",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric", "election-laws-litigation"),
        visibility="public",
        is_external_source=True,
        model_method=_MODEL_METHODS["jansa_dori_2004_2024"],
        derived_from=(
            _ext_ref("State Statutory Voter Registration Laws (2004-2024)", "publisher"),
            _ext_ref("ERIC Membership History Records", "third_party"),
        ),
    ),
    "mcdonald_eric_ebu_rct_summary": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric",),
        visibility="public",
        is_external_source=True,
        derived_from=(
            _ext_ref("PA & NV Official Voter Registration & Turnout Records", "publisher"),
            _ext_ref("McDonald et al. ERIC EBU Mailing RCT Summary", "third_party"),
        ),
    ),
    "census_rdo_2027_bef_cd120_sld26": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting", "geographic-reference"),
        visibility="public",
        is_external_source=True,
    ),
    # =========================================================================
    # Local Internal Tables (19 Tables — visibility="internal", excluded from --public-only)
    # =========================================================================
    "policy_survey_sentinels": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="internal",
        derived_from=(_local_ref("eavs_cleaned_policy_survey"), _EXT_EAC_POLICY),
    ),
    "timeseries_sentinels": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="internal",
        derived_from=(_local_ref("eavs_cleaned_timeseries"), _EXT_EAC_EAVS),
    ),
    "timeseries_missingness": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="internal",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_timeseries_sentinels"),
        ),
    ),
    "timeseries_negative_anomalies": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="internal",
        derived_from=(_local_ref("eavs_cleaned_timeseries"), _EXT_EAC_EAVS),
    ),
    "uocava_anomalies": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency",),
        visibility="internal",
        derived_from=(_local_ref("eavs_cleaned_timeseries"),),
    ),
    "census_2020_first_last_name_priors": DDKLayerEntry(
        role="source_record",
        origin="publisher",
        layer="source",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric",),
        visibility="internal",
        is_external_source=True,
    ),
    "rosenman_2023_name_race_priors": DDKLayerEntry(
        role="derived",
        origin="third_party",
        layer="source",
        product_alias="eavs-voter-rolls-eric",
        topics=("voter-rolls-eric",),
        visibility="internal",
        is_external_source=True,
        derived_from=(
            _ext_ref("State Voter-File Self-Reported Race & Name Distributions", "publisher"),
            _ext_ref("Rosenman, Olivella & Imai (2023, DVN/SGKW0K)", "third_party"),
        ),
    ),
    "precinct_crosswalk_2024_qa": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="internal",
        derived_from=(
            _local_ref("crosswalks_precinct_crosswalk_2024"),
            _EXT_RDH_2024,
        ),
    ),
    "precinct_2026_rdh_qa": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="internal",
        derived_from=(
            _local_ref("crosswalks_precinct_2026_rdh"),
            _EXT_RDH_2026,
        ),
    ),
    "agol_wait_time_discovery_catalog": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="internal",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _ext_ref(
                "ArcGIS Online REST Sharing Search & FeatureService Metadata API", "publisher"
            ),
        ),
    ),
    "live_10_feeds_canary_snapshot": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="internal",
        is_external_source=False,
        primary_key_override=("site_id", "polled_utc"),
        dataset_id_override="shocks_polls_live_10_feeds_canary_snapshot",
        description=(
            "Point-in-time canary verification snapshot of 10 live county ArcGIS Online "
            "polling-place wait-time FeatureService feeds (zero voter PII)."
        ),
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _ext_ref(
                "County Election Office Live ArcGIS Online Wait-Time FeatureServices (10 feeds)",
                "publisher",
            ),
        ),
    ),
    "das_ppmf_replicate_canary": DDKLayerEntry(
        role="evidence",
        origin="rule",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="internal",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _ext_ref("U.S. Census Bureau 2020 DHC/MDF AMC PPMF Replicates (S3)", "publisher"),
            _EXT_CENSUS_PL94,
        ),
    ),
    "spae_2024_mrp_design_matrix": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-polling-access",
        topics=("polling-access-waits",),
        visibility="internal",
        primary_key_override=("Year", "survey_obs_idx", "county_fips_2022"),
        dataset_id_override="shocks_polls_spae_2024_mrp_design_matrix",
        description=(
            "MIT SPAE 2024 respondent-level MRP design matrix mapped to 2022+ counties via "
            "HUD USPS residential ZIP crosswalk weights (zero PII)."
        ),
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _EXT_SPAE_2024,
            _EXT_HUD_USPS,
        ),
    ),
    "bluedown_2020_blocks": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="internal",
        is_external_source=True,
        model_method=_MODEL_METHODS["bluedown_2020_blocks"],
        derived_from=(
            _ext_ref(
                "U.S. Census Bureau 2020 TopDown DAS P.L. 94-171 Redistricting File", "publisher"
            ),
            _ext_ref("Google Research BlueDown 2020 Denoising Model Release", "third_party"),
        ),
    ),
    "bluedown_2020_county_tract_diagnostics": DDKLayerEntry(
        role="derived",
        origin="model",
        layer="linked",
        product_alias="eavs-precincts-redistricting",
        topics=("precincts-redistricting",),
        visibility="internal",
        is_external_source=True,
        model_method=_MODEL_METHODS["bluedown_2020_county_tract_diagnostics"],
        derived_from=(
            _ext_ref(
                "U.S. Census Bureau 2020 TopDown DAS P.L. 94-171 Redistricting File", "publisher"
            ),
            _ext_ref("Google Research BlueDown 2020 Denoising Model Release", "third_party"),
        ),
    ),
    "nc_mail_arrival_county_agg": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-mail-usps",
        topics=("mail-voting-usps",),
        visibility="internal",
        derived_from=(
            _local_ref("eavs_dim_county_2022"),
            _local_ref("eavs_dim_state"),
            _EXT_NC_SBE_ABSENTEE,
        ),
    ),
    "state_rates": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-core-administration",
        topics=("data-transparency", "turnout-benchmarks"),
        visibility="internal",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_external_state_cvap_1yr"),
            _local_ref("eavs_dim_state"),
        ),
    ),
    "eavs_medsl_presidential": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-geographic-reference",
        topics=("turnout-benchmarks",),
        visibility="internal",
        derived_from=(
            _local_ref("eavs_cleaned_timeseries"),
            _local_ref("eavs_cleaned_geo_bridge"),
            _local_ref("eavs_external_medsl_countypres"),
        ),
    ),
    "scotus_shadow_docket_annual_summary": DDKLayerEntry(
        role="derived",
        origin="rule",
        layer="linked",
        product_alias="eavs-laws-litigation",
        topics=("election-laws-litigation",),
        visibility="internal",
        derived_from=(_local_ref("litigation_scotus_shadow_docket_elections"),),
    ),
}


def _lookup_ddk_layer_entry(table_name: str) -> DDKLayerEntry | None:
    """Resolve explicit DDK layer, origin, model, and lineage metadata for any table name."""
    return DDK_LAYER_REGISTRY.get(str(table_name).strip().lower())


def _apply_ddk_layer_override(
    spec: DatasetSpec,
    *,
    seen_dataset_ids: set[str] | None = None,
    schema_cols: Collection[str] | None = None,
) -> DatasetSpec:
    """Apply centralized DDK layer/origin/product/topic/visibility/series/lineage metadata."""
    entry = _lookup_ddk_layer_entry(spec.table_name)
    if entry is None:
        return spec
    ds_id = spec.dataset_id
    if entry.dataset_id_override and (
        seen_dataset_ids is None or entry.dataset_id_override not in seen_dataset_ids
    ):
        if seen_dataset_ids is not None:
            seen_dataset_ids.discard(spec.dataset_id)
            seen_dataset_ids.add(entry.dataset_id_override)
        ds_id = entry.dataset_id_override
    pk = spec.primary_key
    if not pk and entry.primary_key_override:
        if schema_cols is None or all(col in schema_cols for col in entry.primary_key_override):
            pk = entry.primary_key_override
    return replace(
        spec,
        dataset_id=ds_id,
        primary_key=pk,
        ddk_role=spec.ddk_role if spec.ddk_role is not None else entry.role,
        ddk_layer=spec.ddk_layer if spec.ddk_layer is not None else entry.layer,
        product_alias=spec.product_alias if spec.product_alias is not None else entry.product_alias,
        series=spec.series if spec.series is not None else entry.series,
        visibility=entry.visibility if entry.visibility is not None else spec.visibility,
        origin=entry.origin,
        tags=entry.topics if entry.topics else spec.tags,
        model_method=(spec.model_method if spec.model_method is not None else entry.model_method),
        derived_from=spec.derived_from if spec.derived_from else entry.derived_from,
        description=spec.description or (entry.description or ""),
    )


def _with_identifier_links(spec: DatasetSpec, column_names: Sequence[str]) -> DatasetSpec:
    """Link every column tagged with a shared identifier to the table that lists its values."""
    declared = {(r.from_columns, r.to_dataset) for r in spec.relationships}
    skipped = set(spec.skip_auto_links)
    links = tuple(
        replace(_IDENTIFIER_LISTS[concept], from_columns=(column,))
        for column, concept in _column_concepts(spec, column_names).items()
        if column not in skipped
        and concept in _IDENTIFIER_LISTS
        and _IDENTIFIER_LISTS[concept].to_dataset != spec.table_name
        and ((column,), _IDENTIFIER_LISTS[concept].to_dataset) not in declared
    )
    return replace(spec, relationships=(*spec.relationships, *links))


def _resolve_spec_for_parquet(
    pq_path: Path,
    rel: Path,
    rel_tier: str,
    schema: pa.Schema,
    registered: Mapping[str, DatasetSpec],
    seen_dataset_ids: set[str],
    *,
    strict_quality_columns: bool = True,
) -> DatasetSpec:
    connector_tier: ConnectorTier = (
        "B" if rel_tier == "tier_b" else ("C" if rel_tier == "tier_c" else "A")
    )
    fallback_id = rel.as_posix().removesuffix(".parquet").replace("/", "__")
    schema_cols = set(schema.names)

    rel_low = rel.as_posix().lower()
    reg: DatasetSpec | None = None
    for suffix, spec_key in _PATH_SUFFIX_SPEC_KEYS.items():
        if rel_low.endswith(suffix):
            reg = CORE_DATASET_SPECS.get(spec_key)
            break
    if reg is None:
        stem_low = pq_path.stem.lower()
        reg = registered.get(pq_path.name.lower()) or registered.get(stem_low)
        if reg is None:
            stripped_stem = _VINTAGE_SUFFIX_RE.sub("", stem_low)
            if stripped_stem and stripped_stem != stem_low:
                reg = registered.get(stripped_stem) or registered.get(
                    f"__vintage__:{stripped_stem}"
                )
    if reg is not None:
        pk = reg.primary_key if all(k in schema_cols for k in reg.primary_key) else ()
        ukeys = tuple(uk for uk in reg.unique_keys if uk and all(k in schema_cols for k in uk))
        ctags = {k: v for k, v in reg.concept_tags.items() if k in schema_cols}
        missing_cc = sorted(c for c in reg.column_constraints if c not in schema_cols)
        missing_q: list[tuple[str, list[str]]] = []
        for idx, rule in enumerate(reg.quality):
            miss = sorted(_quality_rule_referenced_columns(rule) - schema_cols)
            if miss:
                missing_q.append((str(rule.get("id") or f"quality[{idx}]"), miss))
        if strict_quality_columns and (missing_cc or missing_q):
            details = []
            if missing_cc:
                details.append(f"column_constraints missing column(s) {missing_cc}")
            if missing_q:
                details.append(f"quality rule(s) missing column(s) {missing_q}")
            raise ValueError(
                f"{rel} ({reg.dataset_id}) omits required quality columns: {'; '.join(details)}. "
                "Pass strict_quality_columns=False only for minimal synthetic fixtures."
            )
        cconstraints = {k: v for k, v in reg.column_constraints.items() if k in schema_cols}
        qrules = _filter_quality_rules_for_columns(reg.quality, schema_cols)
        ds_id = reg.dataset_id if reg.dataset_id not in seen_dataset_ids else fallback_id
        seen_dataset_ids.add(ds_id)
        return _apply_ddk_layer_override(
            replace(
                reg,
                dataset_id=ds_id,
                tier=connector_tier,
                primary_key=pk,
                unique_keys=ukeys,
                concept_tags=ctags,
                column_constraints=cconstraints,
                quality=qrules,
                physical_name=pq_path.name,
            ),
            seen_dataset_ids=seen_dataset_ids,
            schema_cols=schema_cols,
        )

    origin: ContractOrigin = "publisher" if rel.parts[0] == "external" else "rule"
    stem_low = pq_path.stem.lower()
    visibility: ContractVisibility = (
        "internal" if any(tok in stem_low for tok in _INTERNAL_VISIBILITY_TOKENS) else "public"
    )
    grain = _infer_entity_grain_from_receipt(pq_path)
    ds_id = fallback_id
    seen_dataset_ids.add(ds_id)
    safe_table = _sanitize_odcs_table_name(pq_path.stem, rel=rel)
    return _apply_ddk_layer_override(
        DatasetSpec(
            dataset_id=ds_id,
            table_name=safe_table,
            tier=connector_tier,
            origin=origin,
            entity_grain=grain,
            visibility=visibility,
            physical_name=pq_path.name,
            tags=(),
        ),
        seen_dataset_ids=seen_dataset_ids,
        schema_cols=schema_cols,
    )


def build_external_ddk_links() -> dict[str, Any]:
    """Build deterministic zero-copy cross-catalog federation links (pure stdlib, no ddk import).

    Documents canonical ``ddk.concept`` join keys linking ``eavs_clc`` tables and analytical
    marts to external DDK/civic catalogs without duplicating upstream bulk holdings. Separates
    ``verified_anchor_join_keys`` (materialized on every listed anchor table) from
    ``companion_detail_join_keys`` (materialized on named companion Parquet tables).
    """

    def _anchor_key(
        local_col: str | Sequence[str],
        external_col: str | Sequence[str],
        concept_key: str,
        *,
        anchor_tables: Sequence[str] | None = None,
        when_equals: Mapping[str, str | int | bool] | None = None,
    ) -> dict[str, Any]:
        cdef = _resolve_concept(concept_key)
        entry: dict[str, Any] = {
            "local_column": list(local_col) if not isinstance(local_col, str) else local_col,
            "external_column": (
                list(external_col) if not isinstance(external_col, str) else external_col
            ),
            "concept_key": cdef.key,
            "concept_urn": cdef.urn,
            "concept_kind": cdef.kind,
        }
        if anchor_tables is not None:
            entry["anchor_tables"] = list(anchor_tables)
        if when_equals is not None:
            entry["when_equals"] = dict(when_equals)
        return entry

    def _companion_key(
        companion_table: str,
        local_col: str,
        external_col: str,
        concept_key: str,
    ) -> dict[str, str]:
        cdef = _resolve_concept(concept_key)
        return {
            "companion_table": companion_table,
            "local_column": local_col,
            "external_column": external_col,
            "concept_key": cdef.key,
            "concept_urn": cdef.urn,
            "concept_kind": cdef.kind,
        }

    _federal_court_levels = [
        "federal_district",
        "federal_appellate",
        "federal_special",
        "federal_bankruptcy",
        "scotus",
    ]
    _state_territorial_court_levels = [
        "state_supreme",
        "state_appellate",
        "state_trial",
        "state_special",
        "state_ag",
        "territorial",
        "other",
    ]
    _federal_court_jurisdictions = ["F", "FD", "FB", "FBP", "FS"]
    _state_territorial_court_jurisdictions = [
        "S",
        "SA",
        "ST",
        "SS",
        "SAG",
        "TS",
        "TA",
        "TT",
    ]

    def _entity_key(
        table: str,
        column: str,
        concept: str,
        system: str,
        *,
        when_in: Mapping[str, Sequence[str]] | None = None,
    ) -> dict[str, Any]:
        # A person can have several ICPSR or FEC codes. The identifier index carries them all.
        key: dict[str, Any] = {
            **_companion_key(table, column, "source_identifier", concept),
            "external_table": "entity_identifiers",
            "external_when_equals": {"source_system": system},
            "target_column": "org_id" if system == "courtlistener_court" else "person_id",
        }
        if when_in is not None:
            key["when_in"] = {k: list(v) for k, v in when_in.items()}
        if system == "icpsr":
            key["local_cast"] = "VARCHAR"
        return key

    def _court_gov_unit_key(
        table: str,
        *,
        when_in: Mapping[str, Sequence[str]],
        valid_on_column: str,
        valid_on_cast: str | None = None,
        valid_on_granularity: str | None = None,
    ) -> dict[str, Any]:
        # Isolate state/territorial courts into government_unit_codes with explicit temporal scope.
        key: dict[str, Any] = {
            **_companion_key(table, "court_id", "source_identifier", "courtlistener-court-id"),
            "external_table": "government_unit_codes",
            "external_when_equals": {"source_system": "courtlistener_court"},
            "when_in": {k: list(v) for k, v in when_in.items()},
            "target_column": "gov_unit_id",
            "valid_on_column": valid_on_column,
            "requires_external_table": True,
        }
        if valid_on_cast is not None:
            key["valid_on_cast"] = valid_on_cast
        if valid_on_granularity is not None:
            key["valid_on_granularity"] = valid_on_granularity
        return key

    catalogs: list[dict[str, Any]] = [
        {
            "catalog_id": "spicygov_fec",
            "owner": "SpicyGov (spicy-regs DDK)",
            "catalog_url": "https://data.spicygov.ai/ddk-catalogs/spicy-regs/current.json",
            "publication_url": "https://data.spicygov.ai/publication.v2.json",
            "federation_mode": "zero_copy_external_reference",
            "table_count": 65,
            "families": [
                "fec-candidate-history",
                "fec-committee-history",
                "fec-committees",
                "fec-election-results",
                "fec-financial-profiles",
                "fec-observations",
                "fec-query",
                "fec-research-profiles",
                "fec-source-catalog",
            ],
            "related_families": {
                "irs-527": {"table_count": 8},
            },
            "eavs_anchor_tables": [
                "mart_1_turnout_residual_votes",
                "mart_6_governance_finance_shocks",
            ],
            "verified_anchor_join_keys": [
                _anchor_key("State_Abbr", "state", "state-abbr"),
                _anchor_key("Year", "cycle", "election-year"),
            ],
            "companion_detail_join_keys": [
                _companion_key(
                    "fec_congress_2022_candidates",
                    "fec_id",
                    "candidate_id",
                    "fec-candidate-id",
                ),
            ],
            "notes": (
                "OpenFEC bulk campaign finance tables (9 families, 65 Parquet tables) are owned "
                "and published by SpicyGov via DDK; join externally via State_Abbr/Year on Marts "
                "1 & 6 or fec_id on fec_congress_2022_candidates rather than duplicating bulk FEC "
                "downloads in eavs_clc."
            ),
        },
        {
            "catalog_id": "spicygov_courtlistener",
            "owner": "SpicyGov (spicy-regs DDK)",
            "catalog_url": "https://data.spicygov.ai/ddk-catalogs/spicy-regs/current.json",
            "publication_url": "https://data.spicygov.ai/publication.v2.json",
            "federation_mode": "zero_copy_external_reference",
            "table_count": 28,
            "families": [
                "courtlistener",
                "courtlistener-reference",
                "courtlistener-bankruptcy-dockets",
                "court-opinions",
                "court-opinion-clusters",
                "court-opinion-texts",
                "court-citations",
                "court-docket-groups",
            ],
            "eavs_anchor_tables": [
                "mart_7_equity_disability_tribal_litigation",
            ],
            "verified_anchor_join_keys": [
                _anchor_key("State_Abbr", "state", "state-abbr"),
                _anchor_key("Year", "year", "election-year"),
            ],
            "companion_detail_join_keys": [
                _companion_key(
                    "courtlistener_opinions",
                    "court_id",
                    "court_id",
                    "courtlistener-court-id",
                ),
                _companion_key(
                    "courtlistener_opinions",
                    "cluster_id",
                    "cluster_id",
                    "courtlistener-cluster-id",
                ),
                _companion_key(
                    "courtlistener_court_state_year",
                    "court_id",
                    "court_id",
                    "courtlistener-court-id",
                ),
            ],
            "notes": (
                "Full CourtListener judicial corpus (28 Parquet tables) is owned by SpicyGov DDK; "
                "federate state-year counts on Mart 7 or individual opinions via court_id and "
                "cluster_id on courtlistener_opinions / courtlistener_court_state_year."
            ),
        },
        {
            "catalog_id": "spicygov_govinfo_congressional_tech",
            "owner": "SpicyGov / Congressional-Tech DDK",
            "catalog_url": "https://data.spicygov.ai/ddk-catalogs/spicy-regs/current.json",
            "publication_url": "https://data.spicygov.ai/publication.v2.json",
            "federation_mode": "zero_copy_external_reference",
            "families": [
                "bill-family",
                "bill-subjects",
                "congress-sessions",
                "members",
                "member-vote-terms",
                "roll-call-votes",
                "documents",
                "cfr-sections",
            ],
            "eavs_anchor_tables": [
                "mart_3_list_maintenance_policy",
                "mart_5_tech_audits_certification",
                "mart_6_governance_finance_shocks",
                "mart_8_cd_rollups_cvr_forensics",
            ],
            "verified_anchor_join_keys": [
                _anchor_key("State_Abbr", "state_abbr", "state-abbr"),
                _anchor_key("Year", "election_year", "election-year"),
                *(
                    _anchor_key(
                        ("congress", "cd_geoid"),
                        ("congress", "cd_geoid"),
                        f"cd-{congress}",
                        anchor_tables=("mart_8_cd_rollups_cvr_forensics",),
                        when_equals={"congress": congress},
                    )
                    for congress in (118, 119, 120)
                ),
            ],
            "companion_detail_join_keys": [
                _companion_key(
                    "voteview_members",
                    "bioguide_id",
                    "bioguide_id",
                    "bioguide-id",
                ),
                _companion_key(
                    "voteview_members",
                    "icpsr",
                    "icpsr_id",
                    "icpsr-id",
                ),
                _companion_key(
                    "fedreg_documents",
                    "document_number",
                    "document_number",
                    "federal-register-document-number",
                ),
                _companion_key(
                    "fedreg_documents",
                    "cfr_references",
                    "cfr_ref",
                    "cfr-reference",
                ),
            ],
            "notes": (
                "Federal legislative bills, member biographies, roll calls, Federal Register "
                "notices, and CFR text are served by SpicyGov / GovInfo DDK catalogs. Mart 8 "
                "joins by composite (congress, cd_geoid) across CD118/CD119/CD120; member and "
                "regulatory document identifiers live on voteview_members and fedreg_documents."
            ),
        },
        {
            "catalog_id": "urn:spicyentities:catalog",
            "public_catalog_id": "urn:spicyentities:catalog:public",
            "owner": "SpicyEntities",
            "catalog_url": "https://data.spicygov.ai/ddk-catalogs/spicyentities/current.json",
            "publication_url": "https://data.spicygov.ai/spicyentities/publication.v1.json",
            "federation_mode": "zero_copy_external_reference",
            "public_projection_tables": [
                "eavs_geo_bridge",
                "courtlistener_purcell_citations",
            ],
            "local_only_companion_tables": [
                "voteview_members",
                "fec_congress_2022_candidates",
                "courtlistener_opinions",
                "courtlistener_court_state_year",
            ],
            "eavs_anchor_tables": ["eavs_geo_bridge"],
            "verified_anchor_join_keys": [
                {
                    **_anchor_key("county_fips_2022", "source_identifier", "county-fips-2022"),
                    "external_table": "government_unit_codes",
                    "external_when_equals": {"source_system": "census_county_fips"},
                    "target_column": "gov_unit_id",
                    "valid_on": "2022-12-31",
                    "requires_external_table": True,
                },
            ],
            "companion_detail_join_keys": [
                _entity_key("voteview_members", "bioguide_id", "bioguide-id", "bioguide"),
                _entity_key("voteview_members", "icpsr", "icpsr-id", "icpsr"),
                _entity_key(
                    "fec_congress_2022_candidates",
                    "fec_id",
                    "fec-candidate-id",
                    "fec_candidate",
                ),
                _entity_key(
                    "courtlistener_purcell_citations",
                    "court_id",
                    "courtlistener-court-id",
                    "courtlistener_court",
                    when_in={"court_level": _federal_court_levels},
                ),
                _court_gov_unit_key(
                    "courtlistener_purcell_citations",
                    when_in={"court_level": _state_territorial_court_levels},
                    valid_on_column="date_filed",
                    valid_on_cast="DATE",
                ),
                _entity_key(
                    "courtlistener_opinions",
                    "court_id",
                    "courtlistener-court-id",
                    "courtlistener_court",
                    when_in={"court_jurisdiction": _federal_court_jurisdictions},
                ),
                _court_gov_unit_key(
                    "courtlistener_opinions",
                    when_in={"court_jurisdiction": _state_territorial_court_jurisdictions},
                    valid_on_column="date_filed",
                    valid_on_cast="DATE",
                ),
                _entity_key(
                    "courtlistener_court_state_year",
                    "court_id",
                    "courtlistener-court-id",
                    "courtlistener_court",
                    when_in={"court_level": _federal_court_levels},
                ),
                _court_gov_unit_key(
                    "courtlistener_court_state_year",
                    when_in={"court_level": _state_territorial_court_levels},
                    valid_on_column="Year",
                    valid_on_granularity="calendar_year",
                ),
            ],
            "notes": (
                "Public dad.spicygov.ai 88-table projection includes eavs_geo_bridge and "
                "courtlistener_purcell_citations; voteview_members, fec_congress_2022_candidates, "
                "courtlistener_opinions, and courtlistener_court_state_year are Tier A/B "
                "local-only companion specs omitted from the 88-table public projection. Read "
                "entity_identifiers, entity_resolution and projected_relationships from one "
                "release. Match both source_system and source_identifier. Keep unmatched rows "
                "and follow redirects through current_entity_id. Exclude Voteview placeholder "
                "99999. A member can have multiple codes. No local FEC committee or recipient "
                "UEI field is verified for these tables. Isolate federal court rings "
                "(entity_identifiers.org_id under explicit federal court_level or "
                "court_jurisdiction filters) from state/territorial court rings "
                "(government_unit_codes.gov_unit_id; requires_external_table=True). In "
                "courtlistener_purcell_citations, court_level='other' routes unmapped "
                "territorial courts (such as virginislands and nmariana) to "
                "government_unit_codes while unmatched null/non-government rows remain unmatched. "
                "Cast ISO YYYY-MM-DD Utf8 date_filed to DATE (valid_on_cast='DATE') and check "
                "both inclusive validity bounds (missing date_filed is unknown); for annual "
                "courtlistener_court_state_year rows carrying integer Year "
                "(valid_on_granularity='calendar_year'), require [YYYY-01-01, YYYY-12-31] overlap "
                "to prevent cross-decade matches. Never assign a county or court-year total to "
                "multiple successors or treat a state court as a federal organization."
            ),
        },
        {
            "catalog_id": "civictechdc_voter_snapshots",
            "owner": "Civic Tech DC",
            "catalog_url": "https://github.com/civictechdc/voter-snapshots",
            "federation_mode": "zero_copy_aggregate_reference",
            "pii_boundary": "aggregate_only_no_individual_voter_pii",
            "eavs_anchor_tables": [
                "eavs_geo_bridge",
                "mart_2_mail_rejection_lost_votes",
                "mart_3_list_maintenance_policy",
                "mart_7_equity_disability_tribal_litigation",
            ],
            "verified_anchor_join_keys": [
                _anchor_key("State_Abbr", "state_abbr", "state-abbr"),
                _anchor_key("county_fips_2022", "county_fips_2022", "county-fips-2022"),
                _anchor_key("county_fips_2020", "county_fips_2020", "county-fips-2020"),
                _anchor_key("Year", "election_year", "election-year"),
            ],
            "companion_detail_join_keys": [
                _companion_key(
                    "rel2020_cd119_ct_town_bridge",
                    "ct_town_fips",
                    "ct_town_fips",
                    "ct-town-fips",
                ),
                _companion_key(
                    "county_status_transitions",
                    "county_fips_2022",
                    "county_fips_2022",
                    "county-fips-2022",
                ),
                _companion_key(
                    "county_status_transitions",
                    "voter_churn_rate",
                    "voter_churn_rate",
                    "voter-churn-rate",
                ),
                _companion_key(
                    "sentinel_voter_churn_k11",
                    "county_fips_2022",
                    "county_fips_2022",
                    "county-fips-2022",
                ),
                _companion_key(
                    "sentinel_voter_churn_k11",
                    "voter_churn_rate",
                    "voter_churn_rate",
                    "voter-churn-rate",
                ),
                _companion_key(
                    "sentinel_churn_anomaly_scores",
                    "county_fips_2022",
                    "county_fips_2022",
                    "county-fips-2022",
                ),
                _companion_key(
                    "sentinel_churn_anomaly_scores",
                    "State_Abbr",
                    "state_abbr",
                    "state-abbr",
                ),
            ],
            "notes": (
                "Joins aggregate registration and history rollups from Civic Tech DC "
                "voter-snapshots on bitemporal county FIPS (plus ct_town_fips via "
                "rel2020_cd119_ct_town_bridge and k >= 11 sentinel churn aggregates in "
                "county_status_transitions, sentinel_voter_churn_k11, and "
                "sentinel_churn_anomaly_scores); individual voter-file PII never enters eavs_clc."
            ),
        },
    ]

    shared_concepts = {
        key: {
            "urn": CONCEPT_REGISTRY[key].urn,
            "kind": CONCEPT_REGISTRY[key].kind,
            "logical_type": CONCEPT_REGISTRY[key].logical_type,
            "physical_type": CONCEPT_REGISTRY[key].physical_type,
            "description": CONCEPT_REGISTRY[key].description,
        }
        for key in (
            "bill-id",
            "bioguide-id",
            "icpsr-id",
            "fec-candidate-id",
            "fec-committee-id",
            "federal-register-document-number",
            "cfr-reference",
            "courtlistener-court-id",
            "courtlistener-cluster-id",
            "ocd-division-id",
            "cd-118",
            "cd-119",
            "cd-120",
            "county-fips-2020",
            "county-fips-2022",
            "ct-town-fips",
            "weight-basis",
            "election-spend-operating-usd",
            "election-spend-capital-usd",
            "vendor-contract-usd",
            "precinct-id-canonical",
            "polling-wait-minutes",
            "voter-churn-rate",
            "race-taxonomy-vintage",
        )
    }

    return {
        "schema_version": "1.0.0",
        "apiVersion": ODCS_API_VERSION,
        "mappingProfile": DDK_ARROW_EXACT_PROFILE,
        "source_domain": "eavs_clc",
        "bitemporal_guardrail": (
            "Never assert owl:sameAs across CT legacy counties (09001-09015) and 2022+ Planning "
            "Regions (09110-09190) or VA Bedford City (51515 vs 51019); join via "
            "eavs_geo_bridge.parquet."
        ),
        "shared_concepts": shared_concepts,
        "external_catalogs": catalogs,
    }


def emit_external_ddk_links(out_path: Path) -> Path:
    """Atomically write ``external_ddk_links.json`` documenting cross-catalog DDK join keys."""
    payload = build_external_ddk_links()
    target = Path(out_path)
    return write_text_atomic(
        json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        target,
        encoding="utf-8",
    )


def _is_input_port_spec(spec: DatasetSpec) -> bool:
    """Return True when a dataset is an external input port for ``product.odps.json``."""
    return spec.origin in {"publisher", "third_party"} or (
        spec.origin == "model" and _is_external_model_dataset(spec)
    )


def build_odps_products(
    staged: Sequence[tuple[Path, Path, str, DatasetSpec, Any, dict[str, Any]]],
    alias_by_rel: Mapping[str, str],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Build deterministic ODPS v1.1.0 domain products (``products/<alias>.odps.json``) & ports."""
    ports_by_product: dict[str, dict[str, list[dict[str, Any]]]] = {}
    ddk_ports: list[dict[str, Any]] = []

    for _pq_path, rel, _rel_tier, spec, _meta, contract in staged:
        alias = alias_by_rel[rel.as_posix()]
        p_alias = _effective_product_alias(spec)
        contract_id = str(contract["id"])
        port_obj = {
            "name": alias,
            "contractId": contract_id,
            "version": ODCS_CONTRACT_VERSION,
        }
        bucket = ports_by_product.setdefault(p_alias, {"input": [], "output": []})
        if _is_input_port_spec(spec):
            bucket["input"].append(port_obj)
            direction = "input"
        else:
            bucket["output"].append(port_obj)
            direction = "output"
        ddk_ports.append(
            {
                "product": p_alias,
                "direction": direction,
                "port": alias,
                "version": ODCS_CONTRACT_VERSION,
                "dataset": alias,
            }
        )

    ddk_ports.sort(key=lambda p: (str(p["product"]), str(p["direction"]), str(p["port"])))
    products_out: dict[str, dict[str, Any]] = {}
    for p_alias in sorted(ports_by_product):
        pspec = ODPS_DOMAIN_PRODUCTS[p_alias]
        in_ports = sorted(ports_by_product[p_alias]["input"], key=lambda p: str(p["name"]))
        out_ports = sorted(ports_by_product[p_alias]["output"], key=lambda p: str(p["name"]))
        doc: dict[str, Any] = {
            "apiVersion": "v1.1.0",
            "kind": "DataProduct",
            "id": pspec.product_id,
            "version": ODCS_CONTRACT_VERSION,
            "name": pspec.name,
            "domain": pspec.domain,
            "status": "active",
            "description": {
                "purpose": pspec.purpose,
                "limitations": pspec.limitations,
            },
            "team": {
                "name": "eavs_clc maintainers",
                "members": [{"username": "eavs-clc-maintainers", "role": "owner"}],
            },
        }
        if in_ports:
            doc["inputPorts"] = in_ports
        if out_ports:
            doc["outputPorts"] = out_ports
        products_out[p_alias] = doc
    return products_out, ddk_ports


def build_odps_product(
    staged: Sequence[tuple[Path, Path, str, DatasetSpec, Any, dict[str, Any]]],
    alias_by_rel: Mapping[str, str],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Legacy single-product ODPS v1.1.0 builder retained for unit-test compatibility."""
    input_ports: list[dict[str, Any]] = []
    output_ports: list[dict[str, Any]] = []
    ddk_ports: list[dict[str, Any]] = []

    for _pq_path, rel, _rel_tier, spec, _meta, contract in staged:
        alias = alias_by_rel[rel.as_posix()]
        contract_id = str(contract["id"])
        port_obj = {
            "name": alias,
            "contractId": contract_id,
            "version": ODCS_CONTRACT_VERSION,
        }
        if _is_input_port_spec(spec):
            input_ports.append(port_obj)
            direction = "input"
        else:
            output_ports.append(port_obj)
            direction = "output"
        ddk_ports.append(
            {
                "product": "eavs-clc-product",
                "direction": direction,
                "port": alias,
                "version": ODCS_CONTRACT_VERSION,
                "dataset": alias,
            }
        )

    input_ports.sort(key=lambda p: str(p["name"]))
    output_ports.sort(key=lambda p: str(p["name"]))
    ddk_ports.sort(key=lambda p: (str(p["direction"]), str(p["port"])))

    product_doc: dict[str, Any] = {
        "apiVersion": "v1.1.0",
        "kind": "DataProduct",
        "id": "urn:eavs-clc:product",
        "version": ODCS_CONTRACT_VERSION,
        "name": "EAVS Civic Election Data & Analytical Marts",
        "status": "active",
        "description": {
            "purpose": (
                "Harmonized EAC Election Administration and Voting Survey (2004-2024), "
                "dimension/bitemporal bridge anchors, companion datasets, and Analytical Marts."
            ),
            "limitations": (
                "Excludes Bucket 1 raw upstream files (pinned via SHA-256 receipts) and "
                "restricted voter-level PII panels."
            ),
        },
        "team": {
            "name": "eavs_clc maintainers",
            "members": [{"username": "eavs-clc-maintainers", "role": "owner"}],
        },
    }
    if input_ports:
        product_doc["inputPorts"] = input_ports
    if output_ports:
        product_doc["outputPorts"] = output_ports
    return product_doc, ddk_ports


def build_ddk_project(
    staged: Sequence[tuple[Path, Path, str, DatasetSpec, Any, dict[str, Any]]],
    used_concept_keys: Collection[str],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Build standalone DDK ``project.ddk.json`` and ODPS ``products/*.odps.json`` artifacts.

    Links whose target table is absent from this catalog are left out with a warning, because a
    catalog may cover only some tiers. Any other link that cannot be published is an error: its
    columns and ``when_equals`` predicate must exist with matching logical types, and a
    ``many_to_one``/``one_to_one`` target must match either the target's ``primaryKey`` or a
    declared alternate ``unique_keys`` identity (matching DDK ``CATALOG-KEY-INCOMPLETE``).
    """
    artifacts: dict[str, dict[str, Any]] = {}
    alias_by_table: dict[str, str] = {}
    alias_by_rel: dict[str, str] = {}
    pk_by_alias: dict[str, tuple[str, ...]] = {}
    unique_keys_by_alias: dict[str, tuple[tuple[str, ...], ...]] = {}
    cols_by_alias: dict[str, set[str]] = {}
    col_types_by_alias: dict[str, dict[str, str]] = {}
    identities: list[dict[str, Any]] = []
    used_aliases: set[str] = set()

    for _pq_path, rel, _rel_tier, spec, _meta, contract in staged:
        tbl_obj = contract["schema"][0]
        table_name = str(tbl_obj["name"])
        base_alias = _ddk_alias(table_name)
        alias = base_alias
        if alias in used_aliases:
            alias = _ddk_alias(spec.dataset_id)
        suffix = 2
        while alias in used_aliases:
            alias = f"{base_alias}-{suffix}"
            suffix += 1
        used_aliases.add(alias)
        alias_by_table.setdefault(table_name, alias)
        alias_by_rel[rel.as_posix()] = alias
        pk_by_alias[alias] = tuple(spec.primary_key)
        unique_keys_by_alias[alias] = tuple(spec.unique_keys)
        props = [p for p in (tbl_obj.get("properties") or ()) if isinstance(p, Mapping)]
        cols_by_alias[alias] = {str(p["name"]) for p in props}
        col_types_by_alias[alias] = {str(p["name"]): str(p.get("logicalType") or "") for p in props}
        phys_by_col = {
            str(p["name"]): str(p.get("physicalType") or p.get("logicalType") or "unknown")
            for p in props
        }

        if spec.unique_keys:
            # DDK skips deriving the ODCS primary key whenever catalog.identities lists any
            # kind=="key" identity for a dataset, so emit both the primary key and alternate keys.
            declared_keys: list[tuple[tuple[str, ...], str]] = []
            if spec.primary_key:
                declared_keys.append(
                    (tuple(spec.primary_key), "Declared primary key from the ODCS object.")
                )
            seen_keys = {k for k, _ in declared_keys}
            for uk in spec.unique_keys:
                uk_t = tuple(uk)
                if uk_t and uk_t not in seen_keys:
                    seen_keys.add(uk_t)
                    declared_keys.append(
                        (uk_t, f"Declared alternate unique key ({', '.join(uk_t)}).")
                    )
            for key_cols, meaning in declared_keys:
                missing_id_cols = [col for col in key_cols if col not in phys_by_col]
                if missing_id_cols:
                    raise ValueError(
                        f"DDK identity for {alias!r} references missing column(s): "
                        f"{missing_id_cols}."
                    )
                identities.append(
                    {
                        "dataset": alias,
                        "kind": "key",
                        "scope": "dataset_version",
                        "fields": [
                            {
                                "path": [{"field": col}],
                                "virtual": False,
                                "physicalType": phys_by_col[col],
                            }
                            for col in key_cols
                        ],
                        "meaning": meaning,
                    }
                )

        role = _validate_ddk_layer_contract(spec, context=f"DDK artifact {alias}")
        _effective_ddk_layer(spec)
        # Note: project.schema.json dataset artifacts have additionalProperties: false,
        # allowing strictly {kind, path, object, catalogId, role, origin, model, series}.
        # DDK layer lives in manifest.json and ODCS customProperties, never project.ddk.json.
        art_entry: dict[str, Any] = {
            "kind": "dataset",
            "path": rel.with_suffix(".odcs.json").as_posix(),
            "object": table_name,
            "catalogId": f"urn:eavs-clc:dataset:{alias}",
            "role": role,
            "origin": spec.origin,
        }
        if spec.origin == "model" and spec.model_method is not None:
            art_entry["model"] = spec.model_method.to_ddk_dict()
        if spec.series is not None:
            art_entry["series"] = spec.series.to_ddk_dict()
        artifacts[alias] = art_entry

    for ckey in sorted(used_concept_keys):
        def_alias = _ddk_alias(f"def-{ckey}")
        artifacts[def_alias] = {
            "kind": "definition",
            "path": f"definitions/{ckey}.json",
        }

    odps_products, ddk_ports = build_odps_products(staged, alias_by_rel)
    for p_alias in sorted(odps_products):
        artifacts[p_alias] = {
            "kind": "product",
            "path": f"products/{p_alias}.odps.json",
        }

    relationships: list[dict[str, Any]] = []
    absent_targets: Counter[str] = Counter()
    seen_rel_ids: set[str] = set()
    for _pq_path, _rel, _rel_tier, spec, _meta, _contract in staged:
        src_alias = alias_by_rel.get(_rel.as_posix())
        if not src_alias:
            continue
        for rel_spec in spec.relationships:
            tgt_alias = alias_by_table.get(rel_spec.to_dataset)
            if not tgt_alias:
                absent_targets[rel_spec.to_dataset] += 1
                continue
            when = rel_spec.when_equals[:1] if rel_spec.when_equals else ()
            needed = (*rel_spec.from_columns, *when)
            missing = [c for c in needed if c not in cols_by_alias[src_alias]]
            missing += [c for c in rel_spec.to_columns if c not in cols_by_alias[tgt_alias]]
            tgt_valid_keys: set[tuple[str, ...]] = set()
            if pk_by_alias.get(tgt_alias):
                tgt_valid_keys.add(pk_by_alias[tgt_alias])
            tgt_valid_keys.update(unique_keys_by_alias.get(tgt_alias, ()))
            needs_key = rel_spec.cardinality in {"many_to_one", "one_to_one"}
            if missing or (needs_key and rel_spec.to_columns not in tgt_valid_keys):
                raise ValueError(
                    f"Link {src_alias}{rel_spec.from_columns} -> {tgt_alias}{rel_spec.to_columns} "
                    f"cannot be published: missing columns {missing}, "
                    f"target keys {sorted(tgt_valid_keys)}."
                )
            if rel_spec.when_equals is not None:
                w_col, w_val = rel_spec.when_equals
                if (
                    rel_spec.cardinality in {"one_to_one", "one_to_many"}
                    and w_col in rel_spec.from_columns
                ):
                    raise ValueError(
                        f"Link {src_alias}{rel_spec.from_columns} -> {tgt_alias}: "
                        f"when_equals field {w_col!r} overlaps unique source key columns."
                    )
                wanted_type = _when_value_logical_type(w_val)
                actual_type = col_types_by_alias[src_alias].get(w_col)
                if wanted_type is None or actual_type != wanted_type:
                    raise ValueError(
                        f"Link {src_alias}{rel_spec.from_columns} -> {tgt_alias}: "
                        f"when_equals field {w_col!r} has logicalType {actual_type!r}, "
                        f"expected {wanted_type!r} for value {w_val!r}."
                    )
            base_id = (
                f"urn:eavs-clc:relationship:{src_alias}-to-{tgt_alias}-"
                f"{_ddk_alias('-'.join(rel_spec.from_columns))}"
            )
            rel_id = base_id
            idx = 2
            while rel_id in seen_rel_ids:
                rel_id = f"{base_id}-{idx}"
                idx += 1
            seen_rel_ids.add(rel_id)
            relationships.append(
                rel_spec.to_ddk_catalog_dict(
                    rel_id=rel_id,
                    source_alias=src_alias,
                    target_alias=tgt_alias,
                )
            )

    if absent_targets:
        logger.warning(f"Links left out because their target is absent: {dict(absent_targets)}")
    relationships.sort(key=lambda r: str(r["id"]))
    identities.sort(
        key=lambda item: (
            str(item["dataset"]),
            tuple(str(f["path"][0]["field"]) for f in item["fields"]),
        )
    )
    catalog_cfg: dict[str, Any] = {
        "id": "urn:eavs-clc:catalog",
        "ports": ddk_ports,
        "relationships": relationships,
    }
    if identities:
        catalog_cfg["identities"] = identities
    project_doc: dict[str, Any] = {
        "specVersion": "0.1",
        "kind": "project",
        "id": "urn:eavs-clc:project",
        "version": ODCS_CONTRACT_VERSION,
        "artifacts": dict(sorted(artifacts.items())),
        "imports": {},
        "requiredChecks": [
            "core.documents",
            "core.references",
            "core.datasets",
            "core.policies",
        ],
        "catalog": catalog_cfg,
    }
    return project_doc, odps_products


def _validate_ddk_artifact_metadata(
    entry: Mapping[str, Any],
    *,
    context: str,
    check_project_keys: bool = False,
) -> list[str]:
    """Validate DDK ``role``, ``origin``, optional ``model``, and optional ``series`` invariants."""
    errors: list[str] = []
    if check_project_keys:
        allowed_art_keys = {
            "kind",
            "path",
            "object",
            "catalogId",
            "role",
            "origin",
            "model",
            "series",
        }
        extra_art_keys = sorted(set(entry.keys()) - allowed_art_keys)
        if extra_art_keys:
            errors.append(
                f"{context}: unexpected dataset artifact key(s) forbidden by "
                f"project.schema.json additionalProperties=false: {extra_art_keys!r}."
            )
    role = entry.get("role")
    origin = entry.get("origin")
    if role not in _VALID_CONTRACT_ROLES:
        errors.append(f"{context}: invalid or missing role {role!r}.")
    if origin not in _VALID_CONTRACT_ORIGINS:
        errors.append(f"{context}: invalid or missing origin {origin!r}.")
    if role == "original" and origin not in {"publisher", "third_party"}:
        errors.append(
            f"{context}: role='original' requires origin in ('publisher', 'third_party'), "
            f"got {origin!r}."
        )
    has_model = "model" in entry
    if origin == "model":
        if not has_model:
            errors.append(f"{context}: origin='model' missing required 'model' record.")
        else:
            model = entry.get("model")
            if not isinstance(model, Mapping):
                errors.append(f"{context}: 'model' must be an object.")
            else:
                allowed_keys = {"id", "version", "configurationSha256", "review", "reviewer"}
                extra_keys = sorted(set(model.keys()) - allowed_keys)
                if extra_keys:
                    errors.append(f"{context}: unexpected model key(s) {extra_keys!r}.")
                for req_key in ("id", "version"):
                    val = model.get(req_key)
                    if not isinstance(val, str) or not val.strip():
                        errors.append(f"{context}: model.{req_key} must be a non-empty string.")
                sha = model.get("configurationSha256")
                if not isinstance(sha, str) or not _DIGEST_SHA256_RE.fullmatch(sha):
                    errors.append(
                        f"{context}: model.configurationSha256 must be 64 lowercase hex chars."
                    )
                review = model.get("review")
                if review not in _VALID_MODEL_REVIEW_STATES:
                    errors.append(f"{context}: invalid model.review {review!r}.")
                reviewer = model.get("reviewer")
                if reviewer is not None and (not isinstance(reviewer, str) or not reviewer.strip()):
                    errors.append(f"{context}: model.reviewer must be a non-empty string.")
    elif has_model:
        errors.append(f"{context}: non-model origin {origin!r} must omit 'model'.")
    if "series" in entry and entry["series"] is not None:
        series = entry["series"]
        if not isinstance(series, Mapping):
            errors.append(f"{context}: 'series' must be an object.")
        else:
            allowed_series_keys = {"id", "edition", "title"}
            extra_s_keys = sorted(set(series.keys()) - allowed_series_keys)
            if extra_s_keys:
                errors.append(f"{context}: unexpected series key(s) {extra_s_keys!r}.")
            s_id = series.get("id")
            if not isinstance(s_id, str) or not s_id.strip():
                errors.append(f"{context}: series.id must be a non-empty string.")
            if "edition" in series and not isinstance(series["edition"], (str, int, float)):
                errors.append(f"{context}: series.edition must be string/int/number.")
            if "title" in series and (
                not isinstance(series["title"], str) or not series["title"].strip()
            ):
                errors.append(f"{context}: series.title must be a non-empty string.")
    return errors


def _detect_directed_cycles(
    adj: Mapping[str, Sequence[str]],
    *,
    label: str,
) -> list[str]:
    """Deterministic DFS cycle detector across directed edges (including self-loops)."""
    errors: list[str] = []
    color: dict[str, int] = {}

    def _dfs(node: str, stack: list[str]) -> None:
        color[node] = 1
        stack.append(node)
        for nxt in adj.get(node, ()):
            st = color.get(nxt, 0)
            if st == 1:
                cycle = " -> ".join([*stack[stack.index(nxt) :], nxt])
                errors.append(f"{label}: {cycle}")
            elif st == 0:
                _dfs(nxt, stack)
        stack.pop()
        color[node] = 2

    for node in sorted(adj):
        if color.get(node, 0) == 0:
            _dfs(node, [])
    return errors


def _registered_dataset_ids(
    registered: Mapping[str, DatasetSpec] | None = None,
) -> frozenset[str]:
    """Return every registered ``dataset_id`` across specs and DDK layer registry overrides."""
    reg = registered if registered is not None else discover_registered_dataset_specs()
    ids = {spec.dataset_id for spec in reg.values()}
    ids.update(
        entry.dataset_id_override
        for entry in DDK_LAYER_REGISTRY.values()
        if entry.dataset_id_override
    )
    return frozenset(ids)


def _registered_optional_local_pairs(
    registered: Mapping[str, DatasetSpec] | None = None,
) -> frozenset[tuple[str, str]]:
    """Return authoritative ``(dataset_id, upstream_dataset_id)`` pairs marked optional."""
    reg = registered if registered is not None else discover_registered_dataset_specs()
    pairs: set[tuple[str, str]] = set()
    for key, entry in DDK_LAYER_REGISTRY.items():
        spec = reg.get(key)
        effective_df = (
            spec.derived_from if (spec is not None and spec.derived_from) else entry.derived_from
        )
        ds_ids: set[str] = {key}
        if entry.dataset_id_override:
            ds_ids.add(entry.dataset_id_override)
        if spec is not None:
            ds_ids.add(spec.dataset_id)
        for ref in effective_df:
            if (
                isinstance(ref, Mapping)
                and ref.get("kind") == "local_dataset"
                and ref.get("optional") is True
            ):
                up_id = ref.get("dataset_id")
                if isinstance(up_id, str) and up_id.strip():
                    for ds_id in ds_ids:
                        pairs.add((ds_id, up_id))
    for spec in reg.values():
        for ref in spec.derived_from:
            if (
                isinstance(ref, Mapping)
                and ref.get("kind") == "local_dataset"
                and ref.get("optional") is True
            ):
                up_id = ref.get("dataset_id")
                if isinstance(up_id, str) and up_id.strip():
                    pairs.add((spec.dataset_id, up_id))
    return frozenset(pairs)


def verify_lineage_sidecar(
    lineage_doc: Mapping[str, Any],
    *,
    ddk_project: Mapping[str, Any] | None = None,
    odps_product: Mapping[str, Any] | None = None,
    odps_products: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]] | None = None,
    require_complete_lineage: bool = True,
    registered_dataset_ids: Collection[str] | None = None,
    allowed_optional_pairs: Collection[tuple[str, str]] | None = None,
) -> list[str]:
    """Verify ``lineage.json`` DAG, layer/port direction, metadata parity, and coverage.

    Recomputes ``dangling_local_refs``, ``edges``, and coverage counts directly from
    ``datasets[*].derived_from`` so tampered summary fields cannot bypass validation even
    when ``lineage_sha256`` in ``manifest.json`` is recomputed.
    """
    if not isinstance(lineage_doc, Mapping):
        return ["lineage.json must be a JSON object."]

    datasets = lineage_doc.get("datasets")
    if not isinstance(datasets, list):
        return ["lineage.json missing 'datasets' list."]

    errors: list[str] = []
    if lineage_doc.get("dataset_count") != len(datasets):
        errors.append(
            f"lineage.json dataset_count={lineage_doc.get('dataset_count')!r} "
            f"does not match len(datasets)={len(datasets)}."
        )

    ds_by_id: dict[str, Mapping[str, Any]] = {}
    ds_by_alias: dict[str, Mapping[str, Any]] = {}
    recomputed_requiring = 0
    recomputed_with_lineage = 0
    recomputed_models = 0

    for idx, entry in enumerate(datasets):
        if not isinstance(entry, Mapping):
            errors.append(f"lineage.json datasets[{idx}] must be an object.")
            continue
        ds_id = entry.get("dataset_id")
        alias = entry.get("alias")
        if not isinstance(ds_id, str) or not ds_id.strip():
            errors.append(f"lineage.json datasets[{idx}] missing non-empty dataset_id.")
            continue
        if not isinstance(alias, str) or not alias.strip():
            errors.append(f"lineage.json {ds_id!r} missing non-empty alias.")
            continue
        if ds_id in ds_by_id:
            errors.append(f"lineage.json duplicate dataset_id {ds_id!r}.")
            continue
        if alias in ds_by_alias:
            errors.append(f"lineage.json duplicate alias {alias!r}.")
            continue
        ds_by_id[ds_id] = entry
        ds_by_alias[alias] = entry

        errors.extend(_validate_ddk_artifact_metadata(entry, context=f"lineage {ds_id}"))
        if not isinstance(entry.get("is_external_source"), bool):
            errors.append(f"lineage {ds_id}: is_external_source must be a boolean.")
        elif entry.get("role") == "source_record" and entry.get("is_external_source") is not True:
            errors.append(
                f"lineage {ds_id}: role='source_record' requires is_external_source=True."
            )
        if entry.get("origin") == "model":
            recomputed_models += 1

        df = entry.get("derived_from")
        if not isinstance(df, list):
            errors.append(f"lineage {ds_id}: derived_from must be a list.")
            df = []
        if entry.get("role") in _ROLES_REQUIRING_LINEAGE:
            recomputed_requiring += 1
            if df:
                recomputed_with_lineage += 1
            elif require_complete_lineage:
                errors.append(
                    f"lineage {ds_id}: role={entry.get('role')!r} requires non-empty derived_from."
                )

    if lineage_doc.get("model_dataset_count") != recomputed_models:
        errors.append(
            f"lineage.json model_dataset_count={lineage_doc.get('model_dataset_count')!r} "
            f"does not match recomputed {recomputed_models}."
        )
    if lineage_doc.get("datasets_requiring_lineage_count") != recomputed_requiring:
        errors.append(
            "lineage.json datasets_requiring_lineage_count="
            f"{lineage_doc.get('datasets_requiring_lineage_count')!r} "
            f"does not match recomputed {recomputed_requiring}."
        )
    if lineage_doc.get("datasets_with_lineage_count") != recomputed_with_lineage:
        errors.append(
            "lineage.json datasets_with_lineage_count="
            f"{lineage_doc.get('datasets_with_lineage_count')!r} "
            f"does not match recomputed {recomputed_with_lineage}."
        )
    if require_complete_lineage and recomputed_with_lineage < recomputed_requiring:
        errors.append(
            f"lineage.json incomplete coverage: {recomputed_with_lineage}/"
            f"{recomputed_requiring} datasets requiring lineage have derived_from."
        )

    odps_in_ports: set[str] = set()
    odps_out_ports: set[str] = set()
    product_docs_to_check: list[tuple[str, Any]] = []
    if odps_products is not None:
        if isinstance(odps_products, Mapping):
            product_docs_to_check.extend((str(k), v) for k, v in sorted(odps_products.items()))
        elif isinstance(odps_products, Sequence) and not isinstance(odps_products, (str, bytes)):
            product_docs_to_check.extend((f"product[{i}]", v) for i, v in enumerate(odps_products))
        else:
            errors.append("odps_products must be a mapping or sequence of ODPS product objects.")
    elif odps_product is not None:
        product_docs_to_check.append(("product.odps.json", odps_product))

    if product_docs_to_check:
        seen_ports: dict[str, str] = {}
        for p_label, p_doc in product_docs_to_check:
            if not isinstance(p_doc, Mapping):
                errors.append(f"{p_label} must be an object.")
                continue
            for p in p_doc.get("inputPorts") or ():
                if isinstance(p, Mapping) and isinstance(p.get("name"), str):
                    pname = p["name"]
                    if pname in seen_ports:
                        errors.append(
                            f"Duplicate ODPS port {pname!r} across {seen_ports[pname]!r} and "
                            f"{p_label!r}."
                        )
                    seen_ports[pname] = p_label
                    odps_in_ports.add(pname)
            for p in p_doc.get("outputPorts") or ():
                if isinstance(p, Mapping) and isinstance(p.get("name"), str):
                    pname = p["name"]
                    if pname in seen_ports:
                        errors.append(
                            f"Duplicate ODPS port {pname!r} across {seen_ports[pname]!r} and "
                            f"{p_label!r}."
                        )
                    seen_ports[pname] = p_label
                    odps_out_ports.add(pname)
        expected_in = {a for a, d in ds_by_alias.items() if d.get("is_external_source") is True}
        expected_out = {a for a, d in ds_by_alias.items() if d.get("is_external_source") is False}
        if odps_in_ports != expected_in:
            errors.append(
                "ODPS products inputPorts union mismatches lineage is_external_source=True set "
                f"(missing={sorted(expected_in - odps_in_ports)[:5]}, "
                f"extra={sorted(odps_in_ports - expected_in)[:5]})."
            )
        if odps_out_ports != expected_out:
            errors.append(
                "ODPS products outputPorts union mismatches lineage is_external_source=False set "
                f"(missing={sorted(expected_out - odps_out_ports)[:5]}, "
                f"extra={sorted(odps_out_ports - expected_out)[:5]})."
            )

    if ddk_project is not None:
        artifacts = ddk_project.get("artifacts")
        if isinstance(artifacts, Mapping):
            ddk_ds: dict[str, Mapping[str, Any]] = {
                str(a): v
                for a, v in artifacts.items()
                if isinstance(v, Mapping) and v.get("kind") == "dataset"
            }
            if set(ddk_ds.keys()) != set(ds_by_alias.keys()):
                missing = sorted(set(ddk_ds.keys()) - set(ds_by_alias.keys()))[:5]
                extra = sorted(set(ds_by_alias.keys()) - set(ddk_ds.keys()))[:5]
                errors.append(
                    f"lineage.json dataset aliases diverge from project.ddk.json "
                    f"(missing={missing}, extra={extra})."
                )
            for alias in sorted(set(ddk_ds.keys()) & set(ds_by_alias.keys())):
                p_ent = ddk_ds[alias]
                l_ent = ds_by_alias[alias]
                if p_ent.get("role") != l_ent.get("role"):
                    errors.append(
                        f"lineage {alias}: role {l_ent.get('role')!r} != "
                        f"project.ddk.json role {p_ent.get('role')!r}."
                    )
                if p_ent.get("origin") != l_ent.get("origin"):
                    errors.append(
                        f"lineage {alias}: origin {l_ent.get('origin')!r} != "
                        f"project.ddk.json origin {p_ent.get('origin')!r}."
                    )
                if p_ent.get("model") != l_ent.get("model"):
                    errors.append(
                        f"lineage {alias}: model metadata != project.ddk.json model metadata."
                    )

    # Recompute edges, dangling refs, optional omissions, layer/port invariants, and cycles.
    known_registered_ids = (
        frozenset(registered_dataset_ids)
        if registered_dataset_ids is not None
        else _registered_dataset_ids()
    )
    known_optional_pairs: frozenset[tuple[str, str]] = (
        frozenset(allowed_optional_pairs)
        if allowed_optional_pairs is not None
        else _registered_optional_local_pairs()
    )
    recomputed_dangling: list[dict[str, str]] = []
    recomputed_omitted_optional: list[dict[str, str]] = []
    recomputed_edges: list[dict[str, Any]] = []
    dep_adj: dict[str, list[str]] = {}
    for ds_id, entry in sorted(ds_by_id.items()):
        role = str(entry.get("role") or "")
        origin = str(entry.get("origin") or "")
        alias = str(entry.get("alias") or "")
        is_ext = entry.get("is_external_source") is True
        df = entry.get("derived_from")
        if not isinstance(df, list):
            continue
        seen_refs: set[tuple[str, str]] = set()
        for ref in df:
            if not isinstance(ref, Mapping):
                errors.append(f"lineage {ds_id}: derived_from entry must be an object.")
                continue
            kind = str(ref.get("kind") or "")
            if kind == "local_dataset":
                up_id = ref.get("dataset_id")
                if not isinstance(up_id, str) or not up_id.strip():
                    errors.append(f"lineage {ds_id}: local_dataset entry missing dataset_id.")
                    continue
                if "optional" in ref and not isinstance(ref.get("optional"), bool):
                    errors.append(
                        f"lineage {ds_id}: local_dataset optional flag for {up_id!r} must be bool."
                    )
                    continue
                ref_key = (kind, up_id)
                if ref_key in seen_refs:
                    errors.append(
                        f"lineage {ds_id}: duplicate derived_from entry ({kind!r}, {up_id!r})."
                    )
                    continue
                seen_refs.add(ref_key)
                is_optional = ref.get("optional") is True
                if is_optional and (ds_id, up_id) not in known_optional_pairs:
                    errors.append(
                        f"lineage {ds_id}: optional=True for {up_id!r} is not registered as "
                        "optional in the authoritative registry."
                    )
                    continue
                if up_id not in ds_by_id:
                    if is_optional and up_id in known_registered_ids:
                        recomputed_omitted_optional.append(
                            {"dataset_id": ds_id, "missing_upstream_dataset_id": up_id}
                        )
                        continue
                    recomputed_dangling.append(
                        {"dataset_id": ds_id, "missing_upstream_dataset_id": up_id}
                    )
                else:
                    up_ent = ds_by_id[up_id]
                    up_role = str(up_ent.get("role") or "")
                    up_alias = str(up_ent.get("alias") or "")
                    up_is_ext = up_ent.get("is_external_source") is True
                    if role in {"derived", "source_record"} and up_role == "application":
                        errors.append(
                            f"Lineage layer inversion: {ds_id} ({role}) depends on "
                            f"same-release application dataset {up_id}."
                        )
                    if (is_ext or alias in odps_in_ports) and (
                        not up_is_ext or up_alias in odps_out_ports
                    ):
                        errors.append(
                            f"ODPS port inversion: inputPort {ds_id} depends on "
                            f"internal outputPort {up_id}."
                        )
                    dep_adj.setdefault(ds_id, []).append(up_id)
                recomputed_edges.append(
                    {
                        "from_id": up_id,
                        "from_kind": "local_dataset",
                        "to_dataset_id": ds_id,
                        "to_origin": origin,
                        "to_role": role,
                    }
                )
            elif kind == "external_upstream":
                up_src = ref.get("source")
                up_orig = ref.get("upstream_origin")
                if not isinstance(up_src, str) or not up_src.strip():
                    errors.append(f"lineage {ds_id}: external_upstream entry missing source.")
                    continue
                if up_orig not in {"publisher", "third_party"}:
                    errors.append(
                        f"lineage {ds_id}: external_upstream invalid upstream_origin {up_orig!r}."
                    )
                    continue
                ref_key = (kind, up_src)
                if ref_key in seen_refs:
                    errors.append(
                        f"lineage {ds_id}: duplicate derived_from entry ({kind!r}, {up_src!r})."
                    )
                    continue
                seen_refs.add(ref_key)
                recomputed_edges.append(
                    {
                        "from_id": up_src,
                        "from_kind": "external_upstream",
                        "from_origin": up_orig,
                        "to_dataset_id": ds_id,
                        "to_origin": origin,
                        "to_role": role,
                    }
                )
            else:
                errors.append(f"lineage {ds_id}: invalid derived_from kind {kind!r}.")

    recomputed_dangling.sort(key=lambda d: (d["dataset_id"], d["missing_upstream_dataset_id"]))
    recomputed_omitted_optional.sort(
        key=lambda d: (d["dataset_id"], d["missing_upstream_dataset_id"])
    )
    recomputed_edges.sort(
        key=lambda e: (str(e["to_dataset_id"]), str(e["from_kind"]), str(e["from_id"]))
    )

    if lineage_doc.get("dangling_local_refs") != recomputed_dangling:
        errors.append(
            "lineage.json dangling_local_refs does not match recomputed dangling references."
        )
    recorded_omitted = lineage_doc.get("omitted_optional_local_refs")
    if recorded_omitted is None:
        if recomputed_omitted_optional:
            errors.append(
                "lineage.json missing omitted_optional_local_refs matching recomputed optional "
                "omissions."
            )
    elif recorded_omitted != recomputed_omitted_optional:
        errors.append(
            "lineage.json omitted_optional_local_refs does not match recomputed optional omissions."
        )
    if require_complete_lineage and recomputed_dangling:
        sample = recomputed_dangling[:5]
        errors.append(
            f"lineage.json has {len(recomputed_dangling)} dangling local ref(s): {sample}"
        )
    recorded_edges = lineage_doc.get("edges")
    if isinstance(recorded_edges, list):
        seen_edge_keys: set[tuple[str, str, str]] = set()
        for edge in recorded_edges:
            if not isinstance(edge, Mapping):
                continue
            ekey = (
                str(edge.get("to_dataset_id") or ""),
                str(edge.get("from_kind") or ""),
                str(edge.get("from_id") or ""),
            )
            if ekey in seen_edge_keys:
                errors.append(f"lineage.json duplicate edge entry {ekey!r}.")
            seen_edge_keys.add(ekey)
    if recorded_edges != recomputed_edges:
        errors.append("lineage.json edges do not match recomputed datasets[*].derived_from.")

    for src in dep_adj:
        dep_adj[src] = sorted(dep_adj[src])
    errors.extend(_detect_directed_cycles(dep_adj, label="Directed lineage cycle detected"))
    return errors


def _when_value_logical_type(value: Any) -> str | None:
    """Map a DDK relationship ``when.equals`` literal to its expected ODCS ``logicalType``."""
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, str):
        return "string"
    return None


def _validate_endpoint_when(
    rid: str,
    side: str,
    endpoint: Mapping[str, Any],
    dataset_alias: str,
    cols: Collection[str],
    col_types: Mapping[str, str],
    endpoint_cols: Collection[str] = (),
    *,
    is_unique_endpoint: bool = False,
) -> list[str]:
    """Validate DDK relationship ``when`` keys, field existence, and logical type compatibility."""
    if "when" not in endpoint or endpoint["when"] is None:
        return []
    when = endpoint["when"]
    if not isinstance(when, Mapping):
        return [f"Relationship {rid}: {side}.when must be an object, got {type(when).__name__}."]
    clauses: list[Any]
    if "all" in when:
        extra_when_keys = sorted(set(when.keys()) - {"all"})
        if extra_when_keys:
            return [
                f"Relationship {rid}: {side}.when cannot mix 'all' with extra key(s) "
                f"{extra_when_keys!r}."
            ]
        raw_all = when["all"]
        if not isinstance(raw_all, list) or not raw_all:
            return [f"Relationship {rid}: {side}.when.all must be a non-empty list."]
        clauses = raw_all
    else:
        clauses = [when]

    errors: list[str] = []
    seen_fields: set[str] = set()
    ep_col_set = set(endpoint_cols)
    for clause in clauses:
        if not isinstance(clause, Mapping):
            errors.append(f"Relationship {rid}: {side}.when clause must be an object.")
            continue
        extra_keys = sorted(set(clause.keys()) - {"field", "equals"})
        if extra_keys:
            errors.append(
                f"Relationship {rid}: {side}.when clause has unknown key(s) {extra_keys!r}."
            )
            continue
        w_field = clause.get("field")
        if not isinstance(w_field, str) or not w_field:
            errors.append(f"Relationship {rid}: {side}.when clause missing non-empty 'field'.")
            continue
        if w_field in seen_fields:
            errors.append(f"Relationship {rid}: {side}.when repeats field {w_field!r}.")
            continue
        seen_fields.add(w_field)
        if is_unique_endpoint and w_field in ep_col_set:
            errors.append(
                f"Relationship {rid}: {side}.when field {w_field!r} overlaps unique {side} "
                f"key path."
            )
            continue
        if w_field not in cols:
            errors.append(
                f"Relationship {rid}: {side}.when field {w_field!r} missing from {dataset_alias!r}."
            )
            continue
        if "equals" not in clause:
            errors.append(
                f"Relationship {rid}: {side}.when clause for {w_field!r} missing 'equals'."
            )
            continue
        w_val = clause["equals"]
        wanted = _when_value_logical_type(w_val)
        actual = col_types.get(w_field)
        if wanted is None or actual != wanted:
            errors.append(
                f"Relationship {rid}: {side}.when field {w_field!r} has logicalType {actual!r}, "
                f"expected {wanted!r} for value {w_val!r}."
            )
    return errors


def _endpoint_when_fields(endpoint: Mapping[str, Any]) -> set[str]:
    """Extract valid ``field`` names from a DDK endpoint ``when`` clause."""
    when = endpoint.get("when")
    if not isinstance(when, Mapping):
        return set()
    clauses = when.get("all") if "all" in when else [when]
    if not isinstance(clauses, list):
        return set()
    return {
        str(c["field"])
        for c in clauses
        if isinstance(c, Mapping) and isinstance(c.get("field"), str) and c["field"]
    }


def _endpoint_covers_key(
    ep_cols: tuple[str, ...],
    when_fields: set[str],
    id_cols: tuple[str, ...],
) -> bool:
    """Mirror DDK ``_endpoint_covers_identity``: full key in order, or key pinned by ``when``."""
    if ep_cols == id_cols:
        return True
    if not when_fields or any(c in when_fields for c in ep_cols):
        return False
    remaining = tuple(c for c in id_cols if c not in when_fields)
    return ep_cols == remaining and len(remaining) < len(id_cols)


def verify_catalog_graph_topology(
    contracts_by_contract_rel: Mapping[str, Mapping[str, Any]],
    ddk_project: Mapping[str, Any],
    *,
    odcs_dir: Path | None = None,
) -> list[str]:
    """Verify catalog graph integrity: role/origin/model, 0 dangling edges, target-key, 0 cycles."""
    errors: list[str] = []
    artifacts = ddk_project.get("artifacts")
    if not isinstance(artifacts, Mapping):
        return ["project.ddk.json missing 'artifacts' mapping."]

    dataset_aliases: dict[str, Mapping[str, Any]] = {}
    def_paths: set[str] = set()
    for alias, entry in artifacts.items():
        if not isinstance(entry, Mapping):
            errors.append(f"Artifact {alias!r} must be an object.")
            continue
        kind = entry.get("kind")
        path_val = str(entry.get("path") or "")
        if kind == "dataset":
            dataset_aliases[str(alias)] = entry
            errors.extend(
                _validate_ddk_artifact_metadata(
                    entry, context=f"project.ddk.json {alias}", check_project_keys=True
                )
            )
        elif kind == "definition":
            def_paths.add(path_val)
            if odcs_dir is not None and not (odcs_dir / path_val).is_file():
                errors.append(f"Missing standalone definition file: {path_val}")
        elif kind == "product":
            if odcs_dir is not None and not (odcs_dir / path_val).is_file():
                errors.append(f"Missing ODPS product file: {path_val}")

    cols_by_alias: dict[str, set[str]] = {}
    col_types_by_alias: dict[str, dict[str, str]] = {}
    pk_by_alias: dict[str, tuple[str, ...]] = {}
    for alias, entry in dataset_aliases.items():
        c_rel = str(entry.get("path") or "")
        contract = contracts_by_contract_rel.get(c_rel)
        if contract is None:
            errors.append(f"DDK dataset artifact {alias!r} references unloaded contract {c_rel!r}.")
            continue
        schema_list = contract.get("schema") or ()
        if not schema_list or not isinstance(schema_list[0], Mapping):
            errors.append(f"DDK dataset artifact {alias!r} missing schema object.")
            continue
        tbl = schema_list[0]
        props = tbl.get("properties") or ()
        cols_by_alias[alias] = {str(p.get("name") or "") for p in props if isinstance(p, Mapping)}
        col_types_by_alias[alias] = {
            str(p.get("name") or ""): str(p.get("logicalType") or "")
            for p in props
            if isinstance(p, Mapping)
        }
        pk_pairs = sorted(
            (int(p.get("primaryKeyPosition", 999)), str(p.get("name") or ""))
            for p in props
            if isinstance(p, Mapping) and p.get("primaryKey")
        )
        pk_by_alias[alias] = tuple(name for _, name in pk_pairs)

        # Verify authoritativeDefinitions links resolve to registered definitions/*.json
        c_parent = posixpath.dirname(c_rel)
        for prop in props:
            if not isinstance(prop, Mapping):
                continue
            for adef in prop.get("authoritativeDefinitions") or ():
                if isinstance(adef, Mapping) and adef.get("type") == "definition":
                    url = str(adef.get("url") or "")
                    norm = posixpath.normpath(posixpath.join(c_parent, url))
                    if norm not in def_paths:
                        errors.append(
                            f"{alias}.{prop.get('name')}: definition link {url!r} "
                            f"(resolved {norm!r}) not registered in project.ddk.json."
                        )

    catalog_obj = ddk_project.get("catalog")
    if not isinstance(catalog_obj, Mapping):
        errors.append("project.ddk.json missing 'catalog' object.")
        return errors

    key_identities_by_alias: dict[str, set[tuple[str, ...]]] = {}
    for ident in catalog_obj.get("identities") or ():
        if not isinstance(ident, Mapping):
            errors.append("Malformed non-object entry in catalog.identities.")
            continue
        i_ds = str(ident.get("dataset") or "")
        if i_ds not in dataset_aliases:
            errors.append(f"Identity references unknown dataset {i_ds!r}.")
            continue
        raw_fields = ident.get("fields")
        if not isinstance(raw_fields, list) or not raw_fields:
            errors.append(f"Identity on {i_ds!r} must declare a non-empty 'fields' list.")
            continue
        i_cols: list[str] = []
        for fld in raw_fields:
            if not isinstance(fld, Mapping):
                errors.append(f"Identity on {i_ds!r} contains malformed field entry.")
                continue
            fpath = fld.get("path")
            if (
                not isinstance(fpath, list)
                or len(fpath) != 1
                or not isinstance(fpath[0], Mapping)
                or not isinstance(fpath[0].get("field"), str)
                or not fpath[0]["field"]
            ):
                errors.append(f"Identity on {i_ds!r} has invalid field path {fpath!r}.")
                continue
            fname = fpath[0]["field"]
            if not fld.get("virtual", False) and fname not in cols_by_alias.get(i_ds, set()):
                errors.append(f"Identity on {i_ds!r} references missing column {fname!r}.")
                continue
            i_cols.append(fname)
        if len(i_cols) != len(set(i_cols)):
            errors.append(f"Identity on {i_ds!r} repeats key column(s): {i_cols!r}.")
        elif i_cols and ident.get("kind") in {"key", "row_position"}:
            key_identities_by_alias.setdefault(i_ds, set()).add(tuple(i_cols))

    for alias in dataset_aliases:
        if alias not in key_identities_by_alias and pk_by_alias.get(alias):
            key_identities_by_alias[alias] = {pk_by_alias[alias]}

    rels = catalog_obj.get("relationships") or ()
    adj: dict[str, list[str]] = {}
    for rel in rels:
        if not isinstance(rel, Mapping):
            errors.append("Malformed non-object entry in catalog.relationships.")
            continue
        rid = str(rel.get("id") or "<unnamed>")
        src = rel.get("source") or {}
        tgt = rel.get("target") or {}
        s_ds = str(src.get("dataset") or "")
        t_ds = str(tgt.get("dataset") or "")
        if s_ds not in dataset_aliases:
            errors.append(f"Relationship {rid}: dangling source dataset {s_ds!r}.")
            continue
        if t_ds not in dataset_aliases:
            errors.append(f"Relationship {rid}: dangling target dataset {t_ds!r}.")
            continue
        s_cols = tuple(
            str(seg[0]["field"]) for seg in (src.get("paths") or ()) if seg and "field" in seg[0]
        )
        t_cols = tuple(
            str(seg[0]["field"]) for seg in (tgt.get("paths") or ()) if seg and "field" in seg[0]
        )
        missing_s = [c for c in s_cols if c not in cols_by_alias.get(s_ds, set())]
        missing_t = [c for c in t_cols if c not in cols_by_alias.get(t_ds, set())]
        if missing_s:
            errors.append(f"Relationship {rid}: missing source column(s) {missing_s} in {s_ds!r}.")
        if missing_t:
            errors.append(f"Relationship {rid}: missing target column(s) {missing_t} in {t_ds!r}.")
        card = str(rel.get("cardinality") or "")
        src_is_unique = card in {"one_to_one", "one_to_many"}
        tgt_is_unique = card in {"many_to_one", "one_to_one"}
        errors.extend(
            _validate_endpoint_when(
                rid,
                "source",
                src,
                s_ds,
                cols_by_alias.get(s_ds, set()),
                col_types_by_alias.get(s_ds, {}),
                endpoint_cols=s_cols,
                is_unique_endpoint=src_is_unique,
            )
        )
        errors.extend(
            _validate_endpoint_when(
                rid,
                "target",
                tgt,
                t_ds,
                cols_by_alias.get(t_ds, set()),
                col_types_by_alias.get(t_ds, {}),
                endpoint_cols=t_cols,
                is_unique_endpoint=tgt_is_unique,
            )
        )
        if src_is_unique:
            s_keys = key_identities_by_alias.get(s_ds, set())
            s_when = _endpoint_when_fields(src)
            if not s_keys or not any(_endpoint_covers_key(s_cols, s_when, k) for k in s_keys):
                errors.append(
                    f"Relationship {rid}: {card} source {s_ds!r} columns {s_cols!r} do not cover "
                    f"any declared source key {sorted(s_keys)!r}."
                )
        if tgt_is_unique:
            t_keys = key_identities_by_alias.get(t_ds, set())
            t_when = _endpoint_when_fields(tgt)
            if not t_keys or not any(_endpoint_covers_key(t_cols, t_when, k) for k in t_keys):
                errors.append(
                    f"Relationship {rid}: {card} target {t_ds!r} columns {t_cols!r} do not cover "
                    f"any declared target key {sorted(t_keys)!r}."
                )
        # A row may point to another row of its own table, such as a law to the law it replaced.
        if s_ds != t_ds:
            adj.setdefault(s_ds, []).append(t_ds)
        elif s_cols == t_cols:
            errors.append(f"Relationship {rid}: links {s_ds!r} columns {s_cols!r} to themselves.")

    # Check for cycles between tables in the directed FK/lineage graph
    errors.extend(_detect_directed_cycles(adj, label="Directed relationship cycle detected"))
    return errors


def build_lineage_sidecar(
    staged: Sequence[tuple[Path, Path, str, DatasetSpec, Any, dict[str, Any]]],
    ddk_project: Mapping[str, Any],
    *,
    registered_dataset_ids: Collection[str] | None = None,
) -> dict[str, Any]:
    """Build deterministic DDK/OpenLineage-ready declared derivation lineage (``lineage.json``).

    Preserves epistemic distinction per DDK-MODEL-002: entries are declared static derivation
    edges (``evidence_level="declared_lineage"``), never fabricated executed OpenLineage runs.
    """
    alias_by_contract_rel: dict[str, str] = {}
    for alias, entry in (ddk_project.get("artifacts") or {}).items():
        if isinstance(entry, Mapping) and entry.get("kind") == "dataset":
            alias_by_contract_rel[str(entry.get("path") or "")] = str(alias)

    known_dataset_ids = {spec.dataset_id for _p, _r, _t, spec, _m, _c in staged}
    known_registered_ids = (
        frozenset(registered_dataset_ids)
        if registered_dataset_ids is not None
        else _registered_dataset_ids()
    )
    role_counts: Counter[str] = Counter()
    origin_counts: Counter[str] = Counter()
    role_origin_counts: Counter[str] = Counter()
    datasets_out: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []
    openlineage_ready_jobs: list[dict[str, Any]] = []
    dangling_local_refs: list[dict[str, str]] = []
    omitted_optional_local_refs: list[dict[str, str]] = []
    requiring_lineage = 0
    with_lineage = 0
    model_count = 0

    for _pq_path, rel, _rel_tier, spec, _meta, contract in staged:
        role = _validate_ddk_layer_contract(spec, context=f"lineage {spec.dataset_id}")
        c_rel = rel.with_suffix(".odcs.json").as_posix()
        alias = alias_by_contract_rel.get(c_rel, _ddk_alias(spec.table_name))
        role_counts[role] += 1
        origin_counts[spec.origin] += 1
        role_origin_counts[f"{role}:{spec.origin}"] += 1
        if spec.origin == "model":
            model_count += 1

        norm_df = _normalize_derived_from(spec.derived_from)
        if role in _ROLES_REQUIRING_LINEAGE:
            requiring_lineage += 1
            if norm_df:
                with_lineage += 1

        ds_entry: dict[str, Any] = {
            "alias": alias,
            "contract_rel_path": c_rel,
            "dataset_id": spec.dataset_id,
            "derived_from": norm_df,
            "is_external_source": _is_input_port_spec(spec),
            "layer": _effective_ddk_layer(spec),
            "origin": spec.origin,
            "product_alias": _effective_product_alias(spec),
            "role": role,
            "table_name": str(contract["schema"][0]["name"]),
            "visibility": spec.visibility,
        }
        if spec.series is not None:
            ds_entry["series"] = spec.series.to_ddk_dict()
        if spec.origin == "model" and spec.model_method is not None:
            ds_entry["model"] = spec.model_method.to_ddk_dict()
        datasets_out.append(ds_entry)

        ol_inputs: list[dict[str, str]] = []
        for ref in norm_df:
            if isinstance(ref, Mapping):
                kind = str(ref.get("kind") or "")
                if kind == "local_dataset":
                    up_id = str(ref.get("dataset_id") or "")
                    if up_id not in known_dataset_ids:
                        if ref.get("optional") is True and up_id in known_registered_ids:
                            omitted_optional_local_refs.append(
                                {
                                    "dataset_id": spec.dataset_id,
                                    "missing_upstream_dataset_id": up_id,
                                }
                            )
                            continue
                        dangling_local_refs.append(
                            {
                                "dataset_id": spec.dataset_id,
                                "missing_upstream_dataset_id": up_id,
                            }
                        )
                    edges.append(
                        {
                            "from_id": up_id,
                            "from_kind": "local_dataset",
                            "to_dataset_id": spec.dataset_id,
                            "to_origin": spec.origin,
                            "to_role": role,
                        }
                    )
                    ol_inputs.append({"namespace": "eavs_clc", "name": up_id})
                elif kind == "external_upstream":
                    up_src = str(ref.get("source") or "")
                    up_orig = str(ref.get("upstream_origin") or "unknown")
                    edges.append(
                        {
                            "from_id": up_src,
                            "from_kind": "external_upstream",
                            "from_origin": up_orig,
                            "to_dataset_id": spec.dataset_id,
                            "to_origin": spec.origin,
                            "to_role": role,
                        }
                    )
                    ol_inputs.append({"namespace": f"external:{up_orig}", "name": up_src})

        if ol_inputs:
            openlineage_ready_jobs.append(
                {
                    "declaration_only": True,
                    "inputs": ol_inputs,
                    "job": {"name": alias, "namespace": "eavs_clc"},
                    "outputs": [{"name": spec.dataset_id, "namespace": "eavs_clc"}],
                }
            )

    datasets_out.sort(key=lambda d: str(d["dataset_id"]))
    edges.sort(
        key=lambda e: (
            str(e["to_dataset_id"]),
            str(e["from_kind"]),
            str(e["from_id"]),
        )
    )
    openlineage_ready_jobs.sort(key=lambda j: str(j["job"]["name"]))
    dangling_local_refs.sort(key=lambda d: (d["dataset_id"], d["missing_upstream_dataset_id"]))
    omitted_optional_local_refs.sort(
        key=lambda d: (d["dataset_id"], d["missing_upstream_dataset_id"])
    )

    return {
        "apiVersion": ODCS_API_VERSION,
        "catalog_id": "urn:eavs-clc:catalog",
        "dangling_local_refs": dangling_local_refs,
        "dataset_count": len(datasets_out),
        "datasets": datasets_out,
        "datasets_requiring_lineage_count": requiring_lineage,
        "datasets_with_lineage_count": with_lineage,
        "edges": edges,
        "evidence_level": "declared_lineage",
        "model_dataset_count": model_count,
        "omitted_optional_local_refs": omitted_optional_local_refs,
        "openlineage_ready_jobs": openlineage_ready_jobs,
        "openlineage_spec_version": "1.55.0",
        "origin_counts": dict(sorted(origin_counts.items())),
        "role_counts": dict(sorted(role_counts.items())),
        "role_origin_counts": dict(sorted(role_origin_counts.items())),
        "schema_version": "1.0.0",
    }


def emit_catalog_odcs_contracts(
    data_dir: Path,
    *,
    out_dir: Path | None = None,
    include_tiers: Collection[str] = ("core", "tier_a", "tier_b", "tier_c"),
    strict_lineage: bool = False,
    strict_quality_columns: bool = True,
    allowed_skipped_modules: Collection[str] = (),
) -> dict[str, Any]:
    """Emit deterministic ODCS v3.2.0 contracts, `definitions/*.json`, `project.ddk.json`,
    `external_ddk_links.json`, `lineage.json`, and `manifest.json` for all catalog Parquets.

    Strictly skips ``data/raw/**`` and ``external/**/raw/**`` (Bucket 1). Validates Arrow parity,
    cross-catalog concept type consistency, and graph topology before writing any files.
    """
    base = Path(data_dir).resolve()
    target_out = default_odcs_dir(base) if out_dir is None else Path(out_dir).resolve()
    proc_dir = (base / "processed").resolve()
    if target_out == proc_dir or proc_dir in target_out.parents:
        raise ValueError(
            f"Catalog ODCS contracts must NOT write into data/processed/: {target_out}"
        )

    active_tiers = _normalize_manifest_tiers(include_tiers)
    registered, skipped_modules = discover_registered_dataset_specs_with_diagnostics(
        allowed_skipped_modules=allowed_skipped_modules
    )
    discovered = _discover_catalog_parquets(base, active_tiers=active_tiers)
    known_table_paths = [pq_path for pq_path, _rel, _tier in discovered]

    seen_ids: set[str] = set()
    staged: list[tuple[Path, Path, str, DatasetSpec, Any, dict[str, Any]]] = []
    verified_files_by_rel: dict[str, list[dict[str, Any]]] = {}
    emitted_contracts: dict[str, Mapping[str, Any]] = {}
    contracts_by_contract_rel: dict[str, Mapping[str, Any]] = {}
    tagged_concepts: set[str] = set()
    used_concept_keys: set[str] = set()
    for pq_path, rel, rel_tier in discovered:
        table_files = _table_files(pq_path)
        if not table_files:
            raise ValueError(f"{rel}: no readable Parquet files found.")
        open_files: dict[Path, pq.ParquetFile] = {}
        try:
            first_pf = pq.ParquetFile(table_files[0])
        except (pa.ArrowInvalid, OSError) as exc:
            raise ValueError(
                f"{rel}: unreadable Parquet file {table_files[0].name}: {exc}"
            ) from exc
        open_files[table_files[0]] = first_pf
        schema = first_pf.schema_arrow
        spec = _resolve_spec_for_parquet(
            pq_path,
            rel,
            rel_tier,
            schema,
            registered,
            seen_ids,
            strict_quality_columns=strict_quality_columns,
        )
        spec = _with_identifier_links(spec, schema.names)
        contract_rel = rel.with_suffix(".odcs.json")
        def_prefix = posixpath.relpath("definitions", contract_rel.parent.as_posix())
        contract = build_odcs_contract(schema, spec, definition_rel_prefix=def_prefix)
        if errors := _verify_table(
            pq_path,
            contract,
            known_table_paths=known_table_paths,
            open_files=open_files,
        ):
            raise ValueError(f"{rel} does not match its contract:\n- " + "\n- ".join(errors))
        verified_files_by_rel[rel.as_posix()] = [
            {
                "parquet_rel_path": file.relative_to(base).as_posix(),
                "parquet_sha256": file_sha256(file),
                "row_count": int(open_files[file].metadata.num_rows),
            }
            | ({} if file == pq_path else {"partition_values": partition_values_for_path(file)})
            for file in table_files
        ]
        emitted_contracts[rel.as_posix()] = contract
        contracts_by_contract_rel[contract_rel.as_posix()] = contract
        for tbl in contract.get("schema") or ():
            for prop in tbl.get("properties") or ():
                if (urn := _property_concept_urn(prop)) is not None:
                    tagged_concepts.add(urn)
                    used_concept_keys.add(_resolve_concept(urn).key)
        staged.append((pq_path, rel, rel_tier, spec, schema, contract))

    assert_concept_type_consistency(emitted_contracts)
    known_registered_ids = _registered_dataset_ids(registered)
    known_optional_pairs = _registered_optional_local_pairs(registered)
    ddk_project, odps_products = build_ddk_project(staged, used_concept_keys)
    lineage_doc = build_lineage_sidecar(
        staged, ddk_project, registered_dataset_ids=known_registered_ids
    )
    graph_errors = verify_catalog_graph_topology(contracts_by_contract_rel, ddk_project)
    graph_errors.extend(
        verify_lineage_sidecar(
            lineage_doc,
            ddk_project=ddk_project,
            odps_products=odps_products,
            require_complete_lineage=strict_lineage,
            registered_dataset_ids=known_registered_ids,
            allowed_optional_pairs=known_optional_pairs,
        )
    )
    if graph_errors:
        raise ValueError("ODCS catalog graph topology failure:\n- " + "\n- ".join(graph_errors))

    # Phase 2: all validations passed; write standalone definitions, ODCS contracts,
    # products/*.odps.json, project.ddk.json, lineage.json, and manifest.json atomically,
    # then prune any stale unreferenced .odcs.json / definitions/*.json / products/*.odps.json.
    emitted_def_paths: set[Path] = set()
    for ckey in sorted(used_concept_keys):
        cdef = CONCEPT_REGISTRY[ckey]
        def_doc = build_concept_definition_doc(cdef)
        def_path = (target_out / "definitions" / f"{ckey}.json").resolve()
        write_text_atomic(
            json.dumps(def_doc, indent=2, ensure_ascii=False) + "\n",
            def_path,
            encoding="utf-8",
        )
        emitted_def_paths.add(def_path)

    emitted_contract_paths: set[Path] = set()
    entries: list[dict[str, Any]] = []
    for pq_path, rel, rel_tier, spec, schema, contract in staged:
        files = verified_files_by_rel[rel.as_posix()]
        contract_rel = rel.with_suffix(".odcs.json")
        contract_path = (target_out / contract_rel).resolve()
        write_odcs_contract(contract, contract_path)
        emitted_contract_paths.add(contract_path)
        role = _effective_ddk_role(spec)
        layer = _effective_ddk_layer(spec)
        product_alias = _effective_product_alias(spec)

        entries.append(
            {
                "arrow_parity_ok": True,
                "column_count": len(schema),
                "contract_rel_path": contract_rel.as_posix(),
                "contract_sha256": file_sha256(contract_path),
                "dataset_id": spec.dataset_id,
                "derived_from_count": len(spec.derived_from),
                "entity_grain": spec.entity_grain,
                "has_model": spec.origin == "model",
                "layer": layer,
                "manifest_tier": rel_tier,
                "origin": spec.origin,
                "parquet_rel_path": rel.as_posix(),
                "product_alias": product_alias,
                "role": role,
                "row_count": sum(f["row_count"] for f in files),
                **(
                    {"parquet_sha256": files[0]["parquet_sha256"]}
                    if pq_path.is_file()
                    else {"partitions": files}
                ),
                **({"series": spec.series.to_ddk_dict()} if spec.series is not None else {}),
                "table_name": str(contract["schema"][0]["name"]),
                "tier": spec.tier,
                "topics": list(contract.get("tags") or ()),
                "visibility": spec.visibility,
            }
        )

    emitted_product_paths: set[Path] = set()
    odps_products_manifest: list[dict[str, str]] = []
    for p_alias in sorted(odps_products):
        p_doc = odps_products[p_alias]
        p_rel = f"products/{p_alias}.odps.json"
        p_path = (target_out / p_rel).resolve()
        write_text_atomic(
            json.dumps(p_doc, indent=2, ensure_ascii=False) + "\n",
            p_path,
            encoding="utf-8",
        )
        emitted_product_paths.add(p_path)
        odps_products_manifest.append(
            {
                "alias": p_alias,
                "id": str(p_doc["id"]),
                "path": p_rel,
                "sha256": file_sha256(p_path),
            }
        )

    # Prune stale unreferenced .odcs.json, definitions/*.json, products/*.odps.json, and legacy
    # monolithic product.odps.json files from prior emissions.
    if target_out.is_dir():
        legacy_prod = target_out / "product.odps.json"
        if legacy_prod.is_file():
            legacy_prod.unlink()
        for stale_odcs in sorted(target_out.rglob("*.odcs.json")):
            if stale_odcs.is_file() and stale_odcs.resolve() not in emitted_contract_paths:
                stale_odcs.unlink()
        defs_dir = target_out / "definitions"
        if defs_dir.is_dir():
            for stale_def in sorted(defs_dir.glob("*.json")):
                if stale_def.is_file() and stale_def.resolve() not in emitted_def_paths:
                    stale_def.unlink()
        prods_dir = target_out / "products"
        if prods_dir.is_dir():
            for stale_prod in sorted(prods_dir.glob("*.odps.json")):
                if stale_prod.is_file() and stale_prod.resolve() not in emitted_product_paths:
                    stale_prod.unlink()
        # Clean up any empty subdirectories left behind inside target_out.
        for sub in sorted(
            (p for p in target_out.rglob("*") if p.is_dir()),
            key=lambda p: len(p.parts),
            reverse=True,
        ):
            try:
                sub.rmdir()
            except OSError:
                pass

    ddk_project_path = target_out / "project.ddk.json"
    write_text_atomic(
        json.dumps(ddk_project, indent=2, ensure_ascii=False) + "\n",
        ddk_project_path,
        encoding="utf-8",
    )

    lineage_path = target_out / "lineage.json"
    write_text_atomic(
        json.dumps(lineage_doc, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        lineage_path,
        encoding="utf-8",
    )

    rel_count = len(ddk_project["catalog"]["relationships"])
    entries.sort(key=lambda e: str(e["parquet_rel_path"]))
    layer_counts = dict(sorted(Counter(str(e["layer"]) for e in entries).items()))
    visibility_counts = dict(sorted(Counter(str(e["visibility"]) for e in entries).items()))
    external_links_path = emit_external_ddk_links(target_out / "external_ddk_links.json")
    manifest: dict[str, Any] = {
        "apiVersion": ODCS_API_VERSION,
        "concept_type_consistency_ok": True,
        "contract_count": len(entries),
        "contracts": entries,
        "dangling_local_lineage_ref_count": len(lineage_doc["dangling_local_refs"]),
        "datasets_requiring_lineage_count": lineage_doc["datasets_requiring_lineage_count"],
        "datasets_with_lineage_count": lineage_doc["datasets_with_lineage_count"],
        "ddk_project_rel_path": "project.ddk.json",
        "definition_count": len(used_concept_keys),
        "external_ddk_links_rel_path": "external_ddk_links.json",
        "external_ddk_links_sha256": file_sha256(external_links_path),
        "graph_topology_ok": True,
        "include_tiers": sorted(active_tiers),
        "layer_counts": layer_counts,
        "lineage_rel_path": "lineage.json",
        "lineage_sha256": file_sha256(lineage_path),
        "mappingProfile": DDK_ARROW_EXACT_PROFILE,
        "model_dataset_count": lineage_doc["model_dataset_count"],
        "observerProfile": DDK_ARROW_OBSERVER_PROFILE,
        "odps_product_count": len(odps_products_manifest),
        "odps_products": odps_products_manifest,
        "omitted_optional_local_lineage_ref_count": len(lineage_doc["omitted_optional_local_refs"]),
        "origin_counts": lineage_doc["origin_counts"],
        "relationship_count": rel_count,
        "role_counts": lineage_doc["role_counts"],
        "skipped_modules": skipped_modules,
        "tagged_concept_count": len(tagged_concepts),
        "visibility_counts": visibility_counts,
    }
    manifest_path = target_out / "manifest.json"
    write_text_atomic(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        manifest_path,
        encoding="utf-8",
    )
    logger.success(
        f"Emitted {len(entries)} ODCS {ODCS_API_VERSION} contract(s), "
        f"{len(used_concept_keys)} definition(s), {rel_count} DDK relationship(s), "
        f"{lineage_doc['datasets_with_lineage_count']}/"
        f"{lineage_doc['datasets_requiring_lineage_count']} "
        f"lineage records -> {manifest_path}"
    )
    return {
        "manifest": manifest,
        "manifest_path": manifest_path,
        "ddk_project_path": ddk_project_path,
        "external_ddk_links_path": external_links_path,
        "lineage_path": lineage_path,
        "out_dir": target_out,
        "contract_count": len(entries),
        "definition_count": len(used_concept_keys),
        "relationship_count": rel_count,
    }


def _extract_contract_primary_key(
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
) -> tuple[str, ...]:
    """Return ordered declared `primaryKey` column names from an ODCS v3.2.0 contract."""
    schema_list = contract.get("schema")
    if not isinstance(schema_list, Sequence) or not schema_list:
        return ()
    target_obj: Mapping[str, Any] | None = None
    if table_name is None:
        if len(schema_list) == 1 and isinstance(schema_list[0], Mapping):
            target_obj = schema_list[0]
    else:
        for obj in schema_list:
            if isinstance(obj, Mapping) and obj.get("name") == table_name:
                target_obj = obj
                break
    if target_obj is None:
        return ()
    props = target_obj.get("properties") or ()
    pk_pairs = sorted(
        (int(p.get("primaryKeyPosition", 999)), str(p.get("name") or ""))
        for p in props
        if isinstance(p, Mapping) and p.get("primaryKey") is True and p.get("name")
    )
    return tuple(name for _, name in pk_pairs)


def _extract_contract_unique_keys(
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
) -> tuple[tuple[str, ...], ...]:
    """Return declared single-column ``unique: true`` keys from an ODCS v3.2.0 contract."""
    schema_list = contract.get("schema")
    if not isinstance(schema_list, Sequence) or not schema_list:
        return ()
    target_obj: Mapping[str, Any] | None = None
    if table_name is None:
        if len(schema_list) == 1 and isinstance(schema_list[0], Mapping):
            target_obj = schema_list[0]
    else:
        for obj in schema_list:
            if isinstance(obj, Mapping) and obj.get("name") == table_name:
                target_obj = obj
                break
    if target_obj is None:
        return ()
    props = target_obj.get("properties") or ()
    return tuple(
        (str(p["name"]),)
        for p in props
        if isinstance(p, Mapping) and p.get("unique") is True and p.get("name")
    )


def _extract_project_unique_keys_by_contract_rel(
    ddk_project: Mapping[str, Any] | None,
) -> dict[str, tuple[tuple[str, ...], ...]]:
    """Return ``contract_rel_path -> tuple of key column tuples`` from ``catalog.identities``."""
    if not isinstance(ddk_project, Mapping):
        return {}
    artifacts = ddk_project.get("artifacts")
    catalog = ddk_project.get("catalog")
    if not isinstance(artifacts, Mapping) or not isinstance(catalog, Mapping):
        return {}
    rel_by_alias = {
        str(alias): str(entry.get("path") or "")
        for alias, entry in artifacts.items()
        if isinstance(entry, Mapping) and entry.get("kind") == "dataset" and entry.get("path")
    }
    by_rel: dict[str, list[tuple[str, ...]]] = {}
    for ident in catalog.get("identities") or ():
        if not isinstance(ident, Mapping) or ident.get("kind") != "key":
            continue
        c_rel = rel_by_alias.get(str(ident.get("dataset") or ""))
        if not c_rel:
            continue
        cols: list[str] = []
        valid = True
        for fld in ident.get("fields") or ():
            if not isinstance(fld, Mapping) or fld.get("virtual", False):
                valid = False
                break
            fpath = fld.get("path")
            if (
                not isinstance(fpath, list)
                or len(fpath) != 1
                or not isinstance(fpath[0], Mapping)
                or not isinstance(fpath[0].get("field"), str)
            ):
                valid = False
                break
            cols.append(fpath[0]["field"])
        if valid and cols:
            key_t = tuple(cols)
            bucket = by_rel.setdefault(c_rel, [])
            if key_t not in bucket:
                bucket.append(key_t)
    return {c_rel: tuple(keys) for c_rel, keys in by_rel.items()}


def verify_parquet_structural_invariants(
    parquet_path: Path,
    contract: Mapping[str, Any],
    *,
    table_name: str | None = None,
    pf: pq.ParquetFile | None = None,
    extra_unique_keys: Sequence[tuple[str, ...]] = (),
) -> list[str]:
    """Verify PK/unique-key non-nullness, uniqueness, and zero literal-null strings.

    Reads ONLY declared ``primaryKey`` / ``unique`` / identity key columns and recognized
    geographic identifier columns (``STRUCTURAL_GEO_ID_COLUMNS``) using PyArrow columnar
    projection so wide Parquets never trigger full-table reads.
    """
    pq_path = Path(parquet_path)
    pk_cols = _extract_contract_primary_key(contract, table_name=table_name)
    unique_keys: list[tuple[str, ...]] = []
    for uk in (*_extract_contract_unique_keys(contract, table_name=table_name), *extra_unique_keys):
        uk_t = tuple(uk)
        if uk_t and uk_t != pk_cols and uk_t not in unique_keys:
            unique_keys.append(uk_t)

    try:
        reader = pf if pf is not None else pq.ParquetFile(pq_path)
        actual_schema = reader.schema_arrow
        n_rows_meta = int(reader.metadata.num_rows)
    except (pa.ArrowInvalid, OSError) as exc:
        return [f"Unreadable or corrupt Parquet file {pq_path.name}: {exc}"]

    actual_names = set(actual_schema.names)
    errors: list[str] = []

    missing_pk = [c for c in pk_cols if c not in actual_names]
    if missing_pk:
        errors.append(f"Declared primaryKey column(s) missing from Parquet: {missing_pk}")
    present_pk = [c for c in pk_cols if c in actual_names]

    present_uk_cols: list[str] = []
    valid_unique_keys: list[tuple[str, ...]] = []
    for uk in unique_keys:
        missing_uk = [c for c in uk if c not in actual_names]
        if missing_uk:
            errors.append(f"Declared unique key column(s) missing from Parquet: {missing_uk}")
        else:
            valid_unique_keys.append(uk)
        present_uk_cols.extend(c for c in uk if c in actual_names)

    geo_cols = [c for c in STRUCTURAL_GEO_ID_COLUMNS if c in actual_names]
    cols_to_read = list(dict.fromkeys([*present_pk, *present_uk_cols, *geo_cols]))
    if not cols_to_read or n_rows_meta == 0:
        return errors

    try:
        tbl = reader.read(columns=cols_to_read)
    except (pa.ArrowInvalid, OSError) as exc:
        return [*errors, f"Failed reading Parquet columns from {pq_path.name}: {exc}"]
    n_rows = int(tbl.num_rows)

    def _check_key_nulls_and_dups(key_cols: tuple[str, ...], *, label: str) -> None:
        for col in key_cols:
            arr = tbl[col]
            nc = int(arr.null_count)
            if nc > 0:
                errors.append(f"Null {label} value(s) in {col!r}: {nc} null row(s) of {n_rows}.")
            if pa.types.is_floating(arr.type):
                nan_cnt = int(pc.sum(pc.is_nan(arr)).as_py() or 0)
                if nan_cnt > 0:
                    errors.append(
                        f"NaN {label} value(s) in {col!r}: {nan_cnt} NaN row(s) of {n_rows}."
                    )
        if n_rows > 1:
            if len(key_cols) == 1:
                n_unique = int(pc.count_distinct(tbl[key_cols[0]], mode="all").as_py())
            else:
                n_unique = int(
                    tbl.select(list(key_cols)).group_by(list(key_cols)).aggregate([]).num_rows
                )
            dup_rows = n_rows - n_unique
            if dup_rows > 0:
                errors.append(
                    f"Duplicate {label} rows on {list(key_cols)!r}: {dup_rows} duplicate row(s) "
                    f"({n_rows} total vs {n_unique} unique)."
                )

    # 1-2. Zero nulls/NaNs and zero duplicates on primaryKey and every alternate unique key.
    if pk_cols and not missing_pk:
        _check_key_nulls_and_dups(pk_cols, label="primaryKey")
    else:
        for col in present_pk:
            arr = tbl[col]
            nc = int(arr.null_count)
            if nc > 0:
                errors.append(f"Null primaryKey value(s) in {col!r}: {nc} null row(s) of {n_rows}.")
            if pa.types.is_floating(arr.type):
                nan_cnt = int(pc.sum(pc.is_nan(arr)).as_py() or 0)
                if nan_cnt > 0:
                    errors.append(
                        f"NaN primaryKey value(s) in {col!r}: {nan_cnt} NaN row(s) of {n_rows}."
                    )
    for uk in valid_unique_keys:
        _check_key_nulls_and_dups(uk, label="unique key")

    # 3. Zero literal "nan"/"NaN"/"None"/"<NA>"/"null" strings in key or geo ID columns.
    bad_utf8 = pa.array(sorted(LITERAL_NULL_STRINGS), type=pa.string())
    bad_large_utf8 = pa.array(sorted(LITERAL_NULL_STRINGS), type=pa.large_string())
    for col in cols_to_read:
        arr = tbl[col]
        atype = arr.type
        if pa.types.is_dictionary(atype):
            val_type = atype.value_type
            if not (pa.types.is_string(val_type) or pa.types.is_large_string(val_type)):
                continue
            arr = arr.cast(val_type)
            atype = val_type
        if pa.types.is_string(atype):
            bad_set = bad_utf8
        elif pa.types.is_large_string(atype):
            bad_set = bad_large_utf8
        else:
            continue
        trimmed = pc.utf8_trim_whitespace(arr)
        is_bad = pc.is_in(trimmed, value_set=bad_set)
        bad_count = int(pc.sum(is_bad).as_py() or 0)
        if bad_count > 0:
            examples = pc.unique(pc.filter(trimmed, is_bad)).to_pylist()[:3]
            errors.append(
                f"Literal null string(s) in {col!r}: {bad_count} row(s) matching {examples!r}."
            )

    return errors


def verify_catalog_structural_invariants(
    parquets_or_data_dir: Path | str | Mapping[str, Path],
    contracts_by_rel: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    odcs_dir: Path | None = None,
    include_tiers: Collection[str] | None = None,
    extra_unique_keys_by_rel: Mapping[str, Sequence[tuple[str, ...]]] | None = None,
    open_files: dict[Path, pq.ParquetFile] | None = None,
) -> dict[str, list[str]]:
    """Verify structural PK/unique-key uniqueness/non-nullness and zero literal-null strings.

    Accepts either:
    - ``(parquet_paths_by_rel, contracts_by_rel)`` mappings (zero duplicate manifest/JSON reads), or
    - ``(data_dir, odcs_dir=...)`` to load the emitted manifest and verify every Parquet on disk.

    Returns a mapping of ``parquet_rel_path -> list[str]`` (empty dict == 100% structurally clean).
    """
    resolved_extra_uks: dict[str, Sequence[tuple[str, ...]]] = (
        dict(extra_unique_keys_by_rel) if extra_unique_keys_by_rel is not None else {}
    )
    if isinstance(parquets_or_data_dir, (Path, str)):
        base = Path(parquets_or_data_dir).resolve()
        target_odcs = default_odcs_dir(base) if odcs_dir is None else Path(odcs_dir).resolve()
        manifest_path = target_odcs / "manifest.json"
        if not manifest_path.is_file():
            return {"manifest.json": [f"Missing ODCS catalog manifest: {manifest_path}"]}
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        tiers_to_check = (
            _normalize_manifest_tiers(include_tiers)
            if include_tiers is not None
            else _normalize_manifest_tiers(manifest.get("include_tiers") or VALID_MANIFEST_TIERS)
        )
        expected_parquets = {
            rel.as_posix(): pq_path
            for pq_path, rel, _rel_tier in _discover_catalog_parquets(
                base, active_tiers=tiers_to_check
            )
        }
        proj_uks_by_contract: dict[str, tuple[tuple[str, ...], ...]] = {}
        ddk_rel = manifest.get("ddk_project_rel_path")
        if ddk_rel and (target_odcs / str(ddk_rel)).is_file():
            ddk_path = target_odcs / str(ddk_rel)
            try:
                proj_doc = json.loads(ddk_path.read_text(encoding="utf-8"))
            except ValueError as exc:
                return {str(ddk_rel): [f"Malformed {ddk_rel} ({exc})"]}
            if not isinstance(proj_doc, Mapping):
                return {
                    str(ddk_rel): [
                        f"Malformed {ddk_rel}: expected object, got {type(proj_doc).__name__}"
                    ]
                }
            proj_uks_by_contract = _extract_project_unique_keys_by_contract_rel(proj_doc)
        loaded_contracts: dict[str, Mapping[str, Any]] = {}
        for entry in manifest.get("contracts", []):
            rel_str = str(entry.get("parquet_rel_path") or "")
            if rel_str not in expected_parquets:
                continue
            c_rel = str(entry.get("contract_rel_path") or "")
            c_path = target_odcs / c_rel
            if c_path.is_file():
                doc = json.loads(c_path.read_text(encoding="utf-8"))
                if isinstance(doc, Mapping):
                    loaded_contracts[rel_str] = doc
                    if c_rel in proj_uks_by_contract and rel_str not in resolved_extra_uks:
                        resolved_extra_uks[rel_str] = proj_uks_by_contract[c_rel]
        pq_map: Mapping[str, Path] = expected_parquets
        contract_map: Mapping[str, Mapping[str, Any]] = loaded_contracts
    else:
        if contracts_by_rel is None:
            raise ValueError(
                "contracts_by_rel is required when passing a parquet_paths_by_rel mapping."
            )
        pq_map = parquets_or_data_dir
        contract_map = contracts_by_rel

    known_table_paths = [Path(p) for p in pq_map.values()]
    structural_errors: dict[str, list[str]] = {}
    for rel_str in sorted(set(pq_map) & set(contract_map)):
        table_path = Path(pq_map[rel_str])
        contract = contract_map[rel_str]
        extra_uks = tuple(resolved_extra_uks.get(rel_str, ()))
        errs = _rogue_partition_entries(table_path, known_table_paths=known_table_paths)
        files = _table_files(table_path)
        for file in files:
            pf = open_files.get(file) if open_files is not None else None
            file_errs = verify_parquet_structural_invariants(
                file,
                contract,
                pf=pf,
                extra_unique_keys=extra_uks,
            )
            if file != table_path:
                file_errs = [f"{file.name}: {e}" for e in file_errs]
            errs += file_errs
        # For partitioned tables, also verify cross-partition uniqueness on any unique key
        # that does not include the partition column.
        if table_path.is_dir() and len(files) > 1 and not errs:
            part_cols = {
                PARTITION_COLUMNS[k]
                for file in files
                for k in partition_values_for_path(file)
                if k in PARTITION_COLUMNS
            }
            all_uks = list(
                dict.fromkeys(
                    (*_extract_contract_unique_keys(contract), *extra_uks),
                )
            )
            for uk in all_uks:
                if uk and not (set(uk) & part_cols):
                    try:
                        chunks = [
                            (
                                open_files[f].read(columns=list(uk))
                                if open_files is not None and f in open_files
                                else pq.read_table(f, columns=list(uk))
                            )
                            for f in files
                        ]
                        combined = pa.concat_tables(chunks)
                        n_tot = int(combined.num_rows)
                        if n_tot > 1:
                            if len(uk) == 1:
                                n_uniq = int(pc.count_distinct(combined[uk[0]], mode="all").as_py())
                            else:
                                n_uniq = int(combined.group_by(list(uk)).aggregate([]).num_rows)
                            if n_tot > n_uniq:
                                errs.append(
                                    f"Duplicate cross-partition unique key rows on {list(uk)!r}: "
                                    f"{n_tot - n_uniq} duplicate row(s) across {len(files)} files."
                                )
                    except (pa.ArrowInvalid, OSError) as exc:
                        errs.append(
                            f"Cross-partition unique key check failed on {list(uk)!r}: {exc}"
                        )
        if errs:
            structural_errors[rel_str] = errs
    return structural_errors


def verify_catalog_odcs_parity(
    data_dir: Path,
    *,
    odcs_dir: Path | None = None,
    include_tiers: Collection[str] | None = None,
    check_structural: bool = True,
    strict_lineage: bool = False,
) -> dict[str, Any]:
    """Verify every catalog Parquet matches its emitted ODCS contract, concepts, graph, and PKs."""
    base = Path(data_dir).resolve()
    target_odcs = default_odcs_dir(base) if odcs_dir is None else Path(odcs_dir).resolve()
    manifest_path = target_odcs / "manifest.json"
    if not manifest_path.is_file():
        return {
            "ok": False,
            "verified_count": 0,
            "expected_parquet_count": 0,
            "missing_contracts": ["manifest.json"],
            "stale_contracts": [],
            "raw_violations": [],
            "parity_errors": {"manifest.json": [f"Missing ODCS catalog manifest: {manifest_path}"]},
            "concept_type_errors": [],
            "graph_topology_errors": [],
            "structural_errors": {},
            "structural_checked_count": 0,
            "structural_pk_checked_count": 0,
        }

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    tiers_to_check = (
        _normalize_manifest_tiers(include_tiers)
        if include_tiers is not None
        else _normalize_manifest_tiers(manifest.get("include_tiers") or VALID_MANIFEST_TIERS)
    )
    expected_parquets = {
        rel.as_posix(): pq_path
        for pq_path, rel, _rel_tier in _discover_catalog_parquets(base, active_tiers=tiers_to_check)
    }

    manifest_entries = manifest.get("contracts", [])
    by_rel: dict[str, Mapping[str, Any]] = {}
    seen_contract_rels: set[str] = set()
    raw_violations: list[str] = []
    parity_errors: dict[str, list[str]] = {}
    for entry in manifest_entries:
        rel_str = str(entry.get("parquet_rel_path") or "")
        c_rel_str = str(entry.get("contract_rel_path") or "")
        parts = Path(rel_str).parts
        if (parts and parts[0] == "raw") or (len(parts) >= 3 and "raw" in parts[1:-1]):
            raw_violations.append(rel_str)
        if rel_str in by_rel:
            parity_errors.setdefault("manifest.json", []).append(
                f"Duplicate parquet_rel_path in manifest.json: {rel_str!r}."
            )
            continue
        if c_rel_str in seen_contract_rels:
            parity_errors.setdefault("manifest.json", []).append(
                f"Duplicate contract_rel_path in manifest.json: {c_rel_str!r}."
            )
        seen_contract_rels.add(c_rel_str)
        by_rel[rel_str] = entry

    missing_contracts = sorted(set(expected_parquets) - set(by_rel))
    stale_contracts = sorted(set(by_rel) - set(expected_parquets))
    loaded_contracts: dict[str, Mapping[str, Any]] = {}
    contracts_by_contract_rel: dict[str, Mapping[str, Any]] = {}
    contract_rel_by_pq_rel: dict[str, str] = {}
    open_files: dict[Path, pq.ParquetFile] = {}
    known_table_paths = [expected_parquets[r] for r in by_rel if r in expected_parquets]
    verified_count = 0

    for rel_str in sorted(set(expected_parquets) & set(by_rel)):
        pq_path = expected_parquets[rel_str]
        entry = by_rel[rel_str]
        c_rel = str(entry.get("contract_rel_path") or "")
        c_path = target_odcs / c_rel
        if not c_path.is_file():
            parity_errors[rel_str] = [f"Missing ODCS contract JSON file: {c_rel}"]
            continue
        expected_c_sha = entry.get("contract_sha256")
        errs: list[str] = []
        if not isinstance(expected_c_sha, str) or not _DIGEST_SHA256_RE.fullmatch(expected_c_sha):
            errs.append(f"Manifest entry missing valid contract_sha256 for {c_rel}.")
        elif file_sha256(c_path) != expected_c_sha:
            errs.append(f"SHA-256 mismatch on contract {c_rel}: manifest does not match disk.")
        try:
            contract = json.loads(c_path.read_text(encoding="utf-8"))
        except ValueError as exc:
            parity_errors[rel_str] = [*errs, f"Malformed ODCS JSON ({exc})"]
            continue
        if not isinstance(contract, Mapping):
            parity_errors[rel_str] = [
                *errs,
                f"Malformed ODCS JSON: expected object, got {type(contract).__name__}",
            ]
            continue
        layer_val = entry.get("layer")
        if layer_val is not None and layer_val not in _VALID_CONTRACT_LAYERS:
            errs.append(f"Manifest entry has invalid DDK layer {layer_val!r}.")
        bad_machine_tags = [
            t
            for t in (contract.get("tags") or ())
            if isinstance(t, str)
            and any(
                t.startswith(p)
                for p in ("role:", "origin:", "tier:", "grain:", "visibility:", "layer:")
            )
        ]
        if bad_machine_tags:
            errs.append(f"ODCS contract tags contain forbidden machine tags: {bad_machine_tags!r}.")
        loaded_contracts[rel_str] = contract
        contracts_by_contract_rel[c_rel] = contract
        contract_rel_by_pq_rel[rel_str] = c_rel
        errs.extend(
            _verify_table(
                pq_path,
                contract,
                known_table_paths=known_table_paths,
                open_files=open_files,
            )
        )
        if pq_path.is_dir():
            raw_parts = entry.get("partitions")
            if not isinstance(raw_parts, list) or not raw_parts:
                errs.append("Partitioned table manifest entry missing non-empty 'partitions' list.")
            else:
                expected_part_by_rel: dict[str, Mapping[str, Any]] = {}
                for part in raw_parts:
                    if not isinstance(part, Mapping) or not part.get("parquet_rel_path"):
                        errs.append(
                            "Partitioned table manifest entry has malformed partition item."
                        )
                        continue
                    p_rel = str(part["parquet_rel_path"])
                    if p_rel in expected_part_by_rel:
                        errs.append(f"Duplicate partition parquet_rel_path in manifest: {p_rel!r}.")
                        continue
                    expected_part_by_rel[p_rel] = part
                actual_files_by_rel = {
                    f.relative_to(base).as_posix(): f for f in _table_files(pq_path)
                }
                missing_parts = sorted(set(expected_part_by_rel) - set(actual_files_by_rel))
                unlisted_parts = sorted(set(actual_files_by_rel) - set(expected_part_by_rel))
                if missing_parts:
                    errs.append(f"Missing partition file(s) listed in manifest: {missing_parts}")
                if unlisted_parts:
                    errs.append(f"Unlisted partition file(s) not in manifest: {unlisted_parts}")
                total_rows = 0
                for p_rel in sorted(set(expected_part_by_rel) & set(actual_files_by_rel)):
                    p_entry = expected_part_by_rel[p_rel]
                    p_file = actual_files_by_rel[p_rel]
                    exp_sha = p_entry.get("parquet_sha256")
                    if not isinstance(exp_sha, str) or not _DIGEST_SHA256_RE.fullmatch(exp_sha):
                        errs.append(f"{p_file.name}: manifest missing valid parquet_sha256.")
                    elif file_sha256(p_file) != exp_sha:
                        errs.append(
                            f"{p_file.name}: parquet_sha256 mismatch (file changed since emit)."
                        )
                    if p_entry.get("partition_values") != partition_values_for_path(p_file):
                        errs.append(
                            f"{p_file.name}: manifest partition_values "
                            f"{p_entry.get('partition_values')!r} != filename label "
                            f"{partition_values_for_path(p_file)!r}."
                        )
                    pf = open_files.get(p_file)
                    if pf is not None:
                        actual_rows = int(pf.metadata.num_rows)
                        total_rows += actual_rows
                        if p_entry.get("row_count") != actual_rows:
                            errs.append(
                                f"{p_file.name}: manifest row_count {p_entry.get('row_count')!r} "
                                f"!= actual {actual_rows}."
                            )
                if (
                    not missing_parts
                    and not unlisted_parts
                    and all(f in open_files for f in actual_files_by_rel.values())
                ):
                    if entry.get("row_count") != total_rows:
                        errs.append(
                            f"Manifest total row_count {entry.get('row_count')!r} != "
                            f"partition sum {total_rows}."
                        )
        else:
            if "partitions" in entry:
                errs.append("Single-file table manifest entry unexpectedly declares 'partitions'.")
            exp_sha = entry.get("parquet_sha256")
            if not isinstance(exp_sha, str) or not _DIGEST_SHA256_RE.fullmatch(exp_sha):
                errs.append("Manifest entry missing valid parquet_sha256.")
            elif file_sha256(pq_path) != exp_sha:
                errs.append("parquet_sha256 mismatch (file changed since emit).")
            pf = open_files.get(pq_path)
            if pf is not None:
                actual_rows = int(pf.metadata.num_rows)
                if entry.get("row_count") != actual_rows:
                    errs.append(
                        f"Manifest row_count {entry.get('row_count')!r} != actual {actual_rows}."
                    )
        if errs:
            parity_errors[rel_str] = errs
        else:
            verified_count += 1

    concept_type_errors = verify_concept_type_consistency(loaded_contracts)
    graph_topology_errors: list[str] = []
    ddk_proj_doc: Mapping[str, Any] | None = None
    odps_product_doc: Mapping[str, Any] | None = None
    odps_products_docs: dict[str, Mapping[str, Any]] | None = None
    ddk_rel = manifest.get("ddk_project_rel_path")
    if ddk_rel:
        ddk_path = target_odcs / str(ddk_rel)
        if not ddk_path.is_file():
            graph_topology_errors.append(f"Missing DDK project file: {ddk_rel}")
        else:
            try:
                ddk_proj = json.loads(ddk_path.read_text(encoding="utf-8"))
            except ValueError as exc:
                graph_topology_errors.append(f"Malformed project.ddk.json ({exc})")
            else:
                if not isinstance(ddk_proj, Mapping):
                    graph_topology_errors.append("Malformed project.ddk.json: expected object.")
                else:
                    ddk_proj_doc = ddk_proj
                    graph_topology_errors = verify_catalog_graph_topology(
                        contracts_by_contract_rel,
                        ddk_proj,
                        odcs_dir=target_odcs,
                    )

    odps_products_list = manifest.get("odps_products")
    if isinstance(odps_products_list, list) and odps_products_list:
        odps_products_docs = {}
        for p_item in odps_products_list:
            if not isinstance(p_item, Mapping):
                graph_topology_errors.append("Malformed entry in manifest.json odps_products.")
                continue
            p_alias = str(p_item.get("alias") or "")
            p_rel = str(p_item.get("path") or "")
            p_sha = p_item.get("sha256")
            p_path = target_odcs / p_rel
            if not p_alias or not p_rel or not p_path.is_file():
                graph_topology_errors.append(f"Missing ODPS product file: {p_rel!r}")
                continue
            if isinstance(p_sha, str) and file_sha256(p_path) != p_sha:
                graph_topology_errors.append(
                    f"SHA-256 mismatch on {p_rel}: manifest does not match file on disk."
                )
            try:
                p_doc = json.loads(p_path.read_text(encoding="utf-8"))
            except ValueError as exc:
                graph_topology_errors.append(f"Malformed {p_rel} ({exc})")
            else:
                if not isinstance(p_doc, Mapping):
                    graph_topology_errors.append(f"Malformed {p_rel}: expected object.")
                else:
                    odps_products_docs[p_alias] = p_doc
    else:
        odps_rel = manifest.get("odps_product_rel_path")
        if odps_rel:
            odps_path = target_odcs / str(odps_rel)
            if not odps_path.is_file():
                graph_topology_errors.append(f"Missing ODPS product file: {odps_rel}")
            else:
                try:
                    odps_doc = json.loads(odps_path.read_text(encoding="utf-8"))
                except ValueError as exc:
                    graph_topology_errors.append(f"Malformed product.odps.json ({exc})")
                else:
                    if not isinstance(odps_doc, Mapping):
                        graph_topology_errors.append(
                            "Malformed product.odps.json: expected object."
                        )
                    else:
                        odps_product_doc = odps_doc

    ext_links_rel = manifest.get("external_ddk_links_rel_path")
    if ext_links_rel:
        ext_path = target_odcs / str(ext_links_rel)
        if not ext_path.is_file():
            graph_topology_errors.append(f"Missing external DDK links file: {ext_links_rel}")
        else:
            expected_sha = manifest.get("external_ddk_links_sha256")
            if expected_sha and file_sha256(ext_path) != str(expected_sha):
                graph_topology_errors.append(
                    f"SHA-256 mismatch on {ext_links_rel}: manifest does not match file on disk."
                )

    lineage_rel = manifest.get("lineage_rel_path")
    if not isinstance(lineage_rel, str) or not lineage_rel.strip():
        graph_topology_errors.append("manifest.json missing required 'lineage_rel_path'.")
    else:
        lineage_path = target_odcs / lineage_rel
        expected_lsha = manifest.get("lineage_sha256")
        if not isinstance(expected_lsha, str) or not _DIGEST_SHA256_RE.fullmatch(expected_lsha):
            graph_topology_errors.append(
                "manifest.json missing or invalid required 'lineage_sha256'."
            )
        if not lineage_path.is_file():
            graph_topology_errors.append(f"Missing lineage sidecar file: {lineage_rel}")
        else:
            if (
                isinstance(expected_lsha, str)
                and _DIGEST_SHA256_RE.fullmatch(expected_lsha)
                and file_sha256(lineage_path) != expected_lsha
            ):
                graph_topology_errors.append(
                    f"SHA-256 mismatch on {lineage_rel}: manifest does not match file on disk."
                )
            try:
                lineage_doc = json.loads(lineage_path.read_text(encoding="utf-8"))
            except ValueError as exc:
                graph_topology_errors.append(f"Malformed {lineage_rel} ({exc})")
            else:
                if not isinstance(lineage_doc, Mapping):
                    graph_topology_errors.append(f"Malformed {lineage_rel}: expected object.")
                else:
                    # Ratchet: if manifest recorded a clean full-lineage state, reject any drift.
                    manifest_complete = manifest.get(
                        "dangling_local_lineage_ref_count"
                    ) == 0 and manifest.get("datasets_with_lineage_count") == manifest.get(
                        "datasets_requiring_lineage_count"
                    )
                    graph_topology_errors.extend(
                        verify_lineage_sidecar(
                            lineage_doc,
                            ddk_project=ddk_proj_doc,
                            odps_product=odps_product_doc,
                            odps_products=odps_products_docs,
                            require_complete_lineage=strict_lineage or manifest_complete,
                            allowed_optional_pairs=_registered_optional_local_pairs(),
                        )
                    )
                    # Reconcile manifest.json lineage summary counters against lineage.json.
                    actual_omitted = len(lineage_doc.get("omitted_optional_local_refs") or ())
                    manifest_omitted = manifest.get("omitted_optional_local_lineage_ref_count")
                    if manifest_omitted != actual_omitted:
                        graph_topology_errors.append(
                            "manifest.json omitted_optional_local_lineage_ref_count "
                            f"({manifest_omitted!r}) does not match {lineage_rel} "
                            f"omitted_optional_local_refs count ({actual_omitted})."
                        )
                    actual_dangling = len(lineage_doc.get("dangling_local_refs") or ())
                    manifest_dangling = manifest.get("dangling_local_lineage_ref_count")
                    if manifest_dangling != actual_dangling:
                        graph_topology_errors.append(
                            "manifest.json dangling_local_lineage_ref_count "
                            f"({manifest_dangling!r}) does not match {lineage_rel} "
                            f"dangling_local_refs count ({actual_dangling})."
                        )

    structural_errors: dict[str, list[str]] = {}
    structural_checked_count = 0
    structural_pk_checked_count = 0
    if check_structural and loaded_contracts:
        proj_uks_by_contract = _extract_project_unique_keys_by_contract_rel(ddk_proj_doc)
        extra_uks_by_rel = {
            rel_str: proj_uks_by_contract[c_rel]
            for rel_str, c_rel in contract_rel_by_pq_rel.items()
            if c_rel in proj_uks_by_contract
        }
        structural_checked_count = len(loaded_contracts)
        structural_pk_checked_count = sum(
            1 for contract in loaded_contracts.values() if _extract_contract_primary_key(contract)
        )
        structural_errors = verify_catalog_structural_invariants(
            expected_parquets,
            loaded_contracts,
            extra_unique_keys_by_rel=extra_uks_by_rel,
            open_files=open_files,
        )

    ok = (
        not missing_contracts
        and not stale_contracts
        and not raw_violations
        and not parity_errors
        and not concept_type_errors
        and not graph_topology_errors
        and not structural_errors
        and verified_count == len(expected_parquets)
    )
    return {
        "ok": ok,
        "verified_count": verified_count,
        "expected_parquet_count": len(expected_parquets),
        "missing_contracts": missing_contracts,
        "stale_contracts": stale_contracts,
        "raw_violations": raw_violations,
        "parity_errors": parity_errors,
        "concept_type_errors": concept_type_errors,
        "graph_topology_errors": graph_topology_errors,
        "structural_errors": structural_errors,
        "structural_checked_count": structural_checked_count,
        "structural_pk_checked_count": structural_pk_checked_count,
    }


def assert_catalog_odcs_parity(
    data_dir: Path,
    *,
    odcs_dir: Path | None = None,
    include_tiers: Collection[str] | None = None,
    check_structural: bool = True,
    strict_lineage: bool = False,
) -> dict[str, Any]:
    """Fail closed if catalog ODCS contracts drift from Parquet schemas, concepts, graph, or PKs."""
    report = verify_catalog_odcs_parity(
        data_dir,
        odcs_dir=odcs_dir,
        include_tiers=include_tiers,
        check_structural=check_structural,
        strict_lineage=strict_lineage,
    )
    if not report["ok"]:
        details: list[str] = []
        if report["raw_violations"]:
            details.append(f"raw_violations={report['raw_violations'][:5]}")
        if report["missing_contracts"]:
            details.append(f"missing_contracts={report['missing_contracts'][:5]}")
        if report["stale_contracts"]:
            details.append(f"stale_contracts={report['stale_contracts'][:5]}")
        if report["parity_errors"]:
            sample = list(report["parity_errors"].items())[:5]
            details.append(f"parity_errors={sample}")
        if report["concept_type_errors"]:
            details.append(f"concept_type_errors={report['concept_type_errors'][:5]}")
        if report["graph_topology_errors"]:
            details.append(f"graph_topology_errors={report['graph_topology_errors'][:5]}")
        if report.get("structural_errors"):
            s_sample = list(report["structural_errors"].items())[:5]
            details.append(f"structural_errors={s_sample}")
        raise ValueError("Catalog ODCS Arrow parity failure: " + "; ".join(details))
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            f"Emit or verify full-catalog ODCS {ODCS_API_VERSION} DataContracts, DDK definitions, "
            "and project.ddk.json with exact Arrow schema parity (skipping data/raw/**)."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Root EAVS data directory (default: resolve_data_dir()).",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Output directory for *.odcs.json contracts, definitions/, and project.ddk.json.",
    )
    parser.add_argument(
        "--tiers",
        nargs="+",
        choices=sorted(VALID_MANIFEST_TIERS),
        default=None,
        help=(
            "Manifest tiers to include (default: all 4 tiers when emitting; "
            "manifest include_tiers when --verify-only)."
        ),
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Verify existing emitted contracts against on-disk Parquets without rewriting.",
    )
    parser.add_argument(
        "--strict-lineage",
        action="store_true",
        help=(
            "Fail closed if lineage.json contains any dangling local refs or < 100%% coverage "
            "across {derived, application, evidence}."
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    base = (resolve_data_dir() if args.data_dir is None else Path(args.data_dir)).resolve()
    if args.verify_only:
        report = assert_catalog_odcs_parity(
            base,
            odcs_dir=args.out_dir,
            include_tiers=args.tiers,
            strict_lineage=args.strict_lineage,
        )
        logger.success(
            f"Verified {report['verified_count']} ODCS {ODCS_API_VERSION} contract(s) with 100% "
            f"Arrow parity and structural PK/null/nan gate clean "
            f"({report['structural_pk_checked_count']} PK table(s) checked)."
        )
        return
    emit_tiers = args.tiers if args.tiers is not None else sorted(VALID_MANIFEST_TIERS)
    emit_catalog_odcs_contracts(
        base,
        out_dir=args.out_dir,
        include_tiers=emit_tiers,
        strict_lineage=args.strict_lineage,
    )


if __name__ == "__main__":
    # Delegate through canonical module name so `DatasetSpec` never double-imports as `__main__`.
    if "companions.odcs" not in sys.modules:
        import companions.odcs as _canonical_odcs

        _canonical_odcs.main()
    else:
        sys.modules["companions.odcs"].main()
