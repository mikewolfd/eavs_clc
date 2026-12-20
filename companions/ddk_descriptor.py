"""Write the descriptor that ``ddk publish-external`` turns into the public catalog.

The Parquet files must already be public at ``<base-url>/data/<path>``. Each must be the very file
that the emitted catalog describes: before any HTTP I/O, local manifest, contract, lineage,
Parquet SHA-256, row-count, and partition-label invariants are preflighted; then public copies are
verified for matching size and strong ETag (single-part MD5, or ``If-Match`` streamed raw SHA-256
readback when R2/S3 returns a multipart ``hex-N`` ETag). Nothing is uploaded here.

Pass ``--public-only`` (or ``public_only=True``) to project the local 107-table workspace catalog
onto its curated 88-table public surface: internal tables are excluded from local Parquet hashing,
HTTP verification, ODPS domain product ports, identities, and relationships; multi-hop ``hidden+``
lineage paths are transitively contracted across hidden intermediates with Tarjan SCC acyclicity
verification; hidden ``external_upstream`` sources are propagated into downstream public tables'
``urn:ddk:publisher:discovery`` metadata; and pinned SpicyGov federation anchors are fail-closed
guarded.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from copy import deepcopy
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import re
import threading
import time
from types import MappingProxyType
from typing import Any

import httpx
from loguru import logger
import pyarrow as pa
import pyarrow.parquet as pq

from companions.odcs import (
    _VALID_CONTRACT_LAYERS,
    CLEAN_TOPICS,
    PARTITION_COLUMNS,
    default_odcs_dir,
    partition_values_for_path,
)
from eavs.config import resolve_data_dir
from eavs.io import file_sha256, write_text_atomic

PUBLIC_BASE_URL = "https://dad.spicygov.ai"
KEY_PREFIX = "data/"
USER_AGENT = "eavs-clc-ddk-descriptor/1.0"
PUBLISHER_DISCOVERY_EXT = "urn:ddk:publisher:discovery"
DEFAULT_HEADERS: Mapping[str, str] = MappingProxyType(
    {
        "User-Agent": USER_AGENT,
        "Accept-Encoding": "identity",
    }
)
DEFAULT_TIMEOUT = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=30.0)
_HASH_CHUNK_BYTES = 1024 * 1024
_MAX_HTTP_ATTEMPTS = 3
_RETRY_BACKOFF_SECONDS = 0.5
_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
_SINGLE_PART_ETAG_RE = re.compile(r"^[0-9a-f]{32}$")
_MULTIPART_ETAG_RE = re.compile(r"^[0-9a-f]{32}-[1-9]\d*$")
_DIGEST_SHA256_RE = re.compile(r"^[a-f0-9]{64}$")
_CALENDAR_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DOI_RE = re.compile(r"\b(?:doi:)?(10\.\d{4,9}/[-._;()/:A-Za-z0-9]+)", re.IGNORECASE)
_VALID_VISIBILITIES: frozenset[str] = frozenset({"public", "internal"})

# Pinned cross-catalog federation anchors depended on by SpicyGov (17 joins).
PINNED_FEDERATION_ANCHORS: frozenset[str] = frozenset(
    {
        "dim-state",
        "dim-county-2022",
        "dim-cd-119",
        "courtlistener-purcell-citations",
        "irs-990-election-grants-2021-2025",
        "irs-990-funder-filings-summary",
    }
)

_GUIDE_AUTHOR: Mapping[str, str] = MappingProxyType(
    {
        "name": "EAVS Civic Election Data Maintainers",
        "url": "https://github.com/mikewolfd/eavs_clc",
    }
)

# Eight "Start with a question" guides mapped 1-to-1 to the 8 analytical Marts.
_GUIDE_SPECS: tuple[Mapping[str, Any], ...] = (
    {
        "id": "guide-turnout-benchmarks",
        "title": "Voter Turnout, UOCAVA & Residual Votes",
        "question": (
            "How do official EAVS turnout, UOCAVA overseas ballots, same-day registration, "
            "and residual votes compare against VEP and certified presidential totals by state?"
        ),
        "summary": (
            "Start with Mart 1 for state-year turnout, UOCAVA, same-day registration, and "
            "residual-vote benchmarks anchored to UF Election Lab VEP, MIT EPI, FEC, and MEDSL."
        ),
        "primary_alias": "mart-1-turnout-residual-votes",
        "links": (
            (
                "mart-1-turnout-residual-votes",
                "Mart 1: Turnout & Residual Votes",
                "Primary state-year analytical mart combining EAVS, UOCAVA, SDR, "
                "VEP, EPI, and FEC.",
            ),
            (
                "timeseries",
                "Core EAVS Jurisdiction Timeseries",
                "Underlying 2004-2024 local election jurisdiction EAVS panel.",
            ),
            (
                "medsl-countypres-clean",
                "MIT MEDSL County Presidential Returns",
                "Certified county presidential vote totals (2000-2024).",
            ),
        ),
        "evidence": (
            (
                "U.S. EAC EAVS Datasets & Codebooks",
                "https://www.eac.gov/research-and-data/datasets-codebooks-and-surveys",
            ),
            (
                "University of Florida Election Lab",
                "https://election.lab.ufl.edu/",
            ),
        ),
    },
    {
        "id": "guide-mail-ballot-lifecycle",
        "title": "Mail Ballots, Curing & USPS Delivery Delays",
        "question": (
            "Where are mail ballots rejected, cured, or delayed in USPS transit, "
            "and how do postal hub restructurings affect delivery risk?"
        ),
        "summary": (
            "Start with Mart 2 for county-year mail ballot rejection, curing, and USPS service "
            "performance, paired with the 7-state administrative funnel and RTO exposure panels."
        ),
        "primary_alias": "mart-2-mail-rejection-lost-votes",
        "links": (
            (
                "mart-2-mail-rejection-lost-votes",
                "Mart 2: Mail Rejection & Lost Votes",
                "Primary county-year analytical mart for mail rejections, curing, and USPS delays.",
            ),
            (
                "mail-lifecycle-funnel-7state",
                "7-State Mail Ballot Lifecycle Funnel",
                "Administrative ballot request-to-count funnel across NC, NV, ME, GA, PA, FL, CA.",
            ),
            (
                "usps-spm-county-rollup",
                "USPS Service Performance County Rollup",
                "County-level USPS First-Class Mail on-time performance rollup.",
            ),
            (
                "usps-rto-county-exposure-2026",
                "USPS Regional Transportation Optimization Exposure",
                "County distance and exposure to 2025-2026 USPS 50-mile hub restructurings.",
            ),
        ),
        "evidence": (
            (
                "U.S. EAC EAVS Datasets & Codebooks",
                "https://www.eac.gov/research-and-data/datasets-codebooks-and-surveys",
            ),
            (
                "USPS Service Performance Measurement",
                "https://about.usps.com/what/performance/service-performance/",
            ),
        ),
    },
    {
        "id": "guide-list-maintenance-eric",
        "title": "Voter Roll Maintenance, Removals & ERIC Exits",
        "question": (
            "How do NVRA confirmation notices, A12e non-voting removals, ERIC membership changes, "
            "and statutory voting rules relate to expected voter churn?"
        ),
        "summary": (
            "Start with Mart 3 for county-year registration, confirmation-notice, removal, ERIC, "
            "and statutory policy indicators alongside empirical voter-churn anomaly scores."
        ),
        "primary_alias": "mart-3-list-maintenance-policy",
        "links": (
            (
                "mart-3-list-maintenance-policy",
                "Mart 3: List Maintenance & Policy",
                "Primary county-year analytical mart for NVRA confirmation notices, "
                "removals, and policy.",
            ),
            (
                "sentinel-churn-anomaly-scores",
                "Sentinel Voter Churn Anomaly Scores",
                "County-level list-maintenance churn diagnostics against empirical baselines.",
            ),
            (
                "law-in-force-master-panel",
                "State Election Law-in-Force Panel",
                "Time-varying statutory voting rules and registration policies by state and cycle.",
            ),
            (
                "eric-exit-multistate-panel-2009-2026",
                "ERIC Membership & Exit Multistate Panel",
                "State ERIC membership join/exit timelines and administrative "
                "list-maintenance panel.",
            ),
        ),
        "evidence": (
            (
                "Huber et al. (2021) Science Advances",
                "https://doi.org/10.1126/sciadv.abe4498",
            ),
            (
                "U.S. EAC EAVS Datasets & Codebooks",
                "https://www.eac.gov/research-and-data/datasets-codebooks-and-surveys",
            ),
        ),
    },
    {
        "id": "guide-polling-access-waits",
        "title": "Polling Place Access, Drop Boxes & Wait Times",
        "question": (
            "Which counties experienced polling-place consolidations, distance jumps, "
            "drop-box changes, or long Election Day wait times?"
        ),
        "summary": (
            "Start with Mart 4 for county-year polling-place shocks, drop-box coverage, and "
            "SPAE/CES voter-experience benchmarks with empirical wait-time kill-gate honesty."
        ),
        "primary_alias": "mart-4-polling-access-voter-exp",
        "links": (
            (
                "mart-4-polling-access-voter-exp",
                "Mart 4: Polling Access & Voter Experience",
                "Primary county-year analytical mart for polling-place access, "
                "drop boxes, and waits.",
            ),
            (
                "county-polling-shock-features",
                "County Polling-Place Shock Features",
                "Polling-place consolidation load spikes and travel-distance jump indicators.",
            ),
            (
                "polling-wait-times-mrp-county",
                "Polling Wait Times County Benchmarks",
                "State MRP wait-time benchmarks, shock flags, and cycle-scoped telemetry hooks.",
            ),
            (
                "chen-2016-county-wait-times",
                "Chen et al. (2020) Smartphone Wait-Time Benchmarks",
                "Observed 2016 county Election Day polling wait-time estimates "
                "from smartphone pings.",
            ),
        ),
        "evidence": (
            (
                "MIT Survey of the Performance of American Elections",
                "https://electionlab.mit.edu/research/projects/survey-performance-american-elections",
            ),
            (
                "MIT SPAE 2024 Harvard Dataverse",
                "https://doi.org/10.7910/DVN/GWBAP5",
            ),
        ),
    },
    {
        "id": "guide-voting-tech-audits",
        "title": "Voting Equipment, Poll Workers & Post-Election Audits",
        "question": (
            "Which states still use paperless DRE machines, face poll-worker recruitment "
            "shortages, or require binding risk-limiting audits?"
        ),
        "summary": (
            "Start with Mart 5 for state-year voting equipment deployment, poll-worker ratios, "
            "and statutory post-election audit and recount mandates."
        ),
        "primary_alias": "mart-5-tech-audits-certification",
        "links": (
            (
                "mart-5-tech-audits-certification",
                "Mart 5: Voting Tech, Audits & Certification",
                "Primary state-year analytical mart for equipment, poll workers, and audit laws.",
            ),
            (
                "verified-voting-2024",
                "Verified Voting 2024 Verifier",
                "Jurisdiction-level 2024 voting equipment inventory from Verified Voting.",
            ),
            (
                "verified-voting-dre-audit-2024-state",
                "Verified Voting 2024 DRE State Audit",
                "State-level audit comparing EAVS and Verified Voting paperless DRE counts.",
            ),
            (
                "verified-voting-audit-recount-laws",
                "Verified Voting Audit & Recount Laws",
                "State statutory post-election audit, RLA, and recount requirement matrix.",
            ),
        ),
        "evidence": (
            (
                "Verified Voting Verifier",
                "https://verifiedvoting.org/verifier/",
            ),
            (
                "U.S. EAC Certified Voting Systems",
                "https://www.eac.gov/voting-equipment/certified-voting-systems",
            ),
        ),
    },
    {
        "id": "guide-election-finance-vendors",
        "title": "Election Budgets, Vendor Contracts & Grants",
        "question": (
            "How much do counties spend per voter on election administration, what do they pay "
            "election-tech vendors, and where do philanthropic grants go?"
        ),
        "summary": (
            "Start with Mart 6 for harmonized county election budgets, segregated vendor cash "
            "versus contract ceilings, IRS Form 990 grants, local governance, and weather shocks."
        ),
        "primary_alias": "mart-6-governance-finance-shocks",
        "links": (
            (
                "mart-6-governance-finance-shocks",
                "Mart 6: Governance, Finance & Shocks",
                "Primary county-year analytical mart for election budgets, vendors, "
                "grants, and shocks.",
            ),
            (
                "county-election-budgets-harmonized",
                "Harmonized County Election Budgets",
                "Multi-source county election expenditures with COA scope and authority grades.",
            ),
            (
                "election-vendor-checkbooks",
                "Unified Election Vendor Checkbooks",
                "Canonical vendor disbursements and contract ceilings across state "
                "and county portals.",
            ),
            (
                "irs-990-election-grants-2021-2025",
                "IRS Form 990 Election Grants (2021-2025)",
                "Extracted Schedule I philanthropic election administration grants.",
            ),
        ),
        "evidence": (
            (
                "U.S. Census Annual Survey of State & Local Government Finances",
                "https://www.census.gov/programs-surveys/gov-finances.html",
            ),
            (
                "IRS Form 990 Series Downloads",
                "https://www.irs.gov/charities-non-profits/form-990-series-downloads",
            ),
        ),
    },
    {
        "id": "guide-equity-litigation",
        "title": "Voting Equity, Disability, Tribal Access & Litigation",
        "question": (
            "How do disability gaps, tribal land overlap, socioeconomic context, "
            "and Purcell or VRA litigation vary across U.S. counties?"
        ),
        "summary": (
            "Start with Mart 7 for county-year disability, tribal land, language-access, "
            "socioeconomic context, and Purcell election litigation indicators."
        ),
        "primary_alias": "mart-7-equity-disability-tribal-litigation",
        "links": (
            (
                "mart-7-equity-disability-tribal-litigation",
                "Mart 7: Equity, Disability, Tribal & Litigation",
                "Primary county-year analytical mart for voting equity, Section 203, "
                "and litigation.",
            ),
            (
                "purcell-litigation-cases",
                "Purcell Election Litigation Cases",
                "Structured docket panel of federal and state pre-election Purcell challenges.",
            ),
            (
                "courtlistener-purcell-citations",
                "CourtListener Purcell Citations",
                "CourtListener opinion and citation anchor table for election litigation.",
            ),
            (
                "vra-sec203",
                "VRA Section 203 Language Determinations",
                "Census Bureau Voting Rights Act Section 203 minority language determinations.",
            ),
        ),
        "evidence": (
            (
                "CourtListener Free Law Project",
                "https://www.courtlistener.com/",
            ),
            (
                "U.S. Census VRA Section 203 Determinations",
                "https://www.census.gov/programs-surveys/decennial-census/about/voting-rights/voting-rights-determination-file.html",
            ),
        ),
    },
    {
        "id": "guide-cd-precincts-cvr",
        "title": "Congressional District Rollups, Precincts & CVRs",
        "question": (
            "What are the sharp Manski bounds for election metrics by congressional district "
            "(CD118-CD120) using block-VAP weights and precinct crosswalks?"
        ),
        "summary": (
            "Start with Mart 8 for congressional district rollups with sharp Manski bounds, "
            "QA-gated 51-state precinct-to-block crosswalks, and cast-vote-record diagnostics."
        ),
        "primary_alias": "mart-8-cd-rollups-cvr-forensics",
        "links": (
            (
                "mart-8-cd-rollups-cvr-forensics",
                "Mart 8: CD Rollups & CVR Forensics",
                "Primary congressional-district analytical mart with Manski bounds "
                "and CVR forensics.",
            ),
            (
                "precinct-crosswalk-2024",
                "2024 Unified Precinct Crosswalk (51 States)",
                "2024 general-election precinct crosswalk with embedded state QA status.",
            ),
            (
                "precinct-block-weights-2024",
                "2024 Precinct-to-Census-Block Weights",
                "2020 Census block VAP/housing-unit weights linking 2024 precincts to CDs.",
            ),
            (
                "precinct-monotone-ei-diagnostics",
                "Precinct Ecological Inference Diagnostics",
                "Precinct-level monotone ecological inference diagnostic bounds.",
            ),
        ),
        "evidence": (
            (
                "Redistricting Data Hub",
                "https://redistrictingdatahub.org/",
            ),
            (
                "U.S. Census Redistricting Data Office",
                "https://www.census.gov/programs-surveys/decennial-census/about/rdo.html",
            ),
        ),
    },
)

# High-value scientific guardrails required in urn:ddk:publisher:discovery cautions.
_CURATED_CAUTIONS: Mapping[str, tuple[tuple[str, str], ...]] = MappingProxyType(
    {
        "polling-wait-times-mrp-county": (
            (
                "County MRP wait-time point estimates suppressed (mrp_point_estimates_killed=True)",
                (
                    "Blind 5-fold county-grouped cross-validation failed empirical kill gates "
                    "(weighted_spearman >= 0.60, ppi90_coverage >= 0.85). All county mrp_wait_* "
                    "point estimates are NULL; state-level MRP benchmarks (state_mrp_wait_*) and "
                    "descriptive consolidation/distance shock flags remain valid."
                ),
            ),
        ),
        "mart-4-polling-access-voter-exp": (
            (
                "County MRP wait-time point estimates suppressed (mrp_point_estimates_killed=True)",
                (
                    "Blind 5-fold county-grouped cross-validation failed empirical kill gates "
                    "(weighted_spearman >= 0.60, ppi90_coverage >= 0.85). All county mrp_wait_* "
                    "point estimates are NULL; state-level MRP benchmarks (state_mrp_wait_*), "
                    "state_* drop-box context columns, and descriptive shock flags remain valid."
                ),
            ),
        ),
        "mart-2-mail-rejection-lost-votes": (
            (
                "Mail rejection counts strictly understate total lost votes (Meredith et al. 2024)",
                (
                    "EAVS mail_rej_tot excludes unreturned, undelivered, and uncured ballots "
                    "(understating total lost votes by >=47%). USPS post-RTO 50-mile hub metrics "
                    "are gated to Year >= 2026; national late-risk model predictions remain NULL "
                    "while the LOSO kill gate is tripped. state_* curing columns are state-year "
                    "matched-coverage benchmarks repeated across counties."
                ),
            ),
        ),
        "mail-lifecycle-funnel-7state": (
            (
                "Mail rejection counts strictly understate total lost votes (Meredith et al. 2024)",
                (
                    "Administrative rejection counts exclude unreturned, undelivered, and uncured "
                    "ballots; interpret funnel stages jointly across request, return, "
                    "cure, and count."
                ),
            ),
        ),
        "mail-lifecycle-late-risk": (
            (
                "Mail rejection counts strictly understate total lost votes (Meredith et al. 2024)",
                (
                    "National late-risk model predictions remain NULL while the "
                    "leave-one-state-out (LOSO) empirical kill gate is tripped; "
                    "USPS post-RTO 50-mile hub metrics apply "
                    "only to Year >= 2026."
                ),
            ),
        ),
        "mail-lifecycle-birdie-disparities-k11": (
            (
                "Mail rejection counts strictly understate total lost votes (Meredith et al. 2024)",
                (
                    "Disparity estimates cover only observed administrative ballot lifecycle "
                    "stages with k >= 11 privacy suppression and exclude unreturned "
                    "or undelivered ballots."
                ),
            ),
        ),
        "mart-3-list-maintenance-policy": (
            (
                (
                    "A12e non-voting removals != A12d felony removals; "
                    "neutral list-maintenance framing required"
                ),
                (
                    "EAVS A12e (remov_novote) tracks NVRA Sec. 8(d) non-voting removals after "
                    "notice non-response, never A12d (felony convictions). Per Huber et al. "
                    "(2021), "
                    "removal rates reflect statutory notice/response friction and must not be "
                    "treated as a standalone list-cleanliness score. state_* confirmation-notice "
                    "columns are state-year benchmarks repeated across counties."
                ),
            ),
        ),
        "sentinel-churn-anomaly-scores": (
            (
                (
                    "A12e non-voting removals != A12d felony removals; "
                    "neutral list-maintenance framing required"
                ),
                (
                    "Sentinel churn scores measure statistical departure from historical NVRA "
                    "list-maintenance patterns and must not be interpreted as improper purging or "
                    "felony disenfranchisement."
                ),
            ),
        ),
        "sentinel-voter-churn-k11": (
            (
                (
                    "A12e non-voting removals != A12d felony removals; "
                    "neutral list-maintenance framing required"
                ),
                (
                    "Administrative voter-roll churn panels apply k >= 11 subgroup privacy "
                    "suppression and distinguish statutory non-voting removals from felony "
                    "or move removals."
                ),
            ),
        ),
        "mart-6-governance-finance-shocks": (
            (
                (
                    "Strict separation of COA scope grades, ALFIN macro denominators, "
                    "and vendor cash vs. contract ceilings"
                ),
                (
                    "Census ALFIN Code 89 is macro general-government context only (never "
                    "election-only spend). MI county_plus_muni_twp_total leaves "
                    "election_share_of_county_budget NULL to prevent government-tier mismatch. "
                    "Vendor cash disbursements are segregated from contract ceilings, Chicago BoEC "
                    "(1714000000) is separated from Suburban Cook, Liberty Vote rebrand flags are "
                    "gated to Year >= 2025, and 2020 IRS 990 grants overlap legacy CTCL totals."
                ),
            ),
        ),
        "county-election-budgets-harmonized": (
            (
                (
                    "Strict separation of COA scope grades, ALFIN macro denominators, "
                    "and vendor cash vs. contract ceilings"
                ),
                (
                    "Filter is_preferred_source == True for single-row county-year spend and check "
                    "coa_scope_grade, authority_coverage_tier, and is_headline_comparable before "
                    "cross-state comparisons; MI county_plus_muni_twp_total spans "
                    "county+muni tiers."
                ),
            ),
        ),
        "election-vendor-checkbooks": (
            (
                (
                    "Strict separation of COA scope grades, ALFIN macro denominators, "
                    "and vendor cash vs. contract ceilings"
                ),
                (
                    "Segregate award_or_paid_basis='cash_disbursement' from "
                    "'contract_ceiling_award', exclude multi-county NYC rows from single-county "
                    "rollups, separate Chicago BoEC (1714000000) from Suburban Cook, and gate "
                    "Liberty Vote rebrand flags to post-October 2025."
                ),
            ),
        ),
        "mart-7-equity-disability-tribal-litigation": (
            (
                "Ecological fallacy guard & Hur-Achen CPS raking required",
                (
                    "County demographic correlations cannot substitute for individual-level "
                    "disparities (Kuriwaki & McCartan 2026); anchor against self-reported race "
                    "states (AL, FL, LA, NC, SC, WA). CPS turnout metrics use Hur & Achen (2013) "
                    "VEP post-stratification raking."
                ),
            ),
        ),
        "mart-8-cd-rollups-cvr-forensics": (
            (
                (
                    "Sharp Manski bounds for split CDs; "
                    "QA honesty gate masks WARN_DRIFT & GATED states"
                ),
                (
                    "Congressional districts with exact_share < 0.50 report no-assumption Manski "
                    "[lower, upper] bounds with cd_metric_point_safe masked. Only qa_status == "
                    "'PASS' states enter certified precinct-spine aggregations; 5 WARN_DRIFT "
                    "states (IN, MI, NY, SD, UT) and 1 GATED state (AK) are masked honestly."
                ),
            ),
        ),
        "precinct-crosswalk-2024": (
            (
                (
                    "Sharp Manski bounds for split CDs; "
                    "QA honesty gate masks WARN_DRIFT & GATED states"
                ),
                (
                    "Filter qa_status == 'PASS' before downstream congressional-district rollups "
                    "(45 PASS states, 5 WARN_DRIFT [IN, MI, NY, SD, UT], 1 GATED [AK]). California "
                    "SVPREC polygons can share precinct_id_canonical across multiple raw precincts."
                ),
            ),
        ),
        "precinct-block-weights-2024": (
            (
                (
                    "Sharp Manski bounds for split CDs; "
                    "QA honesty gate masks WARN_DRIFT & GATED states"
                ),
                (
                    "Join against precinct_crosswalk_2024 filtered to qa_status == 'PASS'. Weight "
                    "rows link many-to-many with precinct_crosswalk_2024 due to California SVPREC "
                    "multi-precinct splits."
                ),
            ),
        ),
    }
)

_PUBLISHER_URL_HINTS: tuple[tuple[str, str], ...] = (
    ("EAC", "https://www.eac.gov/research-and-data/datasets-codebooks-and-surveys"),
    ("Election Assistance Commission", "https://www.eac.gov/"),
    ("Census", "https://www.census.gov/"),
    ("USPS", "https://about.usps.com/what/performance/service-performance/"),
    ("IRS", "https://www.irs.gov/charities-non-profits/form-990-series-downloads"),
    ("CourtListener", "https://www.courtlistener.com/"),
    ("Verified Voting", "https://verifiedvoting.org/verifier/"),
    ("Redistricting Data Hub", "https://redistrictingdatahub.org/"),
    ("RDH", "https://redistrictingdatahub.org/"),
    ("MIT Election Data", "https://electionlab.mit.edu/"),
    ("MIT SPAE", "https://doi.org/10.7910/DVN/GWBAP5"),
    ("MIT Elections Performance Index", "https://elections.mit.edu/"),
    ("MEDSL", "https://electionlab.mit.edu/data"),
    ("UF Election Lab", "https://election.lab.ufl.edu/"),
    ("FEC", "https://www.fec.gov/"),
    ("FVAP", "https://www.fvap.gov/"),
    ("FEMA", "https://www.fema.gov/about/openfema/data-sets"),
    ("OpenFEMA", "https://www.fema.gov/about/openfema/data-sets"),
    ("USDA", "https://www.ers.usda.gov/"),
    ("CDC", "https://www.atsdr.cdc.gov/placeandhealth/svi/"),
    ("LegiScan", "https://legiscan.com/"),
    ("SCOTUS", "https://www.supremecourt.gov/"),
    ("ALARM", "https://alarm-redist.org/"),
    ("Voteview", "https://voteview.com/"),
)


def _read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _truncate_text(value: str, max_len: int) -> str:
    clean = " ".join(value.split()).strip()
    if len(clean) <= max_len:
        return clean
    return clean[: max_len - 3].rstrip() + "..."


def _canonical_json_sha256(doc: Mapping[str, Any]) -> str:
    payload = json.dumps(doc, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _stream_hash_file(path: Path) -> tuple[int, str, str]:
    """Return ``(size_bytes, sha256_hex, md5_hex)`` via 1 MiB chunked reads."""
    sha = hashlib.sha256()
    md5 = hashlib.md5(usedforsecurity=False)
    size = 0
    with path.open("rb") as fh:
        while chunk := fh.read(_HASH_CHUNK_BYTES):
            size += len(chunk)
            sha.update(chunk)
            md5.update(chunk)
    return size, sha.hexdigest(), md5.hexdigest()


def _normalize_strong_etag(raw_etag: str | None) -> str | None:
    """Return normalized strong ETag token (lowercase for hex/multipart), or ``None`` if invalid."""
    if not isinstance(raw_etag, str):
        return None
    token = raw_etag.strip(" \t")
    if not token or token == "*" or token.startswith(("W/", "w/")):
        return None
    if token.startswith('"') and token.endswith('"'):
        token = token[1:-1]
    if not token:
        return None
    low = token.lower()
    if _SINGLE_PART_ETAG_RE.fullmatch(low) or _MULTIPART_ETAG_RE.fullmatch(low):
        return low
    return token


def _assert_dag_tarjan(
    pairs: set[tuple[str, str]],
    *,
    valid_nodes: frozenset[str],
) -> None:
    """Fail closed if any lineage edge has a dangling endpoint, self-loop, or Tarjan SCC cycle."""
    adj: dict[str, list[str]] = {}
    for u, v in sorted(pairs):
        if u not in valid_nodes or v not in valid_nodes:
            raise ValueError(
                f"Lineage edge {u!r} -> {v!r} references node outside catalog surface."
            )
        if u == v:
            raise ValueError(f"Lineage self-loop detected on dataset {u!r}.")
        adj.setdefault(u, []).append(v)

    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()

    for root in sorted(adj):
        if root in indices:
            continue
        call_stack: list[tuple[str, int]] = [(root, 0)]
        indices[root] = lowlink[root] = index_counter
        index_counter += 1
        stack.append(root)
        on_stack.add(root)

        while call_stack:
            node, nxt_idx = call_stack[-1]
            neighbors = adj.get(node, ())
            if nxt_idx < len(neighbors):
                call_stack[-1] = (node, nxt_idx + 1)
                w = neighbors[nxt_idx]
                if w not in indices:
                    indices[w] = lowlink[w] = index_counter
                    index_counter += 1
                    stack.append(w)
                    on_stack.add(w)
                    call_stack.append((w, 0))
                elif w in on_stack:
                    if indices[w] < lowlink[node]:
                        lowlink[node] = indices[w]
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    if lowlink[node] < lowlink[parent]:
                        lowlink[parent] = lowlink[node]
                if lowlink[node] == indices[node]:
                    scc: list[str] = []
                    while True:
                        member = stack.pop()
                        on_stack.remove(member)
                        scc.append(member)
                        if member == node:
                            break
                    if len(scc) > 1:
                        raise ValueError(f"Lineage cycle detected (Tarjan SCC): {sorted(scc)}")


def _project_public_lineage(
    lineage_doc: Mapping[str, Any],
    alias_by_id: Mapping[str, str],
    public_aliases: frozenset[str],
    hidden_aliases: frozenset[str],
) -> tuple[list[dict[str, str]], dict[str, list[tuple[str, str, str]]]]:
    """Contract ``u in public -> hidden+ -> v in public`` and propagate ``external_upstream``.

    Returns:
      - ``derivations``: sorted ``[{"upstream": u, "downstream": v}]`` (0 dangling edges, 0 cycles)
      - ``propagated_external``: ``{pub_alias: sorted[(src, upstream_origin, via_hidden)]}``
    """
    adj: dict[str, set[str]] = {}
    ext_by_alias: dict[str, set[tuple[str, str]]] = {}
    for edge in lineage_doc.get("edges") or ():
        to_id = edge.get("to_dataset_id")
        if to_id not in alias_by_id:
            raise ValueError(f"lineage.json edge targets unknown dataset_id {to_id!r}.")
        to_a = alias_by_id[to_id]
        kind = edge.get("from_kind")
        if kind == "local_dataset":
            from_id = edge.get("from_id")
            if from_id not in alias_by_id:
                continue
            adj.setdefault(alias_by_id[from_id], set()).add(to_a)
        elif kind == "external_upstream":
            src = str(edge.get("from_id") or "").strip()
            orig = str(edge.get("from_origin") or "third_party").strip()
            if src:
                ext_by_alias.setdefault(to_a, set()).add((src, orig))

    # 1. Direct public -> public edges (preferred over synthetic contracted duplicates).
    direct_pairs: set[tuple[str, str]] = {
        (u, v) for u in public_aliases for v in adj.get(u, ()) if v in public_aliases and u != v
    }

    # 2. Traverse hidden-only subgraphs to collect ALL reachable public descendants R_pub(h).
    def _reachable_public_from_hidden(start_h: str) -> set[str]:
        visited_h: set[str] = {start_h}
        stack: list[str] = [start_h]
        pub_targets: set[str] = set()
        while stack:
            curr = stack.pop()
            for nxt in adj.get(curr, ()):
                if nxt in public_aliases:
                    pub_targets.add(nxt)
                elif nxt in hidden_aliases and nxt not in visited_h:
                    visited_h.add(nxt)
                    stack.append(nxt)
        return pub_targets

    r_pub_by_hidden = {h: _reachable_public_from_hidden(h) for h in hidden_aliases}

    # 3. Contract u in public -> h in hidden ->* h' -> v in public (preferring direct edges).
    contracted_pairs: set[tuple[str, str]] = set()
    for u in public_aliases:
        for h in adj.get(u, ()):
            if h in hidden_aliases:
                for v in r_pub_by_hidden[h]:
                    if u != v and (u, v) not in direct_pairs:
                        contracted_pairs.add((u, v))

    # 4. Propagate external_upstream from hidden intermediates to reachable public descendants.
    propagated_ext: dict[str, set[tuple[str, str, str]]] = {}
    for h in sorted(hidden_aliases):
        h_exts = ext_by_alias.get(h)
        if not h_exts:
            continue
        for v in r_pub_by_hidden[h]:
            existing = ext_by_alias.get(v, set())
            for src, orig in h_exts:
                if (src, orig) not in existing:
                    propagated_ext.setdefault(v, set()).add((src, orig, h))

    # 5. Fail closed on Tarjan SCC cycles or dangling endpoints.
    final_pairs = direct_pairs | contracted_pairs
    _assert_dag_tarjan(final_pairs, valid_nodes=public_aliases)

    derivations = [{"upstream": u, "downstream": d} for u, d in sorted(final_pairs)]
    prop_sorted = {k: sorted(v) for k, v in sorted(propagated_ext.items())}
    return derivations, prop_sorted


def _scrub_hidden_contract_relationships(
    contract_doc: Mapping[str, Any],
    hidden_table_names: frozenset[str],
) -> tuple[dict[str, Any], str] | None:
    """Return ``(scrubbed_doc, sha256)`` if a contract links to any hidden table, else ``None``."""
    if not hidden_table_names:
        return None
    schema_list = contract_doc.get("schema")
    if not isinstance(schema_list, list) or not schema_list or not isinstance(schema_list[0], dict):
        return None
    rels = schema_list[0].get("relationships")
    if not isinstance(rels, list) or not rels:
        return None

    def _targets_hidden(rel: Any) -> bool:
        if not isinstance(rel, Mapping):
            return False
        raw_to = rel.get("to")
        refs = (
            [raw_to]
            if isinstance(raw_to, str)
            else list(raw_to)
            if isinstance(raw_to, list)
            else []
        )
        for ref in refs:
            if isinstance(ref, str) and "." in ref:
                target_table = ref.split(".", 1)[0].strip()
                if target_table in hidden_table_names:
                    return True
        return False

    kept = [r for r in rels if not _targets_hidden(r)]
    if len(kept) == len(rels):
        return None
    scrubbed = deepcopy(dict(contract_doc))
    if kept:
        scrubbed["schema"][0]["relationships"] = kept
    else:
        scrubbed["schema"][0].pop("relationships", None)
    return scrubbed, _canonical_json_sha256(scrubbed)


def _infer_publisher_url(name: str) -> str | None:
    for needle, url in _PUBLISHER_URL_HINTS:
        if needle.lower() in name.lower():
            return url
    return None


def _extract_custom_prop(doc: Mapping[str, Any], vendor: str, prop: str) -> Any:
    for item in doc.get("customProperties") or ():
        if (
            isinstance(item, Mapping)
            and item.get("vendor") == vendor
            and item.get("property") == prop
        ):
            return item.get("value")
    return None


def _infer_coverage(alias: str, table_name: str, entry: Mapping[str, Any]) -> dict[str, Any]:
    """Build schema-valid ``coverage`` (strict YYYY-MM-DD period + plain-English geography)."""
    if alias == "mart-8-cd-rollups-cvr-forensics":
        return {
            "period": {"start": "2020-01-01", "end": "2026-12-31"},
            "geography": "438 U.S. Congressional Districts (CD118, CD119, and CD120)",
        }
    if alias == "precinct-crosswalk-2024" or alias == "precinct-block-weights-2024":
        return {
            "period": {"start": "2024-01-01", "end": "2024-12-31"},
            "geography": (
                "50 U.S. states and District of Columbia "
                "(51 jurisdictions; 45 PASS, 5 WARN_DRIFT, 1 GATED)"
            ),
        }
    if alias == "precinct-2026-rdh":
        return {
            "period": {"start": "2026-01-01", "end": "2026-12-31"},
            "geography": (
                "Available 2026 U.S. state precinct boundaries from Redistricting Data Hub"
            ),
        }
    if alias in {"mart-1-turnout-residual-votes", "mart-5-tech-audits-certification"}:
        return {
            "period": {"start": "2004-01-01", "end": "2024-12-31"},
            "geography": (
                "50 U.S. states, District of Columbia, and 5 territories (state-year grain)"
            ),
        }
    if alias.startswith("mart-"):
        return {
            "period": {"start": "2004-01-01", "end": "2026-12-31"},
            "geography": (
                "50 U.S. states and District of Columbia county equivalents "
                "(2022+ Census / CT Planning Regions)"
            ),
        }
    if alias in {"dim-state", "policy-survey", "transparency-scorecard-state"} or "state" in alias:
        return {
            "period": {"start": "2004-01-01", "end": "2026-12-31"},
            "geography": "50 U.S. states, District of Columbia, and U.S. territories",
        }
    if "2026" in alias or "2026" in table_name:
        return {
            "period": {"start": "2025-01-01", "end": "2026-12-31"},
            "geography": "United States (2025-2026 election cycle coverage)",
        }
    if "2024" in alias or "2024" in table_name:
        return {
            "period": {"start": "2024-01-01", "end": "2024-12-31"},
            "geography": "United States (2024 federal election cycle coverage)",
        }
    if (
        "2022" in alias
        or "county" in alias
        or entry.get("product_alias") == "eavs-geographic-reference"
    ):
        return {
            "period": {"start": "2004-01-01", "end": "2026-12-31"},
            "geography": (
                "United States county and county-equivalent jurisdictions (Census 2020/2022+ FIPS)"
            ),
        }
    return {
        "period": {"start": "2004-01-01", "end": "2026-12-31"},
        "geography": (
            "United States election jurisdictions (50 states, DC, and territories where reported)"
        ),
    }


def _infer_update_frequency(alias: str, entry: Mapping[str, Any]) -> str:
    product_alias = str(entry.get("product_alias") or "")
    if alias.startswith("mart-") or product_alias == "eavs-core-administration":
        return "Biennial (post-federal general election)"
    if "usps-spm" in alias or "live" in alias:
        return "Quarterly"
    if any(
        tok in alias
        for tok in ("2016", "2018", "2020", "2022", "2024", "chen-", "mohr-", "ctcl-", "ferrer-")
    ):
        return "Static archive"
    if product_alias in {"eavs-finance-vendors", "eavs-laws-litigation", "eavs-voter-rolls-eric"}:
        return "Annual"
    return "Biennial (post-federal general election)"


def _build_publisher_discovery(
    *,
    selected_aliases: Sequence[str],
    datasets: Mapping[str, Mapping[str, Any]],
    entries: Mapping[str, Mapping[str, Any]],
    contracts_by_alias: Mapping[str, Mapping[str, Any]],
    effective_sha256_by_alias: Mapping[str, str],
    propagated_ext: Mapping[str, Sequence[tuple[str, str, str]]],
    project_version: str,
    reviewed_on: str,
) -> dict[str, Any]:
    """Build Ajv-strict ``urn:ddk:publisher:discovery`` extension (guides + per-dataset records)."""
    if not _CALENDAR_DATE_RE.fullmatch(reviewed_on):
        raise ValueError(f"reviewed_on must be YYYY-MM-DD calendar date; got {reviewed_on!r}.")

    selected_set = frozenset(selected_aliases)

    def _dataset_target(alias: str) -> dict[str, Any]:
        doc = contracts_by_alias[alias]
        schema_obj = doc["schema"][0]
        obj_name = str(schema_obj.get("id") or schema_obj.get("name"))
        return {
            "kind": "dataset",
            "datasetId": str(datasets[alias]["catalogId"]),
            "definition": {
                "contractId": str(doc["id"]),
                "version": str(doc["version"]),
                "object": obj_name,
                "sourceSha256": effective_sha256_by_alias[alias],
            },
        }

    # 1. Guides (only emit when primary Mart alias is in selected_set).
    guides: list[dict[str, Any]] = []
    for spec in _GUIDE_SPECS:
        if spec["primary_alias"] not in selected_set:
            continue
        links = [
            {
                "label": _truncate_text(label, 256),
                "purpose": _truncate_text(purpose, 4096),
                "target": _dataset_target(link_alias),
            }
            for link_alias, label, purpose in spec["links"]
            if link_alias in selected_set
        ]
        if not links:
            continue
        evidence = [
            {"label": _truncate_text(ev_label, 256), "url": ev_url}
            for ev_label, ev_url in spec["evidence"]
        ]
        guides.append(
            {
                "id": spec["id"],
                "title": _truncate_text(spec["title"], 256),
                "question": _truncate_text(spec["question"], 4096),
                "summary": _truncate_text(spec["summary"], 4096),
                "author": dict(_GUIDE_AUTHOR),
                "reviewedOn": reviewed_on,
                "links": links[:20],
                "evidence": evidence[:20],
            }
        )

    # 2. Per-dataset PublisherRecords (strictly for selected_aliases).
    records: list[dict[str, Any]] = []
    for alias in sorted(selected_aliases):
        dataset = datasets[alias]
        entry = entries[dataset["path"]]
        doc = contracts_by_alias[alias]
        table_name = str(entry["table_name"])

        record: dict[str, Any] = {
            "target": _dataset_target(alias),
        }

        # Topics (clean curated human topic tags).
        raw_topics = entry.get("topics") or ()
        topics = [
            {"id": str(tid), "label": CLEAN_TOPICS[str(tid)]}
            for tid in raw_topics
            if str(tid) in CLEAN_TOPICS
        ]
        if topics:
            record["topics"] = topics[:20]

        # Publishers (direct external_upstream + propagated hidden external_upstream).
        publishers: list[dict[str, str]] = []
        seen_pub_names: set[str] = set()
        original_identifier: str | None = None

        def _add_publisher(raw_name: str) -> None:
            nonlocal original_identifier
            clean_name = _truncate_text(raw_name, 256)
            if not clean_name:
                return
            if original_identifier is None:
                m_doi = _DOI_RE.search(raw_name)
                if m_doi:
                    original_identifier = f"doi:{m_doi.group(1)}"
            key = clean_name.lower()
            if key in seen_pub_names or len(publishers) >= 20:
                return
            seen_pub_names.add(key)
            pub_obj: dict[str, str] = {"name": clean_name}
            inferred_url = _infer_publisher_url(clean_name)
            if inferred_url:
                pub_obj["url"] = inferred_url
            publishers.append(pub_obj)

        derived_from = _extract_custom_prop(doc, "eavs", "derived_from") or ()
        if isinstance(derived_from, list):
            for ref in derived_from:
                if isinstance(ref, Mapping) and ref.get("kind") == "external_upstream":
                    _add_publisher(str(ref.get("source") or ""))

        prop_list = propagated_ext.get(alias) or ()
        for src, _orig, _via_hidden in prop_list:
            _add_publisher(src)

        if not publishers:
            _add_publisher("EAVS Civic Election Data Maintainers")
            publishers[0]["url"] = "https://github.com/mikewolfd/eavs_clc"

        record["publishers"] = publishers
        record["coverage"] = _infer_coverage(alias, table_name, entry)
        record["updateFrequency"] = _truncate_text(_infer_update_frequency(alias, entry), 256)

        # Citation.
        pub_summary = publishers[0]["name"]
        citation_text = (
            f"EAVS Civic Election Data Maintainers ({reviewed_on[:4]}). "
            f"{table_name} (eavs_clc v{project_version}). "
            f"Upstream source: {pub_summary}."
        )
        citation_obj: dict[str, str] = {"text": _truncate_text(citation_text, 4096)}
        if original_identifier:
            citation_obj["originalIdentifier"] = _truncate_text(original_identifier, 2048)
        record["citation"] = citation_obj

        # Cautions (curated high-value scientific guardrails + contract caveats).
        cautions: list[dict[str, str]] = []
        seen_caution_summaries: set[str] = set()

        def _add_caution(summary: str, details: str | None = None) -> None:
            clean_sum = _truncate_text(summary, 256)
            if not clean_sum or clean_sum.lower() in seen_caution_summaries or len(cautions) >= 20:
                return
            seen_caution_summaries.add(clean_sum.lower())
            item: dict[str, str] = {"summary": clean_sum}
            if details:
                clean_det = _truncate_text(details, 4096)
                if clean_det and clean_det != clean_sum:
                    item["details"] = clean_det
            cautions.append(item)

        for cur_sum, cur_det in _CURATED_CAUTIONS.get(alias, ()):
            _add_caution(cur_sum, cur_det)

        raw_caveats = _extract_custom_prop(doc, "eavs", "caveats") or ()
        if isinstance(raw_caveats, list):
            for cav in raw_caveats:
                if isinstance(cav, str) and cav.strip():
                    clean_cav = " ".join(cav.split()).strip()
                    if len(clean_cav) <= 256:
                        _add_caution(clean_cav)
                    else:
                        first_sentence = clean_cav.split(". ", 1)[0].rstrip(".")
                        _add_caution(
                            _truncate_text(first_sentence + ".", 256),
                            _truncate_text(clean_cav, 4096),
                        )

        if cautions:
            record["cautions"] = cautions

        # History notes for propagated hidden-intermediate external_upstream sources.
        if prop_list:
            history: list[dict[str, str]] = []
            for src, orig, via_hidden in prop_list[:20]:
                desc = (
                    f"Propagated upstream source '{src}' ({orig}) "
                    f"via local staging table '{via_hidden}'."
                )
                history.append({"kind": "note", "description": _truncate_text(desc, 4096)})
            record["history"] = history

        records.append(record)

    out: dict[str, Any] = {
        "schemaVersion": 1,
        "records": records,
    }
    if guides:
        out["guides"] = guides
    return out


def _head_with_retry(client: httpx.Client, path: str) -> httpx.Response:
    """Issue a bounded-retry ``HEAD`` request on transient ``429``/``5xx``/transport errors."""
    last_exc: Exception | None = None
    for attempt in range(1, _MAX_HTTP_ATTEMPTS + 1):
        try:
            response = client.head(path, headers={"Accept-Encoding": "identity"})
        except httpx.TransportError as exc:
            last_exc = exc
            if attempt == _MAX_HTTP_ATTEMPTS:
                raise
            time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
            continue
        if response.status_code in _RETRYABLE_STATUS_CODES and attempt < _MAX_HTTP_ATTEMPTS:
            time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
            continue
        response.raise_for_status()
        return response
    assert last_exc is not None  # pragma: no cover
    raise last_exc


def _verify_multipart_remote_sha256(
    client: httpx.Client,
    key: str,
    *,
    expected_size: int,
    expected_sha256: str,
    expected_etag: str,
    multipart_semaphore: threading.Semaphore,
) -> None:
    """Stream-verify raw public bytes with ``If-Match`` when R2/S3 returns a multipart ETag."""
    req_headers = {
        "If-Match": f'"{expected_etag}"',
        "Accept-Encoding": "identity",
    }
    with multipart_semaphore:
        for attempt in range(1, _MAX_HTTP_ATTEMPTS + 1):
            sha = hashlib.sha256()
            seen_bytes = 0
            try:
                with client.stream("GET", f"/{key}", headers=req_headers) as response:
                    if (
                        response.status_code in _RETRYABLE_STATUS_CODES
                        and attempt < _MAX_HTTP_ATTEMPTS
                    ):
                        time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
                        continue
                    response.raise_for_status()
                    content_encoding = (response.headers.get("content-encoding") or "").strip()
                    if content_encoding and content_encoding.lower() != "identity":
                        raise ValueError(
                            f"{key} multipart GET returned unexpected content-encoding "
                            f"{content_encoding!r}; expected identity."
                        )
                    get_len = response.headers.get("content-length")
                    if get_len is not None and get_len != str(expected_size):
                        raise ValueError(
                            f"{key} multipart GET content-length {get_len!r} != {expected_size}."
                        )
                    get_etag = _normalize_strong_etag(response.headers.get("etag"))
                    if get_etag != expected_etag:
                        raise ValueError(
                            f"{key} changed ETag between HEAD ({expected_etag!r}) and "
                            f"GET ({get_etag!r})."
                        )
                    chunks = (
                        response.iter_bytes(chunk_size=_HASH_CHUNK_BYTES)
                        if response.is_stream_consumed
                        else response.iter_raw()
                    )
                    for chunk in chunks:
                        seen_bytes += len(chunk)
                        if seen_bytes > expected_size:
                            raise ValueError(
                                f"{key} multipart public content mismatch: streamed bytes "
                                f"exceeded expected size={expected_size}."
                            )
                        sha.update(chunk)
            except httpx.TransportError:
                if attempt == _MAX_HTTP_ATTEMPTS:
                    raise
                time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
                continue

            actual_sha = sha.hexdigest()
            if seen_bytes != expected_size or actual_sha != expected_sha256:
                raise ValueError(
                    f"{key} multipart public content mismatch: got size={seen_bytes}, "
                    f"sha256={actual_sha} in public but size={expected_size}, "
                    f"sha256={expected_sha256} here."
                )
            return


def _load_odps_products(
    odcs_dir: Path,
    manifest: Mapping[str, Any],
    project: Mapping[str, Any],
) -> tuple[dict[str, dict[str, Any]] | None, dict[str, Any] | None]:
    """Load multi-product ``products/*.odps.json`` (or legacy single ``product.odps.json``)."""
    product_artifacts = {
        alias: art
        for alias, art in sorted(project.get("artifacts", {}).items())
        if isinstance(art, Mapping) and art.get("kind") == "product"
    }
    manifest_product_sha = {
        str(item["alias"]): str(item["sha256"])
        for item in (manifest.get("odps_products") or ())
        if isinstance(item, Mapping) and item.get("alias") and item.get("sha256")
    }

    if product_artifacts:
        loaded: dict[str, dict[str, Any]] = {}
        for p_alias, art in product_artifacts.items():
            p_rel = str(art.get("path") or "")
            p_path = odcs_dir / p_rel
            if not p_rel or not p_path.is_file():
                raise ValueError(f"ODPS product {p_alias!r} missing at {p_rel!r}.")
            expected_sha = manifest_product_sha.get(p_alias)
            if expected_sha is not None and file_sha256(p_path) != expected_sha:
                raise ValueError(
                    f"ODPS product {p_rel} changed or missing relative to manifest.json."
                )
            loaded[p_alias] = _read(p_path)
        return loaded, None

    legacy_path = odcs_dir / "product.odps.json"
    if legacy_path.is_file():
        return None, _read(legacy_path)
    raise ValueError("Neither multi-product ODPS artifacts nor legacy product.odps.json found.")


def _filter_odps_product_ports(
    product_doc: Mapping[str, Any],
    selected_aliases: frozenset[str],
    *,
    product_label: str,
) -> dict[str, Any]:
    """Filter ODPS ports to ``selected_aliases`` (fail closed if a product becomes empty)."""
    out = deepcopy(dict(product_doc))
    in_ports = [
        p
        for p in (out.get("inputPorts") or ())
        if isinstance(p, Mapping) and p.get("name") in selected_aliases
    ]
    out_ports = [
        p
        for p in (out.get("outputPorts") or ())
        if isinstance(p, Mapping) and p.get("name") in selected_aliases
    ]
    if in_ports:
        out["inputPorts"] = in_ports
    else:
        out.pop("inputPorts", None)
    if out_ports:
        out["outputPorts"] = out_ports
    else:
        out.pop("outputPorts", None)
    if not in_ports and not out_ports:
        raise ValueError(
            f"ODPS product {product_label!r} has zero surviving ports after public projection."
        )
    return out


def _preflight_local_catalog(
    data_dir: Path,
    odcs_dir: Path,
    *,
    public_only: bool = False,
    require_federation_anchors: bool = True,
) -> dict[str, Any]:
    """Validate local manifest, contract, lineage, SHA-256, and Parquet invariants before HTTP."""
    manifest = _read(odcs_dir / "manifest.json")
    project = _read(odcs_dir / "project.ddk.json")
    products_map, legacy_product = _load_odps_products(odcs_dir, manifest, project)

    lineage_rel = str(manifest.get("lineage_rel_path") or "lineage.json")
    lineage_path = odcs_dir / lineage_rel
    expected_lineage_sha = manifest.get("lineage_sha256")
    if not isinstance(expected_lineage_sha, str) or not _DIGEST_SHA256_RE.fullmatch(
        expected_lineage_sha
    ):
        raise ValueError("manifest.json missing valid lineage_sha256.")
    if not lineage_path.is_file() or file_sha256(lineage_path) != expected_lineage_sha:
        raise ValueError(f"{lineage_rel} changed or missing relative to manifest.json.")
    lineage_doc = _read(lineage_path)

    entries: dict[str, Mapping[str, Any]] = {}
    contracts_by_path: dict[str, dict[str, Any]] = {}
    seen_pq_rels: set[str] = set()
    for entry in manifest["contracts"]:
        c_rel = str(entry.get("contract_rel_path") or "")
        p_rel = str(entry.get("parquet_rel_path") or "")
        if not c_rel or not p_rel:
            raise ValueError("manifest.json contains an entry missing contract/parquet rel path.")
        if c_rel in entries:
            raise ValueError(f"Duplicate contract_rel_path in manifest.json: {c_rel!r}.")
        if p_rel in seen_pq_rels:
            raise ValueError(f"Duplicate parquet_rel_path in manifest.json: {p_rel!r}.")
        seen_pq_rels.add(p_rel)
        vis = entry.get("visibility", "public")
        if vis not in _VALID_VISIBILITIES:
            raise ValueError(
                f"Manifest entry {entry.get('table_name')!r} has invalid visibility {vis!r}."
            )
        layer = entry.get("layer")
        if layer is not None and layer not in _VALID_CONTRACT_LAYERS:
            raise ValueError(
                f"Manifest entry {entry.get('table_name')!r} has invalid layer {layer!r} "
                f"(valid: {sorted(_VALID_CONTRACT_LAYERS)})."
            )
        c_path = odcs_dir / c_rel
        expected_c_sha = entry.get("contract_sha256")
        if (
            not c_path.is_file()
            or not isinstance(expected_c_sha, str)
            or file_sha256(c_path) != expected_c_sha
        ):
            raise ValueError(f"Contract {c_rel} changed or missing relative to manifest.json.")
        entries[c_rel] = entry
        contracts_by_path[c_rel] = _read(c_path)

    datasets = {a: v for a, v in project["artifacts"].items() if v.get("kind") == "dataset"}
    dataset_contract_paths = {str(v["path"]) for v in datasets.values()}
    if len(dataset_contract_paths) != len(datasets) or dataset_contract_paths != set(entries):
        missing_in_proj = sorted(set(entries) - dataset_contract_paths)
        extra_in_proj = sorted(dataset_contract_paths - set(entries))
        raise ValueError(
            "manifest.json contracts and project.ddk.json dataset artifacts are not 1-to-1 "
            f"(missing_in_project={missing_in_proj[:5]}, extra_in_project={extra_in_proj[:5]})."
        )

    public_aliases = frozenset(
        alias
        for alias, ds in datasets.items()
        if entries[ds["path"]].get("visibility", "public") == "public"
    )
    hidden_aliases = frozenset(datasets) - public_aliases

    if public_only:
        if not public_aliases:
            raise ValueError("Public projection resulted in 0 public tables.")
        if require_federation_anchors:
            missing_anchors = sorted(PINNED_FEDERATION_ANCHORS - public_aliases)
            if missing_anchors:
                raise ValueError(
                    "Public projection would drop pinned SpicyGov federation anchor(s): "
                    f"{missing_anchors}"
                )
        selected_aliases = public_aliases
    else:
        selected_aliases = frozenset(datasets)

    alias_by_id = {entries[v["path"]]["dataset_id"]: a for a, v in datasets.items()}
    if public_only:
        derivations, propagated_ext = _project_public_lineage(
            lineage_doc, alias_by_id, public_aliases, hidden_aliases
        )
    else:
        lineage_pairs: set[tuple[str, str]] = set()
        for edge in lineage_doc.get("edges") or ():
            from_id = edge.get("from_id")
            to_id = edge.get("to_dataset_id")
            if from_id not in alias_by_id:
                continue
            if to_id not in alias_by_id:
                raise ValueError(
                    f"lineage.json edge {from_id!r} -> {to_id!r} targets unknown dataset_id."
                )
            lineage_pairs.add((alias_by_id[from_id], alias_by_id[to_id]))
        _assert_dag_tarjan(lineage_pairs, valid_nodes=selected_aliases)
        derivations = [{"upstream": u, "downstream": d} for u, d in sorted(lineage_pairs)]
        propagated_ext = {}

    # Filter ODPS products (always when public_only=True; preserve full otherwise).
    filtered_products: dict[str, dict[str, Any]] | None = None
    filtered_legacy_product: dict[str, Any] | None = None
    if products_map is not None:
        if public_only:
            filtered_products = {
                p_alias: _filter_odps_product_ports(p_doc, selected_aliases, product_label=p_alias)
                for p_alias, p_doc in sorted(products_map.items())
            }
        else:
            filtered_products = {
                p_alias: deepcopy(p_doc) for p_alias, p_doc in sorted(products_map.items())
            }
    elif legacy_product is not None:
        filtered_legacy_product = (
            _filter_odps_product_ports(
                legacy_product, selected_aliases, product_label="product.odps.json"
            )
            if public_only
            else deepcopy(legacy_product)
        )

    # Preflight ONLY selected tables' Parquet files (skipping hidden tables when public_only=True).
    preflight_files: list[tuple[Mapping[str, Any], int, str, str]] = []
    seen_member_rels: set[str] = set()
    for alias in sorted(selected_aliases):
        entry = entries[datasets[alias]["path"]]
        is_partitioned = "partitions" in entry
        if is_partitioned:
            parts = entry["partitions"]
            if not isinstance(parts, list) or not parts:
                raise ValueError(
                    f"Manifest entry {entry.get('table_name')!r} has empty 'partitions'."
                )
            table_files: Sequence[Mapping[str, Any]] = parts
        else:
            table_files = (entry,)

        expected_part_keys: list[str] | None = None
        for file in table_files:
            rel_path = str(file.get("parquet_rel_path") or "")
            if not rel_path or rel_path in seen_member_rels:
                raise ValueError(f"Duplicate or missing member parquet_rel_path: {rel_path!r}.")
            seen_member_rels.add(rel_path)
            key = KEY_PREFIX + rel_path
            local_path = data_dir / rel_path
            if not local_path.is_file():
                raise ValueError(f"{key} is missing locally at {local_path.name}.")
            size, local_sha256, local_md5 = _stream_hash_file(local_path)
            if local_sha256 != file.get("parquet_sha256"):
                raise ValueError(f"{key} changed after the catalog was emitted. Emit it again.")
            try:
                actual_rows = int(pq.read_metadata(local_path).num_rows)
            except (pa.ArrowInvalid, OSError) as exc:
                raise ValueError(f"{key} has unreadable Parquet metadata: {exc}") from exc
            if actual_rows != file.get("row_count"):
                raise ValueError(
                    f"{key} row_count mismatch: manifest={file.get('row_count')!r} "
                    f"vs local={actual_rows}."
                )
            raw_pvals = file.get("partition_values") or {}
            if is_partitioned:
                derived_pvals = partition_values_for_path(Path(rel_path))
                if raw_pvals != derived_pvals:
                    raise ValueError(
                        f"{key} partition_values {raw_pvals!r} != filename label {derived_pvals!r}."
                    )
                for part_key in raw_pvals:
                    if part_key not in PARTITION_COLUMNS:
                        raise ValueError(
                            f"{key} declares unknown partition key {part_key!r} "
                            f"(known: {sorted(PARTITION_COLUMNS)})."
                        )
            elif raw_pvals:
                raise ValueError(f"{key} is unpartitioned but declares partition_values.")
            pkeys_sorted = sorted(PARTITION_COLUMNS[k] for k in raw_pvals)
            if expected_part_keys is None:
                expected_part_keys = pkeys_sorted
            elif pkeys_sorted != expected_part_keys:
                raise ValueError(
                    f"Table {entry.get('table_name')!r} has inconsistent partition_keys across "
                    f"members: {pkeys_sorted} != {expected_part_keys}."
                )
            preflight_files.append((file, size, local_sha256, local_md5))

    return {
        "manifest": manifest,
        "project": project,
        "products": filtered_products,
        "legacy_product": filtered_legacy_product,
        "entries": entries,
        "contracts_by_path": contracts_by_path,
        "datasets": datasets,
        "selected_aliases": selected_aliases,
        "hidden_aliases": hidden_aliases,
        "preflight_files": preflight_files,
        "derivations": derivations,
        "propagated_ext": propagated_ext,
    }


def _checked_file(
    client: httpx.Client,
    file: Mapping[str, Any],
    *,
    size: int,
    local_sha256: str,
    local_md5: str,
    multipart_semaphore: threading.Semaphore,
) -> dict[str, Any]:
    """Return a file's public address and identity, after proving remote agrees with preflight."""
    key = KEY_PREFIX + file["parquet_rel_path"]
    response = _head_with_retry(client, f"/{key}")
    here = (str(size), f'"{local_md5}"')
    public_len = response.headers.get("content-length")
    raw_etag = response.headers.get("etag")
    public = (public_len, raw_etag)
    norm_etag = _normalize_strong_etag(raw_etag)
    if public_len != str(size) or norm_etag is None:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    if _SINGLE_PART_ETAG_RE.fullmatch(norm_etag):
        if norm_etag != local_md5:
            raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    elif _MULTIPART_ETAG_RE.fullmatch(norm_etag):
        _verify_multipart_remote_sha256(
            client,
            key,
            expected_size=size,
            expected_sha256=local_sha256,
            expected_etag=norm_etag,
            multipart_semaphore=multipart_semaphore,
        )
    else:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")

    labels = {PARTITION_COLUMNS[k]: v for k, v in (file.get("partition_values") or {}).items()}
    return {
        "remote_key": key,
        "sha256": file["parquet_sha256"],
        "size": size,
        "etag": norm_etag,
        "rows": file["row_count"],
        **({"partition_values": labels} if labels else {}),
    }


def build_descriptor(
    data_dir: Path,
    odcs_dir: Path,
    *,
    base_url: str,
    client: httpx.Client,
    public_only: bool = False,
    require_federation_anchors: bool = True,
    reviewed_on: str | None = None,
) -> dict[str, Any]:
    """Describe selected tables of an emitted catalog with files, links, lineage, and discovery."""
    pf = _preflight_local_catalog(
        data_dir,
        odcs_dir,
        public_only=public_only,
        require_federation_anchors=require_federation_anchors,
    )
    project: dict[str, Any] = pf["project"]
    products_map: dict[str, dict[str, Any]] | None = pf["products"]
    legacy_product: dict[str, Any] | None = pf["legacy_product"]
    entries: dict[str, Mapping[str, Any]] = pf["entries"]
    contracts_by_path: dict[str, dict[str, Any]] = pf["contracts_by_path"]
    datasets: dict[str, Mapping[str, Any]] = pf["datasets"]
    selected_aliases: frozenset[str] = pf["selected_aliases"]
    hidden_aliases: frozenset[str] = pf["hidden_aliases"]
    preflight_files: list[tuple[Mapping[str, Any], int, str, str]] = pf["preflight_files"]
    derivations: list[dict[str, str]] = pf["derivations"]
    propagated_ext: dict[str, list[tuple[str, str, str]]] = pf["propagated_ext"]

    multipart_semaphore = threading.Semaphore(2)
    checked: dict[str, dict[str, Any]] = {}
    pool = ThreadPoolExecutor(max_workers=8)
    try:
        future_map: dict[Future[dict[str, Any]], str] = {
            pool.submit(
                _checked_file,
                client,
                file,
                size=size,
                local_sha256=local_sha256,
                local_md5=local_md5,
                multipart_semaphore=multipart_semaphore,
            ): str(file["parquet_rel_path"])
            for file, size, local_sha256, local_md5 in preflight_files
        }
        for fut in as_completed(future_map):
            rel_path = future_map[fut]
            checked[rel_path] = fut.result()
    except BaseException:
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    else:
        pool.shutdown(wait=True)

    hidden_table_names = (
        frozenset(str(entries[datasets[h]["path"]]["table_name"]) for h in hidden_aliases)
        if public_only
        else frozenset()
    )

    tables = []
    contracts_by_alias: dict[str, dict[str, Any]] = {}
    effective_sha256_by_alias: dict[str, str] = {}
    sorted_selected = sorted(selected_aliases)

    for alias in sorted_selected:
        dataset = datasets[alias]
        entry = entries[dataset["path"]]
        raw_members = entry["partitions"] if "partitions" in entry else (entry,)
        if not raw_members:
            raise ValueError(f"Table {alias!r} has no Parquet members in manifest.")
        members = [checked[f["parquet_rel_path"]] for f in raw_members]
        part_keys = sorted(members[0].get("partition_values", {}))
        for member in members[1:]:
            if sorted(member.get("partition_values", {})) != part_keys:
                raise ValueError(f"Table {alias!r} has inconsistent partition_keys across members.")

        raw_contract_doc = contracts_by_path[dataset["path"]]
        scrubbed = (
            _scrub_hidden_contract_relationships(raw_contract_doc, hidden_table_names)
            if public_only
            else None
        )
        if scrubbed is not None:
            scrubbed_doc, scrubbed_sha = scrubbed
            contract_ref: Any = scrubbed_doc
            contracts_by_alias[alias] = scrubbed_doc
            effective_sha256_by_alias[alias] = scrubbed_sha
        else:
            contract_ref = str((odcs_dir / dataset["path"]).resolve())
            contracts_by_alias[alias] = raw_contract_doc
            effective_sha256_by_alias[alias] = str(entry["contract_sha256"])

        table_entry: dict[str, Any] = {
            "table_name": alias,
            "contract": contract_ref,
            "contract_object": entry["table_name"],
            "catalog_id": dataset["catalogId"],
            "members": members,
            "partition_keys": part_keys,
            **{k: dataset[k] for k in ("role", "origin", "model") if k in dataset},
        }
        if entry.get("layer") is not None:
            table_entry["layer"] = entry["layer"]
        if "series" in dataset:
            table_entry["series"] = deepcopy(dataset["series"])
        tables.append(table_entry)

    # Filter identities and relationships strictly to selected_aliases.
    raw_identities = project["catalog"].get("identities") or []
    identities = [i for i in raw_identities if i.get("dataset") in selected_aliases]

    raw_rels = project["catalog"].get("relationships") or []
    relationships = [
        r
        for r in raw_rels
        if r["source"]["dataset"] in selected_aliases and r["target"]["dataset"] in selected_aliases
    ]
    if public_only and hidden_aliases:
        pub_to_int = sum(
            1
            for r in raw_rels
            if r["source"]["dataset"] in selected_aliases
            and r["target"]["dataset"] in hidden_aliases
        )
        int_to_pub = sum(
            1
            for r in raw_rels
            if r["source"]["dataset"] in hidden_aliases
            and r["target"]["dataset"] in selected_aliases
        )
        int_to_int = sum(
            1
            for r in raw_rels
            if r["source"]["dataset"] in hidden_aliases and r["target"]["dataset"] in hidden_aliases
        )
        logger.info(
            f"Public projection retained {len(tables)} tables (excluded {len(hidden_aliases)} "
            f"internal), {len(relationships)} relationships (severed pub->int={pub_to_int}, "
            f"int->pub={int_to_pub}, int->int={int_to_int}), {len(derivations)} derivations, "
            f"and {sum(len(v) for v in propagated_ext.values())} propagated external upstreams."
        )

    eff_reviewed_on = reviewed_on or datetime.now(UTC).date().isoformat()
    publisher_discovery = _build_publisher_discovery(
        selected_aliases=sorted_selected,
        datasets=datasets,
        entries=entries,
        contracts_by_alias=contracts_by_alias,
        effective_sha256_by_alias=effective_sha256_by_alias,
        propagated_ext=propagated_ext,
        project_version=str(project["version"]),
        reviewed_on=eff_reviewed_on,
    )

    descriptor: dict[str, Any] = {
        "base_url": base_url,
        "catalog_id": project["catalog"]["id"],
        "project_id": project["id"],
        "version": project["version"],
        "authority": "urn:eavs-clc:authority",
        "audience": "public",
        "purpose": "public-release",
        "dataset": "eavs-clc",
        "tables": tables,
        **({"identities": identities} if identities else {}),
        "relationships": relationships,
        "derivations": derivations,
        "extensions": {
            PUBLISHER_DISCOVERY_EXT: publisher_discovery,
        },
    }
    if products_map is not None:
        descriptor["products"] = products_map
    elif legacy_product is not None:
        descriptor["product"] = legacy_product
    return descriptor


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, help="Default: resolve_data_dir().")
    parser.add_argument("--odcs-dir", type=Path, help="Default: the emitted catalog in data-dir.")
    parser.add_argument("--base-url", default=PUBLIC_BASE_URL)
    parser.add_argument(
        "--public-only",
        action="store_true",
        help=(
            "Project onto the curated public surface (exclude internal tables, "
            "contract hidden+ lineage, enforce federation anchors)."
        ),
    )
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    data_dir = (args.data_dir or resolve_data_dir()).resolve()
    odcs_dir = (args.odcs_dir or default_odcs_dir(data_dir)).resolve()
    with httpx.Client(
        base_url=args.base_url,
        headers=dict(DEFAULT_HEADERS),
        timeout=DEFAULT_TIMEOUT,
    ) as client:
        descriptor = build_descriptor(
            data_dir,
            odcs_dir,
            base_url=args.base_url,
            client=client,
            public_only=args.public_only,
        )
    write_text_atomic(json.dumps(descriptor, indent=2) + "\n", args.out, encoding="utf-8")
    logger.success(
        f"Described {len(descriptor['tables'])} tables and "
        f"{len(descriptor['relationships'])} links -> {args.out}"
    )


if __name__ == "__main__":
    main()
