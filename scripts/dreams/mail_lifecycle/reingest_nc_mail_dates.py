"""Stream-reingest NC S3 absentee ZIPs preserving ISO mail dates, UOCAVA flag, and k>=11 curves.

Strict privacy and disk guardrails:
1. Checks free disk headroom (>= 20 GiB) before downloading official NC S3 ZIP archives.
2. Streams ZIP archives into an ephemeral ``chmod 700`` staging directory and reads CSV rows
   directly from the compressed ZIP stream without ever writing uncompressed CSVs to disk.
3. Computes keyed HMAC-SHA256 ``voter_hmac`` via ``panel_hmac.py`` (using external ``.pepper.env``)
   strictly inside the private panel boundary, drops all names/addresses/raw IDs, converts exact
   age to ``age_band_5yr``, normalizes ``ballot_send_dt`` and ``ballot_rtn_dt`` to ISO
   ``YYYY-MM-DD``, and derives genuine ``uocava_flag`` from request/delivery/military/overseas
   fields.
4. Verifies exact column allowlist compliance (``ALLOWED_PANEL_COLUMNS``), non-shrink row counts,
   and >= 99.8% ``voter_hmac`` linkage against ``nc_voter_roll_panel.parquet`` BEFORE atomically
   swapping ``chmod 600`` ``nc_absentee_panel.parquet``.
5. Immediately shreds all temporary raw ZIPs in a ``finally`` block.
6. Emits zero-PII public county mail-arrival curves (``T-7 / T-3 / T-1 / T-0`` + late-arrival vs.
   signature/witness/envelope defect rates) and ``k >= 11`` primary + complementary suppressed
   race-disaggregated arrival aggregates under the target output directory, each verified via
   ``project_allowlist_columns``, ``assert_entity_grain_pii_clean``, ``verify_parquet_receipt``,
   and ODCS v3.2.0 Arrow parity.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
import csv
from datetime import date, datetime
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin.race_nc import (
    NC_ABSENTEE_2024G_URL,
    NC_ABSENTEE_2026G_URL,
    resolve_nc_county_fips,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import apply_arrow_schema, file_sha256

NC_SOURCES_DEFAULT: tuple[tuple[int, str, str, str], ...] = (
    (2024, "2024-11-05", "nc_absentee_2024g", NC_ABSENTEE_2024G_URL),
    (2026, "2026-11-03", "nc_absentee_2026g", NC_ABSENTEE_2026G_URL),
)

MIN_LINKAGE_RATE: float = 0.998
K_SUPPRESSION_THRESHOLD: int = 11

# Official USPS domestic state/territory postal abbreviations (excluding AE/AA/AP military APO/FPO)
_US_DOMESTIC_STATES: frozenset[str] = frozenset(
    {
        "AL",
        "AK",
        "AZ",
        "AR",
        "CA",
        "CO",
        "CT",
        "DE",
        "DC",
        "FL",
        "GA",
        "HI",
        "ID",
        "IL",
        "IN",
        "IA",
        "KS",
        "KY",
        "LA",
        "ME",
        "MD",
        "MA",
        "MI",
        "MN",
        "MS",
        "MO",
        "MT",
        "NE",
        "NV",
        "NH",
        "NJ",
        "NM",
        "NY",
        "NC",
        "ND",
        "OH",
        "OK",
        "OR",
        "PA",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VT",
        "VA",
        "WA",
        "WV",
        "WI",
        "WY",
        "PR",
        "VI",
        "GU",
        "AS",
        "MP",
    }
)
_MILITARY_STATE_CODES: frozenset[str] = frozenset({"AA", "AE", "AP"})
_UOCAVA_KEYWORDS: tuple[str, ...] = (
    "MILITARY",
    "OVERSEAS",
    "UOCAVA",
    "FPCA",
    "FWAB",
    "E-MAIL",
    "EMAIL",
    "ELECTRONIC",
    "PORTAL",
    "ONLINE",
    "FAX",
)
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_US_DATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")

MEREDITH_UNDERSTATEMENT_NOTE: str = (
    "Documented mail rejections understate true lost votes by mail (Meredith et al. 2024 found "
    ">=47% more lost votes than documented rejections in PA 2022); send_to_return_days includes "
    "voter home holding time and is not pure USPS transit lag."
)

PRIVATE_NC_PANEL_SCHEMA: pa.Schema = pa.schema(
    [
        ("voter_hmac", pa.string()),
        ("state_abbr", pa.string()),
        ("election_year", pa.int64()),
        ("snapshot_date", pa.string()),
        ("county_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct", pa.string()),
        ("age_band_5yr", pa.string()),
        ("race", pa.string()),
        ("ethnicity", pa.string()),
        ("gender", pa.string()),
        ("party", pa.string()),
        ("ballot_style", pa.string()),
        ("voting_method", pa.string()),
        ("ballot_status", pa.string()),
        ("status_reason", pa.string()),
        ("ballot_send_dt", pa.string()),
        ("ballot_rtn_dt", pa.string()),
        ("uocava_flag", pa.bool_()),
        ("provisional_flag", pa.bool_()),
        ("source_dataset_id", pa.string()),
    ]
)

NC_MAIL_ARRIVAL_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=False),
        pa.field("election_date", pa.string(), nullable=False),
        pa.field("State_Abbr", pa.string(), nullable=False),
        pa.field("county_fips_2022", pa.string(), nullable=False),
        pa.field("county_name", pa.string(), nullable=False),
        pa.field("mail_channel", pa.string(), nullable=False),
        pa.field("ballots_requested", pa.int64(), nullable=False),
        pa.field("ballots_sent", pa.int64(), nullable=False),
        pa.field("ballots_returned", pa.int64(), nullable=False),
        pa.field("ballots_accepted", pa.int64(), nullable=False),
        pa.field("ballots_cured", pa.int64(), nullable=False),
        pa.field("ballots_flagged_defect", pa.int64(), nullable=False),
        pa.field("ballots_rejected_total", pa.int64(), nullable=False),
        pa.field("rej_postal_late", pa.int64(), nullable=False),
        pa.field("rej_signature_mismatch", pa.int64(), nullable=False),
        pa.field("rej_signature_missing", pa.int64(), nullable=False),
        pa.field("rej_envelope_objective", pa.int64(), nullable=False),
        pa.field("rej_other_admin", pa.int64(), nullable=False),
        pa.field("ballots_undeliverable", pa.int64(), nullable=False),
        pa.field("ballots_spoiled_or_cancelled", pa.int64(), nullable=False),
        pa.field("ballots_substituted_in_person", pa.int64(), nullable=False),
        pa.field("returned_with_dates", pa.int64(), nullable=False),
        pa.field("arrived_le_t7", pa.int64(), nullable=False),
        pa.field("arrived_t6_to_t4", pa.int64(), nullable=False),
        pa.field("arrived_t3", pa.int64(), nullable=False),
        pa.field("arrived_t2", pa.int64(), nullable=False),
        pa.field("arrived_t1", pa.int64(), nullable=False),
        pa.field("arrived_t0", pa.int64(), nullable=False),
        pa.field("arrived_post_eday", pa.int64(), nullable=False),
        pa.field("share_arrived_by_t7", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t3", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t1", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t0", pa.float64(), nullable=True),
        pa.field("share_arrived_post_eday", pa.float64(), nullable=True),
        pa.field("median_send_to_return_days", pa.float64(), nullable=True),
        pa.field("p90_send_to_return_days", pa.float64(), nullable=True),
        pa.field("late_rejection_rate", pa.float64(), nullable=True),
        pa.field("signature_witness_defect_rate", pa.float64(), nullable=True),
        pa.field("envelope_defect_rate", pa.float64(), nullable=True),
        pa.field("understatement_caveat", pa.string(), nullable=False),
    ]
)

NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=False),
        pa.field("election_date", pa.string(), nullable=False),
        pa.field("State_Abbr", pa.string(), nullable=False),
        pa.field("county_fips_2022", pa.string(), nullable=False),
        pa.field("county_name", pa.string(), nullable=False),
        pa.field("mail_channel", pa.string(), nullable=False),
        pa.field("race", pa.string(), nullable=False),
        pa.field("ethnicity", pa.string(), nullable=False),
        pa.field("race_taxonomy_vintage", pa.string(), nullable=False),
        pa.field("k_suppressed", pa.bool_(), nullable=False),
        pa.field("suppression_kind", pa.string(), nullable=False),
        pa.field("ballots_sent", pa.int64(), nullable=True),
        pa.field("ballots_returned", pa.int64(), nullable=True),
        pa.field("ballots_accepted", pa.int64(), nullable=True),
        pa.field("ballots_cured", pa.int64(), nullable=True),
        pa.field("ballots_rejected_total", pa.int64(), nullable=True),
        pa.field("rej_postal_late", pa.int64(), nullable=True),
        pa.field("rej_signature_witness_envelope", pa.int64(), nullable=True),
        pa.field("share_arrived_by_t7", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t3", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t1", pa.float64(), nullable=True),
        pa.field("share_arrived_by_t0", pa.float64(), nullable=True),
        pa.field("late_rejection_rate", pa.float64(), nullable=True),
        pa.field("signature_witness_defect_rate", pa.float64(), nullable=True),
    ]
)

NC_MAIL_COUNTY_SPEC = DatasetSpec(
    dataset_id="d4_nc_mail_arrival_county_agg",
    table_name="nc_mail_arrival_county_agg",
    tier="C",
    origin="rule",
    entity_grain="voter_aggregate",
    primary_key=("Year", "county_fips_2022", "mail_channel"),
    relationships=(
        RelationshipSpec(
            from_columns=("county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            description="Foreign key to dim_county_2022 covering all 100 North Carolina counties.",
        ),
    ),
    concept_tags={
        "ballots_rejected_total": "mail-rejection-count",
    },
    caveats=(
        MEREDITH_UNDERSTATEMENT_NOTE,
        "Filtered strictly to NC mail absentee records (excluding Early Voting / One-Stop), "
        "separating domestic_mail from uocava_mail.",
    ),
    description=(
        "Zero-PII North Carolina county-level mail ballot arrival curves (T-7/T-3/T-1/T-0) and "
        "separated postal-lateness vs. witness/signature/envelope defect rates."
    ),
    physical_name="nc_mail_arrival_county_agg.parquet",
    tags=("mail_lifecycle", "north_carolina", "arrival_curves", "dream4"),
)

NC_MAIL_COUNTY_RACE_SPEC = DatasetSpec(
    dataset_id="d4_nc_mail_arrival_county_race_k11",
    table_name="nc_mail_arrival_county_race_k11",
    tier="C",
    origin="rule",
    entity_grain="voter_aggregate",
    primary_key=("Year", "county_fips_2022", "mail_channel", "race", "ethnicity"),
    relationships=(
        RelationshipSpec(
            from_columns=("county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            description="Foreign key to dim_county_2022 covering North Carolina counties.",
        ),
    ),
    concept_tags={
        "ballots_rejected_total": "mail-rejection-count",
        "race_taxonomy_vintage": "race-taxonomy-vintage",
    },
    caveats=(
        "Cells with 1 <= ballots_sent < 11 or 1 <= ballots_returned < 11 undergo primary k>=11 "
        "suppression plus within-stratum complementary suppression; tiny strata whose hidden sum "
        "is < 11 or <= suppressed row count collapse into a single ALL_SUPPRESSED rollover row. "
        "Individual sub-counts in [1, 10] and paired rates are also nulled on published rows.",
        MEREDITH_UNDERSTATEMENT_NOTE,
    ),
    description=(
        "k>=11 primary and complementary suppressed North Carolina county-by-race/ethnicity "
        "mail arrival curves and late-arrival vs. witness/envelope defect rates."
    ),
    physical_name="nc_mail_arrival_county_race_k11.parquet",
    tags=("mail_lifecycle", "north_carolina", "race_disparity", "k11_suppressed", "dream4"),
)


def parse_nc_iso_date(raw: str | None) -> str | None:
    """Normalize NC SBE ``MM/DD/YYYY`` or ISO ``YYYY-MM-DD`` dates strictly to ``YYYY-MM-DD``."""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or text.upper() in {"NA", "N/A", "NULL", "NONE", "00/00/0000"}:
        return None
    # Strip optional timestamp suffix (e.g., "10/25/2024 00:00:00")
    head = text.split(" ", 1)[0].strip()
    m_iso = _ISO_DATE_RE.match(head)
    if m_iso:
        try:
            dt = date(int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3)))
            return dt.isoformat()
        except ValueError:
            return None
    m_us = _US_DATE_RE.match(head)
    if m_us:
        try:
            dt = date(int(m_us.group(3)), int(m_us.group(1)), int(m_us.group(2)))
            return dt.isoformat()
        except ValueError:
            return None
    for fmt in ("%Y/%m/%d", "%m-%d-%Y", "%d-%b-%Y"):
        try:
            return datetime.strptime(head, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def classify_nc_uocava(
    ballot_req_type: str,
    ballot_req_delivery_type: str,
    *,
    ballot_mail_state: str = "",
    other_city_state_zip: str = "",
    ballot_rtn_status: str = "",
) -> bool:
    """Determine genuine NC UOCAVA (military/overseas) status from non-PII delivery fields."""
    req_u = (ballot_req_type or "").strip().upper()
    del_u = (ballot_req_delivery_type or "").strip().upper()
    st_u = (ballot_mail_state or "").strip().upper()
    other_u = (other_city_state_zip or "").strip().upper()
    rtn_u = (ballot_rtn_status or "").strip().upper()

    if req_u in {"EARLY VOTING", "ONE-STOP", "ONE STOP"}:
        return False

    combined = f"{req_u} | {del_u} | {rtn_u}"
    if any(tok in combined for tok in _UOCAVA_KEYWORDS):
        return True
    if st_u in _MILITARY_STATE_CODES:
        return True
    if st_u and len(st_u) == 2 and st_u.isalpha() and st_u not in _US_DOMESTIC_STATES:
        return True
    if any(tok in other_u for tok in ("APO ", "FPO ", "DPO ", " AE ", " AP ", " AA ")):
        return True
    return False


def classify_nc_ballot_outcome(ballot_rtn_status: str) -> str:
    """Map NC ``ballot_rtn_status`` into canonical mail lifecycle outcome categories."""
    st = (ballot_rtn_status or "").strip().upper()
    if not st or st in {"UNKNOWN", "PENDING", "NOT RETURNED"}:
        return "unreturned"
    if st == "ACCEPTED - CURED":
        return "accepted_cured"
    if st.startswith("ACCEPTED"):
        return "accepted"
    if "SPOILED-EV" in st or "SPOILED - EV" in st:
        return "substituted_in_person"
    if "RETURNED AFTER DEADLINE" in st or "AFTER DEADLINE" in st or "LATE" in st:
        return "rej_postal_late"
    if "SIGNATURE" in st and (
        "MISMATCH" in st or "NOT MATCH" in st or "INVALID" in st or "DIFFERENT" in st
    ):
        return "rej_signature_mismatch"
    if "SIGNATURE" in st and ("MISSING" in st or "NO " in st):
        return "rej_signature_missing"
    if any(
        tok in st
        for tok in (
            "WITNESS",
            "ASSISTANT",
            "ENVELOPE",
            "PHOTO ID",
            "NO ID",
            "ID NOT PROVIDED",
            "ID EXCEPTION",
            "NOTARIZ",
            "NOTARY",
            "AFFIDAVIT",
            "NO TIME FOR CURE",
            "CURABLE",
            "NONCOMPLIANT",
            "E-TRANSMISSION",
            "CONFLICT",
            "WRONG VOTER",
            "PENDING CURE",
            "INCOMPLETE",
        )
    ):
        return "rej_envelope_objective"
    if "UNDELIVERABLE" in st:
        return "undeliverable"
    if any(tok in st for tok in ("SPOILED", "CANCELLED", "CANCELED", "NOT VOTED", "DUPLICATE")):
        return "spoiled_or_cancelled"
    if any(
        tok in st
        for tok in (
            "DECEASED",
            "FELON",
            "MOVED",
            "INELIGIBLE",
            "FAILED VERIFICATION",
            "NOT REGISTERED",
            "REJECTED",
            "DISAPPROVED",
        )
    ):
        return "rej_other_admin"
    return "rej_other_admin"


def _load_panel_hmac_module(panel_dir: Path) -> Any:
    mod_path = Path(panel_dir) / "panel_hmac.py"
    if not mod_path.is_file():
        raise FileNotFoundError(f"Missing private panel HMAC helper: {mod_path}")
    spec = importlib.util.spec_from_file_location("private_panel_hmac", mod_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module spec from {mod_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _parse_age_int(raw: str | None) -> int | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        val = int(float(text))
    except ValueError:
        return None
    return val if 18 <= val <= 120 else None


def _open_zip_csv_stream(zf: zipfile.ZipFile, member: str) -> io.TextIOWrapper:
    with zf.open(member, "r") as probe:
        head = probe.read(65_536)
    if head.startswith((b"\xff\xfe", b"\xfe\xff")):
        enc = "utf-16"
    elif head.startswith(b"\xef\xbb\xbf"):
        enc = "utf-8-sig"
    else:
        try:
            head.decode("utf-8")
            enc = "utf-8"
        except UnicodeDecodeError:
            enc = "latin-1"
    return io.TextIOWrapper(zf.open(member, "r"), encoding=enc, errors="replace", newline="")


def _download_zip_to_secure_dir(url: str, dest: Path, *, timeout: float = 180.0) -> str:
    """Download NC S3 ZIP atomically into chmod-700 temp dir and return its SHA-256."""
    assert_disk_headroom(dest.parent, min_free_gib=MIN_FREE_DISK_GIB)
    tmp_path = dest.with_suffix(".zip.part")
    try:
        with (
            httpx.Client(
                headers={"User-Agent": DEFAULT_USER_AGENT},
                follow_redirects=True,
                timeout=timeout,
            ) as client,
            client.stream("GET", url) as resp,
        ):
            resp.raise_for_status()
            with tmp_path.open("wb") as out_fh:
                os.chmod(tmp_path, 0o600)
                for chunk in resp.iter_bytes(chunk_size=1_048_576):
                    out_fh.write(chunk)
        os.replace(tmp_path, dest)
        os.chmod(dest, 0o600)
        if not zipfile.is_zipfile(dest):
            raise ValueError(f"Downloaded file is not a valid ZIP archive: {dest.name}")
        return file_sha256(dest)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def apply_k11_primary_and_complementary_suppression(
    df: pd.DataFrame,
    *,
    stratum_cols: Sequence[str],
    primary_count_col: str,
    secondary_count_col: str | None = None,
    suppress_value_cols: Sequence[str],
    subcount_rate_pairs: Sequence[tuple[str, str | None]] = (),
    collapse_label_cols: Mapping[str, str] | None = None,
    threshold: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    """Apply strict k>=11 primary, complementary, rollover-collapse, and sub-count suppression.

    1. Primary suppression: nulls ``suppress_value_cols`` whenever ``1 <= primary_count < k`` or
       ``1 <= secondary_count < k``.
    2. Complementary suppression: if exactly one row in a stratum is primary-suppressed, also
       suppresses the smallest remaining positive row in that stratum.
    3. Rollover collapse: if a stratum's hidden sum across suppressed rows is ``< threshold`` OR
       ``<= n_suppressed`` (which would allow row count vs. county total to reveal exact ``= 1``
       counts), collapses all suppressed rows in that stratum into one rollover row (e.g.,
       ``race="ALL_SUPPRESSED"``).
    4. Cell-level sub-count suppression: on unsuppressed rows, nulls any individual sub-count in
       ``[1, threshold - 1]`` along with its paired rate column.
    """
    if df.empty:
        out = df.copy()
        out["k_suppressed"] = pd.Series([], dtype=pd.ArrowDtype(pa.bool_()))
        out["suppression_kind"] = pd.Series([], dtype=pd.ArrowDtype(pa.string()))
        out.attrs["collapsed_strata"] = 0
        return out

    out = df.copy().reset_index(drop=True)
    primary_flags: list[bool] = []
    for idx in range(len(out)):
        c1 = out.at[idx, primary_count_col]
        c1_i = int(c1) if pd.notna(c1) else 0
        hit = 0 < c1_i < threshold
        if not hit and secondary_count_col is not None:
            c2 = out.at[idx, secondary_count_col]
            c2_i = int(c2) if pd.notna(c2) else 0
            hit = 0 < c2_i < threshold
        primary_flags.append(hit)

    internal_kinds = ["primary" if f else "none" for f in primary_flags]

    grouped = out.groupby(list(stratum_cols), sort=False, dropna=False).indices
    for idxs in grouped.values():
        idx_list = list(idxs)
        sup_idxs = [i for i in idx_list if internal_kinds[i] == "primary"]
        if len(sup_idxs) == 1:
            candidates = [
                (
                    int(out.at[i, primary_count_col])
                    if pd.notna(out.at[i, primary_count_col])
                    else 0,
                    i,
                )
                for i in idx_list
                if internal_kinds[i] == "none"
                and (
                    (
                        pd.notna(out.at[i, primary_count_col])
                        and int(out.at[i, primary_count_col]) > 0
                    )
                    or (
                        secondary_count_col is not None
                        and pd.notna(out.at[i, secondary_count_col])
                        and int(out.at[i, secondary_count_col]) > 0
                    )
                )
            ]
            if candidates:
                candidates.sort(key=lambda pair: (pair[0], pair[1]))
                comp_idx = candidates[0][1]
                internal_kinds[comp_idx] = "complementary"

    # Rollover-collapse tiny suppressed strata so row count vs. county total cannot reveal count=1
    drop_indices: set[int] = set()
    rollover_rows: list[dict[str, Any]] = []
    if collapse_label_cols:
        for idxs in grouped.values():
            idx_list = list(idxs)
            sup_idxs = [i for i in idx_list if internal_kinds[i] != "none"]
            if not sup_idxs:
                continue
            hidden_sum = sum(
                int(out.at[i, primary_count_col])
                for i in sup_idxs
                if pd.notna(out.at[i, primary_count_col])
            )
            if hidden_sum < threshold or hidden_sum <= len(sup_idxs):
                template = out.loc[sup_idxs[0]].to_dict()
                for col, lbl in collapse_label_cols.items():
                    template[col] = lbl
                for col in suppress_value_cols:
                    if col in template:
                        template[col] = pd.NA
                template["k_suppressed"] = True
                # Emit opaque token so primary/complementary/collapsed stay indistinguishable.
                template["suppression_kind"] = "k11_suppressed"
                rollover_rows.append(template)
                drop_indices.update(sup_idxs)

    n_collapsed = len(rollover_rows)
    suppressed_mask = pd.Series([k != "none" for k in internal_kinds], index=out.index)
    for col in suppress_value_cols:
        if col in out.columns:
            out.loc[suppressed_mask, col] = pd.NA

    # Suppress individual small sub-counts (1 <= val < threshold) and paired rates on published rows
    for sub_col, rate_col in subcount_rate_pairs:
        if sub_col not in out.columns:
            continue
        vals = pd.to_numeric(out[sub_col], errors="coerce")
        small_sub = (~suppressed_mask) & vals.notna() & (vals > 0) & (vals < threshold)
        if small_sub.any():
            out.loc[small_sub, sub_col] = pd.NA
            if rate_col and rate_col in out.columns:
                out.loc[small_sub, rate_col] = pd.NA

    out["k_suppressed"] = suppressed_mask.astype(pd.ArrowDtype(pa.bool_()))
    # Emit strictly opaque public suppression_kind ("k11_suppressed" vs "none").
    out["suppression_kind"] = pd.Series(
        ["k11_suppressed" if k != "none" else "none" for k in internal_kinds],
        index=out.index,
        dtype=pd.ArrowDtype(pa.string()),
    )

    if drop_indices:
        keep_mask = ~out.index.isin(drop_indices)
        kept = out.loc[keep_mask].to_dict(orient="records")
        combined_rows = kept + rollover_rows
        out = pd.DataFrame(combined_rows, columns=out.columns)
    out = out.reset_index(drop=True)
    out.attrs["collapsed_strata"] = n_collapsed
    return out


class _MailArrivalAccumulator:
    """Streaming memory-bounded accumulator for NC mail-only county and race arrival curves."""

    def __init__(self) -> None:
        self.county_counts: dict[tuple[int, str, str, str, str], Counter[str]] = defaultdict(
            Counter
        )
        self.county_lags: dict[tuple[int, str, str, str, str], list[int]] = defaultdict(list)
        self.race_counts: dict[tuple[int, str, str, str, str, str, str], Counter[str]] = (
            defaultdict(Counter)
        )
        self.last_collapsed_strata: int = 0

    def add_mail_record(
        self,
        *,
        year: int,
        election_date_iso: str,
        county_fips: str,
        county_name: str,
        mail_channel: str,
        race: str,
        ethnicity: str,
        ballot_send_dt: str | None,
        ballot_rtn_dt: str | None,
        outcome: str,
        eday: date,
    ) -> None:
        ckey = (year, election_date_iso, county_fips, county_name, mail_channel)
        rkey = (year, election_date_iso, county_fips, county_name, mail_channel, race, ethnicity)
        cc = self.county_counts[ckey]
        rc = self.race_counts[rkey]

        cc["requested"] += 1
        rc["requested"] += 1
        if ballot_send_dt is not None or outcome != "unreturned":
            cc["sent"] += 1
            rc["sent"] += 1

        is_returned = outcome in {
            "accepted",
            "accepted_cured",
            "rej_postal_late",
            "rej_signature_mismatch",
            "rej_signature_missing",
            "rej_envelope_objective",
            "rej_other_admin",
        }
        if is_returned:
            cc["returned"] += 1
            rc["returned"] += 1
        if outcome in {"accepted", "accepted_cured"}:
            cc["accepted"] += 1
            rc["accepted"] += 1
        if outcome == "accepted_cured":
            cc["cured"] += 1
            cc["flagged_defect"] += 1
            rc["cured"] += 1
        elif outcome.startswith("rej_"):
            cc["rejected_total"] += 1
            cc[outcome] += 1
            cc["flagged_defect"] += 1
            rc["rejected_total"] += 1
            if outcome == "rej_postal_late":
                rc["rej_postal_late"] += 1
            elif outcome in {
                "rej_signature_mismatch",
                "rej_signature_missing",
                "rej_envelope_objective",
            }:
                rc["rej_sig_wit_env"] += 1
        elif outcome == "undeliverable":
            cc["undeliverable"] += 1
        elif outcome == "substituted_in_person":
            cc["substituted_in_person"] += 1
        elif outcome == "spoiled_or_cancelled":
            cc["spoiled_or_cancelled"] += 1

        if is_returned and ballot_rtn_dt is not None:
            try:
                rtn_d = date.fromisoformat(ballot_rtn_dt)
            except ValueError:
                rtn_d = None
            if rtn_d is not None:
                delta_days = (rtn_d - eday).days
                # Guard against raw county date-entry typos (e.g., 2224-01-10 or 2204-11-05)
                if abs(delta_days) > 180:
                    cc["date_typo_excluded"] += 1
                    return
                cc["returned_with_dates"] += 1
                rc["returned_with_dates"] += 1
                if delta_days <= -7:
                    cc["arrived_le_t7"] += 1
                    rc["arrived_le_t7"] += 1
                elif delta_days <= -4:
                    cc["arrived_t6_to_t4"] += 1
                    rc["arrived_t6_to_t4"] += 1
                elif delta_days == -3:
                    cc["arrived_t3"] += 1
                    rc["arrived_t3"] += 1
                elif delta_days == -2:
                    cc["arrived_t2"] += 1
                    rc["arrived_t2"] += 1
                elif delta_days == -1:
                    cc["arrived_t1"] += 1
                    rc["arrived_t1"] += 1
                elif delta_days == 0:
                    cc["arrived_t0"] += 1
                    rc["arrived_t0"] += 1
                else:
                    cc["arrived_post_eday"] += 1
                    rc["arrived_post_eday"] += 1

                if ballot_send_dt is not None:
                    try:
                        send_d = date.fromisoformat(ballot_send_dt)
                        lag = (rtn_d - send_d).days
                        if 0 <= lag <= 180:
                            self.county_lags[ckey].append(lag)
                    except ValueError:
                        pass

    def build_county_dataframe(self) -> pd.DataFrame:
        rows: list[dict[str, Any]] = []
        for ckey in sorted(self.county_counts):
            yr, edate, fips, cname, chan = ckey
            c = self.county_counts[ckey]
            rwd = int(c["returned_with_dates"])
            ret = int(c["returned"])
            t7 = int(c["arrived_le_t7"])
            t64 = int(c["arrived_t6_to_t4"])
            t3 = int(c["arrived_t3"])
            t2 = int(c["arrived_t2"])
            t1 = int(c["arrived_t1"])
            t0 = int(c["arrived_t0"])
            post = int(c["arrived_post_eday"])
            lags = self.county_lags.get(ckey, [])
            med_lag = float(np.median(lags)) if lags else None
            p90_lag = float(np.percentile(lags, 90)) if lags else None

            rej_late = int(c["rej_postal_late"])
            rej_sig_mm = int(c["rej_signature_mismatch"])
            rej_sig_ms = int(c["rej_signature_missing"])
            rej_env = int(c["rej_envelope_objective"])
            rej_oth = int(c["rej_other_admin"])

            rows.append(
                {
                    "Year": yr,
                    "election_date": edate,
                    "State_Abbr": "NC",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "mail_channel": chan,
                    "ballots_requested": int(c["requested"]),
                    "ballots_sent": int(c["sent"]),
                    "ballots_returned": ret,
                    "ballots_accepted": int(c["accepted"]),
                    "ballots_cured": int(c["cured"]),
                    "ballots_flagged_defect": int(c["flagged_defect"]),
                    "ballots_rejected_total": int(c["rejected_total"]),
                    "rej_postal_late": rej_late,
                    "rej_signature_mismatch": rej_sig_mm,
                    "rej_signature_missing": rej_sig_ms,
                    "rej_envelope_objective": rej_env,
                    "rej_other_admin": rej_oth,
                    "ballots_undeliverable": int(c["undeliverable"]),
                    "ballots_spoiled_or_cancelled": int(c["spoiled_or_cancelled"]),
                    "ballots_substituted_in_person": int(c["substituted_in_person"]),
                    "returned_with_dates": rwd,
                    "arrived_le_t7": t7,
                    "arrived_t6_to_t4": t64,
                    "arrived_t3": t3,
                    "arrived_t2": t2,
                    "arrived_t1": t1,
                    "arrived_t0": t0,
                    "arrived_post_eday": post,
                    "share_arrived_by_t7": round(t7 / rwd, 6) if rwd > 0 else None,
                    "share_arrived_by_t3": round((t7 + t64 + t3) / rwd, 6) if rwd > 0 else None,
                    "share_arrived_by_t1": (
                        round((t7 + t64 + t3 + t2 + t1) / rwd, 6) if rwd > 0 else None
                    ),
                    "share_arrived_by_t0": (
                        round((t7 + t64 + t3 + t2 + t1 + t0) / rwd, 6) if rwd > 0 else None
                    ),
                    "share_arrived_post_eday": round(post / rwd, 6) if rwd > 0 else None,
                    "median_send_to_return_days": round(med_lag, 3)
                    if med_lag is not None
                    else None,
                    "p90_send_to_return_days": round(p90_lag, 3) if p90_lag is not None else None,
                    "late_rejection_rate": round(rej_late / ret, 6) if ret > 0 else None,
                    "signature_witness_defect_rate": (
                        round((rej_sig_mm + rej_sig_ms + rej_env) / ret, 6) if ret > 0 else None
                    ),
                    "envelope_defect_rate": round(rej_env / ret, 6) if ret > 0 else None,
                    "understatement_caveat": MEREDITH_UNDERSTATEMENT_NOTE,
                }
            )
        df = pd.DataFrame(rows)
        df = project_allowlist_columns(
            df, [f.name for f in NC_MAIL_ARRIVAL_COUNTY_SCHEMA], strict=True
        )
        return apply_arrow_schema(df, NC_MAIL_ARRIVAL_COUNTY_SCHEMA)

    def build_county_race_k11_dataframe(self) -> pd.DataFrame:
        rows: list[dict[str, Any]] = []
        for rkey in sorted(self.race_counts):
            yr, edate, fips, cname, chan, race, eth = rkey
            c = self.race_counts[rkey]
            rwd = int(c["returned_with_dates"])
            ret = int(c["returned"])
            t7 = int(c["arrived_le_t7"])
            t64 = int(c["arrived_t6_to_t4"])
            t3 = int(c["arrived_t3"])
            t2 = int(c["arrived_t2"])
            t1 = int(c["arrived_t1"])
            t0 = int(c["arrived_t0"])
            rej_late = int(c["rej_postal_late"])
            rej_swe = int(c["rej_sig_wit_env"])
            rows.append(
                {
                    "Year": yr,
                    "election_date": edate,
                    "State_Abbr": "NC",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "mail_channel": chan,
                    "race": race,
                    "ethnicity": eth,
                    "race_taxonomy_vintage": "state_voter_file_legacy",
                    "ballots_sent": int(c["sent"]),
                    "ballots_returned": ret,
                    "ballots_accepted": int(c["accepted"]),
                    "ballots_cured": int(c["cured"]),
                    "ballots_rejected_total": int(c["rejected_total"]),
                    "rej_postal_late": rej_late,
                    "rej_signature_witness_envelope": rej_swe,
                    "share_arrived_by_t7": round(t7 / rwd, 6) if rwd > 0 else None,
                    "share_arrived_by_t3": round((t7 + t64 + t3) / rwd, 6) if rwd > 0 else None,
                    "share_arrived_by_t1": (
                        round((t7 + t64 + t3 + t2 + t1) / rwd, 6) if rwd > 0 else None
                    ),
                    "share_arrived_by_t0": (
                        round((t7 + t64 + t3 + t2 + t1 + t0) / rwd, 6) if rwd > 0 else None
                    ),
                    "late_rejection_rate": round(rej_late / ret, 6) if ret > 0 else None,
                    "signature_witness_defect_rate": round(rej_swe / ret, 6) if ret > 0 else None,
                }
            )
        raw_df = pd.DataFrame(rows)
        suppressed = apply_k11_primary_and_complementary_suppression(
            raw_df,
            stratum_cols=("Year", "county_fips_2022", "mail_channel"),
            primary_count_col="ballots_sent",
            secondary_count_col="ballots_returned",
            suppress_value_cols=(
                "ballots_sent",
                "ballots_returned",
                "ballots_accepted",
                "ballots_cured",
                "ballots_rejected_total",
                "rej_postal_late",
                "rej_signature_witness_envelope",
                "share_arrived_by_t7",
                "share_arrived_by_t3",
                "share_arrived_by_t1",
                "share_arrived_by_t0",
                "late_rejection_rate",
                "signature_witness_defect_rate",
            ),
            subcount_rate_pairs=(
                ("ballots_accepted", None),
                ("ballots_cured", None),
                ("ballots_rejected_total", None),
                ("rej_postal_late", "late_rejection_rate"),
                ("rej_signature_witness_envelope", "signature_witness_defect_rate"),
            ),
            collapse_label_cols={"race": "ALL_SUPPRESSED", "ethnicity": "ALL_SUPPRESSED"},
            threshold=K_SUPPRESSION_THRESHOLD,
        )
        n_collapsed = int(suppressed.attrs.get("collapsed_strata", 0))
        self.last_collapsed_strata = n_collapsed
        suppressed = suppressed.sort_values(
            ["Year", "county_fips_2022", "mail_channel", "race", "ethnicity"],
            kind="mergesort",
        ).reset_index(drop=True)
        suppressed = project_allowlist_columns(
            suppressed, [f.name for f in NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA], strict=True
        )
        typed = apply_arrow_schema(suppressed, NC_MAIL_ARRIVAL_COUNTY_RACE_K11_SCHEMA)
        typed.attrs["collapsed_strata"] = n_collapsed
        return typed


def stream_nc_absentee_source(
    src_path: Path,
    *,
    year: int,
    election_date_iso: str,
    source_dataset_id: str,
    pepper: bytes,
    hmac_fn: Any,
    age_band_fn: Any,
    writer: pq.ParquetWriter,
    accumulator: _MailArrivalAccumulator,
    batch_size: int = 100_000,
) -> dict[str, Any]:
    """Stream one NC absentee ZIP or CSV into the private Parquet writer and public accumulator."""
    eday = date.fromisoformat(election_date_iso)
    diag: dict[str, Any] = {
        "rows_written": 0,
        "mail_rows": 0,
        "uocava_rows": 0,
        "send_dt_non_null": 0,
        "rtn_dt_non_null": 0,
        "req_type_counts": Counter(),
        "delivery_type_counts": Counter(),
    }

    buf: dict[str, list[Any]] = {fld.name: [] for fld in PRIVATE_NC_PANEL_SCHEMA}

    def _flush() -> None:
        if not buf["voter_hmac"]:
            return
        arrays = [pa.array(buf[fld.name], type=fld.type) for fld in PRIVATE_NC_PANEL_SCHEMA]
        writer.write_table(pa.Table.from_arrays(arrays, schema=PRIVATE_NC_PANEL_SCHEMA))
        for lst in buf.values():
            lst.clear()

    def _consume_reader(reader: csv.DictReader[str]) -> None:
        if not reader.fieldnames:
            return
        fmap = {f.strip().lower(): f for f in reader.fieldnames if f is not None}

        def _g(row: Mapping[str, str], *keys: str) -> str:
            for k in keys:
                actual = fmap.get(k)
                if actual is not None:
                    v = row.get(actual)
                    if v is not None:
                        s = v.replace("\x00", "").strip()
                        if s:
                            return s
            return ""

        for raw_row in reader:
            fips, cname = resolve_nc_county_fips(_g(raw_row, "county_desc", "county_name"))
            if fips is None:
                continue
            raw_ncid = _g(raw_row, "ncid", "voter_reg_num")
            vhmac = hmac_fn("NC", raw_ncid, pepper=pepper)
            if not vhmac:
                continue

            req_type = (_g(raw_row, "ballot_req_type", "abs_request_type") or "UNKNOWN").upper()
            del_type = (_g(raw_row, "ballot_req_delivery_type") or "UNKNOWN").upper()
            rtn_status = (_g(raw_row, "ballot_rtn_status", "status") or "UNKNOWN").upper()
            veri_status = _g(raw_row, "mail_veri_status", "ballot_rtn_reason", "reason").upper()
            send_dt = parse_nc_iso_date(_g(raw_row, "ballot_send_dt"))
            rtn_dt = parse_nc_iso_date(_g(raw_row, "ballot_rtn_dt"))
            elec_dt_parsed = parse_nc_iso_date(_g(raw_row, "election_dt")) or election_date_iso
            race = (_g(raw_row, "race", "race_desc") or "UNDESIGNATED").upper()
            eth = (_g(raw_row, "ethnicity", "ethnicity_desc") or "UNDESIGNATED").upper()
            gender = (_g(raw_row, "gender", "gender_code") or "U").upper()
            party = (_g(raw_row, "voter_party_code", "party_cd") or "UNA").upper()
            precinct = _g(raw_row, "precinct_desc", "precinct") or None
            age_band = age_band_fn(_parse_age_int(_g(raw_row, "age", "voter_age")))
            uocava = classify_nc_uocava(
                req_type,
                del_type,
                ballot_mail_state=_g(raw_row, "ballot_mail_state"),
                other_city_state_zip=_g(raw_row, "other_city_state_zip"),
                ballot_rtn_status=rtn_status,
            )

            buf["voter_hmac"].append(vhmac)
            buf["state_abbr"].append("NC")
            buf["election_year"].append(year)
            buf["snapshot_date"].append(elec_dt_parsed)
            buf["county_name"].append(cname)
            buf["county_fips_2022"].append(fips)
            buf["precinct"].append(precinct)
            buf["age_band_5yr"].append(age_band)
            buf["race"].append(race)
            buf["ethnicity"].append(eth)
            buf["gender"].append(gender)
            buf["party"].append(party)
            buf["ballot_style"].append(req_type)
            buf["voting_method"].append(del_type)
            buf["ballot_status"].append(rtn_status)
            buf["status_reason"].append(veri_status)
            buf["ballot_send_dt"].append(send_dt)
            buf["ballot_rtn_dt"].append(rtn_dt)
            buf["uocava_flag"].append(bool(uocava))
            buf["provisional_flag"].append(False)
            buf["source_dataset_id"].append(source_dataset_id)

            diag["rows_written"] += 1
            diag["req_type_counts"][req_type] += 1
            diag["delivery_type_counts"][del_type] += 1
            if uocava:
                diag["uocava_rows"] += 1
            if send_dt is not None:
                diag["send_dt_non_null"] += 1
            if rtn_dt is not None:
                diag["rtn_dt_non_null"] += 1

            # Accumulate mail-only public arrival curves (strictly excluding Early Voting)
            if req_type != "EARLY VOTING" and del_type != "IN PERSON":
                diag["mail_rows"] += 1
                channel = "uocava_mail" if uocava else "domestic_mail"
                outcome = classify_nc_ballot_outcome(rtn_status)
                accumulator.add_mail_record(
                    year=year,
                    election_date_iso=election_date_iso,
                    county_fips=fips,
                    county_name=cname,
                    mail_channel=channel,
                    race=race,
                    ethnicity=eth,
                    ballot_send_dt=send_dt,
                    ballot_rtn_dt=rtn_dt,
                    outcome=outcome,
                    eday=eday,
                )

            if len(buf["voter_hmac"]) >= batch_size:
                _flush()

        _flush()

    if zipfile.is_zipfile(src_path):
        with zipfile.ZipFile(src_path, "r") as zf:
            members = [
                m
                for m in sorted(zf.namelist())
                if not m.endswith("/") and m.lower().endswith((".csv", ".txt"))
            ]
            for member in members:
                with _open_zip_csv_stream(zf, member) as txt_fh:
                    sample = txt_fh.read(4096)
                    txt_fh.seek(0)
                    delim = "\t" if sample.count("\t") > sample.count(",") else ","
                    _consume_reader(csv.DictReader(txt_fh, delimiter=delim))
    else:
        with src_path.open("r", encoding="latin-1", errors="replace", newline="") as fh:
            sample = fh.read(4096)
            fh.seek(0)
            delim = "\t" if sample.count("\t") > sample.count(",") else ","
            _consume_reader(csv.DictReader(fh, delimiter=delim))

    diag["req_type_counts"] = dict(diag["req_type_counts"])
    diag["delivery_type_counts"] = dict(diag["delivery_type_counts"])
    return diag


def verify_panel_linkage_and_swap(
    candidate_parquet: Path,
    target_parquet: Path,
    voter_roll_parquet: Path,
    *,
    allowed_columns: frozenset[str],
    min_linkage_rate: float = MIN_LINKAGE_RATE,
    expected_min_rows: int | None = None,
) -> dict[str, Any]:
    """Validate candidate private panel schema, row count, and voter-roll linkage before swap."""
    cand_schema = pq.read_schema(candidate_parquet)
    extra_cols = sorted(set(cand_schema.names) - set(allowed_columns))
    if extra_cols:
        raise ValueError(f"Candidate panel has columns outside ALLOWED_PANEL_COLUMNS: {extra_cols}")

    cand_meta = pq.read_metadata(candidate_parquet)
    cand_rows = int(cand_meta.num_rows)
    if expected_min_rows is not None and cand_rows < expected_min_rows:
        raise RuntimeError(
            f"Candidate row count shrink blocked swap: {cand_rows:,} < {expected_min_rows:,}"
        )

    vr_df = pd.read_parquet(voter_roll_parquet, columns=["voter_hmac"])
    vr_set = set(vr_df["voter_hmac"].dropna().unique())
    del vr_df

    cand_df = pd.read_parquet(
        candidate_parquet,
        columns=["voter_hmac", "election_year", "uocava_flag", "ballot_send_dt", "ballot_rtn_dt"],
    )
    overall_link = float(cand_df["voter_hmac"].isin(vr_set).mean()) if len(cand_df) else 0.0
    per_year: dict[str, dict[str, Any]] = {}
    for yr, grp in cand_df.groupby("election_year"):
        per_year[str(int(yr))] = {
            "rows": int(len(grp)),
            "linkage_rate": round(float(grp["voter_hmac"].isin(vr_set).mean()), 6),
            "uocava_true": int(grp["uocava_flag"].fillna(False).sum()),
            "send_dt_non_null": int(grp["ballot_send_dt"].notna().sum()),
            "rtn_dt_non_null": int(grp["ballot_rtn_dt"].notna().sum()),
        }
    del cand_df, vr_set

    if overall_link < min_linkage_rate:
        raise RuntimeError(
            f"Candidate voter_hmac linkage {overall_link:.4%} < required {min_linkage_rate:.2%}; "
            "aborting swap!"
        )

    os.chmod(candidate_parquet, 0o600)
    os.replace(candidate_parquet, target_parquet)
    os.chmod(target_parquet, 0o600)
    return {
        "rows": cand_rows,
        "overall_linkage_rate": round(overall_link, 6),
        "per_year": per_year,
    }


def run_reingest_nc_mail_dates(
    *,
    panel_dir: Path,
    out_dir: Path,
    sources: Sequence[tuple[int, str, str, str]] = NC_SOURCES_DEFAULT,
    local_files: Mapping[int, Path] | None = None,
    min_linkage_rate: float = MIN_LINKAGE_RATE,
) -> dict[str, Any]:
    """End-to-end stream-reingest of NC S3 absentee ZIPs into private panel + public curves."""
    panel_root = Path(panel_dir).resolve()
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(panel_root, min_free_gib=MIN_FREE_DISK_GIB)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    panel_mod = _load_panel_hmac_module(panel_root)
    pepper = panel_mod.load_pepper(env_file=panel_root / ".pepper.env")
    allowed_cols: frozenset[str] = panel_mod.ALLOWED_PANEL_COLUMNS
    hmac_fn = panel_mod.hmac_voter_id
    age_band_fn = panel_mod.age_to_5yr_band

    target_panel = panel_root / "nc_absentee_panel.parquet"
    voter_roll_panel = panel_root / "nc_voter_roll_panel.parquet"
    prior_rows = int(pq.read_metadata(target_panel).num_rows) if target_panel.is_file() else None

    secure_tmp = Path(tempfile.mkdtemp(prefix="nc_reingest_secure_"))
    os.chmod(secure_tmp, 0o700)
    cand_panel = panel_root / ".nc_absentee_panel.candidate.parquet"

    accumulator = _MailArrivalAccumulator()
    raw_sha_map: dict[str, str] = {}
    source_urls: list[str] = []
    per_source_diag: dict[str, Any] = {}
    shredded: list[str] = []

    try:
        writer = pq.ParquetWriter(
            cand_panel,
            PRIVATE_NC_PANEL_SCHEMA,
            compression="zstd",
            compression_level=3,
        )
        os.chmod(cand_panel, 0o600)
        try:
            for year, edate_iso, ds_id, url in sources:
                source_urls.append(url)
                if local_files and year in local_files:
                    src_file = Path(local_files[year])
                    raw_sha_map[ds_id] = file_sha256(src_file)
                    should_shred = False
                else:
                    zip_dest = secure_tmp / f"{ds_id}.zip"
                    logger.info(f"Streaming NC S3 absentee archive {ds_id} into chmod 700 tmp...")
                    raw_sha_map[ds_id] = _download_zip_to_secure_dir(url, zip_dest)
                    src_file = zip_dest
                    should_shred = True

                try:
                    diag = stream_nc_absentee_source(
                        src_file,
                        year=year,
                        election_date_iso=edate_iso,
                        source_dataset_id=ds_id,
                        pepper=pepper,
                        hmac_fn=hmac_fn,
                        age_band_fn=age_band_fn,
                        writer=writer,
                        accumulator=accumulator,
                    )
                    per_source_diag[ds_id] = diag
                    logger.info(
                        f"Streamed {ds_id}: rows={diag['rows_written']:,}, "
                        f"mail={diag['mail_rows']:,}, uocava={diag['uocava_rows']:,}, "
                        f"send_dt={diag['send_dt_non_null']:,}, rtn_dt={diag['rtn_dt_non_null']:,}"
                    )
                finally:
                    if should_shred and src_file.exists():
                        src_file.unlink()
                        shredded.append(src_file.name)
        finally:
            writer.close()

        swap_report = verify_panel_linkage_and_swap(
            cand_panel,
            target_panel,
            voter_roll_panel,
            allowed_columns=allowed_cols,
            min_linkage_rate=min_linkage_rate,
            expected_min_rows=prior_rows,
        )
    except BaseException:
        cand_panel.unlink(missing_ok=True)
        raise
    finally:
        if secure_tmp.exists():
            shutil.rmtree(secure_tmp, ignore_errors=True)

    # Emit zero-PII public county arrival curves + k>=11 county x race curves
    county_df = accumulator.build_county_dataframe()
    assert_entity_grain_pii_clean(
        county_df, entity_grain="voter_aggregate", context="nc_mail_arrival_county_agg"
    )
    county_pq, county_rec = write_parquet_with_receipt(
        county_df,
        out_root / "nc_mail_arrival_county_agg.parquet",
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_sha_map,
        extra_meta={
            "panel_rows": swap_report["rows"],
            "panel_linkage_rate": swap_report["overall_linkage_rate"],
            "shredded_raw_files": shredded,
        },
    )
    verify_parquet_receipt(county_pq)
    county_odcs = build_odcs_contract_from_parquet(county_pq, NC_MAIL_COUNTY_SPEC)
    assert_odcs_arrow_parity(county_pq, county_odcs)
    write_odcs_contract(county_odcs, out_root / "nc_mail_arrival_county_agg.odcs.json")

    race_df = accumulator.build_county_race_k11_dataframe()
    assert_entity_grain_pii_clean(
        race_df, entity_grain="voter_aggregate", context="nc_mail_arrival_county_race_k11"
    )
    race_pq, race_rec = write_parquet_with_receipt(
        race_df,
        out_root / "nc_mail_arrival_county_race_k11.parquet",
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_sha_map,
        extra_meta={
            "k_suppression_threshold": K_SUPPRESSION_THRESHOLD,
            "suppressed_rows": int(race_df["k_suppressed"].sum()),
            "total_rows": int(len(race_df)),
        },
    )
    verify_parquet_receipt(race_pq)
    race_odcs = build_odcs_contract_from_parquet(race_pq, NC_MAIL_COUNTY_RACE_SPEC)
    assert_odcs_arrow_parity(race_pq, race_odcs)
    write_odcs_contract(race_odcs, out_root / "nc_mail_arrival_county_race_k11.odcs.json")

    summary = {
        "prior_panel_rows": prior_rows,
        "swap_report": swap_report,
        "per_source": per_source_diag,
        "shredded_raw_files": shredded,
        "county_agg_rows": int(len(county_df)),
        "county_race_k11_rows": int(len(race_df)),
        "county_race_k11_suppressed": int(race_df["k_suppressed"].sum()),
        "artifacts": [county_pq.name, county_rec.name, race_pq.name, race_rec.name],
    }
    report_path = out_root / "nc_reingest_summary.json"
    report_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    logger.success(
        f"NC re-ingest complete: panel={swap_report['rows']:,} rows "
        f"(linkage={swap_report['overall_linkage_rate']:.4%}), "
        f"county_agg={len(county_df):,}, race_k11={len(race_df):,}"
    )
    return summary


def rebuild_nc_aggregates_from_panel(
    *,
    panel_dir: Path,
    out_dir: Path,
    sources: Sequence[tuple[int, str, str, str]] = NC_SOURCES_DEFAULT,
) -> dict[str, Any]:
    """Rebuild zero-PII NC county and k>=11 race Parquets from cleaned nc_absentee_panel.parquet."""
    panel_root = Path(panel_dir).resolve()
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    panel_path = panel_root / "nc_absentee_panel.parquet"
    if not panel_path.is_file():
        raise FileNotFoundError(f"Missing private NC absentee panel: {panel_path}")

    year_to_edate = {yr: ed for yr, ed, _, _ in sources}
    source_urls = [url for _, _, _, url in sources]
    raw_sha_map = {"nc_absentee_panel.parquet": file_sha256(panel_path)}

    cols = [
        "election_year",
        "county_fips_2022",
        "county_name",
        "race",
        "ethnicity",
        "ballot_style",
        "voting_method",
        "ballot_status",
        "ballot_send_dt",
        "ballot_rtn_dt",
        "uocava_flag",
    ]
    df = pd.read_parquet(panel_path, columns=cols)
    mail = df[(df["ballot_style"] != "EARLY VOTING") & (df["voting_method"] != "IN PERSON")]

    accumulator = _MailArrivalAccumulator()
    for yr, fips, cname, race, eth, bstat, sdt, rdt, uoc in zip(
        mail["election_year"].tolist(),
        mail["county_fips_2022"].tolist(),
        mail["county_name"].tolist(),
        mail["race"].tolist(),
        mail["ethnicity"].tolist(),
        mail["ballot_status"].tolist(),
        mail["ballot_send_dt"].tolist(),
        mail["ballot_rtn_dt"].tolist(),
        mail["uocava_flag"].tolist(),
        strict=True,
    ):
        yr_i = int(yr)
        ed_iso = year_to_edate.get(yr_i, f"{yr_i}-11-03")
        channel = "uocava_mail" if bool(uoc) else "domestic_mail"
        outcome = classify_nc_ballot_outcome(str(bstat or ""))
        accumulator.add_mail_record(
            year=yr_i,
            election_date_iso=ed_iso,
            county_fips=str(fips).zfill(5),
            county_name=str(cname),
            mail_channel=channel,
            race=str(race or "UNDESIGNATED"),
            ethnicity=str(eth or "UNDESIGNATED"),
            ballot_send_dt=None if pd.isna(sdt) else str(sdt),
            ballot_rtn_dt=None if pd.isna(rdt) else str(rdt),
            outcome=outcome,
            eday=date.fromisoformat(ed_iso),
        )

    date_typos = sum(int(c["date_typo_excluded"]) for c in accumulator.county_counts.values())
    county_df = accumulator.build_county_dataframe()
    assert_entity_grain_pii_clean(
        county_df, entity_grain="voter_aggregate", context="nc_mail_arrival_county_agg"
    )
    county_pq, county_rec = write_parquet_with_receipt(
        county_df,
        out_root / "nc_mail_arrival_county_agg.parquet",
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_sha_map,
        extra_meta={
            "rebuilt_from_panel": True,
            "panel_rows": int(len(df)),
            "mail_rows": int(len(mail)),
            "date_typos_excluded": date_typos,
        },
    )
    verify_parquet_receipt(county_pq)
    county_odcs = build_odcs_contract_from_parquet(county_pq, NC_MAIL_COUNTY_SPEC)
    assert_odcs_arrow_parity(county_pq, county_odcs)
    write_odcs_contract(county_odcs, out_root / "nc_mail_arrival_county_agg.odcs.json")

    race_df = accumulator.build_county_race_k11_dataframe()
    n_collapsed = int(accumulator.last_collapsed_strata)
    assert_entity_grain_pii_clean(
        race_df, entity_grain="voter_aggregate", context="nc_mail_arrival_county_race_k11"
    )
    race_pq, race_rec = write_parquet_with_receipt(
        race_df,
        out_root / "nc_mail_arrival_county_race_k11.parquet",
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_sha_map,
        extra_meta={
            "rebuilt_from_panel": True,
            "k_suppression_threshold": K_SUPPRESSION_THRESHOLD,
            "suppressed_rows": int(race_df["k_suppressed"].sum()),
            "collapsed_strata": n_collapsed,
            "total_rows": int(len(race_df)),
            "date_typos_excluded": date_typos,
        },
    )
    verify_parquet_receipt(race_pq)
    race_odcs = build_odcs_contract_from_parquet(race_pq, NC_MAIL_COUNTY_RACE_SPEC)
    assert_odcs_arrow_parity(race_pq, race_odcs)
    write_odcs_contract(race_odcs, out_root / "nc_mail_arrival_county_race_k11.odcs.json")

    n_suppressed = int(race_df["k_suppressed"].sum())
    summary_path = out_root / "nc_reingest_summary.json"
    summary_payload: dict[str, Any] = {}
    if summary_path.exists():
        summary_payload = json.loads(summary_path.read_text(encoding="utf-8"))
    summary_payload.update(
        {
            "county_agg_rows": int(len(county_df)),
            "county_race_k11_rows": int(len(race_df)),
            "county_race_k11_suppressed": n_suppressed,
            "county_race_k11_collapsed_strata": n_collapsed,
            "date_typos_excluded": date_typos,
            "artifacts": [county_pq.name, county_rec.name, race_pq.name, race_rec.name],
        }
    )
    summary_path.write_text(
        json.dumps(summary_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    logger.success(
        f"Rebuilt NC public aggregates from panel: county_agg={len(county_df):,}, "
        f"race_k11={len(race_df):,} (collapsed={n_collapsed}), "
        f"date_typos_excluded={date_typos}"
    )
    return summary_payload


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-reingest NC S3 absentee ZIPs preserving ISO mail dates & uocava_flag."
    )
    parser.add_argument(
        "--panel-dir",
        type=Path,
        default=Path(
            os.environ.get(
                "EAVS_PRIVATE_PANEL_DIR",
                str(Path.home() / "Work" / "corpora" / "private_voter_panel"),
            )
        ),
        help="Private chmod-700 voter panel directory containing panel_hmac.py and .pepper.env.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path(
            os.environ.get(
                "EAVS_D4_OUT_DIR",
                str(
                    Path.home()
                    / "Work"
                    / "corpora"
                    / "eavs_big_harvests"
                    / "w6_dreams"
                    / "d4_mail_lifecycle"
                ),
            )
        ),
        help="Public output directory for zero-PII NC mail arrival Parquets & receipts.",
    )
    parser.add_argument(
        "--min-linkage-rate",
        type=float,
        default=MIN_LINKAGE_RATE,
        help="Minimum required voter_hmac linkage rate against nc_voter_roll_panel.parquet.",
    )
    parser.add_argument(
        "--from-panel-only",
        action="store_true",
        help="Rebuild public NC arrival Parquets from existing cleaned nc_absentee_panel.parquet.",
    )
    args = parser.parse_args(argv)
    if args.from_panel_only:
        rebuild_nc_aggregates_from_panel(panel_dir=args.panel_dir, out_dir=args.out_dir)
    else:
        run_reingest_nc_mail_dates(
            panel_dir=args.panel_dir,
            out_dir=args.out_dir,
            min_linkage_rate=args.min_linkage_rate,
        )


if __name__ == "__main__":
    main()
