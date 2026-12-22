"""Turnkey $0 offline USPS IMb validator and IV-MTR CSV/JSON ingestor (Zero-PII, ODCS v3.2.0).

Enforces exact USPS-B-3200 & PostalPro STID Appendix A constraints for single-piece civic seed
mailings:
- Accepts ONLY ``STID 310`` (Basic/Nonautomation First-Class Mail w/ IV-MTR) or ``STID 050`` with
  ``FIM A`` (Courtesy Reply Mail Origin IV-MTR).
- Hard-rejects ``STID 300`` (no IV-MTR tracking), ``STID 270``/``271`` (Full-Service eDoc/BMEU),
  and ``STID 777``/``778`` (Official Election Mail restricted under DMM 703.8).
- Enforces the exact USPS 15-digit ``MID + Serial`` cap: 9-digit MID + strictly 6-digit serial
  (``9 + 6 = 15`` digits; rejects 9-digit serials / 18-digit combinations).
- Maps ``(mailer_id, wave_id, serial_number)`` to keyed HMAC-SHA256 ``piece_serial_hmac`` without
  storing volunteer PII, computes USPS business days elapsed between ``AFCS`` origin and ``DBCS``
  destination scans, joins S&DC/MPFR modernization flags, and emits two strictly single-grain
  ODCS v3.2.0 Parquets:
  1. ``imb_seed_scan_legs.parquet`` (``entity_grain="public_facility"``)
  2. ``imb_seed_corridor_summary.parquet`` (``entity_grain="voter_aggregate"``, ``k >= 11``)
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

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
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.io import apply_arrow_schema, file_sha256

ALLOWED_SEED_STIDS: frozenset[str] = frozenset({"310", "050"})
FORBIDDEN_STID_REASONS: dict[str, str] = {
    "300": "STID 300 is Basic First-Class Mail WITHOUT IV-MTR tracking (0% scan capture).",
    "270": "STID 270 is Full-Service First-Class requiring commercial PostalOne! eDoc/BMEU entry.",
    "271": "STID 271 is Full-Service First-Class requiring commercial PostalOne! eDoc/BMEU entry.",
    "777": (
        "STID 777 is Official Ballot Mail restricted by DMM Section 703.8 to election officials."
    ),
    "778": (
        "STID 778 is Official Ballot Mail restricted by DMM Section 703.8 to election officials."
    ),
}

USPS_MID_SERIAL_TOTAL_DIGITS: int = 15
USPS_LOW_VOL_MID_DIGITS: int = 9
USPS_LOW_VOL_SERIAL_DIGITS: int = 6
CORRIDOR_K_THRESHOLD: int = 11

STAGE0_MIN_CAPTURE_RATE: float = 0.90  # >= 9/10 smoke pieces
STAGE1_MIN_CAPTURE_RATE: float = 0.85  # >= 85% pilot pieces

# Representative USPS federal holidays (2026-2028) for business-day elapsed calculations.
USPS_FEDERAL_HOLIDAYS: frozenset[date] = frozenset(
    {
        date(2026, 1, 1),
        date(2026, 1, 19),
        date(2026, 2, 16),
        date(2026, 5, 25),
        date(2026, 6, 19),
        date(2026, 7, 3),
        date(2026, 7, 4),
        date(2026, 9, 7),
        date(2026, 10, 12),
        date(2026, 11, 11),
        date(2026, 11, 26),
        date(2026, 12, 25),
        date(2027, 1, 1),
        date(2027, 1, 18),
        date(2027, 2, 15),
        date(2027, 5, 31),
        date(2027, 6, 18),
        date(2027, 7, 5),
        date(2027, 9, 6),
        date(2027, 10, 11),
        date(2027, 11, 11),
        date(2027, 11, 25),
        date(2027, 12, 24),
        date(2028, 1, 1),
        date(2028, 1, 17),
        date(2028, 2, 21),
        date(2028, 5, 29),
        date(2028, 6, 19),
        date(2028, 7, 4),
        date(2028, 9, 4),
        date(2028, 10, 9),
        date(2028, 11, 10),
        date(2028, 11, 23),
        date(2028, 12, 25),
    }
)

# USPS IV-MTR equipment / operation code prefixes
_AFCS_OP_PREFIXES: tuple[str, ...] = ("AFCS", "010", "015", "018", "020", "029", "893", "894")
_DBCS_OP_PREFIXES: tuple[str, ...] = ("DBCS", "891", "892", "918", "919", "920", "921", "241")

_DIGITS_RE = re.compile(r"^\d+$")
_VALID_ROUTING_LENS: frozenset[int] = frozenset({0, 5, 9, 11})

IMB_SCAN_LEGS_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("piece_serial_hmac", pa.string(), nullable=False),
        pa.field("wave_id", pa.string(), nullable=False),
        pa.field("stid", pa.string(), nullable=False),
        pa.field("origin_zip3", pa.string(), nullable=False),
        pa.field("dest_zip3", pa.string(), nullable=False),
        pa.field("drop_type", pa.string(), nullable=False),
        pa.field("induction_ts_utc", pa.string(), nullable=True),
        pa.field("first_afcs_ts", pa.string(), nullable=True),
        pa.field("origin_plant_facility_id", pa.string(), nullable=True),
        pa.field("dest_dbcs_ts", pa.string(), nullable=True),
        pa.field("dest_plant_facility_id", pa.string(), nullable=True),
        pa.field("operation_code", pa.string(), nullable=True),
        pa.field("elapsed_business_days", pa.float64(), nullable=True),
        pa.field("afcs_captured_flag", pa.bool_(), nullable=False),
        pa.field("dbcs_captured_flag", pa.bool_(), nullable=False),
        pa.field("complete_leg_flag", pa.bool_(), nullable=False),
        pa.field("crosses_sdc_flag", pa.bool_(), nullable=False),
        pa.field("crosses_mpfr_flag", pa.bool_(), nullable=False),
    ]
)

IMB_CORRIDOR_SUMMARY_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("wave_id", pa.string(), nullable=False),
        pa.field("origin_zip3", pa.string(), nullable=False),
        pa.field("dest_zip3", pa.string(), nullable=False),
        pa.field("k_suppressed", pa.bool_(), nullable=False),
        pa.field("suppression_kind", pa.string(), nullable=False),
        pa.field("pieces_seeded", pa.int64(), nullable=True),
        pa.field("pieces_afcs_captured", pa.int64(), nullable=True),
        pa.field("pieces_dbcs_captured", pa.int64(), nullable=True),
        pa.field("pieces_complete_leg", pa.int64(), nullable=True),
        pa.field("complete_leg_capture_rate", pa.float64(), nullable=True),
        pa.field("median_business_days", pa.float64(), nullable=True),
        pa.field("p90_business_days", pa.float64(), nullable=True),
        pa.field("crosses_sdc_flag", pa.bool_(), nullable=False),
        pa.field("crosses_mpfr_flag", pa.bool_(), nullable=False),
        pa.field("transit_floor_caveat", pa.string(), nullable=False),
    ]
)

TRANSIT_FLOOR_CAVEAT: str = (
    "Seed letters use retail $0.82 Forever stamps with STID 310 or STID 050 + FIM A (no Official "
    "Election Mail Tag 191); elapsed_business_days measures the First-Class automation transit "
    "floor, conservative relative to Election Mail priority handling."
)

IMB_DATASET_SPECS: dict[str, DatasetSpec] = {
    "imb_seed_scan_legs": DatasetSpec(
        dataset_id="d4_imb_seed_scan_legs",
        table_name="imb_seed_scan_legs",
        tier="C",
        origin="rule",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("piece_serial_hmac", "wave_id"),
        caveats=(
            TRANSIT_FLOOR_CAVEAT,
            "Zero volunteer names, street addresses, or raw MID+serial strings enter scan "
            "telemetry; pieces are keyed solely by HMAC-SHA256 piece_serial_hmac.",
        ),
        description=(
            "Single-grain public_facility scan legs pairing origin AFCS and destination DBCS "
            "USPS IV-MTR timestamps across civic seed-mail corridors."
        ),
        physical_name="imb_seed_scan_legs.parquet",
        tags=("usps", "imb", "iv_mtr", "seed_mail", "public_facility", "dream4"),
    ),
    "imb_seed_corridor_summary": DatasetSpec(
        dataset_id="d4_imb_seed_corridor_summary",
        table_name="imb_seed_corridor_summary",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("wave_id", "origin_zip3", "dest_zip3"),
        caveats=(
            "Corridor-wave cells with 1 <= pieces_seeded < 11 undergo primary k>=11 suppression "
            "plus within-wave complementary suppression.",
            TRANSIT_FLOOR_CAVEAT,
        ),
        description=(
            "Single-grain voter_aggregate corridor-by-wave transit summary (k >= 11) derived from "
            "USPS IV-MTR civic seed-mail scan legs."
        ),
        physical_name="imb_seed_corridor_summary.parquet",
        tags=("usps", "imb", "iv_mtr", "corridor_summary", "k11_suppressed", "dream4"),
    ),
}


@dataclass(frozen=True)
class ValidatedImbCode:
    """Validated USPS-B-3200 Intelligent Mail barcode tracking + routing components."""

    barcode_id: str
    stid: str
    mailer_id: str
    serial_number: str
    routing_code: str
    fim: str | None

    @property
    def tracking_code(self) -> str:
        return f"{self.barcode_id}{self.stid}{self.mailer_id}{self.serial_number}"

    @property
    def full_digits(self) -> str:
        return f"{self.tracking_code}{self.routing_code}"


def validate_imb_tracking_code(
    *,
    barcode_id: str,
    stid: str,
    mailer_id: str,
    serial_number: str,
    routing_code: str = "",
    fim: str | None = None,
) -> ValidatedImbCode:
    """Strictly validate USPS IMb parameters for single-piece civic seed mailings.

    Enforces:
    - ``barcode_id``: 2 digits, second digit in ``0..4`` (USPS-B-3200).
    - ``stid``: strictly ``"310"`` or ``"050"``; rejects ``"300"``, ``"270"``, ``"271"``,
      ``"777"``, ``"778"``, and any non-allowlisted STID.
    - ``fim``: required to be ``"A"`` whenever ``stid == "050"``.
    - ``mailer_id`` + ``serial_number``: strictly 9-digit MID + 6-digit serial (``9 + 6 = 15``
      digits total; rejects 18-digit combinations).
    - ``routing_code``: 0, 5, 9, or 11 numeric digits.
    """
    bid = str(barcode_id).strip()
    if len(bid) != 2 or not _DIGITS_RE.match(bid) or bid[1] not in "01234":
        raise ValueError(
            f"Invalid USPS IMb barcode_id {barcode_id!r}: must be 2 digits with 2nd digit in 0..4."
        )

    st = str(stid).strip()
    if st in FORBIDDEN_STID_REASONS:
        raise ValueError(f"Forbidden USPS STID {st!r}: {FORBIDDEN_STID_REASONS[st]}")
    if st not in ALLOWED_SEED_STIDS:
        raise ValueError(
            f"Unsupported USPS STID {st!r}: civic seed mailings must use STID 310 or STID 050."
        )

    fim_norm = str(fim).strip().upper() if fim is not None and str(fim).strip() else None
    if st == "050" and fim_norm != "A":
        raise ValueError(
            "STID 050 (Courtesy Reply Mail Origin IV-MTR) requires fim='A' (FIM A) on mailpiece."
        )
    if fim_norm is not None and fim_norm not in {"A", "B", "C", "D", "E"}:
        raise ValueError(f"Invalid USPS FIM code {fim!r}.")

    mid = str(mailer_id).strip()
    ser = str(serial_number).strip()
    if not _DIGITS_RE.match(mid) or not _DIGITS_RE.match(ser):
        raise ValueError("USPS mailer_id and serial_number must contain digits only.")
    if len(mid) != USPS_LOW_VOL_MID_DIGITS:
        raise ValueError(
            f"Civic seed mailings require a 9-digit USPS Mailer ID (got {len(mid)} digits: "
            f"{mid!r})."
        )
    if not mid.startswith("9"):
        raise ValueError(
            f"Per USPS-B-3200, a 9-digit USPS Mailer ID must begin with '9' (0-8 designates a "
            f"6-digit high-volume MID); got {mid!r}."
        )
    if len(ser) != USPS_LOW_VOL_SERIAL_DIGITS:
        raise ValueError(
            f"A 9-digit USPS MID permits strictly a 6-digit serial number (9+6=15 digit cap); "
            f"got {len(ser)} digits ({ser!r})."
        )
    if len(mid) + len(ser) != USPS_MID_SERIAL_TOTAL_DIGITS:
        raise ValueError(
            f"USPS MID + serial length must equal {USPS_MID_SERIAL_TOTAL_DIGITS} digits."
        )

    rc = str(routing_code or "").strip()
    if rc and not _DIGITS_RE.match(rc):
        raise ValueError(f"Routing code must be numeric digits only, got {routing_code!r}.")
    if len(rc) not in _VALID_ROUTING_LENS:
        raise ValueError(
            f"Routing code length must be in {sorted(_VALID_ROUTING_LENS)}, got {len(rc)}."
        )

    return ValidatedImbCode(
        barcode_id=bid,
        stid=st,
        mailer_id=mid,
        serial_number=ser,
        routing_code=rc,
        fim=fim_norm,
    )


def parse_imb_digits(
    imb_digits: str,
    *,
    fim: str | None = None,
) -> ValidatedImbCode:
    """Split and validate a 20-, 25-, 29-, or 31-digit USPS IMb numeric string (9-digit MID)."""
    clean = re.sub(r"[\s\-]", "", str(imb_digits or "").strip())
    if not _DIGITS_RE.match(clean):
        raise ValueError(f"IMb string must contain digits only, got {imb_digits!r}.")
    if len(clean) < 20 or len(clean) > 31:
        raise ValueError(
            f"USPS IMb numeric string must be 20, 25, 29, or 31 digits; got {len(clean)} digits."
        )
    barcode_id = clean[0:2]
    stid = clean[2:5]
    mailer_id = clean[5:14]
    serial_number = clean[14:20]
    routing_code = clean[20:]
    return validate_imb_tracking_code(
        barcode_id=barcode_id,
        stid=stid,
        mailer_id=mailer_id,
        serial_number=serial_number,
        routing_code=routing_code,
        fim=fim,
    )


def hmac_piece_serial(
    mailer_id: str,
    wave_id: str,
    serial_number: str,
    *,
    pepper: bytes,
) -> str:
    """Compute keyed HMAC-SHA256 piece identifier without leaking raw MID+serial strings."""
    if len(pepper) < 32:
        raise ValueError("Pepper must be at least 32 bytes for piece_serial_hmac.")
    msg = (f"v1|IMB|{mailer_id.strip()}|{wave_id.strip().upper()}|{serial_number.strip()}").encode(
        "utf-8"
    )
    return hmac.new(pepper, msg, hashlib.sha256).hexdigest()


def parse_utc_timestamp(raw: str | None) -> datetime | None:
    """Parse ISO-8601 UTC or USPS timestamp strings to timezone-aware UTC ``datetime``."""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    norm = text.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(norm)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def compute_usps_business_days(
    start_ts: datetime | None,
    end_ts: datetime | None,
    *,
    holidays: frozenset[date] = USPS_FEDERAL_HOLIDAYS,
) -> float | None:
    """Compute USPS delivery business days (Mon-Sat excluding Sundays and federal holidays)."""
    if start_ts is None or end_ts is None:
        return None
    if end_ts < start_ts:
        return None
    start_d = start_ts.date()
    end_d = end_ts.date()
    if start_d == end_d:
        return round((end_ts - start_ts).total_seconds() / 86400.0, 4)

    # Count USPS operating delivery days (Mon-Sat, excluding Sundays weekday()==6 and holidays)
    full_days = 0
    cur = start_d + timedelta(days=1)
    while cur <= end_d:
        if cur.weekday() != 6 and cur not in holidays:
            full_days += 1
        cur += timedelta(days=1)
    # Adjust fractional day offset cleanly when end time is earlier/later than start time
    frac = (
        (end_ts.hour * 3600 + end_ts.minute * 60 + end_ts.second)
        - (start_ts.hour * 3600 + start_ts.minute * 60 + start_ts.second)
    ) / 86400.0
    elapsed = max(0.0, full_days + frac)
    return round(elapsed, 4)


def classify_scan_stage(operation_code: str | None, equipment_type: str | None = None) -> str:
    """Classify IV-MTR operation code / equipment into ``afcs``, ``dbcs``, or ``other``."""
    op = str(operation_code or "").strip().upper()
    eq = str(equipment_type or "").strip().upper()
    if "AFCS" in eq or any(op.startswith(p) for p in _AFCS_OP_PREFIXES):
        return "afcs"
    if "DBCS" in eq or any(op.startswith(p) for p in _DBCS_OP_PREFIXES):
        return "dbcs"
    return "other"


def load_iv_mtr_records(path: Path) -> list[dict[str, Any]]:
    """Read an offline USPS IV-MTR CSV, JSON array, or NDJSON/JSONL scan export."""
    src = Path(path)
    if not src.is_file():
        raise FileNotFoundError(f"Missing IV-MTR input file: {src}")
    suffix = src.suffix.lower()

    def _parse_ndjson(raw_text: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for line in raw_text.splitlines():
            line = line.strip()
            if line:
                obj = json.loads(line)
                if isinstance(obj, Mapping):
                    rows.append(dict(obj))
        return rows

    if suffix in {".ndjson", ".jsonl"}:
        text = src.read_text(encoding="utf-8").strip()
        return _parse_ndjson(text) if text else []

    if suffix == ".json":
        text = src.read_text(encoding="utf-8").strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return _parse_ndjson(text)
        if isinstance(parsed, list):
            return [dict(x) for x in parsed if isinstance(x, Mapping)]
        if isinstance(parsed, Mapping):
            for key in ("records", "scans", "data", "items"):
                if isinstance(parsed.get(key), list):
                    return [dict(x) for x in parsed[key] if isinstance(x, Mapping)]
            return [dict(parsed)]
        return []

    with src.open("r", encoding="utf-8-sig", newline="") as fh:
        return [dict(r) for r in csv.DictReader(fh)]


def _normalize_scan_record(raw: Mapping[str, Any]) -> dict[str, Any]:
    low = {str(k).strip().lower(): v for k, v in raw.items()}

    def _pick(*keys: str) -> str:
        for k in keys:
            v = low.get(k)
            if v is not None and str(v).strip():
                return str(v).strip()
        return ""

    fim_val = _pick("fim", "fim_code") or None
    imb_full = _pick("imb_code", "imb", "imb_digits", "intelligent_mail_barcode")
    if imb_full:
        validated = parse_imb_digits(imb_full, fim=fim_val)
    else:
        validated = validate_imb_tracking_code(
            barcode_id=_pick("barcode_id") or "00",
            stid=_pick("stid", "service_type_id"),
            mailer_id=_pick("mailer_id", "mid"),
            serial_number=_pick("serial_number", "piece_serial_id", "serial"),
            routing_code=_pick("routing_code", "dest_zip"),
            fim=fim_val,
        )

    scan_ts = parse_utc_timestamp(
        _pick("scan_datetime_utc", "scan_ts_utc", "scan_datetime", "event_ts_utc", "scan_ts")
    )
    op_code = _pick("operation_code", "op_code", "operation_cd")
    eq_type = _pick("equipment_type", "machine_type", "scanner_type")
    fac_id = _pick("scan_facility_id", "facility_id", "plant_facility_id", "locale_key")
    fac_zip = _pick("scan_facility_zip", "facility_zip", "scan_zip")
    return {
        "stid": validated.stid,
        "mailer_id": validated.mailer_id,
        "serial_number": validated.serial_number,
        "routing_code": validated.routing_code,
        "scan_ts": scan_ts,
        "scan_stage": classify_scan_stage(op_code, eq_type),
        "operation_code": op_code or None,
        "facility_id": fac_id or None,
        "facility_zip3": fac_zip.zfill(5)[:3] if fac_zip and fac_zip.isdigit() else None,
    }


def _apply_corridor_k11_suppression(
    df: pd.DataFrame,
    *,
    threshold: int = CORRIDOR_K_THRESHOLD,
) -> pd.DataFrame:
    if df.empty:
        return df
    out = df.copy().reset_index(drop=True)
    seeded = [int(out.at[i, "pieces_seeded"]) for i in range(len(out))]
    suppressed = [0 < val < threshold for val in seeded]

    for wave_id, idxs in out.groupby("wave_id", sort=False).indices.items():
        idx_list = list(idxs)
        sup = [i for i in idx_list if suppressed[i]]
        if not sup:
            continue
        if len(sup) == 1:
            rem = sorted((seeded[i], i) for i in idx_list if not suppressed[i] and seeded[i] > 0)
            if rem:
                comp_idx = rem[0][1]
                suppressed[comp_idx] = True
                sup.append(comp_idx)
        # Residual-sum bound: sum(S) - (len(S) - 1) >= threshold so no hidden row is forced < k.
        while sum(seeded[i] for i in sup) - (len(sup) - 1) < threshold:
            rem = sorted((seeded[i], i) for i in idx_list if not suppressed[i] and seeded[i] > 0)
            if not rem:
                logger.warning(
                    f"wave_id={wave_id}: residual-sum bound below k={threshold} "
                    f"(suppressed_sum={sum(seeded[i] for i in sup)}, n_suppressed={len(sup)}); "
                    "all positive corridors in wave are suppressed."
                )
                break
            extra_idx = rem[0][1]
            suppressed[extra_idx] = True
            sup.append(extra_idx)

    mask = pd.Series(suppressed, index=out.index)
    for col in (
        "pieces_seeded",
        "pieces_afcs_captured",
        "pieces_dbcs_captured",
        "pieces_complete_leg",
        "complete_leg_capture_rate",
        "median_business_days",
        "p90_business_days",
    ):
        out.loc[mask, col] = pd.NA
    out["k_suppressed"] = mask.astype(pd.ArrowDtype(pa.bool_()))
    # Emit strictly opaque public suppression_kind ("k11_suppressed" vs "none").
    out["suppression_kind"] = pd.Series(
        ["k11_suppressed" if s else "none" for s in suppressed],
        index=out.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    return out


def build_imb_seed_tables(
    iv_mtr_records: Sequence[Mapping[str, Any]],
    roster_df: pd.DataFrame,
    *,
    pepper: bytes,
    modernization_df: pd.DataFrame | None = None,
    k_threshold: int = CORRIDOR_K_THRESHOLD,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Pair IV-MTR scan events against non-PII seed roster into public_facility + aggregate tables.

    Strictly rejects any roster containing volunteer PII columns (``name``, ``email``, ``phone``,
    ``address``) before joining.
    """
    assert_entity_grain_pii_clean(
        roster_df,
        entity_grain="voter_aggregate",
        context="imb_seed_roster_input",
    )

    # Index modernization flags by zcta3
    sdc_z3s: set[str] = set()
    mpfr_z3s: set[str] = set()
    if modernization_df is not None and not modernization_df.empty:
        mf = modernization_df.copy()
        mf["zcta3"] = mf["zcta3"].astype(str).str.strip().str.zfill(3)
        ft = mf["facility_type"].astype(str).str.strip()
        sdc_z3s = set(mf.loc[ft == "S&DC", "zcta3"].dropna().unique())
        mpfr_z3s = set(mf.loc[ft.isin(["MPFR_LPC", "LPC"]), "zcta3"].dropna().unique())

    # Group normalized scans by (mailer_id, serial_number)
    scans_by_piece: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for raw in iv_mtr_records:
        norm = _normalize_scan_record(raw)
        key = (norm["mailer_id"], norm["serial_number"])
        scans_by_piece.setdefault(key, []).append(norm)

    leg_rows: list[dict[str, Any]] = []
    for row in roster_df.to_dict(orient="records"):
        mid = str(row["mailer_id"]).strip()
        ser = str(row["serial_number"]).strip()
        stid = str(row["stid"]).strip()
        fim_val = str(row.get("fim") or "").strip() or None
        validated = validate_imb_tracking_code(
            barcode_id=str(row.get("barcode_id") or "00"),
            stid=stid,
            mailer_id=mid,
            serial_number=ser,
            routing_code=str(row.get("routing_code") or ""),
            fim=fim_val,
        )
        wave_id = str(row["wave_id"]).strip()
        origin_z3 = str(row["origin_zip3"]).strip().zfill(3)
        dest_z3 = str(row["dest_zip3"]).strip().zfill(3)
        drop_type = str(row.get("drop_type") or "blue_box").strip().lower()
        induct_ts = parse_utc_timestamp(row.get("induction_ts_utc"))

        raw_piece_scans = scans_by_piece.get((validated.mailer_id, validated.serial_number), [])
        # Scope scans to [induct_ts - 12h, induct_ts + 45d) so 45+ day serial reuse across waves
        # never leaks later-wave scans into an earlier wave's leg calculation.
        if induct_ts is not None:
            win_lo = induct_ts - timedelta(hours=12)
            win_hi = induct_ts + timedelta(days=45)
            piece_scans = [
                s
                for s in raw_piece_scans
                if s["scan_ts"] is not None and win_lo <= s["scan_ts"] < win_hi
            ]
        else:
            piece_scans = raw_piece_scans
        afcs_scans = sorted(
            [s for s in piece_scans if s["scan_stage"] == "afcs" and s["scan_ts"] is not None],
            key=lambda s: s["scan_ts"],
        )
        dbcs_scans = sorted(
            [s for s in piece_scans if s["scan_stage"] == "dbcs" and s["scan_ts"] is not None],
            key=lambda s: s["scan_ts"],
        )

        first_afcs = afcs_scans[0] if afcs_scans else None
        last_dbcs = dbcs_scans[-1] if dbcs_scans else None
        start_ts = first_afcs["scan_ts"] if first_afcs else induct_ts
        end_ts = last_dbcs["scan_ts"] if last_dbcs else None
        elapsed = compute_usps_business_days(start_ts, end_ts)

        touched_z3s = {origin_z3, dest_z3}
        for sc in piece_scans:
            if sc.get("facility_zip3"):
                touched_z3s.add(sc["facility_zip3"])

        afcs_ok = first_afcs is not None
        dbcs_ok = last_dbcs is not None
        leg_rows.append(
            {
                "piece_serial_hmac": hmac_piece_serial(
                    validated.mailer_id, wave_id, validated.serial_number, pepper=pepper
                ),
                "wave_id": wave_id,
                "stid": validated.stid,
                "origin_zip3": origin_z3,
                "dest_zip3": dest_z3,
                "drop_type": drop_type,
                "induction_ts_utc": induct_ts.isoformat() if induct_ts else None,
                "first_afcs_ts": first_afcs["scan_ts"].isoformat() if first_afcs else None,
                "origin_plant_facility_id": first_afcs["facility_id"] if first_afcs else None,
                "dest_dbcs_ts": last_dbcs["scan_ts"].isoformat() if last_dbcs else None,
                "dest_plant_facility_id": last_dbcs["facility_id"] if last_dbcs else None,
                "operation_code": (
                    last_dbcs["operation_code"]
                    if last_dbcs
                    else (first_afcs["operation_code"] if first_afcs else None)
                ),
                "elapsed_business_days": elapsed,
                "afcs_captured_flag": afcs_ok,
                "dbcs_captured_flag": dbcs_ok,
                "complete_leg_flag": afcs_ok and dbcs_ok,
                "crosses_sdc_flag": bool(touched_z3s & sdc_z3s),
                "crosses_mpfr_flag": bool(touched_z3s & mpfr_z3s),
            }
        )

    legs_df = pd.DataFrame(leg_rows, columns=[f.name for f in IMB_SCAN_LEGS_SCHEMA])
    legs_df = project_allowlist_columns(
        legs_df, [f.name for f in IMB_SCAN_LEGS_SCHEMA], strict=True
    )
    legs_df = apply_arrow_schema(legs_df, IMB_SCAN_LEGS_SCHEMA)
    assert_entity_grain_pii_clean(
        legs_df, entity_grain="public_facility", context="imb_seed_scan_legs"
    )

    corr_rows: list[dict[str, Any]] = []
    if not legs_df.empty:
        for (wid, oz3, dz3), g in legs_df.groupby(
            ["wave_id", "origin_zip3", "dest_zip3"], sort=True
        ):
            n_seed = int(len(g))
            n_afcs = int(g["afcs_captured_flag"].sum())
            n_dbcs = int(g["dbcs_captured_flag"].sum())
            n_comp = int(g["complete_leg_flag"].sum())
            valid_days = (
                g.loc[g["complete_leg_flag"], "elapsed_business_days"]
                .dropna()
                .to_numpy(dtype=float)
            )
            corr_rows.append(
                {
                    "wave_id": str(wid),
                    "origin_zip3": str(oz3),
                    "dest_zip3": str(dz3),
                    "k_suppressed": False,
                    "suppression_kind": "none",
                    "pieces_seeded": n_seed,
                    "pieces_afcs_captured": n_afcs,
                    "pieces_dbcs_captured": n_dbcs,
                    "pieces_complete_leg": n_comp,
                    "complete_leg_capture_rate": round(n_comp / n_seed, 6) if n_seed else None,
                    "median_business_days": (
                        round(float(np.median(valid_days)), 4) if len(valid_days) else None
                    ),
                    "p90_business_days": (
                        round(float(np.percentile(valid_days, 90)), 4) if len(valid_days) else None
                    ),
                    "crosses_sdc_flag": bool(g["crosses_sdc_flag"].any()),
                    "crosses_mpfr_flag": bool(g["crosses_mpfr_flag"].any()),
                    "transit_floor_caveat": TRANSIT_FLOOR_CAVEAT,
                }
            )

    corr_df = pd.DataFrame(corr_rows, columns=[f.name for f in IMB_CORRIDOR_SUMMARY_SCHEMA])
    if not corr_df.empty:
        corr_df = _apply_corridor_k11_suppression(corr_df, threshold=k_threshold)
    corr_df = project_allowlist_columns(
        corr_df, [f.name for f in IMB_CORRIDOR_SUMMARY_SCHEMA], strict=True
    )
    corr_df = apply_arrow_schema(corr_df, IMB_CORRIDOR_SUMMARY_SCHEMA)
    assert_entity_grain_pii_clean(
        corr_df, entity_grain="voter_aggregate", context="imb_seed_corridor_summary"
    )
    return legs_df, corr_df


def evaluate_imb_pilot_gate(
    legs_df: pd.DataFrame,
    *,
    stage: str = "stage0_smoke",
) -> dict[str, Any]:
    """Evaluate Dream #4B Stage 0 (>=9/10) or Stage 1 (>=85%) quantitative KILL gate."""
    n_total = int(len(legs_df))
    n_complete = int(legs_df["complete_leg_flag"].sum()) if n_total else 0
    rate = round(n_complete / n_total, 6) if n_total else 0.0
    if stage == "stage0_smoke":
        threshold = STAGE0_MIN_CAPTURE_RATE
        passed = n_total >= 10 and rate >= threshold
    elif stage == "stage1_pilot":
        threshold = STAGE1_MIN_CAPTURE_RATE
        passed = n_total >= 50 and rate >= threshold
    else:
        threshold = STAGE1_MIN_CAPTURE_RATE
        passed = n_total > 0 and rate >= threshold
    return {
        "stage": stage,
        "pieces_seeded": n_total,
        "pieces_complete_afcs_dbcs": n_complete,
        "capture_rate": rate,
        "threshold": threshold,
        "gate_passed": passed,
        "verdict": "PASS" if passed else "KILL_REDESIGN_WITH_MDA",
    }


def run_imb_iv_mtr_ingest(
    *,
    iv_mtr_input: Path,
    roster_csv: Path,
    out_dir: Path,
    pepper: bytes,
    modernization_parquet: Path | None = None,
    stage: str = "stage0_smoke",
) -> dict[str, Any]:
    """Execute full offline IV-MTR ingestion, receipt write, ODCS parity, and pilot gate check."""
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    records = load_iv_mtr_records(iv_mtr_input)
    roster_df = pd.read_csv(roster_csv, dtype=str)
    mod_df = pd.read_parquet(modernization_parquet) if modernization_parquet else None

    legs_df, corr_df = build_imb_seed_tables(
        records,
        roster_df,
        pepper=pepper,
        modernization_df=mod_df,
    )
    gate = evaluate_imb_pilot_gate(legs_df, stage=stage)

    raw_shas = {
        "iv_mtr_input": file_sha256(iv_mtr_input),
        "roster_csv": file_sha256(roster_csv),
    }
    if modernization_parquet:
        raw_shas["usps_modernization_facilities_2026"] = file_sha256(modernization_parquet)

    legs_pq, legs_rec = write_parquet_with_receipt(
        legs_df,
        out_root / "imb_seed_scan_legs.parquet",
        source_urls=["https://postalpro.usps.com/InformedVisibility"],
        entity_grain="public_facility",
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={"pilot_gate": gate},
    )
    verify_parquet_receipt(legs_pq)
    legs_odcs = build_odcs_contract_from_parquet(legs_pq, IMB_DATASET_SPECS["imb_seed_scan_legs"])
    assert_odcs_arrow_parity(legs_pq, legs_odcs)
    write_odcs_contract(legs_odcs, out_root / "imb_seed_scan_legs.odcs.json")

    corr_pq, corr_rec = write_parquet_with_receipt(
        corr_df,
        out_root / "imb_seed_corridor_summary.parquet",
        source_urls=["https://postalpro.usps.com/InformedVisibility"],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={"k_suppression_threshold": CORRIDOR_K_THRESHOLD, "pilot_gate": gate},
    )
    verify_parquet_receipt(corr_pq)
    corr_odcs = build_odcs_contract_from_parquet(
        corr_pq, IMB_DATASET_SPECS["imb_seed_corridor_summary"]
    )
    assert_odcs_arrow_parity(corr_pq, corr_odcs)
    write_odcs_contract(corr_odcs, out_root / "imb_seed_corridor_summary.odcs.json")

    logger.success(
        f"IV-MTR ingest complete: legs={len(legs_df):,}, corridors={len(corr_df):,}, "
        f"gate={gate['verdict']} ({gate['capture_rate']:.1%})"
    )
    return {
        "legs_rows": int(len(legs_df)),
        "corridor_rows": int(len(corr_df)),
        "pilot_gate": gate,
        "artifacts": [legs_pq.name, legs_rec.name, corr_pq.name, corr_rec.name],
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Offline USPS IV-MTR CSV/JSON ingestor and IMb spec validator ($0 track)."
    )
    parser.add_argument("--iv-mtr-input", type=Path, required=True)
    parser.add_argument("--roster-csv", type=Path, required=True)
    parser.add_argument("--modernization-parquet", type=Path, default=None)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument(
        "--stage",
        choices=("stage0_smoke", "stage1_pilot", "stage2_season"),
        default="stage0_smoke",
    )
    args = parser.parse_args(argv)
    raw_pepper = os.environ.get("IMB_SEED_HMAC_PEPPER", "").strip()
    if len(raw_pepper) < 32:
        raise RuntimeError("Set IMB_SEED_HMAC_PEPPER (>= 32 chars) in environment before ingest.")
    pepper = bytes.fromhex(raw_pepper) if len(raw_pepper) == 64 else raw_pepper.encode("utf-8")
    run_imb_iv_mtr_ingest(
        iv_mtr_input=args.iv_mtr_input,
        roster_csv=args.roster_csv,
        modernization_parquet=args.modernization_parquet,
        out_dir=args.out_dir,
        pepper=pepper,
        stage=args.stage,
    )


if __name__ == "__main__":
    main()
