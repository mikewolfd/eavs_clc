"""EAC Policy Survey Time Series v2.0 (2008–2024) ingestion and bitemporal ERIC timeline.

Ingests `Policy_Survey_Time_Series_2008_2024.xlsx`, masks all five survey sentinels
(`-100/-88/-77/-66/-55` plus text/stringified variants) into nullable Arrow columns with a
sparse sentinel ledger, derives analytical policy indicators (`eac_selfreported_autoreg_tier`,
`has_voter_id`, `voter_id_policy`), and joins an audited bitemporal ERIC timeline.

GUARDRAILS:
- DO NOT treat `eac_selfreported_autoreg_tier` as statutory Automatic Voter Registration (AVR)
  status: it reflects unverified state Policy Survey self-reports (e.g., AR/FL/SC/SD self-report
  opt-out responses while statutory AVR states such as VT/NY report not available). Always pair
  with external statutory AVR sources before causal or policy-classification claims.
- DO NOT use `ineligsource_eric` as an ERIC membership indicator: it is retained verbatim
  after `-55` cleaning ONLY as raw survey telemetry (`-55` pre-2020; 7+ errors in 2024:
  false positives `AL, LA, WV, MS`, false negatives `IL, MA, NJ`). Always use
  `derive_eric_cycle_membership()` / `eric_member_election_day` / `eric_member_intercycle`.
- `idreq_photo` (`1=Yes, 2=No`) carries `-77` (valid skip) where `idreq_use == 2`; valid
  skips are nulled to `<NA>` (never conflated into `2`). Use `has_voter_id`/`voter_id_policy`.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
import re

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.config import CLEANED_DATA_DIR, RAW_DATA_DIR
from eavs.download import (
    blocked_network_transport,
    build_http_client,
    download_verified_file,
    url_filename,
)
from eavs.fips import EAVS_STATE_ABBRS as EAVS_STATE_ABBRS
from eavs.fips import normalize_state_full
from eavs.io import (
    apply_arrow_schema,
    is_exact_int_array,
    normalize_year_state_keys,
    to_arrow_string,
    write_parquet_atomic,
)
from eavs.io import federal_general_election_day as federal_general_election_day

POLICY_MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "policy_survey_manifest.json"
ERIC_TIMELINE_PATH: Path = Path(__file__).parent / "assets" / "eric_membership_timeline.csv"
POLICY_PARQUET_PATH: Path = CLEANED_DATA_DIR / "policy_survey.parquet"

ERIC_INTERCYCLE_STATUSES: tuple[str, ...] = (
    "exited_mid_cycle",
    "full_cycle_member",
    "joined_mid_cycle",
    "non_member",
    "rejoined_mid_cycle",
)

# Exact Policy Survey numeric and text sentinels (EAVS Time Series User Guide v2.1).
POLICY_SENTINELS: dict[int, str] = {
    -100: "refused",
    -88: "not_applicable",
    -77: "valid_skip",
    -66: "no_applicable_election",
    -55: "not_covered",
}
POLICY_TEXT_SENTINELS: dict[str, int] = {
    "REFUSED": -100,
    "DOES NOT APPLY": -88,
    "NOT APPLICABLE": -88,
    "VALID SKIP": -77,
    "NO APPLICABLE ELECTION": -66,
    "ITEM NOT COVERED IN POLICY SURVEY YEAR": -55,
}
_ALL_STR_SENTINELS: dict[str, int] = {
    **POLICY_TEXT_SENTINELS,
    **{s: code for code in POLICY_SENTINELS for s in (str(code), f"{code}.0")},
}
_TEXT_TO_STR_CODE: dict[str, str] = {k: str(v) for k, v in POLICY_TEXT_SENTINELS.items()}

POLICY_STRING_COLUMNS: tuple[str, ...] = tuple(
    "autoreg_oth_str cure_deadline maildeadline_postmark "
    "maildeadline_receipt maildeadline_com".split()
)
POLICY_EXTRACT_COLUMNS: tuple[str, ...] = tuple(
    (
        "autoreg_use autoreg_optoutinter autoreg_optinout autoreg_optoutmail autoreg_automatic "
        "autoreg_oth autoreg_notavailable autoreg_oth_str "
        "cure_use cureerr_nomatchsign cureerr_misssign cureerr_misswitsign cureerr_missdoc "
        "cureerr_oth cure_deadline curenotif_mail curenotif_email curenotif_phone "
        "curenotif_online curenotif_oth "
        "maildeadline_postmark maildeadline_notpostmark maildeadline_receipt maildeadline_com "
        "sdr_use sdr_when_ed sdr_when_ev sdr_when_overlap sdr_when_oth "
        "sdr_loc_eo sdr_loc_allpolls sdr_loc_somepolls sdr_loc_oth "
        "dropbox_use dropbox_quant reg_database allmail_use allmail_statejuris "
        "idreq_use idreq_photo ineligsource_eric"
    ).split()
)
POLICY_NUMERIC_COLUMNS: tuple[str, ...] = tuple(
    c for c in POLICY_EXTRACT_COLUMNS if c not in POLICY_STRING_COLUMNS
)
REG_DATABASE_TYPE_MAP: dict[int, str] = {1: "top_down", 2: "bottom_up", 3: "hybrid"}

ERIC_TIMELINE_COLUMNS: tuple[str, ...] = tuple(
    "state_abbr state_fips membership_spell join_date join_date_precision "
    "exit_announced_date exit_effective_date exit_operational_date "
    "primary_source_url notes".split()
)
ERIC_DERIVED_COLUMNS: tuple[str, ...] = tuple(
    "eric_member_election_day eric_member_intercycle eric_membership_spell eric_join_date "
    "eric_exit_announced_date eric_exit_effective_date eric_exit_operational_date".split()
)
_VALID_JOIN_PRECISIONS = frozenset({"day", "month", "year"})
_FIPS2_RE = re.compile(r"^\d{2}$")


def _parse_iso(val: object, *, field: str, label: str) -> date | None:
    if val is None or pd.isna(val) or not str(val).strip():
        return None
    text = str(val).strip()
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO date {text!r} for {field} ({label}).") from exc


@dataclass(frozen=True)
class _EricSpell:
    spell: int
    join_dt: date
    exit_ann: date | None
    exit_eff: date | None
    exit_op: date | None

    @classmethod
    def from_row(cls, row: dict[str, object], *, spell_num: int, label: str) -> _EricSpell:
        join_dt = _parse_iso(row["join_date"], field="join_date", label=label)
        if join_dt is None:
            raise ValueError(f"Missing required join_date for {label}.")
        fields = ("exit_announced_date", "exit_effective_date", "exit_operational_date")
        ann, eff, op = (_parse_iso(row[f], field=f, label=label) for f in fields)
        return cls(spell=spell_num, join_dt=join_dt, exit_ann=ann, exit_eff=eff, exit_op=op)

    def meta_tuple(self) -> tuple[int, str, str | None, str | None, str | None]:
        exits = (self.exit_ann, self.exit_eff, self.exit_op)
        return (
            self.spell,
            self.join_dt.isoformat(),
            *(d.isoformat() if d else None for d in exits),
        )


def _rows_to_arrow_frame(
    rows: list[tuple[object, ...]],
    schema: pa.Schema,
) -> pd.DataFrame:
    return apply_arrow_schema(pd.DataFrame(rows, columns=list(schema.names)), schema)


_ERIC_TIMELINE_SCHEMA: pa.Schema = pa.schema(
    [
        (col, pa.int64() if col == "membership_spell" else pa.string())
        for col in ERIC_TIMELINE_COLUMNS
    ]
)
_ERIC_CYCLE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("eric_member_election_day", pa.bool_()),
        ("eric_member_intercycle", pa.string()),
        ("eric_membership_spell", pa.int64()),
        ("eric_join_date", pa.string()),
        ("eric_exit_announced_date", pa.string()),
        ("eric_exit_effective_date", pa.string()),
        ("eric_exit_operational_date", pa.string()),
    ]
)
_SENTINEL_LEDGER_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("variable", pa.string()),
        ("sentinel_code", pa.int64()),
        ("sentinel_label", pa.string()),
    ]
)


def _arrow_select(
    conds: Sequence[pd.Series], choices: Sequence[object], index: pd.Index, pa_type: pa.DataType
) -> pd.Series:
    masks = [c.fillna(False).to_numpy(dtype=bool) for c in conds]
    arr = np.select(masks, np.array(choices, dtype=object), default=None)
    return pd.Series(arr, index=index, dtype=pd.ArrowDtype(pa_type))


def load_policy_survey_manifest(manifest_path: Path | None = None) -> dict[str, object]:
    """Load and validate the EAC Policy Survey JSON manifest."""
    target = POLICY_MANIFEST_PATH if manifest_path is None else Path(manifest_path)
    data = json.loads(target.read_text(encoding="utf-8"))
    req = {"dataset", "version", "format", "sheet", "years", "url", "sha256sum"}
    if missing := sorted(req - set(data)):
        raise ValueError(f"Policy Survey manifest {target} missing key(s): {missing}")
    return data


def manifest_raw_path(
    raw_dir: Path | None = None,
    manifest_path: Path | None = None,
    *,
    manifest: dict[str, object] | None = None,
) -> Path:
    """Return the canonical local raw file path derived from the Policy Survey manifest."""
    resolved = (
        manifest
        if manifest is not None
        else load_policy_survey_manifest(
            POLICY_MANIFEST_PATH if manifest_path is None else Path(manifest_path)
        )
    )
    base_dir = RAW_DATA_DIR if raw_dir is None else Path(raw_dir)
    filename = url_filename(str(resolved["url"]))
    return base_dir / "policy_survey" / str(resolved["version"]) / filename


def load_eric_timeline(path: Path = ERIC_TIMELINE_PATH) -> pd.DataFrame:
    """Load and validate the audited bitemporal ERIC membership interval CSV."""
    csv_path = Path(path)
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != ERIC_TIMELINE_COLUMNS:
            raise ValueError(f"ERIC timeline {csv_path} columns != {ERIC_TIMELINE_COLUMNS}.")
        rows = list(reader)
    if not rows:
        raise ValueError(f"ERIC timeline {csv_path} contains no membership spells.")

    cleaned_rows: list[tuple[object, ...]] = []
    seen_keys: set[tuple[str, int]] = set()
    fips_by_state: dict[str, str] = {}
    by_state: dict[str, list[_EricSpell]] = {}

    for i, raw in enumerate(rows, start=2):
        st = (raw["state_abbr"] or "").strip().upper()
        if st not in EAVS_STATE_ABBRS:
            raise ValueError(f"Invalid or unknown state_abbr {raw['state_abbr']!r} at row {i}.")
        fips = (raw["state_fips"] or "").strip()
        if not _FIPS2_RE.match(fips):
            raise ValueError(f"Invalid 2-digit state_fips {fips!r} for {st} row {i}.")
        if fips_by_state.setdefault(st, fips) != fips:
            raise ValueError(f"Inconsistent state_fips for {st}: {fips_by_state[st]} vs {fips}.")
        spell_raw = (raw["membership_spell"] or "").strip()
        if not spell_raw.isdigit() or (spell_num := int(spell_raw)) < 1:
            raise ValueError(f"Invalid membership_spell {spell_raw!r} at row {i}.")
        if (st, spell_num) in seen_keys:
            raise ValueError(f"Duplicate ERIC timeline primary key ({st!r}, {spell_num}) row {i}.")
        seen_keys.add((st, spell_num))

        label = f"{st} spell {spell_num}"
        sp = _EricSpell.from_row(raw, spell_num=spell_num, label=label)
        precision = (raw["join_date_precision"] or "").strip().lower()
        if precision not in _VALID_JOIN_PRECISIONS:
            raise ValueError(f"Invalid join_date_precision {precision!r} for {label}.")
        if any(dt is not None and dt < sp.join_dt for dt in (sp.exit_ann, sp.exit_eff, sp.exit_op)):
            raise ValueError(f"Exit date precedes join_date ({sp.join_dt}) for {label}.")
        if sp.exit_eff and (
            (sp.exit_ann and sp.exit_ann > sp.exit_eff) or (sp.exit_op and sp.exit_op > sp.exit_eff)
        ):
            raise ValueError(f"Announced/operational exit exceeds exit_effective_date for {label}.")
        source_url = (raw["primary_source_url"] or "").strip()
        if not source_url.startswith("https://"):
            raise ValueError(f"primary_source_url must start with https:// for {label}.")

        by_state.setdefault(st, []).append(sp)
        meta = sp.meta_tuple()
        notes = (raw["notes"] or "").strip() or None
        cleaned_rows.append((st, fips, meta[0], meta[1], precision, *meta[2:], source_url, notes))

    for st, spells in by_state.items():
        ordered = sorted(spells, key=lambda s: s.spell)
        for prev, curr in zip(ordered, ordered[1:], strict=False):
            ends = [d for d in (prev.exit_eff, prev.exit_op) if d is not None]
            if not ends or max(ends) > curr.join_dt:
                raise ValueError(f"Overlapping ERIC spells for {st}: {prev.spell} vs {curr.spell}.")

    return _rows_to_arrow_frame(cleaned_rows, _ERIC_TIMELINE_SCHEMA)


def derive_eric_cycle_membership(
    timeline_df: pd.DataFrame | None = None,
    *,
    years: Sequence[int] = (2012, 2014, 2016, 2018, 2020, 2022, 2024, 2026),
    states: Sequence[str] | None = None,
    use_operational_exit: bool = True,
) -> pd.DataFrame:
    """Derive cycle-level ERIC membership for each `(Year, State_Abbr)` from bitemporal spells.

    Evaluates `(t_start, t_end]` between consecutive federal general election days, using
    `exit_operational_date` when `use_operational_exit=True` and non-null else
    `exit_effective_date`. Note: `eric_exit_*` dates are spell-level metadata carried on
    every cycle row overlapping that spell; filter on
    `eric_member_intercycle == "exited_mid_cycle"` to identify mid-cycle exits.
    """
    timeline = load_eric_timeline() if timeline_df is None else timeline_df
    req = set(ERIC_TIMELINE_COLUMNS[:8]) - {"state_fips", "join_date_precision"}
    if missing := sorted(req - set(timeline.columns)):
        raise ValueError(f"ERIC timeline DataFrame missing required column(s): {missing}")
    if timeline.duplicated(subset=["state_abbr", "membership_spell"]).any():
        raise ValueError("ERIC timeline contains duplicate (state_abbr, membership_spell) rows.")

    year_windows = [
        (y, federal_general_election_day(y - 2), federal_general_election_day(y))
        for y in dict.fromkeys(int(y) for y in years)
    ]
    target_states = (
        sorted(EAVS_STATE_ABBRS)
        if states is None
        else list(dict.fromkeys(str(s).strip().upper() for s in states))
    )

    spells_by_state: dict[str, list[tuple[_EricSpell, date | None]]] = {}
    for row in timeline.sort_values(["state_abbr", "membership_spell"]).to_dict(orient="records"):
        st = str(row["state_abbr"]).strip().upper()
        spell_num = int(row["membership_spell"])
        sp = _EricSpell.from_row(row, spell_num=spell_num, label=f"{st} spell {spell_num}")
        eff_end = sp.exit_op if (use_operational_exit and sp.exit_op is not None) else sp.exit_eff
        spells_by_state.setdefault(st, []).append((sp, eff_end))

    out_rows: list[tuple[object, ...]] = []
    for year, t_start, t_end in year_windows:
        for st in target_states:
            pairs = spells_by_state.get(st, ())
            active = [sp for sp, e in pairs if sp.join_dt <= t_end and (e is None or e > t_end)]
            if len(active) > 1:
                raise ValueError(f"Multiple overlapping ERIC spells active for {st} on {t_end}.")
            if active:
                rel: _EricSpell | None = active[0]
                member_ed = True
                intercycle = (
                    "full_cycle_member"
                    if rel.join_dt <= t_start
                    else ("rejoined_mid_cycle" if rel.spell >= 2 else "joined_mid_cycle")
                )
            else:
                member_ed = False
                exited = [
                    sp for sp, e in pairs if sp.join_dt <= t_end and e and t_start < e <= t_end
                ]
                intercycle, rel = (
                    ("exited_mid_cycle", exited[-1]) if exited else ("non_member", None)
                )

            meta = rel.meta_tuple() if rel else (None, None, None, None, None)
            out_rows.append((year, st, member_ed, intercycle, *meta))

    out = _rows_to_arrow_frame(out_rows, _ERIC_CYCLE_SCHEMA)
    return out.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)


def download_policy_survey(
    *,
    raw_dir: Path | None = None,
    manifest_path: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> Path:
    """Download and SHA-256-verify the EAC Policy Survey workbook via `eavs.download`."""
    m = load_policy_survey_manifest(manifest_path)
    dest = manifest_raw_path(raw_dir=RAW_DATA_DIR if raw_dir is None else raw_dir, manifest=m)
    url, sha, label = str(m["url"]), str(m["sha256sum"]), f"EAC Policy Survey v{m['version']}"
    effective_transport = blocked_network_transport() if offline else transport
    with build_http_client(transport=effective_transport) as client:
        return download_verified_file(url, dest, sha, client=client, label=label, offline=offline)


def _clean_policy_sentinels(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Null Policy Survey sentinels (-100/-88/-77/-66/-55 + text) and emit sparse ledger."""
    cleaned = df.copy()
    years, states = cleaned["Year"].tolist(), cleaned["State_Abbr"].tolist()
    ledger_rows: list[tuple[object, ...]] = []
    unexpected_negatives: dict[str, list[float]] = {}

    for col in POLICY_NUMERIC_COLUMNS:
        series = cleaned[col]
        if pd.api.types.is_numeric_dtype(series.dtype) and not pd.api.types.is_bool_dtype(series):
            num_series = pd.to_numeric(series, errors="coerce")
        else:
            s_text = to_arrow_string(series).str.strip()
            num_series = pd.to_numeric(
                s_text.str.upper().replace(_TEXT_TO_STR_CODE), errors="coerce"
            )
            if (bad := s_text.notna() & (s_text != "") & num_series.isna()).any():
                raise ValueError(
                    f"Unparseable value(s) in {col!r}: {s_text[bad].unique().tolist()}"
                )

        arr = num_series.to_numpy(dtype=np.float64, na_value=np.nan)
        is_sent = (~np.isnan(arr)) & np.isin(arr, list(POLICY_SENTINELS))
        for idx in np.flatnonzero(is_sent):
            code = int(arr[idx])
            ledger_rows.append((years[idx], states[idx], col, code, POLICY_SENTINELS[code]))
        if (bad_neg := (~np.isnan(arr)) & (arr < 0) & (~is_sent)).any():
            unexpected_negatives[col] = sorted({float(v) for v in arr[bad_neg]})

        valid = num_series.mask(pd.Series(is_sent, index=cleaned.index))
        non_na = valid.dropna()
        if is_exact_int_array(non_na):
            cleaned[col] = valid.astype("Float64").astype("Int64").astype(pd.ArrowDtype(pa.int64()))
        else:
            cleaned[col] = valid.astype("Float64").astype(pd.ArrowDtype(pa.float64()))

    if unexpected_negatives:
        raise ValueError(f"Unexpected non-sentinel negative value(s): {unexpected_negatives}")

    for col in POLICY_STRING_COLUMNS:
        s_clean = to_arrow_string(cleaned[col]).str.strip()
        codes = s_clean.str.upper().map(_ALL_STR_SENTINELS)
        for idx in np.flatnonzero(codes.notna().to_numpy()):
            code = int(codes.iloc[idx])
            ledger_rows.append((years[idx], states[idx], col, code, POLICY_SENTINELS[code]))
        cleaned[col] = s_clean.mask(codes.notna() | (s_clean == ""))

    ledger = _rows_to_arrow_frame(ledger_rows, _SENTINEL_LEDGER_SCHEMA)
    if not ledger.empty:
        ledger = ledger.sort_values(["Year", "State_Abbr", "variable"], kind="mergesort")
        ledger = ledger.reset_index(drop=True)
    return cleaned, ledger


def _add_derived_policy_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Attach analytical derived policy indicators onto the cleaned Policy Survey table.

    Note: `eac_selfreported_autoreg_tier` summarizes unverified state Policy Survey self-reports
    (e.g., AR/FL/SC/SD self-report opt-out while VT/NY report not available), NOT statutory AVR
    status.
    """
    out = df.copy()
    eq = out.__getitem__
    optout_cols = ["autoreg_optoutinter", "autoreg_optoutmail", "autoreg_automatic", "autoreg_oth"]
    is_optout = out[optout_cols].eq(1).fillna(False).any(axis=1)
    out["eac_selfreported_autoreg_tier"] = _arrow_select(
        [is_optout, eq("autoreg_optinout") == 1, eq("autoreg_notavailable") == 1],
        ["optout_avr", "prompted_optinout_only", "none"],
        out.index,
        pa.string(),
    )
    yes_no_map = {
        "has_ballot_curing": "cure_use",
        "has_sdr": "sdr_use",
        "has_dropbox": "dropbox_use",
        "has_allmail": "allmail_use",
        "has_voter_id": "idreq_use",
    }
    for dst, src in yes_no_map.items():
        out[dst] = _arrow_select([eq(src) == 1, eq(src) == 2], [True, False], out.index, pa.bool_())

    out["reg_database_type"] = _arrow_select(
        [eq("reg_database") == k for k in REG_DATABASE_TYPE_MAP],
        list(REG_DATABASE_TYPE_MAP.values()),
        out.index,
        pa.string(),
    )
    out["is_statewide_allmail"] = _arrow_select(
        [
            (eq("allmail_use") == 1).fillna(False) & (eq("allmail_statejuris") == 1).fillna(False),
            (eq("allmail_use") == 2).fillna(False) | (eq("allmail_statejuris") == 2).fillna(False),
        ],
        [True, False],
        out.index,
        pa.bool_(),
    )
    req_id = (eq("idreq_use") == 1).fillna(False)
    out["voter_id_policy"] = _arrow_select(
        [
            req_id & (eq("idreq_photo") == 1).fillna(False),
            req_id & (eq("idreq_photo") == 2).fillna(False),
            eq("idreq_use") == 2,
        ],
        ["photo_id", "non_photo_id", "none"],
        out.index,
        pa.string(),
    )
    return out


def join_policy_and_eric(
    policy_df: pd.DataFrame,
    eric_cycle_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Left-join audited cycle-level ERIC membership onto Policy Survey on `(Year, State_Abbr)`."""
    base = normalize_year_state_keys(policy_df, context="policy_df").drop(
        columns=[c for c in ERIC_DERIVED_COLUMNS if c in policy_df.columns], errors="ignore"
    )
    if eric_cycle_df is None:
        eric_right = derive_eric_cycle_membership(
            years=base["Year"].unique().tolist(), states=base["State_Abbr"].unique().tolist()
        )
    else:
        eric_norm = normalize_year_state_keys(eric_cycle_df, context="eric_cycle_df")
        cols = ["Year", "State_Abbr", *[c for c in ERIC_DERIVED_COLUMNS if c in eric_norm.columns]]
        eric_right = eric_norm[cols]

    merged = base.merge(eric_right, on=["Year", "State_Abbr"], how="left", validate="one_to_one")
    if len(merged) != len(base):
        raise RuntimeError(f"Policy/ERIC join changed row count ({len(base)} -> {len(merged)}).")
    return merged


def clean_policy_survey(
    raw_path: Path | None = None,
    out_path: Path | None = POLICY_PARQUET_PATH,
    *,
    raw_dir: Path | None = None,
    eric_timeline_path: Path = ERIC_TIMELINE_PATH,
) -> pd.DataFrame:
    """Clean EAC Policy Survey v2.0 (2008–2024), join audited ERIC timeline, and write Parquet."""
    manifest = load_policy_survey_manifest()
    data_path = (
        manifest_raw_path(raw_dir=raw_dir, manifest=manifest)
        if raw_path is None
        else Path(raw_path)
    )
    if not data_path.exists():
        raise FileNotFoundError(
            f"Policy Survey raw file not found: {data_path}. Run download_policy_survey() first."
        )

    logger.info(f"Loading Policy Survey raw file: {data_path}")
    raw_df = (
        pd.read_csv(data_path, dtype_backend="pyarrow")
        if data_path.suffix.lower() == ".csv"
        else pd.read_excel(
            data_path, sheet_name=str(manifest["sheet"]), engine="calamine", dtype_backend="pyarrow"
        )
    )

    required_raw = ("Year", "STATE", "STATE_FULL", *POLICY_EXTRACT_COLUMNS)
    if missing := [c for c in required_raw if c not in raw_df.columns]:
        raise RuntimeError(
            f"{len(missing)} expected Policy Survey column(s) absent: {sorted(missing)}"
        )

    df = raw_df[list(required_raw)].rename(
        columns={"STATE": "State_Abbr", "STATE_FULL": "State_Full"}
    )
    df = normalize_year_state_keys(df, context="Policy Survey")
    df["State_Full"] = to_arrow_string(df["State_Full"]).str.strip()
    df = normalize_state_full(df)

    df, sentinel_ledger = _clean_policy_sentinels(df)
    df = _add_derived_policy_columns(df)
    eric_cycle_df = derive_eric_cycle_membership(
        load_eric_timeline(eric_timeline_path),
        years=df["Year"].unique().tolist(),
        states=df["State_Abbr"].unique().tolist(),
    )
    df = join_policy_and_eric(df, eric_cycle_df)
    df = df.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)

    if any((df[c] < 0).fillna(False).any() for c in POLICY_NUMERIC_COLUMNS):
        raise ValueError("Negative values remain after Policy Survey sentinel cleaning.")

    if out_path is not None:
        target = write_parquet_atomic(df, Path(out_path), single_row_group=True)
        write_parquet_atomic(
            sentinel_ledger,
            target.with_name(f"{target.stem}_sentinels.parquet"),
            single_row_group=True,
        )
        logger.info(
            f"Saved {len(df)}x{len(df.columns)} + {len(sentinel_ledger)} sentinels: {target}"
        )
    return df


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download/clean EAC Policy Survey v2.0 + ERIC.")
    parser.add_argument("--download-only", action="store_true", help="Download and verify only.")
    parser.add_argument("--clean-only", action="store_true", help="Clean existing file only.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached raw workbook SHA-256 offline (zero HTTP) before cleaning.",
    )
    parser.add_argument("--raw-path", type=Path, default=None, help="Local raw .xlsx/.csv path.")
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help=(
            "Root raw data directory containing policy_survey/ "
            f"(default: {RAW_DATA_DIR}; mutually exclusive with --raw-path)."
        ),
    )
    parser.add_argument("--out-path", type=Path, default=POLICY_PARQUET_PATH, help="Output path.")
    args = parser.parse_args(argv)
    if args.download_only and args.clean_only:
        parser.error("--download-only and --clean-only are mutually exclusive.")
    if args.download_only and args.raw_path is not None:
        parser.error("--download-only cannot be combined with --raw-path.")
    if args.raw_path is not None and args.raw_dir is not None:
        parser.error("--raw-path and --raw-dir are mutually exclusive.")
    if args.skip_downloads and args.clean_only:
        parser.error("--skip-downloads and --clean-only are mutually exclusive.")

    raw_file = args.raw_path
    if not args.clean_only and raw_file is None:
        raw_file = download_policy_survey(raw_dir=args.raw_dir, offline=args.skip_downloads)
    if not args.download_only:
        df = clean_policy_survey(raw_path=raw_file, out_path=args.out_path, raw_dir=args.raw_dir)
        logger.success(f"Policy Survey complete: {len(df)} rows × {len(df.columns)} cols.")


if __name__ == "__main__":
    main()
