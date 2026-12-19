"""FEC certified federal general-election results benchmark connector (2022 & 2024).

Tier A zero-key connector parsing official Federal Election Commission (FEC) certified
results Excel workbooks strictly via ``pandas.read_excel(..., engine="calamine")`` (zero
``openpyxl`` runtime dependency):

- **2024 Presidential General Election**:
  ``https://www.fec.gov/documents/5645/2024presgeresults.xlsx`` (wide 31-column candidate
  matrix with no party column; melted to long candidate rows and summarized to
  ``(Year=2024, State_Abbr)`` with ``fec_pres_total_votes``, top-two candidate shares,
  write-in totals, and ``NONE OF THESE CANDIDATES`` totals).
- **2022 Federal Elections**:
  ``https://www.fec.gov/documents/5676/federalelections2022.xlsx`` (11-sheet workbook;
  note that ``federalelections2024.xlsx`` is not yet published by the FEC and
  ``/federal-elections-2024/`` returns HTTP 404).

Handles empirically verified real-workbook quirks:
- 2024 presidential matrix footer rows (``Total:``, ``Percentage:``, FEC contact block)
  and missing party column.
- 2022 Senate/House sheets with leading unnamed/numeric column 0 (``1`` / ``Unnamed: 0``),
  trailing spaces in headers (``'GENERAL VOTES '``), literal ``'n/a'`` values on subtotal
  and ``Scattered`` write-in rows, section headers (``DISTRICT 1``), fusion-candidate
  ``'Combined Parties:'`` subtotal rows (CT/NY), ``'Unopposed'`` general-election strings
  (FL-05, LA-04), whitespace-only vote cells, and unexpired-term concurrent races
  (CA/OK Senate, IN-02 House) excluded from single-ballot state turnout totals to prevent
  double-counting voters.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
import re
from typing import Literal

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.fips import EAVS_STATE_ABBRS
from eavs.io import apply_arrow_schema, file_sha256, normalize_year_state_keys

CONNECTOR_NAME: str = "benchmarks_turnout_fec"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "benchmarks/fec"

FEC_2024_PRES_FILENAME: str = "2024presgeresults.xlsx"
FEC_2022_FED_FILENAME: str = "federalelections2022.xlsx"

FEC_2024_PRES_URL: str = f"https://www.fec.gov/documents/5645/{FEC_2024_PRES_FILENAME}"
FEC_2022_FED_URL: str = f"https://www.fec.gov/documents/5676/{FEC_2022_FED_FILENAME}"

FEC_URLS: dict[str, str] = {
    "pres_2024": FEC_2024_PRES_URL,
    "fed_2022": FEC_2022_FED_URL,
}

_NULL_TOKENS: frozenset[str] = frozenset({"", "na", "n/a", "nan", "none", "null", "-", "*", "#"})
_DISTRICT_BANNER_RE = re.compile(r"^DISTRICT\s+\S+", re.IGNORECASE)

FEC_PRES_2024_CANDIDATES_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("office", pa.string()),
        ("candidate", pa.string()),
        ("is_writein", pa.bool_()),
        ("is_none_of_these", pa.bool_()),
        ("votes", pa.int64()),
        ("state_total_votes", pa.int64()),
        ("vote_share", pa.float64()),
    ]
)

FEC_CONGRESS_2022_CANDIDATES_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("office", pa.string()),
        ("district", pa.string()),
        ("is_unexpired_term", pa.bool_()),
        ("fec_id", pa.string()),
        ("candidate_name", pa.string()),
        ("party", pa.string()),
        ("incumbent", pa.bool_()),
        ("is_writein", pa.bool_()),
        ("general_votes", pa.int64()),
        ("general_unopposed", pa.bool_()),
        ("general_pct", pa.float64()),
        ("general_winner", pa.bool_()),
        ("ge_runoff_votes", pa.int64()),
    ]
)

FEC_STATE_SUMMARY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("electoral_votes", pa.int64()),
        ("fec_pres_total_votes", pa.int64()),
        ("named_candidate_votes", pa.int64()),
        ("writein_votes", pa.int64()),
        ("none_of_these_votes", pa.int64()),
        ("top_candidate", pa.string()),
        ("top_candidate_votes", pa.int64()),
        ("top_candidate_share", pa.float64()),
        ("runner_up_candidate", pa.string()),
        ("runner_up_votes", pa.int64()),
        ("runner_up_share", pa.float64()),
        ("margin_votes", pa.int64()),
        ("margin_pct", pa.float64()),
        ("pres_candidate_count", pa.int64()),
        ("fec_senate_total_votes", pa.int64()),
        ("fec_senate_unexpired_votes", pa.int64()),
        ("fec_senate_candidate_count", pa.int64()),
        ("fec_house_total_votes", pa.int64()),
        ("fec_house_unopposed_districts", pa.int64()),
        ("fec_house_candidate_count", pa.int64()),
        ("fec_highest_office_votes", pa.int64()),
    ]
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "fec_state_summary": DatasetSpec(
        dataset_id="benchmarks_fec_state_summary",
        table_name="fec_state_summary",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Unexpired-term concurrent Senate/House races (e.g. CA/OK Senate, IN-02 House) are "
            "isolated from single-ballot turnout totals to prevent double-counting voters.",
            "federalelections2024.xlsx is not yet published by FEC; 2024 covers certified "
            "Presidential totals and 2022 covers certified Senate/House totals.",
        ),
        description=(
            "State-by-cycle FEC certified federal general-election turnout, margin, and "
            "highest-office vote benchmarks (2022 congressional & 2024 presidential)."
        ),
        physical_name="fec_state_summary.parquet",
        tags=("benchmarks", "fec", "turnout", "federal-elections"),
    ),
    "fec_pres_2024_candidates": DatasetSpec(
        dataset_id="benchmarks_fec_pres_2024_candidates",
        table_name="fec_pres_2024_candidates",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "candidate"),
        relationships=(_STATE_DIM_REL,),
        description=(
            "Candidate-level FEC 2024 certified Presidential general-election vote totals and "
            "state vote shares."
        ),
        physical_name="fec_pres_2024_candidates.parquet",
        tags=("benchmarks", "fec", "presidential", "candidates"),
    ),
    "fec_congress_2022_candidates": DatasetSpec(
        dataset_id="benchmarks_fec_congress_2022_candidates",
        table_name="fec_congress_2022_candidates",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Preserves separate fusion-party candidate lines (CT/NY) while stripping FEC "
            "'Combined Parties:' subtotal rows.",
        ),
        description=(
            "Candidate-level FEC 2022 certified U.S. Senate and House general-election results "
            "with canonical FEC candidate identifiers (fec_id)."
        ),
        physical_name="fec_congress_2022_candidates.parquet",
        tags=("benchmarks", "fec", "congress", "candidates"),
    ),
}


def _clean_text(value: object) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return None if text.lower() in _NULL_TOKENS else text


def _parse_vote_cell(value: object) -> tuple[int | None, bool]:
    """Parse an FEC vote cell, returning ``(votes_or_none, is_unopposed)`` safely."""
    if value is None or pd.isna(value):
        return None, False
    text = str(value).strip()
    low = text.lower()
    if low == "unopposed":
        return None, True
    if low in _NULL_TOKENS:
        return None, False
    cleaned = text.replace(",", "").replace(" ", "")
    if cleaned.lower() in _NULL_TOKENS:
        return None, False
    try:
        return int(cleaned), False
    except ValueError:
        pass
    try:
        fval = float(cleaned)
    except ValueError:
        return None, False
    if fval != int(fval):
        return None, False
    return int(fval), False


def _parse_float_cell(value: object) -> float | None:
    text = _clean_text(value)
    if text is None:
        return None
    cleaned = text.rstrip("%").replace(",", "").strip()
    try:
        fval = float(cleaned)
    except ValueError:
        return None
    return fval / 100.0 if text.endswith("%") else fval


def _is_unnamed_index_col(col: object) -> bool:
    text = str(col).strip()
    if not text:
        return True
    if text.lower().startswith("unnamed:"):
        return True
    return text.isdigit()


def _find_sheet_by_office(sheet_names: Sequence[str], office: Literal["senate", "house"]) -> str:
    """Resolve FEC 2022 Senate or House results sheet flexibly across real & test names."""
    matches: list[tuple[int, str]] = []
    for name in sheet_names:
        low = name.strip().lower()
        if office not in low:
            continue
        if "by party" in low or "table " in low or "publication" in low or "special" in low:
            continue
        rank = 0 if "result" in low else 1
        matches.append((rank, name))
    if not matches:
        raise ValueError(
            f"Could not locate FEC 2022 {office!r} results sheet among {list(sheet_names)}."
        )
    matches.sort()
    return matches[0][1]


def _is_writein_candidate(party: str | None, candidate_name: str | None) -> bool:
    p_up = (party or "").strip().upper()
    if p_up == "W" or p_up.startswith("W(") or p_up.startswith("W/"):
        return True
    name_low = (candidate_name or "").strip().lower()
    return "scattered" in name_low or "write-in" in name_low or "write in" in name_low


def clean_fec_2024_pres(xlsx_path: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse ``2024presgeresults.xlsx`` via calamine into ``(state_summary, candidate_long)``."""
    path = Path(xlsx_path)
    raw = pd.read_excel(path, sheet_name=0, engine="calamine", dtype=str, keep_default_na=False)
    if raw.empty:
        return (
            apply_arrow_schema(pd.DataFrame(), FEC_STATE_SUMMARY_SCHEMA),
            apply_arrow_schema(pd.DataFrame(), FEC_PRES_2024_CANDIDATES_SCHEMA),
        )

    df = raw.copy()
    df.columns = [str(c).strip() for c in df.columns]
    cols_upper = {c.upper(): c for c in df.columns}
    if "STATE" not in cols_upper:
        raise ValueError(f"FEC 2024 pres workbook {path} missing required 'STATE' column.")

    state_col = cols_upper["STATE"]
    total_col = cols_upper.get("TOTAL VOTES")
    ev_col = cols_upper.get("ELECTORAL VOTES")

    candidate_cols: list[str] = []
    writein_cols: list[str] = []
    none_cols: list[str] = []
    for col in df.columns:
        up = col.upper()
        if col in {state_col, total_col, ev_col}:
            continue
        if up.startswith("ELECTORAL VOTE") or _is_unnamed_index_col(col):
            continue
        if "WRITE-IN" in up or "WRITE IN" in up:
            writein_cols.append(col)
        elif "NONE OF THESE" in up:
            none_cols.append(col)
        else:
            candidate_cols.append(col)

    summary_rows: list[dict[str, object]] = []
    cand_rows: list[dict[str, object]] = []

    for row in df.to_dict("records"):
        raw_st = str(row.get(state_col, "")).strip().rstrip("*").strip().upper()
        if raw_st not in EAVS_STATE_ABBRS:
            continue

        ev_val, _ = _parse_vote_cell(row.get(ev_col)) if ev_col else (None, False)
        total_reported, _ = _parse_vote_cell(row.get(total_col)) if total_col else (None, False)

        named_votes_map: list[tuple[str, int]] = []
        named_sum = 0
        for col in candidate_cols:
            v, _ = _parse_vote_cell(row.get(col))
            if v is not None:
                named_votes_map.append((col.strip(), v))
                named_sum += v

        writein_total = 0
        has_writein_cell = False
        for col in writein_cols:
            v, _ = _parse_vote_cell(row.get(col))
            if v is not None:
                writein_total += v
                has_writein_cell = True

        none_total = 0
        has_none_cell = False
        for col in none_cols:
            v, _ = _parse_vote_cell(row.get(col))
            if v is not None:
                none_total += v
                has_none_cell = True

        state_total = (
            total_reported if total_reported is not None else named_sum + writein_total + none_total
        )

        # Emit long rows for named candidates, write-ins, and none-of-these.
        for cand_name, votes in named_votes_map:
            cand_rows.append(
                {
                    "Year": 2024,
                    "State_Abbr": raw_st,
                    "office": "US PRESIDENT",
                    "candidate": cand_name,
                    "is_writein": False,
                    "is_none_of_these": False,
                    "votes": votes,
                    "state_total_votes": state_total,
                    "vote_share": (votes / state_total) if state_total > 0 else None,
                }
            )
        if has_writein_cell:
            cand_rows.append(
                {
                    "Year": 2024,
                    "State_Abbr": raw_st,
                    "office": "US PRESIDENT",
                    "candidate": "WRITE-INS (SCATTERED)",
                    "is_writein": True,
                    "is_none_of_these": False,
                    "votes": writein_total,
                    "state_total_votes": state_total,
                    "vote_share": (writein_total / state_total) if state_total > 0 else None,
                }
            )
        if has_none_cell:
            cand_rows.append(
                {
                    "Year": 2024,
                    "State_Abbr": raw_st,
                    "office": "US PRESIDENT",
                    "candidate": "NONE OF THESE CANDIDATES",
                    "is_writein": False,
                    "is_none_of_these": True,
                    "votes": none_total,
                    "state_total_votes": state_total,
                    "vote_share": (none_total / state_total) if state_total > 0 else None,
                }
            )

        ranked = sorted(named_votes_map, key=lambda kv: (-kv[1], kv[0]))
        top_cand, top_votes = ranked[0] if len(ranked) >= 1 else (None, None)
        ru_cand, ru_votes = ranked[1] if len(ranked) >= 2 else (None, None)
        margin_votes = (
            top_votes - ru_votes if top_votes is not None and ru_votes is not None else None
        )

        summary_rows.append(
            {
                "Year": 2024,
                "State_Abbr": raw_st,
                "electoral_votes": ev_val,
                "fec_pres_total_votes": state_total,
                "named_candidate_votes": named_sum,
                "writein_votes": writein_total,
                "none_of_these_votes": none_total,
                "top_candidate": top_cand,
                "top_candidate_votes": top_votes,
                "top_candidate_share": (
                    top_votes / state_total if top_votes is not None and state_total > 0 else None
                ),
                "runner_up_candidate": ru_cand,
                "runner_up_votes": ru_votes,
                "runner_up_share": (
                    ru_votes / state_total if ru_votes is not None and state_total > 0 else None
                ),
                "margin_votes": margin_votes,
                "margin_pct": (
                    margin_votes / state_total
                    if margin_votes is not None and state_total > 0
                    else None
                ),
                "pres_candidate_count": sum(1 for _, v in named_votes_map if v > 0),
                "fec_senate_total_votes": None,
                "fec_senate_unexpired_votes": None,
                "fec_senate_candidate_count": None,
                "fec_house_total_votes": None,
                "fec_house_unopposed_districts": None,
                "fec_house_candidate_count": None,
                "fec_highest_office_votes": state_total,
            }
        )

    summary_df = apply_arrow_schema(pd.DataFrame(summary_rows), FEC_STATE_SUMMARY_SCHEMA)
    if not summary_df.empty:
        summary_df["State_Abbr"] = normalize_state_abbr(summary_df["State_Abbr"])
        summary_df = normalize_year_state_keys(
            summary_df, context="FEC 2024 pres summary", require_unique=True
        )
        summary_df = summary_df.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(
            drop=True
        )

    cand_df = apply_arrow_schema(pd.DataFrame(cand_rows), FEC_PRES_2024_CANDIDATES_SCHEMA)
    if not cand_df.empty:
        cand_df["State_Abbr"] = normalize_state_abbr(cand_df["State_Abbr"])
        cand_df = cand_df.sort_values(
            ["Year", "State_Abbr", "votes", "candidate"],
            ascending=[True, True, False, True],
            kind="mergesort",
        ).reset_index(drop=True)

    return summary_df, cand_df


def _parse_congress_2022_sheet(
    xf: pd.ExcelFile,
    sheet_name: str,
    *,
    office_label: Literal["US SENATE", "US HOUSE"],
) -> pd.DataFrame:
    """Parse one FEC 2022 Senate or House sheet cleanly, dropping subtotals and banners."""
    raw = pd.read_excel(xf, sheet_name=sheet_name, dtype=str, keep_default_na=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), FEC_CONGRESS_2022_CANDIDATES_SCHEMA)

    keep_cols = [c for c in raw.columns if not _is_unnamed_index_col(c)]
    df = raw.loc[:, keep_cols].copy()
    df.columns = [str(c).strip() for c in df.columns]
    cols_upper = {c.upper(): c for c in df.columns}

    state_col = cols_upper.get("STATE ABBREVIATION") or cols_upper.get("STATE")
    district_col = cols_upper.get("DISTRICT")
    fec_id_col = cols_upper.get("FEC ID") or cols_upper.get("FEC ID#")
    cand_col = cols_upper.get("CANDIDATE NAME")
    total_votes_col = cols_upper.get("TOTAL VOTES")
    party_col = cols_upper.get("PARTY")
    inc_col = cols_upper.get("(I) INCUMBENT INDICATOR")
    gen_votes_col = cols_upper.get("GENERAL VOTES")
    gen_pct_col = cols_upper.get("GENERAL %")
    gen_win_col = cols_upper.get("GE WINNER INDICATOR")
    runoff_col = next(
        (c for up, c in cols_upper.items() if up.startswith("GE RUNOFF ELECTION VOTES")),
        None,
    )

    if state_col is None or gen_votes_col is None or cand_col is None:
        raise ValueError(
            f"FEC 2022 sheet {sheet_name!r} missing required column(s): cols={list(df.columns)}"
        )

    rows: list[dict[str, object]] = []
    for rec in df.to_dict("records"):
        st = str(rec.get(state_col, "")).strip().upper()
        if st not in EAVS_STATE_ABBRS:
            continue

        # Exclude FEC subtotal rows ('Party Votes:', 'District Votes:', 'Total State Votes:', etc.)
        if total_votes_col is not None and str(rec.get(total_votes_col, "")).strip():
            continue

        party_raw = _clean_text(rec.get(party_col)) if party_col else None
        # Exclude NY/CT fusion 'Combined Parties:' subtotal rows to prevent double-counting.
        if party_raw is not None and party_raw.lower().startswith("combined parties"):
            continue

        cand_name = _clean_text(rec.get(cand_col))
        if cand_name is None or _DISTRICT_BANNER_RE.match(cand_name):
            continue

        gen_votes, is_unopposed = _parse_vote_cell(rec.get(gen_votes_col))
        runoff_votes, _ = _parse_vote_cell(rec.get(runoff_col)) if runoff_col else (None, False)

        # Keep only candidates who appeared in the general election (numeric, unopposed, or runoff).
        if gen_votes is None and not is_unopposed and runoff_votes is None:
            continue

        district_val = _clean_text(rec.get(district_col)) if district_col else None
        is_unexpired = bool(district_val and "unexpired" in district_val.lower())
        fec_id = _clean_text(rec.get(fec_id_col)) if fec_id_col else None
        incumbent = bool(_clean_text(rec.get(inc_col))) if inc_col else False
        gen_pct = _parse_float_cell(rec.get(gen_pct_col)) if gen_pct_col else None
        gen_winner = (
            (_clean_text(rec.get(gen_win_col)) or "").upper().startswith("W")
            if gen_win_col
            else False
        )

        rows.append(
            {
                "Year": 2022,
                "State_Abbr": st,
                "office": office_label,
                "district": district_val,
                "is_unexpired_term": is_unexpired,
                "fec_id": fec_id,
                "candidate_name": cand_name,
                "party": party_raw,
                "incumbent": incumbent,
                "is_writein": _is_writein_candidate(party_raw, cand_name),
                "general_votes": gen_votes,
                "general_unopposed": is_unopposed,
                "general_pct": gen_pct,
                "general_winner": gen_winner,
                "ge_runoff_votes": runoff_votes,
            }
        )

    out = apply_arrow_schema(pd.DataFrame(rows), FEC_CONGRESS_2022_CANDIDATES_SCHEMA)
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
    return out


def clean_fec_2022_congress(xlsx_path: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse ``federalelections2022.xlsx`` via calamine into ``(state_summary, candidate_long)``."""
    path = Path(xlsx_path)
    with pd.ExcelFile(path, engine="calamine") as xf:
        senate_sheet = _find_sheet_by_office(xf.sheet_names, "senate")
        house_sheet = _find_sheet_by_office(xf.sheet_names, "house")

        senate_df = _parse_congress_2022_sheet(xf, senate_sheet, office_label="US SENATE")
        house_df = _parse_congress_2022_sheet(xf, house_sheet, office_label="US HOUSE")

    cand_df = pd.concat([senate_df, house_df], ignore_index=True)
    if cand_df.empty:
        return (
            apply_arrow_schema(pd.DataFrame(), FEC_STATE_SUMMARY_SCHEMA),
            apply_arrow_schema(pd.DataFrame(), FEC_CONGRESS_2022_CANDIDATES_SCHEMA),
        )

    cand_df = cand_df.sort_values(
        ["Year", "State_Abbr", "office", "district", "general_votes", "candidate_name"],
        ascending=[True, True, True, True, False, True],
        na_position="last",
        kind="mergesort",
    ).reset_index(drop=True)
    cand_df = apply_arrow_schema(cand_df, FEC_CONGRESS_2022_CANDIDATES_SCHEMA)

    states = sorted(set(cand_df["State_Abbr"].dropna().tolist()))
    summary_rows: list[dict[str, object]] = []
    for st in states:
        st_sub = cand_df[cand_df["State_Abbr"] == st]
        sen_sub = st_sub[st_sub["office"] == "US SENATE"]
        sen_reg = sen_sub[~sen_sub["is_unexpired_term"].fillna(False)]
        sen_unexp = sen_sub[sen_sub["is_unexpired_term"].fillna(False)]

        hou_sub = st_sub[st_sub["office"] == "US HOUSE"]
        hou_reg = hou_sub[~hou_sub["is_unexpired_term"].fillna(False)]

        sen_votes = (
            int(sen_reg["general_votes"].dropna().sum())
            if sen_reg["general_votes"].notna().any()
            else None
        )
        sen_unexp_votes = (
            int(sen_unexp["general_votes"].dropna().sum())
            if sen_unexp["general_votes"].notna().any()
            else None
        )
        hou_votes = (
            int(hou_reg["general_votes"].dropna().sum())
            if hou_reg["general_votes"].notna().any()
            else None
        )
        unopp_districts = int(
            hou_reg.loc[hou_reg["general_unopposed"].fillna(False), "district"]
            .fillna("__UNKNOWN__")
            .nunique()
        )
        highest_candidates = [v for v in (sen_votes, hou_votes) if v is not None]
        highest_office = max(highest_candidates) if highest_candidates else None

        summary_rows.append(
            {
                "Year": 2022,
                "State_Abbr": st,
                "electoral_votes": None,
                "fec_pres_total_votes": None,
                "named_candidate_votes": None,
                "writein_votes": None,
                "none_of_these_votes": None,
                "top_candidate": None,
                "top_candidate_votes": None,
                "top_candidate_share": None,
                "runner_up_candidate": None,
                "runner_up_votes": None,
                "runner_up_share": None,
                "margin_votes": None,
                "margin_pct": None,
                "pres_candidate_count": None,
                "fec_senate_total_votes": sen_votes,
                "fec_senate_unexpired_votes": sen_unexp_votes,
                "fec_senate_candidate_count": int(len(sen_reg)) if not sen_reg.empty else 0,
                "fec_house_total_votes": hou_votes,
                "fec_house_unopposed_districts": unopp_districts,
                "fec_house_candidate_count": int(len(hou_reg)) if not hou_reg.empty else 0,
                "fec_highest_office_votes": highest_office,
            }
        )

    summary_df = apply_arrow_schema(pd.DataFrame(summary_rows), FEC_STATE_SUMMARY_SCHEMA)
    summary_df["State_Abbr"] = normalize_state_abbr(summary_df["State_Abbr"])
    summary_df = normalize_year_state_keys(
        summary_df, context="FEC 2022 congress summary", require_unique=True
    )
    return summary_df, cand_df


def download_fec(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    urls: Mapping[str, str] | None = None,
) -> dict[str, Path]:
    """Download FEC 2024 presidential and 2022 federal certified results `.xlsx` workbooks."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_urls = dict(FEC_URLS if urls is None else urls)
    filenames = {
        "pres_2024": FEC_2024_PRES_FILENAME,
        "fed_2022": FEC_2022_FED_FILENAME,
    }
    downloaded: dict[str, Path] = {}
    for key, url in active_urls.items():
        fname = filenames.get(key, f"{key}.xlsx")
        dest = cpaths.raw_dir / fname
        path, _ = fetch_with_content_guard(
            url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            offline=offline,
            label=f"FEC certified results ({key})",
        )
        downloaded[key] = path
    return downloaded


def clean_fec(
    pres_2024_path: Path | None = None,
    fed_2022_path: Path | None = None,
) -> dict[str, pd.DataFrame]:
    """Clean FEC 2024 pres and 2022 congressional workbooks into summary + candidate tables."""
    if pres_2024_path is None and fed_2022_path is None:
        raise ValueError("clean_fec requires at least one of pres_2024_path or fed_2022_path.")

    summary_frames: list[pd.DataFrame] = []
    if pres_2024_path is not None:
        pres_sum, pres_cand = clean_fec_2024_pres(pres_2024_path)
        summary_frames.append(pres_sum)
    else:
        pres_cand = apply_arrow_schema(pd.DataFrame(), FEC_PRES_2024_CANDIDATES_SCHEMA)

    if fed_2022_path is not None:
        cong_sum, cong_cand = clean_fec_2022_congress(fed_2022_path)
        summary_frames.append(cong_sum)
    else:
        cong_cand = apply_arrow_schema(pd.DataFrame(), FEC_CONGRESS_2022_CANDIDATES_SCHEMA)

    combined_sum = (
        pd.concat(summary_frames, ignore_index=True) if summary_frames else pd.DataFrame()
    )
    combined_sum = apply_arrow_schema(combined_sum, FEC_STATE_SUMMARY_SCHEMA)
    if not combined_sum.empty:
        combined_sum = normalize_year_state_keys(
            combined_sum, context="FEC state summary", require_unique=True
        )
        combined_sum = combined_sum.sort_values(
            ["Year", "State_Abbr"], kind="mergesort"
        ).reset_index(drop=True)

    return {
        "state_summary": combined_sum,
        "pres_2024_candidates": pres_cand,
        "congress_2022_candidates": cong_cand,
    }


def run_fec(
    data_dir: Path | None = None,
    *,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    urls: Mapping[str, str] | None = None,
) -> dict[str, Path]:
    """Download, clean via calamine, and write FEC Parquet artifacts + receipts."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_urls = dict(FEC_URLS if urls is None else urls)
    raw_files = download_fec(
        cpaths.data_dir,
        offline=offline,
        transport=transport,
        urls=active_urls,
    )
    tables = clean_fec(
        pres_2024_path=raw_files.get("pres_2024"),
        fed_2022_path=raw_files.get("fed_2022"),
    )
    raw_hashes = {k: file_sha256(p) for k, p in sorted(raw_files.items())}
    all_urls = [active_urls[k] for k in sorted(active_urls)]

    sum_pq, sum_rec = write_parquet_with_receipt(
        tables["state_summary"],
        cpaths.external_dir / "fec_state_summary.parquet",
        source_urls=all_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={"connector": CONNECTOR_NAME, "table": "state_summary"},
    )
    pres_pq, pres_rec = write_parquet_with_receipt(
        tables["pres_2024_candidates"],
        cpaths.external_dir / "fec_pres_2024_candidates.parquet",
        source_urls=[active_urls["pres_2024"]] if "pres_2024" in active_urls else all_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes.get("pres_2024"),
        extra_meta={"connector": CONNECTOR_NAME, "table": "pres_2024_candidates"},
    )
    cong_pq, cong_rec = write_parquet_with_receipt(
        tables["congress_2022_candidates"],
        cpaths.external_dir / "fec_congress_2022_candidates.parquet",
        source_urls=[active_urls["fed_2022"]] if "fed_2022" in active_urls else all_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes.get("fed_2022"),
        extra_meta={"connector": CONNECTOR_NAME, "table": "congress_2022_candidates"},
    )
    logger.success(
        f"FEC benchmarks written: summary={len(tables['state_summary'])}, "
        f"pres_2024_cands={len(tables['pres_2024_candidates'])}, "
        f"cong_2022_cands={len(tables['congress_2022_candidates'])}"
    )
    return {
        "state_summary_parquet": sum_pq,
        "state_summary_receipt": sum_rec,
        "pres_2024_candidates_parquet": pres_pq,
        "pres_2024_candidates_receipt": pres_rec,
        "congress_2022_candidates_parquet": cong_pq,
        "congress_2022_candidates_receipt": cong_rec,
    }


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "FEC_2022_FED_URL",
    "FEC_2024_PRES_URL",
    "FEC_CONGRESS_2022_CANDIDATES_SCHEMA",
    "FEC_PRES_2024_CANDIDATES_SCHEMA",
    "FEC_STATE_SUMMARY_SCHEMA",
    "FEC_URLS",
    "clean_fec",
    "clean_fec_2022_congress",
    "clean_fec_2024_pres",
    "download_fec",
    "run_fec",
]
