"""Reusable Civera Election Archive CSV protocol engine (Tier A: VA & VT).

Targets Civera's public election results CSV API powering:
- **Virginia** (``https://va2.elstats.civera.com/api/download_search.csv`` — backs
  ``historical.elections.virginia.gov``)
- **Vermont** (``https://vt2.elstats.civera.com/api/download_search.csv`` — backs
  ``electionarchive.vermont.gov``)

Critical upstream protocol traps handled automatically:
1. **Required search JSON envelope:** ``search`` MUST include BOTH
   ``"global": {"years": {"from": year_from, "to": year_to}}`` (or ``"events"``) AND
   ``"contests": {}``; omitting either returns HTTP 400.
2. **Division type constraint:** ``division_type="grand_total"`` works reliably on both VA
   and VT (``division_type="county"`` returns HTTP 400 on VA bulk search). Per-contest
   downloads (``/api/download_contest/{contest_id}_{stage_id}.csv``) support finer division
   types and ``vote_channels="all"``.
3. **Strict cluster-wide rate limiting (HTTP 429):** Civera enforces an aggressive per-IP
   cooldown window across tenants. This engine sleeps politely between live requests
   (``delay_seconds``), caches raw CSVs atomically on disk, and fails cleanly on HTTP 429
   instead of tight-looping.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
import time
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    load_eavs_county_lookup,
    normalize_county_name,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_NAME: str = "protocols_civera"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "protocols/civera"

DEFAULT_TIMEOUT: float = 90.0
DEFAULT_POLITE_DELAY_SECONDS: float = 2.0


@dataclass(frozen=True)
class CiveraTarget:
    """Configuration for one state Civera election archive tenant."""

    state_abbr: str
    tenant_slug: str
    base_url: str
    default_division_type: str = "grand_total"


CIVERA_TARGETS: dict[str, CiveraTarget] = {
    "VA": CiveraTarget(
        state_abbr="VA",
        tenant_slug="va2",
        base_url="https://va2.elstats.civera.com",
        default_division_type="grand_total",
    ),
    "VT": CiveraTarget(
        state_abbr="VT",
        tenant_slug="vt2",
        base_url="https://vt2.elstats.civera.com",
        default_division_type="grand_total",
    ),
}

# Built-in fallback FIPS maps for Vermont's 14 counties + key VA county/city distinctions.
_BUILTIN_CIVERA_FIPS: dict[tuple[str, str], str] = {
    ("VT", "ADDISON"): "50001",
    ("VT", "BENNINGTON"): "50003",
    ("VT", "CALEDONIA"): "50005",
    ("VT", "CHITTENDEN"): "50007",
    ("VT", "ESSEX"): "50009",
    ("VT", "FRANKLIN"): "50011",
    ("VT", "GRAND ISLE"): "50013",
    ("VT", "LAMOILLE"): "50015",
    ("VT", "ORANGE"): "50017",
    ("VT", "ORLEANS"): "50019",
    ("VT", "RUTLAND"): "50021",
    ("VT", "WASHINGTON"): "50023",
    ("VT", "WINDHAM"): "50025",
    ("VT", "WINDSOR"): "50027",
    ("VA", "FAIRFAX"): "51059",
    ("VA", "FAIRFAX CITY"): "51600",
    ("VA", "RICHMOND"): "51159",
    ("VA", "RICHMOND CITY"): "51760",
    ("VA", "ROANOKE"): "51161",
    ("VA", "ROANOKE CITY"): "51770",
    ("VA", "FRANKLIN"): "51067",
    ("VA", "FRANKLIN CITY"): "51620",
    ("VA", "ARLINGTON"): "51013",
    ("VA", "ALEXANDRIA CITY"): "51510",
    ("VA", "LOUDOUN"): "51107",
    ("VA", "PRINCE WILLIAM"): "51153",
    ("VA", "ACCOMACK"): "51001",
    ("VA", "ALBEMARLE"): "51003",
    ("VA", "VIRGINIA BEACH CITY"): "51810",
    ("VA", "NORFOLK CITY"): "51710",
}

_YEAR_RE = re.compile(r"\b(1[789]\d{2}|20\d{2})\b")
_CIVERA_SUMMARY_CANDIDATES: frozenset[str] = frozenset(
    {
        "total votes cast",
        "total ballots cast",
        "total votes",
        "total ballots",
        "total",
        "undervotes",
        "overvotes",
        "spoiled ballots",
        "blank ballots",
        "blanks",
    }
)

CIVERA_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("election_id", pa.string()),
        ("election_date", pa.string()),
        ("election_type", pa.string()),
        ("contest_id", pa.string()),
        ("office", pa.string()),
        ("district_type", pa.string()),
        ("district_name", pa.string()),
        ("division_type", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("candidate_name", pa.string()),
        ("party", pa.string()),
        ("is_winner", pa.bool_()),
        ("is_summary_row", pa.bool_()),
        ("vote_mode", pa.string()),
        ("votes", pa.int64()),
        ("votes_election_day", pa.int64()),
        ("votes_early", pa.int64()),
        ("votes_absentee_mail", pa.int64()),
        ("votes_provisional", pa.int64()),
        ("source_url", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "civera_results": build_state_admin_spec(
        dataset_id="protocols_civera_results",
        table_name="civera_results",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "State_Abbr",
            "Year",
            "contest_id",
            "division_type",
            "jurisdiction_name",
            "candidate_name",
            "party",
            "vote_mode",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County/locality foreign key to single-PK dim_county_2022 preserving VA "
                    "independent-city vs. county FIPS distinctions."
                ),
            ),
        ),
        concept_tags={
            "State_Abbr": "state-abbr",
            "Year": "election-year",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Bulk download_search.csv with division_type='grand_total' emits contest-level "
            "totals; statewide rows carry null county_fips_2022.",
            "Civera interleaves synthetic summary rows ('Total Votes Cast', 'Total Ballots Cast') "
            "in candidate_name; filter is_summary_row==False before summing candidate votes.",
            "Civera enforces strict per-IP HTTP 429 rate limits; use cached raw CSVs and "
            "polite request delays.",
        ),
        description=(
            "Standardized election results harvested from Civera election archive CSV "
            "endpoints for Virginia (va2) and Vermont (vt2)."
        ),
    )
}


def build_civera_search_payload(
    *,
    year_from: int = 2024,
    year_to: int = 2026,
    contests: Mapping[str, Any] | None = None,
    events: Sequence[int] | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct a valid Civera ``search`` JSON dict (always includes ``global`` & ``contests``)."""
    if events is not None and len(events) > 0:
        global_block: dict[str, Any] = {"events": [int(e) for e in events]}
    else:
        if int(year_from) > int(year_to):
            raise ValueError(f"year_from ({year_from}) cannot exceed year_to ({year_to}).")
        global_block = {"years": {"from": int(year_from), "to": int(year_to)}}

    payload: dict[str, Any] = {
        "global": global_block,
        "contests": dict(contests or {}),
    }
    if extra:
        payload.update(dict(extra))
    return payload


def build_civera_search_url(
    state_abbr: str,
    *,
    year_from: int = 2024,
    year_to: int = 2026,
    division_type: str | None = None,
    vote_channels: str | None = None,
    contests: Mapping[str, Any] | None = None,
    events: Sequence[int] | None = None,
) -> str:
    """Build canonical Civera ``/api/download_search.csv`` URL with JSON-encoded search filter."""
    st = state_abbr.strip().upper()
    if st not in CIVERA_TARGETS:
        raise ValueError(f"Unsupported Civera state {st!r}; expected {sorted(CIVERA_TARGETS)}.")
    cfg = CIVERA_TARGETS[st]
    search_obj = build_civera_search_payload(
        year_from=year_from,
        year_to=year_to,
        contests=contests,
        events=events,
    )
    params: dict[str, str] = {
        "search": json.dumps(search_obj, separators=(",", ":"), sort_keys=True),
        "division_type": division_type or cfg.default_division_type,
    }
    if vote_channels:
        params["vote_channels"] = str(vote_channels)
    return f"{cfg.base_url}/api/download_search.csv?{parse.urlencode(params)}"


def build_civera_contest_url(
    state_abbr: str,
    *,
    contest_id: int | str,
    stage_id: int | str = 1,
    division_type: str | None = "county",
    vote_channels: str | None = "all",
    split_party: bool = False,
) -> str:
    """Build per-contest Civera ``/api/download_contest/{contest_id}_{stage_id}.csv`` URL."""
    st = state_abbr.strip().upper()
    if st not in CIVERA_TARGETS:
        raise ValueError(f"Unsupported Civera state {st!r}; expected {sorted(CIVERA_TARGETS)}.")
    cfg = CIVERA_TARGETS[st]
    params: dict[str, str] = {"split_party": "true" if split_party else "false"}
    if division_type:
        params["division_type"] = str(division_type)
    if vote_channels:
        params["vote_channels"] = str(vote_channels)
    return (
        f"{cfg.base_url}/api/download_contest/{contest_id}_{stage_id}.csv?{parse.urlencode(params)}"
    )


def _coerce_opt_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    text = str(val).strip().replace(",", "")
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            fval = float(text)
            return int(round(fval)) if fval == fval else None
        except ValueError:
            return None


def _coerce_opt_bool(val: Any) -> bool | None:
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    low = str(val).strip().lower()
    if low in {"true", "t", "1", "yes", "y"}:
        return True
    if low in {"false", "f", "0", "no", "n"}:
        return False
    return None


def _normalize_civera_mode(raw: str | None) -> str:
    text = (raw or "").strip().lower()
    if not text or text in {"total", "all", "grand_total"}:
        return "total"
    if "provisional" in text:
        return "provisional"
    if "absentee" in text or "mail" in text or "vbm" in text:
        return "absentee_mail"
    if "early" in text or "in-person absentee" in text or "in person absentee" in text:
        return "early_voting"
    if "election day" in text or "polls" in text or "machine" in text:
        return "election_day"
    return re.sub(r"[^a-z0-9]+", "_", text).strip("_") or "other"


def _extract_year(election_date: str | None, fallback_year: int | None) -> int | None:
    if election_date:
        m = _YEAR_RE.search(str(election_date))
        if m:
            return int(m.group(1))
    return int(fallback_year) if fallback_year is not None else None


def _resolve_civera_fips(
    state_abbr: str,
    division_type: str | None,
    jurisdiction_name: str | None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    if not jurisdiction_name:
        return None
    dtype_low = (division_type or "").strip().lower()
    if dtype_low in {"state", "statewide", "federal", "national", "congressional district"}:
        return None
    st = state_abbr.strip().upper()
    norm = normalize_county_name(jurisdiction_name, state_abbr=st)
    if not norm:
        return None
    if county_lookup:
        hit = county_lookup.get((st, norm))
        if hit:
            return hit
    return _BUILTIN_CIVERA_FIPS.get((st, norm))


def _first_present(col_map: Mapping[str, str], candidates: Sequence[str]) -> str | None:
    for cand in candidates:
        if cand in col_map:
            return col_map[cand]
    return None


def parse_civera_csv(
    csv_path: Path,
    *,
    state_abbr: str,
    source_url: str = "",
    fallback_year: int | None = None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse a Civera election archive CSV export into ``CIVERA_RESULTS_SCHEMA``."""
    st = state_abbr.strip().upper()
    enc = detect_text_encoding(csv_path)
    raw = pd.read_csv(csv_path, dtype=str, encoding=enc, keep_default_na=False)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CIVERA_RESULTS_SCHEMA)

    col_map = {str(c).strip().lower(): str(c) for c in raw.columns}
    votes_col = _first_present(col_map, ("votes", "total_votes", "vote_count", "ballots"))
    office_col = _first_present(col_map, ("office_name", "office", "question_text", "contest_name"))
    if votes_col is None and not any(
        k in col_map
        for k in (
            "election_day_votes",
            "early_votes",
            "absentee_votes",
            "mail_votes",
            "provisional_votes",
        )
    ):
        raise ValueError(
            f"Civera CSV {csv_path} missing recognizable votes column; got {list(raw.columns)}"
        )

    edate_col = _first_present(col_map, ("election_date", "date", "year", "election_year"))
    eid_col = _first_present(col_map, ("election_id",))
    etype_col = _first_present(col_map, ("election_type", "event_type"))
    cid_col = _first_present(col_map, ("contest_id",))
    dtype_col = _first_present(col_map, ("district_type",))
    dname_col = _first_present(col_map, ("district_name",))
    div_type_col = _first_present(col_map, ("division_type", "locality_type"))
    div_name_col = _first_present(
        col_map,
        ("division_name", "locality_name", "locality", "county_name", "county", "jurisdiction"),
    )
    cand_col = _first_present(
        col_map,
        ("candidate_name", "candidate", "retention_candidate_name", "choice_name"),
    )
    party_col = _first_present(
        col_map, ("candidate_party_name", "party_name", "party", "primary_party")
    )
    winner_col = _first_present(col_map, ("is_winner", "winner"))
    channel_col = _first_present(col_map, ("vote_channel", "vote_mode", "voting_method", "channel"))

    ed_votes_col = _first_present(
        col_map, ("votes_election_day", "election_day_votes", "election_day", "in_person_votes")
    )
    early_votes_col = _first_present(
        col_map, ("votes_early", "early_votes", "early_voting_votes", "early_voting")
    )
    abs_votes_col = _first_present(
        col_map,
        (
            "votes_absentee_mail",
            "absentee_votes",
            "mail_votes",
            "absentee_by_mail_votes",
            "absentee",
        ),
    )
    prov_votes_col = _first_present(
        col_map, ("votes_provisional", "provisional_votes", "provisional")
    )

    def _get(row: Mapping[str, Any], col: str | None) -> str | None:
        return clean_opt_str_scalar(row.get(col)) if col is not None else None

    records: list[dict[str, Any]] = []
    for row_dict in raw.to_dict(orient="records"):
        edate = _get(row_dict, edate_col)
        yr = _extract_year(edate, fallback_year)
        if yr is None:
            continue
        office = _get(row_dict, office_col) or _get(row_dict, col_map.get("question_text")) or ""
        div_type = _get(row_dict, div_type_col) or _get(row_dict, dtype_col) or "State"
        jur_name = _get(row_dict, div_name_col) or _get(row_dict, dname_col) or st
        cfips = _resolve_civera_fips(st, div_type, jur_name, county_lookup)

        v_ed = _coerce_opt_int(row_dict.get(ed_votes_col)) if ed_votes_col else None
        v_early = _coerce_opt_int(row_dict.get(early_votes_col)) if early_votes_col else None
        v_abs = _coerce_opt_int(row_dict.get(abs_votes_col)) if abs_votes_col else None
        v_prov = _coerce_opt_int(row_dict.get(prov_votes_col)) if prov_votes_col else None
        v_tot = _coerce_opt_int(row_dict.get(votes_col)) if votes_col else None
        if v_tot is None and any(v is not None for v in (v_ed, v_early, v_abs, v_prov)):
            v_tot = sum(v for v in (v_ed, v_early, v_abs, v_prov) if v is not None)

        mode = _normalize_civera_mode(_get(row_dict, channel_col))
        if mode == "election_day" and v_ed is None:
            v_ed = v_tot
        elif mode == "early_voting" and v_early is None:
            v_early = v_tot
        elif mode == "absentee_mail" and v_abs is None:
            v_abs = v_tot
        elif mode == "provisional" and v_prov is None:
            v_prov = v_tot

        cand_val = _get(row_dict, cand_col) or ""
        is_summary = cand_val.strip().lower() in _CIVERA_SUMMARY_CANDIDATES
        records.append(
            {
                "State_Abbr": st,
                "Year": yr,
                "election_id": _get(row_dict, eid_col) or "",
                "election_date": edate,
                "election_type": _get(row_dict, etype_col),
                "contest_id": _get(row_dict, cid_col) or office,
                "office": office,
                "district_type": _get(row_dict, dtype_col),
                "district_name": _get(row_dict, dname_col),
                "division_type": div_type,
                "jurisdiction_name": jur_name,
                "county_fips_2022": cfips,
                "candidate_name": cand_val,
                "party": _get(row_dict, party_col) or "",
                "is_winner": _coerce_opt_bool(row_dict.get(winner_col)) if winner_col else None,
                "is_summary_row": is_summary,
                "vote_mode": mode,
                "votes": v_tot,
                "votes_election_day": v_ed,
                "votes_early": v_early,
                "votes_absentee_mail": v_abs,
                "votes_provisional": v_prov,
                "source_url": source_url or str(csv_path.name),
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), CIVERA_RESULTS_SCHEMA)

    df = pd.DataFrame(records)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    pk = [
        "State_Abbr",
        "Year",
        "contest_id",
        "division_type",
        "jurisdiction_name",
        "candidate_name",
        "party",
        "vote_mode",
    ]
    df = (
        df.drop_duplicates(subset=pk, keep="last")
        .sort_values(pk, kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, CIVERA_RESULTS_SCHEMA)


def run_civera(
    data_dir: Path | None = None,
    *,
    states: Sequence[str] = ("VA", "VT"),
    year_from: int = 2024,
    year_to: int = 2026,
    division_type: str | None = None,
    vote_channels: str | None = None,
    delay_seconds: float = DEFAULT_POLITE_DELAY_SECONDS,
    out_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Path]:
    """Fetch, standardize, and write Civera VA/VT election results Parquet + receipt."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    county_lookup = load_eavs_county_lookup(cpaths.data_dir)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    raw_root = cpaths.raw_dir

    eff_transport = blocked_network_transport() if offline else transport
    own_client = client is None
    active_client = build_http_client(transport=eff_transport) if own_client else client
    assert active_client is not None

    frames: list[pd.DataFrame] = []
    source_urls: list[str] = []
    raw_shas: dict[str, str] = {}

    try:
        for idx, raw_st in enumerate(states):
            st = raw_st.strip().upper()
            url = build_civera_search_url(
                st,
                year_from=year_from,
                year_to=year_to,
                division_type=division_type,
                vote_channels=vote_channels,
            )
            assert_tier_a_url_safe(url)
            div_slug = (division_type or CIVERA_TARGETS[st].default_division_type).lower()
            dest = raw_root / f"civera_{st.lower()}_{year_from}_{year_to}_{div_slug}.csv"

            needs_fetch = not (dest.is_file() and dest.stat().st_size > 0)
            if idx > 0 and needs_fetch and not offline and delay_seconds > 0:
                time.sleep(delay_seconds)

            try:
                csv_path, digest = fetch_with_content_guard(
                    url,
                    dest,
                    tier=CONNECTOR_TIER,
                    expected_kind="csv",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"Civera {st} {year_from}-{year_to}",
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 429:
                    raise RuntimeError(
                        f"Civera rate-limited (HTTP 429) for {st}; wait for cooldown before "
                        "retrying or run with --skip-downloads using cached CSVs."
                    ) from None
                raise

            source_urls.append(url)
            raw_shas[dest.name] = digest
            frames.append(
                parse_civera_csv(
                    csv_path,
                    state_abbr=st,
                    source_url=url,
                    fallback_year=year_to,
                    county_lookup=county_lookup,
                )
            )
    finally:
        if own_client:
            active_client.close()

    combined = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), CIVERA_RESULTS_SCHEMA)
        if frames
        else apply_arrow_schema(pd.DataFrame(), CIVERA_RESULTS_SCHEMA)
    )
    out_pq = target_dir / f"civera_results_{year_from}_{year_to}.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        combined,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "states": [s.strip().upper() for s in states],
            "year_from": int(year_from),
            "year_to": int(year_to),
        },
    )
    logger.success(f"Civera results written: {pq_path} ({len(combined):,} rows)")
    return {"parquet": pq_path, "receipt": rec_path}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch standardized Civera election archive CSVs (VA, VT)."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Direct output directory.")
    parser.add_argument(
        "--states",
        nargs="+",
        default=["VA", "VT"],
        help="State abbreviations (VA, VT).",
    )
    parser.add_argument("--year-from", type=int, default=2024, help="Start year (inclusive).")
    parser.add_argument("--year-to", type=int, default=2026, help="End year (inclusive).")
    parser.add_argument(
        "--division-type",
        type=str,
        default=None,
        help="Optional Civera division_type (default: grand_total).",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=DEFAULT_POLITE_DELAY_SECONDS,
        help="Polite delay between live HTTP requests.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Fail-closed offline mode using cached CSVs only.",
    )
    args = parser.parse_args(argv)
    out = run_civera(
        args.data_dir,
        states=args.states,
        year_from=args.year_from,
        year_to=args.year_to,
        division_type=args.division_type,
        delay_seconds=args.delay_seconds,
        out_dir=args.out_dir,
        offline=args.skip_downloads,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CIVERA_RESULTS_SCHEMA",
    "CIVERA_TARGETS",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "CiveraTarget",
    "DATASET_SPECS",
    "DEFAULT_POLITE_DELAY_SECONDS",
    "ENTITY_GRAIN",
    "build_civera_contest_url",
    "build_civera_search_payload",
    "build_civera_search_url",
    "parse_civera_csv",
    "run_civera",
]


if __name__ == "__main__":
    main()
