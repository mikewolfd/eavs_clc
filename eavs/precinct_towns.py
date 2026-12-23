"""Match precincts to the towns and cities that run elections in New England and Wisconsin.

Precinct lists name towns in many ways, and each state has its own habits. These rules are shared
by the congressional district crosswalks and the DocSpec tables.
"""

from __future__ import annotations

import csv
from pathlib import Path
import re
from typing import Any

import pandas as pd

from eavs.fips import load_ct_planning_region_map, normalize_fips_series
from eavs.io import clean_opt_str, clean_opt_str_scalar


def load_ct_town_table(ct_crosswalk_path: Path | None = None) -> dict[str, tuple[str, str]]:
    """Return ``{legacy_cousub_fips: (planning_region_fips, town_name)}`` for CT's 169 towns."""
    if ct_crosswalk_path is None:
        pr_map = load_ct_planning_region_map()
        asset_path = Path(__file__).parent / "assets" / "ct_town_planning_region_fips.csv"
        if asset_path.is_file():
            with asset_path.open("r", encoding="utf-8", newline="") as fh:
                return {
                    row["legacy_cousub_fips"].strip(): (
                        row["planning_region_fips"].strip(),
                        row["town_name"].strip(),
                    )
                    for row in csv.DictReader(fh)
                }
        return {k: (v, "") for k, v in pr_map.items()}
    with Path(ct_crosswalk_path).open("r", encoding="utf-8", newline="") as fh:
        return {
            row["legacy_cousub_fips"].strip(): (
                row["planning_region_fips"].strip(),
                row["town_name"].strip(),
            )
            for row in csv.DictReader(fh)
        }


def _norm_vcu_token(raw: str | None, *, expand_dirs: bool = False) -> str:
    """Normalize a town/VCU name for deterministic block-to-VCU matching."""
    text = clean_opt_str_scalar(raw)
    if not text:
        return ""
    up = text.upper().strip()
    up = re.sub(r"\s+-\s+.*$", "", up).strip()
    if expand_dirs:
        up = re.sub(r"^N\.?\s+", "NORTH ", up)
        up = re.sub(r"^S\.?\s+", "SOUTH ", up)
        up = re.sub(r"^E\.?\s+", "EAST ", up)
        up = re.sub(r"^W\.?\s+", "WEST ", up)
        up = re.sub(r"^MT\.?\s+", "MOUNT ", up)
    up = re.sub(
        r"^(?:CHARTER\s+TOWNSHIP|TOWNSHIP|TOWN|CITY|VILLAGE|BOROUGH|PLANTATION|MUNICIPALITY)\s+OF\s+",
        "",
        up,
    ).strip()
    up = re.sub(r"\s+(?:TOWN|CITY|VILLAGE|BOROUGH|PLANTATION|PLT|TOWNSHIP|TWP)$", "", up).strip()
    up = re.sub(r"['’`]", "", up)
    up = re.sub(r"\bSAINT\b", "ST", up)
    up = re.sub(r"\bMOUNT\b", "MT", up)
    up = re.sub(r"[^A-Z0-9]+", " ", up).strip()
    return up


def _parse_wi_typed_vcu(raw: str | None) -> tuple[str, str]:
    """Extract ``(TOWN|CITY|VILLAGE|'', normalized_body)`` for Wisconsin MCDs/wards."""
    up = (clean_opt_str_scalar(raw) or "").upper().strip()
    up = re.sub(r"\s+-\s+.*$", "", up).strip()
    match = re.match(r"^(TOWN|CITY|VILLAGE)\s+OF\s+(.+)$", up)
    if match:
        kind = match.group(1)
        body = match.group(2)
    else:
        kind = ""
        body = up
    body = re.sub(r"\bWARD[S]?\b.*$", "", body).strip()
    body = re.sub(r"\bWD[S]?\b.*$", "", body).strip()
    body = re.sub(r"['’`]", "", body)
    body = re.sub(r"\bSAINT\b", "ST", body)
    body = re.sub(r"\bMOUNT\b", "MT", body)
    body = re.sub(r"[^A-Z0-9]+", " ", body).strip()
    return kind, body


def _extract_precinct_tail(series: pd.Series) -> pd.Series:
    """Extract trailing precinct label from ``YYYY:ST:COUNTY:TOKEN`` or raw precinct strings."""
    s = series.astype("string").fillna("")
    has_3_colons = s.str.count(":") >= 3
    split_tail = s.str.split(":", n=3).str[3].fillna("")
    return split_tail.where(has_3_colons, s).str.strip()


def match_precincts_to_towns(
    st: str,
    st_pbw: pd.DataFrame,
    vcu_st: pd.DataFrame,
    *,
    ct_town_bridge: pd.DataFrame | None = None,
) -> pd.Series:
    """Find the town of each precinct in one state, as a ``canonical_geo_id``."""
    valid_cids = set(vcu_st["canonical_geo_id"].dropna().astype(str).tolist())
    direct_matched = pd.Series(pd.NA, index=st_pbw.index, dtype="string")
    if "canonical_geo_id" in st_pbw.columns and st_pbw["canonical_geo_id"].notna().any():
        direct = clean_opt_str(st_pbw["canonical_geo_id"])
        if direct.isin(valid_cids).any():
            direct_matched = direct.where(direct.isin(valid_cids), pd.NA)
            if direct_matched.notna().all():
                return direct_matched

    co_col = (
        "county_fips_2022"
        if "county_fips_2022" in st_pbw.columns
        else ("county_fips_2020" if "county_fips_2020" in st_pbw.columns else None)
    )
    co_vals = (
        normalize_fips_series(st_pbw[co_col]).fillna("").tolist()
        if co_col is not None
        else [""] * len(st_pbw)
    )
    tails = (
        _extract_precinct_tail(st_pbw["precinct_id_canonical"]).tolist()
        if "precinct_id_canonical" in st_pbw.columns
        else [""] * len(st_pbw)
    )
    raw_vals = (
        clean_opt_str(st_pbw["precinct_raw"]).fillna("").tolist()
        if "precinct_raw" in st_pbw.columns
        else [""] * len(st_pbw)
    )

    if st == "ME":
        cousub_to_cid: dict[str, str] = {}
        name_co_map: dict[tuple[str, str], str] = {}
        name_counts: dict[str, int] = {}
        name_uniq_map: dict[str, str] = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            if len(cid) == 10 and cid.isdigit():
                cousub_to_cid[cid] = cid
            cs10 = clean_opt_str_scalar(getattr(row, "cousub_geoid_10", None))
            if cs10 and len(cs10) == 10 and cs10.isdigit():
                cousub_to_cid[cs10] = cid
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                name_counts[nm] = name_counts.get(nm, 0) + 1
                if c22:
                    name_co_map[(c22, nm)] = cid
        for row in vcu_st.itertuples(index=False):
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            if nm and name_counts.get(nm) == 1:
                name_uniq_map[nm] = str(row.canonical_geo_id)

        out_ids: list[str | None] = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            hit: str | None = None
            for cand in (praw, tail):
                c_s = str(cand).strip()
                if len(c_s) == 10 and c_s.isdigit() and c_s in cousub_to_cid:
                    hit = cousub_to_cid[c_s]
                    break
                if c22 and c_s.isdigit() and len(c_s) <= 5:
                    full10 = f"{c22}{c_s.zfill(5)}"
                    if full10 in cousub_to_cid:
                        hit = cousub_to_cid[full10]
                        break
            if hit is None:
                nm = _norm_vcu_token(praw or tail)
                hit = name_co_map.get((c22, nm)) or name_uniq_map.get(nm)
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "CT":
        co_map: dict[tuple[str, str], str] = {}
        uniq_map: dict[str, str] = {}
        # Seed from packaged CT town table + optional ct_town_bridge + dim_vcu_jurisdiction.
        for legacy_fips, (pr_fips, tname) in load_ct_town_table().items():
            nm = _norm_vcu_token(tname)
            if nm and legacy_fips in valid_cids:
                co_map[(pr_fips, nm)] = legacy_fips
                co_map[(legacy_fips[:5], nm)] = legacy_fips
                uniq_map[nm] = legacy_fips
        if ct_town_bridge is not None and not ct_town_bridge.empty:
            for rec in ct_town_bridge.to_dict(orient="records"):
                tfips = clean_opt_str_scalar(rec.get("ct_town_fips") or rec.get("town_fips_2020"))
                tname = clean_opt_str_scalar(rec.get("town_name"))
                pr = clean_opt_str_scalar(rec.get("county_fips_2022"))
                if tfips and tname and tfips in valid_cids:
                    nm = _norm_vcu_token(tname)
                    if pr:
                        co_map[(pr, nm)] = tfips
                    uniq_map[nm] = tfips
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                if c22:
                    co_map[(c22, nm)] = cid
                uniq_map[nm] = cid

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = tail or praw
            token = re.sub(r"^\d+-", "", token.upper().strip())
            token = re.sub(r"\s+(?:DIST|DISTRICT|PCT|PRECINCT|WARD|WD)\b.*$", "", token)
            nm = _norm_vcu_token(token)
            out_ids.append(co_map.get((c22, nm)) or uniq_map.get(nm))
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "RI":
        uniq_map = {}
        co_map = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                if c22:
                    co_map[(c22, nm)] = cid
                uniq_map[nm] = cid

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = re.sub(r"\s+\d+[A-Z0-9-]*$", "", (tail or praw).upper().strip())
            nm = _norm_vcu_token(token)
            out_ids.append(co_map.get((c22, nm)) or uniq_map.get(nm))
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "MA":
        co_map = {}
        name_counts = {}
        uniq_map = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None), expand_dirs=True)
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                name_counts[nm] = name_counts.get(nm, 0) + 1
                if c22:
                    co_map[(c22, nm)] = cid
        for row in vcu_st.itertuples(index=False):
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None), expand_dirs=True)
            if nm and name_counts.get(nm) == 1:
                uniq_map[nm] = str(row.canonical_geo_id)
        # EAVS legacy column width truncates "MANCHESTER-BY-THE-SEA TOWN" -> "... T".
        for alias_key in ("MANCHESTER BY THE SEA T", "MANCHESTER"):
            if ("25009", alias_key) in co_map:
                cid_m = co_map[("25009", alias_key)]
                co_map.setdefault(("25009", "MANCHESTER BY THE SEA"), cid_m)
                uniq_map.setdefault("MANCHESTER BY THE SEA", cid_m)
                break

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = (tail or praw).upper().strip()
            token = re.sub(r"\s+(?:PCT|PRECINCT|WARD|WD|DIST|DISTRICT)\b.*$", "", token)
            token = re.sub(r"\s+\d+[A-Z0-9-]*$", "", token)
            nm = _norm_vcu_token(token, expand_dirs=True)
            out_ids.append(co_map.get((c22, nm)) or uniq_map.get(nm))
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "NH":
        ward_co_map: dict[tuple[str, str, int], str] = {}
        ward_uniq_counts: dict[tuple[str, int], int] = {}
        ward_uniq_map: dict[tuple[str, int], str] = {}
        town_co_map: dict[tuple[str, str], str] = {}
        town_uniq_counts: dict[str, int] = {}
        town_uniq_map: dict[str, str] = {}
        single_vcu_by_base: dict[tuple[str, str], list[str]] = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            jn = (clean_opt_str_scalar(getattr(row, "Jurisdiction_Name", None)) or "").upper()
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            m_num = re.match(r"^(.+?)\s+(\d{2})$", jn)
            if m_num:
                base = _norm_vcu_token(m_num.group(1), expand_dirs=True)
                wnum = int(m_num.group(2))
            else:
                base = _norm_vcu_token(jn, expand_dirs=True)
                wnum = 0
            if not base:
                continue
            single_vcu_by_base.setdefault((c22, base), []).append(cid)
            if wnum == 0:
                if c22:
                    town_co_map[(c22, base)] = cid
                town_uniq_counts[base] = town_uniq_counts.get(base, 0) + 1
                town_uniq_map[base] = cid
            else:
                if c22:
                    ward_co_map[(c22, base, wnum)] = cid
                ward_uniq_counts[(base, wnum)] = ward_uniq_counts.get((base, wnum), 0) + 1
                ward_uniq_map[(base, wnum)] = cid
        town_uniq_map = {k: v for k, v in town_uniq_map.items() if town_uniq_counts.get(k) == 1}
        ward_uniq_map = {k: v for k, v in ward_uniq_map.items() if ward_uniq_counts.get(k) == 1}

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = (tail or praw).upper().strip()
            mw = re.match(r"^(.+?)\s+WARD\s+0*(\d+)$", token)
            if mw:
                base = _norm_vcu_token(mw.group(1), expand_dirs=True)
                wnum = int(mw.group(2))
                out_ids.append(
                    ward_co_map.get((c22, base, wnum)) or ward_uniq_map.get((base, wnum))
                )
                continue
            base = _norm_vcu_token(token, expand_dirs=True)
            hit = town_co_map.get((c22, base)) or town_uniq_map.get(base)
            if hit is None:
                cands = single_vcu_by_base.get((c22, base), [])
                if len(cands) == 1:
                    hit = cands[0]
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "VT":
        co_map = {}
        name_counts = {}
        uniq_map = {}

        def _vt_key(val: str | None) -> str:
            k = _norm_vcu_token(val, expand_dirs=True)
            return re.sub(r"BURGH$", "BURG", k)

        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _vt_key(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                name_counts[nm] = name_counts.get(nm, 0) + 1
                if c22:
                    co_map[(c22, nm)] = cid
        for row in vcu_st.itertuples(index=False):
            nm = _vt_key(getattr(row, "Jurisdiction_Name", None))
            if nm and name_counts.get(nm) == 1:
                uniq_map[nm] = str(row.canonical_geo_id)

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = re.sub(r"\s+-\s+.*$", "", (tail or praw).upper().strip())
            nm = _vt_key(token)
            hit = co_map.get((c22, nm)) or uniq_map.get(nm)
            if hit is None:
                # Guard EAVS 15-character legacy truncation (e.g. "SOUTH BURLINGTO").
                expanded = re.sub(r"^S\.?\s+", "SOUTH ", token)
                expanded = re.sub(r"^N\.?\s+", "NORTH ", expanded)
                expanded = re.sub(r"^E\.?\s+", "EAST ", expanded)
                expanded = re.sub(r"^W\.?\s+", "WEST ", expanded)
                nm15 = _vt_key(expanded[:15])
                hit = co_map.get((c22, nm15)) or uniq_map.get(nm15)
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "WI":
        target_yr: int | None = None
        for yr_col in ("election_year", "Year"):
            if yr_col in st_pbw.columns:
                yr_vals = pd.to_numeric(st_pbw[yr_col], errors="coerce").dropna()
                if not yr_vals.empty:
                    target_yr = int(yr_vals.max())
                    break

        def _wi_vcu_rank(row_obj: Any) -> tuple[int, int, str]:
            first_y = pd.to_numeric(getattr(row_obj, "first_eavs_year", None), errors="coerce")
            last_y = pd.to_numeric(getattr(row_obj, "last_eavs_year", None), errors="coerce")
            ry_csv = clean_opt_str_scalar(getattr(row_obj, "reporting_years_csv", None)) or ""
            covers_target = 0
            if target_yr is not None:
                if ry_csv:
                    yrs_set = {tok.strip() for tok in ry_csv.split(",") if tok.strip()}
                    if str(target_yr) in yrs_set:
                        covers_target = 1
                elif pd.notna(first_y) and pd.notna(last_y):
                    if int(first_y) <= target_yr <= int(last_y):
                        covers_target = 1
            last_int = int(last_y) if pd.notna(last_y) else -1
            return (covers_target, last_int, str(row_obj.canonical_geo_id))

        wi_cousub_map: dict[str, str] = {}
        wi_co_cands: dict[tuple[str, tuple[str, str]], list[tuple[tuple[int, int, str], str]]] = {}
        wi_tv_body_kinds: dict[
            tuple[str, str], dict[str, list[tuple[tuple[int, int, str], str]]]
        ] = {}
        wi_mc_map: dict[tuple[str, str], str] = {}
        wi_mc_ambig: set[tuple[str, str]] = set()
        wi_uniq_cands: dict[tuple[str, str], list[tuple[tuple[int, int, str], str]]] = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            rank_k = _wi_vcu_rank(row)
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None))
            cs10 = clean_opt_str_scalar(getattr(row, "cousub_geoid_10", None))
            if cs10 and len(cs10) == 10 and cs10.isdigit():
                wi_cousub_map[cs10] = cid
            if c22 and cid.startswith("WI_") and len(cid) == 8 and cid[3:].isdigit():
                wi_cousub_map.setdefault(f"{c22}{cid[3:]}", cid)
            tk = _parse_wi_typed_vcu(getattr(row, "Jurisdiction_Name", None))
            if not tk[1]:
                continue
            is_mc = bool(getattr(row, "is_multi_county_vcu", False)) or not c22
            wi_uniq_cands.setdefault(tk, []).append((rank_k, cid))
            if not is_mc and c22:
                wi_co_cands.setdefault((c22, tk), []).append((rank_k, cid))
                if tk[0] in {"TOWN", "VILLAGE"}:
                    wi_tv_body_kinds.setdefault((c22, tk[1]), {}).setdefault(tk[0], []).append(
                        (rank_k, cid)
                    )
            else:
                if tk in wi_mc_map and wi_mc_map[tk] != cid:
                    del wi_mc_map[tk]
                    wi_mc_ambig.add(tk)
                elif tk not in wi_mc_ambig:
                    wi_mc_map[tk] = cid

        wi_co_map: dict[tuple[str, tuple[str, str]], str] = {
            k: max(cands, key=lambda item: item[0])[1] for k, cands in wi_co_cands.items()
        }
        wi_uniq_map: dict[tuple[str, str], str] = {}
        for tk, cands in wi_uniq_cands.items():
            # Unique across counties if strictly 1 distinct candidate or all share one county.
            distinct_cids = {cid for _, cid in cands}
            if len(distinct_cids) == 1:
                wi_uniq_map[tk] = next(iter(distinct_cids))
        # Unambiguous same-county Town<->Village fallback (handles municipal incorporations such
        # as Village of Greenville WI_31525 <-> Census 2020 Greenville town COUSUB 5508731525
        # without ever conflating counties that have BOTH an active Town and Village of the name).
        wi_tv_fallback: dict[tuple[str, str], str] = {}
        for (co_k, body_k), by_kind in wi_tv_body_kinds.items():
            if len(by_kind) == 1:
                only_cands = next(iter(by_kind.values()))
                wi_tv_fallback[(co_k, body_k)] = max(only_cands, key=lambda item: item[0])[1]

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            hit: str | None = None
            for cand in (praw, tail):
                c_s = str(cand).strip()
                if len(c_s) == 10 and c_s.isdigit() and c_s in wi_cousub_map:
                    hit = wi_cousub_map[c_s]
                    break
            if hit is None:
                tk = _parse_wi_typed_vcu(tail or praw)
                hit = wi_co_map.get((c22, tk))
                if hit is None:
                    hit = wi_mc_map.get(tk)
                if hit is None:
                    hit = wi_uniq_map.get(tk)
                if hit is None and c22 and tk[0] in {"TOWN", "VILLAGE"} and tk[1]:
                    hit = wi_tv_fallback.get((c22, tk[1]))
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    return direct_matched
