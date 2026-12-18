"""Optional zero-key MCDC Geocorr 2022 County -> CD119 helper with Duncan–Davis bounds.

Builds programmatic MCDC Geocorr 2022 requests (``kiloms=0`` required by SAS ``EDTPARMS``),
parses Geocorr's two-header CSV format, and delegates split-district allocation directly to
``eavs.geo_bridge.allocate_split_district_with_bounds`` so every congressional-district rate
ALWAYS ships with deterministic Duncan–Davis partial-identification bounds
(``[dd_rate_lb, dd_rate_ub]``), ``whole_county_denominator_share``, and fail-closed missing-
county / invalid-binomial guards.

Methodological Caveat (``weight_basis="pop20"``):
MCDC Geocorr 2022 weights county-to-CD119 intersections by **2020 total population (``pop20``)**,
NOT 18+ Voting-Age Population (VAP). Total-population weights are typically within ~0.3–1.0 pp
of VAP weights except in counties split across large college, military, or high-youth areas.
Gold-standard block-level VAP weights require Census ``NationalCD119.txt`` + 2020 P.L. 94-171
``P3_001N``. Every DataFrame returned by this module explicitly tags ``weight_basis = "pop20"``.

Sub-County / MCD Limitation (Why ``g1_=county`` Is Used):
Live probing against MCDC Geocorr 2022 (``apps.geocorr2022.sas``, version 1.9; ``state=Wi55``,
``g2_=cd119``) established that MCD-level allocation cannot be supported cleanly via Geocorr:
1. ``g1_=cousub20`` (as well as ``cousub`` and ``mcd``) is **rejected** by Geocorr SAS with
   ``"This request completed with errors."`` and SAS log ``ERROR: Variable COUSUB20 not found.``
2. Geocorr 2022's actual MCD geography parameter is ``g1_=cousub23`` (labeled
   ``"County subdivision (2020)"`` in CSV row 1), which returns 5-digit ``county`` + 5-digit
   ``cousub23`` rows whose ``afact`` sums to ``1.0`` per 10-digit ``(county, cousub23)`` pair
   rather than per 5-digit WI EAVS MCD: 45 multi-county Wisconsin municipalities split across
   2–4 county rows (15 spanning multiple CD119 districts), whereas WI EAVS reports 58
   multi-county municipalities as single 5-digit rows without ``county_fips_2022``.
3. Even after ``pop20`` re-weighting ``cousub23`` to 5-digit WI MCDs (1,849 unique codes),
   post-2020 municipal incorporations/dissolutions cause vintage drift against 2024 WI EAVS
   (1,847 / 1,851 match): 4 newly incorporated WI villages are absent from Geocorr ``cousub23``
   (``31375`` Greenleaf, ``31525`` Greenville, ``44847`` Lisbon, ``67320`` Rib Mountain), while
   2 dissolved/superseded Geocorr towns are absent from WI 2024 EAVS (``48025`` Town of Madison
   in ``WI-02``; ``31550`` Town of Greenville in ``WI-08``) and 2 superseded towns (``44850``
   Town of Lisbon in ``WI-05``; ``67325`` Town of Rib Mountain in ``WI-07``) plus 2 zero-mail
   tiny MCDs (``25575`` Town of Fence, ``50800`` Village of Melvina) carry zero denominator,
   causing 5 of 8 WI CD119 districts (``WI-02``, ``WI-03``, ``WI-05``, ``WI-07``, ``WI-08``) to
   fail closed under ``allocate_split_district_with_bounds``. Analogous vintage/prefix drift
   affects CT (0 / 169 10-digit match: Planning Regions ``09110–09190`` vs EAVS legacy
   ``09001–09015``) and MA (334 / 351 match: 17 city-charter COUSUB renumberings).
4. This module therefore stays at ``g1_=county`` (``county_fips_2022``) with deterministic
   Duncan–Davis bounds rather than hacking fragile municipal-incorporation aliases. True
   MCD-level CD119 allocation requires vintage-matched Census 2024 TIGER/BAF block-to-COUSUB +
   ``NationalCD119.txt`` + P.L. 94-171 VAP weights.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import io
from pathlib import Path
import re
from urllib.parse import urlencode, urljoin

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from census_context.config import (
    CD119_WEIGHTS_PARQUET_PATH,
    MANIFEST_PATH,
    STATE_CVAP_ABBR_TO_FIPS,
    STATE_CVAP_FIPS_TO_ABBR,
    load_manifest,
    write_parquet_atomic,
)
from eavs.download import build_http_client
from eavs.geo_bridge import allocate_split_district_with_bounds

DEFAULT_GEOCORR_ENDPOINT: str = "https://mcdc.missouri.edu/cgi-bin/broker"
DEFAULT_GEOCORR_PROGRAM: str = "apps.geocorr2022.sas"
DEFAULT_GEOCORR_SERVICE: str = "MCDC_long"
GEOCORR_WEIGHT_BASIS: str = "pop20"

CD119_METHODOLOGY_NOTE: str = (
    "MCDC Geocorr 2022 weights county-to-CD119 splits by 2020 total population "
    "(weight_basis='pop20'), not 18+ VAP (which requires Census NationalCD119.txt + "
    "2020 P.L. 94-171 P3_001N). All CD119 rates are computed via "
    "eavs.geo_bridge.allocate_split_district_with_bounds and always include "
    "Duncan-Davis bounds [dd_rate_lb, dd_rate_ub], whole_county_denominator_share, "
    "and fail-closed missing-county guards. Uses g1_=county intentionally: live Geocorr 2022 "
    "rejects g1_=cousub20 (SAS ERROR: Variable COUSUB20 not found), and its g1_=cousub23 "
    "MCD table splits multi-county WI MCDs by county and has post-2020 municipal incorporation/"
    "dissolution drift against 2024 WI EAVS (causing 5/8 WI CD119 districts to fail closed)."
)

_GEOCORR_CODE_RE = re.compile(r"^([A-Za-z]{2})(\d{2})$")
_CD119_FORMATTED_RE = re.compile(r"^[A-Z]{2}-\d{2}$")
_CSV_HREF_RE = re.compile(r"""href=["']\s*([^"']+\.csv)\s*["']""", re.IGNORECASE)
_HTML_OR_SAS_RE = re.compile(
    r"(?:<!doctype\s+html|<html\b|<body\b|href\s*=|This request completed with errors)",
    re.IGNORECASE,
)


def state_to_geocorr_code(state: str) -> str:
    """Normalize a Geocorr-supported state (`'PA'`, `'42'`, or `'Pa42'`) to `'Pa42'`.

    Restricted to the 52 jurisdictions covered by MCDC Geocorr 2022 (50 states + DC + PR;
    excludes AS, GU, MP, VI).
    """
    text = str(state).strip()
    if not text:
        raise ValueError("Empty state identifier for Geocorr 2022.")

    match = _GEOCORR_CODE_RE.match(text)
    if match:
        abbr = match.group(1).upper()
        fips = match.group(2)
        expected_fips = STATE_CVAP_ABBR_TO_FIPS.get(abbr)
        if expected_fips is None:
            raise ValueError(f"Unsupported Geocorr 2022 jurisdiction: {state!r}.")
        if expected_fips != fips:
            raise ValueError(
                f"Mismatched Geocorr state code {state!r}: "
                f"{abbr} has FIPS {expected_fips!r}, not {fips!r}."
            )
        return f"{abbr.title()}{fips}"

    if text.isdigit():
        fips = text.zfill(2)
        abbr = STATE_CVAP_FIPS_TO_ABBR.get(fips)
        if abbr is None:
            raise ValueError(f"Unsupported 2-digit state FIPS for Geocorr 2022: {state!r}.")
        return f"{abbr.title()}{fips}"

    abbr = text.upper()
    fips = STATE_CVAP_ABBR_TO_FIPS.get(abbr)
    if fips is None:
        raise ValueError(f"Unsupported state abbreviation for Geocorr 2022: {state!r}.")
    return f"{abbr.title()}{fips}"


def build_geocorr_cd119_url(
    state_geocorr_code: str,
    *,
    include_sas_defaults: bool = True,
    endpoint: str | None = None,
    manifest_path: Path = MANIFEST_PATH,
) -> str:
    """Build the verified zero-key MCDC Geocorr 2022 County -> CD119 URL (with `kiloms=0`).

    Intentionally queries `g1_=county` rather than sub-county MCDs: live Geocorr 2022 rejects
    `g1_=cousub20` (`ERROR: Variable COUSUB20 not found.`), and `g1_=cousub23` splits
    multi-county WI MCDs across counties and has post-2020 incorporation/dissolution drift vs
    2024 WI EAVS (see module docstring).
    """
    normalized_state = state_to_geocorr_code(state_geocorr_code)
    manifest = load_manifest(manifest_path)
    entry = manifest.get("geocorr_2022_cd119", {})
    base = endpoint or str(entry.get("endpoint") or DEFAULT_GEOCORR_ENDPOINT)
    program = str(entry.get("program") or DEFAULT_GEOCORR_PROGRAM)
    service = str(entry.get("service") or DEFAULT_GEOCORR_SERVICE)

    params: list[tuple[str, str]] = [
        ("_PROGRAM", program),
        ("_SERVICE", service),
        ("state", normalized_state),
        ("g1_", "county"),
        ("g2_", "cd119"),
        ("wtvar", GEOCORR_WEIGHT_BASIS),
        ("nozerob", "1"),
        ("fileout", "1"),
        ("filefmt", "csv"),
        ("kiloms", "0"),
    ]
    if include_sas_defaults:
        # Live MCDC Geocorr 2022 SAS EDTPARMS requires explicit empty optional parameters
        # alongside kiloms=0 so macro numeric comparisons (%EVAL on latitude/longitude/lstfmt)
        # do not abort with "This request completed with errors."
        params.extend(
            [
                ("_debug", "0"),
                ("lstfmt", "html"),
                ("title", ""),
                ("counties", ""),
                ("metros", ""),
                ("places", ""),
                ("oropt", ""),
                ("latitude", ""),
                ("longitude", ""),
                ("distance", ""),
                ("locname", ""),
            ]
        )
    return f"{base}?{urlencode(params)}"


def extract_geocorr_csv_url(
    html_text: str,
    *,
    base_url: str = "https://mcdc.missouri.edu",
) -> str:
    """Extract the generated `.csv` output URL from Geocorr 2022's HTML job response."""
    if "This request completed with errors" in html_text:
        raise ValueError(
            "MCDC Geocorr 2022 returned a SAS error page ('This request completed with errors')."
        )
    match = _CSV_HREF_RE.search(html_text)
    if match is None:
        raise ValueError("Could not find a .csv download link in MCDC Geocorr 2022 HTML output.")
    return urljoin(base_url, match.group(1).strip())


def parse_geocorr_cd119_csv(text_or_path: str | Path) -> pd.DataFrame:
    """Parse an MCDC Geocorr 2022 `county -> cd119` CSV (skipping descriptive row 1).

    Normalizes 5-digit `county_fips_2022` (note Geocorr 2022 emits CT Planning Regions
    `09110–09190` for `g1_=county`), formats `cd119` as `"{ST}-{NN}"` (e.g. `"PA-04"`,
    `"NC-13"`, `"DE-00"`), parses `afact` in `[0, 1]`, and attaches `weight_basis="pop20"`.
    """
    if isinstance(text_or_path, Path):
        raw_text = text_or_path.read_text(encoding="utf-8")
    else:
        raw_str = str(text_or_path)
        if "\n" not in raw_str and "\r" not in raw_str and Path(raw_str).exists():
            raw_text = Path(raw_str).read_text(encoding="utf-8")
        else:
            raw_text = raw_str

    header_df = pd.read_csv(io.StringIO(raw_text), nrows=0, dtype=str)
    cols_lower = {c.strip().lower(): c for c in header_df.columns}
    for req in ("county", "cd119", "afact"):
        if req not in cols_lower:
            raise ValueError(
                f"Geocorr CD119 CSV missing required column {req!r}; got {list(header_df.columns)}."
            )

    df = pd.read_csv(io.StringIO(raw_text), skiprows=[1], dtype=str, keep_default_na=True)
    df.columns = [c.strip() for c in df.columns]
    col_map = {c.lower(): c for c in df.columns}

    county_raw = df[col_map["county"]].astype("string").str.strip()
    county_clean = county_raw.str.replace(r"\.0$", "", regex=True).str.zfill(5)
    if county_clean.isna().any() or not county_clean.str.match(r"^\d{5}$").all():
        bad = county_raw[county_clean.isna() | ~county_clean.str.match(r"^\d{5}$")].tolist()[:5]
        raise ValueError(f"Invalid 5-digit county FIPS code(s) in Geocorr CSV: {bad}")

    state_fips = county_clean.str.slice(0, 2)
    if "stab" in col_map:
        stab = df[col_map["stab"]].astype("string").str.strip().str.upper()
        fallback_stab = state_fips.map(STATE_CVAP_FIPS_TO_ABBR)
        state_abbr = stab.where(stab.notna() & (stab != ""), fallback_stab)
    else:
        state_abbr = state_fips.map(STATE_CVAP_FIPS_TO_ABBR)

    if state_abbr.isna().any():
        bad_st = sorted(set(state_fips[state_abbr.isna()].tolist()))
        raise ValueError(f"Unknown or unsupported state FIPS code(s) in Geocorr CSV: {bad_st}")

    cd_raw = df[col_map["cd119"]].astype("string").str.strip().str.upper()
    cd_formatted: list[str] = []
    for st, cd_val in zip(state_abbr.tolist(), cd_raw.tolist(), strict=True):
        if cd_val is None or pd.isna(cd_val) or not str(cd_val).strip():
            raise ValueError(f"Missing cd119 code in Geocorr CSV for state {st!r}.")
        token = str(cd_val).strip()
        if token.endswith(".0") and token[:-2].isdigit():
            token = token[:-2]
        if _CD119_FORMATTED_RE.match(token):
            cd_formatted.append(token)
        elif token.isdigit():
            cd_formatted.append(f"{st}-{token.zfill(2)}")
        else:
            raise ValueError(f"Unparseable cd119 value {cd_val!r} for state {st!r}.")

    afact_raw = df[col_map["afact"]].astype("string").str.strip()
    afact_num = pd.to_numeric(afact_raw, errors="coerce").astype("float64")
    if afact_num.isna().any():
        bad_afact = afact_raw[afact_num.isna()].tolist()[:5]
        raise ValueError(f"Non-numeric afact weight(s) in Geocorr CSV: {bad_afact}")
    if ((afact_num < 0.0) | (afact_num > 1.0 + 1e-6)).any():
        bad_rng = afact_num[(afact_num < 0.0) | (afact_num > 1.0 + 1e-6)].tolist()[:5]
        raise ValueError(f"Geocorr afact weights outside [0, 1] (+1e-6 tol): {bad_rng}")
    afact_num = afact_num.clip(upper=1.0)

    out_data: dict[str, object] = {
        "county_fips_2022": pd.Series(county_clean.tolist(), dtype=pd.ArrowDtype(pa.string())),
        "state_fips": pd.Series(state_fips.tolist(), dtype=pd.ArrowDtype(pa.string())),
        "State_Abbr": pd.Series(state_abbr.tolist(), dtype=pd.ArrowDtype(pa.string())),
        "cd119": pd.Series(cd_formatted, dtype=pd.ArrowDtype(pa.string())),
        "afact": pd.Series(afact_num.to_numpy(dtype=float), dtype=pd.ArrowDtype(pa.float64())),
        "weight_basis": pd.Series(
            [GEOCORR_WEIGHT_BASIS] * len(df), dtype=pd.ArrowDtype(pa.string())
        ),
    }

    if "countyname" in col_map:
        cname = df[col_map["countyname"]].astype("string").str.strip()
        out_data["county_name"] = pd.Series(cname.tolist(), dtype=pd.ArrowDtype(pa.string()))
    if "pop20" in col_map:
        pop20 = pd.to_numeric(df[col_map["pop20"]].astype("string").str.strip(), errors="coerce")
        out_data["pop20"] = pop20.round().astype(pd.ArrowDtype(pa.int64()))

    out = pd.DataFrame(out_data)
    out = out.sort_values(["county_fips_2022", "cd119"], kind="mergesort").reset_index(drop=True)
    return out


def fetch_geocorr_cd119(
    state_geocorr_code: str,
    *,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Fetch and parse MCDC Geocorr 2022 `county -> cd119` (`pop20`) weights for one state."""
    query_url = build_geocorr_cd119_url(state_geocorr_code, manifest_path=manifest_path)
    with build_http_client(transport=transport) as client:
        resp = client.get(query_url)
        resp.raise_for_status()
        body = resp.text
        content_type = resp.headers.get("content-type", "").lower()
        is_html_or_sas = "text/html" in content_type or bool(_HTML_OR_SAS_RE.search(body))
        if is_html_or_sas:
            csv_url = extract_geocorr_csv_url(body, base_url=str(resp.url))
            csv_resp = client.get(csv_url)
            csv_resp.raise_for_status()
            csv_text = csv_resp.text
        else:
            csv_text = body

    df = parse_geocorr_cd119_csv(csv_text)
    logger.info(
        f"Fetched {len(df):,} Geocorr 2022 county->CD119 fragment row(s) for {state_geocorr_code}."
    )
    return df


def allocate_county_metrics_to_cd119(
    county_df: pd.DataFrame,
    geocorr_weights_df: pd.DataFrame,
    *,
    county_col: str = "county_fips_2022",
    numer_col: str = "numerator",
    denom_col: str = "denominator",
    group_cols: Sequence[str] = ("Year", "State_Abbr"),
    whole_county_tol: float = 1e-6,
) -> pd.DataFrame:
    """Allocate county EAVS metrics to CD119 via `allocate_split_district_with_bounds`.

    Always emits Duncan–Davis bounds (`dd_rate_lb`, `dd_rate_ub`, `dd_bound_width`),
    `whole_county_denominator_share`, partial-coverage fail-closed indicators
    (`n_counties_reporting`, `n_counties_missing`, `has_missing_county`,
    `missing_county_weight_share`), `has_invalid_binomial_county`, and explicit
    `weight_basis` (defaults to `"pop20"`).
    """
    req_w = {county_col, "cd119", "afact"}
    if missing := sorted(req_w - set(geocorr_weights_df.columns)):
        raise ValueError(f"geocorr_weights_df missing required column(s): {missing}")

    if "weight_basis" in geocorr_weights_df.columns:
        bases = sorted(
            {
                str(v).strip()
                for v in geocorr_weights_df["weight_basis"].dropna().tolist()
                if str(v).strip()
            }
        )
        weight_basis = (
            bases[0] if len(bases) == 1 else ("; ".join(bases) if bases else GEOCORR_WEIGHT_BASIS)
        )
    else:
        weight_basis = GEOCORR_WEIGHT_BASIS

    allocated = allocate_split_district_with_bounds(
        county_df,
        geocorr_weights_df,
        county_col=county_col,
        district_col="cd119",
        weight_col="afact",
        numer_col=numer_col,
        denom_col=denom_col,
        group_cols=group_cols,
        whole_county_tol=whole_county_tol,
    )
    allocated["weight_basis"] = pd.Series(
        [weight_basis] * len(allocated),
        index=allocated.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    return allocated


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch MCDC Geocorr 2022 county -> CD119 (pop20) weights for state(s)."
    )
    parser.add_argument(
        "--states",
        nargs="+",
        required=True,
        help="State codes/abbreviations (e.g. PA NC WI or Pa42 Nc37 Wi55).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=CD119_WEIGHTS_PARQUET_PATH,
        help="Output Parquet path for combined Geocorr CD119 weights.",
    )
    args = parser.parse_args(argv)
    frames = [fetch_geocorr_cd119(st) for st in args.states]
    combined = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["county_fips_2022", "cd119"], kind="mergesort")
        .reset_index(drop=True)
    )
    target = write_parquet_atomic(combined, args.out)
    logger.success(f"Saved {len(combined):,} Geocorr CD119 weight rows to {target}.")


if __name__ == "__main__":
    main()
