"""Which places and years the known errors in the published EAVS data affect.

Parses `eavs/assets/upstream_errata.csv` once into key sets, for the Python tables and the
DocSpec `known_errors` function.
"""

from __future__ import annotations

from dataclasses import dataclass
import re

from eavs.fips import load_ct_planning_region_map
from eavs.provenance import load_upstream_errata

SUBCOUNTY_VCU_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT", "WI"})
ERRATA_FIPS10_RE = re.compile(r"\b(\d{4})\|([A-Z]{2})\|(\d{10})\b")


@dataclass(frozen=True)
class ErrataIndex:
    """Parsed upstream EAC errata lookup tables derived once from `load_upstream_errata()`."""

    all_county_keys: frozenset[tuple[int, str, str]]
    all_juris_fips10_keys: frozenset[tuple[int, str, str]]
    all_state_year_keys: frozenset[tuple[int, str]]
    mart3_mask_counties: frozenset[tuple[int, str, str]]
    mart3_mask_juris_fips10: frozenset[tuple[int, str, str]]
    mart3_sentinel_mask_counties: frozenset[tuple[int, str, str]]
    vt_shift_state_years: frozenset[tuple[int, str]]
    mail_swap_counties: frozenset[tuple[int, str, str]]
    mail_swap_state_years: frozenset[tuple[int, str]]
    pollworker_swap_counties: frozenset[tuple[int, str, str]]
    pollworker_swap_state_years: frozenset[tuple[int, str]]
    pollworker_floor_state_years: frozenset[tuple[int, str]]
    turnout_errata_counties: frozenset[tuple[int, str, str]]
    turnout_errata_state_years: frozenset[tuple[int, str]]
    medsl_blanks_folded_state_years: frozenset[tuple[int, str]]


def load_errata_index() -> ErrataIndex:
    """Parse `eavs/assets/upstream_errata.csv` into category-indexed key sets."""
    errata_df = load_upstream_errata()
    all_county: set[tuple[int, str, str]] = set()
    all_fips10: set[tuple[int, str, str]] = set()
    all_sy: set[tuple[int, str]] = set()
    m3_mask: set[tuple[int, str, str]] = set()
    m3_juris_fips10: set[tuple[int, str, str]] = set()
    m3_sentinel_mask: set[tuple[int, str, str]] = set()
    vt_shift_sy: set[tuple[int, str]] = set()
    mail_co: set[tuple[int, str, str]] = set()
    mail_sy: set[tuple[int, str]] = set()
    pw_co: set[tuple[int, str, str]] = set()
    pw_sy: set[tuple[int, str]] = set()
    pw_floor_sy: set[tuple[int, str]] = set()
    turnout_co: set[tuple[int, str, str]] = set()
    turnout_sy: set[tuple[int, str]] = set()
    medsl_blanks_sy: set[tuple[int, str]] = set()

    mail_swap_ids = {
        "IL_2020_ST_CLAIR_SECTION_A_SWAP",
        "IL_2020_STARK_SECTION_A_SWAP",
        "IL_2022_PERRY_SECTION_AC_ANOMALY",
        "UT_2022_WASHINGTON_MAIL_RET_MISENTRY",
        "KS_2020_JOHNSON_MAIL_RET_ZERO",
    }
    turnout_err_sy_ids = {
        "AL_2014_PRE2020_TURNOUT_OMISSION",
        "IA_2006_PRE2020_TURNOUT_PARTIAL",
        "MA_2006_PRE2020_TURNOUT_PARTIAL",
        "VT_2006_PRE2020_TURNOUT_PARTIAL",
        "MD_2006_PRE2020_REPORTING_GAPS",
        "NY_2006_PRE2020_REPORTING_GAPS",
        "WI_2006_PRE2020_REPORTING_GAPS",
    }
    turnout_err_co_ids = {
        "NJ_2006_PRE2020_TURNOUT_ED_OMISSION",
        "IL_2018_JERSEY_REMOV_MAIL_ANOMALY",
        "AR_2024_MISSING_TURNOUT_CVAP_BIAS",
        "CT_2024_TURNOUT_ANOMALY",
        "RI_2020_NEWPORT_NEW_SHOREHAM_DF_SWAP",
        "RI_2020_WEST_GREENWICH_DF_ANOMALY",
        "IL_2022_PERRY_SECTION_AC_ANOMALY",
    }

    ct_pr_map = load_ct_planning_region_map()
    for row in errata_df.itertuples(index=False):
        err_id = str(row.erratum_id)
        st = str(row.state_abbr).upper()
        scope = str(row.scope).lower()
        cols = {t.strip() for t in str(row.affected_columns).split(";") if t.strip()}
        years = [int(t.strip()) for t in str(row.years).split(";") if t.strip()]
        fips_matches = ERRATA_FIPS10_RE.findall(str(row.evidence_summary))

        is_m3_err = err_id.endswith("_SECTION_A_SWAP") or (
            "regist_tot" in cols and "remov_tot" in cols
        )
        is_mail_err = err_id in mail_swap_ids
        is_pw_err = "pworker_tot" in cols
        is_turnout_co_err = err_id in turnout_err_co_ids

        if (
            scope == "jurisdiction"
            or (scope == "multi_jurisdiction" and (is_m3_err or is_turnout_co_err))
        ) and not fips_matches:
            raise ValueError(
                f"Erratum {err_id!r} has scope={scope!r} but no canonical "
                "YYYY|ST|FIPS10 token in evidence_summary."
            )

        if err_id == "VT_S_TOWN_FIPS_SHIFT":
            for yr in years:
                vt_shift_sy.add((yr, st))
                all_sy.add((yr, st))
        elif err_id == "MA_2024_PWORKER_STATUTORY_FLOOR":
            # Section-D-scoped advisory routed to mart_4, mart_5, and mart_9 (never all_sy).
            for yr in years:
                pw_sy.add((yr, st))
                pw_floor_sy.add((yr, st))
        elif err_id.endswith("_MEDSL_BLANKS_IN_OTHER"):
            # Upstream MEDSL blank absorption routed strictly to mart_1 (NEVER pollutes all_sy).
            for yr in years:
                medsl_blanks_sy.add((yr, st))
        elif scope == "statewide":
            for yr in years:
                all_sy.add((yr, st))
                if err_id == "WI_2008_MAIL_RET_REJ_COLUMN_SWAP":
                    mail_sy.add((yr, st))
                if err_id == "TX_2012_POLLPLACE_TURNOUT_SWAP" or is_pw_err:
                    pw_sy.add((yr, st))
        if err_id in turnout_err_sy_ids:
            for yr in years:
                turnout_sy.add((yr, st))
                all_sy.add((yr, st))

        for yr_str, m_st, fips10 in fips_matches:
            yr_i = int(yr_str)
            co5 = ct_pr_map.get(fips10, fips10[:5]) if m_st == "CT" else fips10[:5]
            all_fips10.add((yr_i, m_st, fips10))
            all_county.add((yr_i, m_st, co5))
            if is_m3_err:
                if m_st in SUBCOUNTY_VCU_STATES and fips10[5:] != "00000":
                    m3_juris_fips10.add((yr_i, m_st, fips10))
                    m3_sentinel_mask.add((yr_i, m_st, co5))
                else:
                    m3_mask.add((yr_i, m_st, co5))
                    m3_sentinel_mask.add((yr_i, m_st, co5))
            if is_mail_err:
                mail_co.add((yr_i, m_st, co5))
            if is_pw_err:
                pw_co.add((yr_i, m_st, co5))
            if is_turnout_co_err:
                turnout_co.add((yr_i, m_st, co5))

    return ErrataIndex(
        all_county_keys=frozenset(all_county),
        all_juris_fips10_keys=frozenset(all_fips10),
        all_state_year_keys=frozenset(all_sy),
        mart3_mask_counties=frozenset(m3_mask),
        mart3_mask_juris_fips10=frozenset(m3_juris_fips10),
        mart3_sentinel_mask_counties=frozenset(m3_sentinel_mask),
        vt_shift_state_years=frozenset(vt_shift_sy),
        mail_swap_counties=frozenset(mail_co),
        mail_swap_state_years=frozenset(mail_sy),
        pollworker_swap_counties=frozenset(pw_co),
        pollworker_swap_state_years=frozenset(pw_sy),
        pollworker_floor_state_years=frozenset(pw_floor_sy),
        turnout_errata_counties=frozenset(turnout_co),
        turnout_errata_state_years=frozenset(turnout_sy),
        medsl_blanks_folded_state_years=frozenset(medsl_blanks_sy),
    )
