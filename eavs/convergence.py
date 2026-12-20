"""Prototype "convergence score": rank findings by how many independent checks agree.

A *finding* is a plain statement about one place (local peak) or the whole country
(national pattern), for one topic and one EAVS cycle. Each finding is tested by several
checks. A check is one rate (numerator / denominator) read from a different EAVS item or a
different cycle. The score counts how many checks point the same way, after:

* Small-place damping. Every rate is shrunk toward its national mean with an empirical-Bayes
  beta-binomial prior (method of moments, per cycle). A county with 40 mail ballots cannot
  look extreme unless the evidence is overwhelming. Checks with a denominator under
  ``MIN_DENOM`` are not counted at all.
* Data-quality damping. A check loses weight when the jurisdiction-year has a documented
  upstream erratum on one of its columns (``eavs/assets/upstream_errata.csv``), when the
  numerator exceeds the denominator, or when the value is missing (EAC sentinel codes are
  already NA in the cleaned time series).

Outputs (``data/processed/convergence/``):

* ``local_findings.parquet``: one row per jurisdiction-year-topic where the headline check is
  extreme, with ``checks_agree`` / ``checks_available`` and ``convergence_score``.
* ``national_patterns.parquet``: one row per topic-cycle with how many states moved the same
  way since the previous cycle ("seen across states").

This is a prototype for the website's ranking of findings, not a statistical test.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

from loguru import logger
import numpy as np
import pandas as pd

from eavs.config import CLEANED_DATA_DIR, PROCESSED_DATA_DIR

ERRATA_PATH: Path = Path(__file__).parent / "assets" / "upstream_errata.csv"
DEFAULT_TIMESERIES_PATH: Path = CLEANED_DATA_DIR / "timeseries.parquet"
DEFAULT_OUT_DIR: Path = PROCESSED_DATA_DIR / "convergence"

MIN_DENOM: int = 30
"""Checks with fewer than this many items in the denominator are not counted."""
Z_AGREE: float = 2.0
"""A check agrees when its shrunk rate is this many robust SDs from the national centre."""
Z_HEADLINE: float = 2.5
"""The headline check must clear this bar before a local finding is considered at all."""
ERRATUM_WEIGHT: float = 0.25
STATE_CHANGE_MIN: float = 0.15
"""Relative change in a state's rate that counts as "moved" for national patterns."""


@dataclass(frozen=True)
class Check:
    """One rate that can corroborate a finding."""

    key: str
    label: str
    numer: tuple[str, ...]
    denom: tuple[str, ...]
    lag: int = 0  # cycles back (2 = same rate two years earlier)
    min_year: int = 2004


@dataclass(frozen=True)
class Topic:
    """A question the site asks, with a headline rate and corroborating checks."""

    key: str
    question: str
    high_statement: str
    low_statement: str
    checks: tuple[Check, ...]
    min_year: int = 2008
    direction: str = "both"  # "high", "low" or "both"
    supports: tuple[str, ...] = field(default=())

    @property
    def headline(self) -> Check:
        return self.checks[0]


def _c(key, label, numer, denom, lag=0, min_year=2004) -> Check:
    numer = (numer,) if isinstance(numer, str) else tuple(numer)
    denom = (denom,) if isinstance(denom, str) else tuple(denom)
    return Check(key, label, numer, denom, lag, min_year)


TOPICS: tuple[Topic, ...] = (
    Topic(
        key="mail_rejection",
        question="Were mail ballots turned away?",
        high_statement="A larger share of returned mail ballots was rejected than in most places",
        low_statement="Almost no returned mail ballots were rejected",
        checks=(
            _c("mail_rej_rate", "Mail ballots rejected", "mail_rej_tot", "mail_ret"),
            _c("mail_rej_rate_prev", "Same rate, previous cycle", "mail_rej_tot", "mail_ret", 2),
            _c("mail_rej_rate_prev2", "Same rate, two cycles back", "mail_rej_tot", "mail_ret", 4),
            _c(
                "mail_rej_sig",
                "Rejected for a signature problem",
                ("mail_rej_novotersign", "mail_rej_nomatchsign", "mail_rej_nowitnsign"),
                "mail_ret",
                min_year=2016,
            ),
            _c(
                "mail_rej_late",
                "Rejected for arriving late",
                "mail_rej_late",
                "mail_ret",
                min_year=2016,
            ),
            _c(
                "mail_cure_fail",
                "Ballots sent for a fix that were still rejected",
                "mail_cure_rej",
                "mail_cure_tot",
                min_year=2022,
            ),
        ),
        min_year=2016,
    ),
    Topic(
        key="provisional",
        question="Did many voters have to cast a provisional ballot?",
        high_statement="Many more voters cast provisional ballots than in most places",
        low_statement="Very few voters cast provisional ballots",
        checks=(
            _c("prov_rate", "Provisional ballots per ballot cast", "prov_tot", "turnout_tot"),
            _c("prov_rate_prev", "Same rate, previous cycle", "prov_tot", "turnout_tot", 2),
            _c("prov_rate_prev2", "Same rate, two cycles back", "prov_tot", "turnout_tot", 4),
            _c("prov_rej_rate", "Provisional ballots not counted", "prov_rej", "prov_tot"),
            _c(
                "prov_wrong_place",
                "Not counted: wrong place or not registered",
                ("prov_rej_notreginstate", "prov_rej_wrongjuris", "prov_rej_wrongprecinct"),
                "prov_tot",
                min_year=2016,
            ),
        ),
    ),
    Topic(
        key="removals",
        question="Were many people removed from the voter rolls?",
        high_statement="A larger share of registered voters was removed from the rolls",
        low_statement="Very few registered voters were removed from the rolls",
        checks=(
            _c("remov_rate", "Removed from the rolls", "remov_tot", "regist_tot"),
            _c("remov_rate_prev", "Same rate, previous cycle", "remov_tot", "regist_tot", 2),
            _c("remov_rate_prev2", "Same rate, two cycles back", "remov_tot", "regist_tot", 4),
            _c(
                "remov_novote",
                "Removed for not voting / no contact",
                "remov_novote",
                "regist_tot",
                min_year=2016,
            ),
            _c("confnotc_rate", "Confirmation notices sent", "confnotc_tot", "regist_tot"),
            _c("inactive_share", "Registrations marked inactive", "regist_inctv", "regist_tot"),
        ),
    ),
    Topic(
        key="uocava",
        question="Did military and overseas ballots come back and count?",
        high_statement="More military and overseas ballots were rejected than in most places",
        low_statement="Almost no military and overseas ballots were rejected",
        checks=(
            _c("uocava_rej_rate", "Military / overseas ballots rejected", "rej_tot", "retrn_tot"),
            _c("uocava_rej_prev", "Same rate, previous cycle", "rej_tot", "retrn_tot", 2),
            _c("uocava_rej_prev2", "Same rate, two cycles back", "rej_tot", "retrn_tot", 4),
            _c(
                "uocava_rej_late",
                "Rejected for arriving late",
                "rej_late_tot",
                "retrn_tot",
                min_year=2012,
            ),
            _c("fpca_rej", "Ballot requests (FPCA) rejected", "fpca_rej_tot", "fpca_tot"),
        ),
        direction="high",
    ),
)


# ---------------------------------------------------------------------------
# Rates and shrinkage
# ---------------------------------------------------------------------------


def _sum_cols(df: pd.DataFrame, cols: Sequence[str]) -> pd.Series:
    present = [c for c in cols if c in df.columns]
    if not present:
        return pd.Series(np.nan, index=df.index)
    block = df[present].apply(pd.to_numeric, errors="coerce")
    out = block.sum(axis=1, min_count=1)
    # A multi-column numerator is only valid when at least one part is reported.
    return out


def _fit_beta_prior(n: np.ndarray, x: np.ndarray) -> tuple[float, float]:
    """Method-of-moments beta prior for binomial rates, weighted toward larger places."""
    ok = (n >= MIN_DENOM) & np.isfinite(x) & np.isfinite(n)
    if ok.sum() < 20:
        return (np.nan, np.nan)
    p = x[ok] / n[ok]
    w = n[ok]
    m = np.average(p, weights=w)
    v_obs = np.average((p - m) ** 2, weights=w)
    # Subtract expected binomial sampling variance to estimate the between-place variance.
    v_bin = np.average(m * (1 - m) / n[ok], weights=w)
    v = max(v_obs - v_bin, 1e-8)
    m = min(max(m, 1e-6), 1 - 1e-6)
    common = m * (1 - m) / v - 1
    if common <= 0:
        common = 1.0
    return (m * common, (1 - m) * common)


def shrunk_rates(num: pd.Series, den: pd.Series, year: pd.Series) -> pd.DataFrame:
    """Return raw rate, shrunk rate and a robust z-score per row, fit separately per cycle."""
    out = pd.DataFrame(index=num.index, columns=["raw", "shrunk", "z", "n"], dtype=float)
    valid = num.notna() & den.notna() & (den > 0) & (num >= 0) & (num <= den)
    for y, idx in num[valid].groupby(year[valid]).groups.items():
        n = den.loc[idx].to_numpy(float)
        x = num.loc[idx].to_numpy(float)
        a, b = _fit_beta_prior(n, x)
        if not np.isfinite(a):
            continue
        post = (x + a) / (n + a + b)
        logit = np.log(post / (1 - post))
        big = n >= MIN_DENOM
        centre = np.median(logit[big])
        mad = np.median(np.abs(logit[big] - centre)) * 1.4826
        if not np.isfinite(mad) or mad <= 0:
            continue
        out.loc[idx, "raw"] = x / n
        out.loc[idx, "shrunk"] = post
        out.loc[idx, "z"] = np.where(big, (logit - centre) / mad, np.nan)
        out.loc[idx, "n"] = n
    return out


# ---------------------------------------------------------------------------
# Data-quality weights
# ---------------------------------------------------------------------------


def load_errata(path: Path = ERRATA_PATH) -> pd.DataFrame:
    """Explode the errata ledger into (state, year, column) rows."""
    if not path.exists():
        return pd.DataFrame(columns=["State_Abbr", "Year", "column", "erratum_id"])
    e = pd.read_csv(path, dtype=str)
    rows = []
    for _, r in e.iterrows():
        for y in str(r.get("years", "")).split(";"):
            for c in str(r.get("affected_columns", "")).split(";"):
                if y.strip().isdigit() and c.strip():
                    rows.append((r["state_abbr"], int(y), c.strip(), r["erratum_id"]))
    return pd.DataFrame(rows, columns=["State_Abbr", "Year", "column", "erratum_id"])


def _erratum_mask(df: pd.DataFrame, errata: pd.DataFrame, cols: Sequence[str]) -> pd.Series:
    """True where the row's state-year has an erratum touching any of `cols` (state-level match)."""
    if errata.empty:
        return pd.Series(False, index=df.index)
    hit = errata[errata["column"].isin(cols)][["State_Abbr", "Year"]].drop_duplicates()
    hit["_hit"] = True
    m = df[["State_Abbr", "Year"]].merge(hit, how="left", on=["State_Abbr", "Year"])["_hit"]
    return pd.Series(m.fillna(False).to_numpy(bool), index=df.index)


# ---------------------------------------------------------------------------
# Local findings
# ---------------------------------------------------------------------------


def _key(df: pd.DataFrame) -> pd.Series:
    return df["State_Abbr"].astype(str) + "|" + df["FIPSCode"].astype(str)


def score_topic(ts: pd.DataFrame, topic: Topic, errata: pd.DataFrame) -> pd.DataFrame:
    """Compute every check for every jurisdiction-year, then score headline-extreme rows."""
    base = ts[["State_Abbr", "FIPSCode", "Jurisdiction_Name", "Year"]].copy()
    base["_k"] = _key(ts)
    zs: dict[str, pd.Series] = {}
    ws: dict[str, pd.Series] = {}
    raws: dict[str, pd.Series] = {}
    ns: dict[str, pd.Series] = {}
    for chk in topic.checks:
        num = _sum_cols(ts, chk.numer)
        den = _sum_cols(ts, chk.denom)
        r = shrunk_rates(num, den, ts["Year"])
        r.loc[ts["Year"] < chk.min_year, ["z", "raw", "shrunk"]] = np.nan
        weight = pd.Series(1.0, index=ts.index)
        weight[_erratum_mask(ts, errata, chk.numer + chk.denom)] = ERRATUM_WEIGHT
        weight[(num > den) & den.notna()] = 0.0
        frame = pd.DataFrame(
            {
                "_k": base["_k"],
                "Year": ts["Year"],
                "z": r["z"],
                "w": weight,
                "raw": r["raw"],
                "n": r["n"],
            }
        )
        if chk.lag:
            frame = frame.assign(Year=frame["Year"] + chk.lag)
            frame = base[["_k", "Year"]].merge(frame, how="left", on=["_k", "Year"])
            frame.index = base.index
        zs[chk.key] = frame["z"]
        ws[chk.key] = frame["w"].fillna(0.0)
        raws[chk.key] = frame["raw"]
        ns[chk.key] = frame["n"]

    head = topic.headline.key
    out = base.copy()
    hz = zs[head]
    sign = np.sign(hz)
    extreme = hz.abs() >= Z_HEADLINE
    if topic.direction == "high":
        extreme &= hz > 0
    elif topic.direction == "low":
        extreme &= hz < 0
    extreme &= ts["Year"] >= topic.min_year

    agree_w = pd.Series(0.0, index=ts.index)
    avail_w = pd.Series(0.0, index=ts.index)
    against_w = pd.Series(0.0, index=ts.index)
    agree_n = pd.Series(0, index=ts.index)
    avail_n = pd.Series(0, index=ts.index)
    agreeing: dict[str, pd.Series] = {}
    for chk in topic.checks:
        z = zs[chk.key]
        w = ws[chk.key].where(z.notna(), 0.0)
        has = z.notna() & (w > 0)
        agrees = (
            has & (np.sign(z) == sign) & (z.abs() >= (Z_HEADLINE if chk.key == head else Z_AGREE))
        )
        against = has & (np.sign(z) == -sign) & (z.abs() >= 1.0)
        agree_w += np.where(agrees, w, 0.0)
        against_w += np.where(against, w, 0.0)
        avail_w += np.where(has, w, 0.0)
        agree_n += agrees.astype(int)
        avail_n += has.astype(int)
        agreeing[chk.key] = agrees
        out[f"z__{chk.key}"] = z
        out[f"rate__{chk.key}"] = raws[chk.key]
        out[f"n__{chk.key}"] = ns[chk.key]

    hn = ns[head].fillna(0)
    size_damp = hn / (hn + 500.0)  # smooth extra damping on top of shrinkage
    out["topic"] = topic.key
    out["question"] = topic.question
    out["direction"] = np.where(sign > 0, "high", "low")
    out["statement"] = np.where(sign > 0, topic.high_statement, topic.low_statement)
    out["checks_agree"] = agree_n
    out["checks_available"] = avail_n
    out["checks_against"] = against_w
    out["agree_weight"] = agree_w
    out["available_weight"] = avail_w
    out["headline_z"] = hz
    out["headline_rate"] = raws[head]
    out["headline_n"] = ns[head]
    out["agreeing_checks"] = [
        ", ".join(c.label for c in topic.checks if agreeing[c.key].iloc[i]) for i in range(len(out))
    ]
    # Score: weighted agreeing checks, minus contradictions, scaled by how much was checkable,
    # damped by place size. A finding with 1 of 1 checks never outranks 4 of 5.
    out["convergence_score"] = (
        (agree_w - 0.5 * against_w).clip(lower=0)
        * np.sqrt(avail_w.clip(lower=1) / len(topic.checks))
    ) * size_damp
    out = out[extreme & (agree_n >= 1)].drop(columns="_k")
    return out.sort_values("convergence_score", ascending=False)


# ---------------------------------------------------------------------------
# National patterns
# ---------------------------------------------------------------------------


def national_patterns(ts: pd.DataFrame, topic: Topic, errata: pd.DataFrame) -> pd.DataFrame:
    """For each cycle: how many states moved the same way since the previous cycle."""
    chk = topic.headline
    df = ts[["State_Abbr", "Year"]].copy()
    df["num"] = _sum_cols(ts, chk.numer)
    df["den"] = _sum_cols(ts, chk.denom)
    ok = df["num"].notna() & df["den"].notna() & (df["num"] <= df["den"])
    st = df[ok].groupby(["State_Abbr", "Year"], as_index=False)[["num", "den"]].sum()
    st = st[st["den"] >= MIN_DENOM * 10]
    st["rate"] = st["num"] / st["den"]
    err = _erratum_mask(st, errata, chk.numer + chk.denom)
    st = st[~err]
    prev = st.assign(Year=st["Year"] + 2)[["State_Abbr", "Year", "rate"]].rename(
        columns={"rate": "prev"}
    )
    st = st.merge(prev, on=["State_Abbr", "Year"], how="inner")
    st["rel_change"] = (st["rate"] - st["prev"]) / st["prev"].where(st["prev"] > 0)
    rows = []
    for y, g in st.groupby("Year"):
        if y < topic.min_year:
            continue
        g = g.dropna(subset=["rel_change"])
        if len(g) < 10:
            continue
        up = g[g["rel_change"] >= STATE_CHANGE_MIN]
        down = g[g["rel_change"] <= -STATE_CHANGE_MIN]
        nat_now = (g["rate"] * g["den"]).sum() / g["den"].sum()
        nat_prev = (g["prev"] * g["den"]).sum() / g["den"].sum()
        direction = "up" if len(up) >= len(down) else "down"
        movers = up if direction == "up" else down
        against = down if direction == "up" else up
        rows.append(
            {
                "topic": topic.key,
                "question": topic.question,
                "Year": int(y),
                "measure": chk.label,
                "direction": direction,
                "states_agree": len(movers),
                "states_against": len(against),
                "states_checked": len(g),
                "national_rate": nat_now,
                "national_rate_prev": nat_prev,
                "national_rel_change": (nat_now - nat_prev) / nat_prev if nat_prev else np.nan,
                "states_moving": ", ".join(sorted(movers["State_Abbr"])),
                "convergence_score": (len(movers) - len(against)) / len(g),
            }
        )
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def build(
    ts: pd.DataFrame, errata: pd.DataFrame | None = None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    errata = load_errata() if errata is None else errata
    ts = ts.copy()
    ts["Year"] = pd.to_numeric(ts["Year"], errors="coerce").astype(int)
    local = pd.concat([score_topic(ts, t, errata) for t in TOPICS], ignore_index=True)
    national = pd.concat([national_patterns(ts, t, errata) for t in TOPICS], ignore_index=True)
    local = local.sort_values("convergence_score", ascending=False).reset_index(drop=True)
    if not national.empty:
        national = national.sort_values("convergence_score", ascending=False, key=abs).reset_index(
            drop=True
        )
    return local, national


def main(argv: Sequence[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--timeseries", type=Path, default=DEFAULT_TIMESERIES_PATH)
    p.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = p.parse_args(argv)
    ts = pd.read_parquet(args.timeseries)
    local, national = build(ts)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    local.to_parquet(args.out_dir / "local_findings.parquet", index=False)
    national.to_parquet(args.out_dir / "national_patterns.parquet", index=False)
    logger.info(
        f"Wrote {len(local)} local findings and {len(national)} national patterns to {args.out_dir}"
    )


if __name__ == "__main__":
    main()
