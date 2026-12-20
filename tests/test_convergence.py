"""Offline checks for the convergence-score prototype on a synthetic time series."""

from __future__ import annotations

import numpy as np
import pandas as pd

from eavs.convergence import build


def _synthetic(seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    states = [f"S{i:02d}" for i in range(30)]
    for j in range(600):
        st = states[j % 30]
        size = int(rng.lognormal(9, 1.2)) + 50
        for y in range(2012, 2026, 2):
            mail_ret = size
            p_rej = 0.01
            if j == 7:  # persistent high-rejection county, large
                size = mail_ret = 40000
                p_rej = 0.06
            if j == 8:  # tiny county with one bad year
                mail_ret = 35
                p_rej = 0.2 if y == 2024 else 0.01
            rej = rng.binomial(mail_ret, p_rej)
            sig = rng.binomial(rej, 0.5)
            late = rng.binomial(rej, 0.3)
            turnout = mail_ret * 3
            prov = rng.binomial(turnout, 0.01)
            regist = turnout * 2
            rows.append(
                {
                    "State_Abbr": st,
                    "FIPSCode": f"{j:05d}",
                    "Jurisdiction_Name": f"County {j}",
                    "Year": y,
                    "mail_ret": mail_ret,
                    "mail_rej_tot": rej,
                    "mail_rej_nomatchsign": sig,
                    "mail_rej_late": late,
                    "turnout_tot": turnout,
                    "prov_tot": prov,
                    "prov_rej": rng.binomial(prov, 0.2) if prov else 0,
                    "regist_tot": regist,
                    "remov_tot": rng.binomial(regist, 0.05),
                }
            )
    return pd.DataFrame(rows)


def test_persistent_large_place_ranks_first_and_tiny_place_is_damped() -> None:
    local, national = build(
        _synthetic(), errata=pd.DataFrame(columns=["State_Abbr", "Year", "column", "erratum_id"])
    )
    mail = local[(local["topic"] == "mail_rejection") & (local["Year"] == 2024)]
    assert mail.iloc[0]["FIPSCode"] == "00007"
    assert mail.iloc[0]["checks_agree"] >= 4
    tiny = mail[mail["FIPSCode"] == "00008"]
    assert tiny.empty or tiny["convergence_score"].iloc[0] < mail.iloc[0]["convergence_score"] / 5
    assert {"states_agree", "states_checked"} <= set(national.columns)
