"""Calls the project's own rules for why confirmation notices were sent."""

from docspec_function import table_function
import pandas as pd

from eavs.state_topic_metrics import compute_confirmation_notice_reason_shares

COLUMNS = ["Year", "State_Abbr", "reason_key", "share_of_notices", "meets_coverage_threshold"]


@table_function
def notice_reason_shares(tables, parameters):
    # A column the survey file doesn't have arrives empty. The rules expect it to be absent.
    survey, codes = (
        tables[name].to_pandas().dropna(axis=1, how="all") for name in ("survey", "answer_codes")
    )
    years = sorted(int(year) for year in survey["Year"].unique() if year >= 2024)
    if not years:
        return pd.DataFrame(columns=COLUMNS)
    shares = compute_confirmation_notice_reason_shares(
        survey, sentinels=None if codes.empty else codes, years=years
    )
    return shares.reset_index()[COLUMNS]
